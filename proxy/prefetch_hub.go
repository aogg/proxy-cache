// prefetch_hub.go —— docker blob 在途流共享（hub）+ 磁盘前缀拼接搭车：
// 任一执行方（后台预取 / blob 半截续传 / 普通客户端流式回源，条目 origin 字段区分）
// 把 blob 流式下载写缓存临时文件时，逐块广播增量给订阅者；客户端 blob GET 缓存 MISS
// 撞上「还在下载中」的同 blob 在途条目时，不再进 flight 等待（flightWaitLimit 10s 撑
// 不住大 layer 几十秒到几分钟的下载窗口，超限即自行回源 = 第二路完整下载且从 0 开始），
// 而是搭上在途那一路：响应用执行方的响应头快照，body = 已落盘磁盘前缀（从 0 读临时
// 文件）+ 订阅增量 channel 的实时后续——上游只有执行方一路下载，已下载部分直接复用。
//
// 生命周期：执行方开始下载时登记（条目存在 = 在途；客户端流式回源执行方的登记入口见
// stream.go「在途层共享」与下方 registerClient）→ EOF 原子写缓存（cache.Set 临时
// 文件 + rename 语义由 finalizeFetchEntry 复用）后置 done 并关闭订阅（条目滞留一小段
// 时间供并发 MISS 兜底检出「done → 直接 HIT」，到期移除）→ 失败置 failed 广播后移除。
//
// 活性与降级（订阅等待增量必须有超时；等待响应头快照的旧阻塞语义已由「立即响应」
// 取代——快照未就绪即合成响应头先 commit，不再有搭车侧的等头窗口）：
//   - 等待下一段增量超过活性超时即视为执行方卡死/过慢：尚未向客户端 commit 响应头 →
//     放弃搭车改走既有原回源路径（含 flight 等待与流式回源，慢速升级等特性全保留）；
//   - 已 commit → 终止本次响应并记日志（客户端 docker 会对该层以 Range 断点续传重试，
//     既有「206 透传不写缓存」机制自然兜底「不从 0 重新下载」——重试命中已写盘的前缀
//     缓存则直接 HIT，缓存未就绪则回源 206，两路都不从头拉整层）；
//   - 早响应路径（快照未就绪即 commit）等待首个增量的上限取与执行方同源的候选扫描
//     总预算（blobCandidateScanBudget）——执行方扫描期间不广播增量，不能因「扫描还没
//     结束」就掐断已 commit 的搭车响应；快照就绪后回到常规活性超时（prefetchHubIdleTimeout，
//     与 docker 客户端约 30s 响应头超时同量级，见 candidates.go）。
//
// 边界约束：
//   - 仅无 Range 的完整 GET 搭车：检查点位于 handleGet 的缓存可读（非 BYPASS）MISS
//     分支——HEAD 走 handleHead 原路径；带 Range（206 续传）/ no-cache / 关缓存等
//     BYPASS 请求在进入检查前已分流，天然不搭车（no-cache 是客户端显式要最新内容）；
//   - 搭车路径不叠加 slowdownload 慢速升级多源并发续传：上游速率由预取那一路决定，
//     过慢时靠上述订阅超时降级 + 客户端 Range 重试兜底（不在搭车链路上再开第二路
//     续传源，避免与预取那一路重复下载同一 blob）；
//   - 客户端搭车中途断开：仅停止读取订阅（unsubscribe），预取不受影响、继续填缓存
//     （预取与客户端连接解耦——客户端流式主路径的「断开即停」只取消该请求自身的
//     回源流，见 stream.go，不波及预取那一路）；订阅消费过慢（增量缓冲满）被广播端摘除同理；
//   - 客户端读速快于预取下载速度：reader 天然阻塞等增量（背压），无需额外处理；
//   - 多客户端同时搭车各自独立订阅（独立增量 channel、逐订阅者独立 copy 广播块），
//     互不阻塞、互不干扰；
//   - docker-prefetch-enabled 关闭 → 无预取即无 hub 条目，搭车逻辑自然不生效，
//     不新增配置项。
//
// 与既有机制的分工：
//   - flight（flight.go）：客户端发起的回源合并逻辑保留不动——hub 登记前撞上预取的
//     极小窗口期客户端仍经 flight 合并（等待方语义不变）；反之预取等待客户端在途回源
//     的合并语义也不变（谁先到谁执行、其余等待共享结果）；
//   - prefetchInflight（prefetch.go）：预取排队阶段的防重复排队语义保留——排队阶段
//     尚无 hub 条目（信号量等待 / flight 排队期间客户端查 hub 不可见），该窗口内客户端
//     照走既有路径，属低概率退化而非错误；
//   - 临时文件：预取自管的 body 临时文件用 .tmp- 前缀落在缓存目录（与缓存写入临时
//     文件同前缀），进程崩溃残留由 cache.Clean 后台清理兜底。
//
// 日志规范：搭车侧日志（tryServeFromPrefetchHub 内，客户端请求订阅在途流）统一
// source=ridealong；预取执行方与写侧 hub 事件（条目登记 / 广播摘除订阅者 / 临时文件
// 清理）统一 source=prefetch；镜像名统一键 image（hub 条目登记时传入，搭车/广播日志
// 才能带上）。键名与顺序由 log_attrs.go 统一拼装。

package proxy

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net/http"
	"os"
	"sync"
	"time"

	"proxy-cache/cache"
	"proxy-cache/config"
)

// prefetchCacheStatus 搭车路径 X-Cache 观测头的取值：与 MISS / BYPASS / HIT 风格一致
// 的新值，标示本次内容来自「在途预取那一路」（磁盘前缀 + 实时增量拼接回放）。
const prefetchCacheStatus = "PREFETCH"

// prefetchHubIdleTimeout 搭车订阅的活性超时：等待预取侧响应头快照或下一段增量超过
// 该时长即视为预取那一路卡死/过慢，按「未 commit 降级 / 已 commit 终止」处理。
// 取值与 docker 客户端等响应头的约 30s 超时同量级（与 candidateScanBudget 的取值
// 依据一致，见 candidates.go）。
const prefetchHubIdleTimeout = 30 * time.Second

// prefetchHubSubBuffer 每个搭车订阅者的增量缓冲块数（块大小 = streamChunkSize，
// 单订阅者内存上界 = prefetchHubSubBuffer × 32KB = 8MB）：广播缓冲满即摘除该订阅者
// （消费过慢，客户端 docker 将以 Range 续传重试；预取那一路绝不被慢客户端拖住）。
const prefetchHubSubBuffer = 256

// prefetchHubDoneLinger done 条目在 hub 中的滞留时长：供缓存写入完成瞬间并发 MISS 的
// 请求兜底检出「done → 直接 HIT」（handleGet 开头的 disk.Get 通常已命中，该条目仅为
// 「查缓存在前、写盘在后」的极小竞态窗口兜底）；到期由定时器移除并清理临时文件，防泄漏。
const prefetchHubDoneLinger = time.Minute

// prefetchHubWaitPollInterval 预取等待在途条目终态的轮询间隔（waitTerminal 用）：等待
// 仅在 flight 窗口外的极小竞态触发，100ms 轮询对预取任务的时序精度毫无影响，却能把
// 终态感知延迟压在毫秒级到百毫秒级（远小于任何上游下载时长）。
const prefetchHubWaitPollInterval = 100 * time.Millisecond

// prefetchHubWaitRunningMax waitTerminal 的兜底等待上限（调用方 ctx 无 deadline 时的
// 防御值）：正常路径预取任务 ctx 自带 prefetchTaskTimeout（5 分钟）deadline，本上限
// 只防「无 deadline 的调用方 + 在途执行方异常滞留」把预取 goroutine 无限吊死——超限
// 返回 running，调用方按超时走既有自行下载路径，绝不悬挂。
const prefetchHubWaitRunningMax = 2 * time.Minute

// prefetchTmpPattern 预取自管 body 临时文件的创建模板（缓存目录内，.tmp- 前缀与缓存
// 写入临时文件一致——进程崩溃残留由 cache.Clean 后台清理兜底）。
const prefetchTmpPattern = ".tmp-prefetch-*"

// errPrefetchEntryStale 预取缓存写入因删除代际失效（未写入缓存，不置成功落盘）。
var errPrefetchEntryStale = errors.New("预取缓存写入因删除失效，未写入缓存")

// errPrefetchEntryNotCached 预取内容未写入缓存（未过成功判据 / 防毒守卫拒绝 / 写盘失败）。
var errPrefetchEntryNotCached = errors.New("预取内容未写入缓存")

// errPrefetchWaitedInflightDone 预取未自行下载、等待同 blob 在途下载（hub 条目）完成后
// 共享其缓存结果的哨兵（errors.Is 判定）：**不是失败**——完整 Entry 已随返回值携带
//（缓存条目，直接可回放），上层据此按「完成」分流日志而非走失败降级。
var errPrefetchWaitedInflightDone = errors.New("预取等待同 blob 在途下载完成（未开第二路）")

// prefetchStreamState 在途流条目状态：running = 预取流式下载中（可搭车）；
// done = 完整落盘且缓存已写；failed = 预取失败（已广播并移除）；
// stale = 预取已完整广播给订阅者但缓存写入因删除失效未落盘（未缓存但成功，非失败）。
type prefetchStreamState int

const (
	prefetchStreamRunning prefetchStreamState = iota
	prefetchStreamDone
	prefetchStreamFailed
	prefetchStreamStale
)

// prefetchStreamHub Server 级在途流共享注册表：blob 缓存键 -> 在途下载条目。
// 条目存在 = 该 blob 正被预取流式下载（或在 done 滞留窗口内）。
type prefetchStreamHub struct {
	// mu 保护 m 的并发访问。
	mu sync.Mutex
	// m 在途条目表。
	m map[string]*prefetchStreamEntry
}

// prefetchStreamEntry hub 条目：一次预取 blob 在途流式下载的共享状态。
// 写者只有预取那一路（prefetchBlobStreaming）；订阅者（搭车客户端）只读快照与消费增量。
type prefetchStreamEntry struct {
	// key blob 缓存键（构造后只读）。
	key string
	// rule 生效规则名（日志观测，构造后只读）。
	rule string
	// image 镜像仓库名（日志统一标签，构造后只读；/v2/<name>/blobs/<digest> 的 name，
	// 见 log_attrs.go 的统一键规范——登记时传入，搭车/广播日志才能带 image）。
	image string
	// digest blob digest（日志观测，构造后只读）。
	digest string
	// hub 所属注册表（终态移除 / done 滞留登记用）。
	hub *prefetchStreamHub
	// log 结构化日志器（广播摘除 / 临时文件清理留痕）。
	log *slog.Logger

	mu sync.Mutex
	// state 条目状态（running / done / failed）。
	state prefetchStreamState
	// status 上游响应状态码快照（ready=true 后有效）。
	status int
	// header 上游响应头快照（probeResult.header 构建后只读，直接共享引用）。
	header http.Header
	// source 预取那一路轮询命中的候选 URL（X-Proxy-Upstream 观测头来源）。
	source string
	// ready 响应头快照是否就绪（候选竞速完成）。
	ready bool
	// err 最终错误（failed 时非 nil）。
	err error
	// written 已写入临时文件的字节数（订阅者据此读磁盘前缀）。
	written int64
	// tmpFile 预取 body 临时文件写句柄（EOF/失败后关闭置 nil）。
	tmpFile *os.File
	// tmpPath 临时文件路径（订阅者读前缀用）。
	tmpPath string
	// subs 搭车订阅者集合。
	subs map[*prefetchStreamSub]struct{}
	// changed 状态变化通知（快照就绪 / 终态时 close 广播，close-once）。
	changed chan struct{}
	// changedOnce 保证 changed 只 close 一次。
	changedOnce sync.Once
	// cleanupOnce 临时文件删除只执行一次（幂等）。
	cleanupOnce sync.Once
	// resume 是否为「blob 半截续传」条目（见 partial_resume.go）：true 时 tmpPath 指向
	// 半截文件本体（written 预置为半截前缀长度，订阅者据此读半截前缀），hub 的临时文件
	// 清理必须跳过——半截文件的保留/删除归续传逻辑与 cache.Clean 管理，绝不由 hub 删除。
	resume bool
	// origin 条目执行方来源（构造后只读）：client = 普通客户端流式回源执行方
	//（fetchViaCandidatesStreaming 登记的 blob 主路径，见 stream.go）；
	// prefetch = 后台预取（register）；resume = 半截续传（registerResume）。仅供日志
	// 区分在途条目的执行方链路（logSourceOf / 广播摘除等写侧事件留痕），不影响任何
	// 搭车行为——三类条目的订阅 / 前缀回放 / 增量广播 / 终态广播机制完全一致。
	origin string
	// prefixReady 磁盘前缀是否已通过上游内容级抽样校验、可安全回放给搭车订阅者：
	// 预取条目恒 true（前缀来自当次上游流）；续传条目在校验通过前为 false，搭车方
	// 必须等 prefixGate 放行后才读半截文件（校验失败终止且不得输出任何前缀字节）。
	prefixReady bool
	// prefixGate 前缀可回放闸门 channel：prefixReady 置 true 或条目进入终态时 close
	// （close-once），搭车方 select 等待校验结果（调用方自带超时，无 goroutine 泄漏）。
	prefixGate chan struct{}
	// prefixGateOnce 保证 prefixGate 只 close 一次。
	prefixGateOnce sync.Once
	// attachGate 临时文件登记闸门：attachFile 登记 tmpPath 后 close（close-once）。执行方
	// 登记条目（register*）与登记临时文件（attachFile）是同 goroutine 的相邻语句，但并发
	// 搭车方可能在两语句之间的极小窗口完成 subscribe——读磁盘前缀前必须等本闸门放行
	//（tmpPath 尚空时 os.Open("") 必然失败，搭车响应会被误终止成 0 字节）。
	attachGate chan struct{}
	// attachGateOnce 保证 attachGate 只 close 一次。
	attachGateOnce sync.Once
}

// prefetchStreamSub 一个搭车订阅者：独立增量 channel + 消费过慢摘除标记。
type prefetchStreamSub struct {
	// ch 增量块 channel（缓冲 prefetchHubSubBuffer；块为逐订阅者独立 copy，
	// 绝不共享读循环的复用 buf 底层数组）。终态广播 close；close 后缓冲内数据仍可收完。
	ch chan []byte
	// overflow 广播时缓冲满被摘除（消费过慢）：e.mu 下读写，订阅者在 channel 关闭后读取判定。
	overflow bool
}

// newPrefetchStreamHub 构建空注册表。
func newPrefetchStreamHub() *prefetchStreamHub {
	return &prefetchStreamHub{m: make(map[string]*prefetchStreamEntry)}
}

// prefetchHubOrInit 返回 Server 级在途流共享注册表：New 已预构建；绕过 New 构造的
// Server 惰性补建（防御风格与 prefetchSlotsChan 一致）。
func (s *Server) prefetchHubOrInit() *prefetchStreamHub {
	s.prefetchMu.Lock()
	defer s.prefetchMu.Unlock()
	if s.prefetchHub == nil {
		s.prefetchHub = newPrefetchStreamHub()
	}
	return s.prefetchHub
}

// register 登记在途条目（预取开始下载时调用；调用方保证同 key 只有一个写者——
// prefetchInflight 已挡住同 blob 的重复预取）。同 key 的 done 滞留条目被直接覆盖
// （其 linger 定时器的 removeIf 指针比对不会误删新条目）。image 为镜像仓库名
// （日志统一标签，登记时传入，见 log_attrs.go）。
func (h *prefetchStreamHub) register(key, rule, image, digest string, log *slog.Logger) *prefetchStreamEntry {
	ent := &prefetchStreamEntry{
		key:         key,
		rule:        rule,
		image:       image,
		digest:      digest,
		hub:         h,
		log:         log,
		subs:        make(map[*prefetchStreamSub]struct{}),
		changed:     make(chan struct{}),
		origin:      dockerLogSourcePrefetch,
		prefixReady: true, // 预取前缀来自当次上游流，无需抽样校验闸门
		prefixGate:  make(chan struct{}),
		attachGate:  make(chan struct{}),
	}
	ent.closePrefixGate() // 预取条目初始即可回放前缀（闸门打开；走 close-once 防止终态重复关闭）
	h.mu.Lock()
	h.m[key] = ent
	h.mu.Unlock()
	return ent
}

// registerResume 登记续传在途条目（blob 半截续传执行方在扫描候选前调用，见
// partial_resume.go）：与预取条目同一注册表/同一搭车机制（lookup / subscribe /
// writeBroadcast / setSnapshot / finishDone / finishFailed 全复用），差异仅两点——
// written 预置为半截前缀长度（订阅者据此前缀读半截文件，执行方此后按
// 「先追加磁盘、后推进 written」的既有契约推进）；resume=true（hub 绝不清理半截文件，
// 客户端等待超限重试时按续传条目优先搭车）。条目字段在发布（写入注册表）前一次性
// 填好，保证并发搭车者查到的条目自带正确前缀，无「先注册后补写」的竞态窗口。
// image 为镜像仓库名（日志统一标签，登记时传入，见 log_attrs.go）。
func (h *prefetchStreamHub) registerResume(key, rule, image, digest string, prefix int64, log *slog.Logger) *prefetchStreamEntry {
	ent := &prefetchStreamEntry{
		key:        key,
		rule:       rule,
		image:      image,
		digest:     digest,
		hub:        h,
		log:        log,
		subs:       make(map[*prefetchStreamSub]struct{}),
		changed:    make(chan struct{}),
		origin:     dockerLogSourceResume,
		resume:     true,
		written:    prefix,
		prefixGate: make(chan struct{}), // 前缀未校验：搭车方必须等闸门放行后才读盘
		attachGate: make(chan struct{}),
	}
	h.mu.Lock()
	h.m[key] = ent
	h.mu.Unlock()
	return ent
}

// registerClient 原子登记「普通客户端流式回源」在途条目（blob 缓存 MISS 主路径的
// 客户端执行方在进入候选扫描之前调用，见 stream.go）：与预取条目同一注册表/同一搭车
// 机制（lookup / subscribe / writeBroadcast / setSnapshot / finishDone / finishFailed
// 全复用），差异仅登记语义——返回 existing=true 表示登记时同 key 已有 running 条目
//（另一客户端/预取/续传那一路正在下载），本调用绝不能登记覆盖（否则会顶掉在途执行方
// 的广播链路、变成第二路下载），调用方必须转为搭车方（tryServeFromPrefetchHub）；
// existing=false 表示本调用登记成功、成为执行方。该「查不到 → 登记 → 若已被占 → 转搭车」
// 的判定在 h.mu 一把锁内完成，是「N 个客户端同时到达且 hub 为空时有且只有一个执行方」
// 的原子性保证。同 key 的 done 滞留条目被直接覆盖（与 register 同语义：其 linger 定时器
// 的 removeIf 指针比对不会误删新条目）。prefixReady 与预取条目同款恒 true（前缀来自
// 当次上游流，无需抽样校验闸门）。image 为镜像仓库名（日志统一标签，登记时传入）。
func (h *prefetchStreamHub) registerClient(key, rule, image, digest string, log *slog.Logger) (*prefetchStreamEntry, bool) {
	h.mu.Lock()
	if cur, ok := h.m[key]; ok {
		h.mu.Unlock()
		// running 条目 = 在途执行方存在：绝不覆盖，调用方转为搭车方。stateOf 持条目自身
		// 锁（与 h.mu 无锁序交叉——hub 全部路径都是两锁独立持有，见各收尾方法的解锁顺序），
		// 放在 h.mu 之外查询以维持既有锁序风格
		if cur.stateOf() == prefetchStreamRunning {
			return cur, true
		}
		// done 滞留条目：缓存此刻已写盘，调用方随后会经 tryServeFromPrefetchHub 的 done
		// 兜底直接走 HIT（正常不会走到覆盖登记）；防御性覆盖登记兜住「done 条目已被
		// 并发 lookup 移除」等窗口。解锁-重锁窗口内的并发覆盖（两个登记成功并存）与
		// registerResume 同款取舍：两路内容同源、写缓存原子替换，仅浪费一路带宽不产生
		// 错误数据，属极小竞态窗口而非错误
		h.mu.Lock()
	}
	ent := &prefetchStreamEntry{
		key:         key,
		rule:        rule,
		image:       image,
		digest:      digest,
		hub:         h,
		log:         log,
		subs:        make(map[*prefetchStreamSub]struct{}),
		changed:     make(chan struct{}),
		origin:      dockerLogSourceClient,
		prefixReady: true, // 客户端执行方前缀来自当次上游流，无需抽样校验闸门
		prefixGate:  make(chan struct{}),
		attachGate:  make(chan struct{}),
	}
	ent.closePrefixGate() // 同预取：初始即可回放前缀（close-once 防止终态重复关闭）
	h.m[key] = ent
	h.mu.Unlock()
	return ent, false
}

// registerClientStreamingHub 客户端流式回源（fetchViaCandidatesStreaming 的 blob 缓存可
// 读主路径）的在途层登记入口：候选扫描前调用（搭车窗口覆盖扫描/竞速期）。返回值二选一：
//   - handled=true：本次请求已被搭车路径完整处理（登记时撞上同 key 在途条目 → 转搭车
//     tryServeFromPrefetchHub，订阅、拼接前缀与实时增量、各类终止都在其内部），ent 为
//     nil，调用方直接返回 handled 信号 (nil, true, nil)；
//   - handled=false：ent 非 nil 表示登记成功、调用方成为执行方（承担写临时文件与广播
//     增量职责）；ent 为 nil 表示登记重试耗尽放弃共享，调用方走无共享的既有回源路径
//     （客户端照常拿到本路响应，绝不能当搭车已处理）。
//
// 「查不到 → 登记 → 已被占 → 转搭车 → 搭不上重试」的循环是 N 路并发的收敛闸口：转搭车
// 返回 false 的唯一情形是条目恰好翻到终态（failed 移除 / done 但缓存缺失），此时下一轮
// registerClient 必然登记成功（条目已不在注册表）；上限 3 轮防极端翻转载竞态下的活锁，
// 耗尽后放弃共享按既有路径回源（正确性无碍，仅少一次搭车机会）。
func (s *Server) registerClientStreamingHub(w http.ResponseWriter, r *http.Request, key, target, digest string, eff config.Options, disk *cache.Cache, start time.Time) (ent *prefetchStreamEntry, handled bool) {
	labels := parseDockerLogInfo(target)
	hub := s.prefetchHubOrInit()
	for attempt := 0; attempt < 3; attempt++ {
		ent, existing := hub.registerClient(key, eff.Rule, labels.image, digest, s.log)
		if !existing {
			s.log.Info("客户端 blob 流式回源登记在途层（同 blob 后续请求直接搭车，不再各自回源）",
				labels.attrs(dockerLogSourceClient, "rule", eff.Rule, "key", key,
					"digest", digest, "target", truncate(target, 300))...)
			return ent, false
		}
		s.log.Info("撞上同 blob 在途下载，本请求转搭车（上游始终只有已有那一路下载）",
			labels.attrs(dockerLogSourceClient, "rule", eff.Rule, "key", key,
				"digest", digest, "attempt", attempt+1)...)
		if s.tryServeFromPrefetchHub(w, r, key, target, eff, disk, start) {
			return nil, true // 搭车路径已完整处理本次响应（含已 commit 后的各类终止）
		}
	}
	s.log.Debug("在途层登记重试耗尽（同 key 条目状态高频翻转的极端竞态），放弃共享按既有路径回源",
		labels.attrs(dockerLogSourceClient, "rule", eff.Rule, "key", key, "target", truncate(target, 300))...)
	return nil, false
}

// lookup 返回 key 对应的条目：running（可搭车）或 done 滞留条目（取出即移除，调用方
// 据此做「done → 直接 HIT」兜底）；无条目返回 nil。failed 条目在置位时即移除，查不到。
func (h *prefetchStreamHub) lookup(key string) *prefetchStreamEntry {
	h.mu.Lock()
	ent, ok := h.m[key]
	h.mu.Unlock()
	if !ok {
		return nil
	}
	if ent.stateOf() == prefetchStreamDone {
		h.removeIf(key, ent) // done 条目取出即清（后续查询者走 disk.Get 的既有 HIT 路径）
	}
	return ent
}

// removeIf 按指针比对移除条目（linger 定时器用：条目已被同 key 新预取覆盖时不误删）。
func (h *prefetchStreamHub) removeIf(key string, ent *prefetchStreamEntry) {
	h.mu.Lock()
	if cur, ok := h.m[key]; ok && cur == ent {
		delete(h.m, key)
	}
	h.mu.Unlock()
}

// linger 登记 done 条目的滞留到期清理：到期移除条目并删除临时文件（幂等）。
func (h *prefetchStreamHub) linger(key string, ent *prefetchStreamEntry) {
	time.AfterFunc(prefetchHubDoneLinger, func() {
		h.removeIf(key, ent)
		ent.cleanupFile()
	})
}

// stateOf 读取条目状态。
func (e *prefetchStreamEntry) stateOf() prefetchStreamState {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.state
}

// terminal 返回条目终态与最终错误（running 时 err 为 nil）。
func (e *prefetchStreamEntry) terminal() (prefetchStreamState, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.state, e.err
}

// setSnapshot 写入响应头快照（预取侧候选竞速完成 = 预取侧 commit 点）并广播唤醒
// 等待快照的订阅者。header 为 probeResult.header（构建后只读），直接共享引用。
func (e *prefetchStreamEntry) setSnapshot(status int, header http.Header, source string) {
	e.mu.Lock()
	e.status = status
	e.header = header
	e.source = source
	e.ready = true
	e.mu.Unlock()
	e.notifyChanged()
}

// snapshot 读取响应头快照（ready=true 后有效；搭车 commit 用）。
func (e *prefetchStreamEntry) snapshot() (status int, header http.Header, source string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.status, e.header, e.source
}

// attachFile 登记预取 body 临时文件（创建成功后调用，先于 selectCandidate——竞速期间
// 搭车者即可读前缀），并打开 attachGate 唤醒等待文件登记的搭车订阅者（见 waitAttach）。
func (e *prefetchStreamEntry) attachFile(f *os.File, path string) {
	e.mu.Lock()
	e.tmpFile = f
	e.tmpPath = path
	e.mu.Unlock()
	e.attachGateOnce.Do(func() { close(e.attachGate) })
}

// waitAttach 等待临时文件登记就绪（tmpPath 非空）：搭车方在「执行方 register* 成功、
// attachFile 尚未执行」的极小窗口内完成订阅时，必须先等本闸门再读磁盘前缀——否则
// os.Open("") 失败会把一次本可完整搭车的响应误终止成 0 字节。返回 ok=false 表示条目已
// 终态（文件不会再登记；failed 收尾已清理）或等待超时/客户端取消（搭车方按读前缀失败
// 终止，客户端将以 Range 续传重试）。ctx 取消立即唤醒，不创建后台 goroutine，无泄漏。
func (e *prefetchStreamEntry) waitAttach(ctx context.Context, timeout time.Duration) bool {
	if ctx == nil {
		ctx = context.Background()
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		e.mu.Lock()
		attached := e.tmpPath != ""
		st := e.state
		gate := e.attachGate
		e.mu.Unlock()
		if attached {
			return true
		}
		if st != prefetchStreamRunning {
			return false // 终态（failed 已清理文件 / done 滞留后文件仍在但本查询未拿到）
		}
		select {
		case <-gate:
			// 闸门打开：回到循环重查 tmpPath（attachFile 已执行）
		case <-ctx.Done():
			return false
		case <-timer.C:
			return false
		}
	}
}

// tmpPathOf 读取临时文件路径。
func (e *prefetchStreamEntry) tmpPathOf() string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.tmpPath
}

// writeBroadcast 写者推进：写临时文件 + 推进已落盘字节数，并把该块广播给全部订阅者。
// 返回写文件失败（磁盘满等）错误——写者按失败收尾（广播 failed）。
func (e *prefetchStreamEntry) writeBroadcast(p []byte) error {
	e.mu.Lock()
	if e.state != prefetchStreamRunning {
		err := e.err
		e.mu.Unlock()
		return err // 已终态（写者不应再写，防御返回）
	}
	if e.tmpFile != nil {
		if _, err := e.tmpFile.Write(p); err != nil {
			e.mu.Unlock()
			return fmt.Errorf("写预取临时文件失败: %w", err)
		}
	}
	e.written += int64(len(p))
	subs := make([]*prefetchStreamSub, 0, len(e.subs))
	for sub := range e.subs {
		subs = append(subs, sub)
	}
	e.mu.Unlock()

	// 锁外广播：逐订阅者独立 copy（p 是读循环复用 buf 的切片，绝不让订阅者共享其
	// 底层数组——否则下一轮读会覆写订阅者尚未消费的内容）；缓冲满的订阅者摘除
	//（消费过慢），摘除不影响写者与其余订阅者。
	var overflowed []*prefetchStreamSub
	for _, sub := range subs {
		chunk := make([]byte, len(p))
		copy(chunk, p)
		select {
		case sub.ch <- chunk:
		default:
			overflowed = append(overflowed, sub)
		}
	}
	for _, sub := range overflowed {
		e.mu.Lock()
		if _, ok := e.subs[sub]; ok {
			delete(e.subs, sub)
			sub.overflow = true
			close(sub.ch)
			e.mu.Unlock()
			e.log.Warn("搭车订阅者消费过慢已摘除（终止其响应，客户端将以 Range 续传重试；预取继续填缓存不受影响）",
				dockerLogAttrs(e.logSourceOf(), e.image, "rule", e.rule, "key", e.key, "digest", e.digest)...)
			continue
		}
		e.mu.Unlock()
	}
	return nil
}

// markPrefixVerified 续传执行方扫描确认半截前缀通过上游内容级抽样校验后调用：
// 置 prefixReady=true 并 close prefixGate 放行等待中的搭车订阅者（幂等）。必须在任何
// 增量广播之前调用；校验失败路径绝不调用（由 finishFailed 关闭闸门唤醒等待方失败）。
func (e *prefetchStreamEntry) markPrefixVerified() {
	e.mu.Lock()
	if e.prefixReady {
		e.mu.Unlock()
		return
	}
	e.prefixReady = true
	e.mu.Unlock()
	e.prefixGateOnce.Do(func() { close(e.prefixGate) })
}

// closePrefixGate 条目进入终态时关闭前缀闸门（不置 prefixReady）：唤醒等待校验结果的
// 搭车方，由其读取终态判定失败并终止（不得输出任何前缀字节）。幂等。
func (e *prefetchStreamEntry) closePrefixGate() {
	e.prefixGateOnce.Do(func() { close(e.prefixGate) })
}

// waitPrefixReady 等待前缀闸门：返回 ready=true 表示前缀已可回放（调用方按 subscribe
// 拿到的 prefixLen 读盘）；返回 ok=false 表示条目已失败、等待超时或客户端取消（调用方
// 必须终止响应、不输出任何前缀字节）。reason 区分结束原因："ready" / "failed" /
// "timeout" / "canceled"（客户端断开经 ctx.Done 立即唤醒，不再空等到 60~100s 扫描预算）。
// 超时由调用方传入的 timeout 兜底；不创建后台 goroutine，无泄漏/死锁。
func (e *prefetchStreamEntry) waitPrefixReady(ctx context.Context, timeout time.Duration) (ready, ok bool, reason string) {
	if ctx == nil {
		ctx = context.Background()
	}
	if timeout <= 0 {
		timeout = prefetchHubIdleTimeout
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		e.mu.Lock()
		if e.prefixReady {
			e.mu.Unlock()
			return true, true, "ready"
		}
		if e.state != prefetchStreamRunning {
			e.mu.Unlock()
			return false, false, "failed"
		}
		gate := e.prefixGate
		e.mu.Unlock()
		select {
		case <-gate:
			// 闸门打开：回到循环重查 prefixReady / 终态（失败态 prefixReady 仍为 false）
		case <-ctx.Done():
			// 客户端断开（请求 context 结束）：立即唤醒等待方，不再空等扫描预算
			return false, false, "canceled"
		case <-timer.C:
			return false, false, "timeout"
		}
	}
}

// subscribe 注册搭车订阅：返回订阅者与已落盘前缀长度（0..prefixLen 为磁盘前缀，
// 之后为增量 channel）。条目已非 running（竞态变终态）时拒绝。
func (e *prefetchStreamEntry) subscribe() (sub *prefetchStreamSub, prefixLen int64, ok bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.state != prefetchStreamRunning {
		return nil, 0, false
	}
	sub = &prefetchStreamSub{ch: make(chan []byte, prefetchHubSubBuffer)}
	e.subs[sub] = struct{}{}
	return sub, e.written, true
}

// unsubscribe 注销订阅（客户端断开 / 降级 / 完成；幂等）。不 close channel——广播端
// 对已注销订阅者不再发送，channel 随订阅者退出由 GC 回收。
// stale 终态的临时文件清理延后到最后一个订阅者注销：预取内容已完整广播，仍有搭车方
// 在读磁盘前缀/缓冲增量时必须保留临时文件，避免把「未缓存但成功」误判成读文件失败。
func (e *prefetchStreamEntry) unsubscribe(sub *prefetchStreamSub) {
	e.mu.Lock()
	delete(e.subs, sub)
	empty := len(e.subs) == 0
	st := e.state
	e.mu.Unlock()
	if empty && st == prefetchStreamStale {
		e.cleanupFile()
	}
}

// subOverflow 返回订阅者是否因消费过慢被广播端摘除（e.mu 下读写保证可见性）。
func (e *prefetchStreamEntry) subOverflow(sub *prefetchStreamSub) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return sub.overflow
}

// waitHeaderReady 等待响应头快照就绪（或条目变终态）：超时返回 false（调用方按
// 「预取卡死」降级）。changed 为 close-once 广播——快照就绪与终态都会唤醒，唤醒后
// 调用方须再查 terminal() 分流。搭车请求路径已不再阻塞等待快照（tryServeFromPrefetchHub
// 的立即响应：快照未就绪即合成响应头先 commit，见该函数），本方法保留供测试与观测
// 时序窗口使用。
func (e *prefetchStreamEntry) waitHeaderReady(timeout time.Duration) bool {
	e.mu.Lock()
	ready, st := e.ready, e.state
	e.mu.Unlock()
	if ready || st != prefetchStreamRunning {
		return true
	}
	select {
	case <-e.changed:
		return true
	case <-time.After(timeout):
		return false
	}
}

// headerReadyOf 读取响应头快照是否就绪（搭车立即响应的分流依据：就绪照抄快照、未就绪
// 合成响应头先 commit，见 tryServeFromPrefetchHub）。
func (e *prefetchStreamEntry) headerReadyOf() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.ready
}

// prefixReadyOf 读取前缀是否已通过内容级校验（续传条目未校验前为 false，搭车方必须
// 等 prefixGate 放行后才读盘回放；预取条目恒 true）。
func (e *prefetchStreamEntry) prefixReadyOf() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.prefixReady
}

// finishDone 终态收尾（EOF 缓存已原子落盘后调用）：关闭临时文件写句柄、关闭全部订阅
// channel（close 前缓冲内的增量仍可被订阅者收完——恰好拼出完整 body）、登记滞留到期
// 清理。幂等（仅 running 态生效）。
func (e *prefetchStreamEntry) finishDone() {
	e.mu.Lock()
	if e.state == prefetchStreamRunning {
		e.state = prefetchStreamDone
		if e.tmpFile != nil {
			_ = e.tmpFile.Close() // 写句柄用完即关；文件删除延迟到 linger（订阅者可能仍在读前缀）
			e.tmpFile = nil
		}
		for sub := range e.subs {
			close(sub.ch)
		}
	}
	e.mu.Unlock()
	e.closePrefixGate()
	// 同步打开临时文件登记闸门：执行方可能在 attachFile 之前就收场（如 CreateTemp
	// 失败走 finishFailed），等待中的搭车订阅者靠本闸门立即唤醒并按终态/空路径终止，
	// 不必白等到活性超时
	e.attachGateOnce.Do(func() { close(e.attachGate) })
	e.notifyChanged()
	e.hub.linger(e.key, e)
}

// finishFailed 失败收尾：置 failed 并广播（关闭全部订阅 channel）后立即移除条目
// （后续请求查不到 → 走既有原回源路径）、清理临时文件（failed 后订阅者不再读前缀：
// 未 commit 的降级、已 commit 的终止，均不再触碰该文件）。幂等。
func (e *prefetchStreamEntry) finishFailed(err error) {
	e.mu.Lock()
	if e.state == prefetchStreamRunning {
		e.state = prefetchStreamFailed
		e.err = err
		if e.tmpFile != nil {
			_ = e.tmpFile.Close()
			e.tmpFile = nil
		}
		for sub := range e.subs {
			close(sub.ch)
		}
	}
	e.mu.Unlock()
	e.closePrefixGate()
	// 同步打开临时文件登记闸门：执行方可能在 attachFile 之前就收场（如 CreateTemp
	// 失败走 finishFailed），等待中的搭车订阅者靠本闸门立即唤醒并按终态/空路径终止，
	// 不必白等到活性超时
	e.attachGateOnce.Do(func() { close(e.attachGate) })
	e.notifyChanged()
	e.hub.removeIf(e.key, e)
	e.cleanupFile()
}

// finishStale 预取「未缓存但成功」终态收尾（删除代际失效，stale）：预取内容已完整广播
// 给订阅者（EOF 后才进入 finalize），因此关闭订阅 channel 让订阅者收完增量后按正常完成
// 收尾（终态是 prefetchStreamStale 而非 failed，订阅侧不误报预取失败）；同时与 failed
// 一样立即从 hub 移除条目（未缓存，不滞留 done linger），无订阅者时立即清理临时文件；
// 仍有搭车订阅者时临时文件保留到最后一个订阅者注销（其仍需读磁盘前缀/完整内容）。
// 幂等（仅 running 生效）。
func (e *prefetchStreamEntry) finishStale() {
	cleanupNow := false
	e.mu.Lock()
	if e.state == prefetchStreamRunning {
		e.state = prefetchStreamStale
		e.err = cache.ErrWriteStale
		if e.tmpFile != nil {
			_ = e.tmpFile.Close()
			e.tmpFile = nil
		}
		for sub := range e.subs {
			close(sub.ch)
		}
		cleanupNow = len(e.subs) == 0
	}
	e.mu.Unlock()
	e.closePrefixGate()
	// 同步打开临时文件登记闸门：执行方可能在 attachFile 之前就收场（如 CreateTemp
	// 失败走 finishFailed），等待中的搭车订阅者靠本闸门立即唤醒并按终态/空路径终止，
	// 不必白等到活性超时
	e.attachGateOnce.Do(func() { close(e.attachGate) })
	e.notifyChanged()
	e.hub.removeIf(e.key, e)
	if cleanupNow {
		e.cleanupFile()
	}
}

// cleanupFile 删除预取临时文件（幂等；删除失败留 Debug 痕——残留 .tmp- 前缀文件由
// cache.Clean 后台清理兜底）。续传条目（resume=true）直接跳过：其 tmpPath 即半截文件
// 本体，保留与删除归续传逻辑（partial_resume.go）与 cache.Clean 孤儿清理管理，hub 的
// failed/done/linger 收尾绝不删除半截文件。
func (e *prefetchStreamEntry) cleanupFile() {
	e.cleanupOnce.Do(func() {
		if e.resume {
			return
		}
		path := e.tmpPathOf()
		if path == "" {
			return
		}
		if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
			// 按登记来源标注（客户端/预取条目会走到这里；续传条目上方已跳过）
			e.log.Debug("删除在途下载临时文件失败（残留由缓存后台清理兜底）",
				dockerLogAttrs(e.logSourceOf(), e.image, "file", path, "err", err)...)
		}
	})
}

// notifyChanged close-once 广播状态变化。
func (e *prefetchStreamEntry) notifyChanged() {
	e.changedOnce.Do(func() { close(e.changed) })
}

// tryServeFromPrefetchHub 客户端 blob GET 缓存 MISS 时检查该层是否正被预取/续传流式
// 下载（hub 在途条目），命中即「搭车」：响应用执行方的响应头（X-Cache: PREFETCH），
// body = 已落盘磁盘前缀（从 0 读临时/半截文件）+ 订阅增量 channel 的实时后续——上游
// 只有执行方那一路下载，客户端不从 0 重新发起网络下载。返回 handled=true 表示本次请求
// 已由搭车路径处理（含已 commit 后的各类终止），调用方直接返回；false 表示继续走既有
// 回源路径（行为与旧版完全一致）。
//
// 首字节时序（立即响应）：执行方响应头快照已就绪 → 照抄快照 commit（头最真实）；
// 未就绪（执行方仍在候选扫描/竞速，blob 预算 60s 起步）→ 立即合成响应头 commit（不再
// 阻塞等快照，旧时序最长等 30s、恰为 docker 客户端等响应头的超时量级），随后照常回放
// 本地前缀并等增量广播。合成头与续传执行方立即响应同一构造（resumeEarlyHeader）。
//
// 调用位置（handleGet）保证进入本检查的请求必然：路径目标 GET、缓存可读（非 BYPASS）、
// 无 Range / no-cache（可缓存判定已排除）——HEAD / 206 续传 / 强制刷新天然不搭车。
// 搭车不处理条件请求（If-None-Match 等）：docker blob 请求按 digest 校验、不做 ETag
// 协商，按 200 全量回放。
func (s *Server) tryServeFromPrefetchHub(w http.ResponseWriter, r *http.Request, key, target string, eff config.Options, disk *cache.Cache, start time.Time) bool {
	if disk == nil {
		return false // 防御：缓存不可读时本检查不会被调用（handleGet 已分流）
	}
	// docker 日志统一标签：搭车请求必然是 /v2/ 路径目标，按需解析 image/digest
	//（非 /v2/ 路径目标解析不出时 attrs 原样透传既有键，日志零变化）
	labels := parseDockerLogInfo(target)
	ent := s.prefetchHubOrInit().lookup(key)
	if ent == nil {
		return false // 无预取 / 无在途条目（docker-prefetch-enabled 关闭恒走此分支）：与旧版行为一致
	}
	// done 滞留条目（缓存写入完成瞬间撞上的并发 MISS）：缓存此刻已就绪，兜底走既有 HIT
	// 路径（一般到不了——lookup 命中 done 即把条目移除，后续查询走 disk.Get 既有路径）
	if st, _ := ent.terminal(); st == prefetchStreamDone {
		return s.servePrefetchHubDoneHit(w, r, key, eff, disk, start)
	}

	// 订阅在途流（拿到已落盘前缀长度；条目竞态变终态时 subscribe 拒绝）
	sub, prefixLen, ok := ent.subscribe()
	if !ok {
		if st, _ := ent.terminal(); st == prefetchStreamDone {
			return s.servePrefetchHubDoneHit(w, r, key, eff, disk, start)
		}
		return false // failed：走既有原回源路径（慢速升级等特性全保留）
	}
	// 客户端断开 / 降级 / 完成后注销订阅：仅停止读取，预取那一路继续填缓存不受影响
	defer ent.unsubscribe(sub)
	// 客户端搭车在途预取流：总开关开启时把该 blob 提升为 A（单一归属；不新增第二路
	// 写者，共享同一数据面，预取流继续广播给搭车客户端）；总开关关闭时保持旧行为不变。
	if eff.ChunkedDownloadMultiSourceAB {
		markServedFromPrefetchHub(key)
	}

	// //////////////////  立即响应（首字节时序优化）  //////////////////////////////////////////
	// 执行方响应头快照已就绪 → 照抄快照（既有行为，头最真实）；未就绪（执行方仍在候选
	// 扫描/竞速，blob 预算 60s 起步）→ **立即合成响应头 commit，不再阻塞等快照**——旧
	// 时序在这里等快照最长 prefetchHubIdleTimeout（30s，恰为 docker 客户端等响应头的
	// 超时量级），超时后还要放弃搭车再自行回源烧一遍候选竞速，客户端整段窗口零进度
	//（2026-11 现场「docker pull 一行进度都没有」的直接卡点之一）。合成头与续传执行方
	// 立即响应同一份构造（resumeEarlyHeader：blob 恒 application/octet-stream +
	// Docker-Content-Digest，总长取 manifest 索引、未知则 chunked——docker 对 chunked
	// blob 响应完全兼容）。**commit 后是否立即读盘回放前缀取决于前缀是否已通过校验**：
	// 预取路径前缀来自当次上游流，可直接回放；续传条目前缀必须等扫描阶段上游抽样校验
	// 通过（prefixGate）后才回放，校验通过前只发响应头、不写任何前缀字节，校验失败则
	// 终止且绝不输出前缀字节（见下方 waitPrefixReady 闸门）。
	// 上游数据仍只由执行方那一路下载，搭车绝不产生第二路回源。
	var (
		status int
		header http.Header
		source string
		early  bool
	)
	if ent.headerReadyOf() {
		status, header, source = ent.snapshot()
	} else {
		early = true
		earlyTotal := int64(0)
		if v, ok := s.manifestBlobSize(ent.digest); ok {
			earlyTotal = v
		}
		status = http.StatusOK
		header = resumeEarlyHeader(ent.digest, earlyTotal)
		source = "" // 执行方尚未命中候选：X-Proxy-Upstream 省略（完成日志按终态快照补记）
	}
	// commit 点：快照路径照抄预取/续传的响应头快照，早响应路径用合成头（均经
	// commitPrefetchHubHeader 过滤逐跳头并补 X-Cache: PREFETCH）。此后响应头固化，任何
	// 失败只能终止本次响应（docker 对失败层以 Range 断点续传重试，既有 206 透传不写
	// 缓存机制兜底「不从 0 重新下载」）。
	s.commitPrefetchHubHeader(w, status, header, source)
	// 响应头立即冲刷落网：后续前缀校验闸门可能等待（续传条目前缀校验完成前不写任何
	// body 字节），必须保证客户端先拿到响应头（保持首字节/响应头超时语义不变）。
	flushClient(w)
	if early {
		s.log.Info("搭车在途流立即响应（执行方响应头快照未就绪，合成头先 commit；续传条目待前缀校验通过后回放，预取条目立即回放，不再等扫描/竞速）",
			labels.attrs(dockerLogSourceRidealong, "rule", eff.Rule, "key", key,
				"prefix_bytes", prefixLen, "content_length", header.Get("Content-Length"),
				"status", status)...)
	} else {
		s.log.Info("搭车在途预取层（拼接磁盘前缀+实时增量，上游仅预取一路下载）",
			labels.attrs(dockerLogSourceRidealong, "rule", eff.Rule, "key", key,
				"prefix_bytes", prefixLen, "candidate", truncate(source, 300), "status", status)...)
	}

	// 活跃下载进度登记（周期汇总，见 progress_summary.go）：commit 后开始回放即登记
	// source=ridealong，初始已下载字节 = 已落盘前缀 prefixLen（回放前缀不重复累加，
	// 只对随后消费的增量 addBytes），total 取预取响应头快照的 Content-Length；
	// defer 注销——完成/断开/超时终止都不留幽灵条目
	prog := s.progressRegister(dockerLogSourceRidealong, labels.image, labels.digest, r.Method, r.URL.Path,
		prefixLen, progressSummaryTotal(header))
	defer prog.unregister()
	prog.setPanelMeta(eff.HTTPProxy, blobTotalSourceUpstream, newRequestID())

	// 前缀校验闸门（I-1）：续传条目的本地半截前缀在上游内容级抽样校验通过前绝不读盘
	// 回放——响应头已经 commit（保持首字节/响应头时序与超时语义不变），body 在此等待
	// 校验结果（受扫描预算约束，不引入无限挂起）；校验失败/超时直接终止本次响应，客户端
	// 读到 0 字节（绝不会先收到毒前缀）。预取条目 prefixReady 恒 true，此处立即通过。
	if !ent.prefixReadyOf() {
		waitLimit := resumeScanBudgetFor(len(eff.URLRedirect), eff, true)
		if waitLimit <= 0 {
			waitLimit = prefetchHubIdleTimeout
		}
		ready, ok, reason := ent.waitPrefixReady(r.Context(), waitLimit)
		if !ready || !ok {
			// 区分客户端取消与校验失败/超时：取消属正常运维事件（连接已断、客户端不再需要
			// 本次响应），只记 Info 与原因；校验失败/超时记 Warn。两者均未输出任何前缀字节。
			extra := []any{"rule", eff.Rule, "key", key, "prefix_bytes", prefixLen,
				"wait", waitLimit.String(), "reason", reason}
			if reason == "canceled" {
				extra = append(extra, "ctx_err", r.Context().Err())
				s.log.Info("搭车等待半截前缀校验被客户端取消，终止本次响应（未输出任何前缀字节）",
					labels.attrs(dockerLogSourceRidealong, extra...)...)
			} else {
				s.log.Warn("搭车等待半截前缀内容校验未通过（校验失败或超时），终止本次响应（未输出任何前缀字节；客户端将以 Range 续传重试）",
					labels.attrs(dockerLogSourceRidealong, extra...)...)
			}
			return true
		}
	}

	// 读磁盘前缀（0..prefixLen）：预取写者按「先写文件后推进字节数」推进，读到的字节
	// 一定是已完整写入的。执行方登记条目（register*）与登记临时文件（attachFile）是同
	// goroutine 的相邻语句，但搭车方可能在两语句间的极小窗口完成订阅——先等文件登记
	// 闸门（waitAttach）再打开，否则 os.Open("") 会把一次本可完整搭车的响应误终止成
	// 0 字节；条目终态/超时按「读前缀失败」终止（客户端以 Range 续传重试）。
	if ent.tmpPathOf() == "" && !ent.waitAttach(r.Context(), prefetchHubIdleTimeout) {
		s.log.Warn("搭车等待执行方临时文件登记超时/失败，终止本次响应（客户端将以 Range 续传重试）",
			labels.attrs(dockerLogSourceRidealong, "rule", eff.Rule, "key", key,
				"prefix_bytes", prefixLen)...)
		return true
	}
	// 文件极小竞态窗口（订阅后预取即失败清理）按已 commit 终止处理
	f, err := os.Open(ent.tmpPathOf())
	if err != nil {
		s.log.Warn("搭车读磁盘前缀失败，终止本次响应（客户端将以 Range 续传重试）",
			labels.attrs(dockerLogSourceRidealong, "rule", eff.Rule,
				"file", ent.tmpPathOf(), "err", err)...)
		return true
	}
	if prefixLen > 0 {
		// 客户端写失败（已断开）：仅停止读取订阅（defer 注销），预取继续填缓存不受影响
		if _, err := io.CopyN(w, f, prefixLen); err != nil {
			_ = f.Close()
			s.log.Warn("搭车写响应体失败（客户端已断开，预取继续填缓存不受影响）",
				labels.attrs(dockerLogSourceRidealong, "target", truncate(r.URL.Path, 200), "err", err)...)
			return true
		}
	}
	_ = f.Close()
	// 显式冲刷：响应头 + 已回放前缀立即落网（net/http 服务端缓冲约 2-4KB，前缀较小时
	// 不冲刷会在等待首个增量的窗口内滞留，客户端拿不到首字节）
	flushClient(w)

	// 增量循环：回放预取广播的后续块；等待增量超过活性超时（预取卡死/过慢）即终止。
	// 每块已是逐订阅者独立 copy，写客户端无需再拷贝。
	// 每轮等待上限动态取值：早响应路径在执行方快照就绪前不会有任何增量（候选扫描/竞速
	// 不广播），等待上限用与执行方同源的扫描总预算（blobCandidateScanBudget，随候选数
	// 与候选级探测预算放大，与 scanResumeCandidate / selectCandidate 的放弃阈值一致）；
	// 快照就绪（执行方开始流式广播）后回到常规活性超时。绝不因「扫描还没结束」就把
	// 已 commit 的搭车响应提前掐断。
	earlyWait := blobCandidateScanBudget(len(eff.URLRedirect), eff)
	if earlyWait <= 0 {
		earlyWait = prefetchHubIdleTimeout // 防御：候选配置异常时退回常规活性超时
	}
	total := prefixLen
	for {
		idle := prefetchHubIdleTimeout
		if early && !ent.headerReadyOf() {
			idle = earlyWait
		}
		select {
		case chunk, chanOK := <-sub.ch:
			if !chanOK {
				// 订阅结束（预取侧终态广播 close，缓冲内增量已收完）：按终态收尾
				if ent.subOverflow(sub) {
					s.log.Warn("搭车增量消费过慢被摘除，终止本次响应（客户端将以 Range 续传重试）",
						labels.attrs(dockerLogSourceRidealong, "rule", eff.Rule, "sent", total)...)
					return true
				}
				st, terr := ent.terminal()
				if st == prefetchStreamFailed {
					s.log.Warn("预取失败广播，终止本次搭车响应（客户端将以 Range 续传重试）",
						labels.attrs(dockerLogSourceRidealong, "rule", eff.Rule, "sent", total, "err", terr)...)
					return true
				}
				// done / stale：磁盘前缀 + 增量恰好拼出完整 body，搭车完成（早响应路径
				// 此刻若执行方快照已就绪，补记实际命中的候选 URL 供观测）。stale 表示预取
				// 内容已完整广播但缓存写入因删除失效未落盘（未缓存但成功，非失败）——按
				// 正常完成 Info 收尾，绝不误报预取失败/要求客户端重试。
				doneSource := source
				if doneSource == "" {
					if _, _, late := ent.snapshot(); late != "" {
						doneSource = late
					}
				}
				doneMsg := "搭车完成（在途预取层已完整回放）"
				if st == prefetchStreamStale {
					doneMsg = "搭车完成（在途预取层已完整回放；预取缓存写入因删除失效未落盘）"
				}
				s.log.Info(doneMsg,
					labels.attrs(dockerLogSourceRidealong, "rule", eff.Rule, "bytes", total,
						"upstream", doneSource, "cost", time.Since(start).Round(time.Millisecond).String())...)
				s.log.Info("代理请求完成",
					labels.attrs(dockerLogSourceRidealong,
						"method", r.Method,
						"target", truncate(r.URL.Path, 300),
						"status", status,
						"cache", prefetchCacheStatus,
						"upstream", doneSource,
						"rule", eff.Rule,
						"bytes", total,
						"cost", time.Since(start).Round(time.Millisecond).String(),
					)...)
				return true
			}
			if _, werr := w.Write(chunk); werr != nil {
				// 客户端断开：仅停止读取订阅（defer 注销），预取继续填缓存不受影响
				//（预取与客户端连接解耦，客户端断开不取消预取——客户端流式主路径的
				//「断开即停」语义只作用于该请求自身的回源流，见 stream.go）
				s.log.Warn("搭车写响应体失败（客户端已断开，预取继续填缓存不受影响）",
					labels.attrs(dockerLogSourceRidealong, "target", truncate(r.URL.Path, 200), "err", werr)...)
				return true
			}
			total += int64(len(chunk))
			prog.addBytes(len(chunk)) // 活跃下载周期汇总累加（回放增量；磁盘前缀已计入初始值）
			// 逐块显式冲刷：执行方增量节奏可能慢于服务端缓冲的填充速度（慢速上游逐块
			// 广播小增量时），不冲刷的话小块会滞留在 net/http 服务端缓冲里，客户端长时间
			// 看不到字节进度（立即响应的体验目标就是让进度尽快可见）
			flushClient(w)
		case <-time.After(idle):
			// 预取增量停滞（卡死/过慢）：已 commit，终止本次响应；docker 会以 Range
			// 断点续传重试（命中已写盘的前缀缓存则 HIT、否则回源 206，都不从 0 拉整层）
			s.log.Warn("搭车订阅超时（预取增量停滞），终止本次响应（客户端将以 Range 续传重试）",
				labels.attrs(dockerLogSourceRidealong, "rule", eff.Rule, "sent", total,
					"idle", idle.String(), "snapshot_ready", ent.headerReadyOf())...)
			return true
		}
	}
}

// servePrefetchHubDoneHit done 条目的兜底出口：此刻缓存已写盘，直接走既有 HIT 回放；
// 缓存意外缺失（写盘失败等异常）返回 false 让调用方走既有回源路径。
func (s *Server) servePrefetchHubDoneHit(w http.ResponseWriter, r *http.Request, key string, eff config.Options, disk *cache.Cache, start time.Time) bool {
	if e, oerr := disk.Open(key); oerr == nil {
		// done 条目的兜底 HIT 仍是客户端请求触发的缓存命中回放：source=client
		labels := parseDockerLogInfo(r.URL.Path)
		s.log.Info("缓存命中（HIT）", labels.attrs(dockerLogSourceClient, "rule", eff.Rule, "key", key,
			"file", disk.FilePath(key), "bytes", e.BodySize(), "ttl", ttlDisplay(e.TTL))...)
		s.serveEntry(w, r, e, "HIT", eff, start)
		_ = e.Close()
		return true
	}
	return false
}

// commitPrefetchHubHeader 搭车响应的 commit 点：照抄预取的响应头快照（沿用
// skipResponseHeader 过滤逐跳头与自管头——Content-Length / X-Cache / X-Proxy-Upstream
// 在过滤名单内由下方手动补回，与 commitStreamingHeader 同款）；Content-Length 用上游
// 声明值（搭车 body 总长与上游完整对象一致），上游未声明则 Go 按 chunked 编码流式传输。
// 调用后响应头固化，后续失败只能终止本次响应。
func (s *Server) commitPrefetchHubHeader(w http.ResponseWriter, status int, header http.Header, source string) {
	h := w.Header()
	for k, vv := range header {
		if skipResponseHeader(k) {
			continue
		}
		for _, v := range vv {
			h.Add(k, v)
		}
	}
	h.Set("X-Cache", prefetchCacheStatus)
	if source != "" {
		h.Set("X-Proxy-Upstream", source) // 观测内容来源（预取那一路轮询命中的候选 URL）
	}
	if cl := header.Get("Content-Length"); cl != "" {
		h.Set("Content-Length", cl)
	}
	w.WriteHeader(status)
}

// prefetchBlobStreaming 预取执行方的 blob 流式回源（prefetchOneBlob 经 flight.DoLimit
// 以本函数为执行回调）：
//  1. hub 登记在途条目（此后客户端 blob GET 缓存 MISS 即可搭车，见 tryServeFromPrefetchHub）；
//  2. 复用 selectCandidate 竞速选定候选（候选级超时覆盖、http-proxy、insecure TLS、
//     docker 401 匿名 token dance 全在管线内部，与客户端流式路径同一条回源链路）；
//  3. 响应头快照进条目（预取侧 commit 点，搭车方由此拿到响应头）；
//  4. 边读上游边写缓存临时文件（.tmp- 前缀，残留由缓存后台清理兜底）并逐块广播增量
//     给订阅者（逐订阅者独立 copy）；
//  5. EOF：读回临时文件构造完整 Entry，复用 finalizeFetchEntry 原子写缓存（成功判据 /
//     TTL 固化 / 日志全复用）；仅 finalize 返回 Cached 才置 done 关闭订阅（磁盘前缀 +
//     增量恰好拼出完整 body，搭车方与最终缓存条目逐字节一致），Stale（缓存键已被删除）
//     或未通过守卫/写盘失败置 failed 并立即清理临时文件，绝不误报完成落盘；
//  6. 任何失败：读上游失败时先把已下载前缀保留为半截文件（blob 半截保留与无感续传，
//     见 partial_resume.go；仅全局开关开启），广播 failed 给全部订阅者后移除条目并清理
//     临时文件（订阅方未 commit 的降级走原回源路径、已 commit 的终止本次响应，docker
//     以 Range 续传重试）。
//
// 返回完整 Entry 供 flight 等待方（在 hub 登记前撞上本预取的窗口期客户端）共享回放；
// EOF 时一次性读回，内存峰值 = 单个 blob 全量（与既有缓冲回源路径一致量级）。
// 不叠加 slowdownload 慢速升级多源并发续传：上游速率由预取那一路决定，过慢时靠搭车
// 订阅超时降级 + 客户端 Range 重试兜底（取舍见文件头注释）。
func (s *Server) prefetchBlobStreaming(ctx context.Context, req *http.Request, key, target, digest string, eff config.Options, disk *cache.Cache, bOwner *prefetchBOwner) (*cache.Entry, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	abBShard := eff.ChunkedDownloadMultiSourceAB && eff.ChunkedDownloadABScheduling && eff.ChunkedDownloadBShardEnabled
	if abBShard && bOwner == nil {
		// 防御：直接调用 streaming（未经过 prefetchOneBlob 预检）时仍需在任何网络请求前
		// 完成门禁+归属确认。
		chunkLevelMgr.setGateConfig(eff.ChunkedDownloadBGateRatio, eff.ChunkedDownloadBGateHysteresis)
		if !chunkLevelMgr.waitBGate(ctx) {
			return nil, fmt.Errorf("%w: 等待门禁被取消", errABGateClosed)
		}
		if chunkLevelMgr.ownerLevel(key) == levelA {
			return nil, errABOwnerConflict
		}
		o, oerr := claimBOwner(key)
		if oerr != nil {
			return nil, oerr
		}
		bOwner = o
		defer func() {
			if bOwner != nil {
				bOwner.release()
			}
		}()
	}
	// docker 日志统一标签：blob 目标解析 image/digest（登记 hub 条目与本函数全部日志用）；
	// 同时记录目标归属字段与写令牌（半截保存与删除代际检查用）
	labels := parseDockerLogInfo(target)
	labels = labels.withTarget(req, target)
	hub := s.prefetchHubOrInit()
	// //////////////////  在途条目等待（预取撞上已有下载，不开第二路）  start  ///////////////////
	// 正常路径「预取撞上客户端在途」由 flight 合并兜住（进得来说明 flight 已无同 key 条目），
	// 但客户端的「flight 超限自救」路径不注册 flight——它刚登记的 hub 条目只有这里能看见。
	// 发现在途条目即等待其终态：done（缓存已由该路原子写盘）直接返回缓存条目（哨兵错误
	// errPrefetchWaitedInflightDone 区分「未自行下载就完成」，上层按完成分流日志）；
	// failed / stale / 等待超时 / 缓存意外缺失按既有路径自行继续下载（在途那一路失败后
	// 本路照常补齐）。降级顺序明确：先等（受任务 ctx 与兜底上限约束，绝不悬挂）、后下，
	// 不存在「hub 等待 + flight 等待」叠加阻塞——flight 等待发生在进入本函数之前且已结束。
	if cur := hub.lookup(key); cur != nil && cur.stateOf() == prefetchStreamRunning {
		waitCap := prefetchHubWaitRunningMax
		if d, ok := ctx.Deadline(); ok {
			if rem := time.Until(d); rem > 0 && rem < waitCap {
				waitCap = rem // 有任务 deadline（prefetchTaskTimeout）时以剩余预算为上限
			}
		}
		s.log.Info("预取发现 blob 已有在途下载，等待其完成（不开第二路）",
			dockerLogAttrs(dockerLogSourcePrefetch, labels.image, "rule", eff.Rule, "key", key,
				"digest", digest, "wait", waitCap.String())...)
		st, _ := cur.waitTerminal(ctx, waitCap)
		if st == prefetchStreamDone {
			if e, oerr := disk.Open(key); oerr == nil {
				return e, errPrefetchWaitedInflightDone
			}
			// 缓存意外缺失（写盘失败 / 被并发删除）：done 却无缓存可共享，继续自行下载
			s.log.Warn("预取等待的在途下载已完成但缓存缺失，改自行回源",
				dockerLogAttrs(dockerLogSourcePrefetch, labels.image, "rule", eff.Rule,
					"key", key, "digest", digest)...)
		} else {
			// failed / stale / 超时：在途那一路失败或未定局，按既有路径自行继续
			s.log.Info("预取等待的在途下载未成功落盘，改自行回源",
				dockerLogAttrs(dockerLogSourcePrefetch, labels.image, "rule", eff.Rule,
					"key", key, "digest", digest, "state", int(st))...)
		}
	}
	// //////////////////  在途条目等待（预取撞上已有下载，不开第二路）  end  /////////////////////
	// 半截删除身份令牌：在下载开始前抓取当前半截身份，成功后/摘要不符时只清理这份
	// 半截，绝不误删下载期间其它源并发保存的新半截（见 partDeleteToken / safeRemovePart）。
	partTok := capturePartDeleteToken(disk, key)
	ent := hub.register(key, eff.Rule, labels.image, digest, s.log)
	// panic 防护：flight.DoLimit 对 fn panic 有自身 recover（清理在途记录后 re-panic，
	// 最终由 prefetchImageLayers 的 goroutine 防护兜住），这里必须先把 hub 条目置
	// failed——否则 running 条目滞留 hub 会泄漏，后续请求会搭上一条永不推进的死流
	defer func() {
		if rec := recover(); rec != nil {
			ent.finishFailed(fmt.Errorf("预取流式下载 panic: %v", rec))
			panic(rec)
		}
	}()

	// 缓存临时文件：body 原文逐块追加（先于 selectCandidate 创建——竞速期间搭车者
	// 即可读前缀；.tmp- 前缀与缓存写入临时文件一致，进程崩溃残留由 cache.Clean 兜底）
	tmp, err := os.CreateTemp(disk.Dir(), prefetchTmpPattern)
	if err != nil {
		werr := fmt.Errorf("创建预取临时文件失败: %w", err)
		ent.finishFailed(werr)
		return nil, werr
	}
	ent.attachFile(tmp, tmp.Name())

	candidates := ExpandCandidates(eff.URLRedirect, NewRequestVars(req, target), eff)
	if len(candidates) == 0 {
		// 防御分支：handleProxy 已拦截「路径目标未配置 url-redirect」，预取路径同样绝不直连
		werr := errors.New("路径目标请求未配置 url-redirect，无法回源（路径目标必须由命中的域名规则提供 url-redirect）")
		ent.finishFailed(werr)
		return nil, werr
	}

	// 竞速选定候选（commit 前可自由切换/重试/竞速，失败不向搭车方输出任何字节——
	// 此时搭车方还在等快照，会按 failed 广播降级）；全败按既有路径目标语义报错
	res, serr := s.selectCandidate(req, candidates, eff, target)
	if serr != nil {
		s.log.Warn("预取 blob 回源候选全败（路径目标无直连回退，已广播搭车订阅者降级）",
			dockerLogAttrs(dockerLogSourcePrefetch, labels.image, "rule", eff.Rule, "digest", digest,
				"target", truncate(target, 300), "last_error", serr)...)
		werr := fmt.Errorf("全部 url-redirect 候选失败，路径目标无直连回退（无完整原始 URL 可直连）: %w", serr)
		ent.finishFailed(werr)
		return nil, werr
	}
	if abBShard {
		// 扫描候选期间若 owner 被 A 抢走、门禁关闭或 ctx 取消：已打开的 res.body 立刻关闭，
		// 按正常让路跳过处理（不计候选失败/settleFailed/半截）。
		skipErr := error(nil)
		if ctx.Err() != nil {
			skipErr = ctx.Err()
		} else if o := chunkLevelMgr.ownerOf(key); o == nil || bOwner == nil ||
			o.runID != bOwner.runID {
			skipErr = errABOwnerConflict
		} else if o := chunkLevelMgr.ownerOf(key); o.level == levelB && !chunkLevelMgr.bGateOpen() {
			skipErr = errABGateClosed
		}
		if skipErr != nil {
			res.Close()
			res.settleAbandoned()
			ent.finishFailed(skipErr)
			return nil, skipErr
		}
	} else if eff.ChunkedDownloadMultiSourceAB && eff.ChunkedDownloadABScheduling {
		// 旧单流路径同样在候选扫描后复核归属/门禁，被隔离时立刻关闭已打开的 res.body。
		skipErr := error(nil)
		if ctx.Err() != nil {
			skipErr = ctx.Err()
		} else if chunkLevelMgr.ownerLevel(key) == levelA {
			skipErr = errABOwnerConflict
		} else if !chunkLevelMgr.bGateOpen() {
			skipErr = errABGateClosed
		}
		if skipErr != nil {
			res.Close()
			res.settleAbandoned()
			ent.finishFailed(skipErr)
			return nil, skipErr
		}
	}

	// 响应头快照 = 预取侧 commit 点：搭车方由此拿到 Content-Length / Content-Type /
	// Docker-Content-Digest 等响应头（res.header 构建后只读，直接共享引用）
	ent.setSnapshot(res.status, res.header, res.url)
	s.log.Info("预取 blob 流式下载开始（在途层可搭车）",
		dockerLogAttrs(dockerLogSourcePrefetch, labels.image, "rule", eff.Rule, "digest", digest,
			"candidate", truncate(res.url, 300),
			"status", res.status, "content_length", res.header.Get("Content-Length"),
			"check", eff.SuccessCheck)...)

	// 失败收尾：关闭上游、广播 failed 并移除 hub 条目、清理临时文件
	fail := func(cause error) (*cache.Entry, error) {
		res.Close() // 幂等：关闭连接、停看门狗、取消超时预算链
		ent.finishFailed(cause)
		return nil, cause
	}

	// 活跃下载进度登记（周期汇总，见 progress_summary.go）：响应头快照就绪（本路
	// commit 点）后即登记 source=prefetch，total 取 Content-Length（不可得则不输出
	// percent）；defer 注销——EOF 写缓存 / 失败 / panic 都不留幽灵条目。初始已下载
	// 字节取条目既有 written（登记时通常为 0），随后每写一块经 addBytes 累加
	prog := s.progressRegister(dockerLogSourcePrefetch, labels.image, labels.digest, req.Method, req.URL.Path,
		ent.writtenOf(), progressSummaryTotal(res.header))
	defer prog.unregister()
	prog.setPanelMeta(eff.HTTPProxy, blobTotalSourceUpstream, newRequestID())

	// 首块先行写入并广播（与客户端流式路径同一节拍：探测阶段已缓冲的首块直接入列）
	if len(res.first) > 0 {
		if err := ent.writeBroadcast(res.first); err != nil {
			return fail(fmt.Errorf("预取流式回源写临时文件失败（%s）: %w", res.url, err))
		}
		prog.addBytes(len(res.first)) // 活跃下载周期汇总累加
	}
	// 新引擎（总开关开启且 b-shard 开启）：预取 blob 走统一多源分片引擎（B 级）。
	chunkHandled := false
	if eff.ChunkedDownloadMultiSourceAB && eff.ChunkedDownloadBShardEnabled {
		handled, cerr := s.runPrefetchBlobChunkEngine(ctx, req, res, candidates, key, target, digest, labels, eff, ent,
			func(p []byte) error {
				if err := ent.writeBroadcast(p); err != nil {
					return err
				}
				prog.addBytes(len(p))
				return nil
			}, bOwner, prog)
		if handled {
			chunkHandled = true
			if cerr != nil {
				if errors.Is(cerr, errABOwnerConflict) || errors.Is(cerr, errABGateClosed) ||
					errors.Is(cerr, context.Canceled) || errors.Is(cerr, context.DeadlineExceeded) {
					// 正常让路/取消：不 keepPrefetchPartial、不 settleFailed、不按预取失败统计。
					res.Close()
					res.settleAbandoned()
					ent.finishFailed(cerr)
					s.log.Debug("预取 B 级引擎阶段正常让路跳过（owner 被 A 接管/门禁关闭/取消）",
						dockerLogAttrs(dockerLogSourcePrefetch, labels.image, "rule", eff.Rule, "digest", digest,
							"key", key, "candidate", truncate(res.url, 300), "err", cerr)...)
					return nil, cerr
				}
				if s.cfg != nil && s.cfg.GlobalDockerPartialResumeEnabled() {
					labels.sourceHost = partSourceHost(res.url)
					s.keepPrefetchPartial(disk, key, tmp.Name(), ent.writtenOf(), labels)
				}
				res.settleFailed()
				s.log.Error("预取分片回源失败（B 级；已广播搭车订阅者终止/降级，半截数据不入库）",
					dockerLogAttrs(dockerLogSourcePrefetch, labels.image, "rule", eff.Rule, "digest", digest,
						"candidate", truncate(res.url, 300),
						"status", res.status, "bytes", ent.writtenOf(), "err", cerr)...)
				return fail(fmt.Errorf("预取分片回源失败（%s）: %w", res.url, cerr))
			}
		}
	}
	// 旧路径（总开关关闭 / b-shard 关闭 / 不满足分片门槛）：单流读循环原样保留。
	// 上游读经 progressReader 记入看门狗：read-timeout（无新增数据超时）语义与客户端
	// 流式路径一致，慢速但持续传输的大 blob 不会被误砍；res.body 为 nil 表示探测期已到
	// EOF / 无实体响应（与 fetchViaCandidatesStreaming 的保护一致），直接走 EOF 收尾
	if !chunkHandled && res.body != nil {
		pr := &progressReader{r: res.body, wd: res.wd}
		buf := make([]byte, streamChunkSize)
		// 预取单流与 manifest 请求断开解耦，但保留 blob 独立任务 ctx 的 deadline/取消：
		// 超时能打断阻塞读（关闭上游连接）与限速等待，不能悬挂。
		streamCtx, cancelStream := context.WithCancel(ctx)
		defer cancelStream()
		// 单流路径同样在读取前绑定 A 接管停止钩子：claim 时已把 stop 回调挂在 owner 上，
		// 这里把单流取消函数挂进去，A 接管可立刻取消读取/关闭上游连接（不白耗带宽）。
		if bOwner != nil {
			bOwner.bindStreamCancel(cancelStream)
		}
		stopClose := context.AfterFunc(streamCtx, func() { res.Close() })
		defer stopClose()
		for {
			// 归属检测：被其它 run 抢走或已被 A 接管停止 → 按正常让路跳过（不计失败/不写缓存）。
			if bOwner != nil && bOwner.lostOrStopped() {
				return fail(errABOwnerConflict)
			}
			if streamCtx.Err() != nil {
				if bOwner != nil && bOwner.isStoppedForA() {
					return fail(errABOwnerConflict)
				}
				return fail(streamCtx.Err())
			}
			n, rerr := pr.Read(buf)
			if n > 0 {
				// 读取返回后再次检测归属：被 A 接管/抢走时不继续限速/写临时文件/广播。
				if bOwner != nil && bOwner.lostOrStopped() {
					return fail(errABOwnerConflict)
				}
				if terr := chunkNetRecvThrottle(streamCtx, int64(n)); terr != nil {
					if ctxErr := streamCtx.Err(); ctxErr != nil {
						if bOwner != nil && bOwner.isStoppedForA() {
							return fail(errABOwnerConflict)
						}
						return fail(ctxErr)
					}
					return fail(fmt.Errorf("预取流式回源限速等待取消（%s）: %w", res.url, terr))
				}
				if err := ent.writeBroadcast(buf[:n]); err != nil {
					return fail(fmt.Errorf("预取流式回源写临时文件失败（%s）: %w", res.url, err))
				}
				prog.addBytes(n) // 活跃下载周期汇总累加
			}
			if rerr != nil {
				if ctxErr := streamCtx.Err(); ctxErr != nil {
					if bOwner != nil && bOwner.isStoppedForA() {
						return fail(errABOwnerConflict)
					}
					return fail(ctxErr)
				}
				if errors.Is(rerr, io.EOF) {
					break // 完整读完：磁盘前缀即完整 body，半截数据不存在，可以入库
				}
				if bOwner != nil && bOwner.lostOrStopped() {
					return fail(errABOwnerConflict)
				}
				// blob 半截保留：读上游失败时把已下载前缀（临时文件内容）保留为半截文件
				//（仅全局开关开启；同目录 rename 零拷贝、进度不回退，见 partial_resume.go）。
				// 须在 fail（finishFailed 清理临时文件）之前改名——改名后旧临时文件名已
				// 不存在，finishFailed 的清理按 ErrNotExist 静默跳过，无副作用
				if s.cfg != nil && s.cfg.GlobalDockerPartialResumeEnabled() {
					labels.sourceHost = partSourceHost(res.url)
					s.keepPrefetchPartial(disk, key, tmp.Name(), ent.writtenOf(), labels)
				}
				// 读上游失败：广播 failed（半截数据绝不入库），Error 留痕
				// 候选成败结算：预取这一路没把 body 交完 = 该源失败（与客户端主路径同一
				// 口径，避免「头快身断」的源靠预取被记成功而永不降级）
				res.settleFailed()
				s.log.Error("预取流式回源读上游失败（已广播搭车订阅者终止/降级，半截数据不入库）",
					dockerLogAttrs(dockerLogSourcePrefetch, labels.image, "rule", eff.Rule, "digest", digest,
						"candidate", truncate(res.url, 300),
						"status", res.status, "bytes", ent.writtenOf(), "err", rerr)...)
				return fail(fmt.Errorf("预取流式回源读上游失败（%s）: %w", res.url, rerr))
			}
		}
	}
	if bOwner != nil {
		// 单流结束（含失败）后解除取消函数绑定；后续 finalize 期间的接管不再取消读上下文。
		bOwner.bindStreamCancel(nil)
	}
	res.Close()

	// 候选成败结算：body 已完整读完（干净 EOF）→ 记该源成功（连续失败清零、解除熔断；
	// 「头快身断」的源走不到这里，见上方读失败分支的 settleFailed）
	res.settleDelivered()

	// EOF：临时文件就是完整 body，作为流式 body 来源构造 Entry（不再 os.ReadFile 整份读回
	// 内存——1.32GiB 级 layer 的旧版读回本身就是一次内存峰值），复用既有缓存写入语义
	//（判据 / TTL 固化 / 日志 / 预取触发全复用——blob 目标非 manifest，
	// maybePrefetchImageLayers 内部静默返回）；写缓存日志按本路来源标注 source=prefetch
	//（预取写者，与客户端主路径区分）。临时文件归 hub 条目所有（订阅者可能仍在读前缀），
	// 因此 BodyStream.Temp=false：cache.Set 复制完成后只改指向、不删除该文件。
	// 任务超时/取消后绝不落盘（即使读到 EOF 也按取消处理）；归属复核：预取 side 的
	// 归属/activeB 由 prefetchOneBlob 外层持有至 finalize 之后，若期间已被 A 接管
	// （owner.runID 变化），放弃写缓存避免与 A 双写。
	if err := ctx.Err(); err != nil {
		ent.finishFailed(err)
		return nil, err
	}
	if bOwner != nil {
		if o := chunkLevelMgr.ownerOf(key); o == nil || o.runID != bOwner.runID {
			ent.finishFailed(errABOwnerConflict)
			return nil, errABOwnerConflict
		}
	}
	written := ent.writtenOf()
	entry := &cache.Entry{
		Status:     res.status,
		Header:     res.header,
		BodyStream: &cache.BodyStream{Path: tmp.Name(), Offset: 0, Size: written},
		StoredAt:   time.Now(),
		Source:     res.url,
		// 预取分片引擎可能由多源分片拼接内容；不标单一来源独占，避免多源摘要不符时
		// 误熔断单一健康候选（整文件 sha256/长度强校验仍兜底）。
		SourceExclusive: !chunkHandled,
	}
	finRes := s.finalizeFetchEntry(req, key, target, entry, eff, disk, dockerLogSourcePrefetch, partTok)
	if !finRes.Cached() {
		// 未写入缓存：不置 done（避免误报完成/误报落盘成功）；finishFailed 立即移除
		// hub 条目并清理预取临时文件（stale 也及时清理，不等 done linger）。
		if finRes.Stale() {
			s.log.Info("预取 blob 未写入缓存（缓存键已因删除失效，不置成功落盘）",
				dockerLogAttrs(dockerLogSourcePrefetch, labels.image, "rule", eff.Rule, "digest", digest,
					"key", key, "bytes", written, "reason", "deleted_generation_stale")...)
			ent.finishStale()
			prog.finish("未缓存")
			return nil, errPrefetchEntryStale
		}
		ferr := finRes.Error()
		if ferr == nil {
			ferr = errors.New("内容未通过成功判据或写缓存守卫")
		}
		ent.finishFailed(ferr)
		prog.finish("未缓存")
		return nil, fmt.Errorf("%w: %v", errPrefetchEntryNotCached, ferr)
	}

	// 缓存已原子落盘：置 done 并关闭订阅（搭车方收完 channel 缓冲内的最后增量即完整）；
	// 条目滞留 hub 一小段时间供并发 MISS 兜底检出「done → 直接 HIT」，到期自动移除
	ent.finishDone()
	prog.finish("完成") // 面板：预取完成的收尾统计
	return entry, nil
}

// writtenOf 读取已落盘字节数（日志观测用）。
func (e *prefetchStreamEntry) writtenOf() int64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.written
}

// subscriberCount 返回当前搭车订阅者数（e.mu 下 len(e.subs)）：续传执行方的宽限终止
// 判定用（见 partial_resume.go）——客户端断开且此刻无订阅者才启动宽限计时，到期仍无
// 订阅者才终止上游读取；宽限期内本数变正（新订阅者 subscribe 加入）即放弃终止。
func (e *prefetchStreamEntry) subscriberCount() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return len(e.subs)
}

// waitTerminal 轮询等待条目进入终态，返回终态与最终错误（running 时 err 为 nil）。
// 预取撞上「客户端/续传执行方已在途」的竞态窗口时用它等待在途那一路收场（见
// prefetchBlobStreaming）——不订阅、不搭车（预取只关心缓存最终是否写盘），等待期间
// 条目的 failed/done 广播照常发生（搭车订阅者不受影响）。用轮询而非 changed 通道等待：
// changed 是 close-once 广播，响应头快照就绪（setSnapshot）就已把它消费关闭，终态无法
// 再次唤醒；而该等待仅在 flight 窗口外的极小竞态触发，100ms 轮询的状态读取成本
//（单 mutex 读）远低于引入第二套终态广播通道的复杂度。ctx 取消（预取任务超时）与
// timeout 兜底立即返回（可能仍为 running，调用方按超时自行继续既有路径）。
func (e *prefetchStreamEntry) waitTerminal(ctx context.Context, timeout time.Duration) (prefetchStreamState, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		st, err := e.terminal()
		if st != prefetchStreamRunning {
			return st, err
		}
		select {
		case <-ctx.Done():
			return e.terminal() // 任务取消/超时：返回当前状态（可能仍 running）
		case <-timer.C:
			return e.terminal() // 兜底上限到：返回当前状态（可能仍 running）
		case <-time.After(prefetchHubWaitPollInterval):
			// 轮询间隔后重查终态
		}
	}
}

// logSourceOf 返回条目所属链路的日志来源：按登记时的执行方来源标注（origin）——
// 续传条目归 resume、预取条目归 prefetch、客户端流式回源条目归 client。写侧 hub 事件
//（广播摘除订阅者 / 临时文件清理）由写者（客户端/预取/续传执行方）触发，按写者来源
// 标注；搭车侧的日志由搭车调用点统一标 ridealong（见 tryServeFromPrefetchHub）。
func (e *prefetchStreamEntry) logSourceOf() string {
	if e.resume {
		return dockerLogSourceResume
	}
	if e.origin == dockerLogSourceClient {
		return dockerLogSourceClient
	}
	return dockerLogSourcePrefetch
}
