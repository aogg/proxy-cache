// chunkmerge.go —— 真分片下载（P2-1）的「有序合并与背压」半边。
//
// 分片调度器（chunkfetch.go）把同一候选 URL 的剩余区间切成 K 段、并发拉取；本文件负责
// 把这些**乱序到达**的分片字节按绝对偏移严格有序地交给 stream.go 的 writeOut（写客户端
// + 累积缓冲 + 进度/采样）——无空洞、无重复、游标只前进。
//
// 设计要点：
//   - 每片一个 FIFO 缓冲，上限 chunkBufferLimit（1MB）：分片计划保证各片区间互不重叠、
//     正好铺满剩余区间，所以「持有游标所在偏移的片」读一块写一块即天然有序；乱序到达的
//     片只在自己的缓冲里等，绝不提前写出去（提前写 = 把后面的字节放到错误位置）。
//   - 背压：某片缓冲满 1MB 就暂停读该路上游（TCP 接收窗口随之收敛，上游自动放缓），
//     内存上界 = 分片路数 × 1MB（路数上限 8 → 8MB），与对象体积无关。合并循环每消费一块
//     就 Broadcast 唤醒等空间的读取协程。
//   - 等待与唤醒：生产者（lane）与消费者（merge）共用一个 sync.Cond；另有 200ms 的
//     周期 Broadcast 兜底（跑周期任务：进度日志、自适应结算，也防单 token 漏唤醒）。
//   - 头部阻塞：当前片的上游极慢时，游标停在该片，后面各片最多各存 1MB——这是「有序输出」
//     的固有代价（不是 bug）；收敛手段在分片计划（片大小）与自适应并发（不再盲加路）。
//   - 客户端断开即停：合并循环每次写后检查 clientGone，为真立即 abortAll 关闭全部分片
//     上游连接并返回 errClientDisconnected（复用既有「断开即停」语义，绝不再读上游填缓存）。
//
// 与 slowMerger（slowdownload.go）的关系：两者都做「有序合并 + 背压 + 断开即停」，但数据
// 模型不同——slowMerger 的各源区间**互相重叠**（都从同一偏移赛跑，需要剪枝与逐字节对账），
// 本文件的分片区间**互不重叠且铺满**（不需要剪枝，需要的是「片边界推进 + 片内失败续拉」）。
// 不复用 slowMerger 是为了不把「重叠对账」的复杂度带进分片路径，也不改动已上线稳定的
// 多源合并器。

package proxy

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"proxy-cache/config"
)

// 真分片下载的内部常量（合并与背压侧）。
const (
	// chunkBufferLimit 单片 FIFO 缓冲上限（字节）：缓冲满即暂停读该路上游。内存上界 =
	// 分片路数 × 1MB，与对象体积无关（性能红线：绝不把整段内容读进内存）。
	chunkBufferLimit = 1 << 20
	// chunkReadBufSize 单次从上游读的块大小（64KB）：与 YunX 的读缓冲同量级，
	// 既不让单个缓冲块过大，也不至于产生海量小读。
	chunkReadBufSize = 64 << 10
	// chunkMergeTick 合并循环的周期节拍：跑周期任务（进度日志、自适应结算）并兜底唤醒。
	chunkMergeTick = 200 * time.Millisecond
	// chunkWatchdogTouch 背压暂停期间重置 read-timeout 看门狗的最小间隔：暂停是「我们主动
	// 不收」而不是「上游静默」，绝不能让看门狗把活着的连接砍掉（真断流会在下次 Read 暴露）。
	chunkWatchdogTouch = time.Second
	// chunkWinnerMaxLanes winner 模式的并发上限硬钳制：8。
	// winner 模式只有胜者源（全部分片打同一 URL），配置缺省 max-concurrency=16 若直接生效
	// 就是「默认 16 路压同一 URL」——与旧版默认 8 的行为不一致（旧版缺省上限就是 8）。
	// 多源分片（multi）不受本钳制：它的真实上限由「源数 × per-source」决定。
	chunkWinnerMaxLanes = 8
)

// errChunkAborted 本流已被终止（客户端断开 / 分片失败 / Range 被忽略后放弃）。
var errChunkAborted = errors.New("分片下载已终止")

// errChunkAbandoned 该片已作废（回退单流后其余片全部作废，不允许再被合并游标选中）。
var errChunkAbandoned = errors.New("分片已作废")

// errChunkYield 后片 lane 主动让路：合并游标所在的片还没有 lane 在拉，而本 lane 正在拉
// 一个更靠后的片——继续占着并发会形成「后片把缓冲填满、前片没人拉」的死锁。让路 = 本片
// 重新排队（已收字节保留），由 laneExit 补出的新 lane 优先领取游标所在的片。
var errChunkYield = errors.New("分片让路给游标所在的片")

// errChunkGuardMismatch 非胜者源的分片前 64KB 与胜者源同偏移字节不一致（内容一致性红线：
// 该源内容与胜者不同，该片作废并换源，绝不能拼进客户端流或缓存）。
var errChunkGuardMismatch = errors.New("跨源对账不一致")

// errChunkSourcePruned 该片当前绑定的源已在「预探测按实测吞吐收敛」中被剔除：本 lane 立即
// 收手把该片（从 received 续拉）交还队列，由快源接着拉——绝不在被判慢的源上继续占带宽。
var errChunkSourcePruned = errors.New("源已被预探测收敛剔除")

// errChunkFallbackPending 「Range 被忽略，需要立即回退胜者单流」的内部信号：
// takeBlock 在等待过程中也必须能把这个信号交回合并循环（否则游标会一直等一个永远不会
// 有数据的片）。它不是失败——合并循环据此调用 activateFallback 后继续。
var errChunkFallbackPending = errors.New("需要回退胜者单流")

// chunkTaskState 一片分片的生命周期状态（run.mu 下读写）。
type chunkTaskState int

const (
	// chunkTaskPending 尚未分配给任何 lane（分片计划刚建 / 回退单流时追加的尾片）。
	chunkTaskPending chunkTaskState = iota
	// chunkTaskRunning 有 lane 正在（或曾经）拉取该片。
	chunkTaskRunning
	// chunkTaskDone 该片全部字节已读入缓冲（received == length，缓冲可能尚未被消费完）。
	chunkTaskDone
	// chunkTaskFailed 该片无法交付（重试耗尽 / 被终止 / 已作废），游标走到这里即失败。
	chunkTaskFailed
	// chunkTaskVerifying work-stealing 模式：该块已读完，正在后台校验线程池校验
	// （校验通过才解锁按序交付；校验失败整块重下）。
	chunkTaskVerifying
)

// chunkTask 一片分片：闭区间 [start,end]，与相邻片首尾相接、互不重叠。
type chunkTask struct {
	// index 分片序号（0 起；0 号片由胜者既有连接负责出数）。
	index int
	// start / end 该片的绝对偏移闭区间（含 end）。
	start int64
	end   int64
	// buf 已读入、尚未写给客户端的字节块（按偏移连续；首块偏移 = start+received-bufBytes）。
	buf [][]byte
	// bufBytes buf 内总字节数（背压判据）。
	bufBytes int
	// received 已从上游读入缓冲的字节数（相对 start）：任何重试/续拉都从这里继续，
	// 绝不回退、绝不重复（已发字节不回退的唯一保证）。
	received int64
	// state 生命周期状态。
	state chunkTaskState
	// err 终态错误（state=chunkTaskFailed 时有效）。
	err error
	// attempts 已失败的尝试次数（达 chunkMaxAttempts 即终态失败）。
	attempts int
	// slowRequeues 该片因「慢」被看门狗换源的次数（chunkslow.go）：达到
	// chunkSlowShardMaxRequeues 后看门狗对该片收手，回到既有失败/重试/回退语义——
	// 这是「所有源都慢」时不 livelock 的唯一保证。
	slowRequeues int
	// usedWinner 是否已用胜者既有连接拉过该片（只有 0 号片会置 true，保证只接管一次）。
	usedWinner bool
	// res 当前活体上游连接（断开终止 / 回退单流据此关闭；pending 时为 nil）。
	res *probeResult
	// abandoned 已作废（回退单流后其余片全部作废，taskAt 跳过它们）。
	abandoned bool
	// fallbackTail 是否是「回退胜者单流」时追加的单流尾片：它拿到的 200 才是真正
	// 「上游彻底不支持 Range」的证据（普通分片的 200 只在回退前有意义）。
	fallbackTail bool
	// source 当前负责该片的源（多源分片；winner 模式恒为胜者源）；pending 时为 nil。
	// 源被剔除后由 run 重新分配给其它源。
	source *chunkSource
	// guardMu 保护 guardCache（每片最多 chunkGuardCacheSlots 个偏移；换源续拉时不同 lane
	// 会按不同偏移取 guard，必须按偏移缓存而不是「每片一次」）。
	guardMu sync.Mutex
	// guardCache 按绝对偏移缓存的胜者源 guard 字节（最多 chunkGuardCacheSlots 项，FIFO
	// 覆盖最早项）：received>0 换源续拉时按 start+received 取 guard，绝不拿片起点字节乱比。
	guardCache []chunkGuardEntry
	// owned 当前有 lane 持有/正在拉取该片（run.mu 保护）：合并游标需要该片时据此判断
	// 「是有人在拉」还是「必须补一路/让后片 lane 让路」。领取置 true，重新排队置 false。
	owned bool
	// verifying / verified work-stealing 后台校验状态（run.mu 保护）：只有 verified=true
	// 的块才允许被合并游标按序交付；校验失败清空缓冲并整块重下。
	verifying bool
	verified  bool
	// wsSlot 该块是否持有本 run 的全局缓冲槽（run.mu 保护）：读块前 acquire，游标按序
	// 消费完/重排/校验失败/终止时 release；校验中/待交付期间槽一直由该块持有。
	wsSlot bool
	// wsWorker 领取/处理该块的 work-stealing worker id（0 = 未启用/未知）。
	wsWorker int
	// tailRacing 该块正在尾部竞速（避免重复进入竞速流程）；tailRaceTries 竞速全失败次数
	// （达到上限后回落普通 lane 拉取，避免尾块在坏源上无限竞速）；tailRaceSources 本次
	// 竞速实际参与源数（日志用，run.mu 保护）。
	tailRacing      bool
	tailRaceTries   int
	tailRaceSources int
	// fallbackStream 该任务已进入「回退胜者单流」语义（终点延到 planEnd 或追加的单流尾片）：
	// work-stealing 后台校验不拦它（否则整段剩余内容都要攒齐才能校验，破坏有界内存），
	// 仍按既有单流读一块交付一块语义，最终整文件 sha256+长度强校验兜底。
	fallbackStream bool
	// shardIndex 所属分片序号（多源分片 A/B 新引擎两层模型：块完全落在所属分片内；
	// 旧路径为 0/未使用）。
	shardIndex int
	// resliceGen 网格代数（原计划 0；A 卡顿再分片产生的新网格递增；合并时重叠区优先
	// 使用高代数的任务驱动游标）。
	resliceGen int
}

// length 该片的字节数（闭区间）。
func (t *chunkTask) length() int64 { return t.end - t.start + 1 }

// appendLocked 把一块字节追加进该片缓冲并推进 received（run.mu 下调用）。
// 追加量超出该片剩余长度属「上游多给了字节」（声明不可信），返回错误且不追加。
func (t *chunkTask) appendLocked(p []byte) error {
	if len(p) == 0 {
		return nil
	}
	if t.received+int64(len(p)) > t.length() {
		return fmt.Errorf("上游多给了字节：片 [%d-%d] 已收 %d 字节，本次又 %d 字节",
			t.start, t.end, t.received, len(p))
	}
	chunk := make([]byte, len(p))
	copy(chunk, p)
	t.buf = append(t.buf, chunk)
	t.bufBytes += len(chunk)
	t.received += int64(len(chunk))
	return nil
}

// chunkStream 一片分片当前尝试的上游数据通道快照。
//
// 必须在把 res 登记进 run（对 abortAll / 周期任务可见）之前从 probeResult 上一次性取出：
// probeResult.Close 会把 res.body 置 nil，登记之后再读 res.body 就构成数据竞争；快照之后
// 本结构只读自己的字段，与 Close 完全无竞争（与 slowdownload.go 的 slowSource.body 同一做法）。
type chunkStream struct {
	// res 上游探测结果（连接所有权；Close 幂等）。
	res *probeResult
	// body 快照后的活体响应体（nil = 无剩余数据）。
	body io.Reader
	// wd 快照后的 read-timeout 看门狗（背压暂停期间周期性重置）。
	wd *progressWatchdog
	// first 探测阶段已读到的首块（尚未写入客户端；胜者连接为空——其首块已由 writeFirst 写出）。
	first []byte
	// eof 探测阶段是否已到 EOF（first 之后无剩余数据）。
	eof bool
}

// chunkDownloadRun 一次真分片下载的运行态：分片计划 + 有序合并游标 + 自适应控制器。
type chunkDownloadRun struct {
	// ---- 构造后只读（无并发写） ----
	// s Server（日志/回源底层）。
	s *Server
	// r 客户端请求（建分片 Range 请求时复用请求头白名单 / token dance / 候选级超时）。
	r *http.Request
	// cand 胜出候选（winner 模式下分片全部打它；multi 模式下它是 0 号片/回退单流的
	// 来源，同时也参与常规分片分配）。
	cand candidate
	// candidates 展开后的全部候选（多源分片的源池来源；只读）。
	candidates []candidate
	// sources 可用源池（winner 模式只有胜者源；multi 模式按候选速度评分排序，
	// 排除 selfRef / 熔断中 / 已判不支持 Range 的源）。
	sources []*chunkSource
	// pool 源选择器（round-robin + 单源在飞上限）。
	pool *chunkSourcePool
	// sourcesMode winner / multi（日志与行为分支）。
	sourcesMode string
	// perSource 慢层（旧语义）单源在飞分片上限：chunked-download-per-source（默认 1，
	// [1,4]）；winner 模式忽略。
	perSource int
	// fastPerSource 快层单源在飞上限：chunked-download-fast-per-source（默认 4）。
	// 这是 P0-4 的核心：multi 模式此前被 per-source=1 钉成「源数×1 路」，打不过 winner
	// 的 8 路；分层后快层可放大到 4，慢层仍硬钉 perSource。
	fastPerSource int
	// slowTierEnabled 慢层总开关（chunked-download-slow-tier-enabled，默认 false）。
	// 关闭时慢源保留在池里但不派片（容量不计），行为等价于旧的 slow_probe 剔除。
	slowTierEnabled bool
	// slowMaxLanes 慢层总在飞上限（chunked-download-slow-tier-max-lanes，默认 2；
	// 0 = 沿用默认 2——关闭慢层请用 chunked-download-slow-tier-enabled: false）。
	slowMaxLanes int
	// maxSources 多源分片源池收敛后的源数上限（chunked-download-max-sources，胜者源始终
	// 保留、不占这 N 个名额）：预探测全部结束后按 probeBps 排名只留前 N 个（见 chunkprobe.go）。
	maxSources int
	// shardSize / firstShardSize 本次实际分片大小（已钳制到 [3MB,100MB]）。
	shardSize      int64
	firstShardSize int64
	// shardRace 首分片竞速开关（竞速策略A）。
	shardRace bool
	// rangeProbe 是否允许 Range 探测（胜者未声明 Range 时用一条 Range 请求实测）。
	rangeProbe bool
	// eff 本请求生效配置。
	eff config.Options
	// labels docker 日志统一标签（image/digest）。
	labels dockerLogInfo
	// logSource 日志 source 值（client / resume）。
	logSource string
	// target 请求目标（日志）。
	target string
	// planStart 分片计划的绝对起点（= 胜者起点 + 已写给客户端的字节数）。
	planStart int64
	// planEnd 分片计划的绝对终点（含）= 对象总长-1。
	planEnd int64
	// total 对象总长（Content-Range 总长校验用）。
	total int64
	// adaptive 自适应并发控制器（nil = 固定并发，不增不减）。
	adaptive *chunkAdaptive

	// ---- mu 保护的可变状态 ----
	// mu 保护 tasks / 游标 / lane 计数 / 窗口统计（lane 与合并循环并发）。
	mu sync.Mutex
	// cond 生产者/消费者共用条件变量（缓冲满等待 / 新数据唤醒 / 终止唤醒）。
	cond *sync.Cond
	// tasks 全部分片（按 index 升序；回退单流可能追加一条尾片）。
	tasks []*chunkTask
	// next 合并游标：下一个期望写给客户端的绝对偏移。
	next int64
	// assign 下一个待分配给 lane 的片下标。
	assign int
	// requeued 被重新排队的片（源被剔除/换源后尚未拉完的片）：优先于 assign 领取，
	// 保证「某源坏掉只把它的分片重新分配给其它源」而不是留下空洞。
	requeued []*chunkTask
	// active 当前活跃 lane 数。
	active int
	// desired 期望 lane 数（固定并发 = 初始路数；自适应 = 控制器当前路数）。
	desired int
	// aborted 是否已终止（终止后 lane 一律收手、合并循环返回错误）。
	aborted bool
	// abortReason 终止原因（日志）。
	abortReason string
	// fatalErr 终态失败原因（lane 判定失败时置，合并循环优先返回它）。
	fatalErr error
	// winnerTask 0 号片（胜者既有连接负责的片）；无胜者连接时为 nil。
	winnerTask *chunkTask
	// winner 尚未被接管的胜者既有连接（接管后置 nil，绝不复用第二次）。
	winner *probeResult
	// rangeIgnored 某片收到 200（上游忽略 Range），需要放弃分片模式。
	rangeIgnored bool
	// rangeIgnoredBy 触发 rangeIgnored 的片下标（日志）。
	rangeIgnoredBy int
	// fallbackActive 已进入「回退胜者单流」模式（此后再忽略 Range 只能终止）。
	fallbackActive bool
	// needFallback 可用源已全部被剔除（不支持 Range / 连续失败）：合并循环据此立即回退
	// 胜者单流继续（已发字节不回退、不重复）。
	needFallback bool
	// fallbackSrc 回退胜者单流时使用的专用源（胜者候选的连接配置；不在源池里，因此即使
	// 源池已全被剔除，回退尾片仍能有一条 lane 去拉它）。
	fallbackSrc *chunkSource
	// windowStart / windowBytes / windowRecv / windowFailures 自适应窗口统计（每个窗口
	// 结算后清零）。windowRecv = 本窗口从上游读入的字节（P0-1 的速率口径：链路/源/背压的
	// 真实吞吐）；windowBytes = 本窗口按序写给客户端的字节（仅日志对照，不参与自适应）。
	windowStart    time.Time
	windowBytes    int64
	windowRecv     int64
	windowFailures int
	// guardWarned guard 不可用的 Warn 只输出一次（胜者不支持 Range 时每个分片边界都会
	// 触发，逐片 Warn 会把日志刷爆）。
	guardWarned bool
	// recvTotal 全部分片从上游读入缓冲的累计字节数（慢分片看门狗的「全局聚合速率」采样源；
	// appendBlock 里累加，chunkslow.go 的 globalAggBpsLocked 读取）。
	recvTotal int64
	// netRecvTotal / netEffTotal 本条下载（本 run）从上游 socket 接收 / 按序有效交付的
	// 累计字节：完成日志的「本层」口径。进程级计数器（netrecv.go）在多并发下载时会互相
	// 污染，绝不能当本层指标；这里只在 noteRecv/noteWritten 里累加（run.mu 保护）。
	netRecvTotal int64
	netEffTotal  int64
	// aggSampleAt / aggSampleBytes / aggBps 全局聚合速率的滑动采样（chunkslow.go）。
	aggSampleAt    time.Time
	aggSampleBytes int64
	aggBps         float64
	// clientGone 客户端断开判定（merge 启动时设置，只有合并循环 goroutine 读它）：
	// 让 takeBlock 在「等待上游数据」期间也能及时停止，而不是等数据到了才发现要写失败。
	clientGone func() bool

	// ---- work-stealing 新调度模式（默认关闭；chunked-download-work-stealing=true） ----
	// wsMode 是否启用 work-stealing 调度（默认 false = 完全走既有调度）。
	wsMode bool
	// ws work-stealing 队列（本地窗口 + 窃取）；nil = 未启用。
	ws *wsScheduler
	// wsBlockSize 本次 work-stealing 块大小（默认 512KB）。
	wsBlockSize int64
	// wsWindow 每 worker 本地预取窗口。
	wsWindow int
	// wsSparse 运行内稀疏块状态（已校验通过的块位图/摘要；不持久化到 .part）。
	wsSparse *wsSparseState
	// wsVerify 是否启用后台校验线程池；verifyThreads 线程数（1~4）；verifyBlockSize 物理校验块大小。
	wsVerify        bool
	verifyThreads   int
	verifyBlockSize int64
	// verifier 运行期校验配置快照（不可变，worker 并发只读）。
	verifier wsVerifier
	// verifyPool 后台校验线程池（merge 启动/退出）。
	verifyPool *wsVerifyPool
	// wsVerifyFailed 后台校验失败次数（观测）。
	wsVerifyFailed int
	// wsBufLimit / wsBufUsed work-stealing 本 run 全局缓冲槽上限与已占用槽数（run.mu 保护）：
	// 默认 maxLanes+2、上限 64；游标块保留一个槽位防死锁；校验中/待交付块同样占槽。
	wsBufLimit int
	wsBufUsed  int
	// tailRace 尾部竞速开关；tailRaceBlocks 参与的末尾块数；tailRaceCancels 客户端断开/终止
	// 时取消竞速上下文；tailRaceWG 追踪全部竞速副本与 drain 协程（merge 返回前 cancel+wait，
	// 确保 quota 归还、无 goroutine/连接泄漏）；tailRaceStopped 收口后禁止再登记新竞速协程；
	// wsTailRaces 竞速次数（观测）。
	tailRace        bool
	tailRaceBlocks  int
	tailRaceCancels map[*chunkTask]func()
	tailRaceWG      sync.WaitGroup
	tailRaceStopped bool
	wsTailRaces     int

	// ---- 多源分片 + A/B 分层 + 竞速策略A（总开关 chunked-download-multi-source-ab） ----
	// ab 新引擎状态；nil = 总开关关闭（旧路径逐字节不变）。
	ab *abEngine
	// abSlowNormalize A 卡顿 60% 是否按公平份额归一化（默认 false=字面 0.60×v_avg）。
	abSlowNormalize bool
	// quotaKind 本 run 请求的账本票类型（A 客户端 / B 预取；旧路径恒为 A）。
	quotaKind quotaKind
	// limitCtxVal 当前 run 的限速等待取消上下文（合并循环启动时创建；abort/close 时取消，
	// 保证限速等待可被客户端断开/抢占/暂停立即唤醒）。原子指针避免读路径加锁/竞争。
	limitCtxVal atomic.Pointer[context.Context]
	// baseCtxVal 本 run 的独立父上下文（预取 blob 任务 ctx，含独立超时/取消；nil 时用
	// WithoutCancel(r.Context())）。原子指针避免读路径加锁/竞争。
	baseCtxVal  atomic.Pointer[context.Context]
	cancelLimit context.CancelFunc
	// notifyLevel 是否需要通知 levelManager 统计变更（reslice/完成等；避免持 run.mu 调用）。
	levelStatsDirty bool
	// abRaceNext / abRaceCancels 策略A竞速取消函数登记（A 抢占 B 时立即回收冗余竞速）。
	abRaceNext    uint64
	abRaceCancels map[uint64]context.CancelFunc
	// abRaceWG 追踪策略A竞速协程（merge 返回前等待全部退出，无 goroutine/连接/票泄漏）。
	abRaceWG sync.WaitGroup
	// abRaceStopped merge 收口开始后置位（run.mu 保护）：禁止再登记策略A竞速协程，
	// 保证 Wait 不会与 Add 并发（WaitGroup misuse / data race）。
	abRaceStopped bool
	// ---- 面板快照状态（run.mu 保护；见 panel_chunk.go） ----
	// panelEvents 面板事件环形缓冲（cap 256）：策略事件（闸门放行/竞速胜负/换源/剔除/
	// 再分片/尾竞速/等级登记/完成）按发生顺序存最近 256 条——进行中块「最近事件」取末 2 条，
	// 收尾「事件线」全量带折叠。ab==nil 时恒空（总开关关闭零开销）。
	panelEvents []chunkPanelEvent
	// panelEventsTotal 事件累计入队总数（含被环形缓冲挤出的最早事件）：收尾事件线的
	// 「…省略 N 条」按真实总数计算，不因缓冲截断失真（审查 P2-1）。
	panelEventsTotal int
	// panelSteals 全局窃取次数（面板口径）：与逐片 shard.stolen 严格 1:1（同一计数点
	// notePanelStealLocked），保证分表明细逐片「被窃N」之和恒等于本值。
	panelSteals int
	// tailRaceWinBlock / tailRaceWinLanes 尾部竞速真实胜出登记（commitTailRaceWinner
	// 成功提交时写入，run.mu 保护）：分片统计行「尾部竞速 N 块（#块号 M 路胜出）」出处
	// （审查 P2-3 措辞对齐修订版样例；lanes==0 = 尚无胜出记录）。
	tailRaceWinBlock int
	tailRaceWinLanes int
}

// newChunkDownloadRun 创建一次分片下载运行态：
//   - planStart/planEnd 为剩余区间（planEnd = total-1，含）；
//   - candidates 为展开后的全部候选（多源源池从这里构建；winner 模式只用胜者）；
//   - laneCount 初始路数、maxLanes 自适应上限（配置层面已钳制，multi 模式再按
//     「可用源数 × 单源在飞上限」收窄）；
//   - adaptive=false 时固定 laneCount 路（不增不减），true 时由 chunkAdaptive 按窗口调整。
//
// 分片计划（不再「按并发数均分」）：把 [planStart, planEnd] 按 shard-size 切成多个任务
// （首片用 first-shard-size），lane 从任务队列领取——任务数可上百，但未领取的任务不分配
// 任何缓冲（内存上界 = 实际在飞 lane 数 × 1MB）。
func newChunkDownloadRun(s *Server, r *http.Request, cand candidate, candidates []candidate, eff config.Options,
	labels dockerLogInfo, logSource, target string, winner *probeResult,
	planStart, planEnd, total int64, laneCount, maxLanes int, adaptiveOn bool) *chunkDownloadRun {
	// 多源分片 + A/B 分层新引擎总开关（默认 false；关闭时旧路径逐字节不变）。
	abMode := eff.ChunkedDownloadMultiSourceAB
	abShardEnabled := abMode && eff.ChunkedDownloadMultiSourceShard
	// 新引擎开启且 multi-source-shard 打开时，源池按 multi 语义构建（不再只依赖
	// chunked-download-sources==multi：winner 配置下只要总开关+子开关打开也能多源分片；
	// 旧路径（abMode=false）保持原 sources 语义不变）。
	sourceEff := eff
	if abShardEnabled && !eff.ChunkedSourcesMulti() {
		sourceEff.ChunkedDownloadSources = config.ChunkedDownloadSourcesMulti
	}
	sourcesMode := config.ChunkedDownloadSourcesWinner
	if sourceEff.ChunkedSourcesMulti() {
		sourcesMode = config.ChunkedDownloadSourcesMulti
	}
	firstSize, regularSize := resolveChunkShardSizes(eff, total)
	sources := buildChunkSources(s, candidates, cand, sourceEff)
	perSource := eff.ChunkedDownloadPerSource
	if perSource <= 0 {
		perSource = config.DefaultChunkedDownloadPerSource
	}
	if perSource > 4 {
		perSource = 4
	}
	// 快层单源上限（P0-4）：默认 4，允许 [1, 8]。它替代旧行为里的 per-source 用于快层派片，
	// 修的是 multi 模式「3 源 × per-source=1 = 只有 3 路、打不过 winner 8 路」的天花板。
	fastPerSource := eff.ChunkedDownloadFastPerSource
	if fastPerSource <= 0 {
		fastPerSource = config.DefaultChunkedDownloadFastPerSource
	}
	if fastPerSource < config.ChunkedDownloadFastPerSourceMin {
		fastPerSource = config.ChunkedDownloadFastPerSourceMin
	}
	if fastPerSource > config.ChunkedDownloadFastPerSourceMax {
		fastPerSource = config.ChunkedDownloadFastPerSourceMax
	}
	// 慢层（P0-4）：默认关闭；关闭时慢源保留但不派片。maxLanes<=0 按
	// DefaultChunkedDownloadSlowTierMaxLanes（2）处理（统一语义：0 = 沿用默认 2；
	// 要关闭慢层请显式配 chunked-download-slow-tier-enabled: false）。
	slowTierEnabled := eff.ChunkedDownloadSlowTierEnabled
	slowMaxLanes := eff.ChunkedDownloadSlowTierMaxLanes
	if slowMaxLanes <= 0 {
		slowMaxLanes = config.DefaultChunkedDownloadSlowTierMaxLanes
	}
	if slowMaxLanes > config.ChunkedDownloadSlowTierMaxLanesMax {
		slowMaxLanes = config.ChunkedDownloadSlowTierMaxLanesMax
	}
	winnerOnly := sourcesMode != config.ChunkedDownloadSourcesMulti
	// AB 新引擎的配置并发上限（多源/单源容量都不得超过它；单可用源时允许用到它，
	// 不再被 fastPerSource=4 硬卡到 4，与 winner 模式 8 路对齐）。
	configuredMaxLanes := maxLanes
	// winner 模式：只有胜者源（全部分片打同一 URL），实际并发上限钳到 chunkWinnerMaxLanes
	//（8）——配置缺省 16 是给多源分片的，直接用到 winner 模式会变成「16 路压同一 URL」，
	// 与旧版行为不一致（旧版缺省上限就是 8）。显式配置更小的上限仍然生效。
	if winnerOnly {
		if maxLanes > chunkWinnerMaxLanes {
			maxLanes = chunkWinnerMaxLanes
		}
		if laneCount > maxLanes {
			laneCount = maxLanes
		}
	}
	// multi 模式：真实并发上限 = min(配置上限, 可用源数 × 快层单源上限)，初始路数也按
	// 同一容量收敛；容量只有 1 时关闭自适应（1 路没有「加路」空间，也绝不能把多路压
	// 在同一源上）。慢层容量在源被降层后才计入（新建时全部源都是 fast）。
	// AB 新引擎特例：只有 1 个可用源（如源池收敛后只剩胜者）时，胜者容量允许到
	// max-concurrency，不再被 fastPerSource=4 硬卡成 4 路。
	if !winnerOnly {
		capacity := len(sources) * fastPerSource
		if abMode && len(sources) == 1 && configuredMaxLanes > capacity {
			capacity = configuredMaxLanes
		}
		if abMode && configuredMaxLanes > 0 && capacity > configuredMaxLanes {
			capacity = configuredMaxLanes
		}
		if capacity < 1 {
			capacity = 1
		}
		if maxLanes > capacity {
			maxLanes = capacity
		}
		if laneCount > capacity {
			laneCount = capacity
		}
		if laneCount < 2 && capacity >= 2 {
			laneCount = 2
		}
		if laneCount < 1 {
			laneCount = 1
		}
		if maxLanes < laneCount {
			maxLanes = laneCount
		}
		if capacity == 1 {
			adaptiveOn = false
		}
	}
	wsMode := eff.ChunkedDownloadWorkStealing || abMode
	wsBlockSize := eff.ChunkedDownloadBlockSize
	if wsBlockSize <= 0 {
		wsBlockSize = config.DefaultChunkedDownloadBlockSize
	}
	if wsBlockSize < config.ChunkedDownloadBlockSizeMin {
		wsBlockSize = config.ChunkedDownloadBlockSizeMin
	}
	if wsBlockSize > config.ChunkedDownloadBlockSizeMax {
		wsBlockSize = config.ChunkedDownloadBlockSizeMax
	}
	var ranges []chunkRange
	var abShards []chunkRange
	var abBlocks []plannedBlock
	if abMode {
		// 新引擎两层模型：分片层（≥3MB、[3MB,100MB]、<3MB 不分片）+ 块层（块完全落在
		// 所属分片内，work-stealing 块不得绕过 3MB 分片下限）。
		abShards = planChunkTasks(planStart, planEnd, firstSize, regularSize)
		abBlocks = planShardBlocksWithRace(abShards, wsBlockSize,
			eff.ChunkedDownloadRaceStrategyAEnabled && abShardEnabled, eff.ChunkedDownloadRaceStrategyARatio)
		ranges = make([]chunkRange, len(abBlocks))
		for i, b := range abBlocks {
			ranges[i] = chunkRange{start: b.start, end: b.end}
		}
	} else if wsMode {
		// work-stealing 新调度模式：按 block-size 均匀切块（默认 512KB；可调大适配生产
		// 34MB/8 路链路），不再受旧分片 [3MB,100MB] 下限约束；区间完整性红线不变。
		ranges = planWorkStealingBlocks(planStart, planEnd, wsBlockSize)
		firstSize = wsBlockSize
		regularSize = wsBlockSize
	} else {
		ranges = planChunkTasks(planStart, planEnd, firstSize, regularSize)
	}
	tasks := make([]*chunkTask, 0, len(ranges))
	for i, rg := range ranges {
		t := &chunkTask{index: i, start: rg.start, end: rg.end, state: chunkTaskPending}
		if abMode && i < len(abBlocks) {
			t.shardIndex = abBlocks[i].shardIndex
		}
		tasks = append(tasks, t)
	}
	maxSources := eff.ChunkedDownloadMaxSources
	if maxSources <= 0 {
		maxSources = config.DefaultChunkedDownloadMaxSources
	}
	if maxSources < config.ChunkedDownloadMaxSourcesMin {
		maxSources = config.ChunkedDownloadMaxSourcesMin
	}
	if maxSources > config.ChunkedDownloadMaxSourcesMax {
		maxSources = config.ChunkedDownloadMaxSourcesMax
	}
	run := &chunkDownloadRun{
		s: s, r: r, cand: cand, candidates: candidates, eff: eff, labels: labels,
		logSource: logSource, target: target,
		sources: sources, sourcesMode: sourcesMode, perSource: perSource,
		fastPerSource: fastPerSource, slowTierEnabled: slowTierEnabled, slowMaxLanes: slowMaxLanes,
		maxSources: maxSources,
		shardSize:  regularSize, firstShardSize: firstSize,
		shardRace: eff.ChunkedDownloadShardRace, rangeProbe: eff.ChunkedDownloadRangeProbe,
		planStart: planStart, planEnd: planEnd, total: total,
		tasks: tasks, next: planStart, desired: laneCount,
		windowStart: time.Now(), winner: winner,
	}
	run.pool = newChunkSourcePool(sources, fastPerSource, perSource, slowTierEnabled, slowMaxLanes, winnerOnly)
	if abMode {
		// 总开关开启：池容量的单可用源特例与 max-concurrency 上限生效（旧路径保持
		// 逐字节不变：字段默认关闭）。
		run.pool.singleFastSourceFullLanes = true
		run.pool.maxConcurrencyCap = configuredMaxLanes
	}
	run.cond = sync.NewCond(&run.mu)
	if len(tasks) > 0 && winner != nil {
		run.winnerTask = tasks[0]
	}
	if abMode {
		ab := &abEngine{
			key:                "", // 调用方（stream/prefetch）可设置缓存键；空则合并时按目标推导
			level:              levelA,
			firstGateBytes:     eff.ChunkedDownloadFirstRaceGateBytes,
			firstGateTimeout:   eff.ChunkedDownloadFirstRaceGateTimeout,
			raceEnabled:        eff.ChunkedDownloadRaceStrategyAEnabled && abShardEnabled,
			raceRatio:          eff.ChunkedDownloadRaceStrategyARatio,
			raceSources:        eff.ChunkedDownloadRaceSources,
			resliceEnabled:     eff.ChunkedDownloadASlowResliceEnabled,
			maxReslice:         eff.ChunkedDownloadMaxReslice,
			resliceMinInterval: eff.ChunkedDownloadResliceMinInterval,
		}
		if ab.raceRatio <= 0 || ab.raceRatio > 1 {
			ab.raceRatio = 0.05
		}
		if ab.raceSources < 2 || ab.raceSources > 3 {
			ab.raceSources = 2
		}
		if ab.maxReslice < 0 {
			ab.maxReslice = 2
		}
		if ab.resliceMinInterval <= 0 {
			ab.resliceMinInterval = 3 * time.Second
		}
		if eff.ChunkedDownloadSlowForecast <= 0 {
			run.eff.ChunkedDownloadSlowForecast = 5 * time.Second
		}
		if eff.ChunkedDownloadAvgWindow <= 0 {
			run.eff.ChunkedDownloadAvgWindow = time.Second
		}
		if eff.ChunkedDownloadAvgSamples <= 0 {
			run.eff.ChunkedDownloadAvgSamples = 3
		}
		run.abSlowNormalize = eff.ChunkedDownloadASlowShareNormalize
		// 分片元数据与块任务关联
		for si, rg := range abShards {
			sh := &chunkShard{index: si, start: rg.start, end: rg.end, originalEnd: rg.end}
			ab.shards = append(ab.shards, sh)
		}
		for _, t := range tasks {
			if t.shardIndex >= 0 && t.shardIndex < len(ab.shards) {
				ab.shards[t.shardIndex].blocks = append(ab.shards[t.shardIndex].blocks, t)
			}
		}
		// 新引擎默认 A 级（客户端主路径）；预取路径在合并前调用 setABLevel 设为 B。
		if eff.ChunkedDownloadABScheduling && logSource == dockerLogSourcePrefetch {
			ab.level = levelB
		}
		run.quotaKind = quotaKindA
		if ab.level == levelB {
			run.quotaKind = quotaKindB
		}
		run.ab = ab
	}
	if wsMode {
		run.wsMode = true
		run.wsBlockSize = wsBlockSize
		run.wsWindow = chunkWSPrefetchWindow
		run.wsBufLimit = chunkWSBufferSlotLimit(maxLanes)
		run.ws = newWSScheduler(run.wsWindow)
		run.wsSparse = newWSSparseState(len(tasks))
		run.wsVerify = eff.ChunkedDownloadVerifyEnabled
		verifyThreads := eff.ChunkedDownloadVerifyThreads
		if verifyThreads <= 0 {
			verifyThreads = config.DefaultChunkedDownloadVerifyThreads
		}
		if verifyThreads < config.ChunkedDownloadVerifyThreadsMin {
			verifyThreads = config.ChunkedDownloadVerifyThreadsMin
		}
		if verifyThreads > config.ChunkedDownloadVerifyThreadsMax {
			verifyThreads = config.ChunkedDownloadVerifyThreadsMax
		}
		verifyBlockSize := eff.ChunkedDownloadVerifyBlockSize
		if verifyBlockSize <= 0 {
			verifyBlockSize = config.DefaultChunkedDownloadVerifyBlockSize
		}
		if verifyBlockSize < config.ChunkedDownloadVerifyBlockSizeMin {
			verifyBlockSize = config.ChunkedDownloadVerifyBlockSizeMin
		}
		if verifyBlockSize > config.ChunkedDownloadVerifyBlockSizeMax {
			verifyBlockSize = config.ChunkedDownloadVerifyBlockSizeMax
		}
		run.verifyThreads = verifyThreads
		run.verifyBlockSize = verifyBlockSize
		verifyFn, digestProvider := s.chunkVerifySnapshot()
		run.verifier = wsVerifier{
			fn:            verifyFn,
			digests:       digestProvider,
			unitSize:      verifyBlockSize,
			verifyEnabled: run.wsVerify,
		}
		run.tailRace = eff.ChunkedDownloadTailRaceEnabled
		tailBlocks := eff.ChunkedDownloadTailRaceBlocks
		if tailBlocks <= 0 {
			tailBlocks = config.DefaultChunkedDownloadTailRaceBlocks
		}
		if tailBlocks < config.ChunkedDownloadTailRaceBlocksMin {
			tailBlocks = config.ChunkedDownloadTailRaceBlocksMin
		}
		if tailBlocks > config.ChunkedDownloadTailRaceBlocksMax {
			tailBlocks = config.ChunkedDownloadTailRaceBlocksMax
		}
		run.tailRaceBlocks = tailBlocks
	}
	if adaptiveOn {
		run.adaptive = newChunkAdaptive(laneCount, maxLanes, chunkAdaptiveWindow)
	}
	return run
}

// resolveChunkShardSizes 解析本次实际分片大小：
//   - 常规分片：显式配置 ?? 自动档（总开关关闭：旧档 <1GB 4MB、<4GB 8MB、<16GB 16MB、
//     ≥16GB 32MB；总开关开启：AB 新档在旧档基础上 ≥64GB 64MB、≥256GB 100MB）；
//     结果钳制到 [3MB, 100MB]；
//   - 首分片：显式配置 ?? 3MB；同样钳制到 [3MB, 100MB]；
//   - 对象总长不足 3MB 时统一返回单任务大小（planChunkTasks 会收敛为一片）。
func resolveChunkShardSizes(eff config.Options, total int64) (first, regular int64) {
	regular = eff.ChunkedDownloadShardSize
	if regular <= 0 {
		if eff.ChunkedDownloadMultiSourceAB {
			regular = config.AutoChunkShardSizeAB(total)
		} else {
			regular = config.AutoChunkShardSize(total)
		}
	}
	regular = config.ClampChunkShardSize(regular)
	if regular <= 0 {
		regular = config.ChunkedShardMinSize
	}
	first = eff.ChunkedDownloadFirstShardSize
	if first <= 0 {
		first = config.DefaultChunkedDownloadFirstShardSize
	}
	first = config.ClampChunkShardSize(first)
	if first <= 0 {
		first = config.DefaultChunkedDownloadFirstShardSize
	}
	return first, regular
}

// planChunkTasks 把闭区间 [start,end] 切成「首片 firstSize + 后续常规片 shardSize」的
// 任务列表（纯函数）：
//   - 首尾相接、互不重叠、正好铺满 [start,end]（区间完整性红线）；
//   - 每片尽量落在 [3MB, 100MB]：不足 3MB 的尾巴并进前一片；若并进后仍超 100MB，
//     则从当前片让出 3MB 给尾巴（保证两片都合法）；
//   - 总长不足 3MB（或不足首片大小）时只产出一片（等于不分片）。
func planChunkTasks(start, end, firstSize, shardSize int64) []chunkRange {
	if end < start {
		return nil
	}
	total := end - start + 1
	minSize := int64(config.ChunkedShardMinSize)
	maxSize := int64(config.ChunkedShardMaxSize)
	firstSize = config.ClampChunkShardSize(firstSize)
	if firstSize <= 0 {
		firstSize = minSize
	}
	shardSize = config.ClampChunkShardSize(shardSize)
	if shardSize <= 0 {
		shardSize = minSize
	}
	// 小于一片的最小体积：不分片
	if total <= minSize {
		return []chunkRange{{start: start, end: end}}
	}
	if firstSize >= total {
		return []chunkRange{{start: start, end: end}}
	}
	out := make([]chunkRange, 0, int(total/shardSize)+2)
	cur := start
	remaining := total
	// 首片：按 firstSize 切（仍优先接管胜者既有连接，快速出首字节）
	size := firstSize
	out = append(out, chunkRange{start: cur, end: cur + size - 1})
	cur += size
	remaining -= size
	for remaining > 0 {
		if remaining <= shardSize {
			if remaining >= minSize {
				out = append(out, chunkRange{start: cur, end: cur + remaining - 1})
				return out
			}
			// 尾巴不足 3MB：尽量并进上一片；并进会超 100MB 时从上一片让出 3MB。
			need := minSize - remaining
			prev := &out[len(out)-1]
			if prev.end-prev.start+1+remaining <= maxSize {
				prev.end = end
				return out
			}
			prev.end -= need
			cur = prev.end + 1
			out = append(out, chunkRange{start: cur, end: end})
			return out
		}
		size = shardSize
		tail := remaining - size
		if tail > 0 && tail < minSize {
			// 尾巴不足 3MB：本片吃掉尾巴（总量不超 100MB 时），否则让出 3MB 给尾巴。
			if remaining <= maxSize {
				size = remaining
			} else {
				size = remaining - minSize
				if size > maxSize {
					size = maxSize
				}
				if size < minSize {
					size = remaining
				}
			}
		}
		out = append(out, chunkRange{start: cur, end: cur + size - 1})
		cur += size
		remaining -= size
	}
	return out
}

// completedLocked 游标是否已越过计划终点（m.mu 下调用）：越过即本次分片下载完整交付，
// 未覆盖到 planEnd 绝不会判完成（这是「不写完不写缓存」的前置保证）。
func (run *chunkDownloadRun) completedLocked() bool {
	return run.next > run.planEnd
}

// completed 游标是否已越过计划终点（自行加锁版，供日志与外部判定）。
func (run *chunkDownloadRun) completed() bool {
	run.mu.Lock()
	defer run.mu.Unlock()
	return run.completedLocked()
}

// broadcast 唤醒所有等待方（数据到达 / 缓冲空间释放 / 状态变化 / 终止）。
func (run *chunkDownloadRun) broadcast() {
	run.mu.Lock()
	run.cond.Broadcast()
	run.mu.Unlock()
}

// taskAtLocked 返回覆盖指定绝对偏移的分片（跳过已作废的片；m.mu 下调用）。
//
// 分片区间互不重叠且铺满 [planStart, planEnd]，正常必然命中；回退单流后胜者片（或追加
// 的尾片）的 end 已延到 planEnd，因此游标全程都能命中它。
func (run *chunkDownloadRun) taskAtLocked(offset int64) *chunkTask {
	var best *chunkTask
	for _, t := range run.tasks {
		if t.abandoned {
			continue
		}
		if offset >= t.start && offset <= t.end {
			// 重叠区（reslice/竞速）：优先使用更高网格代数的任务驱动游标；同代数先到先得。
			if best == nil || t.resliceGen > best.resliceGen {
				best = t
			}
		}
	}
	return best
}

// takeBlock 取「游标处」的就绪块（等不到就阻塞在 cond 上，由周期节拍/写入方唤醒）。
//
// 返回 (块, 错误)：
//   - 块非空 = 应按序写给客户端（调用方写完再看游标是否已完成）；
//   - (nil, nil) = 游标已越过 planEnd（完成）；
//   - 错误 = 该片终态失败 / 本流被终止。
//
// 若游标所在的片尚未分配给任何 lane（自适应冻结后剩下的尾片），这里顺手补一路去拉——
// 不允许「计划里还有字节但没有任何 lane 负责」的空转。
func (run *chunkDownloadRun) takeBlock() ([]byte, error) {
	run.mu.Lock()
	defer run.mu.Unlock()
	for {
		if run.clientGone != nil && run.clientGone() {
			return nil, fmt.Errorf("%w: 分片等待期间检测到客户端已断开", errClientDisconnected)
		}
		if run.fatalErr != nil {
			return nil, run.fatalErr
		}
		if run.aborted {
			reason := run.abortReason
			if reason == "" {
				reason = "已终止"
			}
			return nil, fmt.Errorf("%w: %s", errChunkAborted, reason)
		}
		if run.completedLocked() {
			return nil, nil
		}
		// 可用源全部剔除且尚未回退：必须把信号交回合并循环（在等待循环内也检查，否则
		// 游标会一直等一个再也不会有数据的片）。注意不能用 rangeIgnored 做全局回退信号：
		// multi 模式下单个源忽略 Range 只应剔除该源，其它源还要继续拉。
		if run.needFallback && !run.fallbackActive {
			return nil, errChunkFallbackPending
		}
		task := run.taskAtLocked(run.next)
		if task == nil {
			return nil, fmt.Errorf("分片计划未覆盖偏移 %d（内部错误：分片区间应铺满 [%d,%d]）",
				run.next, run.planStart, run.planEnd)
		}
		if task.state == chunkTaskFailed {
			return nil, fmt.Errorf("分片 [%d-%d] 无法交付（游标 %d）: %v", task.start, task.end, run.next, task.err)
		}
		// work-stealing 后台校验闸门：块必须整块校验通过（verified=true）才允许按序交付，
		// 校验失败的块已清空缓冲并重排队——这里绝不让未校验/校验中的字节流出去。
		if run.wsMode && run.wsVerify && !task.verified && !task.fallbackStream {
			if task.state == chunkTaskPending {
				run.ensureLanesLocked()
			}
			run.cond.Wait()
			continue
		}
		if task.bufBytes > 0 {
			head := task.buf[0]
			// 交付裁剪：块头绝不能越过当前 task.end+1，也不能越过下一个更高 resliceGen
			// 任务的起点（reslice 新网格首块）。否则游标会跳过新网格起点，后续新网格任务
			// 缓冲前缀被 trim（或 appendBlock 丢弃）导致校验长度失配/无限重下（r3 卡死）；
			// 未交付的剩余字节留在缓冲头部，由后续 takeBlock 继续按序交付。
			deliver := int64(len(head))
			if maxEnd := task.end + 1 - run.next; maxEnd < deliver {
				deliver = maxEnd
			}
			if run.ab != nil {
				if nextGen := run.nextHigherGenTaskStartLocked(task, run.next); nextGen > 0 {
					if lim := nextGen - run.next; lim < deliver {
						deliver = lim
					}
				}
			}
			if deliver < 1 {
				// 防御：任务区间与游标不符（正常不会发生）时跳过该块，避免零字节/负进展
				task.buf = task.buf[1:]
				task.bufBytes -= len(head)
				if run.wsMode && task.bufBytes == 0 && run.next > task.end {
					run.releaseWSBufferSlotLocked(task)
				}
				run.cond.Broadcast()
				continue
			}
			if deliver < int64(len(head)) {
				out := head[:deliver]
				task.buf[0] = head[deliver:]
				task.bufBytes -= int(deliver)
				run.next += deliver
				if run.ab != nil {
					run.trimDuplicateTasksLocked()
				}
				if run.wsMode && task.bufBytes == 0 && run.next > task.end {
					run.releaseWSBufferSlotLocked(task)
				}
				run.cond.Broadcast() // 释放缓冲空间：唤醒等空间的读取协程
				return out, nil
			}
			task.buf = task.buf[1:]
			task.bufBytes -= len(head)
			run.next += int64(len(head))
			// 重叠/重复任务中已交付字节按绝对偏移丢弃计冗余（reslice 合并去重）
			if run.ab != nil {
				run.trimDuplicateTasksLocked()
			}
			// 块完全按序消费完才释放本 run 的全局缓冲槽（校验中/待交付期间槽仍由该块持有）。
			if run.wsMode && task.bufBytes == 0 && run.next > task.end {
				run.releaseWSBufferSlotLocked(task)
			}
			run.cond.Broadcast() // 释放缓冲空间：唤醒等空间的读取协程
			return head, nil
		}
		switch task.state {
		case chunkTaskFailed:
			return nil, fmt.Errorf("分片 [%d-%d] 无法交付（游标 %d）: %v", task.start, task.end, run.next, task.err)
		case chunkTaskDone:
			// 已读完且缓冲已空：游标本应已越过 end（防御分支，正常到不了这里）
			return nil, fmt.Errorf("分片 [%d-%d] 已读完但游标 %d 未越过终点（内部错误）",
				task.start, task.end, run.next)
		case chunkTaskPending:
			// 尚未分配给 lane：立即补一路（绝不让计划里的字节没人拉）
			run.ensureLanesLocked()
		case chunkTaskVerifying:
			// 后台校验中：等待校验结果广播（通过后解锁交付 / 失败后重排队）
		}
		run.cond.Wait()
	}
}

// ensureLanes 在对齐期望路数上补齐 lane（自适应加路 / 尾片补拉 / 源剔除后重分配）。
func (run *chunkDownloadRun) ensureLanes() {
	run.mu.Lock()
	run.ensureLanesLocked()
	run.mu.Unlock()
}

// laneLimitLocked 返回当前允许的 lane 总数：multi 模式 = min(desired,
// 可用源数 × 单源在飞上限)；源被剔除后这个值会自动收缩（保证路数收敛到
// 「源数 × 单源上限」以内，绝不出现多路全压一个源）。
func (run *chunkDownloadRun) laneLimitLocked() int {
	limit := run.desired
	// 回退单流后：源池可能已全空，但胜者单流/尾片仍必须有一条 lane 去拉（不参与
	// 「源数 × 单源上限」的容量收窄）。
	if run.fallbackActive {
		return limit
	}
	if run.pool == nil || run.pool.winnerOnly {
		return limit
	}
	if capacity := run.pool.capacityLocked(); capacity > 0 && limit > capacity {
		limit = capacity
	}
	if limit < 1 {
		limit = 1
	}
	return limit
}

// clampLanesLocked 把「期望路数」收窄到当前真实容量 min(max-concurrency, 可用源数 ×
// per-source)，run.mu 下调用。
//
// 为什么单独抽出来：容量上限必须在**所有**路径生效——源被剔除时立即收缩（markSourceBadLocked）、
// 自适应窗口结算时（settleWindow）、补 lane 时（ensureLanesLocked）。实测暴露过只靠
// 「下一次窗口结算/挤路时顺手钳制」的漏洞：日志出现 lanes=6 而 usable_sources=2、
// per-source=1，真实容量只有 2。这里把 desired 与自适应控制器的 lanes/maxLanes/minLanes
// 一起钳住，任何路径都不再可能超过容量。
func (run *chunkDownloadRun) clampLanesLocked() {
	limit := run.laneLimitLocked()
	if run.desired > limit {
		run.desired = limit
	}
	if run.desired < 1 {
		run.desired = 1
	}
	a := run.adaptive
	if a == nil {
		return
	}
	if a.lanes > limit {
		a.lanes = limit
	}
	if a.maxLanes > limit {
		a.maxLanes = limit
	}
	if a.minLanes > limit {
		a.minLanes = limit
	}
	if a.lanes < 1 {
		a.lanes = 1
	}
	if a.minLanes < 1 {
		a.minLanes = 1
	}
}

// ensureLanesLocked 按 desired 补齐 lane（run.mu 下调用；spawn 出的协程会先等锁）。
//
// lane 数量上限 = min(desired, 源池容量, 剩余可领取的任务数)；已无任务时不补。
// 每个 lane 绑定一个源：默认只从快层派片；慢层仅在 slowAdmitLocked 的准入公式全部成立时
// 放行（P0-4）。spawn 前先向进程级账本 acquire 一张票（P0-3），额度不足就少开一路——
// 绝不阻塞合并游标。
func (run *chunkDownloadRun) ensureLanesLocked() {
	if run.aborted || run.completedLocked() {
		return
	}
	if run.wsMode {
		run.ensureLanesWSLocked()
		return
	}
	// 只有 merge 主循环启动后（clientGone 已设置）才 spawn lane：没有消费者时开 lane 只会
	// 空转甚至泄漏 goroutine（单元测试直接构造 run 而不跑 merge，也必须保持零网络行为）。
	if run.clientGone == nil {
		return
	}
	run.clampLanesLocked()
	for run.active < run.desired {
		task := run.nextTaskLocked()
		if task == nil {
			return
		}
		var src *chunkSource
		if run.fallbackActive {
			src = run.fallbackSrc
		} else {
			src = run.pool.pickLocked()
			if src == nil {
				// 快层已无可用 slot：才轮到慢层准入（P0-4 的 6 个条件，逐条可单测）。
				admit, reason := run.slowAdmitLocked(task)
				if admit {
					src = run.pool.pickSlowLocked(time.Now())
					if src == nil {
						reason = chunkSlowAdmitMinBps
					}
				}
				if src == nil {
					run.logSlowRejectLocked(task, reason)
					return
				}
				run.logSlowAdmitLocked(task, src)
			}
		}
		if src == nil {
			return
		}
		// 进程级在飞账本（P0-3 / A+B 统一账本）：拿不到票就不 spawn，等已有 lane 退出后由
		// 周期节拍重试；A 缺票会先回收 B 冗余竞速/暂停 B（短暂等待），绝不阻塞合并游标。
		ticket, ok := run.acquireRunQuota()
		if !ok {
			return
		}
		task = run.popTaskLocked()
		if task == nil {
			ticket.release()
			return
		}
		src.active++
		run.active++
		task.source = src
		task.state = chunkTaskRunning
		// 0 号片的首次尝试接管胜者既有连接（性能红线：第 0 段立刻出数，绝不等 K 路都连上）
		useWinner := src.isWinner && run.winner != nil && task.index == 0
		run.s.log.Debug("真分片下载 lane 已启动",
			run.labels.attrs(dockerLogSourceClient, "rule", run.eff.Rule,
				"candidate", truncate(src.cand.url, 300), "index", task.index,
				"range_start", task.start, "range_end", task.end,
				"concurrency", run.desired, "active", run.active,
				"per_source", run.perSource, "per_source_fast", run.fastPerSource,
				"tier", src.tier.String(),
				"quota_used", chunkQuota.snapshot().used)...)
		go func(task *chunkTask, src *chunkSource, useWinner bool, ticket *quotaTicket) {
			// 票在 lane 真正退出时归还（run 本身不持有，避免 run 结束但 goroutine 未退时泄漏）。
			// 注意顺序：lane 停止读取上游后**先归还票再补路**——laneExit 会调 ensureLanesLocked，
			// 若旧票还没还，帐本满额时补路会被自己的旧票卡住。ticket 保证幂等只归还一次。
			released := false
			release := func() {
				if released {
					return
				}
				released = true
				ticket.release()
			}
			defer release()
			run.lane(task, src, useWinner, 0)
			release()
			run.laneExit(src, 0)
		}(task, src, useWinner, ticket)
	}
}

// 慢层准入拒绝原因（日志 reason 枚举，P0-4 的准入公式逐条）。
const (
	// chunkSlowAdmitDisabled 慢层总开关关闭（默认）。
	chunkSlowAdmitDisabled = "slow_tier_disabled"
	// chunkSlowAdmitFirstShard 慢源绝不供首片（首片是出首字节的关键路径）。
	chunkSlowAdmitFirstShard = "first_shard"
	// chunkSlowAdmitCursorShard 慢源绝不供游标正在等的片（有序输出的头阻塞命门）。
	chunkSlowAdmitCursorShard = "cursor_shard"
	// chunkSlowAdmitFastNotSaturated 快层尚未全部达到 per-source：链路没有被快源吃满，
	// 放慢源进来只会分走带宽。
	chunkSlowAdmitFastNotSaturated = "fast_not_saturated"
	// chunkSlowAdmitSlowFull 慢层在飞已达上限（slow-tier-max-lanes）。
	chunkSlowAdmitSlowFull = "slow_full"
	// chunkSlowAdmitNoRoom 全局账本没有余票（进程级在飞上限）。
	chunkSlowAdmitNoRoom = "no_room"
	// chunkSlowAdmitMinBps 慢源自身吞吐低于下限（weightsOK），放进来是负贡献。
	chunkSlowAdmitMinBps = "min_bps"
)

// slowAdmitLocked 慢层准入公式（P0-4，纯判定、可单测）：
//
//	fastSaturated && roomOK && slowOK && notFirst && notCursor && weightsOK
//
// 其中 weightsOK（慢源自身 probeBps ≥ 64KB/s）在 pickSlowLocked 里逐源判定；本函数判定
// 其余五项并返回具体拒绝原因（日志/面板可回答「为什么没让慢源上」）。
func (run *chunkDownloadRun) slowAdmitLocked(task *chunkTask) (bool, string) {
	if !run.slowTierEnabled || run.slowMaxLanes <= 0 || run.pool == nil ||
		run.pool.winnerOnly || !run.pool.slowTierEnabled {
		return false, chunkSlowAdmitDisabled
	}
	if task == nil {
		return false, chunkSlowAdmitDisabled
	}
	// 首片绝不供：首片是 TTFB 关键路径，慢源会直接把首字节拖慢
	if task.index == 0 {
		return false, chunkSlowAdmitFirstShard
	}
	// 游标正在等的片绝不供：这正是「有序输出被慢源头阻塞」的命门
	if run.next >= task.start && run.next <= task.end {
		return false, chunkSlowAdmitCursorShard
	}
	if !run.pool.fastSaturatedLocked() {
		return false, chunkSlowAdmitFastNotSaturated
	}
	if run.pool.slowActiveLocked() >= run.slowMaxLanes {
		return false, chunkSlowAdmitSlowFull
	}
	if run.pool.slowUsableLocked() == 0 {
		return false, chunkSlowAdmitSlowFull
	}
	if !chunkQuota.hasRoom() {
		return false, chunkSlowAdmitNoRoom
	}
	return true, ""
}

// logSlowAdmitLocked 慢层准入放行日志（Debug：每个 lane 一次，避免刷屏）。
func (run *chunkDownloadRun) logSlowAdmitLocked(task *chunkTask, src *chunkSource) {
	if src == nil {
		return
	}
	fastActive, fastCapacity := run.pool.fastStatsLocked()
	run.s.log.Debug("慢层准入放行",
		run.labels.attrs(run.logSource, "rule", run.eff.Rule,
			"candidate", truncate(src.cand.url, 300), "index", task.index,
			"slow_probe_bps", probeBpsLabel(src.probeBps),
			"slow_active", run.pool.slowActiveLocked(), "slow_max", run.slowMaxLanes,
			"fast_active", fastActive, "fast_capacity", fastCapacity,
			"quota_used", chunkQuota.snapshot().used, "quota_max", chunkQuota.snapshot().max)...)
}

// logSlowRejectLocked 慢层准入拒绝日志（Debug；只在确实存在慢源时输出，避免噪声）。
func (run *chunkDownloadRun) logSlowRejectLocked(task *chunkTask, reason string) {
	if reason == "" || reason == chunkSlowAdmitDisabled || run.pool == nil {
		return
	}
	if run.pool.slowUsableLocked() == 0 {
		return
	}
	fastActive, fastCapacity := run.pool.fastStatsLocked()
	index := -1
	if task != nil {
		index = task.index
	}
	run.s.log.Debug("慢层准入拒绝",
		run.labels.attrs(run.logSource, "rule", run.eff.Rule,
			"index", index, "reason", reason,
			"fast_active", fastActive, "fast_capacity", fastCapacity,
			"slow_active", run.pool.slowActiveLocked(), "slow_max", run.slowMaxLanes,
			"quota_used", chunkQuota.snapshot().used, "quota_max", chunkQuota.snapshot().max)...)
}

// hasTaskLocked 是否还有可领取的任务（重新排队的优先；已作废的片不再算任务）。
func (run *chunkDownloadRun) hasTaskLocked() bool {
	if run.ws != nil && run.ws.pendingLocalCount() > 0 {
		return true
	}
	for _, t := range run.requeued {
		if !t.abandoned && t.state != chunkTaskDone {
			return true
		}
	}
	for i := run.assign; i < len(run.tasks); i++ {
		t := run.tasks[i]
		if !t.abandoned && t.state != chunkTaskDone {
			return true
		}
	}
	return false
}

// nextTaskLocked 预览下一个会被领取的任务（不改变队列状态；run.mu 下调用）：
// 重新排队的片里优先取**起始偏移最小**的（尽量先补上游标所在的片，避免后片占着 lane/
// 缓冲把前片饿死）；没有重新排队才按任务计划顺序取。已作废 / 已读完的片跳过。
//
// 为什么需要预览：慢层准入公式要看「这个片是不是首片 / 游标片」（P0-4），必须先知道
// 目标片再决定从哪一层派源；预览与随后的 popTaskLocked 在同一把锁内，结果必然一致。
func (run *chunkDownloadRun) nextTaskLocked() *chunkTask {
	// 首片快速路径闸门：首个 A 目标在首片达到 256KB（或完成/失败/1.5s 超时）之前只
	// 阻塞后续分片（shardIndex>0），首片自身的其余块/重排任务正常放行。
	gateBlocked := run.ab != nil && run.firstGateBlocksLocked(time.Now())
	if len(run.requeued) > 0 {
		best := -1
		for i, t := range run.requeued {
			if t.abandoned || t.state == chunkTaskDone {
				continue
			}
			if gateBlocked && t.shardIndex > 0 {
				continue
			}
			if best < 0 || t.start < run.requeued[best].start {
				best = i
			}
		}
		if best >= 0 {
			return run.requeued[best]
		}
	}
	for i := run.assign; i < len(run.tasks); i++ {
		t := run.tasks[i]
		if t.abandoned || t.state == chunkTaskDone {
			continue
		}
		if gateBlocked && t.shardIndex > 0 {
			continue
		}
		return t
	}
	return nil
}

// popTaskLocked 领取下一个任务（语义见 nextTaskLocked）：从对应队列移除并标记 owned。
// 已作废的片（回退胜者单流后的其余片）一律跳过——绝不为它们再发 Range 请求。
func (run *chunkDownloadRun) popTaskLocked() *chunkTask {
	task := run.nextTaskLocked()
	if task == nil {
		return nil
	}
	// 重新排队的片：从队列里移除（保持剩余顺序）
	for i, t := range run.requeued {
		if t == task {
			run.requeued = append(run.requeued[:i], run.requeued[i+1:]...)
			task.owned = true
			return task
		}
	}
	// 计划里的片：推进 assign 跳过它（以及中间已完成/已作废的片）
	for run.assign < len(run.tasks) {
		t := run.tasks[run.assign]
		run.assign++
		if t == task {
			break
		}
	}
	task.owned = true
	return task
}

// cursorNeedsLaneLocked 游标所在的片是否「还没人拉」：用于后片 lane 主动让路。
func (run *chunkDownloadRun) cursorNeedsLaneLocked() bool {
	if run.completedLocked() {
		return false
	}
	t := run.taskAtLocked(run.next)
	if t == nil || t.abandoned {
		return false
	}
	// work-stealing：块在某个 worker 本地队列里（尚未领取但已被预取）也视为有人负责，
	// 空闲 worker 会按窃取策略把它取走——不把它当成「没人拉」反复让路/补路。
	if run.ws != nil && run.ws.queued(t) {
		return false
	}
	return !t.owned && t.state == chunkTaskPending
}

// shouldYieldForCursor 本 lane 是否该让路：游标所在的片没人拉，而本 lane 拉的是更靠后的片。
func (run *chunkDownloadRun) shouldYieldForCursor(task *chunkTask) bool {
	run.mu.Lock()
	defer run.mu.Unlock()
	if run.aborted || run.fallbackActive || task == nil || task.abandoned {
		return false
	}
	if task.start <= run.next {
		return false
	}
	return run.cursorNeedsLaneLocked()
}

// laneExit lane 收尾：活跃数减一后按需补路（别的 lane 可能已经退出，尾片需要有人拉）。
func (run *chunkDownloadRun) laneExit(src *chunkSource, workerID int) {
	run.mu.Lock()
	run.active--
	if src != nil && src.active > 0 {
		src.active--
	}
	if run.wsMode && workerID > 0 {
		run.wsWorkerExitLocked(workerID)
	}
	run.ensureLanesLocked()
	run.mu.Unlock()
	run.broadcast()
}

// liveLanes 当前活跃 lane 数（进度日志用）。
func (run *chunkDownloadRun) liveLanes() int {
	run.mu.Lock()
	defer run.mu.Unlock()
	return run.active
}

// merge 有序合并主循环（见文件头注释）。返回值：
//   - nil = [planStart, planEnd] 全部字节已按序交给 write（完整交付，调用方可写缓存）；
//   - 错误 = 客户端断开（errClientDisconnected 包装）/ 分片重试耗尽 / Range 被忽略且无法
//     回退；调用方按「commit 后失败」既有语义终止（已发字节不回退，半截保留由调用方负责）。
//
// write 为 stream.go 的 writeOut（写客户端 + 累积缓冲 + 采样）；clientGone 为客户端断开
// 判定（writeOut 内已置位）；progress 为进度日志回调（与单源读循环同一节拍）。
func (run *chunkDownloadRun) merge(write func([]byte), clientGone func() bool, progress func(now time.Time, live int)) error {
	// 客户端断开判定：合并循环（含 takeBlock 的等待）与写失败判定共用同一个来源
	run.clientGone = clientGone
	// 全局限速等待/guard/上游首块探测的统一可取消上下文：从 WithoutCancel(r.Context())
	// 派生（B 预取与 manifest 请求断开解耦），但客户端断开/抢占暂停/完成收尾时仍可取消，
	// 保证无锁限速等待能被立即唤醒（不泄漏 goroutine）。
	run.mu.Lock()
	oldCancel := run.resetRunContextLocked()
	run.mu.Unlock()
	if oldCancel != nil {
		oldCancel()
	}
	defer func() {
		run.mu.Lock()
		c := run.cancelLimit
		run.mu.Unlock()
		if c != nil {
			c()
		}
	}()
	// 独立父上下文（预取 blob 任务 ctx 的 deadline/取消）：到期立即终止本 run（关闭上游、
	// 取消限速等待、唤醒等待方并让 merge 尽快返回），不依赖读循环自己醒来。
	if p := run.baseCtxVal.Load(); p != nil && *p != nil {
		baseCtx := *p
		watchStop := make(chan struct{})
		watchDone := make(chan struct{})
		go func() {
			defer close(watchDone)
			select {
			case <-baseCtx.Done():
				if !run.completed() {
					run.fail(fmt.Errorf("A/B 任务上下文已取消或超时: %w", baseCtx.Err()))
				}
			case <-watchStop:
			}
		}()
		defer func() {
			close(watchStop)
			<-watchDone
		}()
	}
	// 多源分片 + A/B 分层新引擎：登记归属/等级/门禁/抢占回调（B 门禁关闭时在此等待，
	// 期间不发起任何上游请求、不预探测、不占票）。
	if run.ab != nil {
		cleanupAB, abErr := run.abBeginMerge(run.runContext())
		if abErr != nil {
			// 错误路径可能已注册 hooks 并被搭车提升：标记收尾并清理可能登记的 activeA。
			run.markABMergeDone()
			return fmt.Errorf("A/B 分层初始化失败: %w", abErr)
		}
		// 面板观测：等级登记事件（真实等级；事件线首条，对应样例「等级A登记」）。
		run.mu.Lock()
		run.notePanelEventLocked(time.Now(), "等级%s登记", chunkLevelLabel(run.ab.level))
		run.mu.Unlock()
		defer func() {
			// 先标记 merge 收尾禁止 finalize 窗口再登记 activeA，再执行清理（幂等）。
			run.markABMergeDone()
			cleanupAB()
		}()
	}
	// merge 返回前统一收口尾部竞速 + 策略A竞速：先禁止新登记、再取消全部竞速上下文并
	// 等待全部竞速/drain 协程退出（quota 在协程退出前归还），任何返回路径都走这里。
	defer func() {
		run.stopTailRaces()
		run.mu.Lock()
		// 收口标记与 Add 在同一把 run.mu 下串行：置位后 raceShardTask 不再 Add，
		// 因此随后 Wait 不会与任何新的 Add 并发。
		run.abRaceStopped = true
		for k, c := range run.abRaceCancels {
			if c != nil {
				go c()
			}
			delete(run.abRaceCancels, k)
		}
		run.mu.Unlock()
		run.abRaceWG.Wait()
	}()
	// work-stealing 后台校验线程池（默认 1~4 线程，默认 2）：校验通过才解锁交付，
	// 校验失败标记坏源并只重下该块；退出时统一停止等待，不泄漏 goroutine。
	// 必须在源池预探测之前启动：预探测 goroutine 可能在探测结束/失败时调用 ensureLanes，
	// 若校验池尚未就绪会与提交路径产生竞态。
	if run.wsMode && run.wsVerify {
		run.startWSVerifyPool()
		defer run.stopWSVerifyPool()
	}
	// 源池预探测（chunkprobe.go）：commit 之后异步并行跑一次「每源 64KB Range」，探测
	// 失败的源直接剔除不进源池——自适应窗口看到的从一开始就是干净的好源集合。它绝不
	// 阻塞首片出数（0 号片仍接管胜者既有连接），退出时等 goroutine 收手（内部先 cancel）。
	stopProbe := run.startSourcePreprobe()
	defer stopProbe()
	// 启动初始 lane 集合（lane 0 用胜者既有连接）
	run.ensureLanes()
	ticker := time.NewTicker(chunkMergeTick)
	defer ticker.Stop()
	stopTicker := make(chan struct{})
	defer close(stopTicker)
	go func() {
		// 周期广播：跑周期任务（自适应/进度）并兜底 cond 漏唤醒；新引擎开启时周期任务在
		// 这里驱动（首片闸门超时放行 / A 卡顿再分片 / B 暂停恢复），不依赖合并循环收到数据。
		for {
			select {
			case <-ticker.C:
				if run.ab != nil {
					run.periodic(time.Now())
				}
				run.broadcast()
			case <-stopTicker:
				return
			}
		}
	}()

	for {
		if clientGone() {
			run.abortAll("客户端已断开，终止全部分片请求")
			return fmt.Errorf("%w: 分片下载期间客户端断开", errClientDisconnected)
		}
		// 可用源全部剔除（都不支持 Range / 全部失败）：立即放弃分片模式，按「胜者单流」
		// 把剩余字节续完。单源忽略 Range 只剔除该源，不触发整体回退。
		if run.needFallbackPending() {
			run.activateFallback("no_usable_source")
		}
		block, err := run.takeBlock()
		if errors.Is(err, errChunkFallbackPending) {
			// 上游忽略 Range / 无可用源：立即放弃分片模式，按「胜者单流」把剩余字节续完
			run.activateFallback("no_usable_source")
			continue
		}
		if err != nil {
			if errors.Is(err, errChunkAborted) || errors.Is(err, errClientDisconnected) {
				return err
			}
			run.abortAll("分片下载失败：" + err.Error())
			return err
		}
		if block != nil {
			write(block)
			// 有效交付字节（netEff）：重复的竞速流量不写客户端，因此只在这里计一次。
			run.noteWritten(int64(len(block)))
			// 数据持续到达时也要按时结算自适应窗口（懒结算会让「加路增益」测不到），
			// 进度日志与单源读循环同节拍（回调内部按 progress-interval 自行节流）
			if run.adaptive != nil {
				run.settleWindow(time.Now(), true)
			}
			progress(time.Now(), run.liveLanes())
			continue
		}
		if run.completed() {
			run.closeAll("completed")
			run.logCompletion()
			return nil
		}
		now := time.Now()
		run.periodic(now)
		progress(now, run.liveLanes())
	}
}

// noteWritten 把「已按序写给客户端」的字节数计入进程级 netEff、本 run 的 netEffTotal 与
// 窗口对照量。重复的竞速流量不写客户端、不计入有效交付；限速口径用 netRecv，那是另一个维度。
func (run *chunkDownloadRun) noteWritten(n int64) {
	if n <= 0 {
		return
	}
	chunkNetEffAdd(n)
	run.mu.Lock()
	run.windowBytes += n
	run.netEffTotal += n
	run.mu.Unlock()
}

// noteRecv 把「本次从上游 socket 读入」的字节数计入 P0-1 的窗口口径（rate 基准）、进程级
// netRecv 与本 run 的 netRecvTotal。只有真正读 socket 的调用点才允许累加（分片 lane 的每个
// Read、竞速两路前缀、guard 前缀、探测首块），绝不能在 appendBlock 里重复累加。
func (run *chunkDownloadRun) noteRecv(n int64) error {
	if n <= 0 {
		return nil
	}
	chunkNetRecvAdd(n)
	// 全局限速只消费 netRecv（含竞速落败路/guard/探测/尾竞速/预取）：在无锁状态下等待，
	// 等待可被客户端断开/抢占暂停（run.limitCtxVal）立即取消；取消错误必须返回给读循环，
	// 不能忽略（否则断开/暂停后仍继续读上游）。
	var waitErr error
	if p := run.limitCtxVal.Load(); p != nil && *p != nil {
		waitErr = chunkRateLimit.consume(*p, n)
	}
	run.mu.Lock()
	run.windowRecv += n
	run.netRecvTotal += n
	run.mu.Unlock()
	return waitErr
}

// noteRunRecvPrecounted 记录已在 socket 读点（readProbeFirst）完成 netRecv 计量与限速的
// 首块字节到本 run 的窗口/本层统计，仅更新 run 级指标，绝不重复计进程 netRecv/限速。
func (run *chunkDownloadRun) noteRunRecvPrecounted(n int64) {
	if n <= 0 {
		return
	}
	run.mu.Lock()
	run.windowRecv += n
	run.netRecvTotal += n
	run.mu.Unlock()
}

// mapRunRecvErr 把限速/上游取消错误映射为 run 终止/暂停语义（调用方据此不标坏源）。
func (run *chunkDownloadRun) mapRunRecvErr(err error) error {
	if err == nil {
		return nil
	}
	if run.isAborted() {
		return errChunkAborted
	}
	if run.isPausedB() {
		return errChunkPaused
	}
	if errors.Is(err, errRateLimitCanceled) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	return err
}

// periodic 周期任务（合并循环每次无数据可写时调用一次，约 200ms 一次）：
//   - 自适应窗口结算（满 chunkAdaptiveWindow 结算一次：加路/减路/冻结）；
//   - 补齐 lane（自适应加路后立即拉起来）。
func (run *chunkDownloadRun) periodic(now time.Time) {
	if run.ab != nil {
		// 首片闸门兜底（完成/失败/超时放行）
		run.mu.Lock()
		if run.ab.firstGateActive && !run.ab.firstGateOpen {
			_ = run.firstGateBlocksLocked(now)
		}
		run.mu.Unlock()
		// A 级卡顿再分片（1s 窗口、≥3 样本、60%、5s 预估）
		run.resliceTick(now)
		// B 暂停后按门禁/额度恢复续拉
		run.maybeResumeB()
	}
	if run.adaptive != nil {
		run.settleWindow(now, true)
	}
	run.ensureLanes()
}

// settleWindow 自适应窗口结算（每轮合并循环都会调用：数据持续到达、takeBlock 一直能取到
// 块时，也必须按时结算窗口，否则「加路增益」永远测不到）。logIt=false 时只更新状态不输出
// 日志（由调用方按节拍输出，避免每块都打一条）。
func (run *chunkDownloadRun) settleWindow(now time.Time, logIt bool) {
	run.mu.Lock()
	elapsed := now.Sub(run.windowStart)
	if elapsed < run.adaptive.window {
		run.mu.Unlock()
		return
	}
	// P0-1：自适应按「从上游接收的字节 / elapsed」结算——口径是链路+源的真实吞吐，
	// 而不是「写给客户端的字节」（后者混入了游标头阻塞/客户端慢/磁盘写，会对着头阻塞
	// 自动减路，越减越慢）。windowBytes（写给客户端）只作日志对照。
	recv := run.windowRecv
	sent := run.windowBytes
	failures := run.windowFailures
	run.windowRecv = 0
	run.windowBytes = 0
	run.windowFailures = 0
	run.windowStart = now
	before := run.adaptive.lanes
	dec := run.adaptive.observe(recv, elapsed, failures)
	run.desired = run.adaptive.lanes
	// 容量上限在窗口结算路径同样生效：源被剔除/降层后自适应即使想加路也不能超过
	// 「快层源数 × 快层上限（+ 慢层容量）」（desired 与自适应 lanes/maxLanes 一起钳制）
	run.clampLanesLocked()
	after := run.desired
	maxLanes := run.adaptive.maxLanes
	usable, capacity, tierSummary, slowActive := 0, 0, "", 0
	if run.pool != nil {
		usable = run.pool.usableLocked()
		capacity = run.pool.capacityLocked()
		tierSummary = run.pool.tierSummaryLocked()
		slowActive = run.pool.slowActiveLocked()
	}
	run.mu.Unlock()
	if !logIt {
		return
	}
	q := chunkQuota.snapshot()
	netRecv, netEff := ChunkNetStats()
	// 决策日志统一在这里输出（含窗口接收字节、窗口速率、增益、失败数与路数变化），便于运维
	// 回答「为什么只有 2 路 / 为什么停了」。usable_sources/per_source/capacity/tier 一并输出：
	// 只看 lanes 看不出「容量本来就只有 2」，这是实测排障时踩过的坑。
	run.s.log.Info("真分片下载自适应并发决策",
		run.labels.attrs(run.logSource, "rule", run.eff.Rule,
			"candidate", truncate(run.cand.url, 300),
			"reason", dec.reason,
			"lanes", after, "concurrency", before,
			"max_concurrency", maxLanes,
			"usable_sources", usable, "per_source", run.perSource,
			"per_source_fast", run.fastPerSource, "capacity", capacity,
			"slow_tier", run.slowTierEnabled, "slow_active", slowActive,
			"source_tier", tierSummary,
			"window_bytes", recv,
			"window_sent_bytes", sent,
			"window_speed", humanBytesPerSec(recv, elapsed),
			"gain", fmt.Sprintf("%.3f", dec.gain),
			"failures", failures,
			"quota_used", q.used, "quota_max", q.max, "quota_peak", q.peak,
			"proc_net_recv", netRecv, "proc_net_eff", netEff,
			"proc_net_redundant", netRedundantClamped(netRecv, netEff),
			"bytes", run.cursorProbe())...)
}

// logCompletion 分片下载完成时输出一行可观测汇总（P0-8 的最小实现）：
// 能一眼回答「本层实际收了多少、有效交付多少、冗余多少、账本峰值多少、源分层如何」。
//
// 口径分工：layer_net_* 是**本条下载**的累计值（run.netRecvTotal/netEffTotal，并发下载时
// 互不污染）；proc_net_* 是**进程级**累计值（netrecv.go，含其它并发下载/预取/竞速落败路），
// 只适合看整体，绝不能当本层指标。
func (run *chunkDownloadRun) logCompletion() {
	// 面板观测：完成事件先落环形缓冲（收尾事件线的末条；此时 run 状态已终态，
	// 面板收尾块的快照在 unregister 时进行，必然晚于本调用）。
	run.mu.Lock()
	run.notePanelEventLocked(time.Now(), "完成")
	run.mu.Unlock()
	run.mu.Lock()
	usable, capacity, tierSummary := 0, 0, ""
	slowActive := 0
	if run.pool != nil {
		usable = run.pool.usableLocked()
		capacity = run.pool.capacityLocked()
		tierSummary = run.pool.tierSummaryLocked()
		slowActive = run.pool.slowActiveLocked()
	}
	recv := run.windowRecv
	sent := run.windowBytes
	layerRecv, layerEff := run.netRecvTotal, run.netEffTotal
	lanes := run.desired
	tasks := len(run.tasks)
	sparseDone := run.wsSparse.doneCount()
	wsSteals := 0
	if run.ws != nil {
		_, wsSteals, _ = run.ws.stats()
	}
	verifyFailed := run.wsVerifyFailed
	tailRaces := run.wsTailRaces
	wsBufUsed := run.wsBufUsed
	run.mu.Unlock()
	q := chunkQuota.snapshot()
	netRecv, netEff := ChunkNetStats()
	args := run.labels.attrs(run.logSource, "rule", run.eff.Rule,
		"candidate", truncate(run.cand.url, 300),
		"mode", run.sourcesMode, "tasks", tasks, "lanes", lanes,
		"usable_sources", usable, "capacity", capacity,
		"per_source_fast", run.fastPerSource, "per_source_slow", run.perSource,
		"slow_tier", run.slowTierEnabled, "slow_active", slowActive,
		"source_tier", tierSummary,
		"window_recv", recv, "window_sent", sent,
		"layer_net_recv", layerRecv, "layer_net_eff", layerEff,
		"layer_net_redundant", netRedundantClamped(layerRecv, layerEff),
		"quota_used", q.used, "quota_max", q.max, "quota_peak", q.peak,
		"preemptions", q.preemptions,
		"proc_net_recv", netRecv, "proc_net_eff", netEff,
		"proc_net_redundant", netRedundantClamped(netRecv, netEff))
	// work-stealing 字段只在 wsMode 输出：默认分片模式不打印误导性的 block_size=0 /
	// verify_threads=0 / tail_race 等新字段（门控在 run.wsMode）。
	if run.wsMode {
		bufLimit := run.wsBufLimit
		if bufLimit <= 0 {
			bufLimit = chunkWSBufferSlotLimit(run.desired)
		}
		args = append(args,
			"work_stealing", true, "block_size", run.wsBlockSize,
			"verify_threads", run.verifyThreads, "verify_block_size", run.verifyBlockSize,
			"sparse_blocks", tasks, "sparse_done", sparseDone,
			"verify_failed", verifyFailed, "tail_races", tailRaces,
			"ws_steals", wsSteals,
			"ws_buf_limit", bufLimit, "ws_buf_used", wsBufUsed)
	}
	run.s.log.Info("真分片下载完成（接收/交付/冗余/账本/分层）", args...)
}

// cursorProbe 当前已按序写出的字节数（日志字段；加锁读取游标）。
func (run *chunkDownloadRun) cursorProbe() int64 {
	run.mu.Lock()
	defer run.mu.Unlock()
	return run.next - run.planStart
}

// rangeIgnoredPending 是否有待处理的「Range 被忽略」标记（已回退时不再重复处理）。
func (run *chunkDownloadRun) rangeIgnoredPending() bool {
	run.mu.Lock()
	defer run.mu.Unlock()
	return run.rangeIgnored && !run.fallbackActive
}

// needFallbackPending 可用源是否已全部剔除且尚未回退胜者单流。
func (run *chunkDownloadRun) needFallbackPending() bool {
	run.mu.Lock()
	defer run.mu.Unlock()
	return run.needFallback && !run.fallbackActive
}

// usableRangeSources 当前仍可承担 Range 分片的源数（日志用）。
func (run *chunkDownloadRun) usableRangeSources() int {
	run.mu.Lock()
	defer run.mu.Unlock()
	if run.pool == nil {
		return 0
	}
	return run.pool.usableLocked()
}

// abortAll 终止本流并关闭全部分片上游连接（客户端断开 / 失败 / 放弃时调用一次）：
// 置终止标记（合并循环与 lane 一律收手）、逐片关闭已建立连接、清空待发缓冲——
// 终止后绝不再读上游（与 slowMerger.abortAll 同一语义）。幂等。
func (run *chunkDownloadRun) abortAll(reason string) {
	run.mu.Lock()
	run.aborted = true
	if run.abortReason == "" {
		run.abortReason = reason
	}
	if run.ab != nil && run.ab.level == levelA && run.ab.runID != 0 {
		// 标记 activeA 不可下载（门禁可据此放行 B）；实际 remove 在 merge 退出 defer。
		run.levelStatsDirty = true
	}
	var closes []*probeResult
	for _, t := range run.tasks {
		run.releaseWSBufferSlotLocked(t)
		t.owned = false
		t.tailRacing = false
		if t.res != nil {
			closes = append(closes, t.res)
			t.res = nil
		}
		if t.state == chunkTaskPending || t.state == chunkTaskRunning || t.state == chunkTaskVerifying {
			t.state = chunkTaskFailed
			t.verifying = false
			if t.err == nil {
				t.err = errChunkAborted
			}
		}
	}
	// 取消全部尾部竞速上下文（落败/在途副本连接立即关闭，绝不继续读上游）
	run.tailRaceStopped = true
	var cancels []func()
	for k, cancel := range run.tailRaceCancels {
		if cancel != nil {
			cancels = append(cancels, cancel)
		}
		delete(run.tailRaceCancels, k)
	}
	// 取消策略A竞速与限速等待（优先级：关闭连接 + 取消 ctx + 票随协程 defer 归还）
	for k, cancel := range run.abRaceCancels {
		if cancel != nil {
			cancels = append(cancels, cancel)
		}
		delete(run.abRaceCancels, k)
	}
	cancelLimit := run.cancelLimit
	run.cond.Broadcast()
	run.mu.Unlock()
	run.signalStopWSVerifyPool()
	if cancelLimit != nil {
		cancelLimit()
	}
	for _, cancel := range cancels {
		cancel()
	}
	for _, res := range closes {
		res.Close() // 幂等：关闭上游连接、停看门狗、取消超时预算链
	}
	if len(closes) > 0 {
		run.s.log.Debug("真分片下载已终止，全部分片连接已关闭",
			run.labels.attrs(run.logSource, "rule", run.eff.Rule,
				"reason", reason, "sources", len(closes), "bytes", run.cursorProbe())...)
	}
}

// closeAll 成功收尾：关闭仍活着的分片连接（完成时其余片要么已读完自己关闭，要么被作废）。
func (run *chunkDownloadRun) closeAll(reason string) {
	run.mu.Lock()
	run.tailRaceStopped = true
	cancelLimit := run.cancelLimit
	var closes []*probeResult
	var cancels []func()
	for _, t := range run.tasks {
		run.releaseWSBufferSlotLocked(t)
		if t.res != nil {
			closes = append(closes, t.res)
			t.res = nil
		}
	}
	for k, cancel := range run.tailRaceCancels {
		if cancel != nil {
			cancels = append(cancels, cancel)
		}
		delete(run.tailRaceCancels, k)
	}
	run.mu.Unlock()
	if cancelLimit != nil {
		cancelLimit()
	}
	for _, cancel := range cancels {
		cancel()
	}
	for _, res := range closes {
		res.Close()
	}
	if len(closes) > 0 {
		run.s.log.Debug("真分片下载收尾，剩余分片连接已关闭",
			run.labels.attrs(run.logSource, "rule", run.eff.Rule,
				"reason", reason, "sources", len(closes), "bytes", run.cursorProbe())...)
	}
}

// fail 置终态失败并终止本流（lane 判定该片无法交付时调用）。
func (run *chunkDownloadRun) fail(err error) {
	run.mu.Lock()
	if run.fatalErr == nil {
		run.fatalErr = err
	}
	run.mu.Unlock()
	run.abortAll(err.Error())
}
