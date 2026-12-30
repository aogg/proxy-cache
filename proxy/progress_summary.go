// progress_summary.go —— 活跃下载周期进度汇总：把「当前正在下载的流」集中成一个
// Server 级全局视图，按 log.progress-summary-interval（默认 10s；env
// PROXY_CACHE_PROGRESS_SUMMARY_INTERVAL 可覆盖，0 或负数关闭）周期输出一次汇总头 +
// 每个活跃下载一条进度（source / image / digest / method / bytes / total / percent /
// speed / elapsed）。
//
// 与 log.progress-interval（单流 10s 节拍，见 stream.go / partial_resume.go）分工：
//   - progress-interval：单条流自己的进节奏拍，只覆盖「该请求自身的回源/续传流」；客户端
//     搭车回放与后台预取那一路默认看不到；
//   - progress-summary-interval（本文件）：Server 级全局视图，每周期把**全部**活跃下载
//     聚合输出——客户端流式回源（client）、缓存/回放（client 或 resume，见 serveEntry /
//     serveEntryBlobRange）、搭车订阅（ridealong）、半截续传执行方（resume）、后台预取
//     （prefetch）来源齐全。docker 场景下即可直接看到「正在下载哪些镜像层、各到几成」，
//     客户端下载与异步（预取）下载按 source 区分。
//
// 可见性：一轮汇总 = 一条汇总头（active 活跃数 + started 本轮新登记数）+ 每个活跃下载
// 一条进度。只要「本轮有下载登记」或「tick 时仍有活跃下载」就输出（哪怕下载在 tick 前
// 已结束，也留一条 started 统计，避免周期窗口内短下载完全看不到）；两者都没有（没有
// 被访问）才整轮静默，一条日志都不输出。
//
// 注册表语义（progressRegistry）：
//   - 下载开始写时登记（客户端流式回源 commit 后、续传执行方 commit 后、搭车订阅 commit
//     后、后台预取响应头快照就绪后，以及缓存/续传回放开始写时），结束时 defer 注销——
//     任何返回路径都不留幽灵条目；
//   - 每写一块经 addBytes 原子累加（written 为 atomic.Int64，写循环热路径不加锁）；
//   - total 从响应头 Content-Length（或续传扫描出的总长）取得后 setTotal，不可得则不输出
//     total/percent（与既有单流进度日志的取舍一致）；
//   - tick 时在锁内复制快照并推进每条下载的「上次快照」基线（区间速率用），锁外拼日志
//     输出——持锁写日志会被慢速日志 handler 拖住全部下载的登记/注销。
//
// 生命周期：定时 goroutine 由 main.go 调 StartProgressSummary(ctx) 启动（参照
// cache.StartJanitor 的 ctx 模式，ctx 来自 signal.NotifyContext），ctx 取消即退出，
// 无泄漏；New 里不启动。log.progress-summary-enabled=false 或间隔<=0 时不启动。
// 1.6.0 起 text 模式走本文件的周期汇总，面板模式（LOG_TYPE=line|json）的「汇总」块
// 由 log_panel.go 的独立汇总节拍器（logPanelSummaryLoop）按同一配置输出——两种模式
// 统一口径（同一 yaml 键、同一 env、同一默认值），注册表为两者各自维护独立的计数与
// 收尾聚合（见 sumStarted / sumDone 等字段）。
//
// 日志级别：Info（与单流进度日志同级，运维默认可见）；汇总头一条 + 每活跃下载一条，
// 键序与既有进度日志习惯一致（source 首位、bytes 为原始字节数、speed/elapsed 为人类
// 可读字符串，见 stream.go 的 humanBytesPerSec）。

package proxy

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"proxy-cache/config"
	"proxy-cache/logging"
)

// progressRegistry Server 级活跃下载注册表：下载 ID -> 条目。
// 条目存在 = 该下载仍在进行（登记到 defer 注销之间）。
type progressRegistry struct {
	// mu 保护 m / nextID 以及各条目的 total 与「上次快照」基线；written 为 atomic，
	// 写循环累加不在锁内（避免每块都抢注册表锁）。
	mu sync.Mutex
	// nextID 自增下载 ID：输出按 ID 升序排序，保证同一轮汇总的日志顺序稳定。
	nextID uint64
	// started 自上次汇总以来新登记的下载数（含在 tick 前就结束的短下载）：tick 时随
	// 快照一起取走并清零，是「本轮有访问」的判据——没有它，周期窗口内完成的下载在
	// tick 时已注销，汇总会整轮静默，用户看不到任何周期输出。1.6.0 面板模式下由
	// 面板轮（panelSnapshot）消费（指纹门控用），text 模式由 snapshotTick 消费。
	started uint64
	// sumStarted 汇总节拍器（面板模式 logPanelSummaryLoop，见 log_panel.go）专用的新
	// 登记计数：与面板轮的 started 独立取走清零——1.6.0 解耦后两个消费者节奏不同
	//（面板轮按 panel-interval、汇总节拍按 progress-summary-interval），互不挤占；
	// text 模式没有汇总节拍器，本计数只增不减（每次登记 +8 字节量级，无实际增长压力）。
	sumStarted uint64
	// sumDone / sumFailed / sumCacheWritten 汇总节拍器专用的收尾聚合：注销带结果时
	// 累计（完成/已完成计入 sumDone 并累计写缓存字节，其余计入 sumFailed），汇总快照
	// 取走即清零。与 finishedBlocks（面板轮逐块输出后丢弃）互补：面板轮和汇总节拍
	// 各看各的，互不丢数据。汇总节拍器关闭（enabled=false 或间隔<=0）时无人消费，
	// 计数只增不减（每次收尾 +16 字节量级，无实际增长压力）。
	sumDone         int
	sumFailed       int
	sumCacheWritten int64
	// m 活跃下载条目表（登记即入表，注销即删除）。
	m map[uint64]*progressSummaryEntry
	// panelEnabled 面板模式（LOG_TYPE=line|json 且面板间隔>0）：开启时注销会把带结果的
	// 下载追加进 finishedBlocks（面板收尾块与完成/失败计数用）；text 模式恒 false，
	// 不产生任何额外内存或行为（默认路径零回归）。
	panelEnabled atomic.Bool
	// finishedBlocks 自上次面板快照以来结束的下载收尾块（面板消费一次即清空）。
	finishedBlocks []logging.DownloadBlock
}

// progressSummaryEntry 一条活跃下载的登记条目（下载 ID -> 条目）。
type progressSummaryEntry struct {
	// id 下载 ID（登记表键 + 输出排序依据）。
	id uint64
	// source 来源标签，沿用日志规范四值（client / ridealong / resume / prefetch，
	// 见 log_attrs.go）——汇总时据此区分「客户端下载」与「异步预取下载」。
	source string
	// image 镜像仓库名（/v2/<name>/... 的 name；非 docker 下载为空串，输出时省略该键，
	// 绝不填空串，与 log_attrs.go 的兜底约定一致）。
	image string
	// digest blob digest（blob 目标才非空，输出时省略空值）。
	digest string
	// method 本次下载对应的客户端请求方法（GET / HEAD；预取为合成的 GET）。
	method string
	// target 本次下载的请求路径（/v2/<name>/blobs/sha256:…）：面板「请求」行显示
	// method + path，登记时按字符截断到 panelTargetMaxLen（异常长路径不撑爆面板行）。
	target string
	// startedAt 登记时刻：elapsed 起点，同时是首轮速率基线的起点。
	startedAt time.Time
	// reg 所属注册表（注销 / setTotal 加锁用）。
	reg *progressRegistry
	// written 已下载字节数（原子累加：写循环每块调用一次，热路径不加锁）。
	written atomic.Int64
	// //// 以下字段只在注册表锁内读写（total 由 setTotal 在锁内更新） ////
	// total 总长（Content-Length 可得时为正数；0 = 不可得，汇总不输出 total/percent）。
	total int64
	// lastWritten 上次汇总快照时的已下载字节数（区间速率的分子）。
	lastWritten int64
	// lastAt 上次汇总快照时刻（区间速率的分母；首轮为登记时刻）。
	lastAt time.Time

	// //// 以下为 LOG_TYPE=line/json 面板附加状态（text 模式不读取，热路径只读原子量） ////
	// panelMu 保护面板侧字段（via/totalSrc/requestID/partial/merger/recorder/result 与
	// 「上次面板快照」基线）：面板线程与下载线程并发，锁粒度只在每条下载内部。
	panelMu sync.Mutex
	// via 本次回源生效的代理地址（空串 = 直连），渲染为 via=direct。
	via string
	// totalSrc 总长来源：upstream / manifest / unknown。
	totalSrc string
	// requestID 请求关联 id（8 位十六进制，同一客户端请求的日志可据此串起来）。
	requestID string
	// partial 半截续传信息（仅 resume 且有半截前缀时 Present）。
	partial logging.PartialInfo
	// merger 多源合并器（非 nil 时面板的分块段/代理侧进度取自它）。
	merger *slowMerger
	// mergerBase 挂上合并器时已写给客户端的字节数（合并器内各源的 got 只统计挂上之后
	// 的读取量，代理侧总进度 = mergerBase + Σgot）。
	mergerBase int64
	// chunkRun 真分片引擎运行态（多源分片 AB 总开关开启时由 attachChunkRun 挂上；
	// 面板「策略/在飞/最近事件」与收尾「分片/分表明细/…」段的数据源，panel_chunk.go）。
	chunkRun *chunkDownloadRun
	// abTableMode / abFoldLimit 分表明细模式与折叠阈值（attachChunkRun 时由 Server 按
	// 配置写入，只写一次；unregister 收尾快照的折叠参数）。
	abTableMode string
	abFoldLimit int
	// recorder 候选尝试记录器（渲染轮询段用；nil = 无记录）。
	recorder *panelRecorder
	// result 收尾结果（空 = 进行中；由各下载流在成功/失败出口标记，见 finish）。
	result string
	// panelPrev 上次面板快照的字节数与时刻（面板速率基线）。
	panelPrev struct {
		written  int64
		upstream int64
		at       time.Time
	}
	// summaryPrev 上次汇总节拍快照的字节数与时刻（汇总块速率基线，1.6.0 解耦新增）：
	// 与面板 panelPrev 独立推进——汇总节拍器按自己的间隔算区间速率，不干扰面板轮的
	// 速率窗口与指纹门控。同受 panelMu 保护。
	summaryPrev struct {
		written  int64
		upstream int64
		at       time.Time
	}
	// lastPanelFingerprint 上次已输出的面板指纹（变化检测：无变化整轮跳过）。
	lastPanelFingerprint string
}

// progressSummaryRow 一轮汇总快照的一行：锁内算好 bytes/total/区间速率素材，锁外只做
// 格式化与日志输出。
type progressSummaryRow struct {
	// id 下载 ID（排序用）。
	id uint64
	// source / image / digest / method / target 与登记条目同名同义。
	source string
	image  string
	digest string
	method string
	target string
	// bytes 快照时的已下载字节数。
	bytes int64
	// total 总长（0 = 不可得）。
	total int64
	// delta 自上次快照以来新增的字节数（区间速率分子）。
	delta int64
	// window 自上次快照以来的时长（区间速率分母；可能为 0，humanBytesPerSec 兜底）。
	window time.Duration
	// elapsed 自登记以来的耗时。
	elapsed time.Duration
}

// newProgressRegistry 构建空注册表。
func newProgressRegistry() *progressRegistry {
	return &progressRegistry{m: make(map[uint64]*progressSummaryEntry)}
}

// register 登记一条活跃下载并返回条目（调用方必须 defer entry.unregister()）。
// initial 为登记时已完成的字节数（续传前缀 / 搭车已落盘前缀；其余场景 0），
// total 为已知总长（Content-Length / 续传扫描总长；不可得传 0，可后经 setTotal 补）。
// 条目字段在入表前一次性填好，保证首轮快照即读到正确基线。
func (r *progressRegistry) register(source, image, digest, method, target string, initial, total int64, now time.Time) *progressSummaryEntry {
	ent := &progressSummaryEntry{
		source:    source,
		image:     image,
		digest:    digest,
		method:    method,
		target:    truncateTarget(target, panelTargetMaxLen),
		startedAt: now,
		reg:       r,
		total:     total,
		lastAt:    now,
	}
	ent.written.Store(initial)
	r.mu.Lock()
	r.nextID++
	ent.id = r.nextID
	ent.lastWritten = initial
	r.m[ent.id] = ent
	r.started++
	r.sumStarted++ // 汇总节拍器的独立计数（与面板轮的 started 各取各的，见字段注释）
	r.mu.Unlock()
	return ent
}

// snapshot 复制一份汇总快照并推进各条目的「上次快照」基线（不关心本轮 started 计数的
// 调用方用这个薄封装；tick 路径用 snapshotTick 同时取走 started）。
func (r *progressRegistry) snapshot(now time.Time) []progressSummaryRow {
	rows, _ := r.snapshotTick(now)
	return rows
}

// snapshotTick 复制汇总快照并返回「自上次 tick 以来新登记的下载数」：
//   - 无活跃下载且本轮没有任何登记（started==0）→ (nil, 0)，调用方静默跳过整轮；
//   - 有活跃下载 → 返回全部活跃行 + started（可能为 0，长下载跨多轮）；
//   - 无活跃下载但 started>0 → (nil, started)，调用方仍输出一条汇总头统计本轮活动，
//     保证汇总窗口内完成的短下载（含 HIT 回放）不会完全没有周期输出。
//
// 全部字段读取与基线推进都在锁内完成，锁外只做格式化。
func (r *progressRegistry) snapshotTick(now time.Time) ([]progressSummaryRow, uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	started := r.started
	r.started = 0
	if len(r.m) == 0 {
		return nil, started
	}
	rows := make([]progressSummaryRow, 0, len(r.m))
	for _, e := range r.m {
		written := e.written.Load()
		rows = append(rows, progressSummaryRow{
			id:      e.id,
			source:  e.source,
			image:   e.image,
			digest:  e.digest,
			method:  e.method,
			target:  e.target,
			bytes:   written,
			total:   e.total,
			delta:   written - e.lastWritten,
			window:  now.Sub(e.lastAt),
			elapsed: now.Sub(e.startedAt),
		})
		e.lastWritten = written
		e.lastAt = now
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i].id < rows[j].id })
	return rows, started
}

// panelSummarySnapshot 汇总节拍器（面板模式 logPanelSummaryLoop，1.6.0 解耦）一轮的
// 注册表快照：
//   - active：活跃下载的轻量块（只填汇总需要的字段，按 id 升序）——不走 buildDownloadBlock，
//     那会推进面板速率基线与指纹，破坏面板轮的门控语义；
//   - started：自上次汇总节拍以来的新登记数（sumStarted，取走即清零）；
//   - done / failed / cacheWritten：自上次汇总节拍以来的收尾聚合（注销带结果时累计，
//     取走即清零）。
//
// 与 panelSnapshot（面板轮用）互不干扰：两个消费者各自的计数与收尾聚合独立取走清零，
// 谁也不会抢走对方的数据。全部读取在注册表锁内完成，锁外只做格式化。
func (r *progressRegistry) panelSummarySnapshot(now time.Time) (active []logging.DownloadBlock, started uint64, done, failed int, cacheWritten int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	started = r.sumStarted
	r.sumStarted = 0
	done, failed, cacheWritten = r.sumDone, r.sumFailed, r.sumCacheWritten
	r.sumDone, r.sumFailed, r.sumCacheWritten = 0, 0, 0
	if len(r.m) == 0 {
		return nil, started, done, failed, cacheWritten
	}
	ids := make([]uint64, 0, len(r.m))
	for id := range r.m {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	active = make([]logging.DownloadBlock, 0, len(ids))
	for _, id := range ids {
		active = append(active, r.m[id].summaryBlock(now))
	}
	return active, started, done, failed, cacheWritten
}

// addBytes 累加已下载字节数（写循环每块调用一次；原子累加，不加注册表锁）。
func (e *progressSummaryEntry) addBytes(n int) {
	if n <= 0 {
		return
	}
	e.written.Add(int64(n))
}

// setTotal 补记总长（响应头 Content-Length 解析出来后调用；非正数忽略，已登记的总长
// 不被 0 覆盖——续传扫描已知总长时登记即带上）。
func (e *progressSummaryEntry) setTotal(total int64) {
	if total <= 0 {
		return
	}
	e.reg.mu.Lock()
	e.total = total
	e.reg.mu.Unlock()
}

// unregister 注销本条下载（defer 调用；幂等——重复调用只是再删一次不存在的键）。
func (e *progressSummaryEntry) unregister() {
	// 面板收尾块：仅在面板模式下追加（text 模式零额外行为），带结果才追加
	var fb *logging.DownloadBlock
	if e.resultTagged() && e.reg.panelEnabled.Load() {
		via, totalSrc, requestID, result, partial, _, _, rec := e.panelState()
		b := logging.DownloadBlock{
			ID: e.id, Mode: e.source, Image: e.image, Digest: e.digest, Method: e.method,
			Target: e.target, Req: requestID, Via: via, TotalSrc: totalSrc,
			ClientBytes: e.written.Load(), UpstreamBytes: e.written.Load(),
			ClientState: "ok", Partial: partial, Result: result,
			Elapsed: time.Since(e.startedAt),
		}
		// 轮询段：收尾块同样带**全部**候选尝试——否则下载一结束面板就只剩进度数字，
		// 恰好丢掉「谁试过、谁失败、谁被取消、为什么」（用户抱怨的正是这个信息丢失点）
		if rec != nil {
			b.Polls = rec.snapshot()
			b.PollTotal = len(b.Polls)
		}
		if b.Total = e.totalLength(); b.Total > 0 {
			b.UpstreamBytes = b.Total
		}
		// AB 分片段收尾快照：收尾块在注销时取（merge 已完成、logCompletion 已落「完成」
		// 事件，run 状态即终态）；ab==nil（总开关关闭）时不带该段——输出与旧版逐字节一致。
		if run := e.chunkRunRef(); run != nil {
			if ab := run.panelSnapshot(time.Now()); ab != nil {
				applyABTableOptions(ab, e.abTableMode, e.abFoldLimit)
				b.AB = ab
			}
		}
		fb = &b
	}
	e.reg.mu.Lock()
	if fb != nil {
		if len(e.reg.finishedBlocks) >= 32 { // 有界：面板异常长时间未消费时丢弃最早的
			e.reg.finishedBlocks = e.reg.finishedBlocks[1:]
		}
		e.reg.finishedBlocks = append(e.reg.finishedBlocks, *fb)
		// 汇总节拍器的收尾聚合（1.6.0 解耦新增）：面板轮只负责把收尾块逐块输出，
		// 「本轮完成/失败/写缓存」改由汇总块按自己的节拍统计——口径与
		// buildPanelSummary 一致（完成/已完成计入完成数并累计写缓存字节，其余计失败）。
		if finishedResultDone(fb.Result) {
			e.reg.sumDone++
			e.reg.sumCacheWritten += fb.ClientBytes
		} else {
			e.reg.sumFailed++
		}
	}
	delete(e.reg.m, e.id)
	e.reg.mu.Unlock()
}

// progressOrInit 返回 Server 级活跃下载注册表：New 已预构建，绕过 New 构造的 Server
// 惰性补建（防御风格与 prefetchHubOrInit 一致）。
func (s *Server) progressOrInit() *progressRegistry {
	s.progressMu.Lock()
	defer s.progressMu.Unlock()
	if s.progressReg == nil {
		s.progressReg = newProgressRegistry()
	}
	return s.progressReg
}

// progressRegister 登记一条活跃下载（各下载流共用入口，语义见 progressRegistry.register）。
func (s *Server) progressRegister(source, image, digest, method, target string, initial, total int64) *progressSummaryEntry {
	return s.progressOrInit().register(source, image, digest, method, target, initial, total, time.Now())
}

// StartProgressSummary 启动活跃下载周期进度汇总协程（main.go 在启动期调用，参照
// cache.StartJanitor 的 ctx 模式）：log.progress-summary-enabled=false 或间隔<=0 时不
// 启动；协程随 ctx 取消退出（进程退出 signal ctx 取消 → goroutine 退出，无泄漏）。
// 幂等：重复调用只启动一个协程（Server 级 sync.Once）。
//
// 面板模式（LOG_TYPE=line|json）下不启动：三条逐条进度日志由面板替换，避免同一份数据
// 既刷逐条日志又刷面板（也避免两个消费者争抢注册表的 started 计数）。
func (s *Server) StartProgressSummary(ctx context.Context) {
	if s.panelActive() {
		return
	}
	if ctx == nil {
		ctx = context.Background() // 防御：与 cache.Manager 的 nil ctx 兜底同风格
	}
	// 未经过 Validate 的构造场景兜底：cfg 为 nil 时按默认值（开启 + 10s）处理
	enabled, interval := true, config.DefaultProgressSummaryInterval
	if s.cfg != nil {
		enabled, interval = s.cfg.ProgressSummaryEnabled(), s.cfg.ProgressSummaryInterval()
	}
	if !enabled || interval <= 0 {
		return
	}
	s.progressOnce.Do(func() { go s.progressSummaryLoop(ctx, interval) })
}

// progressSummaryLoop 定时汇总循环：每 interval 输出一轮（无活跃下载时静默跳过）。
func (s *Server) progressSummaryLoop(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			s.emitProgressSummary(now, interval)
		}
	}
}

// emitProgressSummary 输出一轮活跃下载进度汇总：先一条汇总头（active 活跃数 + started
// 本轮新登记数 + 各来源活跃数量），再每个活跃下载一条进度。tick 时没有活跃下载、且本轮
// 也没有任何下载登记（没有被访问）时整轮静默；只有短下载落在窗口内时仍输出汇总头，
// 让运维在汇总周期里稳定看到「本轮有下载」的统计。
// 只读快照、不持注册表锁写日志（见文件头并发说明）。
func (s *Server) emitProgressSummary(now time.Time, interval time.Duration) {
	if s.panelActive() {
		return // 面板模式：进度输出统一走 log_panel.go（防御：正常路径不会启动本循环）
	}
	rows, started := s.progressOrInit().snapshotTick(now)
	if len(rows) == 0 && started == 0 {
		return // 本轮没有访问（无活跃下载、也无新登记）：整轮静默
	}
	// 各来源计数（汇总头用）：客户端下载（client/ridealong/resume）与异步下载（prefetch）
	// 在 source 上区分，看日志即可判断「当前带宽是客户端在拉还是后台预取在拉」
	var client, ridealong, resume, prefetch int
	for _, row := range rows {
		switch row.source {
		case dockerLogSourceClient:
			client++
		case dockerLogSourceRidealong:
			ridealong++
		case dockerLogSourceResume:
			resume++
		case dockerLogSourcePrefetch:
			prefetch++
		}
	}
	s.log.Info("活跃下载进度汇总",
		"active", len(rows),
		"started", started,
		"client", client,
		"ridealong", ridealong,
		"resume", resume,
		"prefetch", prefetch,
		"interval", interval.String())
	for _, row := range rows {
		// 键序：source 首位（docker 链路日志规范），image/digest 空值省略，其余字段沿用
		// 既有单流进度日志习惯（bytes 原始字节数、total 可得才输出、percent 0-100、
		// speed 人类可读速率、elapsed 自登记起的耗时）
		args := make([]any, 0, 20)
		args = append(args, "source", row.source)
		if row.image != "" {
			args = append(args, "image", row.image)
		}
		if row.digest != "" {
			args = append(args, "digest", row.digest)
		}
		args = append(args, "method", row.method, "bytes", row.bytes)
		if row.total > 0 {
			args = append(args, "total", row.total, "percent", progressSummaryPercent(row.bytes, row.total))
		}
		args = append(args,
			"speed", humanBytesPerSec(row.delta, row.window),
			"elapsed", fmt.Sprintf("%.1fs", row.elapsed.Seconds()),
		)
		s.log.Info("活跃下载进度", args...)
	}
}

// progressSummaryPercent 已下载占比（0-100 整数）：总长不可得时调用方不输出该字段；
// 上游声明值异常偏小时截到 100、异常偏大时截到 0，绝不输出越界值（与单流进度日志一致）。
func progressSummaryPercent(bytes, total int64) int {
	if total <= 0 {
		return 0
	}
	pct := int(float64(bytes) / float64(total) * 100)
	if pct < 0 {
		return 0
	}
	if pct > 100 {
		return 100
	}
	return pct
}

// panelTargetMaxLen 面板「请求」行显示的请求路径最大字符数（超出按字符截断后加 `...`）。
const panelTargetMaxLen = 200

// truncateTarget 按字符（rune）截断请求目标：不超过 max 时原样返回，超出保留前 max 个
// 字符并追加 `...`。按 rune 而非字节截断，避免把多字节 UTF-8 字符切成坏串。
func truncateTarget(s string, max int) string {
	if max <= 0 || len(s) <= max { // 字节数已不超限，必然不超字符数
		return s
	}
	r := []rune(s)
	if len(r) <= max {
		return s
	}
	return string(r[:max]) + "..."
}

// progressSummaryTotal 从响应头取 Content-Length 作为总长：解析失败 / 非正数返回 0
// （总长不可得，汇总不输出 total/percent）。搭车与预取两路各自持有响应头快照，共用本函数。
func progressSummaryTotal(header http.Header) int64 {
	if header == nil {
		return 0
	}
	if v, err := strconv.ParseInt(strings.TrimSpace(header.Get("Content-Length")), 10, 64); err == nil && v > 0 {
		return v
	}
	return 0
}

// copyBodyWithProgress 分块把读取器里的响应体流式写给客户端，并逐块累加活跃下载进度：
// 与 writeBodyWithProgress 语义完全一致（顺序写完整 body、遇错立即返回、短写按
// io.ErrShortWrite 处理，绝不吞字节），区别只在于 body 来自读取器（磁盘区间 / 落盘
// 临时文件）而不是整块内存——缓存 HIT 回放与区间切片回放都走这里，内存占用恒为一个块。
func copyBodyWithProgress(w io.Writer, r io.Reader, prog *progressSummaryEntry) error {
	const chunk = 64 * 1024
	buf := make([]byte, chunk)
	for {
		n, rerr := r.Read(buf)
		if n > 0 {
			wn, werr := w.Write(buf[:n])
			if wn > 0 {
				prog.addBytes(wn)
			}
			if werr != nil {
				return werr
			}
			if wn != n {
				return io.ErrShortWrite
			}
		}
		if rerr != nil {
			if errors.Is(rerr, io.EOF) {
				return nil
			}
			return rerr
		}
	}
}

// writeBodyWithProgress 分块写出响应体并逐块累加活跃下载进度：缓存/续传回放原实现一次
// w.Write(整个 body)，大 blob 单次写会阻塞数秒到数十秒，周期汇总在写期间只能看到 0 字节；
// 改成固定分块后 addBytes 才能反映真实进度。语义与一次 Write 等价（顺序写完整 body），
// 遇错立即返回、短写按 io.ErrShortWrite 处理，绝不吞字节。
func writeBodyWithProgress(w io.Writer, body []byte, prog *progressSummaryEntry) error {
	const chunk = 64 * 1024
	for len(body) > 0 {
		n := chunk
		if n > len(body) {
			n = len(body)
		}
		wn, err := w.Write(body[:n])
		if wn > 0 {
			prog.addBytes(wn)
		}
		if err != nil {
			return err
		}
		if wn != n {
			return io.ErrShortWrite
		}
		body = body[n:]
	}
	return nil
}
