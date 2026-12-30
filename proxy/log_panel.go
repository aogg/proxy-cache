// log_panel.go —— LOG_TYPE=line / json 的「下载面板」：多行块渲染、汇总块、候选轮询记录。
//
// 与 progress_summary.go 的分工：
//   - progress_summary.go 维护 Server 级活跃下载注册表（entry：id/source/image/digest/
//     bytes/total/elapsed），text 模式每 progress-summary-interval 输出一条汇总 + 每下载
//     一条进度；
//   - 本文件只服务 LOG_TYPE=line|json：面板循环每 log.panel-interval（默认 10s，1.6.0
//     起从 30s 收紧；env PROXY_CACHE_LOG_PANEL_INTERVAL 可覆盖）把
//     **每个活跃 docker 下载**渲染成一个多行块（客户端进度 / 代理侧进度 / 轮询 / 分块
//     远端 / 拼接游标），并输出本周期结束的收尾块；json 模式改为每块一行 JSON（JSONL）；
//   - 汇总块（1.6.0 起与面板循环解耦）：由本文件的独立汇总节拍器（logPanelSummaryLoop）
//     每 log.progress-summary-interval（默认 10s，env PROXY_CACHE_PROGRESS_SUMMARY_INTERVAL
//     可覆盖，与 text 模式周期汇总共用同一配置口径）输出一个总总结块。面板循环只负责
//     进行中块、收尾块与游标行，两个节拍互不等待——面板轮指纹无变化静默时，汇总块照常
//     按自己的节奏输出（反之亦然）。
//
// 关键数据来源：
//   - 客户端字节 = entry.written（既有热路径原子累加，写客户端与累积缓冲同源）；
//   - 代理侧字节 = 单源时同 written；挂了多源合并器时 = mergerBase + Σ(各源 readPos-start)
//     （各源可能领先客户端游标，这正是「客户端进度 vs 代理进度」要区分的东西）；
//   - 分块行来自 slowMerger 的锁内快照（slowSource.name/start/readPos/eof/pruned），
//     单源速率用两次面板快照的 readPos 差 / 窗口算（首轮为 0）；
//   - 轮询行来自候选扫描时写入 context 的 panelRecorder（只输出本周期新增尝试）。
//
// 并发约定：面板线程只做「锁内拷快照、锁外格式化与写日志」，绝不持注册表锁或合并器锁
// 做 IO（与 emitProgressSummary 的既有约定一致）。
package proxy

import (
	"context"
	"fmt"
	"io"
	"net/url"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"proxy-cache/config"
	"proxy-cache/logging"
)

// //////////////////  候选轮询记录器（挂到下载条目上）  start  ////////////////////////////////

// panelRecorderKey 是 panelRecorder 在 context 中的键（候选扫描经 r.Context() 取用：
// 同一请求的候选尝试无论发生在哪个 goroutine，都写进同一个记录器）。
type panelRecorderKey struct{}

// panelRecorder 记录一个请求的全部候选尝试（面板轮询段的数据源）。
// 面板每个周期都把**全部**尝试逐行输出（不折叠、不截断）：条目数天然有界——候选数 ×
// （1+item 原地重试）×(1+整轮重试) + 「未放行」补记，因此不再设丢弃上限（旧版
// maxPanelPolls=64 会在候选多 / 重试多的配置下把第 65 条起悄悄丢掉，这本身就是
// 用户抱怨的「信息丢失」的一部分）。
type panelRecorder struct {
	mu    sync.Mutex
	polls []logging.PollEntry
}

// newPanelRecorder 创建记录器。
func newPanelRecorder() *panelRecorder { return &panelRecorder{} }

// record 追加一条候选尝试并返回其面板序号（1 基；序号由记录器统一分配，跨轮次递增）。
// 返回值供调用方回填「谁胜出」——面板上其他候选的「已取消」原因要写清胜出者的 #N。
func (r *panelRecorder) record(p logging.PollEntry) int {
	if r == nil {
		return 0
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if p.N <= 0 {
		p.N = len(r.polls) + 1 // 序号由记录器统一分配（跨轮次递增）
	}
	r.polls = append(r.polls, p)
	return p.N
}

// snapshot 返回全部尝试的快照（拷贝，锁外渲染）。
func (r *panelRecorder) snapshot() []logging.PollEntry {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]logging.PollEntry, len(r.polls))
	copy(out, r.polls)
	return out
}

// panelRecorderFrom 从请求 context 取记录器（无则 nil）。
func panelRecorderFrom(ctx context.Context) *panelRecorder {
	if ctx == nil {
		return nil
	}
	rec, _ := ctx.Value(panelRecorderKey{}).(*panelRecorder)
	return rec
}

// //////////////////  候选轮询记录器  end  //////////////////////////////////////////////////

// //////////////////  条目面板方法  start  //////////////////////////////////////////////////

// setPanelMeta 登记面板用的通道/总长来源/请求 id（各下载流登记后立即调用）。
func (e *progressSummaryEntry) setPanelMeta(via, totalSrc, requestID string) {
	if e == nil {
		return
	}
	e.panelMu.Lock()
	e.via = strings.TrimSpace(via)
	e.totalSrc = totalSrc
	e.requestID = requestID
	e.panelMu.Unlock()
}

// setPartial 登记半截续传信息（仅 resume 路径）。
func (e *progressSummaryEntry) setPartial(bytes, start, gap int64) {
	if e == nil {
		return
	}
	e.panelMu.Lock()
	e.partial = logging.PartialInfo{Present: true, Bytes: bytes, Start: start, Gap: gap}
	e.panelMu.Unlock()
}

// attachMerger 挂上多源合并器（挂上时已写给客户端的字节数作为代理侧进度基线）。
func (e *progressSummaryEntry) attachMerger(m *slowMerger) {
	if e == nil || m == nil {
		return
	}
	e.panelMu.Lock()
	e.merger = m
	e.mergerBase = e.written.Load()
	e.panelMu.Unlock()
}

// attachChunkRun 挂上真分片引擎运行态（多源分片 AB 总开关开启时才有人调用；面板的
// 「策略 / 在飞 / 最近事件」与收尾「分片 / 分表明细 / 分表小计 / 事件线 / 闸门 / 账本 /
// 游标」段的数据源，见 panel_chunk.go 的 panelSnapshot——TODO(P0-8) 的落地）。
// mode/foldLimit 为分表明细配置（chunked-download-panel-shard-table-mode / -fold-limit），
// 由 Server 侧读好传入（entry 不持 Server 引用）。
func (e *progressSummaryEntry) attachChunkRun(run *chunkDownloadRun, mode string, foldLimit int) {
	if e == nil || run == nil || run.ab == nil {
		// 总开关关闭的旧路径（run.ab==nil）不挂：面板块保持旧形态，输出逐字节一致。
		return
	}
	e.panelMu.Lock()
	e.chunkRun = run
	e.abTableMode = mode
	e.abFoldLimit = foldLimit
	e.panelMu.Unlock()
}

// chunkRunRef 取挂上的分片引擎运行态（无则 nil；锁内读指针，快照在 run 自己的锁内做）。
func (e *progressSummaryEntry) chunkRunRef() *chunkDownloadRun {
	if e == nil {
		return nil
	}
	e.panelMu.Lock()
	defer e.panelMu.Unlock()
	return e.chunkRun
}

// attachRecorder 挂上候选轮询记录器。
func (e *progressSummaryEntry) attachRecorder(rec *panelRecorder) {
	if e == nil || rec == nil {
		return
	}
	e.panelMu.Lock()
	e.recorder = rec
	e.panelMu.Unlock()
}

// finish 标记下载收尾结果（完成 / 客户端断开 / 失败…）：注销时据此进入面板的收尾块与
// 汇总的完成/失败计数。text 模式下注册表未启用面板，本方法只写一个字段，零行为变化。
func (e *progressSummaryEntry) finish(result string) {
	if e == nil || result == "" {
		return
	}
	e.panelMu.Lock()
	e.result = result
	e.panelMu.Unlock()
}

// panelState 拷贝面板渲染需要的稳定字段（锁内）。
func (e *progressSummaryEntry) panelState() (via, totalSrc, requestID, result string, partial logging.PartialInfo, merger *slowMerger, mergerBase int64, rec *panelRecorder) {
	e.panelMu.Lock()
	defer e.panelMu.Unlock()
	return e.via, e.totalSrc, e.requestID, e.result, e.partial, e.merger, e.mergerBase, e.recorder
}

// summaryBlock 汇总节拍器用的轻量块（1.6.0 解耦新增）：只填汇总块需要的字段（来源 /
// 进度 / 速率 / 总长），刻意不走 buildDownloadBlock——那会推进面板速率基线（panelPrev）
// 与指纹（lastPanelFingerprint），两个节拍共用会把面板轮的速率窗口与门控语义搅乱。
// 速率用条目自己的汇总基线 summaryPrev（区间 = 两次汇总节拍之间），与面板速率互不影响。
// total 在注册表锁内读取（调用方 panelSummarySnapshot 持锁），其余字段锁内取、merger
// 纯读快照锁外调（不推进合并器面板基线，见 slowMerger.pulledBytes）。
func (e *progressSummaryEntry) summaryBlock(now time.Time) logging.DownloadBlock {
	written := e.written.Load()
	// total 直接读字段：调用方 panelSummarySnapshot 已持注册表锁（sync.Mutex 不可重入，
	// 这里绝不能再走 totalLength / reg.mu.Lock，否则自锁死锁）
	total := e.total
	e.panelMu.Lock()
	merger, mergerBase, result := e.merger, e.mergerBase, e.result
	e.panelMu.Unlock()
	upstream := written
	if merger != nil {
		upstream = mergerBase + merger.pulledBytes()
	}
	e.panelMu.Lock()
	prev := e.summaryPrev
	dt := now.Sub(prev.at).Seconds()
	clientBPS, upstreamBPS := 0.0, 0.0
	if prev.at.IsZero() {
		// 首轮没有上一帧基线：用「自下载开始」当窗口，与面板首轮口径一致
		if el := now.Sub(e.startedAt).Seconds(); el > 0 {
			clientBPS = float64(written) / el
			upstreamBPS = float64(upstream) / el
		}
	} else if dt > 0 {
		clientBPS = float64(written-prev.written) / dt
		upstreamBPS = float64(upstream-prev.upstream) / dt
		if clientBPS < 0 {
			clientBPS = 0
		}
		if upstreamBPS < 0 {
			upstreamBPS = 0
		}
	}
	e.summaryPrev = struct {
		written  int64
		upstream int64
		at       time.Time
	}{written: written, upstream: upstream, at: now}
	e.panelMu.Unlock()
	return logging.DownloadBlock{
		ID: e.id, Mode: e.source, Total: total,
		ClientBytes: written, UpstreamBytes: upstream,
		SpeedBPS: clientBPS, UpstreamSpeedBPS: upstreamBPS,
		// Result 原样带上（通常为空）：已 finish 未注销的瞬间与旧口径一致（不进明细行）
		Result: result,
	}
}

// //////////////////  条目面板方法  end  ////////////////////////////////////////////////////

// //////////////////  合并器快照（分块段数据源）  start  ////////////////////////////////////////

// slowMerger.panelSnapshot 锁内复制各源状态并推进面板速率基线，锁外格式化：
// 返回每源一行（序号/区间/远端 host/已收/速率/状态）、拼接游标、缺口、存活/总数。
func (m *slowMerger) panelSnapshot(now time.Time) (chunks []logging.ChunkEntry, cursor, gap, gapOff int64, alive, total, pruned int, finished bool) {
	if m == nil {
		return nil, 0, 0, 0, 0, 0, 0, false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	cursor = m.next
	finished = m.finished
	if m.knownTotal > 0 && m.next < m.knownTotal && (m.finished || m.allSourcesDeadLocked()) {
		// 全部源耗尽仍未到总长：剩余区间即缺口（合并器保证已写部分连续，缺口只可能在尾部）
		gap = m.knownTotal - m.next
		gapOff = m.next
	}
	for i, src := range m.sources {
		got := src.readPos - src.start
		if got < 0 {
			got = 0
		}
		state := "下载中"
		reason := ""
		switch {
		case src.pruned != "":
			state, reason = "剪枝", src.pruned
		case src.pending:
			state = "待定"
		case src.eof:
			state = "EOF"
		case src.readPos == src.panelLastPos && now.Sub(src.panelLastAt) > 5*time.Second:
			state = "停滞"
		}
		speed := 0.0
		if !src.panelLastAt.IsZero() {
			dt := now.Sub(src.panelLastAt).Seconds()
			if dt > 0 {
				speed = float64(src.readPos-src.panelLastPos) / dt
				if speed < 0 {
					speed = 0
				}
			}
		}
		src.panelLastPos, src.panelLastAt = src.readPos, now
		if src.pruned != "" {
			pruned++
		} else if !src.eof {
			alive++
		}
		total++
		chunks = append(chunks, logging.ChunkEntry{
			N:        i + 1,
			Start:    src.start,
			End:      src.end,
			HasEnd:   src.end > src.start,
			Remote:   hostOf(src.name),
			State:    state,
			Got:      got,
			SpeedBPS: speed,
			Reason:   reason,
		})
	}
	return chunks, cursor, gap, gapOff, alive, total, pruned, finished
}

// allSourcesDeadLocked 是否全部源已死（剪枝/失败/EOF 且无缓冲可消费）；m.mu 下调用。
func (m *slowMerger) allSourcesDeadLocked() bool {
	for _, src := range m.sources {
		if src.pruned != "" {
			continue
		}
		if !src.eof || src.bufBytes > 0 || src.pending {
			return false
		}
	}
	return true
}

// pulledBytes 纯读快照：合并器内各源已读取的字节数之和（Σ(readPos-start)，截负为 0）。
// 与 panelSnapshot 不同，本方法**不推进任何速率基线**——汇总块独立节拍器（summaryBlock）
// 用它统计代理侧进度，绝不干扰面板轮 buildDownloadBlock 的分块速率窗口（1.6.0 解耦）。
func (m *slowMerger) pulledBytes() int64 {
	if m == nil {
		return 0
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	var pulled int64
	for _, src := range m.sources {
		got := src.readPos - src.start
		if got > 0 {
			pulled += got
		}
	}
	return pulled
}

// //////////////////  合并器快照  end  ////////////////////////////////////////////////////////

// //////////////////  面板循环与渲染  start  //////////////////////////////////////////////////

// StartLogPanel 启动下载面板协程（main.go 在启动期调用）：
// 仅 LOG_TYPE=line|json 且 log.panel-interval>0 时启动，随 ctx 取消退出（无泄漏）。
// 幂等：重复调用只启动一次（面板循环 + 汇总块独立节拍器都挂同一个 sync.Once）。
func (s *Server) StartLogPanel(ctx context.Context) {
	if s.cfg == nil || !s.cfg.LogPanelEnabled() {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	s.panelOnce.Do(func() {
		reg := s.progressOrInit()
		reg.panelEnabled.Store(true)
		jsonMode := s.cfg.LogType() == config.LogTypeJSON
		go s.logPanelLoop(ctx, s.cfg.LogPanelInterval(), jsonMode)
		// 汇总块独立节拍器（1.6.0 解耦）：与 text 模式周期汇总共用同一配置——间隔
		// log.progress-summary-interval（默认 10s，env PROXY_CACHE_PROGRESS_SUMMARY_INTERVAL
		// 覆盖 yaml），enabled=false 或间隔 <=0 时不启动（面板只剩进行中块/收尾块/游标行，
		// 不再有汇总块）。随同一 ctx 取消退出。
		if s.cfg.ProgressSummaryEnabled() {
			if interval := s.cfg.ProgressSummaryInterval(); interval > 0 {
				go s.logPanelSummaryLoop(ctx, interval, jsonMode)
			}
		}
	})
}

// SetPanelWriter 替换面板输出目标（测试注入 buffer 用；默认 os.Stderr）。
func (s *Server) SetPanelWriter(w io.Writer) {
	if w == nil {
		return
	}
	s.panelOut = w
}

// panelWriter 返回面板输出目标（默认 stderr）。
func (s *Server) panelWriter() io.Writer {
	if s.panelOut != nil {
		return s.panelOut
	}
	return os.Stderr
}

// logPanelLoop 面板定时循环：每 interval 渲染一轮（无变化静默跳过）。
func (s *Server) logPanelLoop(ctx context.Context, interval time.Duration, jsonMode bool) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			s.emitLogPanel(now, jsonMode)
		}
	}
}

// logPanelSummaryLoop 汇总块独立节拍循环（1.6.0，与面板循环解耦）：每 interval 输出
// 一个汇总块（line 文本 / json 单行）；随 ctx 取消退出（与 logPanelLoop 同生命周期）。
func (s *Server) logPanelSummaryLoop(ctx context.Context, interval time.Duration, jsonMode bool) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			s.emitLogPanelSummary(now, jsonMode)
		}
	}
}

// emitLogPanel 输出一轮面板：每个活跃下载一块 + 本周期结束的收尾块（含游标行）。
// 1.6.0 起汇总块不再附带在本循环里——它由独立的汇总节拍器 emitLogPanelSummary 按
// log.progress-summary-interval（默认 10s）输出，两个节拍互不等待；本轮指纹无变化
// 则整轮静默（节奏与门控语义与 1.5.0 一致）。
func (s *Server) emitLogPanel(now time.Time, jsonMode bool) {
	reg := s.progressOrInit()
	entries, started, finishedBlocks := reg.panelSnapshot(now)
	if len(entries) == 0 && started == 0 && len(finishedBlocks) == 0 {
		return
	}
	blocks := make([]logging.DownloadBlock, 0, len(entries)+len(finishedBlocks))
	changed := started > 0 || len(finishedBlocks) > 0
	for _, e := range entries {
		b, ch := s.buildDownloadBlock(e, now)
		blocks = append(blocks, b)
		if ch {
			changed = true
		}
	}
	// 收尾块：本周期内已结束的下载，各输出一次（带「结果」行）后丢弃
	blocks = append(blocks, finishedBlocks...)
	if !changed {
		return
	}
	out := s.panelWriter()
	for _, b := range blocks {
		if jsonMode {
			if line := logging.JSONDownload(b); line != "" {
				fmt.Fprintln(out, line)
			}
			continue
		}
		fmt.Fprintln(out, logging.RenderDownload(b))
	}
}

// emitLogPanelSummary 输出一个汇总块（汇总块独立节拍器，1.6.0 解耦）：活跃分布 / 吞吐 /
// 明细 / 本轮新登记与收尾统计。空闲不空转：没有活跃下载、且自上轮以来也没有新登记或
// 收尾（完成/失败）时整轮静默，一行都不输出。
func (s *Server) emitLogPanelSummary(now time.Time, jsonMode bool) {
	active, started, done, failed, cacheWritten := s.progressOrInit().panelSummarySnapshot(now)
	if len(active) == 0 && started == 0 && done == 0 && failed == 0 {
		return
	}
	summary := buildPanelSummary(now, active, started, done, failed, cacheWritten)
	out := s.panelWriter()
	if jsonMode {
		if line := logging.JSONSummary(summary); line != "" {
			fmt.Fprintln(out, line)
		}
		return
	}
	fmt.Fprintln(out, logging.RenderSummary(summary))
}

// buildDownloadBlock 把一个活跃下载条目渲染成面板块，并做「本轮是否有变化」判定。
//
// P0-8 已落地：真分片下载（chunkDownloadRun）经 attachChunkRun 挂到条目上后，进行中块
// 在进度行之下新增「策略 / 在飞 / 最近事件」三行；快照走 chunkDownloadRun.panelSnapshot
// （同 slowMerger.panelSnapshot 的约定：锁内复制、锁外格式化）。总开关
// chunked-download-multi-source-ab 关闭时条目不带 chunkRun（attach 直接返回），面板块
// 与旧版逐字节一致；同口径数据仍打进 slog（「真分片下载自适应并发决策」与
// 「真分片下载完成」两行）。
func (s *Server) buildDownloadBlock(e *progressSummaryEntry, now time.Time) (logging.DownloadBlock, bool) {
	via, totalSrc, requestID, result, partial, merger, mergerBase, rec := e.panelState()
	written := e.written.Load()
	upstream := written
	var chunks []logging.ChunkEntry
	var cursor, gap, gapOff int64
	var alive, total, pruned int
	chunkState := ""
	singleHost := ""
	// AB 分片段快照（总开关开启的分片路径才非 nil）：锁内拷贝在 panelSnapshot 内完成，
	// 这里只做锁外的折叠与挂载。
	var ab *logging.ABPanel
	abFingerprint := ""
	if run := e.chunkRunRef(); run != nil {
		if ab = run.panelSnapshot(now); ab != nil {
			mode, foldLimit := s.abTableOptions()
			applyABTableOptions(ab, mode, foldLimit)
			abFingerprint = ab.Fingerprint
		}
	}
	if merger != nil {
		chunks, cursor, gap, gapOff, alive, total, pruned, _ = merger.panelSnapshot(now)
		var pulled int64
		var states []string
		for _, c := range chunks {
			pulled += c.Got
			states = append(states, c.State)
		}
		upstream = mergerBase + pulled
		chunkState = strings.Join(states, ",")
		if len(chunks) == 1 {
			singleHost = chunks[0].Remote
		}
	}
	// 区间速率：与上次面板快照求差（首轮为 0；面板节拍即统计窗口）
	e.panelMu.Lock()
	prev := e.panelPrev
	dt := now.Sub(prev.at).Seconds()
	clientBPS, upstreamBPS := 0.0, 0.0
	if prev.at.IsZero() {
		// 首轮没有上一帧基线：用「自下载开始」当窗口，避免第一块总是 0B/s
		if el := now.Sub(e.startedAt).Seconds(); el > 0 {
			clientBPS = float64(written) / el
			upstreamBPS = float64(upstream) / el
		}
	} else if dt > 0 {
		clientBPS = float64(written-prev.written) / dt
		upstreamBPS = float64(upstream-prev.upstream) / dt
		if clientBPS < 0 {
			clientBPS = 0
		}
		if upstreamBPS < 0 {
			upstreamBPS = 0
		}
	}
	e.panelPrev = struct {
		written  int64
		upstream int64
		at       time.Time
	}{written: written, upstream: upstream, at: now}
	e.panelMu.Unlock()

	elapsed := now.Sub(e.startedAt)
	avg := 0.0
	if elapsed > 0 {
		avg = float64(written) / elapsed.Seconds()
	}
	// 轮询：全部候选尝试每个周期都全量输出（不折叠成「本轮无新增」、不截断只留最近 8 条）
	var polls []logging.PollEntry
	if rec != nil {
		polls = rec.snapshot()
	}
	block := logging.DownloadBlock{
		ID: e.id, Mode: e.source, Image: e.image, Digest: e.digest,
		Method: e.method, Target: e.target, Req: requestID,
		Via: via, Total: e.totalLength(), TotalSrc: totalSrc,
		ClientBytes: written, UpstreamBytes: upstream,
		ClientState: "ok", Partial: partial,
		SpeedBPS: clientBPS, UpstreamSpeedBPS: upstreamBPS, AvgBPS: avg,
		Elapsed: elapsed,
		Polls:   polls, PollTotal: len(polls),
		Chunks: chunks, ChunkTotal: total, ChunkAlive: alive, ChunkPruned: pruned,
		SingleSource: total <= 1, SourceHost: singleHost,
		Cursor: cursor, Gap: gap, GapOff: gapOff,
		Result: result,
		AB:     ab,
	}
	if ab != nil {
		// 真分片引擎挂载（审查 P1-2）：merger==nil 时上面 total<=1 → SingleSource=true、
		// SourceHost=""，进行中块与收尾块都会渲染出自相矛盾的「分块 单源直连（无 Range）
		// ← —」行——12 路多源分片显示「单源直连」直接误导排障。分片引擎的逐路明细已由
		// AB 段（在飞 / 分表明细 / 游标）承载，这里归零旧分块段的单源标记（该标记只参与
		// 文本渲染，不进 JSON）。
		block.SingleSource = false
		block.SourceHost = ""
	}
	if len(chunks) > 8 {
		idle, eof := 0, 0
		for _, c := range chunks[8:] {
			switch c.State {
			case "下载中":
				idle++
			case "EOF":
				eof++
			}
		}
		block.Chunks = chunks[:8]
		block.ChunksFolded = len(chunks) - 8
		block.ChunkFoldedIdle = idle
		block.ChunkFoldedEOF = eof
	}
	// 变化检测：字节数/代理侧/结果/候选新增/分块状态/AB 快照任一变化即视为「本轮有变化」
	//（AB==nil 时指纹与旧版逐字符一致，不影响无变化静默判定）
	fingerprint := fmt.Sprintf("%d|%d|%s|%d|%s|%s", written, upstream, result, len(polls), chunkState, abFingerprint)
	e.panelMu.Lock()
	changed := fingerprint != e.lastPanelFingerprint
	e.lastPanelFingerprint = fingerprint
	e.panelMu.Unlock()
	return block, changed
}

// totalLength 读条目总长（注册表锁内，与 setTotal 一致）。
func (e *progressSummaryEntry) totalLength() int64 {
	e.reg.mu.Lock()
	defer e.reg.mu.Unlock()
	return e.total
}

// finishedResultDone 收尾结果是否计入「完成」（收尾统计与汇总块共用的单一口径）：
// 「完成」「已完成」算完成，其余（失败 / 客户端断开 / 上游错误等）算失败。
func finishedResultDone(result string) bool {
	return result == "完成" || result == "已完成"
}

// buildPanelSummary 组装汇总块：活跃数按来源分布、吞吐、本轮新登记/完成/失败、缓存写入。
// 1.6.0 解耦后由汇总节拍器调用：active 为活跃下载的轻量块（summaryBlock，只填汇总需要
// 的字段）；started 为自上轮以来新登记数；done / failed / cacheWritten 为自上轮以来的
// 收尾聚合（注册表在注销时累计，见 progressRegistry 的 sum* 字段）。
func buildPanelSummary(now time.Time, active []logging.DownloadBlock, started uint64, done, failed int, cacheWritten int64) logging.SummaryBlock {
	sum := logging.SummaryBlock{Time: now, New: int(started)}
	var clientBPS, prefetchBPS float64
	for _, b := range active {
		switch b.Mode {
		case dockerLogSourceClient:
			sum.Client++
			clientBPS += b.SpeedBPS
		case dockerLogSourceRidealong:
			sum.Ridealong++
			clientBPS += b.SpeedBPS
		case dockerLogSourceResume:
			sum.Resume++
			clientBPS += b.SpeedBPS
		case dockerLogSourcePrefetch:
			sum.Prefetch++
			prefetchBPS += b.UpstreamSpeedBPS
		}
		if b.Result == "" {
			sum.Details = append(sum.Details, fmt.Sprintf("dl#%d %s %d%%", b.ID, b.Mode, percentOfInt(b.UpstreamBytes, b.Total)))
		}
	}
	sum.Done, sum.Failed, sum.CacheWritten = done, failed, cacheWritten
	sum.ClientBPS, sum.PrefetchBPS = clientBPS, prefetchBPS
	sum.TotalBPS = clientBPS + prefetchBPS
	sum.Active = sum.Client + sum.Ridealong + sum.Resume + sum.Prefetch
	sort.Slice(sum.Details, func(i, j int) bool { return sum.Details[i] < sum.Details[j] })
	return sum
}

// percentOfInt 0-100 整数百分比（总长未知返回 0）。
func percentOfInt(n, total int64) int {
	if total <= 0 || n <= 0 {
		return 0
	}
	p := int(float64(n) / float64(total) * 100)
	if p > 100 {
		p = 100
	}
	return p
}

// //////////////////  面板循环与渲染  end  ////////////////////////////////////////////////////

// //////////////////  注册表面板快照  start  //////////////////////////////////////////////////

// panelSnapshot 面板一轮的注册表快照：活跃条目（按 id 升序）、本轮新登记数、本周期已
// 结束下载的收尾块（取走即清空）。text 模式不调用本方法。
func (r *progressRegistry) panelSnapshot(now time.Time) ([]*progressSummaryEntry, uint64, []logging.DownloadBlock) {
	r.mu.Lock()
	defer r.mu.Unlock()
	started := r.started
	r.started = 0
	finished := r.finishedBlocks
	r.finishedBlocks = nil
	if len(r.m) == 0 {
		return nil, started, finished
	}
	rows := make([]*progressSummaryEntry, 0, len(r.m))
	for _, e := range r.m {
		rows = append(rows, e)
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i].id < rows[j].id })
	return rows, started, finished
}

// //////////////////  注册表面板快照  end  ////////////////////////////////////////////////////

// //////////////////  小工具  start  //////////////////////////////////////////////////////////

// panelActive 面板是否启用（LOG_TYPE=line|json 且 panel-interval>0）；text 模式恒 false。
func (s *Server) panelActive() bool {
	return s.cfg != nil && s.cfg.LogPanelEnabled()
}

// newPanelRecorderIfNeeded 面板模式下创建候选尝试记录器，text 模式返回 nil（零开销）。
func (s *Server) newPanelRecorderIfNeeded() *panelRecorder {
	if !s.panelActive() {
		return nil
	}
	return newPanelRecorder()
}

// resultTagged 条目的收尾结果是否已标记（注销时据此决定是否进收尾块）。
func (e *progressSummaryEntry) resultTagged() bool {
	e.panelMu.Lock()
	defer e.panelMu.Unlock()
	return e.result != ""
}

// recordPanelPoll 把一次候选尝试写进请求上下文里的记录器（无记录器时静默跳过），
// 返回该条目的面板序号（1 基；无记录器时返回 0）。
func recordPanelPoll(ctx context.Context, p logging.PollEntry) int {
	rec := panelRecorderFrom(ctx)
	if rec == nil {
		return 0
	}
	return rec.record(p)
}

// hostOf 从候选/源 URL 取 host（面板只显示远端 host，不显示整条长 URL）；
// 解析失败回退截断后的原始地址。
func hostOf(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "—"
	}
	if u, err := url.Parse(raw); err == nil && u.Host != "" {
		return u.Host
	}
	return truncate(raw, 60)
}

// requestIDSep 请求 id 生成器（8 位十六进制，进程内自增；仅用于日志关联）。
var requestIDSeq atomic.Uint64

// newRequestID 生成一个请求关联 id（面板/JSON 的 req 键）。
func newRequestID() string {
	return fmt.Sprintf("%08x", requestIDSeq.Add(1))
}

// //////////////////  小工具  end  ////////////////////////////////////////////////////////////
