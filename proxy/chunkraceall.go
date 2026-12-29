// chunkraceall.go —— 分片内竞速策略A（全分片、5% 先到者保留、落败立即取消）。
//
// 规则（手工记录「多源分片并发竞速[竞速策略A]」）：
//   - 分片内进度最新到达 5% 的保留后撤销其他进度慢的：实现为**先到达门槛者胜出**；
//   - 门槛 = clamp(片长 × ratio, 64KB, 4MB)（ratio 默认 0.05，配置可调）；每个分片的
//     首块长度由 planShardBlocksWithRace 放大到至少该门槛，使一次竞速完整覆盖 5%
//     （34MB 片真的竞速约 1.7MB，不会被 512KB 常规块截断）；
//   - 参与方默认 2 路（主源 + 1 备源，可配 2~3）；每路占进程账本一张票（含落败路）；
//   - 红线条条保留：主路（含非胜者主源）同样做 HTML 判断、206+Content-Range 严格校验
//     （仅胜者既有连接的不带 Range 200 流除外）与非胜者源跨源 64KB guard 对账；备源
//     胜出前同样必须过 guard，不一致判源坏；guard 不可得时绝不默认信任非胜者源（该路
//     失败/换源，可用胜者流兜底）；
//   - 落败路立即 cancel + 关闭底层连接，只计 netRecv（readProbeFirst/run.noteRecv 已接
//     全局限速），不写块缓冲、不计 netEff；
//   - 胜出流（含备源胜出）在 run.mu 下登记 task.res，客户端断开/A 抢占/暂停时能被
//     abortAll/pauseB 立即关闭，不留悬挂连接；结束时 detach；
//   - 仅总开关开启（run.ab != nil）+ race-strategy-a-enabled 时生效；总开关关闭时旧
//     chunkrace.go 的 raceFirstTask 路径保持不变。

package proxy

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// errABGuardUnavailable 严格引擎下非胜者源拿不到跨源 guard：不是源内容坏，但绝不能
// 默认信任未对账字节，该路失败/换源（可用胜者流兜底）。
var errABGuardUnavailable = errors.New("跨源 guard 不可用，拒绝未对账的非胜者源")

// abRacePath 一条竞速路的状态。
type abRacePath struct {
	src      *chunkSource
	which    int // 0 = 主源，>0 = 备源序号
	ticket   *quotaTicket
	extra    bool // 是否备源（需要归还 src.active + ticket）
	released atomic.Bool
	cancel   context.CancelFunc
}

// pickABRaceBackupsLocked 挑选竞速备源（run.mu 下调用）：排除主源、已剔除、冷却中、
// 慢层、已达快层单源上限的源；最多 n 个。
func (run *chunkDownloadRun) pickABRaceBackupsLocked(main *chunkSource, n int) []*chunkSource {
	if run.pool == nil || n <= 0 {
		return nil
	}
	now := time.Now()
	var out []*chunkSource
	for _, s := range run.pool.sources {
		if s == nil || s == main || s.removed {
			continue
		}
		if s.tier != chunkSourceTierFast {
			continue
		}
		if s.active >= run.fastPerSource {
			continue
		}
		if run.sourceSlowCoolingLocked(s, now) {
			continue
		}
		out = append(out, s)
		if len(out) >= n {
			break
		}
	}
	return out
}

// checkABRaceResponse 校验一条竞速流的响应红线：
//   - 所有路径都判 HTML 反爬/错误页；
//   - 非胜者既有连接（!usedWinner）必须 206 + Content-Range 严格匹配；
//   - 非胜者源（!src.isWinner）必须成功取得非空跨源 guard（不可得返回 guardUnavailable，
//     不判源坏但拒绝该路）；guard 内容比对由调用方在读到前缀后执行。
func (run *chunkDownloadRun) checkABRaceResponse(ctx context.Context, task *chunkTask, src *chunkSource,
	st *chunkStream, usedWinner bool) (guard []byte, err error, kind chunkSourceFailure, sourceFault, guardUnavailable bool) {
	if st == nil || st.res == nil {
		return nil, errors.New("竞速流为空"), chunkSourceFailure{}, false, false
	}
	if htmlPageContentType(st.res.header.Get("Content-Type")) {
		return nil, fmt.Errorf("竞速源返回 HTML 页（content-type=%s）", st.res.header.Get("Content-Type")),
			chunkFailureHTML, true, false
	}
	if !usedWinner {
		if verr := validateChunkRange(st.res.status, st.res.header, task.start, task.end, run.total); verr != nil {
			if st.res.status == http.StatusOK {
				return nil, verr, chunkFailureRangeUnsupported, true, false
			}
			return nil, verr, chunkFailureBadRange, true, false
		}
	}
	if src != nil && !src.isWinner {
		g, ok := run.taskGuardAtContext(ctx, task, task.start)
		if !ok || len(g) == 0 {
			if cerr := ctx.Err(); cerr != nil {
				return nil, cerr, chunkSourceFailure{}, false, false
			}
			run.invalidateGuardAt(task, task.start)
			return nil, fmt.Errorf("%w: 偏移 %d", errABGuardUnavailable, task.start),
				chunkSourceFailure{}, false, true
		}
		guard = g
	}
	return guard, nil, chunkSourceFailure{}, false, false
}

// startABRaceGoroutine 在 run.mu 保护下登记并启动策略A竞速协程：
// merge 收口置 abRaceStopped 后一律拒绝，避免 Wait 与 Add 并发（WaitGroup misuse/race）。
func (run *chunkDownloadRun) startABRaceGoroutine(fn func()) bool {
	if run == nil || fn == nil {
		return false
	}
	run.mu.Lock()
	if run.abRaceStopped {
		run.mu.Unlock()
		return false
	}
	run.abRaceWG.Add(1)
	run.mu.Unlock()
	go func() {
		defer run.abRaceWG.Done()
		fn()
	}()
	return true
}

// raceShardTask 尝试对任务所属分片执行竞速策略A。返回 true = 本任务已由竞速流程处理
// （完成/重新排队/失败），调用方必须 return；false = 不适用（继续走普通 fetchTask）。
func (run *chunkDownloadRun) raceShardTask(task *chunkTask, mainSrc *chunkSource, useWinner bool) bool {
	ab := run.ab
	if ab == nil || !ab.raceEnabled || task == nil || mainSrc == nil {
		return false
	}
	// 暂停/终止中的 B 不再发起新竞速
	if run.isPausedB() || run.isAborted() {
		return false
	}
	// 只有分片首块发起一次竞速（首块长度已覆盖分片 5% 门槛；后续块由普通调度/窃取/尾竞速处理）
	var sh *chunkShard
	var shLen int64
	run.mu.Lock()
	if run.abRaceStopped || run.aborted {
		run.mu.Unlock()
		return true
	}
	if ab.shards == nil {
		run.mu.Unlock()
		return false
	}
	si := task.shardIndex
	if si < 0 || si >= len(ab.shards) {
		run.mu.Unlock()
		return false
	}
	sh = ab.shards[si]
	if sh == nil || sh.raced || task.received != 0 {
		run.mu.Unlock()
		return false
	}
	if len(sh.blocks) > 0 && sh.blocks[0] != nil && task != sh.blocks[0] {
		run.mu.Unlock()
		return false
	}
	// 若分片被 reslice 缩到不含首块了，跳过
	if task.start < sh.start || task.start > sh.end {
		run.mu.Unlock()
		return false
	}
	shLen = sh.length()
	sh.raced = true
	// 面板观测：竞速已发起（raceAttempted 只置位不复位，与 raced 的「本次尝试」语义
	// 区分，供分表明细「竞速」列与「分片」统计行的真实计数）。
	sh.raceAttempted = true
	backupN := ab.raceSources - 1
	if backupN < 0 {
		backupN = 0
	}
	backups := run.pickABRaceBackupsLocked(mainSrc, backupN)
	kind := run.abQuotaKindLocked()
	// 预占备源活跃计数与账本票（拿不到票就不开该备路，绝不超过账本上限）
	var paths []*abRacePath
	for _, b := range backups {
		ticket, ok := chunkQuota.acquireQuotaTicket(kind)
		if !ok {
			break
		}
		b.active++
		paths = append(paths, &abRacePath{src: b, ticket: ticket, extra: true})
	}
	run.mu.Unlock()
	// 归还辅助：关闭流并释放备源票/active（幂等）
	releasePath := func(p *abRacePath, st *chunkStream) {
		if st != nil && st.res != nil {
			st.res.Close()
		}
		if p != nil {
			if p.cancel != nil {
				p.cancel()
			}
			if p.extra && p.released.CompareAndSwap(false, true) {
				run.mu.Lock()
				if p.src != nil && p.src.active > 0 {
					p.src.active--
				}
				run.mu.Unlock()
				p.ticket.release()
			}
		}
	}
	if len(paths) == 0 {
		// 无可参与竞速的备源（或账本无余量）：退化为普通拉取（不重复流量）
		run.mu.Lock()
		sh.raced = false
		run.mu.Unlock()
		return false
	}

	threshold := shardRaceThreshold(shLen, ab.raceRatio)
	if threshold > task.length() {
		threshold = task.length()
	}
	if threshold <= 0 {
		// 恢复 raced 标记但走普通流程
		run.mu.Lock()
		sh.raced = false
		run.mu.Unlock()
		for _, p := range paths {
			releasePath(p, nil)
		}
		return false
	}

	// 竞速上下文：A 到达抢占 B 时由 preemptForA 取消（立即关闭备路/落败路）。
	raceCtx, cancelRace := context.WithCancel(run.runContext())
	// 所有返回路径（含收口/异常早退）都必须释放 raceCtx，避免 context 泄漏（vet 校验）。
	defer cancelRace()
	// 跟踪竞速期间的所有流与备路 ctx：取消时立即关闭/取消（胜出流在选定后 untrack，
	// 登记 task.res 由 abortAll/pauseB 统一关闭，绝不留悬挂连接）。
	var trackMu sync.Mutex
	var trackedStreams []*probeResult
	var trackedPaths []*abRacePath
	trackStream := func(res *probeResult) bool {
		if res == nil {
			return true
		}
		trackMu.Lock()
		if raceCtx.Err() != nil {
			trackMu.Unlock()
			res.Close()
			return false
		}
		trackedStreams = append(trackedStreams, res)
		trackMu.Unlock()
		return true
	}
	untrackStream := func(res *probeResult) {
		if res == nil {
			return
		}
		trackMu.Lock()
		for i, x := range trackedStreams {
			if x == res {
				trackedStreams = append(trackedStreams[:i], trackedStreams[i+1:]...)
				break
			}
		}
		trackMu.Unlock()
	}
	trackPath := func(p *abRacePath) bool {
		if p == nil {
			return true
		}
		trackMu.Lock()
		if raceCtx.Err() != nil {
			trackMu.Unlock()
			return false
		}
		trackedPaths = append(trackedPaths, p)
		trackMu.Unlock()
		return true
	}
	untrackPath := func(p *abRacePath) {
		if p == nil {
			return
		}
		trackMu.Lock()
		for i, x := range trackedPaths {
			if x == p {
				trackedPaths = append(trackedPaths[:i], trackedPaths[i+1:]...)
				break
			}
		}
		trackMu.Unlock()
	}
	closeAllTracked := func() {
		trackMu.Lock()
		streams := append([]*probeResult(nil), trackedStreams...)
		pathsCopy := append([]*abRacePath(nil), trackedPaths...)
		trackedStreams = nil
		trackedPaths = nil
		trackMu.Unlock()
		// 先取消各路 ctx 再关闭流：让读取协程看到的是「主动取消」而非源读失败，
		// 避免落败/被取消的竞速路被误判源坏并计入窗口失败。
		for _, p := range pathsCopy {
			if p != nil && p.cancel != nil {
				p.cancel()
			}
		}
		for _, st := range streams {
			st.Close()
		}
	}
	// 主路独立可取消 ctx（与备路 pathCtx 对称）：胜出主路的流 ctx 绝不能被 cancelRace
	// 连带取消（否则 readTask 读到取消错误 → 误重排/重复 Range/误计源失败）。
	mainPathCtx, cancelMain := context.WithCancel(run.runContext())
	mainPath := &abRacePath{which: 0, cancel: cancelMain}
	if !trackPath(mainPath) {
		cancelMain()
		for _, p := range paths {
			releasePath(p, nil)
		}
		run.mu.Lock()
		sh.raced = false
		run.mu.Unlock()
		if !run.isAborted() && !run.completed() {
			run.requeueTask(task)
		}
		return true
	}
	cancelID := run.registerABRaceCancel(func() {
		cancelRace()
		closeAllTracked()
	})
	if cancelID == 0 {
		// merge 收口已开始（abRaceStopped）：归还本次预占的备源票/active，恢复 raced，
		// 不再启动任何竞速协程。
		untrackPath(mainPath)
		cancelMain()
		for _, p := range paths {
			releasePath(p, nil)
		}
		run.mu.Lock()
		sh.raced = false
		run.mu.Unlock()
		if !run.isAborted() && !run.completed() {
			run.requeueTask(task)
		}
		return true
	}
	defer func() {
		trackMu.Lock()
		rest := append([]*probeResult(nil), trackedStreams...)
		pRest := append([]*abRacePath(nil), trackedPaths...)
		trackedStreams = nil
		trackedPaths = nil
		trackMu.Unlock()
		cancelRace()
		for _, st := range rest {
			st.Close()
		}
		for _, p := range pRest {
			if p != nil && p.cancel != nil {
				p.cancel()
			}
		}
		run.unregisterABRaceCancel(cancelID)
	}()

	// 主路流：首块允许接管胜者既有连接（快速出首字节，不额外建连）
	results := make(chan raceReadResult, len(paths)+1)
	// 主路读取协程（使用独立 mainPathCtx，胜出后不被 cancelRace 连带取消）
	if !run.startABRaceGoroutine(func() {
		st, usedWinner, err := run.openTaskStreamContext(mainPathCtx, task, task.start, mainSrc, useWinner)
		if err != nil {
			results <- raceReadResult{which: 0, err: err,
				sourceFault: !isRaceCanceled(err, mainPathCtx) && !run.isPausedB() && !run.isAborted(),
				kind:        chunkFailureConnect}
			return
		}
		if !trackStream(st.res) {
			results <- raceReadResult{which: 0, stream: st, err: errChunkAborted}
			return
		}
		guard, verr, kind, fault, guardUnavail := run.checkABRaceResponse(mainPathCtx, task, mainSrc, st, usedWinner)
		if verr != nil {
			results <- raceReadResult{which: 0, stream: st, err: verr, kind: kind,
				sourceFault: fault && !isRaceCanceled(verr, mainPathCtx), guardUnavailable: guardUnavail,
				canceled: isRaceCanceled(verr, mainPathCtx)}
			return
		}
		prefix, rerr := run.readRacePrefix(task, st, threshold)
		if rerr != nil {
			fault := !isRaceCanceled(rerr, mainPathCtx) && !run.isPausedB() && !run.isAborted()
			results <- raceReadResult{which: 0, prefix: prefix, stream: st, err: rerr,
				sourceFault: fault, kind: chunkFailureRead, canceled: !fault}
			return
		}
		if guard != nil && !guardMatchesBytes(guard, prefix) {
			results <- raceReadResult{which: 0, prefix: prefix, stream: st,
				err: fmt.Errorf("%w: 主路非胜者源偏移 %d 起 %d 字节与胜者源不一致",
					errChunkGuardMismatch, task.start, len(guard)),
				kind: chunkFailureContent, sourceFault: true}
			return
		}
		results <- raceReadResult{which: 0, prefix: prefix, stream: st}
	}) {
		untrackPath(mainPath)
		cancelMain()
		cancelRace()
		for _, p := range paths {
			releasePath(p, nil)
		}
		run.mu.Lock()
		sh.raced = false
		run.mu.Unlock()
		if !run.isAborted() && !run.completed() {
			run.requeueTask(task)
		}
		return true
	}
	// 备路协程（顺序启动，每路独立源配置/严格 Range 校验/HTML 判据/跨源 guard 对账）
	for i, p := range paths {
		p.which = i + 1
		path := p
		pathCtx, cancelPath := context.WithCancel(run.runContext())
		path.cancel = cancelPath
		if !trackPath(path) {
			cancelPath()
			results <- raceReadResult{which: path.which, err: errChunkAborted, canceled: true}
			continue
		}
		if !run.startABRaceGoroutine(func() {
			which := path.which
			ctx := pathCtx
			st, err := run.openRaceStream(ctx, task, path.src)
			if err != nil {
				results <- raceReadResult{which: which, err: err,
					sourceFault: !isRaceCanceled(err, ctx) && !run.isPausedB() && !run.isAborted(),
					kind:        chunkFailureConnect}
				return
			}
			if !trackStream(st.res) {
				results <- raceReadResult{which: which, stream: st, err: errChunkAborted, canceled: true}
				return
			}
			guard, verr, kind, fault, guardUnavail := run.checkABRaceResponse(ctx, task, path.src, st, false)
			if verr != nil {
				results <- raceReadResult{which: which, stream: st, err: verr, kind: kind,
					sourceFault: fault && !isRaceCanceled(verr, ctx), guardUnavailable: guardUnavail,
					canceled: isRaceCanceled(verr, ctx)}
				return
			}
			prefix, rerr := run.readRacePrefix(task, st, threshold)
			if rerr != nil {
				fault := !isRaceCanceled(rerr, ctx) && !run.isPausedB() && !run.isAborted()
				results <- raceReadResult{which: which, prefix: prefix, stream: st, err: rerr,
					sourceFault: fault, kind: chunkFailureRead, canceled: !fault}
				return
			}
			if guard != nil && !guardMatchesBytes(guard, prefix) {
				results <- raceReadResult{which: which, prefix: prefix, stream: st,
					err: fmt.Errorf("%w: 备源偏移 %d 起 %d 字节与胜者源不一致",
						errChunkGuardMismatch, task.start, len(guard)),
					kind: chunkFailureContent, sourceFault: true}
				return
			}
			results <- raceReadResult{which: which, prefix: prefix, stream: st}
		}) {
			untrackPath(path)
			cancelPath()
			releasePath(path, nil)
			results <- raceReadResult{which: path.which, err: errChunkAborted, canceled: true}
		}
	}

	// 等待第一路达到门槛；主/备源失败按红线剔除，绝不整体回退未对账字节。
	totalPaths := len(paths) + 1
	remaining := totalPaths
	var winner *raceReadResult
	var winnerPath *abRacePath
	var winnerStream *chunkStream
	var winnerCancel context.CancelFunc
	loserBytes := int64(0)
	var mainFailErr error
	var mainFailKind chunkSourceFailure
	mainFailFault := false
	canceledEarly := false
	for remaining > 0 {
		r := <-results
		remaining--
		if r.err == nil && int64(len(r.prefix)) >= threshold {
			winner = &r
			winnerStream = r.stream
			if r.which > 0 {
				winnerPath = paths[r.which-1]
				// 胜出备路不再属于“冗余竞速”：untrack 其流与 ctx，取消落败路时不得误杀。
				if winnerStream != nil && winnerStream.res != nil {
					untrackStream(winnerStream.res)
				}
				untrackPath(winnerPath)
				winnerCancel = winnerPath.cancel
			} else {
				// 主路胜出：untrack 主流与主路 ctx（胜出流 ctx 不得被 cancelRace 取消）。
				if winnerStream != nil && winnerStream.res != nil {
					untrackStream(winnerStream.res)
				}
				untrackPath(mainPath)
				winnerCancel = cancelMain
			}
			break
		}
		if len(r.prefix) > 0 {
			loserBytes += int64(len(r.prefix))
		}
		if r.which > 0 {
			p := paths[r.which-1]
			if r.err != nil && r.sourceFault && !r.canceled && !isRaceCanceled(r.err, raceCtx) {
				run.markSourceBad(p.src, r.kind, r.err)
			}
			if r.stream != nil && r.stream.res != nil {
				untrackStream(r.stream.res)
			}
			untrackPath(p)
			releasePath(p, r.stream)
		} else {
			if r.err != nil {
				mainFailErr = r.err
				mainFailKind = r.kind
				mainFailFault = r.sourceFault && !r.canceled && !isRaceCanceled(r.err, raceCtx)
				if mainFailFault && r.kind.immediate {
					run.markSourceBad(mainSrc, r.kind, r.err)
				}
			}
			if r.stream != nil && r.stream.res != nil {
				run.detachTaskRes(task, r.stream.res)
				untrackStream(r.stream.res)
				r.stream.res.Close()
			}
		}
		if raceCtx.Err() != nil || run.isPausedB() || run.isAborted() || run.isStoppedForA() {
			canceledEarly = true
			break
		}
	}
	if winner != nil {
		winnerStream = winner.stream
	}
	// 取消其余竞速路并异步 drain（关闭流 + 释放备源票/active；落败字节已计入 netRecv）
	cancelRace()
	closeAllTracked()
	winnerWhich := -1
	if winner != nil {
		winnerWhich = winner.which
	}
	if remaining > 0 || canceledEarly {
		drain := func(rem int, winnerWhich int, winnerStream *chunkStream, task *chunkTask) {
			for rem > 0 {
				r := <-results
				rem--
				if len(r.prefix) > 0 {
					run.mu.Lock()
					ab.raceLoserBytes += int64(len(r.prefix))
					run.mu.Unlock()
				}
				if r.which > 0 {
					p := paths[r.which-1]
					if winnerWhich != r.which {
						if r.err != nil && r.sourceFault && !r.canceled {
							run.markSourceBad(p.src, r.kind, r.err)
						}
						releasePath(p, r.stream)
					}
					continue
				}
				if r.err != nil && r.sourceFault && r.kind.immediate && !r.canceled {
					run.markSourceBad(mainSrc, r.kind, r.err)
				}
				if r.stream != nil && r.stream != winnerStream {
					if r.stream.res != nil {
						run.detachTaskRes(task, r.stream.res)
						r.stream.res.Close()
					}
				}
			}
		}
		if !run.startABRaceGoroutine(func() {
			drain(remaining, winnerWhich, winnerStream, task)
		}) {
			// 收口阶段拒绝新增 WG 成员：同步 drain 收完结果并释放票（结果通道有缓冲，
			// 已启动的读取协程不会因此阻塞）。
			drain(remaining, winnerWhich, winnerStream, task)
		}
	}

	if winner == nil {
		// 全部竞速路失败/被抢占取消：归还备源票；主路/备路错误按红线处理，暂停/终止只重新排队。
		for _, p := range paths {
			if p != winnerPath {
				releasePath(p, nil)
			}
		}
		run.mu.Lock()
		sh.raced = false
		run.mu.Unlock()
		if canceledEarly || run.isPausedB() || run.isAborted() || run.isStoppedForA() ||
			raceCtx.Err() != nil && mainFailErr == nil {
			run.requeueTask(task)
			return true
		}
		if mainFailErr != nil {
			if mainFailFault {
				if run.handleSourceTaskFailure(task, mainSrc, mainFailErr, mainFailKind) {
					return true
				}
			}
		}
		run.requeueTask(task)
		return true
	}

	// 记录落败字节（netRecv 已由 readRacePrefix 计入；这里只做观测汇总）
	run.mu.Lock()
	ab.raceLoserBytes += loserBytes
	// 面板观测：真实胜方登记（raceWin 只在真有胜者时写；分表明细「竞速」列与
	// 「分片」统计行的主胜/备胜计数出处）。
	if run.ab != nil && sh != nil && winner != nil {
		if winner.which > 0 {
			// 备源胜出：胜出备源 host 不另存（审查 P2-2 删除写而不读的 raceBackupHost）——
			// 随后 appendBlock 的首次写入会把备源登记为 mainHost/curHost，「主源(轨迹)」列
			// 与分表小计分组键自然显示该备源。
			sh.raceWin = "backup"
			run.notePanelEventLocked(time.Now(), "竞速#%d 备源胜出", task.shardIndex)
		} else {
			sh.raceWin = "main"
			run.notePanelEventLocked(time.Now(), "竞速#%d 主源胜", task.shardIndex)
		}
		if sh.mainHost == "" && winner.which == 0 && mainSrc != nil {
			sh.mainHost = hostOf(mainSrc.cand.url)
		}
	}
	run.mu.Unlock()

	chosenSrc := mainSrc
	chosenStream := winnerStream
	if winner.which > 0 {
		chosenSrc = winnerPath.src
		// 备源胜出：胜出流必须在 run.mu 下登记到 task.res，abortAll/pauseB/客户端断开才能
		// 关闭这条连接（否则悬挂）；登记在 appendBlock/readTask 之前完成。主源/其它落败流
		// 已由 closeAllTracked 关闭，旧的 task.res 指针随后被覆盖为胜出备源流。
		if chosenStream != nil && chosenStream.res != nil {
			run.mu.Lock()
			if run.aborted || task.abandoned {
				run.mu.Unlock()
				chosenStream.res.Close()
				if winnerCancel != nil {
					winnerCancel()
				}
				releasePath(winnerPath, nil)
				return true
			}
			task.res = chosenStream.res
			// 面板观测：备源胜出后该片字节由备源交付——把 task.source 换成胜出备源，
			// appendBlock 的「最终源」轨迹（sh.curHost）才不会错记成落败主源。
			task.source = chosenSrc
			run.mu.Unlock()
		}
	}
	run.s.log.Info("竞速策略A保留先到的一路（落败路立即取消，重复流量只计 netRecv 并受全局限速）",
		run.labels.attrs(run.logSource, "rule", run.eff.Rule,
			"mode", run.sourcesMode, "shard", task.shardIndex,
			"block", task.index, "race", true,
			"winner", raceWhichDesc(winner.which),
			"bytes", len(winner.prefix), "threshold", threshold,
			"loser_bytes", loserBytes,
			"candidate", truncate(chosenSrc.cand.url, 300))...)

	// 胜者前缀写入块缓冲（按绝对偏移）；后续从当前偏移续拉同一块
	if run.isPausedB() || run.isStoppedForA() || run.isAborted() {
		if chosenStream != nil && chosenStream.res != nil {
			run.detachTaskRes(task, chosenStream.res)
			chosenStream.res.Close()
		}
		if winnerPath != nil {
			releasePath(winnerPath, nil)
		} else if winnerCancel != nil {
			winnerCancel()
		}
		run.requeueTask(task)
		return true
	}
	if err := run.appendBlock(task, winner.prefix); err != nil {
		if chosenStream != nil && chosenStream.res != nil {
			run.detachTaskRes(task, chosenStream.res)
			chosenStream.res.Close()
		}
		if winnerPath != nil {
			releasePath(winnerPath, nil)
		}
		if winnerCancel != nil {
			winnerCancel()
		}
		if errors.Is(err, errChunkAborted) || errors.Is(err, errChunkAbandoned) {
			return true
		}
		run.fail(err)
		return true
	}
	// 胜出后的清理/归还：备源胜者读完整个块后释放票；主源胜者归还所有备源票。
	finishWinner := func() {
		if chosenStream != nil && chosenStream.res != nil {
			run.detachTaskRes(task, chosenStream.res)
			chosenStream.res.Close()
		}
		if winnerPath != nil {
			releasePath(winnerPath, nil)
		} else if winnerCancel != nil {
			winnerCancel()
		}
	}
	if run.taskReceived(task) >= run.taskLength(task) {
		finishWinner()
		run.finishTask(task, chosenSrc)
		return true
	}
	readErr := run.readTask(task, chosenSrc, chosenStream)
	finishWinner()
	if readErr == nil {
		if run.taskReceived(task) >= run.taskLength(task) {
			run.finishTask(task, chosenSrc)
			return true
		}
		readErr = fmt.Errorf("竞速胜出后未拉满（已收 %d/%d 字节）",
			run.taskReceived(task), run.taskLength(task))
	}
	if errors.Is(readErr, errChunkAborted) || errors.Is(readErr, errChunkAbandoned) {
		return true
	}
	if errors.Is(readErr, errChunkPaused) {
		// B 被 A 抢占暂停：保留已收前缀（requeue 不标坏源、不计失败）
		run.requeueTask(task)
		return true
	}
	if errors.Is(readErr, errRateLimitCanceled) || errors.Is(readErr, context.Canceled) ||
		errors.Is(readErr, context.DeadlineExceeded) {
		run.requeueTask(task)
		return true
	}
	if errors.Is(readErr, errChunkYield) || errors.Is(readErr, errChunkSourcePruned) {
		run.requeueTask(task)
		return true
	}
	if errors.Is(readErr, errChunkSlowShard) {
		var slowErr *chunkSlowShardError
		var obs *chunkSlowObservation
		if errors.As(readErr, &slowErr) && slowErr != nil {
			obs = &slowErr.obs
		}
		run.handleSlowShard(task, chosenSrc, obs)
		return true
	}
	if run.handleSourceTaskFailure(task, chosenSrc, readErr, chunkFailureRead) {
		return true
	}
	run.requeueTask(task)
	return true
}

// isRaceCanceled 判断竞速路径错误是否来自取消/暂停（绝不当源失败）。
func isRaceCanceled(err error, ctx context.Context) bool {
	if err == nil {
		return false
	}
	if ctx != nil && ctx.Err() != nil {
		return true
	}
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, errRateLimitCanceled) || errors.Is(err, errChunkPaused) ||
		errors.Is(err, errChunkAborted) || errors.Is(err, errChunkAbandoned)
}
