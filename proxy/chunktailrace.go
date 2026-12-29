// chunktailrace.go —— work-stealing 模式的「尾部竞速」：末尾少量未完成块由多个源并发
// 拉取，先通过校验者胜出；落败路立即取消、绝不写缓存，重复流量计入 netRecv/账本。
//
// 红线复用：
//   - 每条竞速副本都发严格 Range 请求并走 validateChunkRange（206 + Content-Range
//     起点/终点/总长完全一致）、HTML 页判据；非胜者源与胜者源同偏移 guard 逐字节对账；
//   - 每条副本都消耗进程级在飞账本（chunkQuota）一张票（主路沿用 lane 已持有的票，
//     备源各自 acquire），落败路立即 cancel/Close，票随 racer 退出归还；备源 racer 同时
//     做 src.active++/-- 且准入遵守源池冷却/探测占用/单源 active 上限；
//   - 胜出副本必须通过块校验（wsVerifier；verify-enabled=false 时不调用可插拔
//     VerifyFunc/BlockDigestProvider）才允许写入任务缓冲；落败副本不写缓冲/不写缓存，
//     只计入 netRecv（layer_net_redundant）；
//   - 落败副本若也完成且摘要与胜出者不一致 → 判该源坏（副本一致性红线，verify_failed）。
//
// 仅 work-stealing 模式 + chunked-download-tail-race-enabled（默认开启，仅在总开关
// 打开时生效）+ 末尾 tail-race-blocks 块触发；task.index==0 且有胜者既有连接时跳过，
// 避免丢弃胜者连接造成泄漏（首块仍由既有 lane 逻辑处理）。触发时遵守游标让路：游标
// 所在块仍需补路时不提前竞速尾块（避免早期重复流量与头阻塞）。
//
// 收口：全部竞速副本与 drain 协程都登记在 run.tailRaceWG；merge 返回前通过
// stopTailRaces 先禁止新登记、取消 raceCtx 并 Wait，确保 quota 归还、无 goroutine/连接
// 泄漏（客户端断开/回退/正常完成/失败同一出口）。

package proxy

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"
)

// chunkTailRaceMaxSources 单块尾部竞速最多参与的源数（主源 + 最多 2 个备源）：
// 控制重复流量上界，避免把整池源都压在同一块上。
const chunkTailRaceMaxSources = 3

// 尾部竞速源错误分类哨兵（classifyTailRaceError 复用 chunkSourceFailure 口径）。
var (
	// errTailRaceHTML 竞速源返回 text/html 反爬/错误页：chunkFailureHTML 立即剔除不计窗口。
	errTailRaceHTML = errors.New("尾部竞速源返回 HTML 页")
	// errTailRaceConnect 建连 / DNS / TLS / 取响应头阶段失败：chunkFailureConnect 软失败不计窗口。
	errTailRaceConnect = errors.New("尾部竞速源建连/取响应头失败")
	// errTailRaceRead 已开始收数后的读错误 / 提前 EOF：chunkFailureRead 软失败计窗口。
	errTailRaceRead = errors.New("尾部竞速源读取失败")
	// errTailRangeUnsupported 尾部竞速源忽略 Range（回 200）。
	errTailRangeUnsupported = errors.New("尾部竞速源忽略 Range")
	// errTailBadRange 尾部竞速源 206 Content-Range 非法/不匹配。
	errTailBadRange = errors.New("尾部竞速源区间声明非法")
)

// tailRaceCopyResult 一路竞速副本的结果。
type tailRaceCopyResult struct {
	src       *chunkSource
	data      []byte
	digest    BlockDigest
	err       error
	canceled  bool
	extraPerm bool
}

// chunkTailRaceReadyWait 尾部竞速就绪的最长等待：结构性符合且潜在可用源 ≥2 时，
// 先等瞬态条件（预探测占用解除 / 未领取 pending 块被领取 / 源 in-flight 槽位释放 /
// 游标让路解除）就绪再竞速；仅在避免把尾部竞速在探测窗口内一次性错过，超时回落普通 fetch。
const chunkTailRaceReadyWait = 2 * time.Second

// tailRaceStaticLocked 任务是否结构性符合尾部竞速范围（run.mu 下调用；不含 pending /
// 游标让路 / 源瞬时占用等瞬态准入条件，供就绪等待判断「值得等一下」）。
func (run *chunkDownloadRun) tailRaceStaticLocked(task *chunkTask) bool {
	if run == nil || task == nil || !run.wsMode || !run.tailRace || run.ws == nil {
		return false
	}
	if run.aborted || run.tailRaceStopped || run.fallbackActive || task.abandoned || task.verified {
		return false
	}
	if task.state == chunkTaskDone || task.state == chunkTaskVerifying || task.state == chunkTaskFailed {
		return false
	}
	if task.received != 0 {
		return false
	}
	if task.tailRacing || task.tailRaceTries >= 2 {
		return false
	}
	// 首块在有胜者既有连接时交给既有 lane 接管（不竞速，避免丢弃胜者连接）
	if task.index == 0 && run.winner != nil {
		return false
	}
	if len(run.tasks) == 0 {
		return false
	}
	if task.index < len(run.tasks)-run.tailRaceBlocks {
		return false
	}
	return true
}

// tailRaceReadyLocked 尾部竞速的全部准入条件（结构性 + 瞬态就绪）是否成立（run.mu 下调用）。
func (run *chunkDownloadRun) tailRaceReadyLocked(task *chunkTask) bool {
	if !run.tailRaceStaticLocked(task) {
		return false
	}
	// 游标让路：游标所在块仍需补路时不提前竞速更靠后的尾块（避免重复流量抢先占用上游）。
	if task.start > run.next && run.cursorNeedsLaneLocked() {
		return false
	}
	// 仅在没有未领取 pending 块（本地预取窗口/重排队/全局队列）时触发尾块竞速，
	// 避免提前产生重复流量；若尚未清空，该尾块先按普通 fetch 拉取。
	if run.hasUnclaimedPendingLocked(task) {
		return false
	}
	return len(run.collectTailRaceSourcesLocked(task)) > 1
}

// shouldTailRace 判断任务是否走尾部竞速（不改变任务状态）。run.mu 加锁读取。
func (run *chunkDownloadRun) shouldTailRace(task *chunkTask) bool {
	if run == nil || task == nil || !run.wsMode || !run.tailRace || run.ws == nil {
		return false
	}
	run.mu.Lock()
	defer run.mu.Unlock()
	return run.tailRaceReadyLocked(task)
}

// tailRacePotentialSourcesLocked 忽略预探测占用 / 慢源冷却 / 单源 active 上限等瞬时条件，
// 统计潜在可参与竞速的源数（run.mu 下调用）：只有潜在源 ≥2 才值得等待瞬态条件就绪；
// 单源 / winner-only / 其它源已被剔除等情况下绝不白等。
func (run *chunkDownloadRun) tailRacePotentialSourcesLocked(task *chunkTask) int {
	if run == nil || task == nil {
		return 0
	}
	pool := run.pool
	main := task.source
	if main == nil && pool != nil {
		for _, s := range pool.sources {
			if s != nil && s.isWinner {
				main = s
				break
			}
		}
	}
	eligible := func(s *chunkSource) bool {
		if s == nil || s.removed || s.cand.url == "" {
			return false
		}
		if pool != nil && pool.winnerOnly && !s.isWinner {
			return false
		}
		if s.tier != chunkSourceTierFast && !s.isWinner {
			return false
		}
		return true
	}
	if !eligible(main) {
		return 0
	}
	seen := map[string]struct{}{main.cand.url: struct{}{}}
	n := 1
	if pool != nil {
		for _, s := range pool.sources {
			if n >= chunkTailRaceMaxSources {
				break
			}
			if s == nil || s == main || !eligible(s) {
				continue
			}
			if _, ok := seen[s.cand.url]; ok {
				continue
			}
			seen[s.cand.url] = struct{}{}
			n++
		}
	}
	return n
}

// waitTailRaceReady 等待尾部竞速瞬态就绪（hold run.mu 期间用 cond.Wait 释放锁）。
// 返回 true 表示现在应进入 tailRaceTask；false 表示结构性不符合/潜在源不足/超时/终止，
// 调用方按普通 fetch 继续（绝不无限阻塞下载）。超时上限 chunkTailRaceReadyWait。
func (run *chunkDownloadRun) waitTailRaceReady(task *chunkTask) bool {
	if run == nil || task == nil || !run.wsMode || !run.tailRace || run.cond == nil {
		return false
	}
	run.mu.Lock()
	defer run.mu.Unlock()
	if run.tailRaceReadyLocked(task) {
		return true
	}
	if !run.tailRaceStaticLocked(task) || run.tailRacePotentialSourcesLocked(task) < 2 {
		return false
	}
	deadline := time.Now().Add(chunkTailRaceReadyWait)
	for {
		if run.tailRaceReadyLocked(task) {
			return true
		}
		if !run.tailRaceStaticLocked(task) || run.tailRacePotentialSourcesLocked(task) < 2 {
			return false
		}
		if run.clientGone != nil && run.clientGone() {
			return false
		}
		if !time.Now().Before(deadline) {
			return false
		}
		run.cond.Wait()
	}
}

// collectTailRaceSourcesLocked 收集本次尾部竞速的参与源（run.mu 下调用）：
// 主源（任务绑定源，若为空则胜者候选）+ 快层健康备源，URL 去重，上限 chunkTailRaceMaxSources。
//
// 准入与常规派片一致：已剔除/已降层（非胜者）/正在预探测占用/处于慢源冷却期的源不参与；
// 备源还必须满足 active < 快层单源上限（主源沿用 lane 已持有的 active，不额外占用槽位，
// 但其中 account 已满时不额外越界）。winner-only 模式只允许胜者源（因而不会产生竞速）。
func (run *chunkDownloadRun) collectTailRaceSourcesLocked(task *chunkTask) []*chunkSource {
	if run == nil || task == nil {
		return nil
	}
	now := time.Now()
	pool := run.pool
	limit := run.fastPerSource
	if pool != nil && pool.fastPerSource > 0 {
		limit = pool.fastPerSource
	}
	if limit < 1 {
		limit = 1
	}
	main := task.source
	if main == nil && pool != nil {
		// 优先胜者源
		for _, s := range pool.sources {
			if s != nil && s.isWinner {
				main = s
				break
			}
		}
	}
	eligible := func(s *chunkSource, isMain bool) bool {
		if s == nil || s.removed || s.cand.url == "" {
			return false
		}
		if pool != nil && pool.winnerOnly && !s.isWinner {
			return false
		}
		if s.tier != chunkSourceTierFast && !s.isWinner {
			return false
		}
		if pool != nil && s.probing && now.Before(pool.probeUntil) {
			return false
		}
		if !s.slowUntil.IsZero() && now.Before(s.slowUntil) {
			return false
		}
		if isMain {
			// 主源请求沿用 lane 已持有的 active（不再额外 +1），允许 active == limit；
			// 超过 limit 说明状态异常（绝不允许越界再加请求）。
			if s.active > limit {
				return false
			}
		} else if s.active >= limit {
			return false
		}
		return true
	}
	out := make([]*chunkSource, 0, chunkTailRaceMaxSources)
	seen := make(map[string]struct{}, chunkTailRaceMaxSources)
	// 主源必须参与并排第一：tailRaceTask 复用 lane 已持有的主源票与 active。
	if !eligible(main, true) {
		return nil
	}
	seen[main.cand.url] = struct{}{}
	out = append(out, main)
	if pool != nil {
		for _, s := range pool.sources {
			if len(out) >= chunkTailRaceMaxSources {
				break
			}
			if s == nil || s == main || s.removed || s.cand.url == "" {
				continue
			}
			if pool.winnerOnly && !s.isWinner {
				continue
			}
			if s.tier != chunkSourceTierFast && !s.isWinner {
				continue
			}
			if _, ok := seen[s.cand.url]; ok {
				continue
			}
			if !eligible(s, false) {
				continue
			}
			seen[s.cand.url] = struct{}{}
			out = append(out, s)
		}
	}
	return out
}

// tailRaceTask 对末尾任务执行多源尾部竞速。返回 true 表示该任务已由竞速流程处理
// （胜出提交 / 失败整块重排队），调用方必须 return；false 表示条件不满足走普通 fetch。
func (run *chunkDownloadRun) tailRaceTask(task *chunkTask, mainSrc *chunkSource) bool {
	if !run.shouldTailRace(task) {
		return false
	}
	run.mu.Lock()
	if run.aborted || run.completedLocked() {
		run.mu.Unlock()
		return true
	}
	if run.tailRaceStopped {
		// 收口已开始（merge 返回前/cancel+wait）：不再登记新竞速协程；交回普通 fetch。
		run.mu.Unlock()
		return false
	}
	if run.fallbackActive {
		// 回退胜者单流：被作废任务直接收手；仍有效的任务交回普通 fetch 走回退单流语义。
		abandoned := task == nil || task.abandoned
		run.mu.Unlock()
		return abandoned
	}
	if task == nil {
		run.mu.Unlock()
		return true
	}
	// 状态机兜底：任务已作废/终态/已校验/正在校验/竞速标记遗留时，不能静默 return true
	// 把 owned/Running 状态留给合并游标；显式清理或重新排队。
	if task.abandoned || task.state == chunkTaskFailed {
		task.tailRacing = false
		task.owned = false
		run.mu.Unlock()
		run.broadcast()
		return true
	}
	if task.verified || task.state == chunkTaskDone {
		task.tailRacing = false
		task.owned = false
		run.mu.Unlock()
		run.broadcast()
		return true
	}
	if task.state == chunkTaskVerifying {
		task.tailRacing = false
		task.owned = false
		run.mu.Unlock()
		return true
	}
	if task.tailRacing || task.state == chunkTaskPending {
		// 状态机不一致：显式记日志并把块重新排队（不静默留下 owned/Running）。
		prevState := task.state
		tailWasRacing := task.tailRacing
		task.tailRacing = false
		run.requeueTaskLocked(task)
		run.mu.Unlock()
		run.s.log.Warn("尾部竞速状态机不一致，显式重新排队该块",
			run.labels.attrs(run.logSource, "rule", run.eff.Rule,
				"block", task.index, "state", int(prevState),
				"tail_racing", tailWasRacing, "requeued", 1)...)
		run.broadcast()
		return true
	}
	task.tailRacing = true
	task.source = mainSrc
	if mainSrc == nil {
		task.source = nil
	}
	sources := run.collectTailRaceSourcesLocked(task)
	// 额外票：主源沿用 lane 已持有的票，其余备源各占一张并 src.active++.
	// 票种读取本 run 当前等级：B 用 B 票（受 bMax/aFloor 约束，不占 A 保底），A 用 A 票；
	// acquire/release 必须使用同一 kind。
	quotaKind := run.abQuotaKindLocked()
	usable := make([]*chunkSource, 0, len(sources))
	extraPerm := make([]bool, 0, len(sources))
	for i, s := range sources {
		if i == 0 {
			usable = append(usable, s)
			extraPerm = append(extraPerm, false)
			continue
		}
		if !chunkQuota.acquireQuota(quotaKind) {
			continue
		}
		s.active++
		usable = append(usable, s)
		extraPerm = append(extraPerm, true)
	}
	if len(usable) < 2 {
		for i := 1; i < len(usable); i++ {
			if !extraPerm[i] {
				continue
			}
			if s := usable[i]; s != nil && s.active > 0 {
				s.active--
			}
			chunkQuota.releaseQuota(quotaKind)
		}
		task.tailRacing = false
		run.mu.Unlock()
		return false
	}
	// 预校验任务的期望长度/偏移（避免并发修改 task.end：work-stealing 不在任务中改 end）
	start, end, total := task.start, task.end, run.total
	raceCtx, cancel := context.WithCancel(context.WithoutCancel(run.r.Context()))
	if run.tailRaceCancels == nil {
		run.tailRaceCancels = make(map[*chunkTask]func())
	}
	run.tailRaceCancels[task] = cancel
	task.tailRaceSources = len(usable)
	// 所有竞速副本在锁内登记 WG：merge 的 stopTailRaces 用 tailRaceStopped + Wait 收口，
	// 保证不会出现 Wait 开始后又有新副本 Add 的竞态。
	run.tailRaceWG.Add(len(usable))
	run.mu.Unlock()

	results := make(chan tailRaceCopyResult, len(usable))
	for i, s := range usable {
		src := s
		perm := extraPerm[i]
		go func() {
			res := tailRaceCopyResult{src: src, extraPerm: perm}
			defer run.tailRaceWG.Done()
			defer func() {
				// 先归还 quota 并回收备源 active，再发送结果/结束 WG：merge 等 WG 返回时
				// 账本与单源 active 必然已经归还。
				if perm {
					chunkQuota.releaseQuota(quotaKind)
					if src != nil {
						run.mu.Lock()
						if src.active > 0 {
							src.active--
						}
						run.mu.Unlock()
					}
				}
				results <- res
			}()
			if raceCtx.Err() != nil {
				res.canceled = true
				res.err = raceCtx.Err()
				return
			}
			data, digest, err := run.fetchTailRaceCopy(raceCtx, src, task, start, end, total)
			res.data, res.digest, res.err = data, digest, err
			if err != nil && raceCtx.Err() != nil {
				res.canceled = true
			}
		}()
	}

	run.mu.Lock()
	run.wsTailRaces++
	// 面板观测：尾部竞速事件（真实块号与参与源数；事件线出处）。
	run.notePanelEventLocked(time.Now(), "尾竞速#%d %d路", task.index, len(usable))
	run.mu.Unlock()
	run.s.log.Info("尾部竞速开始（多源并发拉取同一尾块，先通过校验者胜出）",
		run.labels.attrs(run.logSource, "rule", run.eff.Rule,
			"block", task.index, "block_start", start, "block_end", end,
			"sources", len(usable), "tail_race_blocks", run.tailRaceBlocks,
			"quota_used", chunkQuota.snapshot().used)...)

	var winner *tailRaceCopyResult
	remaining := len(usable)
	for remaining > 0 {
		res := <-results
		remaining--
		if res.err == nil {
			winner = &res
			cancel() // 落败路立即取消
			// 立即摘除取消登记（raceCtx 已取消；任务可能被重新排队后再次竞速，不能误删新登记）
			run.mu.Lock()
			if run.tailRaceCancels != nil {
				if cf := run.tailRaceCancels[task]; cf != nil {
					delete(run.tailRaceCancels, task)
				}
			}
			run.mu.Unlock()
			// 提交胜出副本（仅校验通过者允许进入任务缓冲）；commit 内部对失败/状态不一致
			// 显式重新排队或清理，不会静默留下 owned/Running。
			committed := run.commitTailRaceWinner(task, &res, start, end)
			if remaining > 0 {
				run.startTailRaceDrain(results, remaining, *winner, task, committed)
			}
			return true
		}
		if errors.Is(res.err, errWSVerifyPanic) {
			cancel()
			run.mu.Lock()
			if run.tailRaceCancels != nil {
				delete(run.tailRaceCancels, task)
			}
			if !run.aborted && !task.abandoned {
				task.tailRacing = false
				run.requeueTaskLocked(task)
			}
			run.mu.Unlock()
			run.fail(fmt.Errorf("尾部竞速校验发生 panic，终止本次下载（不写缓存）: %w", res.err))
			return true
		}
		if !res.canceled && !errors.Is(res.err, context.Canceled) && !errors.Is(res.err, context.DeadlineExceeded) {
			run.handleTailRaceSourceFailure(res.src, res.err)
		}
	}
	// 全部副本失败：不发散，重新排队该块（从起始偏移整块重下）或由可用源/回退兜底
	cancel()
	run.mu.Lock()
	if run.tailRaceCancels != nil {
		delete(run.tailRaceCancels, task)
	}
	if !run.aborted && !task.abandoned && !task.verified {
		task.tailRacing = false
		task.tailRaceTries++
		task.buf = nil
		task.bufBytes = 0
		task.received = 0
		task.state = chunkTaskPending
		task.source = nil
		task.owned = false
		run.requeueTaskLocked(task)
	}
	run.mu.Unlock()
	run.s.log.Warn("尾部竞速全部源失败，尾块重新排队",
		run.labels.attrs(run.logSource, "rule", run.eff.Rule,
			"block", task.index, "block_start", start, "block_end", end,
			"requeued", 1)...)
	run.ensureLanes()
	run.broadcast()
	return true
}

// startTailRaceDrain 启动落败路结果收集协程（纳入 tailRaceWG；收口后禁止再登记）。
func (run *chunkDownloadRun) startTailRaceDrain(results <-chan tailRaceCopyResult, remaining int,
	winner tailRaceCopyResult, task *chunkTask, checkDuplicate bool) {
	run.mu.Lock()
	if run.tailRaceStopped {
		run.mu.Unlock()
		return
	}
	run.tailRaceWG.Add(1)
	run.mu.Unlock()
	go func() {
		defer run.tailRaceWG.Done()
		run.drainTailRaceResults(results, remaining, winner, task, checkDuplicate)
	}()
}

// commitTailRaceWinner 把胜出副本提交到任务缓冲并标记已校验；若任务已终止/被作废/
// 长度不符/状态不一致，必须显式清理或重新排队，绝不静默留下 owned/Running。
// 返回 true 表示胜出副本已成功提交；false 表示已收手或已重新排队。
func (run *chunkDownloadRun) commitTailRaceWinner(task *chunkTask, res *tailRaceCopyResult, start, end int64) bool {
	if task == nil || res == nil {
		return false
	}
	run.mu.Lock()
	if run.aborted || run.fallbackActive || task.abandoned {
		task.tailRacing = false
		if run.aborted || task.abandoned {
			task.owned = false
		}
		run.mu.Unlock()
		return false
	}
	if task.verified || task.state == chunkTaskDone {
		task.tailRacing = false
		task.owned = false
		run.mu.Unlock()
		return task.verified || task.state == chunkTaskDone
	}
	if task.state == chunkTaskVerifying {
		task.tailRacing = false
		run.mu.Unlock()
		return false
	}
	if task.state != chunkTaskRunning {
		// 状态机异常（非 Running）：显式重新排队，不把任务留在中间态。
		prevState := task.state
		task.tailRacing = false
		run.requeueTaskLocked(task)
		run.mu.Unlock()
		run.s.log.Warn("尾部竞速胜出提交时任务状态异常，显式重新排队该块",
			run.labels.attrs(run.logSource, "rule", run.eff.Rule,
				"block", task.index, "state", int(prevState), "requeued", 1)...)
		run.broadcast()
		return false
	}
	length := task.length()
	if int64(len(res.data)) != length {
		src := res.src
		if src == nil {
			src = task.source
		}
		first := run.markSourceBadLocked(src, chunkSourceReasonVerifyFailed, true)
		run.wsVerifyFailed++
		if run.wsSparse != nil {
			run.wsSparse.clear(task.index)
		}
		task.buf = nil
		task.bufBytes = 0
		task.received = 0
		task.state = chunkTaskPending
		task.source = nil
		task.owned = false
		task.verifying = false
		task.verified = false
		task.tailRacing = false
		task.attempts++
		run.requeueTaskLocked(task)
		run.mu.Unlock()
		run.s.log.Warn("尾部竞速胜出副本长度不符，判该源校验失败并整块重下",
			run.labels.attrs(run.logSource, "rule", run.eff.Rule,
				"block", task.index, "block_start", start, "block_end", end,
				"bytes", len(res.data), "expected", length,
				"reason", chunkSourceReasonVerifyFailed, "first_ban", first)...)
		run.broadcast()
		run.ensureLanes()
		return false
	}
	task.buf = [][]byte{res.data}
	task.bufBytes = len(res.data)
	task.received = task.length()
	task.state = chunkTaskDone
	task.verifying = false
	task.verified = true
	task.tailRacing = false
	task.source = res.src
	task.owned = false
	if run.wsSparse != nil {
		run.wsSparse.markDone(task.index, res.digest)
	}
	// 面板观测：尾部竞速真实胜出登记（run.mu 仍在持）——分片统计行
	// 「尾部竞速 N 块（#块号 M 路胜出）」出处（审查 P2-3 对齐修订版样例）。
	run.tailRaceWinBlock = task.index
	run.tailRaceWinLanes = task.tailRaceSources
	run.noteSourceDeliveredLocked(res.src)
	if run.ws != nil && task.wsWorker > 0 {
		run.ws.noteProgress(task.wsWorker, 1)
	}
	run.cond.Broadcast()
	srcURL := ""
	if res.src != nil {
		srcURL = res.src.cand.url
	}
	tailRaceSources := task.tailRaceSources
	if tailRaceSources <= 0 {
		tailRaceSources = 1
	}
	run.s.log.Info("尾部竞速胜出（落败路立即取消，重复流量不写缓存）",
		run.labels.attrs(run.logSource, "rule", run.eff.Rule,
			"block", task.index, "block_start", start, "block_end", end,
			"candidate", truncate(srcURL, 300),
			"winner", "tail_race",
			"tail_race_sources", tailRaceSources)...)
	run.mu.Unlock()
	return true
}

// drainTailRaceResults 收集落败路结果：
//   - 若落败副本也完整通过校验且摘要与胜者不同 → 判该源坏（副本一致性红线，verify 分类）；
//   - 非取消类源错误按分类标记坏源；不做任何写入。
func (run *chunkDownloadRun) drainTailRaceResults(results <-chan tailRaceCopyResult, remaining int,
	winner tailRaceCopyResult, task *chunkTask, checkDuplicate bool) {
	for i := 0; i < remaining; i++ {
		res := <-results
		if res.err == nil {
			if checkDuplicate && res.digest != winner.digest {
				run.markSourceBad(res.src, chunkFailureVerify,
					fmt.Errorf("%w: 块 %d 竞速副本摘要 %x ≠ 胜者 %x",
						errWSVerifyDuplicateMismatch, task.index, res.digest, winner.digest))
			}
			continue
		}
		if errors.Is(res.err, errWSVerifyPanic) {
			run.fail(fmt.Errorf("尾部竞速校验发生 panic，终止本次下载（不写缓存）: %w", res.err))
			continue
		}
		if !res.canceled && !errors.Is(res.err, context.Canceled) && !errors.Is(res.err, context.DeadlineExceeded) {
			run.handleTailRaceSourceFailure(res.src, res.err)
		}
	}
}

// stopTailRaces merge 返回前的统一收口：禁止新登记竞速协程、取消全部竞速上下文并等待
// 所有竞速副本与 drain 协程退出（配额在协程退出前归还，无 goroutine/连接泄漏）。幂等。
func (run *chunkDownloadRun) stopTailRaces() {
	if run == nil {
		return
	}
	run.mu.Lock()
	run.tailRaceStopped = true
	var cancels []func()
	for k, cancel := range run.tailRaceCancels {
		if cancel != nil {
			cancels = append(cancels, cancel)
		}
		delete(run.tailRaceCancels, k)
	}
	run.mu.Unlock()
	for _, cancel := range cancels {
		cancel()
	}
	run.tailRaceWG.Wait()
}

// fetchTailRaceCopy 用指定源拉取整个尾块并做严格校验：
// Range 206+Content-Range 严格匹配 → HTML 判据 → 非胜者源按偏移 guard 对账（受 raceCtx
// 取消约束）→ wsVerifier 校验（verify-enabled=false 时不调用可插拔钩子）。所有读入字节
// 计入 noteRecv（含落败路）。
func (run *chunkDownloadRun) fetchTailRaceCopy(ctx context.Context, src *chunkSource, task *chunkTask,
	start, end, total int64) ([]byte, BlockDigest, error) {
	if src == nil {
		return nil, BlockDigest{}, fmt.Errorf("尾部竞速源为空")
	}
	length := end - start + 1
	if length <= 0 {
		return nil, BlockDigest{}, fmt.Errorf("尾部竞速块区间非法 [%d-%d]", start, end)
	}
	rangeHeader := fmt.Sprintf("bytes=%d-%d", start, end)
	res, err := run.s.startUpstream(ctx, run.r, src.cand, run.eff, rangeHeader, nil, nil)
	if err != nil {
		return nil, BlockDigest{}, fmt.Errorf("%w: %w", errTailRaceConnect, err)
	}
	defer res.Close()
	if htmlPageContentType(res.header.Get("Content-Type")) {
		return nil, BlockDigest{}, fmt.Errorf("%w: 尾部竞速源返回 HTML 页（content-type=%s）",
			errTailRaceHTML, res.header.Get("Content-Type"))
	}
	if verr := validateChunkRange(res.status, res.header, start, end, total); verr != nil {
		if res.status == http.StatusOK {
			return nil, BlockDigest{}, fmt.Errorf("%w: %v", errTailRangeUnsupported, verr)
		}
		return nil, BlockDigest{}, fmt.Errorf("%w: %v", errTailBadRange, verr)
	}
	if ctx.Err() != nil {
		return nil, BlockDigest{}, ctx.Err()
	}
	data := make([]byte, 0, int(length))
	if len(res.first) > 0 {
		take := len(res.first)
		if int64(take) > length {
			take = int(length)
		}
		data = append(data, res.first[:take]...)
		// 首块已在 readProbeFirst 计 netRecv+限速，这里只更新本层/窗口统计
		run.noteRunRecvPrecounted(int64(take))
	}
	if int64(len(data)) < length && res.body != nil {
		pr := &progressReader{r: res.body, wd: res.wd}
		buf := make([]byte, chunkReadBufSize)
		for int64(len(data)) < length {
			if ctx.Err() != nil {
				return nil, BlockDigest{}, ctx.Err()
			}
			want := length - int64(len(data))
			if want > int64(len(buf)) {
				want = int64(len(buf))
			}
			n, rerr := pr.Read(buf[:want])
			if n > 0 {
				data = append(data, buf[:n]...)
				if terr := run.noteRecv(int64(n)); terr != nil {
					return nil, BlockDigest{}, run.mapRunRecvErr(terr)
				}
			}
			if rerr != nil {
				if errors.Is(rerr, io.EOF) && int64(len(data)) >= length {
					break
				}
				if ctx.Err() != nil {
					return nil, BlockDigest{}, ctx.Err()
				}
				return nil, BlockDigest{}, fmt.Errorf("%w: 尾部竞速读取失败（偏移 %d）: %w",
					errTailRaceRead, start+int64(len(data)), rerr)
			}
		}
	}
	if ctx.Err() != nil {
		return nil, BlockDigest{}, ctx.Err()
	}
	if int64(len(data)) != length {
		return nil, BlockDigest{}, fmt.Errorf("%w: 尾部竞速块未拉满（已收 %d/%d 字节）",
			errTailRaceRead, len(data), length)
	}
	// 跨源 guard 对账：非胜者源必须与胜者源同偏移字节一致（内容一致性红线）。
	// guard 请求必须支持 raceCtx 取消（客户端断开/胜出 cancel 时立刻收手）。
	if !src.isWinner {
		guard, guardOK := run.taskGuardAtContext(ctx, task, start)
		if ctx.Err() != nil {
			return nil, BlockDigest{}, ctx.Err()
		}
		if guardOK && len(guard) > 0 {
			n := len(guard)
			if int64(n) > length {
				n = int(length)
			}
			if !guardMatchesBytes(guard, data[:n]) {
				return nil, BlockDigest{}, fmt.Errorf("%w: 尾部竞速源 [%d-%d] 偏移 %d 起 %d 字节与胜者源不一致",
					errChunkGuardMismatch, start, end, start, n)
			}
		}
	}
	if ctx.Err() != nil {
		return nil, BlockDigest{}, ctx.Err()
	}
	digest, verr := run.verifier.verifyBlockSafe(task.index, start, length, data)
	if verr != nil {
		return nil, BlockDigest{}, verr
	}
	return data, digest, nil
}

// classifyTailRaceError 把尾部竞速源错误映射为既有源失败分类（复用源池封禁口径）：
// HTML → chunkFailureHTML（立即、window=false）；建连/DNS/TLS → chunkFailureConnect
// （软失败、window=false）；读错误 → chunkFailureRead；guard 不一致 → chunkFailureContent；
// 校验失败 → chunkFailureVerify。
func classifyTailRaceError(err error) (chunkSourceFailure, bool) {
	switch {
	case err == nil:
		return chunkSourceFailure{}, false
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return chunkSourceFailure{}, false
	case errors.Is(err, errTailRaceHTML):
		return chunkFailureHTML, true
	case errors.Is(err, errTailRaceConnect):
		return chunkFailureConnect, true
	case errors.Is(err, errTailRangeUnsupported):
		return chunkFailureRangeUnsupported, true
	case errors.Is(err, errTailBadRange):
		return chunkFailureBadRange, true
	case errors.Is(err, errChunkGuardMismatch):
		return chunkFailureContent, true
	case errors.Is(err, errWSVerifyMismatch), errors.Is(err, errWSVerifyDuplicateMismatch):
		return chunkFailureVerify, true
	case errors.Is(err, errTailRaceRead):
		return chunkFailureRead, true
	case errors.Is(err, errChunkSlowShard):
		return chunkFailureRead, true
	default:
		return chunkFailureRead, true
	}
}

// handleTailRaceSourceFailure 处理尾部竞速落败/失败源：立即类按源能力封禁，软失败累计；
// 绝不因一次竞速失败终止整条流（由调度换源/回退兜底）。
func (run *chunkDownloadRun) handleTailRaceSourceFailure(src *chunkSource, err error) {
	if run == nil || src == nil || err == nil {
		return
	}
	kind, ok := classifyTailRaceError(err)
	if !ok {
		return
	}
	if kind.immediate {
		run.markSourceBad(src, kind, err)
		return
	}
	run.failSourceSoft(src, kind, err)
}
