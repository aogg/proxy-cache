// ab_engine.go —— 多源分片 + A/B 分层新引擎与既有分片运行态的胶水（总开关开启时）：
//   - 归属/等级登记与释放；
//   - B 门禁等待（关闭时不发请求/不探测/不占票）；
//   - A 级抢占 B：先回收 B 冗余竞速请求，再暂停 B 可选块并保存可续拉位点；
//   - B 暂停/恢复（暂停不算失败、不误伤源）；
//   - 账本票申请（A 走抢占等待，B 只用剩余额度）。

package proxy

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"proxy-cache/cache"
	"proxy-cache/config"
)

// errABOwnerConflict 单一归属冲突（同 blob 已有其它写者；B 应跳过，A 由上层处理）。
var errABOwnerConflict = errors.New("A/B 单一归属冲突：同 blob 已有其它写者")

// errChunkPaused B 级被 A 抢占暂停（不是源失败：不标坏源、不扣除失败计数）。
var errChunkPaused = errors.New("B级已暂停（A级抢占让路，可续拉）")

// abKeyOrDefault 返回当前 run 的 blob 缓存键：优先显式设置（prefetch 传入），否则按
// 请求 Host + 目标推导（与缓存/flight 同构）。
func (run *chunkDownloadRun) abKeyOrDefault() string {
	if run == nil {
		return ""
	}
	if run.ab != nil && run.ab.key != "" {
		return run.ab.key
	}
	if run.r == nil || run.target == "" {
		return ""
	}
	return cache.Key(config.BuildMatchStr(run.r.Host, run.target))
}

// setABLevel 设置新引擎等级与缓存键（prefetch B 路径 / 测试用；必须在 merge 前调用）。
func (run *chunkDownloadRun) setABLevel(level chunkLevel, key string) {
	if run == nil || run.ab == nil {
		return
	}
	run.mu.Lock()
	run.ab.level = level
	if key != "" {
		run.ab.key = key
	}
	if level == levelB {
		run.quotaKind = quotaKindB
	} else {
		run.quotaKind = quotaKindA
	}
	run.mu.Unlock()
}

// notifyALevelStats 把当前 A 分片进度统计更新到 levelManager（锁外调用；不持 run.mu）。
func (run *chunkDownloadRun) notifyALevelStats() {
	if run == nil || run.ab == nil {
		return
	}
	run.mu.Lock()
	if run.ab.level != levelA || run.ab.runID == 0 {
		run.mu.Unlock()
		return
	}
	id := run.ab.runID
	total, prog, dl := run.aShardStatsLocked()
	run.mu.Unlock()
	chunkLevelMgr.updateARun(id, total, prog, dl)
}

// abQuotaKind 返回本 run 当前账本票类型（调用方持 run.mu 或只读）。
func (run *chunkDownloadRun) abQuotaKindLocked() quotaKind {
	if run.ab != nil && run.ab.level == levelB {
		return quotaKindB
	}
	return quotaKindA
}

// acquireRunQuota 为本 run 申请一张上游并发票：
//   - 旧路径（ab==nil）：沿用旧行为（A，不阻塞）；
//   - 新引擎 A：先非阻塞尝试；缺票且确有 B 在飞时异步触发回收 B 冗余竞速/暂停 B，
//     本轮少开一路由下一周期重试拿票（绝不阻塞合并游标，也不在持 run.mu 时等待/回调）；
//   - 新引擎 B：只使用 B 剩余额度（bMax 与 max-aFloor 约束），拿不到立即返回 false
//     （保持任务/意图待续，不阻塞 A）。
//
// 调用方必须已持 run.mu（ensureLanesLocked / ensureLanesWSLocked）；本函数不做阻塞等待，
// 也不会回调会取 run.mu 的 B 让路逻辑（A 抢占为异步触发），避免锁序反转/自锁。
func (run *chunkDownloadRun) acquireRunQuota() (*quotaTicket, bool) {
	if run.ab == nil {
		if chunkQuota.acquireQuota(quotaKindA) {
			return &quotaTicket{ledger: chunkQuota, kind: quotaKindA}, true
		}
		return nil, false
	}
	if run.ab.paused {
		return nil, false
	}
	kind := run.abQuotaKindLocked()
	if kind == quotaKindB {
		return chunkQuota.acquireQuotaTicket(quotaKindB)
	}
	// A：先非阻塞尝试；缺票且确有 B 在飞时异步触发 B 让路（回收冗余竞速/暂停 B），
	// 本轮少开一路，下一周期重试即可拿到释放出的票——绝不持 run.mu 等待/回调。
	if t, ok := chunkQuota.acquireQuotaTicket(quotaKindA); ok {
		return t, true
	}
	chunkQuota.requestPreemptForA()
	return nil, false
}

// releaseRunQuotaLocked 兼容旧代码的票释放（用于未改造路径的遗留调用）。
func (run *chunkDownloadRun) releaseRunQuota(kind quotaKind) {
	chunkQuota.releaseQuota(kind)
}

// abBeginMerge 在 merge 开始时登记分层/归属/门禁/抢占回调，返回清理函数：
//   - A：登记活跃 A（判断是否首个 A → 决定是否启用首片快速路径+256KB 闸门）、claim 归属；
//   - B：等待门禁打开（关闭期间不发起任何网络请求/探测/占票）、claim 归属（A 已拥有则
//     放弃）、登记抢占让路回调与在飞计数。
//
// 锁顺序：先更新 levelManager（内部锁）→ 再更新 run.mu，避免 run.mu→levelManager.mu 反向。
func (run *chunkDownloadRun) abBeginMerge(ctx context.Context) (func(), error) {
	ab := run.ab
	if ab == nil {
		return func() {}, nil
	}
	// 门禁比例/迟滞配置（每次 run 启动按生效配置刷新，测试可注入）。
	chunkLevelMgr.setGateConfig(run.eff.ChunkedDownloadBGateRatio, run.eff.ChunkedDownloadBGateHysteresis)
	key := run.abKeyOrDefault()
	run.mu.Lock()
	ab.key = key
	level := ab.level
	run.mu.Unlock()

	if level == levelB && run.eff.ChunkedDownloadABScheduling {
		// B 门禁：未打开前等待（不发起任何上游请求、不预探测、不占票）。
		if !chunkLevelMgr.waitBGate(ctx) {
			return func() {}, fmt.Errorf("B级预取等待门禁被取消: %w", ctx.Err())
		}
	}
	if level == levelA && run.eff.ChunkedDownloadABScheduling {
		// 先 claim 归属再登记 activeA？若同 key 已有 A 写者则不应再登记；先 claim。
		run.mu.Lock()
		shardCount := len(ab.shards)
		run.mu.Unlock()
		runID, isFirst := chunkLevelMgr.registerARun(key, shardCount)
		ok, promoted := chunkLevelMgr.claimOwner(key, levelA, runID)
		run.mu.Lock()
		ab.runID = runID
		ab.firstShardFast = isFirst && run.eff.ChunkedDownloadFirstShardFastpath
		ab.firstGateActive = ab.firstShardFast
		if ab.firstGateActive {
			ab.firstGateBytes = run.eff.ChunkedDownloadFirstRaceGateBytes
			ab.firstGateTimeout = run.eff.ChunkedDownloadFirstRaceGateTimeout
			if ab.firstGateBytes < 0 {
				ab.firstGateBytes = 0
			}
			if ab.firstGateTimeout < 0 {
				ab.firstGateTimeout = 0
			}
			ab.firstGateStart = time.Now()
			ab.firstGateOpen = false
		} else {
			ab.firstGateOpen = true
		}
		run.mu.Unlock()
		if !ok {
			// 同 blob 已有 A 写者（正常由 flight/hub 合并覆盖）：继续服务当前客户端，
			// 不重复写缓存由调用方机制兜底；记录告警便于排查双写风险。
			if run.s != nil && run.s.log != nil {
				run.s.log.Warn("A级目标归属冲突（同 blob 已有写者）",
					run.labels.attrs(run.logSource, "rule", run.eff.Rule,
						"key", key, "level", levelA.String(), "owner_kind", "A")...)
			}
		}
		total, prog, dl := 0, 0, true
		run.mu.Lock()
		total, prog, dl = run.aShardStatsLocked()
		run.mu.Unlock()
		chunkLevelMgr.updateARun(runID, total, prog, dl)
		run.notifyALevelStats()
		if ab.firstGateActive && !ab.firstGateOpen {
			// 阈值 0：立即放行；否则由首片接收/完成/超时放行
			if ab.firstGateBytes <= 0 {
				run.mu.Lock()
				run.openFirstGateLocked(time.Now(), "threshold")
				run.mu.Unlock()
			}
		}
		if run.s != nil && run.s.log != nil {
			run.s.log.Info("A级目标已登记（多源分片 + 策略A）",
				run.labels.attrs(run.logSource, "rule", run.eff.Rule,
					"key", key, "level", levelA.String(), "first_a", isFirst,
					"first_shard_fast", ab.firstShardFast, "gate_bytes", ab.firstGateBytes,
					"promoted_from_b", promoted, "shards", total)...)
		}
		return func() {
			chunkLevelMgr.releaseOwner(key, runID)
			chunkLevelMgr.removeARun(runID)
		}, nil
	}

	if level == levelB {
		if !run.eff.ChunkedDownloadABScheduling {
			return func() {}, nil
		}
		runID := chunkLevelMgr.allocRunID()
		ok, _ := chunkLevelMgr.claimOwner(key, levelB, runID)
		if !ok {
			return func() {}, errABOwnerConflict
		}
		chunkLevelMgr.startBRun(key)
		run.mu.Lock()
		ab.runID = runID
		run.mu.Unlock()
		// 抢占让路回调注册到进程账本（A 缺票时先回收 B 冗余竞速、再暂停 B 可选块）。
		var cleaned atomic.Bool
		unregister := chunkQuota.registerPreemptor(func() int {
			if cleaned.Load() {
				return 0
			}
			return run.preemptForA()
		})
		if run.s != nil && run.s.log != nil {
			run.s.log.Info("B级目标已登记（后台预取，遵守门禁/抢占让路）",
				run.labels.attrs(run.logSource, "rule", run.eff.Rule,
					"key", key, "level", levelB.String(), "gate_reason", chunkLevelMgr.bGateSnapshot().reason)...)
		}
		return func() {
			cleaned.Store(true)
			unregister()
			chunkLevelMgr.finishBRun(key)
			chunkLevelMgr.releaseOwner(key, runID)
		}, nil
	}
	return func() {}, nil
}

// preemptForA A 级缺票时对 B 级让路：
//   - 第一优先：回收 B 的冗余竞速请求（分片策略A备源 / 尾部竞速额外副本）：立即 cancel
//     并关闭底层连接，票随协程退出归还；
//   - 第二优先：若 A 仍无票，暂停 B 可选块/分片（在块边界停止，保留已收前缀与 resumePoint，
//     暂停不算失败、不标坏源）；后续门禁/额度恢复后自动续拉。
//
// 返回本次回收/暂停的路径数（观测）。
func (run *chunkDownloadRun) preemptForA() int {
	if run == nil || run.ab == nil || run.ab.level != levelB {
		return 0
	}
	reclaimed := 0
	// 阶段 1：取消全部冗余竞速（分片策略A备源 + 尾部竞速额外副本）
	run.mu.Lock()
	cancels := make([]context.CancelFunc, 0, len(run.abRaceCancels)+len(run.tailRaceCancels))
	for k, c := range run.abRaceCancels {
		if c != nil {
			cancels = append(cancels, c)
		}
		delete(run.abRaceCancels, k)
		reclaimed++
	}
	tailCancels := make([]context.CancelFunc, 0, len(run.tailRaceCancels))
	for k, c := range run.tailRaceCancels {
		if c != nil {
			tailCancels = append(tailCancels, c)
			reclaimed++
		}
		delete(run.tailRaceCancels, k)
	}
	run.mu.Unlock()
	for _, c := range cancels {
		c()
	}
	for _, c := range tailCancels {
		c()
	}
	if reclaimed > 0 {
		if run.s != nil && run.s.log != nil {
			run.s.log.Info("A级目标到达：回收 B 级冗余竞速请求",
				run.labels.attrs(run.logSource, "rule", run.eff.Rule,
					"key", run.ab.key, "reclaimed_racy", reclaimed, "tokens", reclaimed)...)
		}
	}
	// 阶段 2：若 A 仍缺票（B 仍在占票且账本无 A 可用票），暂停 B 可选块。
	if chunkQuota.hasRoomFor(quotaKindA) {
		return reclaimed
	}
	paused := run.pauseB()
	if paused > 0 {
		chunkQuota.notePausedB(int64(paused))
		if run.s != nil && run.s.log != nil {
			run.s.log.Info("A级目标到达：暂停 B 级可选块（保存 resumePoint 可续拉）",
				run.labels.attrs(run.logSource, "rule", run.eff.Rule,
					"key", run.ab.key, "paused_shards", paused,
					"resume_offset", run.resumeOffsetLocked())...)
		}
	}
	return reclaimed + paused
}

// pauseB 暂停 B 级运行：置暂停标记、保存 resumePoint（游标/首个未完成块偏移）、关闭
// 在途连接让读循环尽快在块边界收手（不标坏源、不计失败）；返回暂停时活跃 lane 数。
func (run *chunkDownloadRun) pauseB() int {
	if run == nil || run.ab == nil {
		return 0
	}
	run.mu.Lock()
	if run.ab.paused {
		run.mu.Unlock()
		return 0
	}
	run.ab.paused = true
	run.ab.pauseReason = "a_preempt"
	pausedActive := run.active
	offset := run.resumeOffsetLocked()
	var closes []*probeResult
	for _, t := range run.tasks {
		if t == nil || t.abandoned {
			continue
		}
		if t.state == chunkTaskDone || t.state == chunkTaskFailed {
			continue
		}
		if t.res != nil {
			closes = append(closes, t.res)
		}
	}
	shardIdx, blockIdx := 0, 0
	if idx, sh := run.findShardAtLocked(offset); sh != nil {
		shardIdx = sh.index
		for _, b := range sh.blocks {
			if b != nil && offset >= b.start && offset <= b.end {
				blockIdx = b.index
				break
			}
		}
		_ = idx
	}
	srcURL := ""
	if t := run.taskAtLocked(offset); t != nil && t.source != nil {
		srcURL = t.source.cand.url
	}
	key := run.ab.key
	ttl := run.eff.ChunkedDownloadBResumeTTL
	if ttl <= 0 {
		ttl = 10 * time.Minute
	}
	run.mu.Unlock()
	// 保存位点（不持 run.mu 调 levelManager，避免锁序反转）
	chunkLevelMgr.saveResumePoint(resumePoint{
		Key:        key,
		ShardIndex: shardIdx,
		BlockIndex: blockIdx,
		Offset:     offset,
		SourceURL:  srcURL,
	}, ttl)
	for _, res := range closes {
		res.Close()
	}
	run.broadcast()
	if pausedActive < 1 {
		pausedActive = 1 // 即使当前无活跃 lane，B run 已进入暂停态，也计入 paused 观测
	}
	return pausedActive
}

// resumeOffsetLocked 计算 B 暂停时的可续拉位点（合并游标；run.mu 下调用）。
func (run *chunkDownloadRun) resumeOffsetLocked() int64 {
	if run == nil {
		return 0
	}
	if run.next >= run.planStart && run.next <= run.planEnd {
		return run.next
	}
	return run.planStart
}

// maybeResumeB 在 B 暂停后按门禁/额度条件恢复续拉（merge 周期调用）：
//   - 门禁重新打开且 B 账本有剩余额度才恢复；恢复时保留各块已收前缀（received）从
//     当前偏移继续，resumePoint 仍保留供跨 run 续拉兜底；
//   - 恢复不算新任务、不重复写已收字节。
func (run *chunkDownloadRun) maybeResumeB() bool {
	if run == nil || run.ab == nil || run.ab.level != levelB {
		return false
	}
	run.mu.Lock()
	paused := run.ab.paused
	run.mu.Unlock()
	if !paused {
		return false
	}
	if !chunkLevelMgr.bGateOpen() || !chunkQuota.hasRoomFor(quotaKindB) {
		return false
	}
	run.mu.Lock()
	if !run.ab.paused || run.aborted {
		run.mu.Unlock()
		return false
	}
	run.ab.paused = false
	run.ab.pauseReason = ""
	run.cond.Broadcast()
	run.mu.Unlock()
	if run.s != nil && run.s.log != nil {
		run.s.log.Info("B级暂停后恢复续拉",
			run.labels.attrs(run.logSource, "rule", run.eff.Rule,
				"key", run.ab.key, "resume_offset", run.resumeOffsetLocked())...)
	}
	run.ensureLanes()
	return true
}

// isPausedB 当前 run 是否处于 B 暂停状态。
func (run *chunkDownloadRun) isPausedB() bool {
	if run == nil || run.ab == nil {
		return false
	}
	run.mu.Lock()
	defer run.mu.Unlock()
	return run.ab.paused
}

// abIsPausedLocked 持 run.mu 时读取 B 暂停状态。
func (run *chunkDownloadRun) abIsPausedLocked() bool {
	return run != nil && run.ab != nil && run.ab.paused
}

// registerABRaceCancel 登记一条策略A竞速的取消函数（供 A 抢占 B 时立即回收冗余竞速）。
func (run *chunkDownloadRun) registerABRaceCancel(cancel context.CancelFunc) uint64 {
	if run == nil || run.ab == nil || cancel == nil {
		return 0
	}
	run.mu.Lock()
	run.abRaceNext++
	id := run.abRaceNext
	if run.abRaceCancels == nil {
		run.abRaceCancels = make(map[uint64]context.CancelFunc)
	}
	run.abRaceCancels[id] = cancel
	run.mu.Unlock()
	return id
}

// unregisterABRaceCancel 注销竞速取消函数。
func (run *chunkDownloadRun) unregisterABRaceCancel(id uint64) {
	if run == nil || id == 0 {
		return
	}
	run.mu.Lock()
	delete(run.abRaceCancels, id)
	run.mu.Unlock()
}

// markServedFromPrefetchHub 客户端搭车在途预取流：把该 blob 提升为 A（单一归属）。
// 由 prefetch_hub.tryServeFromPrefetchHub 在客户端订阅时调用；返回是否发生提升。
func markServedFromPrefetchHub(key string) bool {
	return chunkLevelMgr.promoteToA(key)
}
