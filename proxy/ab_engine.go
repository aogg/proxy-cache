// ab_engine.go —— 多源分片 + A/B 分层新引擎与既有分片运行态的胶水（总开关开启时）：
//   - 归属/等级登记与释放；
//   - B 门禁等待（关闭时不发请求/不探测/不占票）；
//   - A 级抢占 B：先回收 B 冗余竞速请求，短暂等待票归还，再暂停 B 可选块并保存可续拉位点；
//   - B 暂停/恢复（暂停不算失败、不误伤源）；
//   - B 搭车提升为 A 的真实数据面升级与 A 接管旧 B 的停止协调；
//   - 账本票申请（A 走抢占等待，B 只用剩余额度）。

package proxy

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"proxy-cache/cache"
)

// errABOwnerConflict 单一归属冲突（同 blob 已有其它写者；B 应跳过，A 由上层处理）。
var errABOwnerConflict = errors.New("A/B 单一归属冲突：同 blob 已有其它写者")

// errABGateClosed B 门禁在预检后关闭（正常让路跳过，不按预取失败统计）。
var errABGateClosed = errors.New("B级门禁已关闭（正常让路跳过）")

// errChunkPaused B 级被 A 抢占暂停（不是源失败：不标坏源、不扣除失败计数）。
var errChunkPaused = errors.New("B级已暂停（A级抢占让路，可续拉）")

// prefetchBOwner 预取路径在发任何网络请求前预占的 B 归属凭据：
// claim 时已 claim owner + activeB 计数，并在同一临界区绑定 promote/stop/done hooks
// （hook 闭包指向本对象，覆盖引擎路径与单流路径，消除「无 hooks 的 B 写者」窗口）；
// 提升为 A 时停止 activeB、登记/复用 activeA 并记在本对象上；release 幂等释放归属、
// hooks 与 activeA（含 finalize 窗口/错误路径遗留），绝不泄漏 activeA。
type prefetchBOwner struct {
	mu       sync.Mutex
	key      string
	runID    int64
	gen      int64
	bActive  bool
	released bool
	// stoppedForA 已被 A 接管停止（单流读取需尽快中止并返回正常让路）。
	stoppedForA bool
	// aRunID 本凭据登记/复用的 activeA 表项 id（release 时幂等 removeARun）。
	aRunID int64
	// run 引擎路径绑定到本凭据的 run（单流期间为 nil，提升走惰性单流路径）。
	run *chunkDownloadRun
	// streamCancel 单流读取的取消函数（A 接管时由 stopForA 取消读/关闭连接）。
	streamCancel context.CancelFunc
}

// claimBOwner 在发起任何上游请求前 claim B 归属（失败返回 errABOwnerConflict）；
// hooks 由 owner 自身惰性委托（claim 即绑定，单流阶段同样具备 promote/stop 能力）。
func claimBOwner(key string) (*prefetchBOwner, error) {
	return claimBOwnerForRun(key, false, nil)
}

// claimBOwnerForRun 在同一 levelManager 临界区完成 B 归属 claim、门禁检查与
// promote/stop/done hooks 注册，并登记 activeB 计数；消除 claim 与 hook 注册之间的
// 双写/漏提升窗口（requireGate=true 时门禁关闭返回 errABGateClosed）。run 非空时直接
// 绑定引擎 run，promote/stop 委托到 run 的数据面升级/停止。
func claimBOwnerForRun(key string, requireGate bool, run *chunkDownloadRun) (*prefetchBOwner, error) {
	if key == "" {
		return nil, nil
	}
	runID := chunkLevelMgr.allocRunID()
	owner := &prefetchBOwner{key: key, runID: runID, bActive: true, run: run}
	ok, _, gateClosed, gen := chunkLevelMgr.claimOwnerWithHooksGen(key, levelB, runID, requireGate, owner.promoteOwner, owner.stopForA)
	if !ok {
		if gateClosed {
			return nil, errABGateClosed
		}
		return nil, errABOwnerConflict
	}
	owner.initGen(gen)
	chunkLevelMgr.startBRun(key)
	return owner, nil
}

// initGen 记录 claim 时的归属代数（只增不减，避免与并发提升的 sync 互相覆盖）。
func (c *prefetchBOwner) initGen(gen int64) {
	if c == nil {
		return
	}
	c.mu.Lock()
	if c.gen < gen {
		c.gen = gen
	}
	c.mu.Unlock()
}

// currentGen 读取本凭据记录的归属代数。
func (c *prefetchBOwner) currentGen() int64 {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.gen
}

// syncGenFromOwner 从 levelManager 同步当前归属代数（promoteToA 递增 gen 后由 hook 调用）。
func (c *prefetchBOwner) syncGenFromOwner() {
	if c == nil {
		return
	}
	o := chunkLevelMgr.ownerOf(c.key)
	if o == nil || o.runID != c.runID {
		return
	}
	c.mu.Lock()
	if c.gen < o.gen {
		c.gen = o.gen
	}
	c.mu.Unlock()
}

// bindRun 把引擎 run 绑定到本凭据（在 setBPreclaim/setAPreclaim 时调用）。
func (c *prefetchBOwner) bindRun(run *chunkDownloadRun) bool {
	if c == nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.released {
		return false
	}
	c.run = run
	return true
}

// bindStreamCancel 绑定单流读取的取消函数（A 接管时 stopForA 调用它中止旧 B）；
// 已停止/已释放时立即取消新绑定的流，避免停止后继续拉流。
func (c *prefetchBOwner) bindStreamCancel(cancel context.CancelFunc) {
	if c == nil {
		return
	}
	c.mu.Lock()
	if c.released || c.stoppedForA {
		c.mu.Unlock()
		if cancel != nil {
			cancel()
		}
		return
	}
	c.streamCancel = cancel
	c.mu.Unlock()
}

// lostOrStopped 单流读取期间检测归属丢失/被 A 接管（返回 true 应中止旧 B）。
func (c *prefetchBOwner) lostOrStopped() bool {
	if c == nil {
		return false
	}
	c.mu.Lock()
	stopped := c.stoppedForA || c.released
	key, runID := c.key, c.runID
	c.mu.Unlock()
	if stopped {
		return true
	}
	o := chunkLevelMgr.ownerOf(key)
	return o == nil || o.runID != runID
}

// isStoppedForA 本凭据是否已被 A 接管停止。
func (c *prefetchBOwner) isStoppedForA() bool {
	if c == nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.stoppedForA
}

// ensureARun 幂等为本凭据登记 activeA（搭车提升/预取预占提升共用）：已登记直接复用，
// 被停止/已释放返回 0；登记成功记录在 owner 上供 release 幂等清理。返回值第二个表示
// 是否为本次新建登记。
func (c *prefetchBOwner) ensureARun(shardCount int) (int64, bool) {
	if c == nil {
		return 0, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.released || c.stoppedForA {
		return 0, false
	}
	if c.aRunID != 0 {
		return c.aRunID, false
	}
	if shardCount < 1 {
		shardCount = 1
	}
	id := chunkLevelMgr.registerARunNoFirst(c.key, shardCount)
	if id == 0 {
		return 0, false
	}
	c.aRunID = id
	return id, true
}

// forgetARun 清除本凭据对某 activeA 表项的追踪（run 释放路径已 removeARun 时调用）。
func (c *prefetchBOwner) forgetARun(id int64) {
	if c == nil || id == 0 {
		return
	}
	c.mu.Lock()
	if c.aRunID == id {
		c.aRunID = 0
	}
	c.mu.Unlock()
}

// promoteOwner levelManager 的 promote hook：有引擎 run 时委托真实数据面升级，
// 单流期间（run 尚未创建/未接管）走惰性提升（停 activeB、登记 activeA 供 release 清理）。
func (c *prefetchBOwner) promoteOwner() bool {
	if c == nil {
		return false
	}
	c.mu.Lock()
	if c.released || c.stoppedForA {
		c.mu.Unlock()
		return false
	}
	run := c.run
	c.mu.Unlock()
	var ok bool
	if run != nil {
		ok = run.promoteBToA()
	} else {
		ok = c.promoteSingleStream()
	}
	c.syncGenFromOwner()
	return ok
}

// promoteSingleStream 单流阶段的惰性 B→A 提升：停止 activeB 计数并登记 activeA
// （不消耗首个真实 A 的首片资格；由 bOwner.release 幂等清理）。
func (c *prefetchBOwner) promoteSingleStream() bool {
	c.mu.Lock()
	if c.released || c.stoppedForA {
		c.mu.Unlock()
		return false
	}
	if c.run != nil {
		run := c.run
		c.mu.Unlock()
		return run.promoteBToA()
	}
	if c.aRunID != 0 {
		c.mu.Unlock()
		return false
	}
	c.mu.Unlock()
	c.stopB()
	_, registered := c.ensureARun(1)
	return registered
}

// stopForA levelManager 的 stop hook：A 接管旧 B 时设置停止标记、停止引擎 run 并取消
// 单流读取（立刻关闭上游连接，绝不白耗带宽/双写）。
func (c *prefetchBOwner) stopForA() {
	if c == nil {
		return
	}
	c.mu.Lock()
	if c.released || c.stoppedForA {
		c.mu.Unlock()
		return
	}
	c.stoppedForA = true
	run := c.run
	cancelStream := c.streamCancel
	c.mu.Unlock()
	if run != nil {
		run.stopBForA()
	}
	if cancelStream != nil {
		cancelStream()
	}
}

// stopB 停止 activeB 统计（搭车提升为 A 时调用；owner 保留给同一 run 继续持有）。
func (c *prefetchBOwner) stopB() {
	if c == nil {
		return
	}
	c.mu.Lock()
	if !c.bActive {
		c.mu.Unlock()
		return
	}
	c.bActive = false
	key := c.key
	c.mu.Unlock()
	chunkLevelMgr.finishBRun(key)
}

// release 幂等释放归属、hooks、activeB 与 activeA（旧 B 被 A 接管/引擎退出/预检失败/
// finalize 窗口/abBeginMerge 报错路径均走这里；多次或已删的 activeA 清理幂等）。
func (c *prefetchBOwner) release() {
	if c == nil {
		return
	}
	c.mu.Lock()
	if c.released {
		c.mu.Unlock()
		return
	}
	c.released = true
	wasActive := c.bActive
	c.bActive = false
	key, runID, aRunID := c.key, c.runID, c.aRunID
	run := c.run
	c.aRunID = 0
	c.run = nil
	c.streamCancel = nil
	c.mu.Unlock()
	if wasActive {
		chunkLevelMgr.finishBRun(key)
	}
	// 收口可能由 run 释放路径单独登记的 activeA（幂等去重）。
	ids := make([]int64, 0, 2)
	if aRunID != 0 {
		ids = append(ids, aRunID)
	}
	if run != nil && run.ab != nil {
		run.mu.Lock()
		rid := run.ab.aRunID
		run.ab.aRunID = 0
		run.mu.Unlock()
		if rid != 0 && rid != aRunID {
			ids = append(ids, rid)
		}
	}
	chunkLevelMgr.releaseOwner(key, runID)
	chunkLevelMgr.unregisterOwnerHooks(runID)
	for _, id := range ids {
		chunkLevelMgr.removeARun(id)
	}
}

// abKeyOrDefault 返回当前 run 的 blob 缓存键：优先显式设置（prefetch 传入），否则复用
// cacheKeyInput 的缓存键口径（完整 URL 目标 = target 原文；路径目标 = Host+目标），
// 绝不手写 BuildMatchStr 导致归属键与缓存键不一致。
func (run *chunkDownloadRun) abKeyOrDefault() string {
	if run == nil {
		return ""
	}
	run.mu.Lock()
	if run.ab != nil && run.ab.key != "" {
		key := run.ab.key
		run.mu.Unlock()
		return key
	}
	run.mu.Unlock()
	if run.r == nil || run.target == "" {
		return ""
	}
	return cacheKeyOf(run.r, run.target)
}

// cacheKeyOf 走与 handleGet/HEAD 完全一致的缓存键推导（见 cacheKeyInput）。
func cacheKeyOf(r *http.Request, target string) string {
	if r == nil {
		return ""
	}
	return cache.Key(cacheKeyInput(r, target, isFullURLTarget(target)))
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

// setBPreclaim 把预取预占凭据交给引擎（必须 merge 前调用；abBeginMerge 复用不再等门禁）。
func (run *chunkDownloadRun) setBPreclaim(owner *prefetchBOwner) {
	if run == nil || run.ab == nil || owner == nil {
		return
	}
	owner.bindRun(run)
	run.mu.Lock()
	run.ab.bOwner = owner
	run.ab.ownerRunID = owner.runID
	run.ab.key = owner.key
	run.ab.bActive = true
	run.quotaKind = quotaKindB
	run.mu.Unlock()
}

// setAPreclaim 预取预占的 B 归属已被客户端搭车提升为 A：引擎直接以 A 身份启动并复用
// 同一归属（不再自己 claim/等门禁；activeB 在 abBeginMerge 中停止并登记 activeA）。
func (run *chunkDownloadRun) setAPreclaim(owner *prefetchBOwner) {
	if run == nil || run.ab == nil || owner == nil {
		return
	}
	owner.bindRun(run)
	run.mu.Lock()
	run.ab.bOwner = owner
	run.ab.ownerRunID = owner.runID
	run.ab.key = owner.key
	run.ab.level = levelA
	run.ab.bActive = true
	run.ab.firstGateActive = false
	run.ab.firstGateOpen = true
	run.quotaKind = quotaKindA
	run.mu.Unlock()
}

// notifyALevelStats 把当前 A 分片进度统计更新到 levelManager（锁外调用；不持 run.mu）。
func (run *chunkDownloadRun) notifyALevelStats() {
	if run == nil || run.ab == nil {
		return
	}
	run.mu.Lock()
	if run.ab.level != levelA || run.ab.aRunID == 0 {
		run.mu.Unlock()
		return
	}
	id := run.ab.aRunID
	total, prog, dl := run.aShardStatsLocked()
	run.mu.Unlock()
	chunkLevelMgr.updateARun(id, total, prog, dl)
}

// abQuotaKindLocked 返回本 run 当前账本票类型（调用方持 run.mu 或只读）。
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
//   - A：登记活跃 A、claim 归属（若旧属主是 B，会真实停止旧 B 并等待其退出，绝不双写）、
//     启用首个 A 首片快速路径+256KB 闸门、到达即回收 B 冗余竞速；
//   - B：预取路径预占的归属在 levelManager 同一临界区绑定 hooks（或由本 run 原子 claim+
//     注册 hooks），随后复查 owner runID/gen/level 与门禁，不匹配立即让路；预占归属的释放
//     留给 prefetchOneBlob 外层（finalize 结束后），本函数只清理本 run 自己的资源。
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
	preOwner := ab.bOwner
	run.mu.Unlock()

	// 预取预占后、引擎启动前若被客户端搭车提升为 A：owner 必须仍属于本凭据且
	// runID/gen 匹配；被其它 A 抢走/已释放/代际变化立即按正常让路跳过。
	if preOwner != nil {
		o := chunkLevelMgr.ownerOf(key)
		if o == nil || o.runID != preOwner.runID || o.gen != preOwner.currentGen() {
			return func() {}, errABOwnerConflict
		}
		if o.level == levelA {
			level = levelA
			run.mu.Lock()
			ab.level = levelA
			run.quotaKind = quotaKindA
			run.mu.Unlock()
		} else if o.level != levelB {
			return func() {}, errABOwnerConflict
		}
	}

	if level == levelA && run.eff.ChunkedDownloadABScheduling {
		run.mu.Lock()
		shardCount := len(ab.shards)
		ab.level = levelA
		run.quotaKind = quotaKindA
		run.mu.Unlock()
		var runID int64
		var isFirst bool
		var ok bool
		if preOwner != nil {
			// 已由搭车提升：必须校验归属仍属于本凭据且 runID/gen/level 一致（owner 被
			// 其它 A 抢走时按正常让路跳过，不登记 activeA/不拉流）；复用/登记 activeA
			// 并停止 activeB 计数。提升 A 不走首片快速路径，也不消耗首个真实 A 资格。
			o := chunkLevelMgr.ownerOf(key)
			if o == nil || o.runID != preOwner.runID || o.gen != preOwner.currentGen() || o.level != levelA {
				return func() {}, errABOwnerConflict
			}
			aID, _ := preOwner.ensureARun(shardCount)
			if aID == 0 {
				return func() {}, errABOwnerConflict
			}
			runID = aID
			isFirst = false
			ok = true
			preOwner.stopB()
		} else {
			runID, isFirst = chunkLevelMgr.registerARun(key, shardCount)
			ok, _ = chunkLevelMgr.claimOwner(key, levelA, runID)
		}
		run.mu.Lock()
		ab.runID = runID
		if preOwner != nil {
			ab.ownerRunID = preOwner.runID
		} else {
			ab.ownerRunID = runID
		}
		ab.aRunID = runID
		ab.firstShardFast = isFirst && run.eff.ChunkedDownloadFirstShardFastpath && preOwner == nil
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
		firstGateActive := ab.firstGateActive
		firstGateOpen := ab.firstGateOpen
		firstGateBytes := ab.firstGateBytes
		firstShardFast := ab.firstShardFast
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
		run.mu.Lock()
		total, prog, dl := run.aShardStatsLocked()
		run.mu.Unlock()
		chunkLevelMgr.updateARun(runID, total, prog, dl)
		run.notifyALevelStats()
		if firstGateActive && !firstGateOpen {
			// 阈值 0：立即放行；否则由首片接收/竞速前缀进度/完成/超时放行
			if firstGateBytes <= 0 {
				run.mu.Lock()
				run.openFirstGateLocked(time.Now(), "threshold")
				run.mu.Unlock()
			}
		}
		// A 新任务到达即触发回收 B 冗余竞速请求（不必等到 A 配额耗尽）；抢占回调内部
		// 阶段 1 只取消冗余竞速，若 A 仍有额度则不暂停 B；缺票才继续等待/暂停。
		chunkQuota.requestPreemptForA()
		if run.s != nil && run.s.log != nil {
			run.s.log.Info("A级目标已登记（多源分片 + 策略A）",
				run.labels.attrs(run.logSource, "rule", run.eff.Rule,
					"key", key, "level", levelA.String(), "first_a", isFirst,
					"first_shard_fast", firstShardFast, "gate_bytes", firstGateBytes,
					"promoted_from_b", false, "shards", total)...)
		}
		return func() {
			run.mu.Lock()
			ownerRunID := ab.ownerRunID
			aRunID := ab.aRunID
			owner := ab.bOwner
			pre := preOwner != nil || ab.bOwner != nil
			run.mu.Unlock()
			if !pre {
				chunkLevelMgr.releaseOwner(key, ownerRunID)
				chunkLevelMgr.unregisterOwnerHooks(ownerRunID)
			}
			if aRunID != 0 {
				chunkLevelMgr.removeARun(aRunID)
				if owner != nil {
					owner.forgetARun(aRunID)
				}
			}
		}, nil
	}

	if level == levelB {
		if !run.eff.ChunkedDownloadABScheduling {
			return func() {}, nil
		}
		var owner *prefetchBOwner
		internal := false
		if preOwner != nil {
			// 预取发包前已 claim：hooks 在 claim 时已原子绑定到 owner 自身（惰性委托
			// run/单流），这里只做归属绑定校验与门禁复核（不覆盖已有 hooks）。
			owner = preOwner
			ok, promoted, gateClosed, gen := chunkLevelMgr.attachBOwnerHooks(key, owner.runID, nil, nil)
			if !ok {
				return func() {}, errABOwnerConflict
			}
			if gateClosed {
				return func() {}, errABGateClosed
			}
			// 注册后再校验 owner runID/gen/level 与门禁：不匹配立即让路。
			o := chunkLevelMgr.ownerOf(key)
			if o == nil || o.runID != owner.runID || o.gen < gen {
				return func() {}, errABOwnerConflict
			}
			if promoted || o.level == levelA {
				// 提升发生在校验窗口内：补做数据面升级（promoteBToA 幂等，已收尾则拒绝）。
				if !run.promoteBToA() {
					return func() {}, errABOwnerConflict
				}
				return func() {
					run.mu.Lock()
					aID := ab.aRunID
					run.mu.Unlock()
					if aID != 0 {
						chunkLevelMgr.removeARun(aID)
						owner.forgetARun(aID)
					}
					// preOwner 归属/hooks/activeB 由 prefetchOneBlob 外层释放
				}, nil
			}
			o = chunkLevelMgr.ownerOf(key)
			if o == nil || o.runID != owner.runID {
				return func() {}, errABOwnerConflict
			}
			if !chunkLevelMgr.bGateOpen() {
				return func() {}, errABGateClosed
			}
		} else {
			if !chunkLevelMgr.waitBGate(ctx) {
				return func() {}, fmt.Errorf("B级预取等待门禁被取消: %w", ctx.Err())
			}
			var err error
			owner, err = claimBOwnerForRun(key, true, run)
			if err != nil {
				return func() {}, err
			}
			internal = true
			// claim 已绑定 hooks；先把归属写入 run（promoteBToA 需按 owner 追踪 activeA）。
			run.mu.Lock()
			ab.bOwner = owner
			ab.runID = owner.runID
			ab.ownerRunID = owner.runID
			ab.bActive = true
			ab.key = key
			run.mu.Unlock()
			// 注册后再校验 owner runID/gen/level 与门禁：不匹配立即让路。
			o := chunkLevelMgr.ownerOf(key)
			if o == nil || o.runID != owner.runID || o.gen != owner.currentGen() {
				owner.release()
				return func() {}, errABOwnerConflict
			}
			if o.level == levelA {
				if !run.promoteBToA() {
					owner.release()
					return func() {}, errABOwnerConflict
				}
				return func() {
					run.mu.Lock()
					aID := ab.aRunID
					run.mu.Unlock()
					if aID != 0 {
						chunkLevelMgr.removeARun(aID)
						owner.forgetARun(aID)
					}
					owner.release()
				}, nil
			}
			if !chunkLevelMgr.bGateOpen() {
				owner.release()
				return func() {}, errABGateClosed
			}
		}
		run.mu.Lock()
		ab.bOwner = owner
		ab.runID = owner.runID
		ab.ownerRunID = owner.runID
		ab.bActive = true
		ab.key = key
		run.mu.Unlock()
		// 最后一次复核：绑定/登记窗口内 owner 若已被 A 接管立即让路（止损双写）。
		o := chunkLevelMgr.ownerOf(key)
		if o == nil || o.runID != owner.runID {
			if internal {
				owner.release()
			}
			return func() {}, errABOwnerConflict
		}
		if o.level == levelA {
			run.promoteBToA()
			return func() {
				run.mu.Lock()
				aID := ab.aRunID
				run.mu.Unlock()
				if aID != 0 {
					chunkLevelMgr.removeARun(aID)
				}
				if internal {
					owner.release()
				}
			}, nil
		}
		if !chunkLevelMgr.bGateOpen() {
			if internal {
				owner.release()
			}
			return func() {}, errABGateClosed
		}
		// 抢占让路回调注册到进程账本（A 缺票/到达时先回收 B 冗余竞速、再暂停 B 可选块）。
		var cleaned atomic.Bool
		unregister := chunkQuota.registerPreemptor(func() int {
			if cleaned.Load() {
				return 0
			}
			return run.preemptForA()
		})
		run.mu.Lock()
		ab.preemptUnregister = unregister
		levelNow := ab.level
		run.mu.Unlock()
		if levelNow == levelA {
			// promoteBToA 在登记窗口内先到达（没来得及消费 preemptUnregister）：补注销。
			run.mu.Lock()
			unreg := ab.preemptUnregister
			ab.preemptUnregister = nil
			run.mu.Unlock()
			if unreg != nil {
				unreg()
			}
		}
		if run.s != nil && run.s.log != nil && levelNow == levelB {
			run.s.log.Info("B级目标已登记（后台预取，遵守门禁/抢占让路）",
				run.labels.attrs(run.logSource, "rule", run.eff.Rule,
					"key", key, "level", levelB.String(), "gate_reason", chunkLevelMgr.bGateSnapshot().reason)...)
		}
		return func() {
			cleaned.Store(true)
			run.mu.Lock()
			unreg := ab.preemptUnregister
			ab.preemptUnregister = nil
			aID := ab.aRunID
			run.mu.Unlock()
			if unreg != nil {
				unreg()
			}
			if aID != 0 {
				chunkLevelMgr.removeARun(aID)
				owner.forgetARun(aID)
			}
			if internal {
				// 本 run 内部 claim 的归属在此释放；预占的 preOwner 归属由
				// prefetchOneBlob 外层在 prefetchBlobStreaming（含 finalize）结束后释放。
				owner.release()
			}
		}, nil
	}
	return func() {}, nil
}

// stopBForA A 接管旧 B 属主时由 levelManager 调用：停止本 B run 的全部上游/竞速/限速等待，
// 绝不继续 finalize 写缓存；预取侧看到 stoppedForA 按正常让路跳过处理。
func (run *chunkDownloadRun) stopBForA() {
	if run == nil || run.ab == nil {
		return
	}
	run.mu.Lock()
	if run.ab.level != levelB {
		run.mu.Unlock()
		return
	}
	run.ab.stoppedForA = true
	run.mu.Unlock()
	run.abortAll("A级目标接管同 blob，停止旧 B 预取（不写缓存）")
}

// isStoppedForA 本 B run 是否因 A 接管被停止（用于预取侧正常跳过判定）。
func (run *chunkDownloadRun) isStoppedForA() bool {
	if run == nil || run.ab == nil {
		return false
	}
	run.mu.Lock()
	defer run.mu.Unlock()
	return run.ab.stoppedForA
}

// promoteBToA 把正在运行的 B 预取 run 真实升级为 A（客户端搭车）：
//   - run.ab.level 改 A、新票走 quotaKindA；
//   - 注销账本抢占回调（A 预取不再被 A 抢占暂停）；
//   - 停止 activeB 计数并登记/复用 activeA（经 owner 统一追踪，release 幂等清理）、
//     更新门禁统计；
//   - merge 已收尾（含 finalize 窗口）/被接管时拒绝登记 activeA，避免无人清理的泄漏；
//   - 若处于暂停态则恢复读取并重建限速取消上下文。
func (run *chunkDownloadRun) promoteBToA() bool {
	if run == nil || run.ab == nil {
		return false
	}
	ab := run.ab
	run.mu.Lock()
	if ab.level == levelA || ab.mergeDone || ab.stoppedForA || run.aborted {
		run.mu.Unlock()
		return false
	}
	key := ab.key
	ab.level = levelA
	run.quotaKind = quotaKindA
	owner := ab.bOwner
	ownerRunID := ab.ownerRunID
	if ownerRunID == 0 && owner != nil {
		ownerRunID = owner.runID
	}
	if ownerRunID == 0 {
		ownerRunID = ab.runID
	}
	ab.ownerRunID = ownerRunID
	preemptUnreg := ab.preemptUnregister
	ab.preemptUnregister = nil
	shardCount := len(ab.shards)
	wasPaused := ab.paused || run.limitCtxVal.Load() == nil
	ab.paused = false
	ab.pauseReason = ""
	ab.firstShardFast = false
	ab.firstGateActive = false
	ab.firstGateOpen = true
	var oldCancel context.CancelFunc
	if wasPaused {
		oldCancel = run.resetRunContextLocked()
	}
	run.mu.Unlock()
	if preemptUnreg != nil {
		preemptUnreg()
	}
	if owner != nil {
		owner.stopB()
	}
	// 登记/复用 activeA：与 merge 收尾在 run.mu 下串行；merge 已完成/被接管则不登记。
	run.mu.Lock()
	if ab.mergeDone || ab.stoppedForA || run.aborted {
		run.mu.Unlock()
		if oldCancel != nil {
			oldCancel()
		}
		return false
	}
	var aID int64
	if owner != nil {
		aID, _ = owner.ensureARun(shardCount)
	} else {
		aID = chunkLevelMgr.registerARunNoFirst(key, shardCount)
	}
	if aID == 0 {
		run.mu.Unlock()
		if oldCancel != nil {
			oldCancel()
		}
		return false
	}
	ab.aRunID = aID
	total, prog, dl := run.aShardStatsLocked()
	run.mu.Unlock()
	chunkLevelMgr.updateARun(aID, total, prog, dl)
	if oldCancel != nil {
		oldCancel()
	}
	run.notifyALevelStats()
	if run.s != nil && run.s.log != nil {
		run.s.log.Info("B级预取被客户端搭车提升为 A 级（真实数据面升级：A 票/activeA/注销抢占）",
			run.labels.attrs(run.logSource, "rule", run.eff.Rule,
				"key", key, "a_run_id", aID, "shards", shardCount, "was_paused", wasPaused)...)
	}
	if wasPaused {
		run.broadcast()
		run.ensureLanes()
	}
	return true
}

// markABMergeDone 标记本 run 的 merge 已收尾（清理前调用）：禁止后续 promoteBToA 再
// 登记 activeA（覆盖 finalize 窗口搭车提升），并幂等清理本 run 已登记的 activeA 表项。
func (run *chunkDownloadRun) markABMergeDone() {
	if run == nil || run.ab == nil {
		return
	}
	run.mu.Lock()
	run.ab.mergeDone = true
	aID := run.ab.aRunID
	run.ab.aRunID = 0
	run.mu.Unlock()
	if aID != 0 {
		chunkLevelMgr.removeARun(aID)
	}
}

// preemptForA A 级到达/缺票时对 B 级让路：
//   - 第一优先：回收 B 的冗余竞速请求（分片策略A备源 / 尾部竞速额外副本）：立即 cancel
//     并关闭底层连接；阶段 1 后有 A 额度需求且无票时，在不持锁的情况下最多等待
//     defaultAPreemptWait（约 200ms）让票随竞速协程退出归还；
//   - 第二优先：若 A 仍无票，暂停 B 可选块/分片（在块边界停止，保留已收前缀与 resumePoint，
//     暂停不算失败、不标坏源）；暂停时取消限速等待上下文使卡在限速的 lane 立即退出归票。
//
// 返回本次回收/暂停的路径数（观测）。
func (run *chunkDownloadRun) preemptForA() int {
	if run == nil || run.ab == nil {
		return 0
	}
	run.mu.Lock()
	if run.ab.level != levelB || run.ab.paused || run.ab.stoppedForA || run.aborted {
		run.mu.Unlock()
		return 0
	}
	run.mu.Unlock()
	reclaimed := 0
	// 阶段 1：取消全部冗余竞速（分片策略A备源 + 尾部竞速额外副本）
	run.mu.Lock()
	if run.ab.level != levelB {
		run.mu.Unlock()
		return 0
	}
	key := run.ab.key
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
					"key", key, "reclaimed_racy", reclaimed, "tokens", reclaimed)...)
		}
	}
	// 阶段 2：若 A 仍缺票，先不持锁等待阶段 1 的票归还（最多 ~200ms）；仍无票才暂停 B。
	if chunkQuota.hasRoomFor(quotaKindA) {
		return reclaimed
	}
	if reclaimed > 0 && chunkQuota.waitRoomForA(defaultAPreemptWait) {
		return reclaimed
	}
	if chunkQuota.hasRoomFor(quotaKindA) {
		return reclaimed
	}
	run.mu.Lock()
	if run.ab.level != levelB || run.ab.paused || run.ab.stoppedForA || run.aborted {
		run.mu.Unlock()
		return reclaimed
	}
	run.mu.Unlock()
	paused := run.pauseB()
	if paused > 0 {
		chunkQuota.notePausedB(int64(paused))
		run.mu.Lock()
		pausedKey := ""
		if run.ab != nil {
			pausedKey = run.ab.key
		}
		resumeOffset := run.resumeOffsetLocked()
		run.mu.Unlock()
		if run.s != nil && run.s.log != nil {
			run.s.log.Info("A级目标到达：暂停 B 级可选块（保存 resumePoint 可续拉）",
				run.labels.attrs(run.logSource, "rule", run.eff.Rule,
					"key", pausedKey, "paused_shards", paused,
					"resume_offset", resumeOffset)...)
		}
	}
	return reclaimed + paused
}

// pauseB 暂停 B 级运行：置暂停标记、保存 resumePoint（游标/首个未完成块偏移）、关闭
// 在途连接并取消限速等待上下文让卡在限速的 lane 立刻退出归票（不标坏源、不计失败）；
// 返回暂停时活跃 lane 数。
func (run *chunkDownloadRun) pauseB() int {
	if run == nil || run.ab == nil {
		return 0
	}
	run.mu.Lock()
	if run.ab.paused || run.ab.stoppedForA {
		run.mu.Unlock()
		return 0
	}
	run.ab.paused = true
	run.ab.pauseReason = "a_preempt"
	// 面板观测：A 抢占暂停 B 事件（真实抢占；事件线出处）。
	run.notePanelEventLocked(time.Now(), "暂停B(被A抢占)")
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
	total := run.total
	guardHash := run.guardAnchorHashLocked(offset)
	bitmap := run.verifiedBitmapSnapshotLocked()
	ttl := run.eff.ChunkedDownloadBResumeTTL
	if ttl <= 0 {
		ttl = 10 * time.Minute
	}
	cancelLimit := run.cancelLimit
	run.mu.Unlock()
	// 取消限速等待上下文（不持锁）：卡在全局限速等待的 lane 立刻返回、释放上游票。
	if cancelLimit != nil {
		cancelLimit()
	}
	// 保存位点（不持 run.mu 调 levelManager，避免锁序反转）
	chunkLevelMgr.saveResumePoint(resumePoint{
		Key:             key,
		ShardIndex:      shardIdx,
		BlockIndex:      blockIdx,
		Offset:          offset,
		Total:           total,
		VerifiedBitmap:  bitmap,
		SourceURL:       srcURL,
		GuardAnchorHash: guardHash,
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

// guardAnchorHashLocked 计算暂停位点处 64KB guard 锚点摘要（来自任务的 guardCache，
// 没有缓存时返回零值；用于跨 run 位点来源/内容锚点校验）。
func (run *chunkDownloadRun) guardAnchorHashLocked(offset int64) [32]byte {
	var zero [32]byte
	if run == nil {
		return zero
	}
	for _, t := range run.tasks {
		if t == nil || t.abandoned || offset < t.start || offset > t.end {
			continue
		}
		t.guardMu.Lock()
		for _, e := range t.guardCache {
			if e.offset == offset && !e.unavailable && len(e.data) > 0 {
				sum := sha256.Sum256(e.data)
				t.guardMu.Unlock()
				return sum
			}
		}
		t.guardMu.Unlock()
	}
	return zero
}

// verifiedBitmapSnapshotLocked 运行内稀疏已校验块位图快照（wsSparse 存在时）。
func (run *chunkDownloadRun) verifiedBitmapSnapshotLocked() []uint64 {
	if run == nil || run.wsSparse == nil || run.wsSparse.done == nil {
		return nil
	}
	words := run.wsSparse.done.words
	if len(words) == 0 {
		return nil
	}
	out := make([]uint64, len(words))
	copy(out, words)
	return out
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
//   - 恢复前先按当前时间重算门禁；门禁打开且 B 账本有剩余额度才恢复；
//   - 恢复时保留各块已收前缀（received）从当前偏移继续，重建限速等待上下文；
//   - 恢复不算新任务、不重复写已收字节。
func (run *chunkDownloadRun) maybeResumeB() bool {
	if run == nil || run.ab == nil {
		return false
	}
	run.mu.Lock()
	if run.ab.level != levelB || !run.ab.paused {
		run.mu.Unlock()
		return false
	}
	run.mu.Unlock()
	if !chunkLevelMgr.refreshBGateNow() || !chunkQuota.hasRoomFor(quotaKindB) {
		return false
	}
	run.mu.Lock()
	if run.ab.level != levelB || !run.ab.paused || run.aborted || run.ab.stoppedForA {
		run.mu.Unlock()
		return false
	}
	run.ab.paused = false
	run.ab.pauseReason = ""
	oldCancel := run.resetRunContextLocked()
	key := run.ab.key
	resumeOffset := run.resumeOffsetLocked()
	run.cond.Broadcast()
	run.mu.Unlock()
	if oldCancel != nil {
		oldCancel()
	}
	if run.s != nil && run.s.log != nil {
		run.s.log.Info("B级暂停后恢复续拉",
			run.labels.attrs(run.logSource, "rule", run.eff.Rule,
				"key", key, "resume_offset", resumeOffset)...)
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
	if run.abRaceStopped {
		run.mu.Unlock()
		return 0
	}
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

// markServedFromPrefetchHub 客户端搭车在途预取流：把该 blob 提升为 A（单一归属 +
// 真实数据面升级：修改对应 B run 的等级/票种/activeA/抢占回调）。
func markServedFromPrefetchHub(key string) bool {
	return chunkLevelMgr.promoteToA(key)
}

// runContext 返回本 run 当前活跃的可取消上下文（限速等待/guard/上游首块探测统一使用）：
// B 预取与其 manifest 请求断开解耦（merge 启动时由 WithoutCancel 派生），但仍受
// abort/pause/preempt 取消；尚未启动 merge 时退回 WithoutCancel(r.Context())。
func (run *chunkDownloadRun) runContext() context.Context {
	if run != nil {
		if p := run.limitCtxVal.Load(); p != nil && *p != nil {
			return *p
		}
		if p := run.baseCtxVal.Load(); p != nil && *p != nil {
			return *p
		}
		if run.r != nil {
			return context.WithoutCancel(run.r.Context())
		}
	}
	return context.Background()
}

// setRunBaseContext 设置本 run 的独立父上下文（预取 blob 任务 ctx 含独立超时/取消；
// nil/未设置时沿用 WithoutCancel(r.Context()) 与客户端请求断开解耦）。
func (run *chunkDownloadRun) setRunBaseContext(ctx context.Context) {
	if run == nil || ctx == nil {
		return
	}
	cp := ctx
	run.baseCtxVal.Store(&cp)
}

// resetRunContextLocked 停止旧限速上下文并创建一个新的可取消上下文（run.mu 下调用；
// 返回旧 cancel 供调用方锁外调用）。用于 B 暂停取消等待后的恢复续拉；父上下文优先取
// 预取 blob 的独立任务 ctx（保留 deadline/取消），否则从 WithoutCancel(r.Context()) 派生。
func (run *chunkDownloadRun) resetRunContextLocked() context.CancelFunc {
	base := context.Background()
	if p := run.baseCtxVal.Load(); p != nil && *p != nil {
		base = *p
	} else if run.r != nil {
		base = context.WithoutCancel(run.r.Context())
	}
	ctx, cancel := context.WithCancel(base)
	cp := ctx
	old := run.cancelLimit
	run.limitCtxVal.Store(&cp)
	run.cancelLimit = cancel
	return old
}
