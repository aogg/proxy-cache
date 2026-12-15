// level.go —— A/B 等级判定、单一归属（owner）、活跃 A 集合、B 级门禁与暂停位点。
//
// 等级口径（手工记录「docker / 客户端正在下载的包[A级目标] / 非客户端正在下载的包
// [B级目标]」）：
//   - A：有真实客户端在等（客户端主路径，或预取 hub 有客户端搭车订阅 → 该 blob 提升为 A）；
//   - B：无客户端等待，仅后台 docker 预取；
//   - none：不参与分层（HEAD / 缓存命中 / 非分片路径等）。
//
// 单一归属：同一 blob（缓存键）同一时刻只允许一个写者；A 到达 B 属主时提升为 A（由 A
// 接管/搭车同一数据面，绝不双写）；A 属主时 B 不得启动。归属释放 defer + panic 保护。
//
// B 级门禁：全局所有活跃 A run 的分片汇总，progressed*2 > total（严格超过 50%；或按可配
// 比例 b-gate-ratio 严格大于）时开门；或 totalA==0 / 没有可下载的 A 时立即开门（迟滞
// 默认 2s，无 A 时立即）。门禁关闭时 B 不发起任何网络请求、不预探测、不占票。
//
// 锁顺序：levelManager.mu 在 quota.mu 之前（见 quota.go 头注释）；本文件回调均在锁外执行。

package proxy

import (
	"context"
	"sync"
	"time"
)

// chunkLevel 下载目标的等级（进程级，值固定）。
type chunkLevel int

const (
	// levelNone 不参与分层。
	levelNone chunkLevel = iota
	// levelA 客户端正在下载/等待（含搭车被提升为 A 的预取流）。
	levelA
	// levelB 仅后台预取（无客户端等待）。
	levelB
)

// String 等级的可读名（日志用）。
func (l chunkLevel) String() string {
	switch l {
	case levelA:
		return "A"
	case levelB:
		return "B"
	default:
		return "none"
	}
}

// classifyChunkLevel 等级判定：
//   - hasClientWait=true（客户端主路径正在写响应）→ A；
//   - prefetch=true 且 prefetchSubscribers>0（预取流已有客户端搭车）→ A（提升）；
//   - prefetch=true 且无订阅者 → B；
//   - 都不满足 → none。
func classifyChunkLevel(hasClientWait bool, prefetch bool, prefetchSubscribers int) chunkLevel {
	if hasClientWait {
		return levelA
	}
	if prefetch {
		if prefetchSubscribers > 0 {
			return levelA
		}
		return levelB
	}
	return levelNone
}

// levelOwner blob 单一归属记录。
type levelOwner struct {
	// key 缓存键（blob 唯一标识）。
	key string
	// level 当前等级（A 可提升自 B）。
	level chunkLevel
	// runID 当前写者 run id。
	runID int64
	// gen 归属代数（每次转移递增，观测用）。
	gen int64
	// updatedAt 最后变更时间。
	updatedAt time.Time
}

// aRunStat 一个活跃 A run 的分片统计（供 B 门禁汇总）。
type aRunStat struct {
	// key blob 缓存键（日志/归属）。
	key string
	// shardTotal 当前计划分片总数（reslice 后重算）。
	shardTotal int
	// shardProgressed 已出现进度（received>0）的分片数。
	shardProgressed int
	// downloadable 是否仍有可下载分片（未完成/未失败）。
	downloadable bool
}

// resumePoint B 级暂停位点（可续拉；过期/总长变化/来源不一致则丢弃重下）。
type resumePoint struct {
	// Key blob 缓存键。
	Key string
	// ShardIndex 分片序号。
	ShardIndex int
	// BlockIndex 块序号。
	BlockIndex int
	// Offset 已接收到的绝对偏移（下一次续拉起点）。
	Offset int64
	// VerifiedBitmap 已校验块位图（运行内稀疏状态快照，仅内存）。
	VerifiedBitmap []uint64
	// SourceURL 上次使用的源地址（来源校验）。
	SourceURL string
	// GuardAnchorHash 对账锚点摘要（64KB guard 摘要）。
	GuardAnchorHash [32]byte
	// UpdatedAt 保存时间。
	UpdatedAt time.Time
	// ExpiresAt 过期时间（TTL）。
	ExpiresAt time.Time
}

// bGateSnapshot B 门禁快照（日志/测试可观测）。
type bGateSnapshot struct {
	// open 门禁是否打开（允许 B 启动）。
	open bool
	// reason 最近一次判定原因。
	reason string
	// totalA 全局活跃 A 计划分片总数。
	totalA int
	// progressedA 全局活跃 A 已出现进度的分片数。
	progressedA int
	// downloadableA 是否仍有可下载的 A 分片。
	downloadableA bool
	// ratio 门禁比例（默认 0.5）。
	ratio float64
	// pending 正在迟滞等待翻转的目标状态（nil = 无挂起翻转）。
	pending *bool
	// pendingSince 迟滞计时起点。
	pendingSince time.Time
}

// levelManager 进程级 A/B 分层管理器。
type levelManager struct {
	mu sync.Mutex
	// nowFn 时钟注入点（测试用；默认 time.Now）。
	nowFn func() time.Time
	// owners blob 单一归属表：key -> owner。
	owners map[string]*levelOwner
	// activeA 活跃 A run 表：runID -> 分片统计。
	activeA map[int64]*aRunStat
	// nextRunID 下一个 run id。
	nextRunID int64
	// firstAFast 当前活跃 A 集合的首个 A 是否仍可走首片特殊路径（集合空→非空时置 true，
	// 首个 A 登记时消费；集合归零后复位）。
	firstAFast bool
	// firstAFastClaimed 本轮活跃 A 集合是否已消费过首片特殊路径。
	firstAFastClaimed bool
	// bQueue B 意图队列（门禁关闭时仅保留意图，不发请求/不占票）。
	bQueue []string
	// activeB 当前在飞 B 级 run 数。
	activeB int
	// gate B 门禁状态。
	gate bGateSnapshot
	// gateHysteresis 门禁翻转迟滞（默认 2s）。
	gateHysteresis time.Duration
	// pendingOpen 迟滞挂起的目标开门状态。
	pendingOpen *bool
	// pendingSince 迟滞计时起点。
	pendingSince time.Time
	// resumes B 暂停位点（key -> 位点）。
	resumes map[string]*resumePoint
	// promoted 已被客户端搭车提升为 A 的 blob 键集合（由 hub 通知）。
	promoted map[string]int64
	// notifyCh 状态变化通知（关闭并替换；waitBGate 无忙轮询等待）。
	notifyCh chan struct{}
	// preemptHooks B run 注册的让路回调（phase 1 回收冗余竞速 / phase 2 暂停可选块）。
	preemptHooks map[string]func(phase int) int
}

// chunkLevelMgr 进程级 A/B 分层单例。
var chunkLevelMgr = newLevelManager()

// newLevelManager 创建分层管理器（默认时钟 time.Now、门禁比例 0.5）。
func newLevelManager() *levelManager {
	return &levelManager{
		nowFn:          time.Now,
		owners:         make(map[string]*levelOwner),
		activeA:        make(map[int64]*aRunStat),
		resumes:        make(map[string]*resumePoint),
		promoted:       make(map[string]int64),
		preemptHooks:   make(map[string]func(phase int) int),
		notifyCh:       make(chan struct{}),
		gate:           bGateSnapshot{ratio: 0.5, reason: "no_active_a"},
		gateHysteresis: 2 * time.Second,
	}
}

// levelManagerReset 仅单测用：重置进程级分层状态与门禁。
func levelManagerReset() {
	chunkLevelMgr = newLevelManager()
}

// now 当前时间（调用方通常已持锁或只读 nowFn）。
func (m *levelManager) now() time.Time {
	if m.nowFn != nil {
		return m.nowFn()
	}
	return time.Now()
}

// setClock 注入时钟（测试用；返回恢复函数）。
func (m *levelManager) setClock(fn func() time.Time) func() {
	m.mu.Lock()
	old := m.nowFn
	m.nowFn = fn
	m.mu.Unlock()
	return func() {
		m.mu.Lock()
		m.nowFn = old
		m.mu.Unlock()
	}
}

// broadcastLocked 唤醒全部门禁等待方（持锁调用）。
func (m *levelManager) broadcastLocked() {
	if m.notifyCh != nil {
		close(m.notifyCh)
	}
	m.notifyCh = make(chan struct{})
}

// claimOwner 声明 blob 单一归属：
//   - key 为空直接成功（不登记）；
//   - 无属主：登记并成功；
//   - 同 run 重入：成功；
//   - 属主为 A、新请求为 B：拒绝（B 不得双写/挤占 A）；
//   - 属主为 B、新请求为 A：提升为 A 并转移给新 run（promoted=true，调用方接管数据面）；
//   - 其他（同级别不同 run / A→B）：拒绝。
func (m *levelManager) claimOwner(key string, level chunkLevel, runID int64) (ok bool, promoted bool) {
	if key == "" || level == levelNone {
		return true, false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.now()
	if cur := m.owners[key]; cur != nil {
		if cur.runID == runID {
			if cur.level == levelB && level == levelA {
				cur.level = levelA
				cur.gen++
				cur.updatedAt = now
				return true, true
			}
			return true, false
		}
		if cur.level == levelA && level == levelB {
			return false, false
		}
		if cur.level == levelB && level == levelA {
			cur.level = levelA
			cur.runID = runID
			cur.gen++
			cur.updatedAt = now
			return true, true
		}
		return false, false
	}
	m.owners[key] = &levelOwner{key: key, level: level, runID: runID, gen: 1, updatedAt: now}
	return true, false
}

// releaseOwner 释放归属（仅属主本人释放有效）。
func (m *levelManager) releaseOwner(key string, runID int64) {
	if key == "" {
		return
	}
	m.mu.Lock()
	if cur := m.owners[key]; cur != nil && cur.runID == runID {
		delete(m.owners, key)
	}
	m.mu.Unlock()
}

// ownerLevel 查询某 key 当前归属等级（无属主返回 levelNone）。
func (m *levelManager) ownerLevel(key string) chunkLevel {
	if key == "" {
		return levelNone
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if cur := m.owners[key]; cur != nil {
		return cur.level
	}
	return levelNone
}

// ownerOf 查询归属快照（不存在返回 nil）。
func (m *levelManager) ownerOf(key string) *levelOwner {
	m.mu.Lock()
	defer m.mu.Unlock()
	if cur := m.owners[key]; cur != nil {
		cp := *cur
		return &cp
	}
	return nil
}

// promoteToA 客户端搭车预取流时把该 blob 提升为 A（单一归属；幂等）。
func (m *levelManager) promoteToA(key string) bool {
	if key == "" {
		return false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	changed := false
	if cur := m.owners[key]; cur != nil && cur.level != levelA {
		cur.level = levelA
		cur.gen++
		cur.updatedAt = m.now()
		changed = true
	}
	if _, ok := m.promoted[key]; !ok {
		m.promoted[key] = m.now().UnixNano()
		changed = true
	}
	if changed {
		m.broadcastLocked()
	}
	return changed
}

// isPromotedA 该 blob 是否被客户端搭车提升为 A。
func (m *levelManager) isPromotedA(key string) bool {
	if key == "" {
		return false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	_, ok := m.promoted[key]
	return ok
}

// registerARun 登记一个活跃 A run（返回 runID 与是否首个 A 目标——首片快速路径只适用
// 活跃 A 集合从空变非空后的第一个 A；activeA 归零后复位）。
func (m *levelManager) registerARun(key string, shardTotal int) (runID int64, isFirst bool) {
	m.mu.Lock()
	wasEmpty := len(m.activeA) == 0
	m.nextRunID++
	runID = m.nextRunID
	m.activeA[runID] = &aRunStat{key: key, shardTotal: shardTotal, downloadable: true}
	if wasEmpty {
		m.firstAFast = true
		m.firstAFastClaimed = false
	}
	if m.firstAFast && !m.firstAFastClaimed {
		isFirst = true
		m.firstAFastClaimed = true
	}
	m.recomputeGateLocked(m.now(), m.gate.ratio, m.hysteresisLocked())
	m.broadcastLocked()
	m.mu.Unlock()
	return runID, isFirst
}

// allocRunID 分配一个进程内唯一 run id（B 级归属/日志用）。
func (m *levelManager) allocRunID() int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.nextRunID++
	return m.nextRunID
}

// updateARun 更新活跃 A run 的分片统计并重算门禁。
func (m *levelManager) updateARun(runID int64, shardTotal, shardProgressed int, downloadable bool) {
	m.mu.Lock()
	st := m.activeA[runID]
	if st == nil {
		m.mu.Unlock()
		return
	}
	st.shardTotal = shardTotal
	st.shardProgressed = shardProgressed
	st.downloadable = downloadable
	m.mu.Unlock()
	m.recomputeAndNotify()
}

// removeARun 注销活跃 A run（完成/断开/失败）并重算门禁；集合归零复位首片状态。
func (m *levelManager) removeARun(runID int64) {
	m.mu.Lock()
	if _, ok := m.activeA[runID]; ok {
		delete(m.activeA, runID)
		if len(m.activeA) == 0 {
			m.firstAFast = false
			m.firstAFastClaimed = false
		}
	}
	m.mu.Unlock()
	m.recomputeAndNotify()
}

// recomputeAndNotify 用当前配置重算门禁并广播（比例/迟滞由调用方按配置传入时走
// recomputeGate；这里是默认 0.5/2s 兜底路径，来自 run 的更新会带配置）。
func (m *levelManager) recomputeAndNotify() {
	m.mu.Lock()
	m.recomputeGateLocked(m.now(), m.gate.ratio, m.hysteresisLocked())
	open := m.gate.open
	m.broadcastLocked()
	_ = open
	m.mu.Unlock()
}

// hysteresisLocked 当前迟滞时长（未显式设置时 2s）。
func (m *levelManager) hysteresisLocked() time.Duration {
	if m.gateHysteresis > 0 {
		return m.gateHysteresis
	}
	return 2 * time.Second
}

// setGateConfig 配置 B 门禁比例与迟滞（run 启动时调用；幂等）。
func (m *levelManager) setGateConfig(ratio float64, hysteresis time.Duration) {
	if ratio <= 0 || ratio > 1 {
		ratio = 0.5
	}
	if hysteresis < 0 {
		hysteresis = 0
	}
	m.mu.Lock()
	m.gate.ratio = ratio
	m.gateHysteresis = hysteresis
	m.mu.Unlock()
}

// recomputeGateLocked 计算门禁目标并按迟滞规则更新状态（持锁调用）。
func (m *levelManager) recomputeGateLocked(now time.Time, ratio float64, hysteresis time.Duration) {
	if ratio <= 0 || ratio > 1 {
		ratio = 0.5
	}
	total := 0
	progressed := 0
	downloadable := false
	for _, st := range m.activeA {
		total += st.shardTotal
		progressed += st.shardProgressed
		if st.downloadable {
			downloadable = true
		}
	}
	desired := false
	reason := ""
	immediate := false
	noA := len(m.activeA) == 0
	switch {
	case noA:
		desired = true
		reason = "no_downloadable_a"
		immediate = true
	case total == 0:
		desired = true
		reason = "no_downloadable_a"
		immediate = true
	case !downloadable:
		desired = true
		reason = "no_downloadable_a"
		immediate = true
	case float64(progressed) > ratio*float64(total):
		desired = true
		reason = "a_progress_above_half"
	case progressed == 0:
		desired = false
		reason = "a_active_low_progress"
	default:
		desired = false
		reason = "waiting_a_progress"
	}
	m.gate.ratio = ratio
	m.gate.totalA = total
	m.gate.progressedA = progressed
	m.gate.downloadableA = downloadable
	m.gate.reason = reason
	if desired == m.gate.open {
		m.pendingOpen = nil
		m.pendingSince = time.Time{}
		return
	}
	// 无 A / 无可下载 A 可立即开门（不需要等迟滞）；其余翻转需连续迟滞窗口一致。
	if immediate && desired {
		m.gate.open = true
		m.pendingOpen = nil
		m.pendingSince = time.Time{}
		m.gate.pending = nil
		m.gate.pendingSince = time.Time{}
		return
	}
	if m.pendingOpen == nil || *m.pendingOpen != desired {
		d := desired
		m.pendingOpen = &d
		m.pendingSince = now
		m.gate.pending = &d
		m.gate.pendingSince = now
	}
	if hysteresis <= 0 || now.Sub(m.pendingSince) >= hysteresis {
		m.gate.open = desired
		m.pendingOpen = nil
		m.pendingSince = time.Time{}
		m.gate.pending = nil
		m.gate.pendingSince = time.Time{}
	}
}

// evalBGate 按指定比例/迟滞/时间重算门禁并返回快照（测试可直接驱动时间）。
func (m *levelManager) evalBGate(now time.Time, ratio float64, hysteresis time.Duration) bGateSnapshot {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.setGateConfigLocked(ratio, hysteresis)
	m.recomputeGateLocked(now, ratio, hysteresis)
	m.broadcastLocked()
	return m.gateCopyLocked()
}

// setGateConfigLocked 无锁配置门禁比例/迟滞。
func (m *levelManager) setGateConfigLocked(ratio float64, hysteresis time.Duration) {
	if ratio <= 0 || ratio > 1 {
		ratio = 0.5
	}
	if hysteresis < 0 {
		hysteresis = 0
	}
	m.gate.ratio = ratio
	m.gateHysteresis = hysteresis
}

// gateCopyLocked 拷贝门禁快照（持锁调用，指针字段复制为独立副本）。
func (m *levelManager) gateCopyLocked() bGateSnapshot {
	s := m.gate
	if m.pendingOpen != nil {
		d := *m.pendingOpen
		s.pending = &d
	}
	s.pendingSince = m.pendingSince
	return s
}

// bGateSnapshot 读取当前 B 门禁快照。
func (m *levelManager) bGateSnapshot() bGateSnapshot {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.gateCopyLocked()
}

// bGateOpen 当前门禁是否打开（不重算）。
func (m *levelManager) bGateOpen() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.gate.open
}

// recordBIntent 记录一个 B 级预取意图（门禁关闭时只保留意图，不发请求/不探测/不占票）。
func (m *levelManager) recordBIntent(key string) {
	if key == "" {
		return
	}
	m.mu.Lock()
	for _, k := range m.bQueue {
		if k == key {
			m.mu.Unlock()
			return
		}
	}
	m.bQueue = append(m.bQueue, key)
	m.mu.Unlock()
}

// bQueueLen 当前待启动 B 意图数量。
func (m *levelManager) bQueueLen() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.bQueue)
}

// bIntentPending 该 key 是否有待启动意图。
func (m *levelManager) bIntentPending(key string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, k := range m.bQueue {
		if k == key {
			return true
		}
	}
	return false
}

// startBRun 登记一个在飞 B run（启动前由调用方确认门禁已开）。
func (m *levelManager) startBRun(key string) {
	m.mu.Lock()
	m.activeB++
	m.mu.Unlock()
}

// finishBRun 注销一个在飞 B run。
func (m *levelManager) finishBRun(key string) {
	m.mu.Lock()
	if m.activeB > 0 {
		m.activeB--
	}
	m.mu.Unlock()
}

// activeBCount 当前在飞 B run 数。
func (m *levelManager) activeBCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.activeB
}

// waitBGate 等待 B 门禁打开（可被 ctx 取消；事件驱动 + 周期兜底，不忙轮询）。
// 门禁关闭时调用方尚未发起任何上游请求/探测/占票。
func (m *levelManager) waitBGate(ctx context.Context) bool {
	if ctx == nil {
		ctx = context.Background()
	}
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	for {
		m.mu.Lock()
		// 周期按当前时间重算（迟滞翻转需要时间推进；事件驱动时立即重算）。
		m.recomputeGateLocked(m.now(), m.gate.ratio, m.hysteresisLocked())
		if m.gate.open {
			m.mu.Unlock()
			return true
		}
		ch := m.notifyCh
		m.mu.Unlock()
		select {
		case <-ctx.Done():
			return false
		case <-ch:
		case <-ticker.C:
		}
	}
}

// registerPreemptHook 登记 B run 的让路回调（phase 1 回收冗余竞速 / phase 2 暂停可选块）。
func (m *levelManager) registerPreemptHook(key string, fn func(phase int) int) func() {
	if key == "" || fn == nil {
		return func() {}
	}
	m.mu.Lock()
	m.preemptHooks[key] = fn
	m.mu.Unlock()
	return func() {
		m.mu.Lock()
		delete(m.preemptHooks, key)
		m.mu.Unlock()
	}
}

// runPreempt 对全部 B run 执行让路（按 phase 顺序；锁外调用回调）。
func (m *levelManager) runPreempt(phase int) int {
	m.mu.Lock()
	hooks := make([]func(int) int, 0, len(m.preemptHooks))
	for _, fn := range m.preemptHooks {
		hooks = append(hooks, fn)
	}
	m.mu.Unlock()
	total := 0
	for _, fn := range hooks {
		if fn != nil {
			total += fn(phase)
		}
	}
	return total
}

// saveResumePoint 保存 B 暂停位点（进程内有界：超过 1024 条时淘汰最旧）。
func (m *levelManager) saveResumePoint(rp resumePoint, ttl time.Duration) {
	if rp.Key == "" {
		return
	}
	if ttl < 0 {
		ttl = 0
	}
	now := m.now()
	if rp.UpdatedAt.IsZero() {
		rp.UpdatedAt = now
	}
	if rp.ExpiresAt.IsZero() {
		rp.ExpiresAt = now.Add(ttl)
	}
	cp := rp
	m.mu.Lock()
	if len(m.resumes) >= 1024 {
		var oldestKey string
		var oldest time.Time
		for k, v := range m.resumes {
			if oldestKey == "" || v.UpdatedAt.Before(oldest) {
				oldestKey, oldest = k, v.UpdatedAt
			}
		}
		if oldestKey != "" {
			delete(m.resumes, oldestKey)
		}
	}
	m.resumes[rp.Key] = &cp
	m.mu.Unlock()
}

// lookupResumePoint 查询 B 暂停位点：返回位点与是否过期（过期时返回 nil, true 并删除）。
func (m *levelManager) lookupResumePoint(key string, now time.Time) (rp *resumePoint, expired bool) {
	if key == "" {
		return nil, false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	cur := m.resumes[key]
	if cur == nil {
		return nil, false
	}
	if !cur.ExpiresAt.IsZero() && now.After(cur.ExpiresAt) {
		delete(m.resumes, key)
		return nil, true
	}
	cp := *cur
	return &cp, false
}

// discardResumePoint 丢弃 B 暂停位点（缓存已落盘/总长变化/来源校验不一致时）。
func (m *levelManager) discardResumePoint(key string) {
	m.mu.Lock()
	delete(m.resumes, key)
	m.mu.Unlock()
}

// resumeCount 当前保存的位点数量。
func (m *levelManager) resumeCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.resumes)
}

// activeACount 当前活跃 A run 数。
func (m *levelManager) activeACount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.activeA)
}
