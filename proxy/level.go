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
	// Total 保存位点时对象总长（跨 run 校验总长是否变化）。
	Total int64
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

// bIntent B 级预取意图（门禁关闭时仅保留意图；门禁打开后由消费者真正启动预取）。
type bIntent struct {
	// key blob 缓存键。
	key string
	// token 意图唯一版本号（clear/expire 只清理匹配 token 的记录，防旧句柄误删刷新后的新意图）。
	token uint64
	// enqueuedAt 入队时间。
	enqueuedAt time.Time
	// expiresAt 意图过期时间（默认 5 分钟；到期清理）。
	expiresAt time.Time
	// start 门禁打开后启动预取的闭包（由提交意图的调用方提供）。
	start func()
	// timer 过期清理定时器。
	timer *time.Timer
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
	// bQueue B 意图队列（保持入队顺序；门禁关闭时仅保留意图，不发请求/不占票）。
	bQueue []string
	// bIntents key -> B 意图（含启动闭包与过期时间）。
	bIntents map[string]*bIntent
	// bIntentSeq 意图唯一版本号分配器。
	bIntentSeq uint64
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
	// notifyCh 状态变化通知（关闭并替换；waitBGate 无忙轮询等待）。
	notifyCh chan struct{}
	// preemptHooks B run 注册的让路回调（phase 1 回收冗余竞速 / phase 2 暂停可选块）。
	preemptHooks map[string]func(phase int) int
	// promoteHooks / stopHooks 按 runID 登记的 B→A 提升/停止回调（A claim 时用于停止旧 B）。
	promoteHooks map[int64]func() bool
	stopHooks    map[int64]func()
	// doneHooks run 结束信号（A claim B 属主时等待旧 B 停止完成，避免双写）。
	doneHooks map[int64]chan struct{}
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
		bIntents:       make(map[string]*bIntent),
		preemptHooks:   make(map[string]func(phase int) int),
		promoteHooks:   make(map[int64]func() bool),
		stopHooks:      make(map[int64]func()),
		doneHooks:      make(map[int64]chan struct{}),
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
//   - 属主为 B、新请求为 A：把归属提升/转移给新 A，并真实停止旧 B run（调用其 stop
//     回调并等待其结束信号/归属释放；旧 B 绝不 finalize/写缓存），promoted=true；
//   - 其他（同级别不同 run / A→B）：拒绝。
func (m *levelManager) claimOwner(key string, level chunkLevel, runID int64) (ok bool, promoted bool) {
	ok, promoted, _, _ = m.claimOwnerWithHooksGen(key, level, runID, false, nil, nil)
	return ok, promoted
}

// claimOwnerWithHooks 在同一临界区完成归属 claim 与 promote/stop/done hooks 注册：
//   - requireGate=true 时同时校验 B 门禁已开（门禁关闭直接拒绝，绝不在临界区外预检后
//     再登记 hook，避免「预检通过→A 抢走→B 仍注册旧 runID 继续写」的双写窗口）；
//   - 属主为 B、新请求为 A 时，旧 B 的 stop/done hooks 与归属转移在同一临界区取出，
//     锁外再执行停止/等待，保证新 A 绝不在旧 B 退出前开始写；
//   - 新请求自己的 hooks 与归属写入同一临界区，A 接管/搭车提升都能看到回调。
func (m *levelManager) claimOwnerWithHooks(key string, level chunkLevel, runID int64,
	requireGate bool, promote func() bool, stop func()) (ok bool, promoted bool, gateClosed bool) {
	ok, promoted, gateClosed, _ = m.claimOwnerWithHooksGen(key, level, runID, requireGate, promote, stop)
	return ok, promoted, gateClosed
}

// claimOwnerWithHooksGen 同 claimOwnerWithHooks，额外返回本次归属生效时的代数 gen
// （供预取预占凭据记录并校验归属未被替换/提升）。
func (m *levelManager) claimOwnerWithHooksGen(key string, level chunkLevel, runID int64,
	requireGate bool, promote func() bool, stop func()) (ok bool, promoted bool, gateClosed bool, gen int64) {
	if key == "" || level == levelNone {
		return true, false, false, 0
	}
	var stopOld func()
	var done chan struct{}
	m.mu.Lock()
	now := m.now()
	if requireGate && !m.gate.open {
		m.mu.Unlock()
		return false, false, true, 0
	}
	if cur := m.owners[key]; cur != nil {
		if cur.runID == runID {
			if cur.level == levelB && level == levelA {
				cur.level = levelA
				cur.gen++
				cur.updatedAt = now
				gen = cur.gen
				m.installOwnerHooksLocked(runID, promote, stop)
				m.mu.Unlock()
				return true, true, false, gen
			}
			gen = cur.gen
			m.installOwnerHooksLocked(runID, promote, stop)
			m.mu.Unlock()
			return true, false, false, gen
		}
		if cur.level == levelA && level == levelB {
			m.mu.Unlock()
			return false, false, false, 0
		}
		if cur.level == levelB && level == levelA {
			oldRunID := cur.runID
			stopOld = m.stopHooks[oldRunID]
			done = m.doneHooks[oldRunID]
			cur.level = levelA
			cur.runID = runID
			cur.gen++
			cur.updatedAt = now
			gen = cur.gen
			m.installOwnerHooksLocked(runID, promote, stop)
			m.mu.Unlock()
			if stopOld != nil {
				stopOld()
			}
			if done != nil {
				// 等待旧 B run 真正退出（归属释放/hooks 注销后 done 才关闭）：预取 B 的归属
				// 持有到 finalize 结束之后，A 必须等其结束再写，保证同一 blob 单一归属、
				// 绝不与旧 B 的 finalize 并发双写。旧 B 已被 stop 停止且连接/限速已取消，
				// 收尾不会无限阻塞。
				<-done
			}
			return true, true, false, gen
		}
		m.mu.Unlock()
		return false, false, false, 0
	}
	m.owners[key] = &levelOwner{key: key, level: level, runID: runID, gen: 1, updatedAt: now}
	m.installOwnerHooksLocked(runID, promote, stop)
	m.mu.Unlock()
	return true, false, false, 1
}

// attachBOwnerHooks 预占 B 归属后，在 levelManager 同一临界区内校验 owner 绑定
// （runID/level/gen）与 B 门禁并登记 promote/stop/done hooks，返回：
//   - ok=false：owner 已不存在或 runID 已变化（被 A 接管/已释放）→ 调用方必须让路；
//   - promoted=true：owner 仍是同一 runID 但已被搭车提升为 A（promoteToA 在 hook 注册前
//     到达）→ 调用方须把数据面升级为 A（补上那次未命中 hook 的提升）；
//   - gateClosed=true：owner 仍是 B 但 B 门禁已关闭 → 正常让路跳过。
//
// 注册后调用方还会再校验 owner 快照（runID/gen/level）与门禁；即使校验后 A 立即抢走，
// 已登记的 stop/done hooks 也会真实停止/等待旧 B，绝无双写窗口。
func (m *levelManager) attachBOwnerHooks(key string, runID int64, promote func() bool, stop func()) (ok bool, promoted bool, gateClosed bool, gen int64) {
	if key == "" || runID == 0 {
		return true, false, false, 0
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	cur := m.owners[key]
	if cur == nil || cur.runID != runID {
		return false, false, false, 0
	}
	gen = cur.gen
	if cur.level == levelA {
		m.installOwnerHooksLocked(runID, promote, stop)
		return true, true, false, gen
	}
	if cur.level != levelB {
		return false, false, false, 0
	}
	if !m.gate.open {
		return true, false, true, gen
	}
	m.installOwnerHooksLocked(runID, promote, stop)
	return true, false, false, gen
}

// installOwnerHooksLocked 持锁登记 run 的 promote/stop/done hooks（幂等）。
func (m *levelManager) installOwnerHooksLocked(runID int64, promote func() bool, stop func()) {
	if runID == 0 {
		return
	}
	if promote != nil {
		m.promoteHooks[runID] = promote
	}
	if stop != nil {
		m.stopHooks[runID] = stop
		if _, ok := m.doneHooks[runID]; !ok {
			m.doneHooks[runID] = make(chan struct{})
		}
	}
}

// releaseOwner 释放归属（仅属主本人释放有效）；同时清理该 run 的 hook/结束信号。
func (m *levelManager) releaseOwner(key string, runID int64) {
	if key == "" && runID == 0 {
		return
	}
	m.mu.Lock()
	if cur := m.owners[key]; cur != nil && cur.runID == runID {
		delete(m.owners, key)
	}
	delete(m.promoteHooks, runID)
	delete(m.stopHooks, runID)
	if ch, ok := m.doneHooks[runID]; ok {
		close(ch)
		delete(m.doneHooks, runID)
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

// registerOwnerHooks 按 runID 登记 B/A 运行的提升与停止回调（幂等；结束用 releaseOwner
// 或 unregisterOwnerHooks 清理，绝不泄漏）。
func (m *levelManager) registerOwnerHooks(runID int64, key string, promote func() bool, stop func()) {
	if runID == 0 {
		return
	}
	m.mu.Lock()
	m.installOwnerHooksLocked(runID, promote, stop)
	m.mu.Unlock()
}

// unregisterOwnerHooks 注销 run 的回调并关闭其结束信号（幂等）。
func (m *levelManager) unregisterOwnerHooks(runID int64) {
	if runID == 0 {
		return
	}
	m.mu.Lock()
	delete(m.promoteHooks, runID)
	delete(m.stopHooks, runID)
	if ch, ok := m.doneHooks[runID]; ok {
		close(ch)
		delete(m.doneHooks, runID)
	}
	m.mu.Unlock()
}

// promoteToA 客户端搭车预取流时把该 blob 提升为 A（单一归属；幂等）：更新 owner 等级并
// 调用该 B run 登记的真实数据面提升回调（改 A 票/注销抢占回调/登记 activeA 等）。
func (m *levelManager) promoteToA(key string) bool {
	if key == "" {
		return false
	}
	m.mu.Lock()
	cur := m.owners[key]
	if cur == nil {
		m.mu.Unlock()
		return false
	}
	changed := false
	if cur.level != levelA {
		cur.level = levelA
		cur.gen++
		cur.updatedAt = m.now()
		changed = true
	}
	hook := m.promoteHooks[cur.runID]
	if changed {
		m.broadcastLocked()
	}
	m.mu.Unlock()
	if hook != nil {
		if ok := hook(); ok {
			changed = true
		}
	}
	if changed {
		m.dispatchBIntents()
	}
	return changed
}

// isPromotedA 该 blob 是否被客户端搭车提升为 A（由 owner 状态推导，不再维护独立 map，
// 避免归属释放/结束后残留过期条目）。
func (m *levelManager) isPromotedA(key string) bool {
	return m.ownerLevel(key) == levelA
}

// registerARun 登记一个活跃 A run（返回 runID 与是否首个 A 目标——首片快速路径只适用
// 活跃 A 集合从空变非空后的第一个 A；activeA 归零后复位）。
func (m *levelManager) registerARun(key string, shardTotal int) (runID int64, isFirst bool) {
	return m.registerARunMode(key, shardTotal, true)
}

// registerARunNoFirst 登记一个活跃 A run 但不消耗「首个 A 首片快速路径」资格：
// 用于 B 搭车提升/预取预占提升的 A（该 run 强制不走首片特殊路径），保证同一活跃周期内
// 第一个真正客户端 A 仍能拿到首片快速路径 + 256KB 闸门资格。
func (m *levelManager) registerARunNoFirst(key string, shardTotal int) (runID int64) {
	runID, _ = m.registerARunMode(key, shardTotal, false)
	return runID
}

// registerARunMode 登记活跃 A run；allowFirst=false 时只登记不消费首片资格。
func (m *levelManager) registerARunMode(key string, shardTotal int, allowFirst bool) (runID int64, isFirst bool) {
	m.mu.Lock()
	wasEmpty := len(m.activeA) == 0
	m.nextRunID++
	runID = m.nextRunID
	m.activeA[runID] = &aRunStat{key: key, shardTotal: shardTotal, downloadable: true}
	if wasEmpty {
		m.firstAFast = true
		m.firstAFastClaimed = false
	}
	if allowFirst && m.firstAFast && !m.firstAFastClaimed {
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
	m.broadcastLocked()
	m.mu.Unlock()
	m.dispatchBIntents()
}

// hysteresisLocked 当前迟滞时长（显式 0 必须保持 0s；默认 2s 在 newLevelManager 初始化）。
func (m *levelManager) hysteresisLocked() time.Duration {
	if m.gateHysteresis < 0 {
		return 0
	}
	return m.gateHysteresis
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
	m.setGateConfigLocked(ratio, hysteresis)
	m.recomputeGateLocked(now, ratio, hysteresis)
	m.broadcastLocked()
	snap := m.gateCopyLocked()
	m.mu.Unlock()
	m.dispatchBIntents()
	return snap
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

// refreshBGateNow 按当前时钟重算门禁并返回是否打开（B 恢复续拉前必须调用，避免用过期
// 门禁状态判断；门禁因此打开时同时消费意图队列）。
func (m *levelManager) refreshBGateNow() bool {
	m.mu.Lock()
	m.recomputeGateLocked(m.now(), m.gate.ratio, m.hysteresisLocked())
	open := m.gate.open
	m.broadcastLocked()
	m.mu.Unlock()
	m.dispatchBIntents()
	return open
}

// recordBIntent 记录一个 B 级预取意图（无启动闭包；兼容旧调用，真实启动由
// recordBIntentStart 提供）。门禁关闭时仅保留意图，不发请求/不探测/不占票。
func (m *levelManager) recordBIntent(key string) uint64 {
	return m.recordBIntentStart(key, prefetchTaskTimeout, nil)
}

// recordBIntentStart 记录一个带启动闭包的 B 意图（含 5 分钟过期清理）：
//   - 门禁已打开：立即移出队列并异步执行 start（消费者）；
//   - 门禁关闭：保留在 bQueue/bIntents，门禁打开时自动 dispatch 启动；
//   - 过期/取消/完成：clearBIntent 或定时器清理，绝不残留死意图。
func (m *levelManager) recordBIntentStart(key string, ttl time.Duration, start func()) uint64 {
	if key == "" {
		return 0
	}
	if ttl <= 0 {
		ttl = prefetchTaskTimeout
	}
	now := m.now()
	m.mu.Lock()
	m.bIntentSeq++
	token := m.bIntentSeq
	if existing := m.bIntents[key]; existing != nil {
		// 同 key 意图去重：保留已注册的新启动闭包（若有），刷新过期时间并分配新 token，
		// 旧持有者的 clear/旧 timer 的 expire 因 token 不匹配而不会误删新意图。
		if start != nil {
			existing.start = start
		}
		existing.token = token
		existing.expiresAt = now.Add(ttl)
		if existing.timer != nil {
			existing.timer.Stop()
		}
		existing.timer = time.AfterFunc(ttl, func() { m.expireBIntent(key, token) })
		open := m.gate.open
		m.mu.Unlock()
		if open {
			m.dispatchBIntents()
		}
		return token
	}
	it := &bIntent{key: key, token: token, enqueuedAt: now, expiresAt: now.Add(ttl), start: start}
	it.timer = time.AfterFunc(ttl, func() { m.expireBIntent(key, token) })
	m.bIntents[key] = it
	m.bQueue = append(m.bQueue, key)
	open := m.gate.open
	m.mu.Unlock()
	if open {
		m.dispatchBIntents()
	}
	return token
}

// expireBIntent 意图过期清理（定时器/测试推进时钟用）：只删除 token 匹配的记录，
// 防止旧 timer 误删同 key 刷新后的新意图。
func (m *levelManager) expireBIntent(key string, token uint64) {
	m.mu.Lock()
	if it := m.bIntents[key]; it != nil && it.token == token {
		if it.timer != nil {
			it.timer.Stop()
		}
		delete(m.bIntents, key)
		for i, k := range m.bQueue {
			if k == key {
				m.bQueue = append(m.bQueue[:i], m.bQueue[i+1:]...)
				break
			}
		}
	}
	m.mu.Unlock()
}

// purgeExpiredBIntents 清理已过期意图（按 m.now 判定；测试可用注入时钟驱动）。
func (m *levelManager) purgeExpiredBIntents() int {
	if m == nil {
		return 0
	}
	m.mu.Lock()
	now := m.now()
	removed := 0
	kept := m.bQueue[:0]
	for _, key := range m.bQueue {
		it := m.bIntents[key]
		if it == nil {
			continue
		}
		if !it.expiresAt.IsZero() && !now.Before(it.expiresAt) {
			if it.timer != nil {
				it.timer.Stop()
			}
			delete(m.bIntents, key)
			removed++
			continue
		}
		kept = append(kept, key)
	}
	m.bQueue = kept
	m.mu.Unlock()
	return removed
}

// dispatchBIntents 消费 B 意图队列：门禁打开时取出全部意图并在锁外异步启动预取。
func (m *levelManager) dispatchBIntents() {
	if m == nil {
		return
	}
	m.purgeExpiredBIntents()
	m.mu.Lock()
	if !m.gate.open {
		m.mu.Unlock()
		return
	}
	now := m.now()
	var starts []func()
	for _, key := range m.bQueue {
		it := m.bIntents[key]
		if it == nil {
			continue
		}
		if !it.expiresAt.IsZero() && !now.Before(it.expiresAt) {
			if it.timer != nil {
				it.timer.Stop()
			}
			delete(m.bIntents, key)
			continue
		}
		if it.start != nil {
			starts = append(starts, it.start)
		}
		if it.timer != nil {
			it.timer.Stop()
		}
		delete(m.bIntents, key)
	}
	m.bQueue = m.bQueue[:0]
	m.mu.Unlock()
	for _, fn := range starts {
		go fn()
	}
}

// clearBIntent 按自身 token 清理一个 B 意图（启动/取消/完成/超时都调用；幂等）：
// token 不匹配说明同 key 已被新意图刷新，绝不能误删新意图。
func (m *levelManager) clearBIntent(key string, token uint64) {
	if key == "" {
		return
	}
	m.mu.Lock()
	if it := m.bIntents[key]; it != nil && it.token == token {
		if it.timer != nil {
			it.timer.Stop()
		}
		delete(m.bIntents, key)
		for i, k := range m.bQueue {
			if k == key {
				m.bQueue = append(m.bQueue[:i], m.bQueue[i+1:]...)
				break
			}
		}
	}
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
	_, ok := m.bIntents[key]
	return ok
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
		m.purgeExpiredBIntents()
		m.mu.Lock()
		// 周期按当前时间重算（迟滞翻转需要时间推进；事件驱动时立即重算）。
		m.recomputeGateLocked(m.now(), m.gate.ratio, m.hysteresisLocked())
		if m.gate.open {
			m.mu.Unlock()
			m.dispatchBIntents()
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
