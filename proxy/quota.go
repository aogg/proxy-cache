// quota.go —— 进程级「在飞分片账本」（手工记录「最大并发下载中的片数 ≤40，支持 env
// 配置」；A/B 分层统一账本：A+B+竞速+尾竞速共享同一本账）。
//
// 语义：
//   - 票粒 = 1 条真正占着上游 socket 的读流（lane / 分片竞速路 / 尾竞速副本 / B lane /
//     B 竞速路）；竞速备源与落败路同样占票（否则账面 40、实际 80）；
//   - max 默认 40（chunked-download-max-inflight / env），0 = 只记账不限制；
//   - A 级（客户端）：优先，可占满 max；遇到额度耗尽且确有 B 在飞时先触发抢占回调
//     （回收 B 冗余竞速/暂停 B 可选块），短暂等待后仍无票则少开一路，绝不阻塞合并游标；
//   - B 级（预取）：只能用「非 A 保底剩余」：usedB+1 <= bMax 且 used+1 <= max-aFloor；
//   - 状态用互斥锁保护（同一临界区更新 used/usedA/usedB，避免分开 CAS 的统计偏移与
//     超卖窗口），同时保留原子镜像字段供锁外观测/旧测试读取；
//   - release 幂等：新路径用 ticket 释放（重复释放不扣别人票）；旧接口夹到 0 永不为负。
//
// 锁顺序（高→低，禁止反向）：ratelimit（无锁等待）→ levelManager.mu → quota.mu →
// run.mu → ws.mu。抢占回调**不持账本锁**执行，避免与 run.mu 形成锁序反转。

package proxy

import (
	"sync"
	"sync/atomic"
	"time"
)

// quotaKind 账本票的类型：A = 客户端正在等，B = 预取后台。
type quotaKind int

const (
	// quotaKindA 客户端可见路径（A 级目标）。
	quotaKindA quotaKind = iota
	// quotaKindB 预取路径（B 级目标）。
	quotaKindB
)

// 账本缺省值（与手工记录 / 规划一致；env 可覆盖）。
const (
	// defaultChunkMaxInflight 进程级在飞上限缺省值：40。
	defaultChunkMaxInflight = 40
	// defaultChunkBMax B 级可用上限缺省值：24（= 40 - A 保底 16）。
	defaultChunkBMax = 24
	// defaultChunkAFloor A 级保底额度缺省值：16（B 不得占用）。
	defaultChunkAFloor = 16
	// defaultAPreemptWait A 级缺票时等待 B 释放的短暂上限（不阻塞客户端合并游标）。
	defaultAPreemptWait = 300 * time.Millisecond
)

// quotaSnapshot 账本快照（日志/面板用）。
type quotaSnapshot struct {
	// used 当前总在飞票数。
	used int64
	// usedA / usedB 分别按类型统计的在飞票数。
	usedA, usedB int64
	// max 在飞上限（0 = 只记账不限制）。
	max int64
	// bMax B 级可用上限。
	bMax int64
	// aFloor A 级保底额度。
	aFloor int64
	// peak 历史峰值（进程内）。
	peak int64
	// preemptions A 遇到额度耗尽且确有 B 在飞时的抢占触发次数。
	preemptions int64
	// waits A 等待 B 释放票的等待次数。
	waits int64
	// pausedB 因 A 抢占而暂停的 B 路/次数。
	pausedB int64
}

// quotaTicket 一张账本票：带幂等释放标记（重复 release 不扣别人票）。
type quotaTicket struct {
	ledger   *quotaLedger
	kind     quotaKind
	released atomic.Bool
}

// release 归还该票（幂等：只有第一次生效）。
func (t *quotaTicket) release() {
	if t == nil || t.ledger == nil {
		return
	}
	if !t.released.CompareAndSwap(false, true) {
		return
	}
	t.ledger.releaseOne(t.kind)
}

// quotaLedger 进程级在飞账本（互斥锁保护状态；原子字段为锁外只读镜像）。
type quotaLedger struct {
	mu     sync.Mutex
	max    atomic.Int64
	bMax   atomic.Int64
	aFloor atomic.Int64
	// 原子镜像（锁内更新；供快照/旧测试直接读）
	used        atomic.Int64
	usedA       atomic.Int64
	usedB       atomic.Int64
	peak        atomic.Int64
	preemptions atomic.Int64
	waits       atomic.Int64
	pausedB     atomic.Int64
	// notifyCh 释放/配置变化时关闭并替换，唤醒等待中的 A（不持锁等待）。
	notifyCh chan struct{}
	// preemptNext / preemptors B 侧让路回调（稳定 ID map：B run 乱序结束/注销只删自己的
	// 回调，绝不按切片下标误删别人，也不会留下已结束 run 的死回调泄漏）。
	preemptNext int64
	preemptors  map[int64]func() int
	// preemptFlag = 异步抢占触发防重入（避免每个 A 申请都重复回调 B）。
	preemptFlag atomic.Bool
}

// newQuotaLedger 创建账本（max <= 0 = 只记账不限制）。
func newQuotaLedger(max int) *quotaLedger {
	l := &quotaLedger{notifyCh: make(chan struct{}), preemptors: make(map[int64]func() int)}
	l.max.Store(int64(max))
	l.bMax.Store(defaultChunkBMax)
	l.aFloor.Store(defaultChunkAFloor)
	return l
}

// chunkQuota 进程级单例：全部 run / 竞速 / 尾竞速 / B 的票都记在这一本账上。
var chunkQuota = newQuotaLedger(defaultChunkMaxInflight)

// ConfigureChunkQuota 设置进程级在飞上限（启动时按生效配置调用一次）：
// 0 = 只记账不限制；负数按 0（不限制）处理。
func ConfigureChunkQuota(max int) {
	if max < 0 {
		max = 0
	}
	chunkQuota.mu.Lock()
	chunkQuota.max.Store(int64(max))
	chunkQuota.broadcastLocked()
	chunkQuota.mu.Unlock()
}

// ConfigureChunkQuotaLimits 设置账本三项上限：总上限、A 保底、B 上限（启动时调用）。
func ConfigureChunkQuotaLimits(max, aFloor, bMax int) {
	if max < 0 {
		max = 0
	}
	if aFloor < 0 {
		aFloor = 0
	}
	if bMax < 0 {
		bMax = 0
	}
	chunkQuota.mu.Lock()
	chunkQuota.max.Store(int64(max))
	chunkQuota.aFloor.Store(int64(aFloor))
	chunkQuota.bMax.Store(int64(bMax))
	chunkQuota.broadcastLocked()
	chunkQuota.mu.Unlock()
}

// ChunkQuotaSnapshot 返回账本快照（供日志/面板/外部观测）。
func ChunkQuotaSnapshot() quotaSnapshot { return chunkQuota.snapshot() }

// snapshot 账本快照（锁内一致性拷贝）。
func (l *quotaLedger) snapshot() quotaSnapshot {
	if l == nil {
		return quotaSnapshot{}
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return quotaSnapshot{
		used:        l.used.Load(),
		usedA:       l.usedA.Load(),
		usedB:       l.usedB.Load(),
		max:         l.max.Load(),
		bMax:        l.bMax.Load(),
		aFloor:      l.aFloor.Load(),
		peak:        l.peak.Load(),
		preemptions: l.preemptions.Load(),
		waits:       l.waits.Load(),
		pausedB:     l.pausedB.Load(),
	}
}

// chunkQuotaReset 仅单测用：清零在飞计数与历史统计（不改变 max 等上限）。
func chunkQuotaReset() {
	chunkQuota.mu.Lock()
	defer chunkQuota.mu.Unlock()
	chunkQuota.used.Store(0)
	chunkQuota.usedA.Store(0)
	chunkQuota.usedB.Store(0)
	chunkQuota.peak.Store(0)
	chunkQuota.preemptions.Store(0)
	chunkQuota.waits.Store(0)
	chunkQuota.pausedB.Store(0)
	chunkQuota.broadcastLocked()
}

// broadcastLocked 唤醒所有等待方（必须持锁调用）。
func (l *quotaLedger) broadcastLocked() {
	if l.notifyCh != nil {
		close(l.notifyCh)
	}
	l.notifyCh = make(chan struct{})
}

// snapshotWaitCh 返回当前等待通知 channel（锁内调用）。
func (l *quotaLedger) snapshotWaitCh() chan struct{} {
	l.mu.Lock()
	ch := l.notifyCh
	l.mu.Unlock()
	return ch
}

// hasRoom 是否还有一张空票（max <= 0 = 不限制，恒为 true）。
func (l *quotaLedger) hasRoom() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.canAcquireLocked(quotaKindA) || l.canAcquireLocked(quotaKindB)
}

// hasRoomFor 指定等级是否有余票。
func (l *quotaLedger) hasRoomFor(kind quotaKind) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.canAcquireLocked(kind)
}

// canAcquireLocked 当前状态是否允许 kind 拿一张票（锁内）。
func (l *quotaLedger) canAcquireLocked(kind quotaKind) bool {
	max := l.max.Load()
	used := l.used.Load()
	if max <= 0 {
		return true
	}
	if kind == quotaKindB {
		if l.usedB.Load()+1 > l.bMax.Load() {
			return false
		}
		// B 只能用「非 A 保底剩余」：A+B 总票数不得超过 max-aFloor（A 保底额度不被 B
		// 侵占，A 自己可继续用到 max），并受总上限 max 约束，绝不超卖。
		if used+1 > max-l.aFloor.Load() {
			return false
		}
		return used < max
	}
	return used < max
}

// tryAcquireLocked 在锁内尝试拿一张票（成功时更新计数镜像与峰值）。
func (l *quotaLedger) tryAcquireLocked(kind quotaKind) bool {
	if !l.canAcquireLocked(kind) {
		return false
	}
	used := l.used.Add(1)
	if kind == quotaKindB {
		l.usedB.Add(1)
	} else {
		l.usedA.Add(1)
	}
	l.notePeakLocked(used)
	return true
}

// notePeakLocked 更新峰值（锁内）。
func (l *quotaLedger) notePeakLocked(cur int64) {
	for {
		old := l.peak.Load()
		if cur <= old || l.peak.CompareAndSwap(old, cur) {
			return
		}
	}
}

// notePeak 更新峰值（兼容旧调用，自行加锁）。
func (l *quotaLedger) notePeak() {
	l.mu.Lock()
	l.notePeakLocked(l.used.Load())
	l.mu.Unlock()
}

// acquireQuota 申请一张票（旧接口，不阻塞、不执行真实抢占）：
//   - max <= 0：直接占用并返回 true（只记账）；
//   - A：used < max 即成功；额度耗尽且确有 B 在飞时记一次抢占候选后返回 false；
//   - B：除总上限外还受 bMax 与 aFloor 约束。
func (l *quotaLedger) acquireQuota(kind quotaKind) bool {
	l.mu.Lock()
	if l.tryAcquireLocked(kind) {
		l.mu.Unlock()
		return true
	}
	// 额度耗尽且确有 B 在飞：旧接口只记一次抢占候选（不实际抢占）。
	if kind == quotaKindA && l.max.Load() > 0 && l.usedB.Load() > 0 {
		l.preemptions.Add(1)
	}
	l.mu.Unlock()
	return false
}

// acquireQuotaTicket 申请一张带幂等释放的票（不阻塞）。
func (l *quotaLedger) acquireQuotaTicket(kind quotaKind) (*quotaTicket, bool) {
	l.mu.Lock()
	ok := l.tryAcquireLocked(kind)
	l.mu.Unlock()
	if !ok {
		return nil, false
	}
	return &quotaTicket{ledger: l, kind: kind}, true
}

// registerPreemptor 注册 B 侧让路回调（返回稳定 ID 注销函数）。回调返回本次回收的票数
// （观测）。注销按 ID 精确删除：B run 乱序结束不会误删其他 run 的回调，也不会泄漏死回调。
func (l *quotaLedger) registerPreemptor(fn func() int) func() {
	if l == nil || fn == nil {
		return func() {}
	}
	l.mu.Lock()
	if l.preemptors == nil {
		l.preemptors = make(map[int64]func() int)
	}
	l.preemptNext++
	id := l.preemptNext
	l.preemptors[id] = fn
	l.mu.Unlock()
	return func() {
		l.mu.Lock()
		delete(l.preemptors, id)
		l.mu.Unlock()
	}
}

// reclaimForALocked 收集抢占回调快照（锁内），释放锁后由调用方执行。
func (l *quotaLedger) snapshotPreemptors() []func() int {
	l.mu.Lock()
	out := make([]func() int, 0, len(l.preemptors))
	for _, fn := range l.preemptors {
		if fn != nil {
			out = append(out, fn)
		}
	}
	l.mu.Unlock()
	return out
}

// preemptorCount 当前登记的回调数量（测试观测；锁内读取）。
func (l *quotaLedger) preemptorCount() int {
	if l == nil {
		return 0
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.preemptors)
}

// waitRoomForA 在锁外等待 A 出现余票（或超时），用于 A 抢占 B 阶段 1 取消冗余竞速后
// 给票短暂归还窗口（不持任何 run/账本锁）。
func (l *quotaLedger) waitRoomForA(wait time.Duration) bool {
	if l == nil {
		return true
	}
	if wait <= 0 {
		wait = defaultAPreemptWait
	}
	deadline := time.Now().Add(wait)
	for {
		if l.hasRoomFor(quotaKindA) {
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
		ch := l.snapshotWaitCh()
		timer := time.NewTimer(10 * time.Millisecond)
		select {
		case <-ch:
		case <-timer.C:
		}
		timer.Stop()
	}
}

// acquireQuotaPreempt 为 A 级申请票：额度耗尽且 B 在飞时先回收 B 冗余竞速/暂停 B，
// 短暂等待后仍无票返回 false（绝不长时间阻塞合并游标）。B 级直接尝试剩余额度。
// 注意：本方法不得在持有 run.mu 时调用（抢占回调会进入 B run 的锁）。
func (l *quotaLedger) acquireQuotaPreempt(kind quotaKind, wait time.Duration) (*quotaTicket, bool) {
	l.mu.Lock()
	if ok := l.tryAcquireLocked(kind); ok {
		l.mu.Unlock()
		return &quotaTicket{ledger: l, kind: kind}, true
	}
	needPreempt := kind == quotaKindA && l.max.Load() > 0 && l.usedB.Load() > 0
	if needPreempt {
		l.preemptions.Add(1)
	}
	l.mu.Unlock()
	if !needPreempt {
		return nil, false
	}
	if wait <= 0 {
		wait = defaultAPreemptWait
	}
	// 锁外执行抢占回调（回收 B 冗余竞速/暂停 B 可选块）。回调内部不能再取账本锁等待。
	for _, fn := range l.snapshotPreemptors() {
		if fn != nil {
			fn()
		}
	}
	deadline := time.Now().Add(wait)
	l.mu.Lock()
	l.waits.Add(1)
	for {
		if l.tryAcquireLocked(kind) {
			l.mu.Unlock()
			return &quotaTicket{ledger: l, kind: kind}, true
		}
		if time.Now().After(deadline) {
			l.mu.Unlock()
			return nil, false
		}
		ch := l.notifyCh
		l.mu.Unlock()
		timer := time.NewTimer(10 * time.Millisecond)
		select {
		case <-ch:
		case <-timer.C:
		}
		timer.Stop()
		l.mu.Lock()
	}
}

// requestPreemptForA 异步触发 B 让路（用于持 run.mu 的申请路径，避免锁序反转/死锁）：
// 先记一次抢占并启动 goroutine 执行回调（回收 B 冗余竞速/暂停 B），A 本轮拿不到票就
// 少开一路，下一周期重试即获得释放后的票。返回是否本次触发了新抢占。
func (l *quotaLedger) requestPreemptForA() bool {
	if l == nil {
		return false
	}
	l.mu.Lock()
	if l.max.Load() <= 0 || l.usedB.Load() <= 0 {
		l.mu.Unlock()
		return false
	}
	if !l.preemptFlag.CompareAndSwap(false, true) {
		l.mu.Unlock()
		return false
	}
	l.preemptions.Add(1)
	l.waits.Add(1)
	preemptors := make([]func() int, 0, len(l.preemptors))
	for _, fn := range l.preemptors {
		if fn != nil {
			preemptors = append(preemptors, fn)
		}
	}
	l.mu.Unlock()
	go func() {
		defer l.preemptFlag.Store(false)
		for _, fn := range preemptors {
			if fn != nil {
				fn()
			}
		}
	}()
	return true
}

// releaseOne 归还一张票（锁内更新镜像；调用方保证未被重复释放）。
func (l *quotaLedger) releaseOne(kind quotaKind) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.used.Load() <= 0 {
		return
	}
	l.used.Add(-1)
	counter := &l.usedA
	if kind == quotaKindB {
		counter = &l.usedB
	}
	if counter.Load() > 0 {
		counter.Add(-1)
	}
	l.broadcastLocked()
}

// releaseQuota 归还一张票（旧接口）：幂等（夹到 0，永不为负）。
func (l *quotaLedger) releaseQuota(kind quotaKind) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.used.Load() <= 0 {
		return
	}
	l.used.Add(-1)
	counter := &l.usedA
	if kind == quotaKindB {
		counter = &l.usedB
	}
	if counter.Load() > 0 {
		counter.Add(-1)
	}
	l.broadcastLocked()
}

// notePausedB 记录因 A 抢占而暂停的 B 路数（观测）。
func (l *quotaLedger) notePausedB(n int64) {
	if l == nil || n <= 0 {
		return
	}
	l.pausedB.Add(n)
}
