// chunkws.go —— 真分片下载 work-stealing 新调度模式（默认关闭，配置
// chunked-download-work-stealing 开启后生效）。
//
// 本文件只承载与既有调度器解耦的「可测试部分」：
//   - 块计划 planWorkStealingBlocks：按 block-size（默认 512KB）把剩余区间切块，
//     首尾相接、互不重叠、正好铺满（区间完整性红线与旧分片计划一致）；
//   - 每 worker 本地窗口队列 + 空闲 worker 窃取的 wsScheduler：所有领取/窃取都在
//     同一把锁下完成，任务一旦被取走即从本地队列/全局队列移除，绝不重复领取；
//   - 内存稀疏块状态 wsSparseState：按块位图记录「已校验通过」的块，支持乱序完成、
//     按块清除/重下；当前不写入 .part/PartMeta（现有半截续传格式是前缀续传 + 源/长度/
//     摘要来源校验，与块位图语义不兼容，强写会毒化现有续传；边界见 README）。
//
// 与 Rust down 0.1.4 / down 0.2.x 的对应关系（提炼落地，不照搬全部机制）：
//   - down 0.1.4 的 512KB 分片 + ChunkLi 队列 + 6s 重试超时；
//   - down 0.2.x 的本地窗口/任务窃取、1MiB 物理校验块、尾部竞速、稀疏块位图、
//     后台校验线程池与失败换源。proxy-cache 只有整文件 sha256、通常没有可信的每块
//     摘要，因此校验池通过可插拔 VerifyFunc / BlockDigestProvider 做块级校验；无可信
//     块摘要时只做长度/偏移/结构/副本一致性检查，最终仍由写缓存前整文件 sha256+长度
//     强校验兜底（绝不伪造「块级哈希校验」）。

package proxy

import (
	"sync"
	"time"

	"proxy-cache/config"
)

const (
	// chunkWSPrefetchWindow 每 worker 本地预取窗口（块数）：未领取块才放进本地队列，
	// 不分配缓冲；窗口越大窃取机会越多，但局部等待风险也越大。取 2 与 down 0.2.x
	// 的本地窗口同量级。
	chunkWSPrefetchWindow = 2
	// chunkWSBufferSlotCap 每 run 全局缓冲槽上限的硬上限（默认 maxLanes+2，封顶 64）：
	// 防止慢游标时完成/校验中/待交付块把整个对象留在内存里。
	chunkWSBufferSlotCap = 64
)

// chunkWSBufferSlotLimit 计算本 run 的全局缓冲槽上限：默认 maxLanes+2，硬上限 64，
// 至少 2（1 个游标保留槽 + 至少 1 个普通块槽）。
func chunkWSBufferSlotLimit(maxLanes int) int {
	limit := maxLanes + 2
	if limit < 2 {
		limit = 2
	}
	if limit > chunkWSBufferSlotCap {
		limit = chunkWSBufferSlotCap
	}
	return limit
}

// taskIsCursorLocked 该任务是否持有合并游标当前期望偏移（run.mu 下调用）。
func (run *chunkDownloadRun) taskIsCursorLocked(task *chunkTask) bool {
	if run == nil || task == nil || run.completedLocked() {
		return false
	}
	return run.taskAtLocked(run.next) == task
}

// acquireWSBufferSlot 读块前申请本 run 的全局缓冲槽（run.mu 下等待，可被终止唤醒）：
//   - 普通块最多占 limit-1 个槽；
//   - 游标块保留最后一个槽（limit），即使普通块占满 limit-1 也能立即拿到，避免慢游标
//     与全局槽上限互相等待的死锁；
//   - 已持槽幂等返回 true；终止/作废返回 false。
func (run *chunkDownloadRun) acquireWSBufferSlot(task *chunkTask) bool {
	if run == nil || !run.wsMode || task == nil {
		return true
	}
	run.mu.Lock()
	defer run.mu.Unlock()
	for {
		if run.aborted || run.fatalErr != nil || task.abandoned || task.state == chunkTaskFailed {
			return false
		}
		if task.wsSlot {
			return true
		}
		limit := run.wsBufLimit
		if limit <= 0 {
			limit = chunkWSBufferSlotLimit(run.desired)
		}
		used := run.wsBufUsed
		cursor := run.taskIsCursorLocked(task)
		allowed := used < limit
		if !cursor && used >= limit-1 {
			allowed = false
		}
		if allowed {
			run.wsBufUsed++
			task.wsSlot = true
			return true
		}
		run.cond.Wait()
	}
}

// releaseWSBufferSlotLocked 归还该块持有的缓冲槽（幂等；run.mu 下调用）。
func (run *chunkDownloadRun) releaseWSBufferSlotLocked(task *chunkTask) {
	if run == nil || task == nil || !task.wsSlot {
		return
	}
	task.wsSlot = false
	if run.wsBufUsed > 0 {
		run.wsBufUsed--
	}
	if run.cond != nil {
		run.cond.Broadcast()
	}
}

// planWorkStealingBlocks 把闭区间 [start,end] 按 blockSize 均匀切块（纯函数）：
//   - 首尾相接、互不重叠、正好铺满 [start,end]（区间完整性红线）；
//   - 末块吸收不足 blockSize 的尾巴（允许小于 blockSize，便于尾块竞速/校验）；
//   - blockSize <= 0 按默认 512KB；结果钳制到 [64KB, 100MB]；
//   - end < start 返回 nil。
func planWorkStealingBlocks(start, end, blockSize int64) []chunkRange {
	if end < start {
		return nil
	}
	if blockSize <= 0 {
		blockSize = config.DefaultChunkedDownloadBlockSize
	}
	if blockSize < config.ChunkedDownloadBlockSizeMin {
		blockSize = config.ChunkedDownloadBlockSizeMin
	}
	if blockSize > config.ChunkedDownloadBlockSizeMax {
		blockSize = config.ChunkedDownloadBlockSizeMax
	}
	total := end - start + 1
	n := int((total + blockSize - 1) / blockSize)
	if n < 1 {
		n = 1
	}
	out := make([]chunkRange, 0, n)
	cur := start
	for cur <= end {
		last := cur + blockSize - 1
		if last > end {
			last = end
		}
		out = append(out, chunkRange{start: cur, end: last})
		cur = last + 1
	}
	return out
}

// chunkBitSet 64 位字位图（稀疏续传/完成状态用；调用方保证并发安全）。
type chunkBitSet struct {
	words []uint64
	bits  int
}

func newChunkBitSet(n int) *chunkBitSet {
	if n < 0 {
		n = 0
	}
	return &chunkBitSet{words: make([]uint64, (n+63)/64), bits: n}
}

func (b *chunkBitSet) set(i int) bool {
	if b == nil || i < 0 || i >= b.bits {
		return false
	}
	w, m := i>>6, uint64(1)<<(uint(i)&63)
	if b.words[w]&m != 0 {
		return false
	}
	b.words[w] |= m
	return true
}

func (b *chunkBitSet) clear(i int) bool {
	if b == nil || i < 0 || i >= b.bits {
		return false
	}
	w, m := i>>6, uint64(1)<<(uint(i)&63)
	if b.words[w]&m == 0 {
		return false
	}
	b.words[w] &^= m
	return true
}

func (b *chunkBitSet) get(i int) bool {
	if b == nil || i < 0 || i >= b.bits {
		return false
	}
	return b.words[i>>6]&(uint64(1)<<(uint(i)&63)) != 0
}

func (b *chunkBitSet) count() int {
	if b == nil {
		return 0
	}
	n := 0
	for _, w := range b.words {
		for w != 0 {
			w &= w - 1
			n++
		}
	}
	return n
}

// grow 扩容位图到至少 n 位（保留已有位；A 卡顿再分片追加新块时使用）。
func (b *chunkBitSet) grow(n int) {
	if b == nil || n <= b.bits {
		return
	}
	words := make([]uint64, (n+63)/64)
	copy(words, b.words)
	b.words = words
	b.bits = n
}

// wsSparseState 运行内稀疏块状态：done 位图记录已校验通过的块（乱序完成也成立），
// hashes 记录每块摘要（有校验时用于副本一致性对账/观测）。只在 run.mu 下读写。
type wsSparseState struct {
	done   *chunkBitSet
	hashes map[int][32]byte
}

func newWSSparseState(total int) *wsSparseState {
	return &wsSparseState{done: newChunkBitSet(total), hashes: make(map[int][32]byte)}
}

func (s *wsSparseState) markDone(index int, digest [32]byte) bool {
	if s == nil || s.done == nil {
		return false
	}
	changed := s.done.set(index)
	if s.hashes != nil {
		s.hashes[index] = digest
	}
	return changed
}

func (s *wsSparseState) clear(index int) bool {
	if s == nil || s.done == nil {
		return false
	}
	if s.hashes != nil {
		delete(s.hashes, index)
	}
	return s.done.clear(index)
}

func (s *wsSparseState) isDone(index int) bool {
	return s != nil && s.done != nil && s.done.get(index)
}

func (s *wsSparseState) doneCount() int {
	if s == nil || s.done == nil {
		return 0
	}
	return s.done.count()
}

// grow 扩容稀疏状态以容纳追加的块（reslice 新网格）。
func (s *wsSparseState) grow(n int) {
	if s == nil || s.done == nil {
		return
	}
	s.done.grow(n)
}

// wsWorkerState 一个 lane worker 的本地队列与进度状态。
type wsWorkerState struct {
	id           int
	local        []*chunkTask
	active       bool
	slow         bool
	lastProgress time.Time
}

// wsScheduler work-stealing 任务队列（独立锁；run.mu 持有时调用，锁序恒为 run.mu -> ws.mu）。
//
// 语义：
//   - 全局未领取块仍由 run.requeued（优先、按起始偏移最小）+ tasks[assign:] 表示；
//   - worker 领取时预先从全局取出最多 window 个块放入自己的本地队列（未领取、未分配
//     缓冲、state 仍为 Pending）；真正领取时才标记 owned/Running；
//   - 空闲 worker 本地为空时先尝试从「慢/忙」victim 的本地队列窃取一个未领取块（优先
//     慢 worker，其次本地队列更长、更久无进度的 worker，取 victim 本地起始偏移最小的
//     块以避免有序输出被头阻塞），再去全局领取；
//   - 所有本地队列操作都在同一把锁下把块从队列移除，绝不重复领取；
//   - worker 退出时把尚未领取的本地块交还调用方重新入队。
type wsScheduler struct {
	mu          sync.Mutex
	window      int
	nextID      int
	workers     map[int]*wsWorkerState
	inLocal     map[*chunkTask]int
	steals      int
	stealHits   int
	maxLocalLen int
}

func newWSScheduler(window int) *wsScheduler {
	if window < 1 {
		window = 1
	}
	return &wsScheduler{
		window:  window,
		workers: make(map[int]*wsWorkerState),
		inLocal: make(map[*chunkTask]int),
	}
}

// registerWorker 分配一个 worker id 并登记（从 1 起）。
func (w *wsScheduler) registerWorker() int {
	if w == nil {
		return 0
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.nextID++
	id := w.nextID
	w.workers[id] = &wsWorkerState{id: id, active: true, lastProgress: time.Now()}
	return id
}

// unregisterWorker 注销 worker 并返回其本地队列中尚未领取的块（交调用方重排队）。
func (w *wsScheduler) unregisterWorker(id int) []*chunkTask {
	if w == nil {
		return nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	st := w.workers[id]
	if st == nil {
		return nil
	}
	delete(w.workers, id)
	out := make([]*chunkTask, 0, len(st.local))
	for _, t := range st.local {
		if w.inLocal[t] == id {
			delete(w.inLocal, t)
		}
		out = append(out, t)
	}
	st.local = nil
	return out
}

// pushLocal 把未领取块放入 worker 本地队列（已在别的队列则忽略，防重复）。
func (w *wsScheduler) pushLocal(workerID int, t *chunkTask) bool {
	if w == nil || t == nil {
		return false
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	st := w.workers[workerID]
	if st == nil {
		return false
	}
	if _, ok := w.inLocal[t]; ok {
		return false
	}
	st.local = append(st.local, t)
	w.inLocal[t] = workerID
	if len(st.local) > w.maxLocalLen {
		w.maxLocalLen = len(st.local)
	}
	return true
}

// popLocalLocked 从 worker 本地队列取起始偏移最小的块（持锁调用）。
func (w *wsScheduler) popLocalLocked(st *wsWorkerState) *chunkTask {
	if st == nil || len(st.local) == 0 {
		return nil
	}
	best := 0
	for i := 1; i < len(st.local); i++ {
		if st.local[i].start < st.local[best].start {
			best = i
		}
	}
	t := st.local[best]
	st.local = append(st.local[:best], st.local[best+1:]...)
	if w.inLocal[t] == st.id {
		delete(w.inLocal, t)
	}
	return t
}

// popLocal 从指定 worker 本地队列取块。
func (w *wsScheduler) popLocal(workerID int) *chunkTask {
	if w == nil {
		return nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.popLocalLocked(w.workers[workerID])
}

// peekLocal 预览 worker 本地队列里下一个会被领取的块（不取出）。
func (w *wsScheduler) peekLocal(workerID int) *chunkTask {
	if w == nil {
		return nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	st := w.workers[workerID]
	if st == nil || len(st.local) == 0 {
		return nil
	}
	best := st.local[0]
	for _, t := range st.local[1:] {
		if t.start < best.start {
			best = t
		}
	}
	return best
}

// steal 尝试从另一个 worker 的本地队列窃取一个未领取块。
// 选择 victim 的顺序：slow=true 优先；其次本地队列更长；再次更久没有进展（慢/忙）。
// 返回 (块, victim id)；无可窃取返回 (nil, 0)。
func (w *wsScheduler) steal(workerID int) (*chunkTask, int) {
	if w == nil {
		return nil, 0
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	now := time.Now()
	var victim *wsWorkerState
	bestScore := -1.0
	for id, st := range w.workers {
		if id == workerID || st == nil || len(st.local) == 0 {
			continue
		}
		score := float64(len(st.local))
		if st.slow {
			score += 1000
		}
		if !st.active {
			score += 500
		}
		if !st.lastProgress.IsZero() {
			idle := now.Sub(st.lastProgress).Seconds()
			if idle > 0 {
				score += idle
			}
		}
		if score > bestScore || (score == bestScore && victim != nil && id < victim.id) {
			bestScore = score
			victim = st
		}
	}
	if victim == nil {
		return nil, 0
	}
	t := w.popLocalLocked(victim)
	if t == nil {
		return nil, 0
	}
	w.steals++
	w.stealHits++
	return t, victim.id
}

// removeLocal 把块从任意 worker 本地队列移除（重排队/作废时调用，防重复）。
func (w *wsScheduler) removeLocal(t *chunkTask) bool {
	if w == nil || t == nil {
		return false
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	id, ok := w.inLocal[t]
	if !ok {
		return false
	}
	delete(w.inLocal, t)
	st := w.workers[id]
	if st == nil {
		return true
	}
	for i, x := range st.local {
		if x == t {
			st.local = append(st.local[:i], st.local[i+1:]...)
			break
		}
	}
	return true
}

// queued 该块是否在某 worker 的本地队列中（尚未领取）。
func (w *wsScheduler) queued(t *chunkTask) bool {
	if w == nil || t == nil {
		return false
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	_, ok := w.inLocal[t]
	return ok
}

// pendingLocalCount 全部 worker 本地队列中尚未领取的块数。
func (w *wsScheduler) pendingLocalCount() int {
	if w == nil {
		return 0
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.inLocal)
}

// hasUnclaimedExcept 是否还有除 task 之外的未领取（本地窗口 Pending/未 owned）块。
// 调用方持有 run.mu（锁序 run.mu -> ws.mu），块状态字段由 run.mu 保护。
func (w *wsScheduler) hasUnclaimedExcept(task *chunkTask) bool {
	if w == nil {
		return false
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	for t := range w.inLocal {
		if t == nil || t == task {
			continue
		}
		if !t.abandoned && !t.owned && t.state == chunkTaskPending {
			return true
		}
	}
	return false
}

// localLen 指定 worker 本地队列长度。
func (w *wsScheduler) localLen(workerID int) int {
	if w == nil {
		return 0
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if st := w.workers[workerID]; st != nil {
		return len(st.local)
	}
	return 0
}

// noteProgress 记录 worker 最近一次有字节进展/领取任务的时间（用于慢/忙 victim 判定）。
func (w *wsScheduler) noteProgress(workerID int, n int64) {
	if w == nil || workerID <= 0 {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if st := w.workers[workerID]; st != nil {
		st.lastProgress = time.Now()
	}
}

// markSlow 标记 worker 当前所在源被判慢（窃取优先从它本地队列拿块）。
func (w *wsScheduler) markSlow(workerID int, slow bool) {
	if w == nil || workerID <= 0 {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if st := w.workers[workerID]; st != nil {
		st.slow = slow
		if !slow {
			st.lastProgress = time.Now()
		}
	}
}

// stats 返回 (window, steals, maxLocalLen)（日志/单测观测）。
func (w *wsScheduler) stats() (window, steals, maxLocalLen int) {
	if w == nil {
		return 0, 0, 0
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.window, w.steals, w.maxLocalLen
}

// wsDetachNextGlobalLocked 从全局队列取出下一个未领取块但不标记 owned（供本地预取）：
// 与 popTaskLocked 的队列推进逻辑一致（requeued 优先、按起始偏移最小；其后 tasks[assign:]）。
func (run *chunkDownloadRun) wsDetachNextGlobalLocked() *chunkTask {
	task := run.nextTaskLocked()
	if task == nil {
		return nil
	}
	for i, t := range run.requeued {
		if t == task {
			run.requeued = append(run.requeued[:i], run.requeued[i+1:]...)
			return task
		}
	}
	for run.assign < len(run.tasks) {
		t := run.tasks[run.assign]
		run.assign++
		if t == task {
			break
		}
	}
	return task
}

// wsClaimTaskLocked 为指定 worker 领取下一个可执行块（run.mu 下调用）：
//  1. 自己的本地队列（起始偏移最小优先）；
//  2. 从慢/忙 victim 窃取未领取块；
//  3. 从全局队列领取，并把后续最多 window-1 个块预取进本地窗口（不分配缓冲、不标记 owned）。
//
// 取出时会跳过已作废/已校验/终态块；被取出的块立即从队列移除并标记 owned=true、
// state=Running，保证同一块绝不会被两个 worker 同时领取。
func (run *chunkDownloadRun) wsClaimTaskLocked(workerID int, src *chunkSource) *chunkTask {
	if run == nil || run.ws == nil {
		return nil
	}
	slow := src != nil && src.tier == chunkSourceTierSlow
	fromSteal := false
	for {
		var task *chunkTask
		if t := run.ws.popLocal(workerID); t != nil {
			task = t
		} else if st, _ := run.ws.steal(workerID); st != nil {
			task = st
			fromSteal = true
		} else {
			task = run.wsDetachNextGlobalLocked()
			if task == nil {
				return nil
			}
			// 预取窗口：从全局队列再取最多 window-1 个未领取块放入本 worker 本地队列。
			// 慢源不做本地预取（避免把未准入的块提前占进慢 worker 本地队列）。
			if !slow {
				for run.ws.localLen(workerID) < run.ws.window-1 {
					p := run.wsDetachNextGlobalLocked()
					if p == nil {
						break
					}
					if !run.ws.pushLocal(workerID, p) {
						run.requeueTaskLocked(p)
					}
				}
			}
		}
		if task == nil {
			return nil
		}
		if task.abandoned || task.state == chunkTaskDone || task.state == chunkTaskFailed ||
			task.state == chunkTaskVerifying || task.verified {
			continue
		}
		// 慢层准入必须针对「最终实际领取的这块」判定（不能 preview 一个任务却窃取/领走
		// 另一个；尤其是游标块/首块绝不允许被慢源拿走）。未通过即把任务放回队列并退出，
		// 等待快层 lane 领取；绝不把未准入块丢给慢源。
		if slow {
			if admit, reason := run.slowAdmitLocked(task); !admit {
				run.logSlowRejectLocked(task, reason)
				run.requeueTaskLocked(task)
				return nil
			}
		}
		if fromSteal {
			run.s.log.Debug("work-stealing 空闲 worker 窃取未领取块",
				run.labels.attrs(run.logSource, "rule", run.eff.Rule,
					"worker", workerID, "block", task.index,
					"block_start", task.start, "block_end", task.end)...)
			// 面板观测：窃取真实领取时刻计数（与 wsScheduler.steals++ 同点、严格 1:1；
			// 分表明细逐片「被窃N」之和恒等于全局窃取次数，见 panel_chunk.go）。
			run.notePanelStealLocked(task)
		}
		task.owned = true
		task.state = chunkTaskRunning
		task.source = src
		task.wsWorker = workerID
		task.tailRacing = false
		run.ws.noteProgress(workerID, 1)
		return task
	}
}

// wsWorkerExitLocked worker 退出：注销并把未领取的本地块交还全局队列（run.mu 下调用）。
func (run *chunkDownloadRun) wsWorkerExitLocked(workerID int) {
	if run == nil || run.ws == nil || workerID <= 0 {
		return
	}
	orphans := run.ws.unregisterWorker(workerID)
	for _, t := range orphans {
		if t == nil || t.abandoned || t.state == chunkTaskDone || t.state == chunkTaskFailed {
			continue
		}
		run.requeueTaskLocked(t)
	}
}

// ensureLanesWSLocked work-stealing 模式的补路（run.mu 下调用；替代既有 ensureLanesLocked
// 的 spawn 路径）。语义与既有路径一致（源池 pickLocked / 慢层准入 / 进程级账本 / 胜者既有
// 连接首块接管 / 失败回落胜者单流），差别只在任务领取：为每个新 worker 分配 id，经
// wsClaimTaskLocked 从本地窗口/窃取/全局队列领取，并预取本地窗口。
func (run *chunkDownloadRun) ensureLanesWSLocked() {
	if run.aborted || run.completedLocked() || run.ws == nil {
		return
	}
	if run.clientGone == nil {
		return
	}
	run.clampLanesLocked()
	for run.active < run.desired {
		if !run.hasTaskLocked() {
			return
		}
		var src *chunkSource
		var slowTask *chunkTask
		if run.fallbackActive {
			src = run.fallbackSrc
		} else {
			src = run.pool.pickLocked()
			if src == nil {
				slowTask = run.nextTaskLocked()
				if slowTask == nil {
					slowTask = run.ws.peekAnyPendingLocked()
				}
				var reason string
				admit := false
				if slowTask != nil {
					admit, reason = run.slowAdmitLocked(slowTask)
				} else {
					reason = chunkSlowAdmitDisabled
				}
				if admit {
					src = run.pool.pickSlowLocked(time.Now())
					if src == nil {
						reason = chunkSlowAdmitMinBps
					}
				}
				if src == nil {
					run.logSlowRejectLocked(slowTask, reason)
					return
				}
			}
		}
		if src == nil {
			return
		}
		ticket, ok := run.acquireRunQuota()
		if !ok {
			return
		}
		wid := run.ws.registerWorker()
		task := run.wsClaimTaskLocked(wid, src)
		if task == nil {
			ticket.release()
			run.wsWorkerExitLocked(wid)
			return
		}
		if src.tier == chunkSourceTierSlow {
			// 实际领取的任务已通过 slowAdmitLocked（在 wsClaimTaskLocked 内按该任务判定）
			run.logSlowAdmitLocked(task, src)
		}
		src.active++
		run.active++
		useWinner := src.isWinner && run.winner != nil && task.index == 0
		run.s.log.Debug("work-stealing lane 已启动",
			run.labels.attrs(run.logSource, "rule", run.eff.Rule,
				"candidate", truncate(src.cand.url, 300), "index", task.index,
				"range_start", task.start, "range_end", task.end,
				"concurrency", run.desired, "active", run.active,
				"worker", wid, "block_size", run.wsBlockSize,
				"per_source", run.perSource, "per_source_fast", run.fastPerSource,
				"tier", src.tier.String(),
				"quota_used", chunkQuota.snapshot().used)...)
		go func(task *chunkTask, src *chunkSource, useWinner bool, wid int, ticket *quotaTicket) {
			released := false
			release := func() {
				if released {
					return
				}
				released = true
				ticket.release()
			}
			defer release()
			run.lane(task, src, useWinner, wid)
			release()
			run.laneExit(src, wid)
		}(task, src, useWinner, wid, ticket)
	}
}

// hasUnclaimedPendingLocked 是否还存在除 task 之外的未领取 pending 块（本地预取窗口 +
// 重新排队 + 全局队列）：尾部竞速只在没有未领取 pending 块时才触发，避免在还剩一堆
// 未领取块时提前重复拉尾块。run.mu 下调用。
func (run *chunkDownloadRun) hasUnclaimedPendingLocked(task *chunkTask) bool {
	if run == nil {
		return false
	}
	if run.ws != nil && run.ws.hasUnclaimedExcept(task) {
		return true
	}
	for _, t := range run.requeued {
		if t == nil || t == task {
			continue
		}
		if !t.abandoned && !t.owned && t.state == chunkTaskPending {
			return true
		}
	}
	for i := run.assign; i < len(run.tasks); i++ {
		t := run.tasks[i]
		if t == nil || t == task {
			continue
		}
		if !t.abandoned && !t.owned && t.state == chunkTaskPending {
			return true
		}
	}
	return false
}

// peekAnyPendingLocked 预览任意未领取块（本地窗口优先，其次全局；仅供慢层准入判断）。
func (w *wsScheduler) peekAnyPendingLocked() *chunkTask {
	if w == nil {
		return nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	var best *chunkTask
	for id, st := range w.workers {
		_ = id
		for _, t := range st.local {
			if t == nil || t.abandoned || t.state == chunkTaskDone || t.state == chunkTaskFailed {
				continue
			}
			if best == nil || t.start < best.start {
				best = t
			}
		}
	}
	return best
}
