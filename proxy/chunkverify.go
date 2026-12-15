// chunkverify.go —— work-stealing 模式的后台校验线程池与可插拔块校验接口。
//
// 重要诚实边界（与 down_verify 的差异）：
//   down_verify 的 Verify 需要可信的「每块期望哈希表」才能做块级哈希校验；
//   proxy-cache 通常只有 docker blob 的整文件 sha256（digest），没有每块摘要。
//   因此这里**绝不伪造块级哈希校验**：
//   - 提供可插拔 `VerifyFunc`（自定义块校验，例如调用方有每块期望摘要/算法时注入）；
//   - 提供 `BlockDigestProvider`（按绝对偏移+长度返回可信 sha256；有则做块级哈希校验，
//     没有则明确跳过哈希比对）；
//   - 两者都缺失时，校验池只做**长度/偏移/结构/副本一致性检查**：
//       * 数据长度必须等于分块长度、偏移必须与任务一致；
//       * 按 chunked-download-verify-block-size（默认 1MiB）切分校验单元，逐单元调用
//         VerifyFunc / 期望摘要（如提供）；
//       * 记录整块 sha256 用于副本一致性对账（尾部竞速重复副本/稀疏状态），不冒充
//         「与可信期望值比对」；
//   - 最终仍以现有写缓存前整文件 sha256 + 长度强校验兜底（红线不变）。
//
// 线程池语义（参考 down_verify）：后台 worker 消费已下载完成的块缓冲（默认 1~4 线程，
// 默认 2），校验通过才把任务标记 verified 并按序交付；校验失败把坏源标记为 verify_failed、
// 清空该块缓冲/已收偏移并只把该块重新排队（从备用源整块重下，绝不重下整文件）。

package proxy

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"sync"
)

// BlockDigest 一个块（或校验单元）的可信 sha256 摘要。
type BlockDigest [32]byte

// BlockDigestProvider 可选的可信块摘要提供者：按绝对偏移与长度返回期望 sha256。
// ok=false 表示没有该块的可信摘要（调用方不得伪造哈希校验，回落到结构/副本检查）。
type BlockDigestProvider interface {
	ExpectedBlockDigest(offset, length int64) (digest BlockDigest, ok bool)
}

// VerifyFunc 可插拔块校验函数：对 [offset, offset+len(data)) 的校验单元做独立校验，
// 返回 nil 表示通过。blockIndex 为下载块序号（0 起）。仅在 work-stealing 开启时被
// 后台校验池（或尾部竞速副本校验）调用。
type VerifyFunc func(blockIndex int, offset int64, data []byte) error

// SetChunkVerifyFunc 注入可插拔块级校验函数（仅 work-stealing 模式生效；持锁替换，
// 运行中修改只影响之后新建的 run）。fn=nil 恢复内置结构/长度/偏移检查。
// VerifyFunc 会被后台校验线程池与尾部竞速并发调用，注入的实现必须并发安全。
func (s *Server) SetChunkVerifyFunc(fn VerifyFunc) {
	if s == nil {
		return
	}
	s.chunkVerifyMu.Lock()
	s.chunkVerifyFunc = fn
	s.chunkVerifyMu.Unlock()
}

// SetChunkDigestProvider 注入可信块摘要提供者（按绝对偏移+长度返回期望 sha256）。
// p=nil 表示没有可信每块摘要：校验池不会伪造块级哈希校验，只做结构/副本检查，
// 最终由整文件 sha256+长度强校验兜底。实现会被并发调用，必须并发安全。
func (s *Server) SetChunkDigestProvider(p BlockDigestProvider) {
	if s == nil {
		return
	}
	s.chunkVerifyMu.Lock()
	s.chunkDigestProvider = p
	s.chunkVerifyMu.Unlock()
}

// chunkVerifySnapshot 读取当前块级校验钩子快照（新建 run 时调用一次）。
func (s *Server) chunkVerifySnapshot() (VerifyFunc, BlockDigestProvider) {
	if s == nil {
		return nil, nil
	}
	s.chunkVerifyMu.RLock()
	defer s.chunkVerifyMu.RUnlock()
	return s.chunkVerifyFunc, s.chunkDigestProvider
}

// errWSVerifyMismatch 块级校验失败（结构/长度/偏移/自定义 VerifyFunc/期望摘要任一失败）。
var errWSVerifyMismatch = errors.New("块校验失败")

// errWSVerifyDuplicateMismatch 尾部竞速重复副本与已胜出副本摘要不一致（副本一致性红线）。
var errWSVerifyDuplicateMismatch = errors.New("竞速副本摘要不一致")

// errWSVerifyPanic 可插拔 VerifyFunc / BlockDigestProvider 发生 panic：不是块数据校验
// 失败（不得按换源重下该块处理），而是本 run 的致命错误——后台校验/尾部竞速捕获后
// 必须 fatal abort 本 run 且绝不允许写缓存（也绝不允许进程崩溃或被静默吞掉）。
var errWSVerifyPanic = errors.New("块校验 panic")

// wsVerifier 一次运行期的校验配置快照（不可变，worker 并发只读）。
type wsVerifier struct {
	fn            VerifyFunc
	digests       BlockDigestProvider
	unitSize      int64
	verifyEnabled bool
}

// verifyBlock 校验一个完整下载块：
//   - 结构检查：offset 非负、data 长度必须等于 length；
//   - 按 unitSize 切分并逐单元执行 BlockDigestProvider（如有）与 VerifyFunc（如有）；
//   - 返回整块 sha256（用于稀疏状态/副本一致性对账）。
func (v wsVerifier) verifyBlock(blockIndex int, offset, length int64, data []byte) (BlockDigest, error) {
	sum := sha256.Sum256(data)
	var digest BlockDigest
	copy(digest[:], sum[:])
	if offset < 0 {
		return digest, fmt.Errorf("%w: 块 %d 偏移为负（%d）", errWSVerifyMismatch, blockIndex, offset)
	}
	if int64(len(data)) != length {
		return digest, fmt.Errorf("%w: 块 %d 长度不符（收到 %d，期望 %d）", errWSVerifyMismatch, blockIndex, len(data), length)
	}
	if length <= 0 {
		return digest, fmt.Errorf("%w: 块 %d 长度为 %d", errWSVerifyMismatch, blockIndex, length)
	}
	// verify-enabled=false 时只做结构检查与整块摘要（副本一致性/稀疏记录用），绝不调用
	// 可插拔 VerifyFunc / BlockDigestProvider（尊重 wsVerify 开关）。
	if !v.verifyEnabled {
		return digest, nil
	}
	unit := v.unitSize
	if unit <= 0 {
		unit = 1 << 20
	}
	for off := int64(0); off < length; off += unit {
		end := off + unit
		if end > length {
			end = length
		}
		seg := data[off:end]
		abs := offset + off
		if v.digests != nil {
			if want, ok := v.digests.ExpectedBlockDigest(abs, int64(len(seg))); ok {
				got := sha256.Sum256(seg)
				var wantArr [32]byte = want
				if got != wantArr {
					return digest, fmt.Errorf("%w: 块 %d 偏移 %d 长度 %d 可信摘要不一致（got %x want %x）",
						errWSVerifyMismatch, blockIndex, abs, len(seg), got, wantArr)
				}
			}
		}
		if v.fn != nil {
			if err := v.fn(blockIndex, abs, seg); err != nil {
				return digest, fmt.Errorf("%w: 块 %d 偏移 %d: %v", errWSVerifyMismatch, blockIndex, abs, err)
			}
		}
	}
	return digest, nil
}

// verifyBlockSafe 包装 verifyBlock 并 recover 可插拔校验的 panic：panic 转为
// errWSVerifyPanic（调用方按本 run 致命错误处理——fatal abort 且不写缓存），绝不让
// 用户注入的 VerifyFunc / BlockDigestProvider 把进程打崩。
func (v wsVerifier) verifyBlockSafe(blockIndex int, offset, length int64, data []byte) (digest BlockDigest, err error) {
	defer func() {
		if r := recover(); r != nil {
			digest = BlockDigest{}
			err = fmt.Errorf("%w: 块 %d 校验发生 panic: %v", errWSVerifyPanic, blockIndex, r)
		}
	}()
	return v.verifyBlock(blockIndex, offset, length, data)
}

// wsVerifyJob 一次后台块校验任务。
type wsVerifyJob struct {
	task       *chunkTask
	src        *chunkSource
	data       []byte
	blockIndex int
	offset     int64
	length     int64
	digest     BlockDigest
	err        error
}

// wsVerifyPool 后台校验线程池（固定线程数，默认 1~4）。
type wsVerifyPool struct {
	jobs    chan wsVerifyJob
	results chan wsVerifyJob
	stop    chan struct{}
	stopOne sync.Once
	wg      sync.WaitGroup
}

// submit 提交校验任务（通道有界；stop 后返回 false，绝不泄漏；通道满时对调用方做
// 背压等待，直到 worker 取走或线程池停止）。
func (p *wsVerifyPool) submit(job wsVerifyJob) bool {
	if p == nil {
		return false
	}
	// stop 优先：线程池停止后立即返回 false（不把任务塞进已停止的队列），提交方据此
	// 清理 Verifying 状态并重新排队/释放缓冲槽。
	select {
	case <-p.stop:
		return false
	default:
	}
	select {
	case p.jobs <- job:
		return true
	case <-p.stop:
		return false
	}
}

// startWSVerifyPool 启动后台校验线程池（merge 开始时调用；仅 wsMode && wsVerify）。
func (run *chunkDownloadRun) startWSVerifyPool() {
	if run == nil || !run.wsMode || !run.wsVerify {
		return
	}
	run.mu.Lock()
	if run.verifyPool != nil {
		run.mu.Unlock()
		return
	}
	n := run.verifyThreads
	if n < 1 {
		n = 1
	}
	if n > 4 {
		n = 4
	}
	buf := 2*n + 4
	p := &wsVerifyPool{
		jobs:    make(chan wsVerifyJob, buf),
		results: make(chan wsVerifyJob, buf),
		stop:    make(chan struct{}),
	}
	run.verifyPool = p
	verifier := run.verifier
	run.mu.Unlock()
	for i := 0; i < n; i++ {
		p.wg.Add(1)
		go func() {
			defer p.wg.Done()
			for {
				// stop 优先：线程池停止后立刻退出，不再继续消费/丢弃待校验任务。
				select {
				case <-p.stop:
					return
				default:
				}
				select {
				case <-p.stop:
					return
				case job := <-p.jobs:
					if job.task == nil {
						continue
					}
					select {
					case <-p.stop:
						return
					default:
					}
					dig, err := verifier.verifyBlockSafe(job.blockIndex, job.offset, job.length, job.data)
					job.digest, job.err = dig, err
					if errors.Is(err, errWSVerifyPanic) {
						// panic 是本 run 致命错误：直接在 worker 内 fatal abort（即使线程池
						// 同时被 stop，也绝不静默吞掉真正的校验 panic）。
						run.s.log.Error("work-stealing 后台校验发生 panic，终止本次下载（不写缓存）",
							run.labels.attrs(run.logSource, "rule", run.eff.Rule,
								"block", job.blockIndex, "err", err)...)
						run.fail(fmt.Errorf("work-stealing 后台校验发生 panic，终止本次下载（不写缓存）: %w", err))
						return
					}
					select {
					case <-p.stop:
						return
					default:
					}
					select {
					case p.results <- job:
					case <-p.stop:
						return
					}
				}
			}
		}()
	}
	// 结果收集协程：校验通过按序解锁交付，失败换源重下该块。
	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		for {
			select {
			case <-p.stop:
				return
			default:
			}
			select {
			case <-p.stop:
				return
			case res := <-p.results:
				run.handleWSVerifyResult(res)
			}
		}
	}()
	run.s.log.Debug("work-stealing 后台校验线程池已启动",
		run.labels.attrs(run.logSource, "rule", run.eff.Rule,
			"verify_threads", n, "verify_block_size", run.verifyBlockSize,
			"block_size", run.wsBlockSize)...)
}

// signalStopWSVerifyPool 立即通知后台校验线程池停止（幂等、不等待）：客户端断开/回退/
// 致命校验 panic 时调用，让 worker 优先退出、提交方立即解除阻塞；真正等待在 merge
// 退出时的 stopWSVerifyPool。
func (run *chunkDownloadRun) signalStopWSVerifyPool() {
	if run == nil {
		return
	}
	run.mu.Lock()
	p := run.verifyPool
	run.mu.Unlock()
	if p != nil {
		p.stopOne.Do(func() { close(p.stop) })
	}
}

// stopWSVerifyPool 停止并等待后台校验线程池（merge 退出时调用；幂等）。
func (run *chunkDownloadRun) stopWSVerifyPool() {
	if run == nil {
		return
	}
	run.mu.Lock()
	p := run.verifyPool
	run.mu.Unlock()
	if p == nil {
		return
	}
	p.stopOne.Do(func() { close(p.stop) })
	p.wg.Wait()
}

// submitWSTaskVerify 把下载完成（received 满）的块提交后台校验。
// 返回值 (handled, fallback)：handled=true 表示本次 finishTask 已经处理完（已提交校验或
// 无需再走普通完成路径）；handled=false && fallback=true 表示按普通完成路径收尾
// （无可后台校验的池/回退胜者单流语义）。
//
// 块失败边界（与旧分片一致）：普通源失败/让路/慢源换源重排保留 received，按
// start+received 续拉并用该偏移的跨源 guard 对账；校验失败/尾部竞速失败才清空 received
// 从块起点整块重下；最终仍由写缓存前整文件 sha256+长度强校验把关。
func (run *chunkDownloadRun) submitWSTaskVerify(task *chunkTask, src *chunkSource) (handled, fallback bool) {
	if run == nil || task == nil {
		return true, false
	}
	run.mu.Lock()
	if task.fallbackStream {
		run.mu.Unlock()
		return false, true
	}
	if run.aborted || task.abandoned || task.verifying || task.verified {
		run.mu.Unlock()
		return true, false
	}
	if task.state == chunkTaskFailed {
		run.mu.Unlock()
		return true, false
	}
	if task.received < task.length() {
		run.mu.Unlock()
		return true, false
	}
	pool := run.verifyPool
	if pool == nil {
		// 校验池未启动（极端防御/直接单测构造 run）：没有后台校验就按普通完成路径收尾，
		// 必须把 verified 置 true（否则 takeBlock 的 wsVerify 闸门会永远等待未校验块）。
		task.verified = true
		task.verifying = false
		run.mu.Unlock()
		return false, true
	}
	length := task.length()
	data := make([]byte, 0, int(length))
	for _, b := range task.buf {
		data = append(data, b...)
	}
	if int64(len(data)) != length {
		// 缓冲长度不符：清空该块（接收进度也归零，按块从起点重下）并重新排队；不得持锁
		// 调用 requeueTask（会自锁），必须用 requeueTaskLocked。
		run.s.log.Warn("work-stealing 块缓冲长度不符，整块重下",
			run.labels.attrs(run.logSource, "rule", run.eff.Rule,
				"block", task.index, "bytes", len(data), "expected", length)...)
		task.buf = nil
		task.bufBytes = 0
		task.received = 0
		task.verified = false
		task.verifying = false
		task.attempts++
		run.requeueTaskLocked(task)
		run.mu.Unlock()
		run.broadcast()
		run.ensureLanes()
		return true, false
	}
	task.verifying = true
	task.verified = false
	task.state = chunkTaskVerifying
	// 校验期间只保留扁平副本（res.data 随校验结果返回）：清掉原分片缓冲，避免每块两份内存。
	// 任务仍持有本 run 的全局缓冲槽（校验中/待交付都算占槽）。
	task.buf = nil
	task.bufBytes = 0
	job := wsVerifyJob{task: task, src: src, data: data, blockIndex: task.index, offset: task.start, length: length}
	run.mu.Unlock()
	if !pool.submit(job) {
		// 线程池已停止（客户端断开/回退/并发关闭）：不能把任务留在 Verifying 卡死，
		// 清理校验状态并重新排队（释放缓冲槽），让游标/换源路径继续或随终止收口。
		run.mu.Lock()
		if run.aborted || task.abandoned || task.state == chunkTaskFailed {
			task.verifying = false
			run.mu.Unlock()
			return true, false
		}
		task.verifying = false
		task.verified = false
		task.buf = nil
		task.bufBytes = 0
		task.received = 0
		task.attempts++
		task.state = chunkTaskPending
		task.source = nil
		task.owned = false
		run.requeueTaskLocked(task)
		run.mu.Unlock()
		run.s.log.Warn("work-stealing 校验线程池已停止，块重新排队并释放缓冲槽",
			run.labels.attrs(run.logSource, "rule", run.eff.Rule,
				"block", task.index, "requeued", 1)...)
		run.broadcast()
		run.ensureLanes()
		return true, false
	}
	return true, false
}

// handleWSVerifyResult 处理一次后台校验结果：通过则解锁交付并记录稀疏块已完成；
// 失败则标记坏源（reason=verify_failed）、清空该块已收字节、只重排队该块（整块重下）。
func (run *chunkDownloadRun) handleWSVerifyResult(res wsVerifyJob) {
	task := res.task
	if task == nil {
		return
	}
	if errors.Is(res.err, errWSVerifyPanic) {
		// 校验 panic：本 run 致命错误，终止本次下载且不写缓存（不得当作块失败换源重下）。
		run.s.log.Error("work-stealing 后台校验发生 panic，终止本次下载（不写缓存）",
			run.labels.attrs(run.logSource, "rule", run.eff.Rule,
				"block", res.blockIndex, "err", res.err)...)
		run.fail(fmt.Errorf("work-stealing 后台校验发生 panic，终止本次下载（不写缓存）: %w", res.err))
		return
	}
	if res.err == nil {
		run.mu.Lock()
		defer run.mu.Unlock()
		if run.aborted || task.abandoned || task.state == chunkTaskFailed || task.verified {
			task.verifying = false
			return
		}
		if task.state != chunkTaskVerifying {
			task.verifying = false
			return
		}
		// 校验通过：用校验后的数据替换缓冲（同一份字节，避免保留两份内存）
		if res.data != nil {
			task.buf = [][]byte{res.data}
			task.bufBytes = len(res.data)
		}
		task.received = task.length()
		task.state = chunkTaskDone
		task.verifying = false
		task.verified = true
		task.err = nil
		if run.wsSparse != nil {
			run.wsSparse.markDone(task.index, res.digest)
		}
		run.noteSourceDeliveredLocked(res.src)
		if run.ws != nil && task.wsWorker > 0 {
			run.ws.markSlow(task.wsWorker, false)
			run.ws.noteProgress(task.wsWorker, 1)
		}
		run.cond.Broadcast()
		run.s.log.Debug("work-stealing 后台校验通过",
			run.labels.attrs(run.logSource, "rule", run.eff.Rule,
				"block", task.index, "block_start", task.start, "block_end", task.end,
				"sparse_done", run.wsSparse.doneCount())...)
		return
	}
	// 校验失败：标记坏源 + 清空该块 + 整块重排队（只重下该块，不重下整文件）
	run.mu.Lock()
	// task.source 必须在 run.mu 下读取（wsClaim/requeue/tailrace 都可能并发写，避免 -race）。
	var src *chunkSource
	if res.src != nil {
		src = res.src
	} else {
		src = task.source
	}
	if run.aborted || task.abandoned || task.state == chunkTaskFailed {
		task.verifying = false
		run.mu.Unlock()
		return
	}
	if task.state != chunkTaskVerifying {
		task.verifying = false
		run.mu.Unlock()
		return
	}
	block, start, end := task.index, task.start, task.end
	task.buf = nil
	task.bufBytes = 0
	task.received = 0
	task.state = chunkTaskPending
	task.source = nil
	task.owned = false
	task.verifying = false
	task.verified = false
	task.attempts++
	if run.wsSparse != nil {
		run.wsSparse.clear(task.index)
	}
	first := run.markSourceBadLocked(src, chunkSourceReasonVerifyFailed, true)
	run.wsVerifyFailed++
	// 只重排该块（requeueTaskLocked 同时释放该块的全局缓冲槽；若在本地队列先移除）
	run.requeueTaskLocked(task)
	run.mu.Unlock()
	run.s.log.Warn("work-stealing 块校验失败，标记坏源并只重下该块（不重下整文件）",
		run.labels.attrs(run.logSource, "rule", run.eff.Rule,
			"candidate", func() string {
				if src != nil {
					return truncate(src.cand.url, 300)
				}
				return ""
			}(),
			"block", block, "block_start", start, "block_end", end,
			"reason", chunkSourceReasonVerifyFailed,
			"err", res.err, "requeued", 1, "first_ban", first)...)
	run.ensureLanes()
	run.broadcast()
}
