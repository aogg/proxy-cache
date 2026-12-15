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
				select {
				case <-p.stop:
					return
				case job := <-p.jobs:
					if job.task == nil {
						continue
					}
					dig, err := verifier.verifyBlock(job.blockIndex, job.offset, job.length, job.data)
					job.digest, job.err = dig, err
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
	run.mu.Lock()
	run.verifyStopped = true
	run.mu.Unlock()
}

// submitWSTaskVerify 把下载完成（received 满）的块提交后台校验。
// 返回值 (handled, fallback)：handled=true 表示本次 finishTask 已经处理完（已提交校验或
// 无需再走普通完成路径）；handled=false && fallback=true 表示该任务已进入回退胜者单流
// 语义（不走后台块校验，由调用方按普通单流完成语义收尾）。
func (run *chunkDownloadRun) submitWSTaskVerify(task *chunkTask, src *chunkSource) (handled, fallback bool) {
	if run == nil || task == nil {
		return true, false
	}
	run.mu.Lock()
	pool := run.verifyPool
	if pool == nil {
		run.mu.Unlock()
		// 校验池尚未启动（极端防御/直接单测构造 run）：按无后台校验的普通完成路径收尾
		return false, true
	}
	if task.fallbackStream {
		run.mu.Unlock()
		return false, true
	}
	if run.aborted || task.abandoned || task.verifying || task.verified {
		run.mu.Unlock()
		return true, false
	}
	if task.received < task.length() {
		run.mu.Unlock()
		return true, false
	}
	length := task.length()
	data := make([]byte, 0, int(length))
	for _, b := range task.buf {
		data = append(data, b...)
	}
	if int64(len(data)) != length {
		run.mu.Unlock()
		// 缓冲长度不符：按块失败处理（换源整块重下）
		run.s.log.Warn("work-stealing 块缓冲长度不符，整块重下",
			run.labels.attrs(run.logSource, "rule", run.eff.Rule,
				"block", task.index, "bytes", len(data), "expected", length)...)
		run.requeueTask(task)
		return true, false
	}
	task.verifying = true
	task.verified = false
	task.verifySrc = src
	task.state = chunkTaskVerifying
	// 校验期间只保留扁平副本（res.data 随校验结果返回）：清掉原分片缓冲，避免每块两份内存。
	task.buf = nil
	task.bufBytes = 0
	job := wsVerifyJob{task: task, src: src, data: data, blockIndex: task.index, offset: task.start, length: length}
	run.mu.Unlock()
	if !pool.submit(job) {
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
	if res.err == nil {
		run.mu.Lock()
		defer run.mu.Unlock()
		if run.aborted || task.abandoned || task.state == chunkTaskFailed || task.verified {
			return
		}
		if task.state != chunkTaskVerifying {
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
		task.verifySrc = nil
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
	var src *chunkSource
	if res.src != nil {
		src = res.src
	} else {
		src = task.source
	}
	run.mu.Lock()
	if run.aborted || task.abandoned || task.state == chunkTaskFailed {
		run.mu.Unlock()
		return
	}
	if task.state != chunkTaskVerifying {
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
	task.verifySrc = nil
	task.attempts++
	if run.wsSparse != nil {
		run.wsSparse.clear(task.index)
	}
	first := run.markSourceBadLocked(src, chunkSourceReasonVerifyFailed, true)
	run.wsVerifyFailed++
	// 只重排该块；若它在某个 worker 的本地队列里（理论上不在：正在校验的块已 owned），先移走
	if run.ws != nil {
		run.ws.removeLocal(task)
	}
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
