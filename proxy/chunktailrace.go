// chunktailrace.go —— work-stealing 模式的「尾部竞速」：末尾少量未完成块由多个源并发
// 拉取，先通过校验者胜出；落败路立即取消、绝不写缓存，重复流量计入 netRecv/账本。
//
// 红线复用：
//   - 每条竞速副本都发严格 Range 请求并走 validateChunkRange（206 + Content-Range
//     起点/终点/总长完全一致）、HTML 页判据；非胜者源与胜者源同偏移 guard 逐字节对账；
//   - 每条副本都消耗进程级在飞账本（chunkQuota）一张票（主路沿用 lane 已持有的票，
//     备源各自 acquire），落败路立即 cancel/Close，票随 racer 退出归还；
//   - 胜出副本必须通过块校验（wsVerifier，含自定义 VerifyFunc/可信块摘要如配置）才允许
//     写入任务缓冲；落败副本不写缓冲/不写缓存，只计入 netRecv（layer_net_redundant）；
//   - 落败副本若也完成且摘要与胜出者不一致 → 判该源坏（副本一致性红线）。
//
// 仅 work-stealing 模式 + chunked-download-tail-race-enabled（默认开启，仅在总开关
// 打开时生效）+ 末尾 tail-race-blocks 块触发；task.index==0 且有胜者既有连接时跳过，
// 避免丢弃胜者连接造成泄漏（首块仍由既有 lane 逻辑处理）。

package proxy

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
)

// chunkTailRaceMaxSources 单块尾部竞速最多参与的源数（主源 + 最多 2 个备源）：
// 控制重复流量上界，避免把整池源都压在同一块上。
const chunkTailRaceMaxSources = 3

// tailRaceCopyResult 一路竞速副本的结果。
type tailRaceCopyResult struct {
	src       *chunkSource
	data      []byte
	digest    BlockDigest
	err       error
	canceled  bool
	extraPerm bool
}

// shouldTailRace 判断任务是否走尾部竞速（不改变任务状态）。run.mu 加锁读取。
func (run *chunkDownloadRun) shouldTailRace(task *chunkTask) bool {
	if run == nil || task == nil || !run.wsMode || !run.tailRace || run.ws == nil {
		return false
	}
	run.mu.Lock()
	defer run.mu.Unlock()
	if run.aborted || run.fallbackActive || task.abandoned || task.verified {
		return false
	}
	if task.received != 0 {
		return false
	}
	if task.tailRaceTries >= 2 {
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
	return len(run.collectTailRaceSourcesLocked(task)) > 1
}

// collectTailRaceSourcesLocked 收集本次尾部竞速的参与源（run.mu 下调用）：
// 主源（任务绑定源，若为空则胜者候选）+ 快层健康备源，URL 去重，上限 chunkTailRaceMaxSources。
func (run *chunkDownloadRun) collectTailRaceSourcesLocked(task *chunkTask) []*chunkSource {
	if run == nil || task == nil {
		return nil
	}
	out := make([]*chunkSource, 0, chunkTailRaceMaxSources)
	seen := make(map[string]struct{}, chunkTailRaceMaxSources)
	add := func(s *chunkSource) {
		if s == nil || len(out) >= chunkTailRaceMaxSources || s.removed {
			return
		}
		if s.cand.url == "" {
			return
		}
		if _, ok := seen[s.cand.url]; ok {
			return
		}
		seen[s.cand.url] = struct{}{}
		out = append(out, s)
	}
	main := task.source
	if main == nil && run.pool != nil && len(run.pool.sources) > 0 {
		// 优先胜者源
		for _, s := range run.pool.sources {
			if s != nil && s.isWinner {
				main = s
				break
			}
		}
	}
	add(main)
	if run.pool != nil {
		for _, s := range run.pool.sources {
			if s == nil || s == main || s.removed || s.cand.url == "" {
				continue
			}
			if s.tier != chunkSourceTierFast && !s.isWinner {
				continue
			}
			add(s)
		}
	}
	// winner 模式源池只有胜者源，但候选列表里可能还有其它候选：不越过 winner 模式语义，
	// 仅使用源池中可用的快源。
	return out
}

// tailRaceTask 对末尾任务执行多源尾部竞速。返回 true 表示该任务已由竞速流程处理
// （胜出提交 / 失败整块重排队），调用方必须 return；false 表示条件不满足走普通 fetch。
func (run *chunkDownloadRun) tailRaceTask(task *chunkTask, mainSrc *chunkSource) bool {
	if !run.shouldTailRace(task) {
		return false
	}
	run.mu.Lock()
	if run.aborted || run.fallbackActive || task.abandoned || task.verified || task.tailRacing {
		run.mu.Unlock()
		return true
	}
	task.tailRacing = true
	task.source = mainSrc
	if mainSrc == nil {
		task.source = nil
	}
	sources := run.collectTailRaceSourcesLocked(task)
	// 额外票：主源沿用 lane 已持有的票，其余备源各占一张
	usable := make([]*chunkSource, 0, len(sources))
	extraPerm := make([]bool, 0, len(sources))
	for i, s := range sources {
		if i == 0 {
			usable = append(usable, s)
			extraPerm = append(extraPerm, false)
			continue
		}
		if !chunkQuota.acquireQuota(quotaKindA) {
			continue
		}
		usable = append(usable, s)
		extraPerm = append(extraPerm, true)
	}
	if len(usable) < 2 {
		for i := 1; i < len(extraPerm); i++ {
			if extraPerm[i] {
				chunkQuota.releaseQuota(quotaKindA)
			}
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
	run.mu.Unlock()

	results := make(chan tailRaceCopyResult, len(usable))
	for i, s := range usable {
		src := s
		perm := extraPerm[i]
		go func() {
			res := tailRaceCopyResult{src: src, extraPerm: perm}
			defer func() {
				if perm {
					chunkQuota.releaseQuota(quotaKindA)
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
			if winner == nil {
				winner = &res
				cancel() // 落败路立即取消
				// 提交胜出副本（仅校验通过者允许进入任务缓冲）
				run.commitTailRaceWinner(task, &res, start, end)
				if remaining > 0 {
					go run.drainTailRaceResults(results, remaining, *winner, task)
				} else {
					run.finishTailRaceBookkeeping(task)
				}
				return true
			}
			continue
		}
		if !res.canceled && !errors.Is(res.err, context.Canceled) {
			run.handleTailRaceSourceFailure(res.src, res.err)
		}
	}
	// 全部副本失败：不发散，重新排队该块（从起始偏移整块重下）或由可用源/回退兜底
	cancel()
	run.mu.Lock()
	delete(run.tailRaceCancels, task)
	if !run.aborted && !task.abandoned && !task.verified {
		task.tailRacing = false
		task.tailRaceTries++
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

// commitTailRaceWinner 把胜出副本提交到任务缓冲并标记已校验；若任务已终止/被作废则不提交。
func (run *chunkDownloadRun) commitTailRaceWinner(task *chunkTask, res *tailRaceCopyResult, start, end int64) {
	run.mu.Lock()
	defer run.mu.Unlock()
	if run.aborted || task.abandoned || task.verified || task.state == chunkTaskFailed {
		return
	}
	if int64(len(res.data)) != task.length() {
		return
	}
	task.buf = [][]byte{res.data}
	task.bufBytes = len(res.data)
	task.received = task.length()
	task.state = chunkTaskDone
	task.verifying = false
	task.verified = true
	task.tailRacing = false
	task.source = res.src
	task.owned = true
	if run.wsSparse != nil {
		run.wsSparse.markDone(task.index, res.digest)
	}
	run.noteSourceDeliveredLocked(res.src)
	if run.ws != nil && task.wsWorker > 0 {
		run.ws.noteProgress(task.wsWorker, 1)
	}
	run.cond.Broadcast()
	srcURL := ""
	if res.src != nil {
		srcURL = res.src.cand.url
	}
	run.s.log.Info("尾部竞速胜出（落败路立即取消，重复流量不写缓存）",
		run.labels.attrs(run.logSource, "rule", run.eff.Rule,
			"block", task.index, "block_start", start, "block_end", end,
			"candidate", truncate(srcURL, 300),
			"winner", "tail_race",
			"tail_race_sources", chunkTailRaceMaxSources)...)
}

// drainTailRaceResults 收集落败路结果：
//   - 若落败副本也完整通过校验且摘要与胜者不同 → 判该源坏（副本一致性红线）；
//   - 非取消类源错误按分类标记坏源；不做任何写入。
func (run *chunkDownloadRun) drainTailRaceResults(results <-chan tailRaceCopyResult, remaining int, winner tailRaceCopyResult, task *chunkTask) {
	for i := 0; i < remaining; i++ {
		res := <-results
		if res.err == nil {
			if res.digest != winner.digest {
				run.markSourceBad(res.src, chunkFailureContent,
					fmt.Errorf("%w: 块 %d 竞速副本摘要 %x ≠ 胜者 %x",
						errWSVerifyDuplicateMismatch, task.index, res.digest, winner.digest))
			}
			continue
		}
		if !res.canceled && !errors.Is(res.err, context.Canceled) {
			run.handleTailRaceSourceFailure(res.src, res.err)
		}
	}
	run.finishTailRaceBookkeeping(task)
}

func (run *chunkDownloadRun) finishTailRaceBookkeeping(task *chunkTask) {
	run.mu.Lock()
	if run.tailRaceCancels != nil {
		if cancel := run.tailRaceCancels[task]; cancel != nil {
			cancel()
			delete(run.tailRaceCancels, task)
		}
	}
	run.mu.Unlock()
}

// fetchTailRaceCopy 用指定源拉取整个尾块并做严格校验：
// Range 206+Content-Range 严格匹配 → HTML 判据 → 非胜者源按偏移 guard 对账 →
// wsVerifier 校验（含可选可信块摘要/VerifyFunc）。所有读入字节计入 noteRecv（含落败路）。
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
		return nil, BlockDigest{}, err
	}
	defer res.Close()
	if htmlPageContentType(res.header.Get("Content-Type")) {
		return nil, BlockDigest{}, fmt.Errorf("尾部竞速源返回 HTML 页（content-type=%s）",
			res.header.Get("Content-Type"))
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
		run.noteRecv(int64(take))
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
				run.noteRecv(int64(n))
			}
			if rerr != nil {
				if errors.Is(rerr, io.EOF) && int64(len(data)) >= length {
					break
				}
				if ctx.Err() != nil {
					return nil, BlockDigest{}, ctx.Err()
				}
				return nil, BlockDigest{}, fmt.Errorf("尾部竞速读取失败（偏移 %d）: %w", start+int64(len(data)), rerr)
			}
		}
	}
	if int64(len(data)) != length {
		return nil, BlockDigest{}, fmt.Errorf("尾部竞速块未拉满（已收 %d/%d 字节）", len(data), length)
	}
	// 跨源 guard 对账：非胜者源必须与胜者源同偏移字节一致（内容一致性红线）
	if !src.isWinner {
		guard, guardOK := run.taskGuardAt(task, start)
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
	digest, verr := run.verifier.verifyBlock(task.index, start, length, data)
	if verr != nil {
		return nil, BlockDigest{}, verr
	}
	return data, digest, nil
}

var (
	// errTailRangeUnsupported 尾部竞速源忽略 Range（回 200）。
	errTailRangeUnsupported = errors.New("尾部竞速源忽略 Range")
	// errTailBadRange 尾部竞速源 206 Content-Range 非法/不匹配。
	errTailBadRange = errors.New("尾部竞速源区间声明非法")
)

// classifyTailRaceError 把尾部竞速源错误映射为既有源失败分类（复用源池封禁口径）。
func classifyTailRaceError(err error) (chunkSourceFailure, bool) {
	switch {
	case err == nil:
		return chunkSourceFailure{}, false
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return chunkSourceFailure{}, false
	case errors.Is(err, errTailRangeUnsupported):
		return chunkFailureRangeUnsupported, true
	case errors.Is(err, errTailBadRange):
		return chunkFailureBadRange, true
	case errors.Is(err, errChunkGuardMismatch):
		return chunkFailureContent, true
	case errors.Is(err, errWSVerifyMismatch), errors.Is(err, errWSVerifyDuplicateMismatch):
		return chunkFailureVerify, true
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
