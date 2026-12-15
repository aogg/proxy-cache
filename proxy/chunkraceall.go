// chunkraceall.go —— 分片内竞速策略A（全分片、5% 先到者保留、落败立即取消）。
//
// 规则（手工记录「多源分片并发竞速[竞速策略A]」）：
//   - 分片内进度最新到达 5% 的保留后撤销其他进度慢的：实现为**先到达门槛者胜出**；
//   - 门槛 = clamp(片长 × ratio, 64KB, 4MB)（ratio 默认 0.05，配置可调）；
//   - 参与方默认 2 路（主源 + 1 备源，可配 2~3）；每路占进程账本一张票（含落败路）；
//   - 落败路立即 cancel + 关闭底层连接，只计 netRecv（run.noteRecv，已接限速器），
//     不写块缓冲、不计 netEff；
//   - 备源胜出前必须过跨源 64KB guard 对账（不一致判该源坏并换源）；
//   - 仅总开关开启（run.ab != nil）+ race-strategy-a-enabled 时生效；总开关关闭时旧
//     chunkrace.go 的 raceFirstTask 路径保持不变。
//
// 每个分片的第一个块发起一次策略A竞速（relay: 首块竞速门槛覆盖片内 5% 前缀——门槛
// 超过块长时按块长截断，后续块由工作窃取/尾竞速继续并行）；B 级同样支持。

package proxy

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"
)

// abRacePath 一条竞速路的状态。
type abRacePath struct {
	src      *chunkSource
	which    int // 0 = 主源，>0 = 备源序号
	ticket   *quotaTicket
	extra    bool // 是否备源（需要归还 src.active + ticket）
	released atomic.Bool
}

// pickABRaceBackupsLocked 挑选竞速备源（run.mu 下调用）：排除主源、已剔除、冷却中、
// 慢层、已达快层单源上限的源；最多 n 个。
func (run *chunkDownloadRun) pickABRaceBackupsLocked(main *chunkSource, n int) []*chunkSource {
	if run.pool == nil || n <= 0 {
		return nil
	}
	now := time.Now()
	var out []*chunkSource
	for _, s := range run.pool.sources {
		if s == nil || s == main || s.removed {
			continue
		}
		if s.tier != chunkSourceTierFast {
			continue
		}
		if s.active >= run.fastPerSource {
			continue
		}
		if run.sourceSlowCoolingLocked(s, now) {
			continue
		}
		out = append(out, s)
		if len(out) >= n {
			break
		}
	}
	return out
}

// raceShardTask 尝试对任务所属分片执行竞速策略A。返回 true = 本任务已由竞速流程处理
// （完成/重新排队/失败），调用方必须 return；false = 不适用（继续走普通 fetchTask）。
func (run *chunkDownloadRun) raceShardTask(task *chunkTask, mainSrc *chunkSource, useWinner bool) bool {
	ab := run.ab
	if ab == nil || !ab.raceEnabled || task == nil || mainSrc == nil {
		return false
	}
	// 暂停/终止中的 B 不再发起新竞速
	if run.isPausedB() || run.isAborted() {
		return false
	}
	// 只有分片首块发起一次竞速（后续块由普通调度/窃取/尾竞速处理）
	var sh *chunkShard
	var shLen int64
	run.mu.Lock()
	if ab.shards == nil {
		run.mu.Unlock()
		return false
	}
	si := task.shardIndex
	if si < 0 || si >= len(ab.shards) {
		run.mu.Unlock()
		return false
	}
	sh = ab.shards[si]
	if sh == nil || sh.raced || task.received != 0 {
		run.mu.Unlock()
		return false
	}
	if len(sh.blocks) > 0 && sh.blocks[0] != nil && task != sh.blocks[0] {
		run.mu.Unlock()
		return false
	}
	// 若分片被 reslice 缩到不含首块了，跳过
	if task.start < sh.start || task.start > sh.end {
		run.mu.Unlock()
		return false
	}
	shLen = sh.length()
	sh.raced = true
	backupN := ab.raceSources - 1
	if backupN < 0 {
		backupN = 0
	}
	backups := run.pickABRaceBackupsLocked(mainSrc, backupN)
	kind := run.abQuotaKindLocked()
	// 预占备源活跃计数与账本票（拿不到票就不开该备路，绝不超过账本上限）
	var paths []*abRacePath
	for _, b := range backups {
		ticket, ok := chunkQuota.acquireQuotaTicket(kind)
		if !ok {
			break
		}
		b.active++
		paths = append(paths, &abRacePath{src: b, ticket: ticket, extra: true})
	}
	run.mu.Unlock()
	// 归还辅助：关闭流并释放备源票/active（幂等）
	releasePath := func(p *abRacePath, st *chunkStream) {
		if st != nil && st.res != nil {
			st.res.Close()
		}
		if p != nil && p.extra && p.released.CompareAndSwap(false, true) {
			run.mu.Lock()
			if p.src != nil && p.src.active > 0 {
				p.src.active--
			}
			run.mu.Unlock()
			p.ticket.release()
		}
	}
	if len(paths) == 0 {
		// 无可参与竞速的备源（或账本无余量）：退化为普通拉取（不重复流量）
		run.mu.Lock()
		sh.raced = false
		run.mu.Unlock()
		return false
	}

	threshold := shardRaceThreshold(shLen, ab.raceRatio)
	if threshold > task.length() {
		threshold = task.length()
	}
	if threshold <= 0 {
		// 恢复 raced 标记但走普通流程
		run.mu.Lock()
		sh.raced = false
		run.mu.Unlock()
		for _, p := range paths {
			releasePath(p, nil)
		}
		return false
	}

	// 竞速上下文：A 到达抢占 B 时由 preemptForA 取消（立即关闭备路/落败路）。
	raceCtx, cancelRace := context.WithCancel(context.Background())
	cancelID := run.registerABRaceCancel(func() { cancelRace() })
	defer func() {
		cancelRace()
		run.unregisterABRaceCancel(cancelID)
	}()

	// 主路流：首块允许接管胜者既有连接（快速出首字节，不额外建连）
	mainStream, _, mainErr := run.openTaskStream(task, task.start, mainSrc, useWinner)
	results := make(chan raceReadResult, len(paths)+1)
	// 主路读取协程
	run.abRaceWG.Add(1)
	go func() {
		defer run.abRaceWG.Done()
		if mainErr != nil {
			results <- raceReadResult{which: 0, err: mainErr}
			return
		}
		prefix, err := run.readRacePrefix(mainStream, threshold)
		results <- raceReadResult{which: 0, prefix: prefix, stream: mainStream, err: err}
	}()
	// 备路协程（顺序启动，每路独立源配置/严格 Range 校验/HTML 判据）
	for i, p := range paths {
		p.which = i + 1
		path := p
		backupCtx, cancelBackup := context.WithCancel(raceCtx)
		run.abRaceWG.Add(1)
		go func(which int, streamResCh chan raceReadResult) {
			defer run.abRaceWG.Done()
			defer cancelBackup()
			st, err := run.openRaceStream(backupCtx, task, path.src)
			if err != nil {
				results <- raceReadResult{which: which, err: err}
				return
			}
			if verr := validateChunkRange(st.res.status, st.res.header, task.start, task.end, run.total); verr != nil {
				st.res.Close()
				results <- raceReadResult{which: which, err: verr}
				return
			}
			if htmlPageContentType(st.res.header.Get("Content-Type")) {
				st.res.Close()
				results <- raceReadResult{which: which, err: fmt.Errorf("竞速备源返回 HTML 页")}
				return
			}
			prefix, rerr := run.readRacePrefix(st, threshold)
			results <- raceReadResult{which: which, prefix: prefix, stream: st, err: rerr}
		}(path.which, results)
	}

	// 等待第一路达到门槛；备源失败只剔除该备源（主源继续），绝不整体回退。
	totalPaths := len(paths) + 1
	remaining := totalPaths
	var winner *raceReadResult
	var winnerPath *abRacePath
	var winnerStream *chunkStream
	loserBytes := int64(0)
	for remaining > 0 {
		r := <-results
		remaining--
		if r.err == nil && int64(len(r.prefix)) >= threshold {
			// 备源胜出必须过 64KB guard 对账
			if r.which > 0 {
				guard, guardOK := run.taskGuardAt(task, task.start)
				if guardOK && len(guard) > 0 && !run.guardMatchesAt(task, task.start, r.prefix) {
					run.markSourceBad(paths[r.which-1].src, chunkFailureContent, errChunkGuardMismatch)
					loserBytes += int64(len(r.prefix))
					releasePath(paths[r.which-1], r.stream)
					continue
				}
			}
			winner = &r
			winnerStream = r.stream
			if r.which > 0 {
				winnerPath = paths[r.which-1]
			}
			break
		}
		if r.err != nil {
			loserBytes += int64(len(r.prefix))
			if r.which > 0 {
				// 备源失败只剔除该备源（主源继续）；立即关闭流并归还票/active（幂等）
				run.markSourceBad(paths[r.which-1].src, chunkFailureRaceBackup, r.err)
				releasePath(paths[r.which-1], r.stream)
			} else if r.stream != nil && r.stream.res != nil {
				// 主源失败：关闭主源流，避免泄漏
				run.detachTaskRes(task, r.stream.res)
				r.stream.res.Close()
			}
			continue
		}
		// 未达门槛即结束（提前 EOF/读出错以外）：丢弃该路并释放备源资源
		loserBytes += int64(len(r.prefix))
		if r.which > 0 {
			releasePath(paths[r.which-1], r.stream)
		} else if r.stream != nil && r.stream.res != nil {
			run.detachTaskRes(task, r.stream.res)
			r.stream.res.Close()
		}
	}
	// 取消其余竞速路并异步 drain（关闭流 + 释放备源票/active；落败字节已计入 netRecv）
	cancelRace()
	winnerWhich := -1
	if winner != nil {
		winnerWhich = winner.which
	}
	run.abRaceWG.Add(1)
	go func(rem int, winnerWhich int, winnerStream *chunkStream) {
		defer run.abRaceWG.Done()
		for rem > 0 {
			r := <-results
			rem--
			if r.which > 0 && winnerWhich != r.which {
				releasePath(paths[r.which-1], r.stream)
				continue
			}
			if r.which == 0 && r.stream != nil && r.stream != winnerStream {
				if r.stream.res != nil {
					r.stream.res.Close()
				}
			}
		}
	}(remaining, winnerWhich, winnerStream)

	if winner == nil {
		// 全部竞速路失败：关闭主路，归还备源票；主源错误按普通失败/重排处理。
		if mainStream != nil {
			run.detachTaskRes(task, mainStream.res)
			mainStream.res.Close()
		}
		for _, p := range paths {
			if p != winnerPath {
				releasePath(p, nil)
			}
		}
		run.mu.Lock()
		sh.raced = false
		run.mu.Unlock()
		if mainErr != nil {
			if run.handleSourceTaskFailure(task, mainSrc, mainErr, chunkFailureConnect) {
				return true
			}
		}
		run.requeueTask(task)
		return true
	}

	// 记录落败字节（netRecv 已由 readRacePrefix 计入；这里只做观测汇总）
	run.mu.Lock()
	ab.raceLoserBytes += loserBytes
	run.mu.Unlock()

	chosenSrc := mainSrc
	chosenStream := winnerStream
	if winner.which > 0 {
		chosenSrc = winnerPath.src
		// 关闭主源连接（若已打开）
		if mainStream != nil && mainStream.res != nil {
			run.detachTaskRes(task, mainStream.res)
			mainStream.res.Close()
		}
		// 主路 winnerStream 不算（上面已关闭）
	} else if mainStream != nil && mainStream.res != nil {
		// 主源胜出：任务连接保持登记（后续 readTask/finish 关闭）
		run.mu.Lock()
		task.res = mainStream.res
		run.mu.Unlock()
	}
	if chosenStream == nil {
		chosenStream = mainStream
	}
	run.s.log.Info("竞速策略A保留先到的一路（落败路立即取消，重复流量只计 netRecv 并受全局限速）",
		run.labels.attrs(run.logSource, "rule", run.eff.Rule,
			"mode", run.sourcesMode, "shard", task.shardIndex,
			"block", task.index, "race", true,
			"winner", raceWhichDesc(winner.which),
			"bytes", len(winner.prefix), "threshold", threshold,
			"loser_bytes", loserBytes,
			"candidate", truncate(chosenSrc.cand.url, 300))...)

	// 胜者前缀写入块缓冲（按绝对偏移）；后续从当前偏移续拉同一块
	if err := run.appendBlock(task, winner.prefix); err != nil {
		if chosenStream != nil && chosenStream.res != nil {
			run.detachTaskRes(task, chosenStream.res)
			chosenStream.res.Close()
		}
		if winnerPath != nil {
			releasePath(winnerPath, nil)
		}
		if errors.Is(err, errChunkAborted) || errors.Is(err, errChunkAbandoned) {
			return true
		}
		run.fail(err)
		return true
	}
	// 胜出后的清理/归还：备源胜者读完整个块后释放票；主源胜者归还所有备源票。
	finishWinner := func() {
		if chosenStream != nil && chosenStream.res != nil {
			run.detachTaskRes(task, chosenStream.res)
			chosenStream.res.Close()
		}
		if winnerPath != nil {
			releasePath(winnerPath, nil)
		}
	}
	if run.taskReceived(task) >= run.taskLength(task) {
		finishWinner()
		run.finishTask(task, chosenSrc)
		return true
	}
	readErr := run.readTask(task, chosenSrc, chosenStream)
	finishWinner()
	if readErr == nil {
		if run.taskReceived(task) >= run.taskLength(task) {
			run.finishTask(task, chosenSrc)
			return true
		}
		readErr = fmt.Errorf("竞速胜出后未拉满（已收 %d/%d 字节）",
			run.taskReceived(task), run.taskLength(task))
	}
	if errors.Is(readErr, errChunkAborted) || errors.Is(readErr, errChunkAbandoned) {
		return true
	}
	if errors.Is(readErr, errChunkPaused) {
		// B 被 A 抢占暂停：保留已收前缀（requeue 不标坏源、不计失败）
		run.requeueTask(task)
		return true
	}
	if errors.Is(readErr, errChunkYield) || errors.Is(readErr, errChunkSourcePruned) {
		run.requeueTask(task)
		return true
	}
	if errors.Is(readErr, errChunkSlowShard) {
		var slowErr *chunkSlowShardError
		var obs *chunkSlowObservation
		if errors.As(readErr, &slowErr) && slowErr != nil {
			obs = &slowErr.obs
		}
		run.handleSlowShard(task, chosenSrc, obs)
		return true
	}
	if run.handleSourceTaskFailure(task, chosenSrc, readErr, chunkFailureRead) {
		return true
	}
	run.requeueTask(task)
	return true
}
