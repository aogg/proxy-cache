// chunkrace.go —— 首分片竞速（手工记录「竞速策略A」的最小可用版）：
//
// 开启 chunked-download-shard-race 后，**首分片**（0 号片，仍优先接管胜者既有连接）在主源
// 之外再起 1 个备源并行拉同一区间：两路各读「片内 5%」（不足 64KB 按 64KB）作为判定门槛，
// 先推进到门槛的保留，另一路立即关闭连接。备源胜出时还要先过跨源 guard 对账（前 64KB
// 与胜者同偏移逐字节比较）——重复流量只计带宽，绝不写缓存、只以先到者为准。
//
// 为什么只做首分片：首片是「出首字节」的关键路径，收益最直接；后续片已经有分片计划 +
// 多源分配，再叠加竞速会让重复流量与取消逻辑的复杂度成倍上升（手工记录允许先做最小版）。
// 竞速的备源失败（200/HTML/guard 不一致）只剔除该备源，主源继续——绝不因为备源坏而回退。

package proxy

import (
	"context"
	"errors"
	"fmt"
	"io"
)

// chunkFailureRaceBackup 首分片竞速的**备源**失败：只剔除这个备份，绝不因此回退主源并发
// （竞速多出来的是一路可选备份，它的失败不代表整体数据通路退化 → window=false）。
var chunkFailureRaceBackup = chunkSourceFailure{reason: chunkSourceReasonReadFailure}

// chunkRaceMinBytes 竞速判定门槛的下限：片内 5% 不足 64KB 时按 64KB（至少覆盖 guard 长度，
// 避免备源胜出后还要为对账额外读一段）。
const chunkRaceMinBytes = chunkGuardBytes

// chunkRaceMaxBytes 竞速判定门槛的内存上界：单路前缀缓冲不超过 4MB（首片默认 3MB，
// 5% 只有约 150KB；即使首片配置到 100MB，也只读 4MB 就判定）。
const chunkRaceMaxBytes = 4 << 20

// raceReadResult 一路竞速读取的结果。
type raceReadResult struct {
	// which 0 = 主源（胜者既有连接），1 = 备源。
	which int
	// prefix 已读到的前缀字节（达到门槛时 = 门槛长度）。
	prefix []byte
	// stream 该路的数据通道（失败时为 nil/已关闭）。
	stream *chunkStream
	// err 读取/打开失败原因。
	err error
	// sourceFault 是否为该源自身问题（能力/内容/读失败）；guard 不可用/取消/暂停为 false。
	sourceFault bool
	// kind 源失败分类（sourceFault=true 时有效）。
	kind chunkSourceFailure
	// guardUnavailable 严格引擎下非胜者源拿不到跨源 guard（非源坏但必须拒绝该路）。
	guardUnavailable bool
	// canceled 该路因上下文取消/暂停中止（绝不当源失败）。
	canceled bool
}

// pickRaceBackupLocked 找一个可参与首片竞速的备源（run.mu 下调用）：
// 排除主源本身、已剔除源、已达单源在飞上限的源。没有则返回 nil。
func (run *chunkDownloadRun) pickRaceBackupLocked(mainSrc *chunkSource) *chunkSource {
	if run.pool == nil || len(run.pool.sources) == 0 {
		return nil
	}
	for _, s := range run.pool.sources {
		if s == mainSrc || s.removed {
			continue
		}
		// 竞速备源必须来自快层（慢源连常规派片都不允许，更不能拿来竞速首片）。
		if s.tier != chunkSourceTierFast {
			continue
		}
		if s.active >= run.fastPerSource {
			continue
		}
		return s
	}
	return nil
}

// raceFirstTask 尝试对首分片做竞速。返回 true = 本任务已由竞速流程处理（完成 / 失败 /
// 重新排队），调用方必须 return；false = 竞速不适用（未开启 / 无备源 / 状态不允许），
// 调用方照常走普通 fetchTask。
func (run *chunkDownloadRun) raceFirstTask(task *chunkTask, mainSrc *chunkSource) bool {
	if !run.shardRace || !run.eff.ChunkedSourcesMulti() || task == nil || task.index != 0 {
		return false
	}
	if mainSrc == nil || !mainSrc.isWinner || run.winner == nil {
		return false
	}
	run.mu.Lock()
	backup := run.pickRaceBackupLocked(mainSrc)
	if backup != nil {
		backup.active++
	}
	run.mu.Unlock()
	if backup == nil {
		return false
	}
	defer func() {
		run.mu.Lock()
		if backup.active > 0 {
			backup.active--
		}
		run.mu.Unlock()
	}()
	// P0-3 账本红线：竞速备源同样占一条真实上游 socket，必须计票——不占票就会出现
	// 「账面 40、实际 80」。拿不到票就**不竞速**（返回 false 走普通 fetchTask，主源照常
	// 由已有 lane 拉取），绝不因账本而阻塞游标。票在竞速流程返回时归还（落败路此刻已被
	// cancel，最多再有一个 goroutine 在关闭 socket，重叠窗口可忽略）。
	if !chunkQuota.acquireQuota(quotaKindA) {
		run.s.log.Debug("首分片竞速跳过备源（进程级在飞账本无余票）",
			run.labels.attrs(run.logSource, "rule", run.eff.Rule,
				"quota_used", chunkQuota.snapshot().used,
				"quota_max", chunkQuota.snapshot().max)...)
		return false
	}
	defer chunkQuota.releaseQuota(quotaKindA)

	mainStream := run.takeWinnerStream(task)
	if mainStream == nil {
		return false
	}
	threshold := task.length() * 5 / 100
	if threshold < chunkRaceMinBytes {
		threshold = chunkRaceMinBytes
	}
	if threshold > task.length() {
		threshold = task.length()
	}
	if threshold > chunkRaceMaxBytes {
		threshold = chunkRaceMaxBytes
	}
	results := make(chan raceReadResult, 2)
	// 主路：胜者既有连接（已在指定偏移的顺序流上）
	go func() {
		prefix, err := run.readRacePrefix(task, mainStream, threshold)
		results <- raceReadResult{which: 0, prefix: prefix, stream: mainStream, err: err}
	}()
	// 备路：另一个源的 Range 请求（用自己的候选连接配置）
	backupCtx, cancelBackup := context.WithCancel(run.runContext())
	defer cancelBackup()
	go func() {
		st, err := run.openRaceStream(backupCtx, task, backup)
		if err != nil {
			results <- raceReadResult{which: 1, err: err}
			return
		}
		if verr := validateChunkRange(st.res.status, st.res.header, task.start, task.end, run.total); verr != nil {
			st.res.Close()
			results <- raceReadResult{which: 1, err: verr}
			return
		}
		prefix, rerr := run.readRacePrefix(task, st, threshold)
		results <- raceReadResult{which: 1, prefix: prefix, stream: st, err: rerr}
	}()

	var winner *raceReadResult
	secondConsumed := false
	for i := 0; i < 2; i++ {
		r := <-results
		if r.err == nil && int64(len(r.prefix)) >= threshold {
			winner = &r
			break
		}
		// 失败/未达门槛：如果是备源且显然是源的问题，立即剔除备源（主源继续）。
		// 备源失败只说明这个备份用不上，绝不因此回退主并发（window=false）。
		if r.which == 1 && r.err != nil &&
			!errors.Is(r.err, errChunkPaused) && !errors.Is(r.err, errChunkAborted) &&
			!errors.Is(r.err, errRateLimitCanceled) && !errors.Is(r.err, context.Canceled) &&
			!errors.Is(r.err, context.DeadlineExceeded) {
			run.markSourceBad(backup, chunkFailureRaceBackup, r.err)
		}
	}
	if winner == nil {
		// 两路都没达到门槛：主路失败时按源失败处理（是否剔除/回退由 handle 决定）。
		// 这里的错误无法区分「建连失败」与「读中途失败」，按非窗口失败处理——绝不能因为
		// 一次竞速没跑起来就当网络退化降并发。
		run.detachTaskRes(task, mainStream.res)
		mainStream.res.Close()
		if !run.handleSourceTaskFailure(task, mainSrc, fmt.Errorf("首分片竞速两路均未达门槛"), chunkFailureConnect) {
			run.requeueTask(task)
		}
		return true
	}

	// 备源胜出：先做 guard 对账（备源流的前 64KB 必须与胜者**同偏移**字节一致），不一致则
	// 丢弃备源、等主路。竞速只发生在首分片的首次尝试（received==0），对账偏移 = 片起点；
	// 这里仍按偏移取 guard（taskGuardAt），与换源续拉共用同一套「按偏移对账」逻辑。
	if winner.which == 1 {
		_, _, received := run.taskSnapshot(task)
		guard, guardOK := run.taskGuardAt(task, task.start)
		if received == 0 && guardOK && len(guard) > 0 && !run.guardMatchesAt(task, task.start, winner.prefix) {
			run.s.log.Warn("首分片竞速备源与胜者内容不一致，放弃备源并保留主源",
				run.labels.attrs(run.logSource, "rule", run.eff.Rule,
					"candidate", truncate(backup.cand.url, 300),
					"shard", task.index, "range_start", task.start,
					"guard_bytes", len(guard), "guard", "mismatch",
					"reason", chunkSourceReasonGuardMismatch)...)
			winner.stream.res.Close()
			// 确认的内容不一致：计入窗口失败（与 fetchTask 的对账路径同一口径）
			run.markSourceBad(backup, chunkFailureContent, errChunkGuardMismatch)
			// 等主路结果；主路若也失败则按主源失败处理
			mainRes := <-results
			secondConsumed = true
			if mainRes.err != nil || int64(len(mainRes.prefix)) < threshold {
				run.detachTaskRes(task, mainStream.res)
				mainStream.res.Close()
				run.handleSourceTaskFailure(task, mainSrc,
					fmt.Errorf("首分片竞速主路失败: %v", mainRes.err), chunkFailureRead)
				run.requeueTask(task)
				return true
			}
			winner = &mainRes
		}
	}
	// 收掉落败一路（主源胜出时取消备源；备源胜出时关闭胜者既有连接）。
	// 另一路最多再产生一条结果（channel 带缓冲），由后台协程取走并关闭其连接，
	// 绝不让竞速失败的连接泄漏。
	cancelBackup()
	if !secondConsumed {
		go func() {
			r := <-results
			if r.stream != nil && (winner == nil || r.stream != winner.stream) {
				r.stream.res.Close()
			}
		}()
	}

	chosenSrc := mainSrc
	if winner.which == 1 {
		chosenSrc = backup
		run.detachTaskRes(task, mainStream.res)
		mainStream.res.Close()
	}
	run.s.log.Info("首分片竞速保留先到的一路（另一路立即取消，重复流量不写缓存）",
		run.labels.attrs(run.logSource, "rule", run.eff.Rule,
			"mode", run.sourcesMode, "shard", task.index,
			"race", true, "winner", raceWhichDesc(winner.which),
			"bytes", len(winner.prefix), "threshold", threshold,
			"candidate", truncate(chosenSrc.cand.url, 300))...)
	if err := run.appendBlock(task, winner.prefix); err != nil {
		winner.stream.res.Close()
		run.fail(err)
		return true
	}
	if run.taskReceived(task) >= run.taskLength(task) {
		winner.stream.res.Close()
		run.finishTask(task, chosenSrc)
		return true
	}
	readErr := run.readTask(task, chosenSrc, winner.stream)
	winner.stream.res.Close()
	if readErr == nil {
		if run.taskReceived(task) >= run.taskLength(task) {
			run.finishTask(task, chosenSrc)
			return true
		}
		readErr = fmt.Errorf("首分片竞速胜出后未拉满（已收 %d/%d 字节）",
			run.taskReceived(task), run.taskLength(task))
	}
	// 与源无关的终止/作废/让路：只能 requeue 或退出，绝不判源坏
	if errors.Is(readErr, errChunkAborted) || errors.Is(readErr, errChunkAbandoned) {
		return true
	}
	if errors.Is(readErr, errChunkYield) {
		run.requeueTask(task)
		return true
	}
	// 慢分片看门狗（chunkslow.go）：竞速胜出的一路中途变慢，同样按「换源续拉」处理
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

// openRaceStream 为竞速备源开一条 Range 流（用该源自己的候选连接配置；不登记进 task.res，
// 由竞速流程自己关闭——登记会让 abortAll 与竞速流程重复关闭同一个连接）。
func (run *chunkDownloadRun) openRaceStream(ctx context.Context, task *chunkTask, src *chunkSource) (*chunkStream, error) {
	offset := task.start + task.received
	rangeHeader := fmt.Sprintf("bytes=%d-%d", offset, task.end)
	res, err := run.s.startUpstream(ctx, run.r, src.cand, run.eff, rangeHeader, nil, nil)
	if err != nil {
		return nil, err
	}
	return &chunkStream{res: res, body: res.body, wd: res.wd, first: res.first, eof: res.eof}, nil
}

// readRacePrefix 从一条分片流读出门槛长度的前缀（不写入 task 缓冲；由胜者决定后再提交）。
//
// P0-1：竞速**两路**的判定前缀都是从上游 socket 真实读入的字节（落败路也一样），必须
// 计入 netRecv/窗口速率——旧实现走 readRacePrefix 直读 stream.body，一个字节都没进计数，
// 正是手工记录「两路各 500KiB、只认 500KiB」指出的洞。
func (run *chunkDownloadRun) readRacePrefix(task *chunkTask, stream *chunkStream, threshold int64) ([]byte, error) {
	buf := make([]byte, 0, int(threshold))
	if len(stream.first) > 0 {
		take := int64(len(stream.first))
		if take > threshold {
			take = threshold
		}
		buf = append(buf, stream.first[:take]...)
		stream.first = stream.first[take:]
		// 首块已在 readProbeFirst 唯一完成 netRecv 计量+限速；这里只更新本层/窗口统计。
		run.noteRunRecvPrecounted(take)
		run.abNoteRacePrefixProgress(task, int64(len(buf)))
	}
	if int64(len(buf)) >= threshold {
		return buf, nil
	}
	if stream.body == nil {
		return buf, io.ErrUnexpectedEOF
	}
	pr := &progressReader{r: stream.body, wd: stream.wd}
	for int64(len(buf)) < threshold {
		readSize := threshold - int64(len(buf))
		if readSize > chunkReadBufSize {
			readSize = chunkReadBufSize
		}
		tmp := make([]byte, int(readSize))
		n, err := pr.Read(tmp)
		if n > 0 {
			buf = append(buf, tmp[:n]...)
			// 唯一读点计量+限速；取消必须中止竞速读取（不把未消费限速/已取消字节提交）。
			if terr := run.noteRecv(int64(n)); terr != nil {
				return buf, run.mapRunRecvErr(terr)
			}
			run.abNoteRacePrefixProgress(task, int64(len(buf)))
		}
		if err != nil {
			if int64(len(buf)) >= threshold {
				return buf, nil
			}
			return buf, err
		}
	}
	return buf, nil
}

// raceWhichDesc 竞速胜出方的人类可读描述（日志 winner 字段）。
func raceWhichDesc(which int) string {
	if which == 1 {
		return "backup_source"
	}
	return "winner_stream"
}
