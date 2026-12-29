// reslice.go —— A 级卡顿判定与再分片（手工记录「[A级目标]卡顿时」）。
//
// 判定条件（同时成立，仅 A 级 run 生效，B 不触发）：
//  1. 客户端进度 c=run.next 落在某原定分片内；
//  2. 平均速度可用：1s 窗口采样、至少 3 个有效样本（参考 aria2）；连续 2 个窗口零增长
//     判为停滞（客户端不读/暂停，非上游慢）→ 不再分片、不换源；
//  3. 片速 v_k 低于阈值：默认（chunked-download-a-slow-share-normalize=true）按公平份额
//     v_k < ratio × v_avg / lanes_eff 判定（多路并发时每片天然只有总平均的 1/lanes，按单路
//     公平份额比较；单路时等价字面 ratio × v_avg）；显式 false 切回字面 v_k < ratio × v_avg；
//     ratio 默认 0.60；<30%（a-severe-ratio）记严重慢速日志；
//  3.5 客户端确实空等该分片上游数据（游标 driver 无缓冲/未完成/分片数据未就绪）才判定：
//     游标所在 driver 任务已有缓冲字节（bufBytes>0）、该任务已完成/已校验/校验中，或该
//     分片全部块已有数据（客户端正在消费缓冲/数据已就绪）时绝不触发；v_shard==0 仅在
//     游标确实空等且非客户端停滞（stalledWindows<2）时才可视为慢；
//  4. 5 秒预估公式：v_pred=min(v_k, v_avg/lanes_eff)（lanes_eff≥1），c5=c+ceil(5s×v_pred)；
//     新分片起点 R0 按 planStart/blockSize 理论块网格向上对齐（不保证与竞速放大首块后
//     旧任务的实际边界对齐），第二新片起点 R1=R0+常规片大小；原片收缩到
//     min(原终点, R1-1)，即原片下载到第 2 个新分片开始位置停止；
//  5. 防抖：每 run 最多 maxReslice（默认 2）次，间隔 ≥ reslice-min-interval（默认 3s）。
//
// 合并去重：新网格与原片重叠区可能同时下载；合并游标仍按 run.next 严格有序输出，重复
// 到达的字节在 trimDuplicateTasksLocked 中按绝对偏移丢弃并计入冗余（netRecv-netEff），
// 绝不重复写客户端/缓存，也不触发越界错误。

package proxy

import (
	"math"
	"time"
)

// clientProgressSampler A 级客户端进度/平均速度采样器（1s 窗口，≥3 样本可用）。
type clientProgressSampler struct {
	// windowStart 当前采样窗口起点。
	windowStart time.Time
	// lastClient 上一窗口结束时客户端已交付字节（run.next）。
	lastClient int64
	// lastShardRecv 上一窗口结束时游标所在分片累计接收字节。
	lastShardRecv int64
	// samples 有效速度样本数（客户端有推进的窗口）。
	samples int
	// recent 最近若干窗口的客户端速率（bytes/s），用于平均速度。
	recent []float64
	// avgBps 平均速度（recent 均值）。
	avgBps float64
	// lastShardBps 最近一窗口游标分片接收速率（bytes/s）。
	lastShardBps float64
	// stalledWindows 连续零增长窗口数（≥2 判停滞）。
	stalledWindows int
}

// observe 喂入一次窗口采样（纯函数，供单测直接验证）：
//   - delivered 当前客户端已交付绝对偏移；
//   - shardReceived 当前游标分片累计接收字节；
//   - avgWindow 采样窗口（默认 1s）；返回本窗口客户端速率与片速率。
func (s *clientProgressSampler) observe(delivered, shardReceived int64, now time.Time, avgWindow time.Duration) (clientBps, shardBps float64) {
	if avgWindow <= 0 {
		avgWindow = time.Second
	}
	if s.windowStart.IsZero() {
		s.windowStart = now
		s.lastClient = delivered
		s.lastShardRecv = shardReceived
		return 0, 0
	}
	elapsed := now.Sub(s.windowStart)
	if elapsed < avgWindow {
		return 0, 0
	}
	secs := elapsed.Seconds()
	clientDelta := delivered - s.lastClient
	shardDelta := shardReceived - s.lastShardRecv
	if clientDelta < 0 {
		clientDelta = 0
	}
	if shardDelta < 0 {
		shardDelta = 0
	}
	clientBps = float64(clientDelta) / secs
	shardBps = float64(shardDelta) / secs
	if clientDelta <= 0 {
		s.stalledWindows++
	} else {
		s.stalledWindows = 0
		s.samples++
		s.recent = append(s.recent, clientBps)
		if len(s.recent) > 8 {
			s.recent = s.recent[len(s.recent)-8:]
		}
		sum := 0.0
		for _, v := range s.recent {
			sum += v
		}
		s.avgBps = sum / float64(len(s.recent))
	}
	s.lastClient = delivered
	s.lastShardRecv = shardReceived
	s.lastShardBps = shardBps
	s.windowStart = now
	return clientBps, shardBps
}

// avgAvailable 平均速度样本数是否达到可用阈值。
func (s *clientProgressSampler) avgAvailable(need int) bool {
	if need <= 0 {
		need = 3
	}
	return s.samples >= need && s.avgBps > 0
}

// findShardAtLocked 返回覆盖绝对偏移 off 的存活分片（优先最高代数/reslice 新片；
// run.mu 下调用）。
func (run *chunkDownloadRun) findShardAtLocked(off int64) (int, *chunkShard) {
	ab := run.ab
	if ab == nil {
		return -1, nil
	}
	bestIdx := -1
	var best *chunkShard
	for i := len(ab.shards) - 1; i >= 0; i-- {
		sh := ab.shards[i]
		if sh == nil || sh.end < sh.start {
			continue
		}
		if off >= sh.start && off <= sh.end {
			if best == nil || sh.gen > best.gen {
				bestIdx, best = i, sh
			}
		}
	}
	return bestIdx, best
}

// resliceLocalProgressLocked 按当前游标找到分片并返回 (idx, shard, shardRecv)。
func (run *chunkDownloadRun) resliceLocalProgressLocked() (int, *chunkShard, int64) {
	idx, sh := run.findShardAtLocked(run.next)
	if sh == nil {
		return -1, nil, 0
	}
	return idx, sh, sh.received
}

// resliceCursorReadyForSlowLocked 游标是否真的在空等该分片的上游数据（run.mu 下调用）：
// 返回 ok=true 才允许继续按「分片慢」判定再分片；ok=false 表示客户端在消费缓冲或数据
// 已就绪（含 reason 便于测试/排障），此时不得触发再分片：
//   - 游标所在 driver 任务已有缓冲字节（bufBytes>0）→ 客户端在消费缓冲，不是等上游；
//   - driver 任务已完成/已校验/校验中/回退单流 → 数据已就绪，不得再分片；
//   - driver 任务尚未被领取（pending）或已失败 → 还没在等上游 / 终态；
//   - 该分片全部块已有数据（缓冲/读满/校验中/已校验）→ 整片数据已就绪。
func (run *chunkDownloadRun) resliceCursorReadyForSlowLocked(sh *chunkShard) (bool, string) {
	driver := run.taskAtLocked(run.next)
	if driver == nil {
		return false, "no_driver"
	}
	if driver.bufBytes > 0 {
		return false, "driver_buffered"
	}
	if driver.verified || driver.state == chunkTaskDone || driver.state == chunkTaskVerifying {
		return false, "driver_done"
	}
	if driver.fallbackStream {
		return false, "fallback_stream"
	}
	if driver.state == chunkTaskPending || driver.state == chunkTaskFailed {
		return false, "not_waiting_upstream"
	}
	if run.shardAllBlocksHaveDataLocked(sh) {
		return false, "shard_data_ready"
	}
	return true, ""
}

// shardAllBlocksHaveDataLocked 分片内全部存活块是否都已有数据（run.mu 下调用）：
// 任一块有缓冲字节 / 已读满 / 校验中 / 已校验 / 已完成即视为该块有数据；存在一块既无
// 缓冲也未读满/未校验则整片尚未就绪。已作废或已落在分片收缩后终点之外的块不计入。
func (run *chunkDownloadRun) shardAllBlocksHaveDataLocked(sh *chunkShard) bool {
	if sh == nil || len(sh.blocks) == 0 {
		return false
	}
	checked := 0
	for _, t := range sh.blocks {
		if t == nil || t.abandoned || t.start > sh.end {
			continue
		}
		checked++
		if t.bufBytes > 0 || t.received >= t.length() || t.verified ||
			t.state == chunkTaskDone || t.state == chunkTaskVerifying || t.state == chunkTaskFailed {
			continue
		}
		return false
	}
	return checked > 0
}

// resliceTick A 级卡顿采样/判定/再分片入口（merge 周期调用；仅 A 级 + 总开关 + 子开关）：
// 采样与判定在 run.mu 下完成，应用再分片后唤醒等待方。返回是否执行了再分片。
func (run *chunkDownloadRun) resliceTick(now time.Time) bool {
	ab := run.ab
	if ab == nil || !ab.resliceEnabled {
		return false
	}
	run.mu.Lock()
	if run.aborted || ab.done || ab.level != levelA || run.next > run.planEnd {
		run.mu.Unlock()
		return false
	}
	if !ab.sampler.windowStart.IsZero() && now.Sub(ab.sampler.windowStart) < run.abAvgWindow() {
		run.mu.Unlock()
		return false
	}
	idx, sh, shRecv := run.resliceLocalProgressLocked()
	if sh == nil {
		run.mu.Unlock()
		return false
	}
	clientBps, shardBps := ab.sampler.observe(run.next, shRecv, now, run.abAvgWindow())
	_ = clientBps
	// 停滞判定：连续 2 个零增长窗口不触发再分片（客户端不读，非上游慢）。
	if ab.sampler.stalledWindows >= 2 {
		if ab.lastProgressNote.IsZero() || now.Sub(ab.lastProgressNote) >= 2*time.Second {
			ab.lastProgressNote = now
			run.s.log.Info("A级停滞（客户端进度不推进，不触发再分片）",
				run.labels.attrs(run.logSource, "rule", run.eff.Rule,
					"shard", sh.index, "cursor", run.next,
					"stalled_windows", ab.sampler.stalledWindows)...)
		}
		run.mu.Unlock()
		return false
	}
	// 只在「客户端确实在空等该分片上游数据」时判定慢：游标 driver 已有缓冲字节、
	// 已完成/已校验/校验中或该分片全部块已有数据 → 客户端在消费缓冲/数据已就绪，
	// 此时 v_shard 窗口增长为 0 不代表上游慢，绝不能再分片。
	if ready, reason := run.resliceCursorReadyForSlowLocked(sh); !ready {
		if ab.lastProgressNote.IsZero() || now.Sub(ab.lastProgressNote) >= 2*time.Second {
			ab.lastProgressNote = now
			run.s.log.Debug("A级卡顿判定跳过（客户端在消费缓冲或数据已就绪）",
				run.labels.attrs(run.logSource, "rule", run.eff.Rule,
					"shard", sh.index, "cursor", run.next, "reason", reason,
					"shard_recv", shRecv)...)
		}
		run.mu.Unlock()
		return false
	}
	if !ab.sampler.avgAvailable(run.abAvgSamples()) {
		run.mu.Unlock()
		return false
	}
	if ab.maxReslice <= 0 || ab.resliceCount >= ab.maxReslice {
		run.mu.Unlock()
		return false
	}
	if !ab.lastResliceAt.IsZero() && now.Sub(ab.lastResliceAt) < ab.resliceMinInterval {
		run.mu.Unlock()
		return false
	}
	lanesEff := run.active
	if run.desired > lanesEff {
		lanesEff = run.desired
	}
	if lanesEff < 1 {
		lanesEff = 1
	}
	vAvg := ab.sampler.avgBps
	vk := shardBps
	thr := aSlowThreshold(vAvg, lanesEff, run.abSlowRatioVal(), run.abSlowNormalizeVal())
	if vk < 0 || vk >= thr {
		run.mu.Unlock()
		return false
	}
	// vk==0：游标确实空等上游、分片完全停滞且客户端有进度（stalledWindows<2 且
	// avgAvailable）时应可触发；客户端停滞已由上面的 stalledWindows>=2 拦下。
	severe := vk < run.abSevereRatioVal()*vAvg/float64(lanesEff)
	if severe {
		run.s.log.Info("A级卡顿判定：严重慢速",
			run.labels.attrs(run.logSource, "rule", run.eff.Rule,
				"shard", sh.index, "cursor", run.next,
				"v_shard", int64(vk), "v_avg", int64(vAvg),
				"lanes_eff", lanesEff, "thr_k", int64(thr),
				"severe_ratio", run.abSevereRatioVal())...)
	}
	dec, ok := computeResliceDecision(run.next, run.planStart, run.planEnd,
		sh.start, sh.end, run.wsBlockSize, run.shardSize, vk, vAvg, lanesEff,
		run.abSlowForecast(), sh.index)
	if !ok {
		run.mu.Unlock()
		return false
	}
	unlockAndNotify := run.applyResliceLocked(dec, idx, sh, now, vk, vAvg, lanesEff, thr)
	run.mu.Unlock()
	if unlockAndNotify {
		run.notifyALevelStats()
		run.broadcast()
		run.ensureLanes()
	}
	return unlockAndNotify
}

// applyResliceLocked 应用一次再分片方案（run.mu 下调用；返回是否应用成功）：
//   - 原分片收缩到 OldEndAfter（R1-1 或原终点），标记 resliced；
//   - 原分片终点之后的旧任务作废（关闭连接/释放缓冲槽/跳过合并）；
//   - 追加新网格分片与块任务（新代数，合并时优先使用新网格驱动游标）；
//   - 重叠区原任务保留为低优先级路径，其已收字节由 trimDuplicateTasksLocked 丢弃计数。
func (run *chunkDownloadRun) applyResliceLocked(dec resliceDecision, shardIdx int, sh *chunkShard,
	now time.Time, vk, vAvg float64, lanesEff int, thr float64) bool {
	ab := run.ab
	if ab == nil || sh == nil || len(dec.NewShards) == 0 {
		return false
	}
	if run.aborted || ab.done {
		return false
	}
	gen := 0
	for _, s := range ab.shards {
		if s != nil && s.gen > gen {
			gen = s.gen
		}
	}
	newGen := gen + 1
	oldEndBefore := sh.end
	oldEndAfter := dec.OldEndAfter
	if oldEndAfter > oldEndBefore {
		oldEndAfter = oldEndBefore
	}
	if oldEndAfter < sh.start {
		return false
	}
	sh.resliced = true
	sh.originalEnd = oldEndBefore
	sh.end = oldEndAfter
	// 作废所有 start >= R0 的旧网格任务（被新网格完整覆盖、不再需要：含已校验/校验中
	// 任务），同时释放 WS 缓冲槽、清空缓冲并关闭连接；跨 R0 边界的旧任务保留（其
	// [start, R0) 前缀仍由游标按序交付，重叠尾部由 trimDuplicateTasksLocked 丢弃计冗余）。
	var closes []*probeResult
	for _, t := range run.tasks {
		if t == nil || t.abandoned || t.resliceGen >= newGen {
			continue
		}
		fullyCovered := t.start >= dec.R0
		shrunkPast := t.start > oldEndAfter && t.start >= dec.R0
		laterShard := t.shardIndex > sh.index && t.start >= dec.R0
		if !(fullyCovered || shrunkPast || laterShard) {
			continue
		}
		if t.res != nil {
			closes = append(closes, t.res)
			t.res = nil
		}
		ab.droppedBytes += int64(t.bufBytes)
		t.buf = nil
		t.bufBytes = 0
		t.received = 0
		t.abandoned = true
		t.state = chunkTaskDone
		t.verified = false
		t.verifying = false
		run.releaseWSBufferSlotLocked(t)
	}
	// 追加新网格分片与块
	blockSize := run.wsBlockSize
	if blockSize <= 0 {
		blockSize = defaultChunkedDownloadBlockSizeVal()
	}
	for _, rg := range dec.NewShards {
		blocks := planShardBlocksWithRace([]chunkRange{rg}, blockSize,
			ab.raceEnabled, ab.raceRatio)
		if len(blocks) == 0 {
			continue
		}
		newShard := &chunkShard{
			index:       len(ab.shards),
			start:       rg.start,
			end:         rg.end,
			originalEnd: rg.end,
			gen:         newGen,
		}
		for _, pb := range blocks {
			idx := len(run.tasks)
			t := &chunkTask{
				index:      idx,
				start:      pb.start,
				end:        pb.end,
				state:      chunkTaskPending,
				shardIndex: newShard.index,
				resliceGen: newGen,
			}
			run.tasks = append(run.tasks, t)
			newShard.blocks = append(newShard.blocks, t)
		}
		ab.shards = append(ab.shards, newShard)
	}
	if run.wsSparse != nil {
		run.wsSparse.grow(len(run.tasks))
	}
	ab.resliceCount++
	ab.lastResliceAt = now
	run.levelStatsDirty = true
	// 面板观测：A 级卡顿再分片事件（真实次数与新片数；分片行/事件线出处）。
	run.notePanelEventLocked(now, "再分片#%d 新片%d", sh.index, len(dec.NewShards))
	run.cond.Broadcast()
	// 被作废旧任务的连接在锁外关闭（幂等；不持 run.mu 调 Close）
	for _, res := range closes {
		go res.Close()
	}
	run.s.log.Info("A级卡顿判定：触发再分片（原分片在第 2 新片起点停止，重叠区丢弃计冗余）",
		run.labels.attrs(run.logSource, "rule", run.eff.Rule,
			"shard", sh.index, "cursor", dec.C,
			"v_shard", int64(vk), "v_avg", int64(vAvg),
			"lanes_eff", lanesEff, "thr_k", int64(thr),
			"c5", dec.C5, "r0", dec.R0, "r1", dec.R1,
			"old_end_before", dec.OldEndBefore, "old_end_after", dec.OldEndAfter,
			"new_shards", len(dec.NewShards), "reslice_seq", ab.resliceCount,
			"dropped_bytes", ab.droppedBytes)...)
	// 新分片立即参与并发：在锁外（由调用方）ensureLanes，这里只标记需要唤醒。
	return true
}

// trimDuplicateTasksLocked 按当前游标丢弃重叠/重复任务中“仍留在缓冲里且已早于游标”的
// 字节（run.mu 下调用）：
//   - 块缓冲实际开始绝对偏移 = t.start + t.received - t.bufBytes（不是 t.start）；
//   - 只裁剪绝对偏移 < run.next 的缓冲前缀，绝不裁已按序消费的驱动任务（takeBlock 刚
//     弹出块后其缓冲起点恰好等于新游标，drop=0，避免把后续未交付字节错位裁掉）；
//   - 丢弃字节计入 droppedBytes（冗余），不改变 start/received（上游续拉偏移保持
//     start+received）；缓冲起点由 start+received-bufBytes 恒等式自然前移，与上游续拉
//     偏移保持一致，不会让缓冲与 received 失配；
//   - 校验不变量：work-stealing verify 下不裁剪未校验任务的缓冲前缀（否则 len(buf) !=
//     length 破坏整块校验），极端重叠直接作废由更高代数新网格交付；
//   - 被新网格完全取代（start >= 新网格起点且 resliceGen 更低）的旧任务作废并释放 WS
//     缓冲槽/关闭连接，避免已校验旧任务长期占槽导致并发塌缩。
func (run *chunkDownloadRun) trimDuplicateTasksLocked() {
	ab := run.ab
	if ab == nil {
		return
	}
	next := run.next
	driver := run.taskAtLocked(next)
	maxGen := abMaxResliceGenLocked(run)
	newGridStart := run.newGridStartLocked()
	for _, t := range run.tasks {
		if t == nil || t.abandoned || t.state == chunkTaskFailed {
			continue
		}
		// 被更高代数新网格覆盖且不再需要的旧任务：仅当任务完全被新网格覆盖（start>=R0），
		// 或游标已到达/越过新网格起点（next>=R0 && end>=R0，跨 R0 旧任务此时才可弃）时作废；
		// 游标仍在 R0 前时保留跨 R0 旧任务，否则 [t.start,R0-1] 会形成无驱动任务的区间空洞，
		// 游标到达时报「分片计划未覆盖偏移」。r0 非块对齐（竞速首块放大）时尤其会命中此场景。
		if t != driver && t.resliceGen < maxGen &&
			(t.start >= newGridStart || (next >= newGridStart && t.end >= newGridStart)) {
			if t.res != nil {
				res := t.res
				t.res = nil
				go res.Close()
			}
			ab.droppedBytes += int64(t.bufBytes)
			t.buf = nil
			t.bufBytes = 0
			t.received = 0
			t.abandoned = true
			t.state = chunkTaskDone
			t.verified = false
			t.verifying = false
			run.releaseWSBufferSlotLocked(t)
			continue
		}
		if t.verifying {
			// 校验中任务缓冲已移交校验线程（task.buf=nil），绝不在校验线程持有时裁剪。
			continue
		}
		if t.state == chunkTaskFailed {
			continue
		}
		if t.bufBytes <= 0 {
			continue
		}
		actualStart := t.start + t.received - int64(t.bufBytes)
		if actualStart >= next {
			continue
		}
		drop := next - actualStart
		if drop > int64(t.bufBytes) {
			drop = int64(t.bufBytes)
		}
		// 校验不变量：work-stealing 后台校验要求块缓冲是「从任务 start 起的完整 length()」；
		// 未校验任务一旦被裁掉重复前缀，校验时 len(buf) != length 会触发整块重下并可能
		// 再次被裁成无限循环。takeBlock 已按高代数任务边界裁剪交付，正常情况下游标不会
		// 越过本任务起点；这里对「仍会裁剪未校验任务前缀」的极端重叠按作废处理（该任务
		// 不是 driver，且已被更高代数新网格覆盖，驱动数据由新网格交付），绝不破坏校验口径。
		if run.wsMode && run.wsVerify && !t.verified && !t.fallbackStream {
			if t.res != nil {
				res := t.res
				t.res = nil
				go res.Close()
			}
			ab.droppedBytes += int64(t.bufBytes)
			t.buf = nil
			t.bufBytes = 0
			t.received = 0
			t.abandoned = true
			t.state = chunkTaskDone
			t.verified = false
			t.verifying = false
			run.releaseWSBufferSlotLocked(t)
			continue
		}
		// 注意：state=chunkTaskDone / verified=true 的任务也可能持有超前于游标的缓冲
		// （reslice 重叠区：新网格任务先读完、游标随后从跨 R0 旧任务越过 R0 才到达新任务
		// 起点），必须在 actualStart<next 时裁剪已交付前缀，否则会把重叠区字节重复写出。
		// 已校验任务校验已结束（verifying=false），裁剪头部剩余字节不影响已完成的校验。
		removed := 0
		for drop > 0 && len(t.buf) > 0 {
			head := t.buf[0]
			if int64(len(head)) <= drop {
				drop -= int64(len(head))
				removed += len(head)
				t.buf = t.buf[1:]
				continue
			}
			t.buf[0] = head[drop:]
			removed += int(drop)
			drop = 0
		}
		t.bufBytes -= removed
		if t.bufBytes < 0 {
			t.bufBytes = 0
		}
		ab.droppedBytes += int64(removed)
	}
}

// abMaxResliceGenLocked 当前网格最高代数（run.mu 下）。
func abMaxResliceGenLocked(run *chunkDownloadRun) int {
	gen := 0
	if run == nil || run.ab == nil {
		return gen
	}
	for _, sh := range run.ab.shards {
		if sh != nil && sh.gen > gen {
			gen = sh.gen
		}
	}
	return gen
}

// nextHigherGenTaskStartLocked 返回绝对偏移 after 之后最近的「更高 resliceGen 且未作废」
// 任务起点（没有返回 0）。takeBlock 据此裁剪交付：绝不让低代数旧任务的块头越过新网格
// 起点，否则游标会跳过新网格首块、后续校验缓冲长度失配（r3 卡死根因）。
func (run *chunkDownloadRun) nextHigherGenTaskStartLocked(task *chunkTask, after int64) int64 {
	if run == nil || task == nil {
		return 0
	}
	best := int64(0)
	for _, t := range run.tasks {
		if t == nil || t == task || t.abandoned || t.resliceGen <= task.resliceGen {
			continue
		}
		if t.start > after && (best == 0 || t.start < best) {
			best = t.start
		}
	}
	return best
}

// run.newGridStartLocked 最新代数新网格的起点（无新网格返回 planEnd+1，避免误作废）。
func (run *chunkDownloadRun) newGridStartLocked() int64 {
	if run == nil || run.ab == nil {
		return 1<<62 - 1
	}
	best := int64(1<<62 - 1)
	gen := abMaxResliceGenLocked(run)
	if gen == 0 {
		return best
	}
	for _, sh := range run.ab.shards {
		if sh != nil && sh.gen == gen && sh.start < best {
			best = sh.start
		}
	}
	return best
}

// resliceForecastBytes 返回 5 秒预估增量（测试/日志用纯函数）：ceil(forecast×min(vk,vavg/lanes))。
func resliceForecastBytes(vk, vAvg float64, lanes int, forecast time.Duration) int64 {
	if lanes < 1 {
		lanes = 1
	}
	if forecast <= 0 || vk <= 0 || vAvg <= 0 {
		return 0
	}
	vPred := math.Min(vk, vAvg/float64(lanes))
	return int64(math.Ceil(forecast.Seconds() * vPred))
}

// run.abAvgWindow 当前 run 生效的采样窗口。
func (run *chunkDownloadRun) abAvgWindow() time.Duration {
	if run.eff.ChunkedDownloadAvgWindow > 0 {
		return run.eff.ChunkedDownloadAvgWindow
	}
	return time.Second
}

// run.abAvgSamples 当前 run 生效的平均速度最少样本数。
func (run *chunkDownloadRun) abAvgSamples() int {
	if run.eff.ChunkedDownloadAvgSamples > 0 {
		return run.eff.ChunkedDownloadAvgSamples
	}
	return 3
}

// run.abSlowForecast 当前 run 生效的卡顿预估时长。
func (run *chunkDownloadRun) abSlowForecast() time.Duration {
	if run.eff.ChunkedDownloadSlowForecast > 0 {
		return run.eff.ChunkedDownloadSlowForecast
	}
	return 5 * time.Second
}

// run.abSlowRatioVal 当前 run 生效的卡顿阈值比例（默认 0.60）。
func (run *chunkDownloadRun) abSlowRatioVal() float64 {
	if v := run.eff.ChunkedDownloadASlowRatio; v > 0 && v <= 1 {
		return v
	}
	return 0.60
}

// run.abSevereRatioVal 当前 run 生效的严重慢速比例（默认 0.30）。
func (run *chunkDownloadRun) abSevereRatioVal() float64 {
	if v := run.eff.ChunkedDownloadASevereRatio; v > 0 && v <= 1 {
		return v
	}
	return 0.30
}

// run.abSlowNormalizeVal 当前 run 是否采用公平份额归一化（默认 true=公平份额；
// 显式 false 切回字面 0.60×v_avg）。
func (run *chunkDownloadRun) abSlowNormalizeVal() bool {
	// 由 newChunkDownloadRun 按生效配置写入 abSlowNormalize 快照（默认 true 公平份额，
	// 显式 chunked-download-a-slow-share-normalize=false 才用字面口径）。
	return run.abSlowNormalize
}
