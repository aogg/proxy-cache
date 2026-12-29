// shard.go —— 分片层 + 块层两层计划（多源分片 A/B 新引擎）。
//
// 两层模型：
//   - 分片（shard）是用户语义上的分片：≥3MB（<3MB 不分片）、首片/常规片两个配置、最大
//     100MB；是 A/B 门禁统计、首片快速路径、竞速策略A门槛、A 卡顿再分片的单位；
//   - 块（block）是内部并行/校验/窃取/尾竞速单位（默认 512KB）：必须完全落在所属分片
//     内（planShardBlocks 按分片边界切块），work-stealing 块不得绕过 3MB 分片下限。
//
// 本文件为纯函数 + 分片/引擎状态定义，便于单测直接验证边界与公式。

package proxy

import (
	"math"
	"time"
)

// chunkShard 一个分片计划单元（run.mu 保护可变字段）。
type chunkShard struct {
	// index 分片序号（0 起）。
	index int
	// start / end 当前闭区间 [start,end]。
	start int64
	end   int64
	// originalEnd reslice 前原始终点（日志/公式）。
	originalEnd int64
	// blocks 属于本分片的块任务（完全落在 [start,end]；reslice 后可能调整）。
	blocks []*chunkTask
	// progressed 是否已出现进度（任一字节被接收 → true；用于 B 门禁）。
	progressed bool
	// received 本片累计接收字节（用于进度/门禁/日志）。
	received int64
	// raced 本片是否已发起过竞速策略A（首块竞速一次）。
	raced bool
	// resliced 本片是否已作为卡顿再分片源片。
	resliced bool
	// gen 网格代数（原计划 0；reslice 新片递增）。
	gen int

	// ---- 面板观测字段（run.mu 保护；真实事件发生时写入，panelSnapshot 锁内拷贝） ----
	// raceAttempted 竞速策略A已发起（发起即置位，失败重试不复位——与 raced 的「本次尝试」
	// 语义区分：面板要回答「这片竞速过没有、谁赢了」）。
	raceAttempted bool
	// raceWin 竞速胜方（真实胜出路径登记）："" 未定 / "main" 主源 / "backup" 备源。
	// 备源胜出时胜出备源 host 不另存字段：appendBlock/首次写入会把备源登记为
	// mainHost/curHost，「主源(轨迹)」列自然显示该备源（审查 P2-2：不留写而不读的死字段）。
	raceWin string
	// mainHost 片主源 host（首个占有/完成该片的源；分表明细「主源(轨迹)」与分表小计分组键）。
	mainHost string
	// curHost 最终交付该片的源 host（最后一个给该片写入字节的源；「主源(轨迹)」末跳）。
	curHost string
	// switches 慢分片看门狗换源次数（handleSlowShard 真实计数，1:1 对应 task.slowRequeues）。
	switches int
	// switchHosts 换出源 host 轨迹（按换源次序；「gh-proxy→1ms.run」的箭头左半）。
	switchHosts []string
	// stolen 该片被其它源 worker 窃取的块数（窃取领取时刻计数，与全局窃取次数严格 1:1，
	// 保证分表明细逐片「被窃N」之和恒等于全局窃取次数）。
	stolen int
	// firstRecvAt 本片首个字节落缓冲时刻（速率分母起点）。
	firstRecvAt time.Time
	// doneAt 本片全部字节收满时刻（appendBlock 真实置位；速率分母终点）。
	doneAt time.Time
	// panelLastRecv / panelLastAt 面板区间速率基线（上次快照时的 received 与时刻；
	// 仅 panelSnapshot 推进，语义同 slowMerger 源级 panelLastPos/panelLastAt）。
	panelLastRecv int64
	panelLastAt   time.Time
}

// length 分片字节数。
func (s *chunkShard) length() int64 {
	if s == nil || s.end < s.start {
		return 0
	}
	return s.end - s.start + 1
}

// plannedBlock 分片内切出的一块（纯计划结果）。
type plannedBlock struct {
	// start / end 闭区间。
	start, end int64
	// shardIndex 所属分片序号。
	shardIndex int
}

// planShardBlocks 按分片边界把每个分片切成块（纯函数）：
//   - 每块完全落在所属分片 [shard.start, shard.end] 内，绝不跨片；
//   - 分片内块首尾相接、无重叠、铺满分片，末块吸收不足 blockSize 的尾巴；
//   - blockSize <=0 用默认 512KB；结果钳到 [64KB, 100MB]；
//   - 分片总长小于 blockSize 时整片 1 块（不跨片）。
func planShardBlocks(shards []chunkRange, blockSize int64) []plannedBlock {
	return planShardBlocksWithRace(shards, blockSize, false, 0)
}

// planShardBlocksWithRace 与 planShardBlocks 相同，但 raceEnabled 时把每个分片的**首块**
// 放大到 max(blockSize, shardRaceThreshold(片长, ratio))：让一次策略A竞速完整覆盖
// 分片内 5%（最多 4MB）前缀，而不会被 512KB 常规块截断（34MB 片真的竞速约 1.7MB）。
// 其余块仍按 blockSize 切分，所有块仍完全落在所属分片内并铺满分片。
func planShardBlocksWithRace(shards []chunkRange, blockSize int64, raceEnabled bool, raceRatio float64) []plannedBlock {
	if len(shards) == 0 {
		return nil
	}
	if blockSize <= 0 {
		blockSize = defaultChunkedDownloadBlockSizeVal()
	}
	if blockSize < chunkBlockSizeMin {
		blockSize = chunkBlockSizeMin
	}
	if blockSize > chunkBlockSizeMax {
		blockSize = chunkBlockSizeMax
	}
	out := make([]plannedBlock, 0, len(shards)*4)
	for si, sh := range shards {
		if sh.end < sh.start {
			continue
		}
		cur := sh.start
		first := true
		for cur <= sh.end {
			bs := blockSize
			if first && raceEnabled {
				if thr := shardRaceThreshold(sh.end-sh.start+1, raceRatio); thr > bs {
					bs = thr
				}
			}
			first = false
			end := cur + bs - 1
			if end > sh.end {
				end = sh.end
			}
			out = append(out, plannedBlock{start: cur, end: end, shardIndex: si})
			cur = end + 1
		}
	}
	return out
}

// 块大小上下限（与 config 常量保持一致；本地常量避免 planShardBlocks 依赖更多状态）。
const (
	chunkBlockSizeMin = int64(64 << 10)
	chunkBlockSizeMax = int64(100 << 20)
)

// defaultChunkedDownloadBlockSizeVal 默认块大小（512KB）。
func defaultChunkedDownloadBlockSizeVal() int64 { return 512 << 10 }

// shardRaceThreshold 计算分片内竞速策略A的判定门槛：
// clamp(片长 × ratio, 64KB, 4MB)；再不超过片长（极小单片兜底）。
func shardRaceThreshold(shardLen int64, ratio float64) int64 {
	if shardLen <= 0 {
		return 0
	}
	if ratio <= 0 {
		ratio = 0.05
	}
	thr := int64(math.Ceil(float64(shardLen) * ratio))
	if thr < chunkGuardBytes {
		thr = chunkGuardBytes
	}
	if thr > chunkRaceMaxBytes {
		thr = chunkRaceMaxBytes
	}
	if thr > shardLen {
		thr = shardLen
	}
	return thr
}

// aSlowThreshold 计算 A 级卡顿判定阈值：
//   - normalize=false（默认）：字面 thr = ratio × v_avg；
//   - normalize=true：公平份额归一化，thr = ratio × v_avg / lanes_eff；
//
// lanes_eff 至少 1（单路时两者等价）。
func aSlowThreshold(vAvg float64, lanesEff int, ratio float64, normalize bool) float64 {
	if vAvg <= 0 || ratio <= 0 {
		return 0
	}
	if lanesEff < 1 {
		lanesEff = 1
	}
	if normalize {
		return ratio * vAvg / float64(lanesEff)
	}
	return ratio * vAvg
}

// resliceDecision A 级卡顿再分片的一次计算/判定结果。
type resliceDecision struct {
	// C 客户端当前已交付绝对偏移（游标）。
	C int64
	// ShardIndex 游标所在原分片序号。
	ShardIndex int
	// C5 5 秒后预计进度（已夹到 planEnd+1）。
	C5 int64
	// R0 新分片起点（按 planStart/blockSize 理论块网格向上对齐，>= C 且 >= C5；
	// 不保证与竞速放大首块后的旧任务边界对齐）。
	R0 int64
	// R1 第二新分片起点（= R0 + 常规分片大小）。
	R1 int64
	// OldEndBefore 原分片 reslice 前终点。
	OldEndBefore int64
	// OldEndAfter 原分片收缩后终点（min(OldEndBefore, R1-1)）。
	OldEndAfter int64
	// NewShards 新网格分片计划（覆盖 [R0, planEnd]）。
	NewShards []chunkRange
}

// alignUpBlock 把偏移向上对齐到理论块网格（网格原点 planStart，块大小 blockSize；
// 仅按该网格计算，不保证与竞速放大首块后旧任务的实际边界一致）。
func alignUpBlock(v, planStart, blockSize int64) int64 {
	if blockSize <= 0 {
		return v
	}
	if v <= planStart {
		return planStart
	}
	delta := v - planStart
	rem := delta % blockSize
	if rem == 0 {
		return v
	}
	return v + (blockSize - rem)
}

// computeResliceDecision 按规划 6.3 公式计算一次再分片方案（纯函数）：
//   - v_pred = min(v_k, v_avg / lanes_eff)（保守不高估）；
//   - c5 = c + ceil(forecast秒 × v_pred)，夹到 planEnd+1；
//   - c5 >= planEnd+1 时不再分片；
//   - R0 = c5 按 planStart/blockSize 理论块网格向上对齐（保证 R0 >= c 且 >= c5，
//     不保证与竞速放大首块后的旧任务边界对齐）；超出 planEnd 放弃；
//   - R1 = R0 + 常规分片大小；
//   - 原分片收缩到 min(原终点, R1-1)；若收缩后终点 < c 放弃（不产生负长度）；
//   - 新网格 [R0, planEnd] 按常规分片大小重排（复用 planChunkTasks 的尾巴规则）。
func computeResliceDecision(c, planStart, planEnd, shardStart, shardEnd, blockSize, shardSize int64,
	vk, vAvg float64, lanesEff int, forecast time.Duration, shardIndex int) (resliceDecision, bool) {
	if planEnd < planStart || shardEnd < shardStart || c < shardStart || c > shardEnd {
		return resliceDecision{}, false
	}
	if vk < 0 || vAvg <= 0 || forecast <= 0 || shardSize <= 0 {
		return resliceDecision{}, false
	}
	// vk==0（分片完全停滞但客户端仍有进度）允许触发：v_pred=0 → c5=c，R0 对齐到块边界，
	// 仍按原片止于第二新片起点重排；不再以 vk<=0 拒绝。

	if lanesEff < 1 {
		lanesEff = 1
	}
	// vk==0（完全停滞）允许 vPred=0：c5=c，仍按 R0 对齐/原片止于第二新片起点重排。
	vPred := math.Min(vk, vAvg/float64(lanesEff))
	if vPred < 0 {
		return resliceDecision{}, false
	}
	c5 := c + int64(math.Ceil(forecast.Seconds()*vPred))
	if c5 > planEnd+1 {
		c5 = planEnd + 1
	}
	if c5 >= planEnd+1 {
		return resliceDecision{C: c, ShardIndex: shardIndex, C5: c5}, false
	}
	r0 := alignUpBlock(c5, planStart, blockSize)
	if r0 < c {
		r0 = alignUpBlock(c, planStart, blockSize)
	}
	if r0 < planStart {
		r0 = planStart
	}
	if r0 > planEnd {
		return resliceDecision{C: c, ShardIndex: shardIndex, C5: c5}, false
	}
	// 新网格剩余区间不足 3MB 时无法产生合法分片（不得生成 <3MB 的新网格分片）：放弃本次再分片。
	if planEnd-r0+1 < 3<<20 {
		return resliceDecision{C: c, ShardIndex: shardIndex, C5: c5}, false
	}
	r1 := r0 + shardSize
	if r1 > planEnd+1 {
		r1 = planEnd + 1
	}
	oldEndAfter := shardEnd
	if r1-1 < oldEndAfter {
		oldEndAfter = r1 - 1
	}
	if oldEndAfter < c {
		return resliceDecision{C: c, ShardIndex: shardIndex, C5: c5}, false
	}
	newShards := planChunkTasks(r0, planEnd, shardSize, shardSize)
	return resliceDecision{
		C:            c,
		ShardIndex:   shardIndex,
		C5:           c5,
		R0:           r0,
		R1:           r1,
		OldEndBefore: shardEnd,
		OldEndAfter:  oldEndAfter,
		NewShards:    newShards,
	}, true
}

// abEngine 多源分片 + A/B 新引擎状态（总开关 chunked-download-multi-source-ab 开启时
// 挂到 chunkDownloadRun 上；关闭时 run.ab 为 nil，旧路径逐字节不变）。
// 可变字段由 run.mu 保护（除非明确标注只读）。
type abEngine struct {
	// key blob 缓存键（单一归属/门禁/B 位点）。
	key string
	// level 当前等级（A/B）。
	level chunkLevel
	// runID 历史字段（A 为 activeA 表项；B 为 owner run id 兼容测试）。
	runID int64
	// ownerRunID 归属表里的 run id（B 预取先 claim 后交接给引擎；A 与 aRunID 相同）。
	ownerRunID int64
	// aRunID activeA 表项 id（B 搭车提升为 A 后单独登记；清理时据此 removeARun）。
	aRunID int64
	// mergeDone merge 已收尾（cleanup 前置位）：finalize 窗口的搭车提升不得再登记 activeA。
	mergeDone bool
	// bActive 本 run 是否已计入 activeB（避免提升/清理重复扣减）。
	bActive bool
	// bOwner 预取路径在发包前已完成门禁/归属预占的凭据（nil = 未预占，由 merge 内自行 claim）。
	bOwner *prefetchBOwner
	// preemptUnregister B run 注册到账本的让路回调注销函数（提升为 A 时立即注销）。
	preemptUnregister func()
	// stoppedForA A 接管时停止旧 B（不 finalize/不写缓存，按正常让路跳过处理）。
	stoppedForA bool
	// firstGateSeen 首片竞速前缀已读到的最大字节数（未 append 前用于 256KB 闸门推进）。
	firstGateSeen int64
	// shards 当前分片计划（按序号/绝对偏移排序；reslice 时追加新网格）。
	shards []*chunkShard
	// shardByStart 按起点找分片（reslice 新网格存活）。
	// firstShardFast 本 run 是否走首片特殊路径（首片快速路径只适用活跃 A 首个目标）。
	firstShardFast bool
	// firstGateActive 首片闸门是否启用（首个 A + first-shard-fastpath 子开关）。
	firstGateActive bool
	// firstGateOpen 首片闸门是否已放行（后续分片可启动）。
	firstGateOpen bool
	// firstGateStart 闸门计时起点。
	firstGateStart time.Time
	// firstGateBytes 闸门阈值（默认 256KB；0 = 立即放行）。
	firstGateBytes int64
	// firstGateTimeout 闸门兜底超时（默认 1500ms）。
	firstGateTimeout time.Duration
	// firstGateReason 放行原因（threshold|done|failed|timeout）。
	firstGateReason string
	// firstGateWaitedMs 放行等待毫秒（观测）。
	firstGateWaitedMs int64
	// raceEnabled 是否启用分片内竞速策略A。
	raceEnabled bool
	// raceRatio 竞速门槛比例（默认 5%）。
	raceRatio float64
	// raceSources 分片内竞速路数（2~3）。
	raceSources int
	// firstRaceUsed 首个 A 目标的首片竞速是否已用（策略A只对首片用特殊快速路径）。
	firstRaceUsed bool
	// resliceEnabled A 卡顿再分片是否启用。
	resliceEnabled bool
	// resliceCount 已执行再分片次数。
	resliceCount int
	// maxReslice 最大次数（默认 2）。
	maxReslice int
	// resliceMinInterval 两次再分片最小间隔（默认 3s）。
	resliceMinInterval time.Duration
	// lastResliceAt 上次再分片时间。
	lastResliceAt time.Time
	// droppedBytes reslice 重叠区丢弃字节（冗余）。
	droppedBytes int64
	// raceLoserBytes 竞速落败路已读字节（冗余/观测）。
	raceLoserBytes int64
	// paused B 暂停标记（A 抢占时置位；暂停不算失败）。
	paused bool
	// pauseReason 暂停原因（日志）。
	pauseReason string
	// sampler 客户端进度/平均速度采样器（A 级卡顿判定）。
	sampler clientProgressSampler
	// lastProgressNote 最近一次丢回/聚合统计（日志）。
	lastProgressNote time.Time
	// done 是否已结束（释放归属/activeA 用）。
	done bool
}

// firstGateShouldBlockLocked 首片闸门是否阻止后续分片启动（run.mu 下调用）：
// 仅首个 A 目标启用；闸门已开/未启用返回 false。首片达到阈值/完成/失败/超时均放行。
func (run *chunkDownloadRun) firstGateBlocksLocked(now time.Time) bool {
	ab := run.ab
	if ab == nil || !ab.firstGateActive || ab.firstGateOpen {
		return false
	}
	if ab.firstGateStart.IsZero() {
		ab.firstGateStart = now
	}
	// 阈值 0：立即放行
	if ab.firstGateBytes <= 0 {
		run.openFirstGateLocked(now, "threshold")
		return false
	}
	// 首片累计接收达到阈值（含竞速前缀尚未 append 的已读字节，避免等竞速读满 5% 才放行）
	if len(ab.shards) > 0 {
		sh := ab.shards[0]
		seen := sh.received
		if ab.firstGateSeen > seen {
			seen = ab.firstGateSeen
		}
		if seen >= ab.firstGateBytes {
			run.openFirstGateLocked(now, "threshold")
			return false
		}
	}
	// 首片全部块完成/失败（作废）：放行并记录原因
	if run.firstShardDoneLocked(0) {
		reason := "done"
		if run.firstShardFailedLocked(0) {
			reason = "failed"
		}
		run.openFirstGateLocked(now, reason)
		return false
	}
	// 超时兜底
	if ab.firstGateTimeout <= 0 || now.Sub(ab.firstGateStart) >= ab.firstGateTimeout {
		run.openFirstGateLocked(now, "timeout")
		return false
	}
	return true
}

// abNoteRacePrefixProgress 竞速读取前缀时按已读字节推进首片 256KB 闸门（不等待竞速
// 达到 5% 门槛/把整段 appendBlock 后才放行）。n 为该路已读完的绝对前缀字节数。
func (run *chunkDownloadRun) abNoteRacePrefixProgress(task *chunkTask, n int64) {
	if run == nil || run.ab == nil || task == nil || task.shardIndex != 0 || n <= 0 {
		return
	}
	run.mu.Lock()
	ab := run.ab
	opened := false
	if ab.firstGateActive && !ab.firstGateOpen {
		if len(ab.shards) > 0 && task.start <= ab.shards[0].start && n > ab.firstGateSeen {
			ab.firstGateSeen = n
		}
		seen := ab.firstGateSeen
		if len(ab.shards) > 0 && ab.shards[0].received > seen {
			seen = ab.shards[0].received
		}
		if ab.firstGateBytes <= 0 || seen >= ab.firstGateBytes {
			run.openFirstGateLocked(time.Now(), "threshold")
			opened = true
		}
	}
	run.cond.Broadcast()
	run.mu.Unlock()
	if opened {
		go run.ensureLanes()
	}
}

// openFirstGateLocked 放行首片闸门（幂等；记录原因与等待毫秒）。
func (run *chunkDownloadRun) openFirstGateLocked(now time.Time, reason string) {
	ab := run.ab
	if ab == nil || ab.firstGateOpen {
		return
	}
	ab.firstGateOpen = true
	ab.firstGateReason = reason
	if !ab.firstGateStart.IsZero() {
		ab.firstGateWaitedMs = now.Sub(ab.firstGateStart).Milliseconds()
	}
	// 面板观测：闸门放行事件（真实等待时长与阈值；进行中「最近事件」与收尾「事件线」
	// 出处）。措辞对齐修订版样例（审查 P2-3）：闸门放行(秒/KB)。
	run.notePanelEventLocked(now, "闸门放行(%.2fs/%dKB)",
		float64(ab.firstGateWaitedMs)/1000, ab.firstGateBytes>>10)
	if run.s != nil && run.s.log != nil {
		run.s.log.Info("首片竞速放行（后续分片立即并发启动）",
			run.labels.attrs(run.logSource, "rule", run.eff.Rule,
				"shard", 0, "reason", reason,
				"gate_bytes", ab.firstGateBytes,
				"race_bytes", run.shardReceivedLocked(0),
				"waited_ms", ab.firstGateWaitedMs,
				"first_shard", ab.firstShardFast)...)
	}
	run.cond.Broadcast()
}

// firstShardDoneLocked 首片是否已无未完成块（run.mu 下调用）。
func (run *chunkDownloadRun) firstShardDoneLocked(shardIdx int) bool {
	ab := run.ab
	if ab == nil || shardIdx < 0 || shardIdx >= len(ab.shards) {
		return false
	}
	sh := ab.shards[shardIdx]
	if len(sh.blocks) == 0 {
		return true
	}
	allDone := true
	for _, t := range sh.blocks {
		if t == nil {
			continue
		}
		if t.abandoned {
			continue
		}
		if t.state != chunkTaskDone && !t.verified {
			allDone = false
			break
		}
	}
	return allDone
}

// firstShardFailedLocked 首片是否全部块都失败/作废（无任何完成或校验通过块；run.mu 下调用）。
func (run *chunkDownloadRun) firstShardFailedLocked(shardIdx int) bool {
	ab := run.ab
	if ab == nil || shardIdx < 0 || shardIdx >= len(ab.shards) {
		return false
	}
	sh := ab.shards[shardIdx]
	if len(sh.blocks) == 0 {
		return false
	}
	anyAlive := false
	for _, t := range sh.blocks {
		if t == nil {
			continue
		}
		if t.state == chunkTaskDone || t.verified {
			return false
		}
		if !t.abandoned && t.state != chunkTaskFailed {
			anyAlive = true
		}
	}
	return !anyAlive
}

// shardReceivedLocked 分片累计接收字节（run.mu 下调用）。
func (run *chunkDownloadRun) shardReceivedLocked(idx int) int64 {
	if run.ab == nil || idx < 0 || idx >= len(run.ab.shards) {
		return 0
	}
	return run.ab.shards[idx].received
}

// refreshAShardStatsLocked 计算当前 A 分片总数/已完成进度数/是否仍可下载，并更新
// levelManager（不持锁调用 levelManager 以避免锁顺序；调用方先拷出统计值）。
func (run *chunkDownloadRun) aShardStatsLocked() (total, progressed int, downloadable bool) {
	ab := run.ab
	if ab == nil {
		return 0, 0, false
	}
	for _, sh := range ab.shards {
		if sh == nil {
			continue
		}
		// 已被 reslice 裁剪掉/无存活块的分片不计
		alive := false
		for _, t := range sh.blocks {
			if t != nil && !t.abandoned && t.state != chunkTaskFailed {
				alive = true
				break
			}
		}
		if !alive {
			continue
		}
		total++
		if sh.progressed {
			progressed++
		}
		for _, t := range sh.blocks {
			if t == nil || t.abandoned {
				continue
			}
			if t.state != chunkTaskDone && !t.verified && t.state != chunkTaskFailed {
				downloadable = true
			}
		}
	}
	return total, progressed, downloadable
}
