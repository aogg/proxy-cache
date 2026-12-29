// panel_chunk.go —— 真分片下载（chunkDownloadRun）的面板快照：进行中块「策略 / 在飞 /
// 最近事件」与收尾块「策略 / 源池 / 分片 / 分表明细 / 分表小计 / 事件线 / 闸门 / 账本 / 游标」
// 的数据收集层（TODO(P0-8) 的落地：真分片引擎此前没有 slowMerger 那样的 panelSnapshot，
// 面板完全看不到分片计划 / 每片落点 / 竞速胜负 / 窃取 / 慢分片换源）。
//
// 并发约定（与 slowMerger.panelSnapshot 一致）：panelSnapshot 在 run.mu 内一次性拷贝全部
// 字段（含每片速率基线推进），锁外只把拷贝结果转成 logging.ABPanel 结构返回——格式化与
// 渲染（logging/panel_ab.go）绝不持锁。
//
// 数据真实性红线：快照内所有计数（竞速胜方、被窃N、换源次数、探测入池/剔除、账本票数、
// 接收/有效字节）全部来自运行期真实状态，禁止任何模拟数值；备胜等计数张力以此为准。
//
// 兼容红线：run.ab == nil（总开关 chunked-download-multi-source-ab 关闭 / 旧路径）时
// panelSnapshot 返回 nil，面板块不带任何 AB 内容，输出与改动前逐字节一致。
package proxy

import (
	"fmt"
	"sort"
	"strings"
	"time"

	"proxy-cache/config"
	"proxy-cache/logging"
)

// chunkPanelEventCap 面板事件环形缓冲容量：收尾事件线按「前 2 + 后 2 + 中间计数」折叠
// （logging.abTimelineText），进行中「最近事件」只取最近 2 条；容量 256 保持有界（每条仅
// 时刻 + 短语）且覆盖大层 90+ 片的竞速/换源事件量，常见下载全程事件不再被缓冲截断。
// 超出容量的极端场景由 panelEventsTotal 累计入队总数兜底：收尾事件线的「…省略 N 条」
// 按真实总数计算，不因缓冲截断失真（审查 P2-1）。
const chunkPanelEventCap = 256

// abTableOptions 读分表明细配置（chunked-download-panel-shard-table-mode /
// chunked-download-panel-shard-table-fold-limit；cfg 缺失时走默认值：sampled / 16）。
func (s *Server) abTableOptions() (mode string, foldLimit int) {
	if s == nil || s.cfg == nil {
		return config.DefaultChunkedDownloadPanelShardTableMode, config.DefaultChunkedDownloadPanelShardTableFoldLimit
	}
	return s.cfg.GlobalChunkedDownloadPanelShardTableMode(), s.cfg.GlobalChunkedDownloadPanelShardTableFoldLimit()
}

// applyABTableOptions 按配置收敛 ABPanel 的分表明细：
//   - full：无论片数多少一律全列；
//   - sampled（默认）：片数 ≤ foldLimit 全列，超过时折叠为至多 6 行代表片 + 1 行省略计数；
//     「分表小计」不受折叠影响照常输出（汇总数字不依赖逐片行）；
//   - off：不输出明细表与小计（渲染层跳过表体；行数据一并清空，JSON 与文本口径一致），
//     回退原方案五形态（「策略」行落点片段 + 独立「落点」行）。
func applyABTableOptions(ab *logging.ABPanel, mode string, foldLimit int) {
	if ab == nil {
		return
	}
	switch mode {
	case config.ShardTableModeFull:
		ab.TableMode = config.ShardTableModeFull
	case config.ShardTableModeOff:
		ab.TableMode = config.ShardTableModeOff
		ab.ShardRows = nil
		ab.ShardsFolded = 0
	default: // sampled（含空值兜底）
		ab.TableMode = config.ShardTableModeSampled
		kept, dropped := foldABShardRows(ab.ShardRows, foldLimit)
		ab.ShardRows = kept
		ab.ShardsFolded = len(dropped)
		// 折叠集合的真实构成（审查 P2-4）：被折叠集合含失败片/换源片时，渲染层的省略
		// 提示必须按真实情况表述（「…其余 N 片省略（含失败 M 片 · 换源 K 片）」），
		// 不得一律写「常规完成」。
		for _, r := range dropped {
			if strings.Contains(r.State, "失败") {
				ab.FoldedFailed++
			}
			if strings.Contains(r.State, "换源") {
				ab.FoldedSwitches++
			}
		}
	}
}

// chunkPanelEvent 一条策略事件（环形缓冲元素）。
type chunkPanelEvent struct {
	at   time.Time
	text string
}

// notePanelEventLocked 记录一条策略事件（run.mu 下调用；ab==nil 时静默——总开关关闭
// 的旧路径零开销）。环形语义：超过容量丢弃最早一条。
func (run *chunkDownloadRun) notePanelEventLocked(now time.Time, format string, args ...any) {
	if run == nil || run.ab == nil {
		return
	}
	run.panelEventsTotal++
	run.panelEvents = append(run.panelEvents, chunkPanelEvent{at: now, text: fmt.Sprintf(format, args...)})
	if over := len(run.panelEvents) - chunkPanelEventCap; over > 0 {
		run.panelEvents = run.panelEvents[over:]
	}
}

// notePanelEvent notePanelEventLocked 的自持锁版本（调用点不在 run.mu 内时使用）。
func (run *chunkDownloadRun) notePanelEvent(now time.Time, format string, args ...any) {
	if run == nil || run.ab == nil {
		return
	}
	run.mu.Lock()
	run.notePanelEventLocked(now, format, args...)
	run.mu.Unlock()
}

// notePanelStealLocked 记录一次 work-stealing 窃取领取（run.mu 下调用；与 wsScheduler
// 的 steals++ 同点调用，见 chunkws.go wsClaimTaskLocked）：被窃块所在分片 stolen++，
// 全局 panelSteals++——两处严格 1:1，保证「逐片被窃N之和 == 全局窃取次数」恒等可对账
// （面板分片行的全局窃取次数即 panelSteals，不使用 ws.stats() 的口径，二者在
// 「窃取后块被跳过重排」场景会有差，面板口径必须自洽）。
func (run *chunkDownloadRun) notePanelStealLocked(task *chunkTask) {
	if run == nil || run.ab == nil || task == nil {
		return
	}
	run.panelSteals++
	if task.shardIndex < 0 || task.shardIndex >= len(run.ab.shards) {
		return
	}
	if sh := run.ab.shards[task.shardIndex]; sh != nil {
		sh.stolen++
	}
}

// chunkLevelLabel 等级面板标签。
func chunkLevelLabel(l chunkLevel) string {
	switch l {
	case levelA:
		return "A"
	case levelB:
		return "B"
	default:
		return "none"
	}
}

// chunkLevelDesc 等级注解（客户端在等 / 后台预取）。
func chunkLevelDesc(l chunkLevel) string {
	switch l {
	case levelA:
		return "客户端在等"
	case levelB:
		return "后台预取"
	default:
		return ""
	}
}

// chunkShardRowState 组装分表明细「状态」列文本（真实状态推导，无模拟值）。
func chunkShardRowState(sh *chunkShard, done, failed, verifying bool) string {
	var parts []string
	switch {
	case done && sh.switches > 0:
		parts = append(parts, fmt.Sprintf("换源%d次", sh.switches))
	case done:
		parts = append(parts, "完成")
	case failed:
		parts = append(parts, "失败")
	case verifying:
		parts = append(parts, "校验中")
	default:
		parts = append(parts, "下载中")
	}
	if sh.stolen > 0 {
		parts = append(parts, fmt.Sprintf("被窃%d", sh.stolen))
	}
	return strings.Join(parts, "·")
}

// chunkShardHostTrail 组装「主源(轨迹)」列：无换源 = 主源；有换源 = 旧源→…→最终源
// （switchHosts 依次是每次被换出的源，末跳为最终交付源）。
func chunkShardHostTrail(sh *chunkShard) string {
	if sh == nil {
		return ""
	}
	if sh.mainHost == "" {
		return ""
	}
	if len(sh.switchHosts) == 0 {
		return sh.mainHost
	}
	last := sh.curHost
	if last == "" {
		last = sh.mainHost
	}
	parts := make([]string, 0, len(sh.switchHosts)+1)
	parts = append(parts, sh.switchHosts...)
	parts = append(parts, last)
	return strings.Join(parts, "→")
}

// chunkShardRaceText 组装「竞速」列：主源胜(N路) / 备源胜(N路) / 竞速中(N路)，
// 参与过尾部竞速再拼「+尾竞速M路」；未竞速返回空串（渲染层补 —）。
func chunkShardRaceText(run *chunkDownloadRun, sh *chunkShard) string {
	if run == nil || run.ab == nil || sh == nil || !sh.raceAttempted {
		return ""
	}
	lanes := run.ab.raceSources
	if lanes <= 0 {
		lanes = 1
	}
	var text string
	switch sh.raceWin {
	case "backup":
		text = fmt.Sprintf("备源胜(%d路)", lanes)
	case "main":
		text = fmt.Sprintf("主源胜(%d路)", lanes)
	default:
		text = fmt.Sprintf("竞速中(%d路)", lanes)
	}
	if tail := chunkShardTailRaceSources(sh); tail > 0 {
		text += fmt.Sprintf("+尾竞速%d路", tail)
	}
	return text
}

// chunkShardTailRaceSources 该片参与尾部竞速的最大路数（块的 tailRaceSources 真实记录）。
func chunkShardTailRaceSources(sh *chunkShard) int {
	tail := 0
	for _, t := range sh.blocks {
		if t != nil && t.tailRaceSources > tail {
			tail = t.tailRaceSources
		}
	}
	return tail
}

// chunkShardDone / Failed / Verifying 分片级状态推导（run.mu 下调用）：
// done = 收满（received 达片长）或全部未作废块已 Done；failed = 存在失败块且未收满；
// verifying = 存在校验中块。
func chunkShardDone(sh *chunkShard) bool {
	if sh == nil {
		return false
	}
	if sh.length() > 0 && sh.received >= sh.length() {
		return true
	}
	any := false
	for _, t := range sh.blocks {
		if t == nil || t.abandoned {
			continue
		}
		any = true
		if t.state != chunkTaskDone {
			return false
		}
	}
	return any
}

func chunkShardFailed(sh *chunkShard) bool {
	for _, t := range sh.blocks {
		if t != nil && !t.abandoned && t.state == chunkTaskFailed {
			return true
		}
	}
	return false
}

func chunkShardVerifying(sh *chunkShard) bool {
	for _, t := range sh.blocks {
		if t != nil && !t.abandoned && t.state == chunkTaskVerifying {
			return true
		}
	}
	return false
}

// chunkShardSpeed 分片速率：完成片 = 片长 / (收满时刻 − 首字节时刻)（全程均值，收尾块
// 两次快照之间不漂移）；在飞片 = 两次面板快照的 received 差 / 窗口（首轮为 0）。
func chunkShardSpeed(sh *chunkShard, now time.Time) (speed float64, stalled bool) {
	if sh == nil {
		return 0, false
	}
	if !sh.doneAt.IsZero() {
		if sh.firstRecvAt.IsZero() || sh.received <= 0 {
			return 0, false
		}
		dt := sh.doneAt.Sub(sh.firstRecvAt).Seconds()
		if dt <= 0 {
			return 0, false
		}
		return float64(sh.received) / dt, false
	}
	if !sh.panelLastAt.IsZero() {
		dt := now.Sub(sh.panelLastAt).Seconds()
		if dt > 0 {
			speed = float64(sh.received-sh.panelLastRecv) / dt
			if speed < 0 {
				speed = 0
			}
			stalled = sh.received == sh.panelLastRecv && dt > 5
		}
	}
	return speed, stalled
}

// panelSnapshot 真分片引擎的面板快照（锁内拷贝、锁外转结构）：
//   - run.ab == nil（总开关关闭/旧路径）返回 nil——面板块零变化（默认零回归红线）；
//   - 返回值是全新拷贝，调用方可在锁外任意使用。
func (run *chunkDownloadRun) panelSnapshot(now time.Time) *logging.ABPanel {
	if run == nil || run.ab == nil {
		return nil
	}
	// 账本快照在 run.mu 之外取（进程级单例自带锁；绝不与 run.mu 形成固定嵌套顺序）。
	q := chunkQuota.snapshot()
	gateOpen := chunkLevelMgr.bGateOpen()

	run.mu.Lock()
	defer run.mu.Unlock()

	ab := &logging.ABPanel{
		Level:          chunkLevelLabel(run.ab.level),
		LevelDesc:      chunkLevelDesc(run.ab.level),
		ShardSize:      run.shardSize,
		BlockSize:      run.wsBlockSize,
		RaceLanes:      run.ab.raceSources,
		WSMode:         run.wsMode,
		TailRaceBlocks: run.tailRaceBlocks,
		TailRaces:      run.wsTailRaces,
		Steals:         run.panelSteals,
		NetRecv:        run.netRecvTotal,
		NetEff:         run.netEffTotal,
		Cursor:         run.next - run.planStart,
	}
	// 源池逐源行 + 快/慢/剔除计数。
	if run.pool != nil {
		for _, src := range run.pool.sources {
			if src == nil {
				continue
			}
			row := logging.ABPoolSource{
				Host: hostOf(src.cand.url), BPS: src.probeBps, Winner: src.isWinner,
				Tier: src.tier.String(), Removed: src.removed,
				RemoveReason: src.removeReason, RemovedAt: src.removedAt,
			}
			switch {
			case src.removed:
				ab.RemovedN++
			case src.tier == chunkSourceTierSlow:
				ab.SlowN++
			default:
				ab.FastN++
			}
			ab.Pool = append(ab.Pool, row)
		}
	}
	// 逐分片快照：明细行 + 竞速/换源/校验/被窃计数 + 速率基线推进。
	doneShards := 0
	raceAttempted, raceMainWins, raceBackupWins := 0, 0, 0
	verifyDone, verifyTotal, retries := 0, 0, 0
	switchShardIdx := make([]int, 0, 4)
	subDur := map[string]float64{}
	subBytes := map[string]int64{}
	subShards := map[string]int{}
	subSkipped := 0
	for _, sh := range run.ab.shards {
		if sh == nil {
			continue
		}
		done := chunkShardDone(sh)
		if done {
			doneShards++
		}
		if sh.raceAttempted {
			raceAttempted++
			switch sh.raceWin {
			case "main":
				raceMainWins++
			case "backup":
				raceBackupWins++
			}
		}
		// 竞速进行中口径（审查 P2-8）：已发起竞速且胜负未决的片才算「竞速进行中」；
		// 已决胜负未收满的片（raceWin 已写）不算，收满的片更不算。
		if !done && sh.raceAttempted && sh.raceWin == "" {
			ab.RacingShards++
		}
		blocks := len(sh.blocks)
		shDone := 0
		shVerify := false
		for _, t := range sh.blocks {
			if t == nil {
				continue
			}
			retries += t.attempts
			if t.abandoned {
				continue
			}
			if t.state == chunkTaskDone {
				shDone++
			}
			if t.state == chunkTaskVerifying {
				shVerify = true
			}
		}
		verifyTotal += blocks
		verifyDone += shDone
		speed, stalled := chunkShardSpeed(sh, now)
		// 速率基线推进（下次快照的区间速率分子/分母）。
		sh.panelLastRecv = sh.received
		sh.panelLastAt = now
		host := chunkShardHostTrail(sh)
		ab.ShardRows = append(ab.ShardRows, logging.ABShardRow{
			Index: sh.index,
			Start: sh.start, End: sh.end,
			Host:   host,
			Race:   chunkShardRaceText(run, sh),
			Blocks: blocks, VerifyDone: shDone,
			SpeedBPS: speed,
			State:    chunkShardRowState(sh, done, chunkShardFailed(sh), shVerify),
			Stolen:   sh.stolen,
		})
		if sh.switches > 0 {
			switchShardIdx = append(switchShardIdx, sh.index)
		}
		ab.SlowSwitches += sh.switches
		// 分表小计聚合（按片起始主源分组，与「主源(轨迹)」首跳一致；不依赖逐片行，
		// 折叠不影响小计）。分子与分母口径一致（审查 P2-6）：只统计「有首收时刻且时长>0」
		// 的片——失败/未起始片不贡献字节也不贡献均速（时长<=0 的片连分母都没有），
		// 杜绝其虚增字节与拉低均速；被排除的片数累计进 SubtotalSkipped，渲染层在
		// 小计行尾标注「未计入 N 片（失败/未起始）」。
		if host == "" {
			host = "—"
		}
		counted := false
		if !sh.firstRecvAt.IsZero() {
			end := sh.doneAt
			if end.IsZero() {
				end = now
			}
			if d := end.Sub(sh.firstRecvAt).Seconds(); d > 0 {
				subDur[host] += d
				subBytes[host] += sh.length()
				subShards[host]++
				counted = true
			}
		}
		if !counted {
			subSkipped++
		}
		// 进行中在飞行：该片有 lane 正在拉取（owned 未收满块）。
		if !done {
			for _, t := range sh.blocks {
				if t == nil || t.abandoned || !t.owned || t.source == nil ||
					t.state == chunkTaskDone || t.state == chunkTaskFailed {
					continue
				}
				ab.Inflight = append(ab.Inflight, logging.ABInflightRow{
					Shard: sh.index, Start: sh.start, End: sh.end,
					Host:     hostOf(t.source.cand.url),
					SpeedBPS: speed, Got: t.received,
					Stalled: stalled, Verifying: t.state == chunkTaskVerifying,
					// 暂停标记（审查 P2-5）：B 级被 A 抢占暂停时全 run 在飞路统一标注，
					// 与「停滞 / 校验中」并列（映射表承诺的在飞状态标记）。
					Paused: run.ab.paused,
				})
				break // 每片一行（同一片的多个块属同一条 lane 语义）
			}
		}
	}
	ab.Shards = len(ab.ShardRows)
	ab.DoneShards = doneShards
	ab.RaceAttempted = raceAttempted
	ab.RaceMainWins = raceMainWins
	ab.RaceBackupWins = raceBackupWins
	ab.RaceLanesTotal = raceAttempted * ab.RaceLanes
	ab.VerifyDone, ab.VerifyTotal = verifyDone, verifyTotal
	ab.Retries = retries
	ab.SlowSwitchShards = switchShardIdx
	sort.Slice(ab.ShardRows, func(i, j int) bool { return ab.ShardRows[i].Index < ab.ShardRows[j].Index })
	sort.Slice(ab.Inflight, func(i, j int) bool { return ab.Inflight[i].Shard < ab.Inflight[j].Shard })
	// 块总数：全部片的计划块数之和（含 reslice 新网格）。
	for _, r := range ab.ShardRows {
		ab.Blocks += r.Blocks
	}
	// 分表小计（按字节降序，胜者/大流量源在前）。片数只统计口径内（有首收且时长>0）
	// 的片，与字节/均速严格同源。
	for host, bytes := range subBytes {
		sub := logging.ABSubtotal{Host: host, Bytes: bytes, Shards: subShards[host]}
		if d := subDur[host]; d > 0 {
			sub.AvgBPS = float64(bytes) / d
		}
		ab.Subtotals = append(ab.Subtotals, sub)
	}
	sort.Slice(ab.Subtotals, func(i, j int) bool {
		if ab.Subtotals[i].Bytes != ab.Subtotals[j].Bytes {
			return ab.Subtotals[i].Bytes > ab.Subtotals[j].Bytes
		}
		return ab.Subtotals[i].Host < ab.Subtotals[j].Host
	})
	ab.SubtotalSkipped = subSkipped
	// 事件环形缓冲拷贝 + 累计入队总数（收尾事件线「…省略 N 条」按真实总数算，审查 P2-1）。
	for _, e := range run.panelEvents {
		ab.Events = append(ab.Events, logging.ABEvent{At: e.at, Text: e.text})
	}
	ab.EventsTotal = run.panelEventsTotal
	// 尾部竞速真实胜出登记（分片统计行「#块号 M 路胜出」出处，审查 P2-3）。
	ab.TailRaceWinBlock = run.tailRaceWinBlock
	ab.TailRaceWinLanes = run.tailRaceWinLanes
	// 首片闸门。
	ab.GateActive = run.ab.firstGateActive
	ab.GateOpen = run.ab.firstGateOpen
	ab.GateReason = run.ab.firstGateReason
	ab.GateWaitedMs = run.ab.firstGateWaitedMs
	ab.GateBytes = run.ab.firstGateBytes
	// B 门禁：无 B 级在等（B 票 0 且本下载为 A）→ nil；B 级或 B 在飞 → 真实门禁状态。
	if run.ab.level == levelB || q.usedB > 0 {
		open := gateOpen
		ab.BGateOpen = &open
	}
	ab.Quota = logging.ABQuota{
		Used: q.used, Max: q.max, Peak: q.peak, UsedA: q.usedA, UsedB: q.usedB,
		AFloor: q.aFloor, BMax: q.bMax, Preemptions: q.preemptions,
	}
	// 缺口：仅在失败/终止且游标未到终点时存在（已收部分连续，缺口只可能在尾部）。
	if remaining := run.planEnd + 1 - run.next; remaining > 0 && (run.fatalErr != nil || run.aborted) {
		ab.Gap = remaining
	}
	// 变化检测指纹（面板「本轮无变化静默」用；覆盖 AB 侧全部会变的关键量）。事件量用
	// 累计入队总数（环形缓冲满后 len 不再变化，total 仍单调递增）。
	ab.Fingerprint = fmt.Sprintf("ab|%s|%d/%d|%d|%d|%d|%d|%d|%d|%d|%d|%d|%d",
		ab.Level, ab.DoneShards, ab.Shards, len(ab.Inflight), ab.RacingShards,
		ab.Steals, ab.SlowSwitches, ab.VerifyDone, ab.Retries, ab.TailRaces,
		ab.NetRecv, ab.NetEff, ab.EventsTotal)
	return ab
}

// foldABShardRows sampled 模式折叠：片数超过 limit 时保留至多 6 行代表片
// （首片/末片必含；换源片/备源胜片/尾竞速片优先，同类按片号升序），其余折叠。
// 返回（保留行, 被折叠行）；limit<=0 或未超限时原样返回（被折叠行为空）。
func foldABShardRows(rows []logging.ABShardRow, limit int) ([]logging.ABShardRow, []logging.ABShardRow) {
	if limit <= 0 || len(rows) <= limit {
		return rows, nil
	}
	const maxKept = 6
	selected := make(map[int]bool, maxKept)
	first, last := rows[0].Index, rows[len(rows)-1].Index
	selected[first] = true
	selected[last] = true
	// 代表片优先级：换源片 > 备源胜片 > 尾竞速片 > 失败片（同类按片号升序补位到 6 行）。
	pick := func(pred func(logging.ABShardRow) bool) {
		for _, r := range rows {
			if len(selected) >= maxKept {
				return
			}
			if !selected[r.Index] && pred(r) {
				selected[r.Index] = true
			}
		}
	}
	pick(func(r logging.ABShardRow) bool { return strings.Contains(r.State, "换源") })
	pick(func(r logging.ABShardRow) bool { return strings.Contains(r.Race, "备源胜") })
	pick(func(r logging.ABShardRow) bool { return strings.Contains(r.Race, "尾竞速") })
	pick(func(r logging.ABShardRow) bool { return strings.Contains(r.State, "失败") })
	kept := make([]logging.ABShardRow, 0, len(selected))
	dropped := make([]logging.ABShardRow, 0, len(rows)-len(selected))
	for _, r := range rows {
		if selected[r.Index] {
			kept = append(kept, r)
		} else {
			dropped = append(dropped, r)
		}
	}
	return kept, dropped
}
