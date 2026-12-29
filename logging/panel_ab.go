// panel_ab.go —— 多源分片 + A/B 分层（总开关 chunked-download-multi-source-ab）的
// 面板扩展段：进行中块的「策略 / 在飞 / 最近事件」三行 + 收尾块的
// 「策略 / 源池 / 分片 / 分表明细（表头+逐片+省略行）/ 分表小计 / 事件线 / 闸门 / 账本 / 游标」。
//
// 本文件与 panel.go 的分工一致：只做纯格式化，不含任何 IO 与状态收集；数据由 proxy 包
// 的 chunkDownloadRun.panelSnapshot（锁内拷贝、锁外格式化）组装成 ABPanel 挂在
// DownloadBlock.AB 上。
//
// 兼容红线：DownloadBlock.AB == nil（总开关关闭 / 非分片路径 / 旧合并器路径）时，
// RenderDownload / JSONDownload 的输出与引入本文件之前逐字节一致（渲染函数首行即返回、
// JSON 字段 omitempty 不出现），保证默认零回归。
//
// 分表明细三种模式（由 proxy 按配置 chunked-download-panel-shard-table-mode 折叠后回填）：
//   - full / sampled（未超折叠阈值）：表头 + 逐片行全列 + 分表小计；
//   - sampled 超阈值：至多 6 行代表片（首片/末片/换源片/备源胜片/尾竞速片优先）+ 1 行
//     省略提示，分表小计不受折叠影响照常输出（汇总数字不依赖逐片行）；
//   - off：不输出明细表与小计，回退原方案五形态（「策略」行落点片段 + 独立「落点」行）。
package logging

import (
	"fmt"
	"strings"
	"time"
)

// ABPanel 多源分片 AB 引擎的面板快照（proxy 侧锁内拷贝产物；本包只读渲染）。
type ABPanel struct {
	// TableMode 分表明细模式：full / sampled / off（proxy 已按配置折叠完毕）。
	TableMode string
	// Level 等级：A / B。
	Level string
	// LevelDesc 等级注解：客户端在等 / 后台预取。
	LevelDesc string
	// ShardSize / BlockSize 本次分片与块大小（字节）。
	ShardSize, BlockSize int64
	// Shards / Blocks 分片计划数与块总数。
	Shards, Blocks int
	// DoneShards 已完成分片数。
	DoneShards int
	// RacingShards 竞速进行中（已发起竞速且尚未收满）的分片数。
	RacingShards int
	// Inflight 在飞行（进行中块逐路行；渲染至多 8 行，超出折叠计数）。
	Inflight []ABInflightRow
	// Events 事件环形缓冲拷贝（最近事件行取末 2 条；收尾事件线全量带折叠）。
	Events []ABEvent
	// Pool 源池逐源行。
	Pool []ABPoolSource
	// FastN / SlowN / RemovedN 源池快层/慢层/已剔除源数（策略行摘要）。
	FastN, SlowN, RemovedN int
	// RaceAttempted 已发起竞速策略A的分片数；RaceLanes 单片竞速路数；
	// RaceLanesTotal 竞速总路数（Attempted×Lanes）；RaceMainWins / RaceBackupWins 胜方计数。
	RaceAttempted                int
	RaceLanes                    int
	RaceLanesTotal               int
	RaceMainWins, RaceBackupWins int
	// WSMode work-stealing 是否开启（分片行「窃取 …」的措辞来源）。
	WSMode bool
	// Steals 全局窃取次数（与逐片「被窃N」之和恒等，proxy 侧同一计数点维护）。
	Steals int
	// TailRaceBlocks 尾部竞速配置块数；TailRaces 实际竞速次数（0 = 未发生）；
	// TailRaceWinBlock / TailRaceWinLanes 真实胜出登记（「#块号 M 路胜出」出处，
	// lanes==0 = 尚无胜出记录，回落「（竞速 N 次）」旧口径）。
	TailRaceBlocks, TailRaces          int
	TailRaceWinBlock, TailRaceWinLanes int
	// SlowSwitches 慢分片换源总次数；SlowSwitchShards 发生换源的分片号（至多展示 3 个）。
	SlowSwitches     int
	SlowSwitchShards []int
	// VerifyDone / VerifyTotal 校验通过块数 / 块总数（按片区间归属）。
	VerifyDone, VerifyTotal int
	// Retries 失败重试次数（全部块失败尝试累计）。
	Retries int
	// ShardRows 分表明细行（proxy 已折叠：full/sampled 全列或代表行 + ShardsFolded）。
	ShardRows []ABShardRow
	// ShardsFolded 被折叠省略的片数（>0 时输出省略提示行）。
	ShardsFolded int
	// FoldedFailed / FoldedSwitches 被折叠集合中含失败片/换源片的真实数量：
	// 省略提示按真实情况表述（「…其余 N 片省略（含失败 M 片）」），不得一律写
	// 「常规完成」（审查 P2-4）。
	FoldedFailed, FoldedSwitches int
	// Subtotals 分表小计（每源一片；折叠不影响；mode=off 时兼作「落点」行数据源）。
	Subtotals []ABSubtotal
	// SubtotalSkipped 分表小计口径外片数（无首收时刻或时长<=0 的失败/未起始片）：
	// >0 时小计行尾标注「未计入 N 片（失败/未起始）」（审查 P2-6）。
	SubtotalSkipped int
	// EventsTotal 事件累计入队总数（≥ len(Events)；环形缓冲截断时两者不等）：
	// 收尾事件线「…省略 N 条」按真实总数计算（审查 P2-1）。
	EventsTotal int
	// GateActive / GateOpen / GateReason / GateWaitedMs / GateBytes 首片闸门快照。
	GateActive   bool
	GateOpen     bool
	GateReason   string
	GateWaitedMs int64
	GateBytes    int64
	// BGateOpen B 门禁状态：nil = 无 B 级在等；true = 开门；false = 关闭等待。
	BGateOpen *bool
	// Quota 账本快照。
	Quota ABQuota
	// NetRecv / NetEff 本层接收 / 有效交付字节（冗余 = Recv-Eff）。
	NetRecv, NetEff int64
	// Cursor 已按序交付字节；Gap 缺口字节（0 = 无）。
	Cursor, Gap int64
	// Fingerprint 变化检测指纹（proxy 侧组装：关键计数拼接；面板「本轮无变化静默」用，
	// 不参与渲染）。
	Fingerprint string
}

// ABInflightRow 进行中块「在飞」一行。
type ABInflightRow struct {
	// Shard 分片序号（0 起）。
	Shard int
	// Start / End 该片当前闭区间（含）。
	Start, End int64
	// Host 当前源 host。
	Host string
	// SpeedBPS 该片区间速率（两次面板快照差；完成片为全程均值，字节/秒）。
	SpeedBPS float64
	// Got 该片已收字节。
	Got int64
	// Stalled 自上次面板快照以来该片零进展（停滞标记）。
	Stalled bool
	// Verifying 校验中（work-stealing 后台校验未通过前不交付）。
	Verifying bool
	// Paused 被 A 级抢占暂停（B 级 run 级暂停态；零进展的精确成因标注，
	// 与「停滞 / 校验中」并列；审查 P2-5）。
	Paused bool
}

// ABEvent 一次策略事件（最近事件行 / 收尾事件线）。
type ABEvent struct {
	// At 事件时刻。
	At time.Time
	// Text 事件短语（竞速#3 备源胜出 / 闸门放行(0.31s) / 慢分片#7换源 …）。
	Text string
}

// ABPoolSource 源池一行。
type ABPoolSource struct {
	// Host 源 host。
	Host string
	// BPS 预探测实测吞吐（0 = 未探测，渲染 —）。
	BPS float64
	// Winner 是否胜者源。
	Winner bool
	// Tier fast / slow（banned 一律 Removed=true）。
	Tier string
	// Removed 是否已剔除；RemoveReason 剔除原因枚举；RemovedAt 剔除时刻。
	Removed      bool
	RemoveReason string
	RemovedAt    time.Time
}

// ABShardRow 分表明细一行（修订版方案五表格列：片# 区间 主源(轨迹) 竞速 块 校验 速率 状态）。
type ABShardRow struct {
	// Index 片号（0 起，渲染 #00 补零对齐）。
	Index int
	// Start / End该片闭区间（含）。
	Start, End int64
	// Host 主源(轨迹)：单源为主源 host；换源过为「旧源→新源」。
	Host string
	// Race 竞速列文本（主源胜(2路) / 备源胜(2路) / 主源胜+尾竞速3路 / —）。
	Race string
	// Blocks 该片按计划划分的原始块数（被窃走的块仍算本片）。
	Blocks int
	// VerifyDone 该片区间内校验通过的块数。
	VerifyDone int
	// SpeedBPS 该片速率（完成片=全程均值；在飞片=区间速率；0 渲染 —）。
	SpeedBPS float64
	// State 状态列文本（完成 / 完成·被窃N / 换源N次 / 下载中 / 校验中 / 失败）。
	State string
	// Stolen 该片被其它源 worker 窃取完成的块数（逐片之和恒等于全局窃取次数）。
	Stolen int
}

// ABSubtotal 分表小计一行（各源几片几兆、均速）。
type ABSubtotal struct {
	// Host 源 host。
	Host string
	// Shards 落点该片数；Bytes 落点字节合计。
	Shards int
	Bytes  int64
	// AvgBPS 平均速率（Bytes/首末片时间窗；0 渲染 —）。
	AvgBPS float64
}

// ABQuota 在飞账本快照（峰值/上限/A·B 分布/抢占次数）。
type ABQuota struct {
	Used, Max, Peak int64
	UsedA, UsedB    int64
	AFloor, BMax    int64
	Preemptions     int64
}

// renderABSection 渲染 AB 面板段（AB==nil 时零输出——兼容红线）：
//   - 进行中（b.Result==""）：策略 / 在飞（≤8 行+折叠计数）/ 最近事件 三行；
//   - 收尾（b.Result!=""）：策略 / 源池 / 分片 / 分表明细+小计（off 模式为「落点」行）/
//     事件线 / 闸门 / 账本，随后轮询段原样输出，「游标」行由 renderABCursorLine 在其后补出。
func renderABSection(sb *strings.Builder, b DownloadBlock) {
	ab := b.AB
	if ab == nil {
		return
	}
	if b.Result == "" {
		sb.WriteString(panelLine("策略", abStrategyRunningText(ab)))
		if len(ab.Inflight) > 0 {
			shown := ab.Inflight
			if len(shown) > 8 {
				rest := shown[8:]
				stalled := 0
				for _, r := range rest {
					if r.Stalled {
						stalled++
					}
				}
				shown = shown[:8]
				sb.WriteString(panelLine("在飞", abInflightText(shown[0])))
				for _, r := range shown[1:] {
					sb.WriteString(panelLine("", abInflightText(r)))
				}
				sb.WriteString(panelLine("", fmt.Sprintf("… 其余 %d 路在飞（停滞 %d）", len(rest), stalled)))
			} else {
				sb.WriteString(panelLine("在飞", abInflightText(shown[0])))
				for _, r := range shown[1:] {
					sb.WriteString(panelLine("", abInflightText(r)))
				}
			}
		}
		if ev := abRecentEventsText(ab, 2); ev != "" {
			// 「最近事件」标签已占满 8 显示列：内容前补一个空格（与设计样例一致）。
			sb.WriteString(panelLine("最近事件", " "+ev))
		}
		return
	}
	// —— 收尾形态 ——
	sb.WriteString(panelLine("策略", abStrategyFinalText(ab)))
	if len(ab.Pool) > 0 {
		sb.WriteString(panelLine("源池", abPoolText(ab.Pool)))
	}
	sb.WriteString(panelLine("分片", abShardStatsText(ab)))
	switch ab.TableMode {
	case "off":
		// 表关闭模式：不输出明细表与小计，回退原方案五形态的独立「落点」行
		//（三种模式下各源汇总恰好输出一次：full/sampled 在「分表小计」、off 在「落点」）。
		if len(ab.Subtotals) > 0 {
			sb.WriteString(panelLine("落点", " "+abSitesFullText(ab.Subtotals)))
		}
	default:
		if len(ab.ShardRows) > 0 {
			abWriteShardTable(sb, ab)
		}
		if len(ab.Subtotals) > 0 {
			sb.WriteString(panelLine("分表小计", " "+abSubtotalText(ab)))
		}
	}
	if line := abTimelineText(ab.Events, ab.EventsTotal, 6); line != "" {
		sb.WriteString(panelLine("事件线", " "+line))
	}
	sb.WriteString(panelLine("闸门", abGateText(ab)))
	sb.WriteString(panelLine("账本", abLedgerText(ab)))
}

// renderABCursorLine AB 收尾块的「游标」行（轮询段之后；AB==nil 或进行中零输出）。
func renderABCursorLine(sb *strings.Builder, b DownloadBlock) {
	ab := b.AB
	if ab == nil || b.Result == "" {
		return
	}
	sb.WriteString(panelLine("游标", fmt.Sprintf("[%s – %s] 连续 · 缺口 %s",
		abOffsetLabel(0), formatSize(ab.Cursor), gapLabel(ab.Gap))))
}

// abOffsetLabel 游标区间起点（0 渲染为「0」，与设计样例一致）。
func abOffsetLabel(v int64) string {
	if v == 0 {
		return "0"
	}
	return formatSize(v)
}

// //////////////////  各行文本拼装  start  ////////////////////////////////////////////////

// abStrategyRunningText 进行中块「策略」行。
func abStrategyRunningText(ab *ABPanel) string {
	var sb strings.Builder
	fmt.Fprintf(&sb, "分片引擎 on · 等级=%s · %d 片/%d 块 · 完成 %d 片", ab.Level, ab.Shards, ab.Blocks, ab.DoneShards)
	sb.WriteString(fmt.Sprintf(" · 在飞 %d 路", len(ab.Inflight)))
	if hosts := abInflightHostCounts(ab); len(hosts) > 0 {
		parts := make([]string, 0, len(hosts))
		for _, h := range hosts {
			parts = append(parts, h)
		}
		sb.WriteString("（" + strings.Join(parts, " · ") + "）")
	}
	if ab.RacingShards > 0 {
		fmt.Fprintf(&sb, " · 竞速进行中 %d 片", ab.RacingShards)
	}
	fmt.Fprintf(&sb, " · 账本 %d/%d（A%d·B%d）", ab.Quota.Used, ab.Quota.Max, ab.Quota.UsedA, ab.Quota.UsedB)
	sb.WriteString(" · " + abBGateShortText(ab.BGateOpen))
	return sb.String()
}

// abStrategyFinalText 收尾块「策略」行（mode=off 时附落点片段，回到原方案五形态）。
func abStrategyFinalText(ab *ABPanel) string {
	var sb strings.Builder
	fmt.Fprintf(&sb, "等级=%s（%s）· %d 片/%d 块 · 源池 快%d·慢%d", ab.Level, ab.LevelDesc,
		ab.Shards, ab.Blocks, ab.FastN, ab.SlowN)
	if ab.RemovedN > 0 {
		fmt.Fprintf(&sb, "→中途剔除%d", ab.RemovedN)
	}
	if ab.TableMode == "off" && len(ab.Subtotals) > 0 {
		sb.WriteString(" · 落点 " + abSitesShortText(ab.Subtotals))
	}
	return sb.String()
}

// abPoolText 源池行：`h1 642KB/s（胜者）· h2 588KB/s · h3 214KB/s（慢层→17:25:02 剔除 slow_source）`。
// 已剔除源按真实层级标注（修订版样例口径：慢层源剔除带「慢层→」前缀）。
func abPoolText(pool []ABPoolSource) string {
	parts := make([]string, 0, len(pool))
	for _, s := range pool {
		p := s.Host + " " + emptyDash(probeBpsText(s.BPS))
		switch {
		case s.Removed && s.Tier == "slow":
			p += fmt.Sprintf("（慢层→%s 剔除 %s）", s.RemovedAt.Format("15:04:05"), emptyDash(s.RemoveReason))
		case s.Removed:
			p += fmt.Sprintf("（→%s 剔除 %s）", s.RemovedAt.Format("15:04:05"), emptyDash(s.RemoveReason))
		case s.Winner:
			p += "（胜者）"
		case s.Tier == "slow":
			p += "（慢层）"
		}
		parts = append(parts, p)
	}
	return strings.Join(parts, " · ")
}

// abShardStatsText 收尾块「分片」统计行。
func abShardStatsText(ab *ABPanel) string {
	var sb strings.Builder
	fmt.Fprintf(&sb, "完成 %d/%d", ab.DoneShards, ab.Shards)
	if ab.RaceAttempted > 0 {
		fmt.Fprintf(&sb, " · 竞速 %d 路（主胜 %d · 备胜 %d）", ab.RaceLanesTotal, ab.RaceMainWins, ab.RaceBackupWins)
	}
	if ab.TailRaceBlocks > 0 {
		switch {
		case ab.TailRaces > 0 && ab.TailRaceWinLanes > 0:
			// 修订版样例口径：尾部竞速 N 块（#块号 M 路胜出）。
			fmt.Fprintf(&sb, " · 尾部竞速 %d 块（#%d %d 路胜出）",
				ab.TailRaceBlocks, ab.TailRaceWinBlock, ab.TailRaceWinLanes)
		case ab.TailRaces > 0:
			// 竞速发生过但无胜出登记（全部副本失败重排）：保留次数口径兜底。
			fmt.Fprintf(&sb, " · 尾部竞速 %d 块（竞速 %d 次）", ab.TailRaceBlocks, ab.TailRaces)
		default:
			fmt.Fprintf(&sb, " · 尾部竞速 %d 块", ab.TailRaceBlocks)
		}
	}
	if ab.WSMode {
		// 修订版样例口径：窃取 N 次（ws 开）；关闭时不加后缀。
		fmt.Fprintf(&sb, " · 窃取 %d 次（ws 开）", ab.Steals)
	} else {
		sb.WriteString(" · 窃取 关闭")
	}
	if ab.SlowSwitches > 0 {
		fmt.Fprintf(&sb, " · 慢分片换源 %d", ab.SlowSwitches)
		if len(ab.SlowSwitchShards) > 0 {
			idx := make([]string, 0, len(ab.SlowSwitchShards))
			for _, i := range ab.SlowSwitchShards {
				idx = append(idx, fmt.Sprintf("#%d", i))
			}
			limit := idx
			if len(limit) > 3 {
				limit = limit[:3]
			}
			sb.WriteString("（" + strings.Join(limit, " ") + "）")
		}
	}
	fmt.Fprintf(&sb, " · 校验 %d/%d", ab.VerifyDone, ab.VerifyTotal)
	if ab.Retries > 0 {
		fmt.Fprintf(&sb, " · 失败重试 %d", ab.Retries)
	}
	return sb.String()
}

// abWriteShardTable 分表明细表：表头 + 逐片行（等宽空格对齐）+ 省略提示行。
func abWriteShardTable(sb *strings.Builder, ab *ABPanel) {
	header := []string{"片#", "区间", "主源(轨迹)", "竞速", "块", "校验", "速率", "状态"}
	cells := make([][]string, 0, len(ab.ShardRows))
	for _, r := range ab.ShardRows {
		cells = append(cells, []string{
			fmt.Sprintf("#%02d", r.Index),
			fmt.Sprintf("[%s – %s]", abOffsetLabel(r.Start), formatSize(r.End)),
			emptyDash(r.Host),
			emptyDash(r.Race),
			fmt.Sprintf("%d", r.Blocks),
			fmt.Sprintf("%d/%d", r.VerifyDone, r.Blocks),
			emptyDash(bpsCellText(r.SpeedBPS)),
			emptyDash(r.State),
		})
	}
	widths := make([]int, len(header))
	for i, h := range header {
		widths[i] = displayWidth(h)
	}
	for _, row := range cells {
		for i, c := range row {
			if w := displayWidth(c); w > widths[i] {
				widths[i] = w
			}
		}
	}
	// 列间固定 2 个空格：宽度含 2 列间隔（末列除外）。
	for i := range widths {
		if i < len(widths)-1 {
			widths[i] += 2
		}
	}
	pad := func(sb *strings.Builder, row []string) {
		var line strings.Builder
		for i, c := range row {
			line.WriteString(c)
			if w := widths[i] - displayWidth(c); w > 0 {
				line.WriteString(strings.Repeat(" ", w))
			}
		}
		sb.WriteString(panelLine("", strings.TrimRight(line.String(), " ")))
	}
	var head strings.Builder
	for i, h := range header {
		head.WriteString(h)
		if w := widths[i] - displayWidth(h); w > 0 {
			head.WriteString(strings.Repeat(" ", w))
		}
	}
	// 「分表明细」标签已占满 8 显示列：表头内容前补一个空格（与设计样例一致）。
	sb.WriteString(panelLine("分表明细", " "+strings.TrimRight(head.String(), " ")))
	for _, row := range cells {
		pad(sb, row)
	}
	if ab.ShardsFolded > 0 {
		// 省略提示按被折叠集合的真实构成表述（审查 P2-4）：含失败片/换源片时不得写
		// 「常规完成」，改列真实构成（「…其余 N 片省略（含失败 M 片 · 换源 K 片）」）。
		var composition string
		var comps []string
		if ab.FoldedFailed > 0 {
			comps = append(comps, fmt.Sprintf("失败 %d 片", ab.FoldedFailed))
		}
		if ab.FoldedSwitches > 0 {
			comps = append(comps, fmt.Sprintf("换源 %d 片", ab.FoldedSwitches))
		}
		if len(comps) > 0 {
			composition = fmt.Sprintf("（含%s）", strings.Join(comps, " · "))
		}
		folded := fmt.Sprintf("其余 %d 片省略%s", ab.ShardsFolded, composition)
		if composition == "" {
			folded = fmt.Sprintf("其余 %d 片常规完成，省略", ab.ShardsFolded)
		}
		sb.WriteString(panelLine("", fmt.Sprintf("（…%s（明细全量可设 chunked-download-panel-shard-table-mode=full））", folded)))
	}
}

// abSubtotalText 分表小计行：`h1 8 片 27.2MB 均 984KB/s · h2 4 片 9.4MB 均 570KB/s`；
// 小计口径外（无首收/时长<=0 的失败/未起始片）片数 >0 时行尾标注
// 「未计入 N 片（失败/未起始）」（审查 P2-6：分子分母口径一致后如实告知差值）。
func abSubtotalText(ab *ABPanel) string {
	parts := make([]string, 0, len(ab.Subtotals))
	for _, s := range ab.Subtotals {
		p := fmt.Sprintf("%s %d 片 %s", s.Host, s.Shards, formatSize(s.Bytes))
		if s.AvgBPS > 0 {
			p += " 均 " + formatBPS(s.AvgBPS)
		}
		parts = append(parts, p)
	}
	if ab.SubtotalSkipped > 0 {
		parts = append(parts, fmt.Sprintf("未计入 %d 片（失败/未起始）", ab.SubtotalSkipped))
	}
	return strings.Join(parts, " · ")
}

// abSitesShortText mode=off 时策略行的落点片段：`1ms.run 8片 · gh-proxy 4片`。
func abSitesShortText(subs []ABSubtotal) string {
	parts := make([]string, 0, len(subs))
	for _, s := range subs {
		parts = append(parts, fmt.Sprintf("%s %d片", s.Host, s.Shards))
	}
	return strings.Join(parts, " · ")
}

// abSitesFullText mode=off 的独立「落点」行（原方案五形态）：
// `h1 8 片 27.2MB ● 均 984KB/s · h2 4 片 9.4MB ● 均 570KB/s`。
func abSitesFullText(subs []ABSubtotal) string {
	parts := make([]string, 0, len(subs))
	for _, s := range subs {
		p := fmt.Sprintf("%s %d 片 %s", s.Host, s.Shards, formatSize(s.Bytes))
		if s.AvgBPS > 0 {
			p += " ● 均 " + formatBPS(s.AvgBPS)
		}
		parts = append(parts, p)
	}
	return strings.Join(parts, " · ")
}

// abTimelineText 收尾事件线：`t1 e1 → t2 e2 → …`；超过 max 条按「前 2 + 后 2 + 中间计数」
// 折叠。total 为事件累计入队总数（≥ len(events)，环形缓冲截断时更大）：省略计数按真实
// 总数计算，不因缓冲截断失真（审查 P2-1）。
func abTimelineText(events []ABEvent, total, max int) string {
	if len(events) == 0 {
		return ""
	}
	if total < len(events) {
		total = len(events)
	}
	render := func(e ABEvent) string {
		return e.At.Format("15:04:05") + " " + e.Text
	}
	if max < 4 {
		max = 4
	}
	var parts []string
	if len(events) <= max && total <= max {
		for _, e := range events {
			parts = append(parts, render(e))
		}
	} else {
		omitted := total - 4
		if omitted < 0 {
			omitted = 0
		}
		parts = append(parts, render(events[0]), render(events[1]))
		parts = append(parts, fmt.Sprintf("…省略 %d 条", omitted))
		parts = append(parts, render(events[len(events)-2]), render(events[len(events)-1]))
	}
	return strings.Join(parts, " → ")
}

// abRecentEventsText 进行中块「最近事件」行：取最近 n 条、新事件在前。
func abRecentEventsText(ab *ABPanel, n int) string {
	if len(ab.Events) == 0 || n <= 0 {
		return ""
	}
	parts := make([]string, 0, n)
	for i := len(ab.Events) - 1; i >= 0 && len(parts) < n; i-- {
		parts = append(parts, ab.Events[i].At.Format("15:04:05")+" "+ab.Events[i].Text)
	}
	return strings.Join(parts, " · ")
}

// abGateText 收尾块「闸门」行。
func abGateText(ab *ABPanel) string {
	var sb strings.Builder
	switch {
	case ab.GateActive && ab.GateOpen:
		fmt.Fprintf(&sb, "首片 %s/%s 放行后续 %d 片",
			formatDuration(time.Duration(ab.GateWaitedMs)*time.Millisecond), formatSize(ab.GateBytes), maxInt(ab.Shards-1, 0))
	case ab.GateActive:
		fmt.Fprintf(&sb, "首片闸门 未放行（已等 %dms）", ab.GateWaitedMs)
	default:
		sb.WriteString("首片快速路径 未启用")
	}
	sb.WriteString(" · " + abBGateFinalText(ab.BGateOpen))
	return sb.String()
}

// abLedgerText 收尾块「账本」行。
func abLedgerText(ab *ABPanel) string {
	var sb strings.Builder
	fmt.Fprintf(&sb, "峰值 %d/%d（A %d · B %d · A保底%d · B上限%d）· 抢占 %d",
		ab.Quota.Peak, ab.Quota.Max, ab.Quota.UsedA, ab.Quota.UsedB, ab.Quota.AFloor, ab.Quota.BMax, ab.Quota.Preemptions)
	fmt.Fprintf(&sb, " · 接收 %s · 有效 %s", formatSize(ab.NetRecv), formatSize(ab.NetEff))
	if redundant := ab.NetRecv - ab.NetEff; redundant > 0 && ab.NetRecv > 0 {
		fmt.Fprintf(&sb, " · 冗余 %s（%.1f%%）", formatSize(redundant), float64(redundant)/float64(ab.NetRecv)*100)
	} else {
		fmt.Fprintf(&sb, " · 冗余 %s", formatSize(0))
	}
	return sb.String()
}

// abInflightText 进行中块「在飞」一行：`#4 [12MB – 15MB]  ← h  ● 1.02MB/s  已收 1.8MB  停滞`。
// 状态标记（审查 P2-5）：校验中 / 停滞 / 暂停 并列；暂停（B 级被 A 抢占）是零进展的
// 精确成因，标注暂停时不再并列显示停滞。
func abInflightText(r ABInflightRow) string {
	speed := "—"
	if r.SpeedBPS > 0 {
		speed = formatBPS(r.SpeedBPS)
	}
	state := ""
	if r.Verifying {
		state = " 校验中"
	}
	switch {
	case r.Paused:
		state += " 暂停"
	case r.Stalled:
		state += " 停滞"
	}
	return fmt.Sprintf("#%d [%s – %s]  ← %s  ● %s  已收 %s%s",
		r.Shard, abOffsetLabel(r.Start), formatSize(r.End), emptyDash(r.Host), speed,
		formatSize(r.Got), strings.TrimLeft(state, " "))
}

// abInflightHostCounts 在飞路按 host 聚合：`1ms.run×2 · gh-proxy×1`（出现顺序保持首见序）。
func abInflightHostCounts(ab *ABPanel) []string {
	order := make([]string, 0, len(ab.Inflight))
	counts := map[string]int{}
	for _, r := range ab.Inflight {
		if _, ok := counts[r.Host]; !ok {
			order = append(order, r.Host)
		}
		counts[r.Host]++
	}
	out := make([]string, 0, len(order))
	for _, h := range order {
		out = append(out, fmt.Sprintf("%s×%d", emptyDash(h), counts[h]))
	}
	return out
}

// abBGateShortText 进行中策略行的 B 门禁短语（紧凑）。
func abBGateShortText(open *bool) string {
	if open == nil {
		return "B门禁 —（无B级）"
	}
	if *open {
		return "B门禁 开"
	}
	return "B门禁 关"
}

// abBGateFinalText 收尾闸门行的 B 门禁短语。
func abBGateFinalText(open *bool) string {
	if open == nil {
		return "B 门禁 —（无 B 级在等）"
	}
	if *open {
		return "B 门禁 开"
	}
	return "B 门禁 关（等 A 进度）"
}

// probeBpsText 源池吞吐（0 = —）。
func probeBpsText(bps float64) string {
	if bps <= 0 {
		return ""
	}
	return formatBPS(bps)
}

// bpsCellText 明细表速率列（0 = —，不留空）。
func bpsCellText(bps float64) string {
	if bps <= 0 {
		return ""
	}
	return formatBPS(bps)
}

// maxInt 两数取大（闸门放行片数防御）。
func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

// //////////////////  各行文本拼装  end  //////////////////////////////////////////////////

// //////////////////  JSON 模式（只增字段）  start  ////////////////////////////////////////

// jsonAB JSON 模式的 AB 扩展对象（挂在 download 行新键 ab 下；既有键完全不动）。
type jsonAB struct {
	Level        string `json:"level"`
	LevelDesc    string `json:"level_desc,omitempty"`
	TableMode    string `json:"table_mode"`
	ShardSize    int64  `json:"shard_size"`
	BlockSize    int64  `json:"block_size"`
	Shards       int    `json:"shards"`
	Blocks       int    `json:"blocks"`
	DoneShards   int    `json:"done_shards"`
	Inflight     int    `json:"inflight"`
	RacingShards int    `json:"racing_shards"`
	// 竞速/窃取/降级统计
	RaceAttempted  int  `json:"race_attempted"`
	RaceMainWins   int  `json:"race_main_wins"`
	RaceBackupWins int  `json:"race_backup_wins"`
	WSMode         bool `json:"ws_mode"`
	Steals         int  `json:"steals"`
	TailRaceBlocks int  `json:"tail_race_blocks,omitempty"`
	TailRaces      int  `json:"tail_races,omitempty"`
	SlowSwitches   int  `json:"slow_switches"`
	VerifyDone     int  `json:"verify_done"`
	VerifyTotal    int  `json:"verify_total"`
	Retries        int  `json:"retries"`
	// 尾部竞速真实胜出登记（lanes==0 = 无胜出记录）
	TailRaceWinBlock int `json:"tail_race_win_block,omitempty"`
	TailRaceWinLanes int `json:"tail_race_win_lanes,omitempty"`
	// 小计口径外片数与事件累计入队总数（审查 P2-1/P2-6）
	SubtotalSkipped int `json:"subtotal_skipped,omitempty"`
	EventsTotal     int `json:"events_total"`
	// 账本与本层口径
	Quota   jsonABQuota `json:"quota"`
	NetRecv int64       `json:"net_recv"`
	NetEff  int64       `json:"net_eff"`
	Cursor  int64       `json:"cursor"`
	Gap     int64       `json:"gap"`
	// 明细（折叠后）与事件
	ShardsFolded   int              `json:"shards_folded,omitempty"`
	FoldedFailed   int              `json:"shards_folded_failed,omitempty"`
	FoldedSwitches int              `json:"shards_folded_switches,omitempty"`
	ShardRows      []jsonABShard    `json:"shard_rows,omitempty"`
	Subtotals      []jsonABSubtotal `json:"subtotals,omitempty"`
	Pool           []jsonABPool     `json:"pool,omitempty"`
	Events         []jsonABEvent    `json:"events,omitempty"`
}

type jsonABQuota struct {
	Used        int64 `json:"used"`
	Max         int64 `json:"max"`
	Peak        int64 `json:"peak"`
	UsedA       int64 `json:"used_a"`
	UsedB       int64 `json:"used_b"`
	AFloor      int64 `json:"a_floor"`
	BMax        int64 `json:"b_max"`
	Preemptions int64 `json:"preemptions"`
}

type jsonABShard struct {
	Index      int    `json:"index"`
	Start      int64  `json:"start"`
	End        int64  `json:"end"`
	Host       string `json:"host,omitempty"`
	Race       string `json:"race,omitempty"`
	Blocks     int    `json:"blocks"`
	VerifyDone int    `json:"verify_done"`
	SpeedBPS   int64  `json:"speed_bps"`
	State      string `json:"state"`
	Stolen     int    `json:"stolen,omitempty"`
}

type jsonABSubtotal struct {
	Host   string `json:"host"`
	Shards int    `json:"shards"`
	Bytes  int64  `json:"bytes"`
	AvgBPS int64  `json:"avg_bps"`
}

type jsonABPool struct {
	Host         string `json:"host"`
	BPS          int64  `json:"bps,omitempty"`
	Winner       bool   `json:"winner,omitempty"`
	Tier         string `json:"tier"`
	Removed      bool   `json:"removed,omitempty"`
	RemoveReason string `json:"remove_reason,omitempty"`
}

type jsonABEvent struct {
	TS   string `json:"ts"`
	Text string `json:"text"`
}

// abJSON 把 ABPanel 转成 JSON 模式的 ab 对象（nil → nil，不出现该键）。
func abJSON(ab *ABPanel) *jsonAB {
	if ab == nil {
		return nil
	}
	v := &jsonAB{
		Level: ab.Level, LevelDesc: ab.LevelDesc, TableMode: ab.TableMode,
		ShardSize: ab.ShardSize, BlockSize: ab.BlockSize,
		Shards: ab.Shards, Blocks: ab.Blocks, DoneShards: ab.DoneShards,
		Inflight: len(ab.Inflight), RacingShards: ab.RacingShards,
		RaceAttempted: ab.RaceAttempted, RaceMainWins: ab.RaceMainWins, RaceBackupWins: ab.RaceBackupWins,
		WSMode: ab.WSMode, Steals: ab.Steals,
		TailRaceBlocks: ab.TailRaceBlocks, TailRaces: ab.TailRaces,
		SlowSwitches: ab.SlowSwitches, VerifyDone: ab.VerifyDone, VerifyTotal: ab.VerifyTotal,
		Retries:          ab.Retries,
		TailRaceWinBlock: ab.TailRaceWinBlock, TailRaceWinLanes: ab.TailRaceWinLanes,
		SubtotalSkipped: ab.SubtotalSkipped, EventsTotal: ab.EventsTotal,
		Quota: jsonABQuota{
			Used: ab.Quota.Used, Max: ab.Quota.Max, Peak: ab.Quota.Peak,
			UsedA: ab.Quota.UsedA, UsedB: ab.Quota.UsedB,
			AFloor: ab.Quota.AFloor, BMax: ab.Quota.BMax, Preemptions: ab.Quota.Preemptions,
		},
		NetRecv: ab.NetRecv, NetEff: ab.NetEff, Cursor: ab.Cursor, Gap: ab.Gap,
		ShardsFolded: ab.ShardsFolded,
	}
	for _, r := range ab.ShardRows {
		v.ShardRows = append(v.ShardRows, jsonABShard{
			Index: r.Index, Start: r.Start, End: r.End, Host: r.Host, Race: r.Race,
			Blocks: r.Blocks, VerifyDone: r.VerifyDone, SpeedBPS: int64(r.SpeedBPS),
			State: r.State, Stolen: r.Stolen,
		})
	}
	for _, s := range ab.Subtotals {
		v.Subtotals = append(v.Subtotals, jsonABSubtotal{
			Host: s.Host, Shards: s.Shards, Bytes: s.Bytes, AvgBPS: int64(s.AvgBPS)})
	}
	for _, p := range ab.Pool {
		v.Pool = append(v.Pool, jsonABPool{
			Host: p.Host, BPS: int64(p.BPS), Winner: p.Winner, Tier: p.Tier,
			Removed: p.Removed, RemoveReason: p.RemoveReason})
	}
	for _, e := range ab.Events {
		v.Events = append(v.Events, jsonABEvent{TS: e.At.Format(time.RFC3339Nano), Text: e.Text})
	}
	return v
}

// //////////////////  JSON 模式（只增字段）  end  //////////////////////////////////////////
