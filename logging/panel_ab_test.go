// panel_ab_test.go —— AB 面板段渲染层的单元测试（logging 包内，纯格式化断言）：
//   - JSON 模式只增字段（ab 键出现、既有键不受影响）；
//   - 事件线折叠（前 2 + 省略计数 + 后 2）；
//   - 分表明细表对齐（表头/逐片行共用列宽）；
//   - 在飞行超过 8 行折叠计数。
package logging

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"
)

// TestJSONDownloadWithABOnlyAddsKeys JSON 兼容：带 AB 快照时新增 ab 键，
// 既有键名与结构完全不变（老消费者不受影响）。
func TestJSONDownloadWithABOnlyAddsKeys(t *testing.T) {
	open := true
	base := DownloadBlock{ID: 7, Mode: "client", Via: "", Total: 100, ClientBytes: 10, UpstreamBytes: 20}
	withAB := base
	withAB.AB = &ABPanel{
		TableMode: "sampled", Level: "A", LevelDesc: "客户端在等",
		Shards: 3, Blocks: 6, DoneShards: 2, WSMode: true, Steals: 2,
		ShardRows: []ABShardRow{{Index: 0, Start: 0, End: 100, Host: "h1", Race: "主源胜(2路)",
			Blocks: 2, VerifyDone: 2, SpeedBPS: 1024, State: "完成·被窃2", Stolen: 2}},
		Subtotals: []ABSubtotal{{Host: "h1", Shards: 1, Bytes: 101, AvgBPS: 512}},
		Pool:      []ABPoolSource{{Host: "h1", BPS: 642, Winner: true, Tier: "fast"}},
		Events:    []ABEvent{{At: time.Unix(1700000000, 0), Text: "等级A登记"}},
		Quota:     ABQuota{Used: 4, Max: 40, Peak: 6, UsedA: 4, AFloor: 16, BMax: 24},
		NetRecv:   110, NetEff: 101, Cursor: 101,
		BGateOpen: &open,
	}
	var baseMap, abMap map[string]any
	if err := json.Unmarshal([]byte(JSONDownload(base)), &baseMap); err != nil {
		t.Fatalf("无 AB 的 JSON 解析失败: %v", err)
	}
	if err := json.Unmarshal([]byte(JSONDownload(withAB)), &abMap); err != nil {
		t.Fatalf("带 AB 的 JSON 解析失败: %v", err)
	}
	// 既有键集合完全一致 + 只多一个 ab。
	if len(abMap) != len(baseMap)+1 {
		t.Fatalf("带 AB 的 JSON 只允许新增 ab 一个键：base=%d with=%d", len(baseMap), len(abMap))
	}
	for k := range baseMap {
		if _, ok := abMap[k]; !ok {
			t.Fatalf("既有键 %s 不得缺失", k)
		}
	}
	abObj, ok := abMap["ab"].(map[string]any)
	if !ok {
		t.Fatalf("ab 键应为对象：%v", abMap["ab"])
	}
	for _, k := range []string{"level", "shards", "blocks", "done_shards", "steals", "ws_mode",
		"shard_rows", "subtotals", "pool", "events", "quota", "net_recv", "net_eff"} {
		if _, ok := abObj[k]; !ok {
			t.Fatalf("ab 对象缺少键 %s：%v", k, abObj)
		}
	}
}

// TestABTimelineFold 事件线超过上限时按「前 2 + 省略计数 + 后 2」折叠。
func TestABTimelineFold(t *testing.T) {
	mk := func(n int) []ABEvent {
		base := time.Unix(1700000000, 0)
		evs := make([]ABEvent, 0, n)
		for i := 0; i < n; i++ {
			evs = append(evs, ABEvent{At: base.Add(time.Duration(i) * time.Second), Text: strings.Repeat("e", 1) + time.Duration(i).String()})
		}
		return evs
	}
	// ≤6 条全量。
	full := abTimelineText(mk(6), 6, 6)
	if strings.Contains(full, "省略") || strings.Count(full, " → ") != 5 {
		t.Fatalf("6 条事件线应全量输出：%s", full)
	}
	// 8 条 → 前 2 + 省略 4 + 后 2。
	folded := abTimelineText(mk(8), 8, 6)
	if !strings.Contains(folded, "…省略 4 条") {
		t.Fatalf("8 条事件线应带「…省略 4 条」：%s", folded)
	}
	if strings.Count(folded, " → ") != 4 { // 前2之间1个 + 省2侧各1 = 4
		t.Fatalf("折叠事件线的箭头数不符：%s", folded)
	}
}

// TestABTimelineFoldUsesRealTotal 省略计数按真实入队总数（审查 P2-1）：环形缓冲截断后
// （len(events) < total）省略条数按 total 算，不按缓冲内条数算。
func TestABTimelineFoldUsesRealTotal(t *testing.T) {
	mk := func(n int) []ABEvent {
		base := time.Unix(1700000000, 0)
		evs := make([]ABEvent, 0, n)
		for i := 0; i < n; i++ {
			evs = append(evs, ABEvent{At: base.Add(time.Duration(i) * time.Second), Text: fmt.Sprintf("e%d", i)})
		}
		return evs
	}
	// 缓冲仅存 16 条（环形截断），真实入队 90 条 → 省略 86 条（90-4），不是 12（16-4）。
	got := abTimelineText(mk(16), 90, 6)
	if !strings.Contains(got, "…省略 86 条") {
		t.Fatalf("省略计数应按真实总数 90 计算（省略 86 条）：%s", got)
	}
}

// TestABWriteShardTableAlignment 分表明细表：表头与逐片行共用列宽（各列起点对齐），
// 「分表明细」标签满宽时表头内容前补一个空格。
func TestABWriteShardTableAlignment(t *testing.T) {
	ab := &ABPanel{TableMode: "full",
		ShardRows: []ABShardRow{
			{Index: 0, Start: 0, End: 3 << 20, Host: "docker.1ms.run", Race: "主源胜(2路)",
				Blocks: 6, VerifyDone: 6, SpeedBPS: 1153434, State: "完成"},
			{Index: 1, Start: 3 << 20, End: 6 << 20, Host: "gh-proxy→1ms.run", Race: "—",
				Blocks: 6, VerifyDone: 5, SpeedBPS: 0, State: "换源1次·被窃1"},
		}}
	b := DownloadBlock{ID: 1, Mode: "client", Result: "完成", AB: ab}
	out := RenderDownload(b)
	lines := strings.Split(out, "\n")
	var header, row0, row1 string
	for _, ln := range lines {
		if strings.HasPrefix(ln, "分表明细") {
			header = ln
		}
		if strings.HasPrefix(strings.TrimLeft(ln, " "), "#00") {
			row0 = ln
		}
		if strings.HasPrefix(strings.TrimLeft(ln, " "), "#01") {
			row1 = ln
		}
	}
	if !strings.HasPrefix(header, "分表明细 片#") {
		t.Fatalf("表头应为「分表明细 片#…」（满宽标签补空格）：%q", header)
	}
	if !strings.Contains(header, "主源(轨迹)") || !strings.Contains(header, "校验") {
		t.Fatalf("表头应含全部列名：%q", header)
	}
	if !strings.Contains(row0, "[0 – 3MB]") || !strings.Contains(row0, "1.1MB/s") || !strings.Contains(row0, "6/6") {
		t.Fatalf("#00 行内容不符：%q", row0)
	}
	if !strings.Contains(row1, "gh-proxy→1ms.run") || !strings.Contains(row1, "5/6") ||
		!strings.Contains(row1, "换源1次·被窃1") {
		t.Fatalf("#01 行内容不符：%q", row1)
	}
	// 表头第 2 列（区间）与逐片行第 2 列起点对齐（去掉首列宽度差后同列）。
	colOf := func(line, needle string) int { return strings.Index(line, needle) }
	if colOf(header, "区间") <= colOf(row0, "[0 – 3MB]") {
		t.Fatalf("区间列起点错位：header=%q row=%q", header, row0)
	}
}

// TestABInflightFold 在飞行超过 8 行时折叠计数（「… 其余 N 路在飞」）。
func TestABInflightFold(t *testing.T) {
	ab := &ABPanel{Level: "A", Shards: 10, Blocks: 10, DoneShards: 0}
	for i := 0; i < 10; i++ {
		ab.Inflight = append(ab.Inflight, ABInflightRow{
			Shard: i, Start: int64(i) << 20, End: int64(i+1) << 20, Host: "h", Got: 1})
	}
	ab.Inflight[9].Stalled = true
	b := DownloadBlock{ID: 1, Mode: "client", AB: ab}
	out := RenderDownload(b)
	if !strings.Contains(out, "… 其余 2 路在飞（停滞 1）") {
		t.Fatalf("在飞 10 路应输出 8 行 + 折叠计数（含停滞数）：\n%s", out)
	}
	if strings.Count(out, "已收 ") != 8 {
		t.Fatalf("在飞行应只逐行列出 8 路：\n%s", out)
	}
}

// TestABInflightPausedMark 审查 P2-5：被 A 级抢占暂停的在飞路显示「暂停」，
// 与「停滞 / 校验中」并列（映射表承诺）；暂停是零进展的精确成因，标注暂停时不再并列停滞。
func TestABInflightPausedMark(t *testing.T) {
	row := ABInflightRow{Shard: 3, Start: 21 << 20, End: 24 << 20, Host: "h", Got: 1 << 20}
	b := DownloadBlock{ID: 190, Mode: "prefetch", AB: &ABPanel{
		Level: "B", Shards: 4, Blocks: 4, DoneShards: 1, Inflight: []ABInflightRow{row}}}
	plain := RenderDownload(b)
	if strings.Contains(plain, "暂停") {
		t.Fatalf("未暂停的在飞路不应显示「暂停」：\n%s", plain)
	}
	row.Stalled = true
	b.AB = &ABPanel{Level: "B", Shards: 4, Blocks: 4, DoneShards: 1,
		Inflight: []ABInflightRow{row, {Shard: 5, Host: "h", Paused: true}}}
	out := RenderDownload(b)
	if strings.Count(out, "暂停") != 1 || !strings.Contains(out, "停滞") {
		t.Fatalf("暂停路应显示「暂停」、停滞路应显示「停滞」：\n%s", out)
	}
}

// TestABPoolSlowTierRemovedPrefix 审查 P2-3：源池剔除行对齐修订版样例——慢层源剔除带
// 「慢层→」前缀（`（慢层→17:25:02 剔除 slow_source）`）。
func TestABPoolSlowTierRemovedPrefix(t *testing.T) {
	pool := []ABPoolSource{
		{Host: "docker.1ms.run", BPS: 642 << 10, Winner: true, Tier: "fast"},
		{Host: "linkease:5480", BPS: 214 << 10, Tier: "slow", Removed: true,
			RemoveReason: "slow_source", RemovedAt: time.Unix(1700000000, 0)},
		{Host: "bad.example", Tier: "fast", Removed: true, RemoveReason: "guard_fail",
			RemovedAt: time.Unix(1700000000, 0)},
	}
	got := abPoolText(pool)
	if !strings.Contains(got, "linkease:5480 214KB/s（慢层→") {
		t.Fatalf("慢层源剔除行应带「慢层→」前缀：%s", got)
	}
	if !strings.Contains(got, "bad.example —（→") {
		t.Fatalf("非慢层源剔除行保持原「（→时刻 剔除 原因）」口径：%s", got)
	}
}

// TestABShardStatsStealAndTailRaceWording 审查 P2-3：分片统计行对齐修订版样例——
// 窃取带「（ws 开）」后缀（关闭时不加）；尾部竞速带真实胜出登记「（#块号 M 路胜出）」。
func TestABShardStatsStealAndTailRaceWording(t *testing.T) {
	wsOn := abShardStatsText(&ABPanel{Shards: 3, DoneShards: 3, WSMode: true, Steals: 6,
		TailRaceBlocks: 2, TailRaces: 1, TailRaceWinBlock: 17, TailRaceWinLanes: 3,
		VerifyDone: 18, VerifyTotal: 18})
	if !strings.Contains(wsOn, "窃取 6 次（ws 开）") {
		t.Fatalf("ws 开启时窃取应带「（ws 开）」后缀：%s", wsOn)
	}
	if !strings.Contains(wsOn, "尾部竞速 2 块（#17 3 路胜出）") {
		t.Fatalf("尾部竞速应对齐「（#17 3 路胜出）」样例口径：%s", wsOn)
	}
	wsOff := abShardStatsText(&ABPanel{Shards: 3, DoneShards: 3, WSMode: false,
		TailRaceBlocks: 2, VerifyDone: 18, VerifyTotal: 18})
	if !strings.Contains(wsOff, "窃取 关闭") || strings.Contains(wsOff, "（ws 开）") {
		t.Fatalf("ws 关闭时「窃取 关闭」不带后缀：%s", wsOff)
	}
}

// TestABFoldHintReportsRealComposition 审查 P2-4：省略提示按被折叠集合的真实构成表述——
// 含失败片/换源片时不得一律写「常规完成」。
func TestABFoldHintReportsRealComposition(t *testing.T) {
	rows := make([]ABShardRow, 0, 20)
	for i := 0; i < 20; i++ {
		rows = append(rows, ABShardRow{Index: i, State: "完成"})
	}
	rows[7].State = "失败"
	rows[12].State = "换源1次"
	ab := &ABPanel{TableMode: "sampled", ShardRows: rows[:6],
		ShardsFolded: 14, FoldedFailed: 1, FoldedSwitches: 1}
	b := DownloadBlock{ID: 1, Mode: "client", Result: "完成", AB: ab}
	out := RenderDownload(b)
	if !strings.Contains(out, "…其余 14 片省略（含失败 1 片 · 换源 1 片）") {
		t.Fatalf("省略提示应按真实构成表述：\n%s", out)
	}
	if strings.Contains(out, "常规完成") {
		t.Fatalf("折叠集合含失败/换源片时不得写「常规完成」：\n%s", out)
	}
	// 纯常规完成集合保持原样例措辞（表体至少要有行才会渲染省略提示）。
	ab2 := &ABPanel{TableMode: "sampled", ShardRows: []ABShardRow{{Index: 0, State: "完成"}},
		ShardsFolded: 8}
	out2 := RenderDownload(DownloadBlock{ID: 1, Mode: "client", Result: "完成", AB: ab2})
	if !strings.Contains(out2, "…其余 8 片常规完成，省略") {
		t.Fatalf("常规完成集合应保持原措辞：\n%s", out2)
	}
}

// TestABSubtotalSkippedSuffix 审查 P2-6：小计行尾在口径外片数 >0 时标注
// 「未计入 N 片（失败/未起始）」；=0 时不出现。
func TestABSubtotalSkippedSuffix(t *testing.T) {
	ab := &ABPanel{Subtotals: []ABSubtotal{{Host: "h1", Shards: 2, Bytes: 6 << 20, AvgBPS: 984 << 10}}}
	if strings.Contains(abSubtotalText(ab), "未计入") {
		t.Fatalf("口径外片数为 0 时不应出现「未计入」：%s", abSubtotalText(ab))
	}
	ab.SubtotalSkipped = 3
	if !strings.Contains(abSubtotalText(ab), "未计入 3 片（失败/未起始）") {
		t.Fatalf("口径外片数 >0 时小计行尾应标注：%s", abSubtotalText(ab))
	}
}
