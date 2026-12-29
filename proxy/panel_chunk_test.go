// panel_chunk_test.go —— 真分片引擎面板快照（修订版方案五）的单元测试：
//   - 红线：AB 总开关关闭（AB==nil）时文本输出与改动前逐字节一致、JSON 不出现 ab 键；
//   - attachChunkRun 对 run.ab==nil 的旧路径拒绝挂接（零回归防线）；
//   - 分表明细折叠阈值边界与代表片优先级；
//   - 被窃N加总对账（逐片之和 == 全局窃取次数）；
//   - 收尾块（分表明细/分表小计/事件线/闸门/账本/游标）与进行中块（策略/在飞/最近事件）渲染。
package proxy

import (
	"encoding/json"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"proxy-cache/config"
	"proxy-cache/logging"
)

// goldenABNilBlock 构造一个典型的收尾块（AB==nil，即总开关关闭时面板看到的全部内容）。
func goldenABNilBlock() logging.DownloadBlock {
	return logging.DownloadBlock{
		ID: 189, Mode: "client", Image: "adockero/deepseek-harness-rs",
		Digest: "sha256:9616440c27ccb733195a024b39c1b12433b168a07bd58753e81ce3ba76dd9479",
		Method: "GET", Target: "/v2/adockero/deepseek-harness-rs/blobs/sha256:9616440c27cc", Req: "0a1b2c3d",
		Via: "", Total: 0, TotalSrc: "manifest",
		ClientBytes: 38399210, UpstreamBytes: 39761920,
		ClientState: "ok",
		SpeedBPS:    0, UpstreamSpeedBPS: 0, AvgBPS: 254052,
		Elapsed: 151 * time.Second,
		Polls: []logging.PollEntry{
			{N: 1, OK: false, Host: "hub.rat.dev", Status: "401", Cost: "87ms", Result: logging.PollResultFailed,
				Reason: "hard_fail=dance-still-401：状态码 401 未过 success-check=content（body 220 字节）"},
			{N: 2, OK: true, Host: "docker.1ms.run", Status: "200", Cost: "1.385s", Result: logging.PollResultSelected,
				Reason: "第一个通过 success-check=content 的候选（状态码 200）"},
			{N: 3, OK: false, Host: "docker.gh-proxy.com", Status: "", Cost: "3.386s", Result: logging.PollResultCanceled,
				Reason: "其他候选胜出（#2 docker.1ms.run 已命中）"},
			{N: 4, OK: false, Host: "registry-proxy-cache.linkease.net:5480", Status: "", Cost: "", Result: logging.PollResultSkipped,
				Reason: "扫描在轮到本候选前结束：其他候选胜出（#2 docker.1ms.run 已命中）"},
		},
		PollTotal:  4,
		ChunkTotal: 0, ChunkAlive: 0, ChunkPruned: 0,
		SingleSource: true, SourceHost: "docker.1ms.run",
		Cursor: 0, Gap: 0, GapOff: 0,
		Result: "完成",
	}
}

// goldenABNilText 改动前（引入 AB 面板段之前）的逐字节渲染金样。
const goldenABNilText = `=============== 下载 dl#189 · client · 收尾 ===============
镜像    adockero/deepseek-harness-rs
层      sha256:9616440c27cc…9479
模式    client（客户端回源）   通道 via=direct   总长 0B (manifest)
请求    GET /v2/adockero/deepseek-harness-rs/blobs/sha256:9616440c27cc
客户端  已传 36.62MB（总长未知）
代理    已传 37.92MB（总长未知）  多源已收（领先 1.3MB）
速率    客户端 0B/s · 上游合计 0B/s · 平均 248.1KB/s · 已耗时 2m31s
结果    完成
轮询    共 4 · 成功 1 · 失败 1 · 取消 1 · 未放行 1
        #1 ✘ hub.rat.dev 401 87ms 失败  reason=hard_fail=dance-still-401：状态码 401 未过 success-check=content（body 220 字节）
        #2 ✔ docker.1ms.run 200 1.385s 选中  reason=第一个通过 success-check=content 的候选（状态码 200）
        #3 ✘ docker.gh-proxy.com — 3.386s 已取消  reason=其他候选胜出（#2 docker.1ms.run 已命中）
        #4 ✘ registry-proxy-cache.linkease.net:5480 — — 未放行  reason=扫描在轮到本候选前结束：其他候选胜出（#2 docker.1ms.run 已命中）
分块    单源直连（无 Range）  ← docker.1ms.run
===============` + "\n"

// TestRenderDownloadABNilByteIdentical 红线：AB==nil（总开关关闭）时，文本输出与改动前
// 逐字节一致；且不出现任何 AB 新标签。
func TestRenderDownloadABNilByteIdentical(t *testing.T) {
	b := goldenABNilBlock()
	got := logging.RenderDownload(b) + "\n"
	if got != goldenABNilText {
		t.Fatalf("AB==nil 的文本输出与改动前金样不一致：\n--- got ---\n%s\n--- want ---\n%s",
			got, goldenABNilText)
	}
	for _, label := range []string{"策略", "在飞", "最近事件", "源池", "分片 ", "分表明细", "分表小计",
		"事件线", "闸门", "账本", "游标", "落点"} {
		if strings.Contains(got, label) {
			t.Fatalf("AB==nil 的输出不应出现 AB 标签 %q：\n%s", label, got)
		}
	}
}

// TestJSONDownloadABNilNoKey JSON 兼容：AB==nil 时不出现 ab 键（只增字段红线）。
func TestJSONDownloadABNilNoKey(t *testing.T) {
	line := logging.JSONDownload(goldenABNilBlock())
	if strings.Contains(line, `"ab"`) {
		t.Fatalf("AB==nil 的 JSON 不应出现 ab 键：%s", line)
	}
	var m map[string]any
	if err := json.Unmarshal([]byte(line), &m); err != nil {
		t.Fatalf("JSON 解析失败: %v\n%s", err, line)
	}
	for _, k := range []string{"type", "ts", "dl", "mode", "via", "total", "client_bytes",
		"upstream_bytes", "polls", "poll_total", "cursor", "gap", "alive", "sources", "result"} {
		if _, ok := m[k]; !ok {
			t.Fatalf("既有键 %s 不得缺失：%s", k, line)
		}
	}
}

// TestAttachChunkRunRejectsLegacyRun attachChunkRun 对 run.ab==nil 的旧路径拒绝挂接：
// 条目不带 chunkRun → 面板块 AB 为 nil（默认零回归防线的进程侧验证）。
func TestAttachChunkRunRejectsLegacyRun(t *testing.T) {
	s := panelTestServer(t)
	reg := s.progressOrInit()
	now := time.Now()
	prog := reg.register(dockerLogSourceClient, "adockero/tinc", "sha256:aa11", "GET",
		"/v2/adockero/tinc/blobs/sha256:aa11", 0, 0, now)
	// 旧路径 run（ab==nil）：拒绝挂接。
	prog.attachChunkRun(&chunkDownloadRun{}, "sampled", 16)
	if prog.chunkRunRef() != nil {
		t.Fatalf("run.ab==nil 的旧路径不应被挂接到条目")
	}
	block, _ := s.buildDownloadBlock(prog, now)
	if block.AB != nil {
		t.Fatalf("旧路径面板块不应带 AB 快照")
	}
	prog.unregister() // 注销幂等，直接清理条目
}

// newPanelTestRun 构造一个手工填充状态的多源分片 run（ab 引擎开、work-stealing 开）：
// nShards 片 × 每片 ceil(3MB/512KB)=6 块；首片主源竞速胜全部完成、第 2 片备源胜（带一次
// 与全局计数配对的窃取领取）、第 3 片在飞。全部状态直接写真实字段，与运行期写路径
// （appendBlock/race/steal 钩子）写的字段同源。
func newPanelTestRun(t *testing.T, nShards int) *chunkDownloadRun {
	t.Helper()
	const shardSize = int64(3 << 20)
	const blockSize = int64(512 << 10)
	total := shardSize*int64(nShards) - 64<<10 // 末片略小
	run := &chunkDownloadRun{
		ab:     &abEngine{level: levelA, raceSources: 2, raceEnabled: true},
		wsMode: true, wsBlockSize: blockSize,
		shardSize: shardSize, firstShardSize: shardSize,
		planStart: 0, planEnd: total - 1, total: total, next: 0,
	}
	main := &chunkSource{cand: candidate{url: "https://docker.1ms.run/v2/x/blobs/sha256:aa"}, isWinner: true}
	backup := &chunkSource{cand: candidate{url: "https://docker.gh-proxy.com/v2/x/blobs/sha256:aa"}}
	run.sources = []*chunkSource{main, backup}
	now := time.Now()
	mkTask := func(idx int, start, end int64, shard int) *chunkTask {
		return &chunkTask{index: idx, start: start, end: end, state: chunkTaskPending, shardIndex: shard}
	}
	shards := make([]*chunkShard, 0, nShards)
	taskID := 0
	for si := 0; si < nShards; si++ {
		start := int64(si) * shardSize
		end := start + shardSize - 1
		if end > total-1 {
			end = total - 1
		}
		sh := &chunkShard{index: si, start: start, end: end, originalEnd: end}
		for bs := start; bs <= end; bs += blockSize {
			be := bs + blockSize - 1
			if be > end {
				be = end
			}
			sh.blocks = append(sh.blocks, mkTask(taskID, bs, be, si))
			taskID++
		}
		shards = append(shards, sh)
	}
	run.ab.shards = shards
	// #0：主源竞速胜、两块全部完成（真实 appendBlock 写法：received/firstRecvAt/doneAt/mainHost）。
	sh0 := shards[0]
	sh0.raceAttempted = true
	sh0.raceWin = "main"
	for i, b := range sh0.blocks {
		b.state = chunkTaskDone
		b.received = b.length()
		b.source = main
		sh0.received += b.length()
		if i == 0 {
			sh0.firstRecvAt = now.Add(-2 * time.Second)
		}
	}
	sh0.mainHost = hostOf(main.cand.url)
	sh0.curHost = sh0.mainHost
	sh0.doneAt = now
	// #1：备源胜 + 1 块被其它源 worker 窃取（走真实计数点 notePanelStealLocked，
	// 与全局窃取次数严格配对——被窃对账红线依赖这一点）。
	sh1 := shards[1]
	sh1.raceAttempted = true
	sh1.raceWin = "backup"
	// 备源胜出即备源成为本片交付源：mainHost/curHost 登记备源（与真实写路径
	// appendBlock 首次写入同源；raceBackupHost 字段已按审查 P2-2 删除）。
	sh1.mainHost = hostOf(backup.cand.url)
	for _, b := range sh1.blocks {
		b.state = chunkTaskDone
		b.received = b.length()
		b.source = backup
		sh1.received += b.length()
	}
	sh1.curHost = hostOf(backup.cand.url)
	sh1.doneAt = now
	sh1.firstRecvAt = now.Add(-3 * time.Second)
	run.mu.Lock()
	run.notePanelStealLocked(sh1.blocks[0])
	run.mu.Unlock()
	// #2：在飞（owned 未收满，落在主源上；带上一次面板快照基线让区间速率非零）。
	sh2 := shards[2]
	sh2.mainHost = hostOf(main.cand.url)
	sh2.firstRecvAt = now.Add(-3 * time.Second)
	sh2.panelLastRecv = 0
	sh2.panelLastAt = now.Add(-30 * time.Second)
	sh2.blocks[0].owned = true
	sh2.blocks[0].state = chunkTaskRunning
	sh2.blocks[0].source = main
	sh2.blocks[0].received = blockSize
	sh2.received = blockSize
	// 事件环形缓冲：等级登记 → 闸门放行 → 竞速胜出（最近 3 条）。
	run.panelEvents = []chunkPanelEvent{
		{at: now.Add(-5 * time.Second), text: "等级A登记"},
		{at: now.Add(-4 * time.Second), text: "闸门放行(310ms/256KB)"},
		{at: now.Add(-1 * time.Second), text: "竞速#1 备源胜出"},
	}
	return run
}

// TestPanelStealLedgerReconciles 被窃N对账：逐片 stolen 之和恒等于全局窃取次数
// （同一计数点 notePanelStealLocked 写入，构造性恒等；setup 里 #1 片的那次窃取同样
// 走该计数点）。
func TestPanelStealLedgerReconciles(t *testing.T) {
	run := newPanelTestRun(t, 3)
	run.mu.Lock()
	// 模拟三次真实窃取领取：#2 片两块、#0 片一块。
	run.notePanelStealLocked(run.ab.shards[2].blocks[0])
	run.notePanelStealLocked(run.ab.shards[2].blocks[1])
	run.notePanelStealLocked(run.ab.shards[0].blocks[0])
	run.mu.Unlock()
	ab := run.panelSnapshot(time.Now())
	if ab == nil {
		t.Fatalf("ab 引擎开启的 run 必须产出快照")
	}
	sum := 0
	for _, r := range ab.ShardRows {
		sum += r.Stolen
	}
	if sum != ab.Steals {
		t.Fatalf("逐片被窃N之和 %d 必须等于全局窃取次数 %d（对账红线）", sum, ab.Steals)
	}
	if ab.Steals != 4 {
		t.Fatalf("全局窃取次数应为 4（setup #1 一块 + 本次三块），得到 %d", ab.Steals)
	}
	// 全部被窃后 #0/#2 片收满 → stolen 全部随片行可见（#2 完成后状态列带「被窃2」）。
	if !strings.Contains(ab.ShardRows[2].State, "被窃2") {
		t.Fatalf("#2 片状态应带 被窃2，得到 %q", ab.ShardRows[2].State)
	}
	if !strings.Contains(ab.ShardRows[1].State, "被窃1") {
		t.Fatalf("#1 片状态应带 被窃1，得到 %q", ab.ShardRows[1].State)
	}
}

// TestFoldABShardRowsBoundaries 折叠阈值边界：≤limit 全列；limit+1 折叠为 6 代表行；
// 代表片优先级（首片/末片/换源/备源胜/尾竞速）；limit<=0 不折叠。
func TestFoldABShardRowsBoundaries(t *testing.T) {
	mk := func(n int) []logging.ABShardRow {
		rows := make([]logging.ABShardRow, 0, n)
		for i := 0; i < n; i++ {
			rows = append(rows, logging.ABShardRow{Index: i, State: "完成", Race: "主源胜(2路)"})
		}
		return rows
	}
	// limit<=0：不折叠。
	if kept, dropped := foldABShardRows(mk(20), 0); len(kept) != 20 || len(dropped) != 0 {
		t.Fatalf("limit=0 应不折叠，得到 kept=%d dropped=%d", len(kept), len(dropped))
	}
	// 边界：16 片 ≤ 16 → 全列；17 片 → 6 代表行 + 11 折叠。
	kept, dropped := foldABShardRows(mk(16), 16)
	if len(kept) != 16 || len(dropped) != 0 {
		t.Fatalf("16 片 ≤ 阈值 16 应全列，得到 kept=%d dropped=%d", len(kept), len(dropped))
	}
	rows := mk(17)
	rows[0].State = "换源1次"      // 首片同时是换源片
	rows[16].Race = "备源胜(2路)"   // 末片同时是备源胜片
	rows[10].Race = "主源胜+尾竞速3路" // 尾竞速片
	kept, dropped = foldABShardRows(rows, 16)
	// 设计语义「保留至多 6 行代表片」：代表片（换源/备源胜/尾竞速/失败）+ 首末片，
	// 本例 3 个代表片 + 首末 = 3 行（首片即换源片、末片即备源胜片，去重）。
	if len(dropped) != 14 {
		t.Fatalf("17 片应折叠 14 行，得到 dropped=%d", len(dropped))
	}
	if len(kept) != 3 {
		t.Fatalf("折叠后应保留 3 行代表片（首末与代表去重），得到 %d", len(kept))
	}
	has := func(pred func(logging.ABShardRow) bool) bool {
		for _, r := range kept {
			if pred(r) {
				return true
			}
		}
		return false
	}
	if !has(func(r logging.ABShardRow) bool { return r.Index == 0 }) ||
		!has(func(r logging.ABShardRow) bool { return r.Index == 16 }) {
		t.Fatalf("代表片必须包含首片与末片：%+v", kept)
	}
	if !has(func(r logging.ABShardRow) bool { return strings.Contains(r.State, "换源") }) {
		t.Fatalf("代表片必须包含换源片：%+v", kept)
	}
	if !has(func(r logging.ABShardRow) bool { return strings.Contains(r.Race, "备源胜") }) {
		t.Fatalf("代表片必须包含备源胜片：%+v", kept)
	}
	if !has(func(r logging.ABShardRow) bool { return strings.Contains(r.Race, "尾竞速") }) {
		t.Fatalf("代表片必须包含尾竞速片：%+v", kept)
	}
	// 代表片更多时保留数不超过 6（首末 + 代表片，按片号升序补位）。
	many := mk(30)
	for i := 1; i < 29; i += 3 {
		many[i].State = "换源1次"
	}
	kept, dropped = foldABShardRows(many, 16)
	if len(kept) > 6 || len(dropped) != 30-len(kept) {
		t.Fatalf("代表片超量时应截到 6 行，得到 kept=%d dropped=%d", len(kept), len(dropped))
	}
	// 保持片号升序输出。
	for i := 1; i < len(kept); i++ {
		if kept[i].Index < kept[i-1].Index {
			t.Fatalf("代表片应按片号升序：%+v", kept)
		}
	}
}

// TestChunkPanelSnapshotFinalTable 收尾块：修订版方案五全段渲染（分表明细表头 + 逐片行 +
// 分表小计 + 事件线 + 闸门 + 账本 + 游标），且不出现「落点」行（表形态下各源汇总只在
// 分表小计出现一次）。
func TestChunkPanelSnapshotFinalTable(t *testing.T) {
	run := newPanelTestRun(t, 3)
	ab := run.panelSnapshot(time.Now())
	applyABTableOptions(ab, "sampled", 16)
	b := logging.DownloadBlock{ID: 189, Mode: "client", Result: "完成", AB: ab}
	out := logging.RenderDownload(b)
	for _, want := range []string{
		"策略    等级=A（客户端在等）· 3 片/18 块 · 源池 快",
		"分片    完成 2/3 · 竞速 4 路（主胜 1 · 备胜 1）",
		"窃取 1 次",
		"校验 12/18",
		"分表明细 片#",
		"[0 – 3MB]",
		"[3MB – 6MB]",
		"备源胜(2路)",
		"分表小计 ",
		"事件线 ",
		"等级A登记",
		"闸门    首片快速路径 未启用 · B 门禁 —（无 B 级在等）",
		"账本    峰值 ",
		"游标    [0 – ",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("收尾块缺少 %q：\n%s", want, out)
		}
	}
	if strings.Contains(out, "落点") {
		t.Fatalf("表形态下不得出现「落点」行（去重规则）：\n%s", out)
	}
	if !strings.Contains(out, "完成·被窃1") {
		t.Fatalf("#1 片状态应带「完成·被窃1」：\n%s", out)
	}
	// 账本行的冗余口径只出现一次（接收/有效/冗余；去重规则：冗余字节数只在账本行出现）。
	if strings.Count(out, "冗余") != 1 {
		t.Fatalf("冗余口径只允许在账本行出现一次：\n%s", out)
	}
	t.Logf("收尾块渲染：\n%s", out)
}

// TestChunkPanelSnapshotOffMode off 模式：不输出明细表与小计，回退「落点」单行 +
// 策略行落点片段（原方案五形态；各源汇总恰好输出一次）。
func TestChunkPanelSnapshotOffMode(t *testing.T) {
	run := newPanelTestRun(t, 3)
	ab := run.panelSnapshot(time.Now())
	applyABTableOptions(ab, "off", 16)
	b := logging.DownloadBlock{ID: 189, Mode: "client", Result: "完成", AB: ab}
	out := logging.RenderDownload(b)
	if strings.Contains(out, "分表明细") || strings.Contains(out, "分表小计") {
		t.Fatalf("off 模式不得输出明细表与小计：\n%s", out)
	}
	if !strings.Contains(out, "● 均 ") {
		t.Fatalf("off 模式应有「落点」单行（含字节与均速）：\n%s", out)
	}
	if !strings.Contains(out, "策略    等级=A（客户端在等）") || !strings.Contains(out, "· 落点 ") {
		t.Fatalf("off 模式策略行应带落点片段：\n%s", out)
	}
}

// TestChunkPanelSnapshotFoldSampled sampled 折叠：超过阈值的片数折叠为代表行 + 省略提示，
// 「分表小计」不受折叠影响照常输出。
func TestChunkPanelSnapshotFoldSampled(t *testing.T) {
	run := newPanelTestRun(t, 20) // 20 片 > 默认阈值 16 → 折叠
	ab := run.panelSnapshot(time.Now())
	applyABTableOptions(ab, "sampled", 16)
	if ab.ShardsFolded == 0 {
		t.Fatalf("20 片超过阈值 16 应产生折叠计数")
	}
	if len(ab.Subtotals) == 0 {
		t.Fatalf("分表小计不受折叠影响，不得为空")
	}
	b := logging.DownloadBlock{ID: 189, Mode: "client", Result: "完成", AB: ab}
	out := logging.RenderDownload(b)
	if !strings.Contains(out, "省略（明细全量可设 chunked-download-panel-shard-table-mode=full）") {
		t.Fatalf("折叠后应有省略提示行：\n%s", out)
	}
	if !strings.Contains(out, "分表小计 ") {
		t.Fatalf("折叠后分表小计仍应输出：\n%s", out)
	}
	if len(ab.ShardRows) > 6 {
		t.Fatalf("折叠后逐片行至多 6 行代表片，得到 %d", len(ab.ShardRows))
	}
}

// TestChunkPanelSnapshotRunningRows 进行中块：进度行之下新增「策略 / 在飞 / 最近事件」
// 三行；最近事件只显示最近 2 条（新事件在前）。
func TestChunkPanelSnapshotRunningRows(t *testing.T) {
	run := newPanelTestRun(t, 3)
	ab := run.panelSnapshot(time.Now())
	applyABTableOptions(ab, "sampled", 16)
	b := logging.DownloadBlock{ID: 189, Mode: "client", AB: ab} // Result 空 = 进行中
	out := logging.RenderDownload(b)
	if !strings.Contains(out, "策略    分片引擎 on · 等级=A · 3 片/18 块 · 完成 2 片 · 在飞 1 路") {
		t.Fatalf("进行中块缺少策略行（或内容不符）：\n%s", out)
	}
	if !strings.Contains(out, "在飞    #2 [6MB – ") || !strings.Contains(out, "已收 ") {
		t.Fatalf("进行中块缺少在飞行：\n%s", out)
	}
	if !strings.Contains(out, "最近事件 ") || !strings.Contains(out, "竞速#1 备源胜出") {
		t.Fatalf("进行中块缺少最近事件行：\n%s", out)
	}
	// 只保留最近 2 条：最新的「竞速#1 备源胜出」与次新的「闸门放行」都在，
	// 第 3 新的「等级A登记」不得出现。
	if strings.Contains(out, "等级A登记") {
		t.Fatalf("最近事件只应保留最近 2 条：\n%s", out)
	}
	if !strings.Contains(out, "闸门放行") {
		t.Fatalf("最近事件应包含次新事件「闸门放行」：\n%s", out)
	}
	// 进行中块不放明细表。
	if strings.Contains(out, "分表明细") {
		t.Fatalf("进行中块不得输出明细表（设计红线）：\n%s", out)
	}
	// 收尾块才有的行不得出现在进行中块。
	if strings.Contains(out, "账本    峰值") || strings.Contains(out, "游标    [") {
		t.Fatalf("进行中块不得输出收尾专用行：\n%s", out)
	}
	t.Logf("进行中块渲染：\n%s", out)
}

// TestBuildDownloadBlockWithChunkRun 条目挂上分片引擎后：buildDownloadBlock 产出 AB 快照、
// 总开关关闭的旧条目产出 nil；两次快照无变化时面板整轮静默（指纹生效）。
func TestBuildDownloadBlockWithChunkRun(t *testing.T) {
	s := panelTestServer(t)
	reg := s.progressOrInit()
	now := time.Now()
	prog := reg.register(dockerLogSourceClient, "adockero/deepseek-harness-rs", "sha256:aa11", "GET",
		"/v2/adockero/deepseek-harness-rs/blobs/sha256:aa11", 0, 0, now)
	run := newPanelTestRun(t, 3)
	mode, foldLimit := s.abTableOptions()
	prog.attachChunkRun(run, mode, foldLimit)
	block, changed := s.buildDownloadBlock(prog, now)
	if block.AB == nil {
		t.Fatalf("挂上分片引擎的面板块应带 AB 快照")
	}
	if !changed {
		t.Fatalf("首轮快照应视为有变化")
	}
	// 第二轮（时钟推进但所有计数不变）：无变化 → 面板静默判定为 false。
	_, changed2 := s.buildDownloadBlock(prog, now.Add(31*time.Second))
	if changed2 {
		t.Fatalf("AB 计数无变化时不应判「有变化」（指纹生效）")
	}
}

// //////////////////  独立审查修复的补充测试（P1-1/P1-2/P2-1/P2-5/P2-6/P2-8 + 进行中金样）  //////////////////

// goldenABNilRunningBlock 进行中块（AB==nil，总开关关闭）：与收尾金样同源的数据，
// Result 为空（下载未结束——标题不带「· 收尾」、无「结果」行）。
func goldenABNilRunningBlock() logging.DownloadBlock {
	b := goldenABNilBlock()
	b.Result = ""
	return b
}

// goldenABNilRunningText 改动前（引入 AB 面板段之前）进行中块的逐字节渲染金样：
// 与收尾金样的差异只有标题（无「· 收尾」）与「结果」行两处，其余逐字节一致
// （分块段仍输出「单源直连」行——AB==nil 路径不被审查 P1-2 改动触碰）。
const goldenABNilRunningText = `=============== 下载 dl#189 · client ===============
镜像    adockero/deepseek-harness-rs
层      sha256:9616440c27cc…9479
模式    client（客户端回源）   通道 via=direct   总长 0B (manifest)
请求    GET /v2/adockero/deepseek-harness-rs/blobs/sha256:9616440c27cc
客户端  已传 36.62MB（总长未知）
代理    已传 37.92MB（总长未知）  多源已收（领先 1.3MB）
速率    客户端 0B/s · 上游合计 0B/s · 平均 248.1KB/s · 已耗时 2m31s
轮询    共 4 · 成功 1 · 失败 1 · 取消 1 · 未放行 1
        #1 ✘ hub.rat.dev 401 87ms 失败  reason=hard_fail=dance-still-401：状态码 401 未过 success-check=content（body 220 字节）
        #2 ✔ docker.1ms.run 200 1.385s 选中  reason=第一个通过 success-check=content 的候选（状态码 200）
        #3 ✘ docker.gh-proxy.com — 3.386s 已取消  reason=其他候选胜出（#2 docker.1ms.run 已命中）
        #4 ✘ registry-proxy-cache.linkease.net:5480 — — 未放行  reason=扫描在轮到本候选前结束：其他候选胜出（#2 docker.1ms.run 已命中）
分块    单源直连（无 Range）  ← docker.1ms.run
===============` + "\n"

// TestRenderDownloadABNilRunningByteIdentical 补充金样（审查遗留证据缺口）：AB==nil
// （总开关关闭）时进行中块的文本输出与改动前逐字节一致，且不出现任何 AB 新标签。
func TestRenderDownloadABNilRunningByteIdentical(t *testing.T) {
	b := goldenABNilRunningBlock()
	got := logging.RenderDownload(b) + "\n"
	if got != goldenABNilRunningText {
		t.Fatalf("AB==nil 进行中块的文本输出与改动前金样不一致：\n--- got ---\n%s\n--- want ---\n%s",
			got, goldenABNilRunningText)
	}
	for _, label := range []string{"策略", "在飞", "最近事件", "源池", "分片 ", "分表明细", "分表小计",
		"事件线", "闸门", "账本", "游标", "落点"} {
		if strings.Contains(got, label) {
			t.Fatalf("AB==nil 的进行中块不应出现 AB 标签 %q：\n%s", label, got)
		}
	}
}

// TestSlowShardWarnShardKey 慢分片 Warn 日志的 shard 键口径（审查 P1-1）：
//   - ab 引擎开启：shard = task.shardIndex（真分片号）；
//   - 总开关关闭（run.ab==nil）旧调度路径：shard = task.index（块号），不再恒 0。
func TestSlowShardWarnShardKey(t *testing.T) {
	var logs warnBuf
	mkRun := func(t *testing.T, ab *abEngine) *chunkDownloadRun {
		t.Helper()
		cfg := config.Default()
		cfg.Log.Type = config.LogTypeLine
		s, err := New(cfg, nil, slog.New(slog.NewTextHandler(&logs, nil)))
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		run := &chunkDownloadRun{
			s: s, ab: ab,
			eff:       config.Options{},
			logSource: "client",
			planStart: 0, planEnd: 1 << 20, total: 1<<20 + 1,
		}
		run.cond = sync.NewCond(&run.mu)
		return run
	}
	mkTask := func() *chunkTask {
		return &chunkTask{index: 7, shardIndex: 3, start: 1000, received: 500,
			state: chunkTaskRunning, owned: true}
	}
	src := &chunkSource{cand: candidate{url: "https://backup.example.com/v2/x/blobs/sha256:aa"}}
	obs := &chunkSlowObservation{bps: 28 << 10, threshold: 150 << 10, aggBps: 500 << 10,
		lanes: 2, attemptElapsed: 4200 * time.Millisecond, attemptBytes: 120000}

	// ab==nil（总开关关闭旧路径）：Warn 的 shard 键必须是块号 7（旧口径 shardIndex 恒 0）。
	run := mkRun(t, nil)
	run.handleSlowShard(mkTask(), src, obs)
	if got := logs.String(); !strings.Contains(got, "shard=7") {
		t.Fatalf("总开关关闭时 Warn 的 shard 键应为块号 7：\n%s", got)
	}

	// ab!=nil：Warn 的 shard 键是真分片号 3。
	logs.Reset()
	run2 := mkRun(t, &abEngine{level: levelA, raceSources: 2})
	run2.handleSlowShard(mkTask(), src, obs)
	if got := logs.String(); !strings.Contains(got, "shard=3") {
		t.Fatalf("ab 引擎开启时 Warn 的 shard 键应为分片号 3：\n%s", got)
	}
}

// TestChunkRunPanelSuppressSingleSourceChunkLine 审查 P1-2：chunkRun 挂载后（AB 快照非 nil）
// 进行中块与收尾块都不得再出现自相矛盾的「分块 单源直连（无 Range） ← —」行——
// 12 路多源分片显示「单源直连」直接误导排障（设计样例无此行）。
func TestChunkRunPanelSuppressSingleSourceChunkLine(t *testing.T) {
	s := panelTestServer(t)
	reg := s.progressOrInit()
	now := time.Now()
	prog := reg.register(dockerLogSourceClient, "adockero/deepseek-harness-rs", "sha256:aa11", "GET",
		"/v2/adockero/deepseek-harness-rs/blobs/sha256:aa11", 0, 0, now)
	run := newPanelTestRun(t, 3)
	mode, foldLimit := s.abTableOptions()
	prog.attachChunkRun(run, mode, foldLimit)

	// 进行中块：不得出现「分块」行。
	block, _ := s.buildDownloadBlock(prog, now)
	if block.AB == nil {
		t.Fatalf("挂上分片引擎的面板块应带 AB 快照")
	}
	running := logging.RenderDownload(block)
	if strings.Contains(running, "单源直连") || strings.Contains(running, "分块 ") {
		t.Fatalf("chunkRun 挂载的进行中块不得出现「分块 单源直连」行：\n%s", running)
	}

	// 收尾块：同样不得出现「分块」行。
	block.Result = "完成"
	final := logging.RenderDownload(block)
	if strings.Contains(final, "单源直连") || strings.Contains(final, "分块 ") {
		t.Fatalf("chunkRun 挂载的收尾块不得出现「分块 单源直连」行：\n%s", final)
	}
	prog.unregister()
}

// TestPanelEventRingTotalNotTruncated 审查 P2-1：事件环形缓冲扩到 256 且单独维护累计
// 入队总数——超出容量的场景下快照 EventsTotal 仍是真实总数，收尾事件线的「…省略 N 条」
// 按真实总数计算。
func TestPanelEventRingTotalNotTruncated(t *testing.T) {
	run := newPanelTestRun(t, 3)
	run.mu.Lock()
	for i := 0; i < 300; i++ { // 300 > cap 256：环形挤出 44 条
		run.notePanelEventLocked(time.Now(), "事件%d", i)
	}
	run.mu.Unlock()
	if len(run.panelEvents) != chunkPanelEventCap {
		t.Fatalf("环形缓冲应封顶 %d 条，得到 %d", chunkPanelEventCap, len(run.panelEvents))
	}
	ab := run.panelSnapshot(time.Now())
	if ab.EventsTotal != 300 {
		t.Fatalf("累计入队总数应为真实总数 300，得到 %d", ab.EventsTotal)
	}
	if len(ab.Events) != chunkPanelEventCap {
		t.Fatalf("快照事件应保留环形缓冲全部 %d 条，得到 %d", chunkPanelEventCap, len(ab.Events))
	}
	b := logging.DownloadBlock{ID: 189, Mode: "client", Result: "完成", AB: ab}
	out := logging.RenderDownload(b)
	if !strings.Contains(out, "…省略 296 条") { // 300 - 4（前 2 + 后 2）
		t.Fatalf("收尾事件线省略计数应按真实总数 300 计算（省略 296 条）：\n%s", out)
	}
}

// TestPanelRacingShardsUndecidedOnly 审查 P2-8：「竞速进行中」只数已发起竞速且胜负未决
// 的片——已决胜负未收满的片（raceWin 已写）不算。
func TestPanelRacingShardsUndecidedOnly(t *testing.T) {
	run := newPanelTestRun(t, 3)
	// newPanelTestRun：#0/#1 已完成（raceWin=main/backup），#2 在飞且未竞速。
	run.mu.Lock()
	sh2 := run.ab.shards[2]
	sh2.raceAttempted = true // 在飞且竞速未决 → 唯一计入
	sh2.raceWin = ""
	run.mu.Unlock()
	ab := run.panelSnapshot(time.Now())
	if ab.RacingShards != 1 {
		t.Fatalf("竞速进行中应只数胜负未决的 1 片，得到 %d", ab.RacingShards)
	}
	// 已决胜负未收满的片：raceWin=main 但未收满 → 不计入。
	run.mu.Lock()
	sh2.raceWin = "main"
	run.mu.Unlock()
	if ab = run.panelSnapshot(time.Now()); ab.RacingShards != 0 {
		t.Fatalf("已决胜负未收满的片不算竞速进行中，得到 %d", ab.RacingShards)
	}
}

// TestPanelSubtotalSkipsUnstartedShards 审查 P2-6：分表小计只统计「有首收时刻且时长>0」
// 的片（分子分母口径一致），失败/未起始片不虚增字节与均速；被排除片数在小计行尾标注
// 「未计入 N 片（失败/未起始）」。
func TestPanelSubtotalSkipsUnstartedShards(t *testing.T) {
	run := newPanelTestRun(t, 3)
	now := time.Now()
	// #2 片改为「未起始」：清掉首收时刻（newPanelTestRun 给它设过 firstRecvAt）。
	run.mu.Lock()
	sh2 := run.ab.shards[2]
	sh2.firstRecvAt = time.Time{}
	sh2.received = 0
	run.mu.Unlock()
	ab := run.panelSnapshot(now)
	if ab.SubtotalSkipped != 1 {
		t.Fatalf("未起始片应计入口径外计数 1，得到 %d", ab.SubtotalSkipped)
	}
	// 口径内只有 #0/#1 两片（同一主源 host 的首跳不同：#0=1ms.run、#1=gh-proxy）。
	totalBytes := int64(0)
	totalShards := 0
	for _, s := range ab.Subtotals {
		totalBytes += s.Bytes
		totalShards += s.Shards
	}
	if totalShards != 2 {
		t.Fatalf("小计片数应只含口径内 2 片，得到 %d", totalShards)
	}
	if totalBytes != 2*3<<20 {
		t.Fatalf("小计字节应只含口径内 2 片（%d），得到 %d", int64(2*3<<20), totalBytes)
	}
	b := logging.DownloadBlock{ID: 189, Mode: "client", Result: "完成", AB: ab}
	out := logging.RenderDownload(b)
	if !strings.Contains(out, "未计入 1 片（失败/未起始）") {
		t.Fatalf("小计行尾应标注「未计入 1 片（失败/未起始）」：\n%s", out)
	}
}

// TestPanelPausedInflightMark 审查 P2-5：B 级被 A 级抢占暂停时，在飞行显示「暂停」标记
// （与「停滞 / 校验中」并列；映射表承诺）。
func TestPanelPausedInflightMark(t *testing.T) {
	run := newPanelTestRun(t, 3)
	run.mu.Lock()
	run.ab.paused = true // B 级被抢占暂停态（pauseB 真实置位）
	run.mu.Unlock()
	ab := run.panelSnapshot(time.Now())
	if len(ab.Inflight) != 1 || !ab.Inflight[0].Paused {
		t.Fatalf("暂停态的在飞行应带 Paused 标记：%+v", ab.Inflight)
	}
	b := logging.DownloadBlock{ID: 190, Mode: "prefetch", AB: ab}
	out := logging.RenderDownload(b)
	if !strings.Contains(out, "暂停") {
		t.Fatalf("在飞行应显示「暂停」标记：\n%s", out)
	}
	// 暂停是零进展的精确成因：同帧不再并列显示「停滞」。
	if strings.Contains(out, "停滞") {
		t.Fatalf("暂停标记下不应并列显示「停滞」：\n%s", out)
	}
}

// TestPanelTailRaceWinWording 审查 P2-3：分片统计行尾部竞速对齐修订版样例
// 「尾部竞速 N 块（#块号 M 路胜出）」；有竞速无胜出时回落「（竞速 N 次）」。
func TestPanelTailRaceWinWording(t *testing.T) {
	run := newPanelTestRun(t, 3)
	run.mu.Lock()
	run.tailRaceBlocks = 2
	run.wsTailRaces = 1
	run.tailRaceWinBlock = 17
	run.tailRaceWinLanes = 3
	run.mu.Unlock()
	ab := run.panelSnapshot(time.Now())
	b := logging.DownloadBlock{ID: 189, Mode: "client", Result: "完成", AB: ab}
	out := logging.RenderDownload(b)
	if !strings.Contains(out, "尾部竞速 2 块（#17 3 路胜出）") {
		t.Fatalf("分片统计行应对齐样例「尾部竞速 2 块（#17 3 路胜出）」：\n%s", out)
	}
	// 无胜出登记：回落「（竞速 N 次）」。
	run.mu.Lock()
	run.tailRaceWinBlock, run.tailRaceWinLanes = 0, 0
	run.mu.Unlock()
	ab = run.panelSnapshot(time.Now())
	out = logging.RenderDownload(logging.DownloadBlock{ID: 189, Mode: "client", Result: "完成", AB: ab})
	if !strings.Contains(out, "尾部竞速 2 块（竞速 1 次）") {
		t.Fatalf("无胜出登记时应回落「（竞速 1 次）」口径：\n%s", out)
	}
}

// warnBuf 并发安全的日志捕获缓冲（slog TextHandler 写入）。
type warnBuf struct {
	mu  sync.Mutex
	buf strings.Builder
}

func (w *warnBuf) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.Write(p)
}

func (w *warnBuf) String() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.String()
}

// Reset 清空已捕获日志。
func (w *warnBuf) Reset() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.buf.Reset()
}
