// chunk_tier_test.go —— P0-4 快/慢源分层 + P0-5 加权选源的用例：
//   - 预探测收敛由「剔除」改为「降层」：低于 50% / 排名外 → slow，能力问题 → banned；
//   - 慢层准入公式（fastSaturated & roomOK & slowOK & notFirst & notCursor & weightsOK）；
//   - 快层 per-source 放大到 4（修 multi「3 源 × 1 = 3 路」的天花板）；
//   - 加权选源 score=(active+1)/weight（无 probe 样本时退化为 round-robin）。
package proxy

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// TestChunkTierAssign 预探测收敛的三类结果：
//   - 排名前 N 且吞吐达标 → fast；
//   - 排名之外 / 低于最快源 50% → slow（**不剔除**，保留 probeBps 供慢层准入）；
//   - 能力问题（探测失败）→ banned（removed=true，与旧语义完全一致）。
func TestChunkTierAssign(t *testing.T) {
	const mb = 1 << 20
	urls := multiSourceURLs(7) // 胜者 + 6 备源；max-sources 默认 3
	run, _ := newMultiSourceTestRun(t, urls, 4, 8, false)
	setRunProbeBps(run, map[string]float64{
		urls[1]: 1 * mb,    // fast（第 1）
		urls[2]: 900 << 10, // fast（第 2）
		urls[3]: 800 << 10, // 能力问题（下面剔除）→ banned
		urls[4]: 700 << 10, // fast（第 3）
		urls[5]: 600 << 10, // 排名第 4（N=3 之外）→ slow
		urls[6]: 100 << 10, // < 50% → slow
	})
	// 能力问题：直接走预探测剔除路径（例如忽略 Range）
	run.markSourceBadPreprobe(sourceByURL(t, run, urls[3]), chunkSourceReasonRangeUnsupported,
		errTestCapability)

	run.finalizeProbeSelection()

	cases := []struct {
		url      string
		wantTier chunkSourceTier
	}{
		{urls[1], chunkSourceTierFast},
		{urls[2], chunkSourceTierFast},
		{urls[3], chunkSourceTierBanned},
		{urls[4], chunkSourceTierFast},
		{urls[5], chunkSourceTierSlow},
		{urls[6], chunkSourceTierSlow},
	}
	for _, c := range cases {
		src := sourceByURL(t, run, c.url)
		run.mu.Lock()
		tier, removed, rank, bps := src.tier, src.removed, src.probeRank, src.probeBps
		run.mu.Unlock()
		if tier != c.wantTier {
			t.Errorf("源 %s tier = %v, want %v（removed=%v rank=%d bps=%.0f）",
				c.url, tier, c.wantTier, removed, rank, bps)
		}
		if c.wantTier == chunkSourceTierBanned && !removed {
			t.Errorf("banned 源 %s 必须 removed=true（能力问题沿用旧剔除语义）", c.url)
		}
		if c.wantTier != chunkSourceTierBanned && removed {
			t.Errorf("降层不是剔除：源 %s 不应 removed", c.url)
		}
	}
	// 慢层默认关闭：可用源 = 胜者 + 3 个快源，容量 = 4 × fastPerSource(1)
	run.mu.Lock()
	usable, capacity := run.pool.usableLocked(), run.pool.capacityLocked()
	slowUsable := run.pool.slowUsableLocked()
	run.mu.Unlock()
	if usable != 4 || capacity != 4 {
		t.Fatalf("慢层关闭时可用源应为 1 胜者 + 3 快源（容量 4），得到 usable=%d capacity=%d", usable, capacity)
	}
	if slowUsable != 2 {
		t.Fatalf("应有 2 个 slow 层源保留在池里（供慢层开关打开后使用），得到 %d", slowUsable)
	}
}

// TestChunkFastPerSourceCapacity 快层 per-source 放大到 4：
// 3 源 × 4 = 12 路容量（旧行为 3 源 × 1 = 只有 3 路，这是 multi 打不过 winner 的天花板）。
func TestChunkFastPerSourceCapacity(t *testing.T) {
	run, _ := newMultiSourceTestRun(t, multiSourceURLs(3), 3, 8, false)
	run.mu.Lock()
	run.fastPerSource = 4
	run.pool.fastPerSource = 4
	run.pool.slowTierEnabled = false
	capacity := run.pool.capacityLocked()
	run.mu.Unlock()
	if capacity != 12 {
		t.Fatalf("3 源 × 快层单源 4 的容量应为 12，得到 %d", capacity)
	}
	// 慢层打开：再加「慢层源数 × 慢层单源上限」但不超过 slowMaxLanes
	run.mu.Lock()
	run.sources[1].tier = chunkSourceTierSlow
	run.sources[1].probed = true
	run.sources[1].probeBps = 1 << 20
	run.pool.slowTierEnabled = true
	run.pool.slowMaxLanes = 2
	run.slowTierEnabled = true
	run.slowMaxLanes = 2
	capacity = run.pool.capacityLocked()
	usable := run.pool.usableLocked()
	run.mu.Unlock()
	// 快层 2 源 × 4 = 8，慢层 min(2, 1×1)=1 → 9
	if capacity != 9 || usable != 3 {
		t.Fatalf("慢层打开后容量应为 8+1=9（usable 3），得到 capacity=%d usable=%d", capacity, usable)
	}
}

// newSlowAdmitRun 构造慢层准入的单测运行态：
//   - 1 个胜者（fast）+ 3 个备源；把 sources[1] 降为 slow 并给 probeBps；
//   - 其余 fast 源全部拉满（fastSaturated=true）；
//   - 慢层开关打开、慢层上限 2、游标停在 0 号片起点。
func newSlowAdmitRun(t *testing.T) *chunkDownloadRun {
	t.Helper()
	run, _ := newMultiSourceTestRun(t, multiSourceURLs(4), 4, 8, false)
	run.mu.Lock()
	defer run.mu.Unlock()
	run.slowTierEnabled = true
	run.slowMaxLanes = 2
	run.pool.slowTierEnabled = true
	run.pool.slowMaxLanes = 2
	slowSrc := run.sources[1]
	slowSrc.tier = chunkSourceTierSlow
	slowSrc.probed = true
	slowSrc.probeBps = 1 << 20
	for _, s := range run.sources {
		if s.tier != chunkSourceTierFast {
			continue
		}
		s.active = run.fastPerSource
	}
	run.next = run.tasks[0].start
	return run
}

// TestChunkSlowAdmission 慢层准入公式逐条：
//
//	fastSaturated && roomOK && slowOK && notFirst && notCursor && weightsOK
//
// 任一条件不满足都必须拒绝，且给出可观测的 reason（P0-8 的「慢层准入」日志字段）。
func TestChunkSlowAdmission(t *testing.T) {
	// 基线：所有条件满足 → 放行（task.index=2，非首片、非游标片）
	base := func(t *testing.T) *chunkDownloadRun { return newSlowAdmitRun(t) }

	t.Run("放行", func(t *testing.T) {
		run := base(t)
		ok, reason := run.slowAdmitLocked(run.tasks[2])
		if !ok {
			t.Fatalf("全部条件满足时应放行，得到 reason=%s", reason)
		}
	})
	t.Run("关闭", func(t *testing.T) {
		run := base(t)
		run.slowTierEnabled = false
		if ok, reason := run.slowAdmitLocked(run.tasks[2]); ok || reason != chunkSlowAdmitDisabled {
			t.Fatalf("慢层关闭应拒绝，得到 ok=%v reason=%s", ok, reason)
		}
	})
	t.Run("首片", func(t *testing.T) {
		run := base(t)
		if ok, reason := run.slowAdmitLocked(run.tasks[0]); ok || reason != chunkSlowAdmitFirstShard {
			t.Fatalf("慢源绝不供首片，得到 ok=%v reason=%s", ok, reason)
		}
	})
	t.Run("游标片", func(t *testing.T) {
		run := base(t)
		// 游标挪到 1 号片起点，1 号片即「游标正在等的片」
		run.next = run.tasks[1].start
		if ok, reason := run.slowAdmitLocked(run.tasks[1]); ok || reason != chunkSlowAdmitCursorShard {
			t.Fatalf("慢源绝不供游标片，得到 ok=%v reason=%s", ok, reason)
		}
	})
	t.Run("快层未饱和", func(t *testing.T) {
		run := base(t)
		run.sources[2].active = 0 // 留一个快源空位
		if ok, reason := run.slowAdmitLocked(run.tasks[2]); ok || reason != chunkSlowAdmitFastNotSaturated {
			t.Fatalf("快层没拉满时不应放慢源，得到 ok=%v reason=%s", ok, reason)
		}
	})
	t.Run("慢层已满", func(t *testing.T) {
		run := base(t)
		run.sources[1].active = run.slowMaxLanes
		if ok, reason := run.slowAdmitLocked(run.tasks[2]); ok || reason != chunkSlowAdmitSlowFull {
			t.Fatalf("慢层在飞达上限时应拒绝，得到 ok=%v reason=%s", ok, reason)
		}
	})
	t.Run("账本无余票", func(t *testing.T) {
		run := base(t)
		ConfigureChunkQuota(1)
		t.Cleanup(func() { ConfigureChunkQuota(defaultChunkMaxInflight) })
		if !chunkQuota.acquireQuota(quotaKindA) {
			t.Fatal("测试准备：应能占用唯一一张票")
		}
		t.Cleanup(func() { chunkQuota.releaseQuota(quotaKindA) })
		if ok, reason := run.slowAdmitLocked(run.tasks[2]); ok || reason != chunkSlowAdmitNoRoom {
			t.Fatalf("账本无余票时应拒绝慢层，得到 ok=%v reason=%s", ok, reason)
		}
	})
}

// TestChunkPickSlowWeightsOK 慢源自身吞吐低于 64KB/s（weightsOK 不满足）绝不能派片。
func TestChunkPickSlowWeightsOK(t *testing.T) {
	run := newSlowAdmitRun(t)
	slowSrc := run.sources[1]
	run.mu.Lock()
	slowSrc.probeBps = chunkSlowTierMinBps - 1
	picked := run.pool.pickSlowLocked(time.Now())
	if picked != nil {
		run.mu.Unlock()
		t.Fatalf("喂不动 64KB/s 的慢源不得派片，却选到 %s", picked.cand.url)
	}
	slowSrc.probeBps = chunkSlowTierMinBps
	picked = run.pool.pickSlowLocked(time.Now())
	run.mu.Unlock()
	if picked != slowSrc {
		t.Fatalf("达到 64KB/s 下限的慢源应可派片，得到 %+v", picked)
	}
}

// TestChunkWeightedPick P0-5 加权选源：同轮（在飞数相同）时快源按权重多拿片；
// 无 probe 样本时必须退化为 round-robin（冷启动公平，不能永久惩罚没样本的源）。
func TestChunkWeightedPick(t *testing.T) {
	mk := func(bps1, bps2 float64, perSource int) (*chunkSourcePool, []*chunkSource) {
		sources := []*chunkSource{
			{cand: candidate{url: "https://fast.example/x"}, probed: true, probeBps: bps1},
			{cand: candidate{url: "https://mid.example/x"}, probed: true, probeBps: bps2},
		}
		return newChunkSourcePool(sources, perSource, 1, false, 0, false), sources
	}
	// countPicks 每轮从空并发开始领 limit 个片（不填满容量——填满后两源都会被拉满，
	// 最终各占满 perSource，占比恒为 50%，测不出权重）。轮末清空在飞，模拟「片下完了」。
	countPicks := func(p *chunkSourcePool, sources []*chunkSource, rounds, limit int) (int, int) {
		var a, b int
		for r := 0; r < rounds; r++ {
			for i := 0; i < limit; i++ {
				s := p.pickLocked()
				if s == nil {
					break
				}
				if s == sources[0] {
					a++
				} else {
					b++
				}
				s.active++
			}
			for _, s := range sources {
				s.active = 0
			}
		}
		return a, b
	}

	// 有样本：1MB/s vs 600KB/s（weight=0.6 下限之上）→ 快源应明显多拿（>55%）
	p, sources := mk(1<<20, 600<<10, 10)
	a, b := countPicks(p, sources, 100, 6)
	if a+b == 0 {
		t.Fatal("加权选源没有选出任何源")
	}
	share := float64(a) / float64(a+b)
	if share < 0.55 {
		t.Fatalf("快源领取占比 = %.2f, want ≥ 0.55（score=(active+1)/weight 未生效？a=%d b=%d）", share, a, b)
	}
	if share > 0.80 {
		t.Fatalf("快源领取占比 = %.2f 过于极端（权重下限 0.5 应让慢源仍余约 1/3），a=%d b=%d", share, a, b)
	}

	// 无样本：退化为 round-robin（两源均分）
	p2, sources2 := mk(0, 0, 10)
	a2, b2 := countPicks(p2, sources2, 100, 5)
	if a2 != b2 {
		t.Fatalf("无 probe 样本时应退化为 round-robin（均分），得到 a=%d b=%d", a2, b2)
	}
}

// TestChunkTierDisabledNotDispatchable 慢层关闭时 pickLocked 绝不返回慢源（默认安全）。
func TestChunkTierDisabledNotDispatchable(t *testing.T) {
	run := newSlowAdmitRun(t)
	run.mu.Lock()
	run.slowTierEnabled = false
	run.pool.slowTierEnabled = false
	run.sources[1].active = 0
	picked := run.pool.pickLocked()
	tierPicked := chunkSourceTierFast
	if picked != nil {
		tierPicked = picked.tier
	}
	run.mu.Unlock()
	if picked != nil && tierPicked != chunkSourceTierFast {
		t.Fatalf("慢层关闭时 pickLocked 只能返回快源，却返回了 %v 层源 %s", tierPicked, picked.cand.url)
	}
}

// TestChunkWinnerModeIgnoresTier winner 模式行为不变：全部分片打胜者源（不看快层容量）。
func TestChunkWinnerModeIgnoresTier(t *testing.T) {
	eff := chunkEff(nil) // winner 模式
	var logBuf bytes.Buffer
	srv := newSlowTestServer(t, &logBuf)
	run := newChunkDownloadRun(srv, httptest.NewRequest(http.MethodGet, "http://example.com/x", nil),
		candidate{url: "https://w.example/x"}, nil, eff, dockerLogInfo{}, dockerLogSourceClient,
		"x", nil, 0, 12<<20-1, 12<<20, 4, 8, false)
	run.mu.Lock()
	picked := run.pool.pickLocked()
	capacity := run.pool.capacityLocked()
	run.mu.Unlock()
	if picked == nil || !picked.isWinner {
		t.Fatalf("winner 模式只应选胜者源，得到 %+v", picked)
	}
	if capacity != 0 {
		t.Fatalf("winner 模式 capacity 必须为 0（不做容量收窄），得到 %d", capacity)
	}
}

// TestChunkTierFastEmptyTriggersFallback 快层一个源都不剩（只剩慢源）时必须回退胜者单流：
// 慢源永远不能供首片/游标片，若只在「可派源数=0」时才回退（慢层开启时慢源计入可用），
// 合并游标会死等一个永远没人拉的片——这是慢层设计里最容易踩的死锁。
func TestChunkTierFastEmptyTriggersFallback(t *testing.T) {
	run := newSlowAdmitRun(t) // 慢层开启，sources[0]/[2]/[3] 是快源、sources[1] 是慢源
	run.mu.Lock()
	for _, s := range run.sources {
		if s.tier != chunkSourceTierFast {
			continue
		}
		run.markSourceBadLocked(s, chunkSourceReasonBadRange, false)
	}
	need := run.needFallback
	fastUsable := run.pool.fastUsableLocked()
	slowUsable := run.pool.slowUsableLocked()
	run.mu.Unlock()
	if fastUsable != 0 {
		t.Fatalf("测试准备失败：快层应被清空，得到 fastUsable=%d", fastUsable)
	}
	if slowUsable == 0 {
		t.Fatal("测试准备失败：应仍有慢源在池里")
	}
	if !need {
		t.Fatal("快层为空时必须置 needFallback（哪怕慢层还有可用源），否则游标死等")
	}
}

// TestChunkSlowLaneContinuationRechecksAdmission 复现并锁死阻塞问题：慢层准入原先只在
// spawn 路径判定，慢 lane 续领（直接 popTaskLocked）会绕过公式，把 0 号片或游标片领走，
// 破坏「慢源绝不供首片/游标片」，且 fastSaturated/slowOK 不再逐片复检。
//
// 构造「慢 lane 领完一片后队列里只剩 0 号片 / 游标片」，断言续领被拒绝（返回 nil）且
// 片不被占用；再给正对照：只剩「非首片且非游标片」时同一函数仍放行（逐片复检，不是
// 一刀切退出）。
func TestChunkSlowLaneContinuationRechecksAdmission(t *testing.T) {
	run := newSlowAdmitRun(t) // 慢层开启 + 快层已饱和 + 游标停在 0 号片起点
	run.mu.Lock()
	defer run.mu.Unlock()
	slowSrc := run.sources[1]
	if slowSrc.tier != chunkSourceTierSlow {
		t.Fatalf("测试准备失败：sources[1] 应为慢层，得到 %v", slowSrc.tier)
	}
	slowSrc.active = 1 // 模拟慢 lane 正在飞、领完当前片后即将续领
	if len(run.tasks) < 3 {
		t.Fatalf("测试准备失败：分片计划应有 ≥3 片，得到 %d", len(run.tasks))
	}
	// 队列里只剩 0 号片；其余片都已完成
	for _, task := range run.tasks[1:] {
		task.state = chunkTaskDone
	}
	run.tasks[0].state = chunkTaskPending
	run.next = run.tasks[0].start
	if got := run.continuationTaskLocked(slowSrc); got != nil {
		t.Fatalf("慢层开启时慢 lane 绝不能续领 0 号片，却领到 [%d-%d]", got.start, got.end)
	}
	if run.tasks[0].owned || run.tasks[0].state != chunkTaskPending {
		t.Fatalf("拒绝续领不得占用/改写 0 号片（owned=%v state=%v）",
			run.tasks[0].owned, run.tasks[0].state)
	}

	// 只剩游标正在等的片（run.next 所在片）：同样必须拒绝
	run.tasks[0].state = chunkTaskDone
	run.tasks[1].state = chunkTaskPending
	run.tasks[1].owned = false
	run.next = run.tasks[1].start
	if got := run.continuationTaskLocked(slowSrc); got != nil {
		t.Fatalf("慢源绝不能续领游标片，却领到 [%d-%d]", got.start, got.end)
	}
	if run.tasks[1].owned {
		t.Fatal("拒绝续领不得占用游标片")
	}

	// 正对照：只剩「非首片且非游标片」时准入公式仍成立 → 慢 lane 可以续领（逐片复检）
	run.tasks[1].state = chunkTaskDone
	run.tasks[2].state = chunkTaskPending
	run.tasks[2].owned = false
	run.next = run.tasks[0].start // 游标片 = 0 号片（已消费，非 2 号片）
	if got := run.continuationTaskLocked(slowSrc); got != run.tasks[2] {
		t.Fatalf("非首片/非游标片应允许慢 lane 续领，得到 %+v", got)
	}
	if !run.tasks[2].owned {
		t.Fatal("放行续领后该片必须标记 owned（否则会被重复派给别的 lane）")
	}
}

// errTestCapability 能力问题（banned）用例的 cause 占位。
var errTestCapability = &testCapabilityError{}

type testCapabilityError struct{}

func (*testCapabilityError) Error() string {
	return "能力问题（忽略 Range / HTML / 建连失败）"
}
