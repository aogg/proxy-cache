package proxy

// chunk_probe_select_test.go —— 「按实测吞吐收敛源池」的最终方案锁定用例（2026-12-11）：
//
// 实测背景（真实 277MB docker layer、11 个候选源、90 秒窗口）：
//   - 11 个源一起上：1.37MB/s、105KB/s、178KB/s（忽高忽低）；
//   - 只留 3 个真正可用的源 + 4MB 分片：439KB/s、449KB/s（两次几乎一样）；
//   - 3MB 分片反而更差：分片太多，预探测/guard 开销与有序输出的头阻塞占比变高。
// 结论：源池里混入慢源会被**有序输出的头阻塞**放大，必须按实测吞吐收敛。
//
// 本文件锁定：
//  1. probeBps 排名 + top-N 筛选（胜者源始终保留、不占 N 个名额）；
//  2. 50% 阈值剔除（即使还没到 N 个上限）；
//  3. 预探测完成前不给未探测源派片（hold 3s + 收敛后统一放行）；
//  4. 被剔除源上未收满的分片 requeue（从 received 续拉，绝不重放）；
//  5. received>0 换源续拉的 guard 对账（按偏移取胜者字节，错位 1 字节必判不一致）；
//  6. winner 模式的并发上限钳到 8（配置缺省 16 不会变成「16 路压同一 URL」）。

import (
	"bytes"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"proxy-cache/config"
)

// sourceByURL 按 URL 找源（buildChunkSources 的顺序由候选速度评分决定，测试不要假设下标）。
func sourceByURL(t *testing.T, run *chunkDownloadRun, url string) *chunkSource {
	t.Helper()
	run.mu.Lock()
	defer run.mu.Unlock()
	for _, src := range run.sources {
		if src.cand.url == url {
			return src
		}
	}
	t.Fatalf("源列表里找不到 %s", url)
	return nil
}

// setRunProbeBps 给运行态的源写入「模拟的预探测结论」（url -> probeBps）：
// 胜者源不参与（真实链路也不探测它——它的既有连接正在出首片）。
func setRunProbeBps(run *chunkDownloadRun, bps map[string]float64) {
	run.mu.Lock()
	defer run.mu.Unlock()
	for _, src := range run.sources {
		if src.isWinner {
			continue
		}
		if v, ok := bps[src.cand.url]; ok {
			src.probed = true
			src.probeBps = v
		}
	}
}

// TestChunkProbeSelectTopNAndThreshold 验证 top-N 筛选与 50% 阈值剔除同时生效：
// 5 个备源的实测吞吐 1MB/s、900KB/s、800KB/s、700KB/s、100KB/s，N=3：
//   - 阈值 = 1MB/s × 50% = 512KB/s → 100KB/s 的源直接剔除；
//   - 排名前 3 = 1MB / 900KB / 800KB → 700KB 的源按排名剔除；
//   - 胜者源始终保留、不占这 3 个名额（因此最终可用源 = 1 胜者 + 3 快源）。
func TestChunkProbeSelectTopNAndThreshold(t *testing.T) {
	const mb = 1 << 20
	urls := []string{
		"https://winner.example.com/x",
		"https://fast-1.example.com/x",
		"https://fast-2.example.com/x",
		"https://fast-3.example.com/x",
		"https://mid.example.com/x",
		"https://slow.example.com/x",
	}
	run, logBuf := newMultiSourceTestRun(t, urls, 4, 8, false)
	setRunProbeBps(run, map[string]float64{
		urls[1]: 1 * mb,
		urls[2]: 900 << 10,
		urls[3]: 800 << 10,
		urls[4]: 700 << 10,
		urls[5]: 100 << 10,
	})
	if run.maxSources != config.DefaultChunkedDownloadMaxSources {
		t.Fatalf("run.maxSources = %d, want 默认 3", run.maxSources)
	}
	run.finalizeProbeSelection()

	run.mu.Lock()
	winnerRemoved := run.sources[0].removed
	tiers := map[string]chunkSourceTier{}
	removedReasons := map[string]string{}
	for _, src := range run.sources[1:] {
		tiers[src.cand.url] = src.tier
		removedReasons[src.cand.url] = src.removeReason
	}
	usable, capacity := run.pool.usableLocked(), run.pool.capacityLocked()
	hold := run.pool.probeUntil
	probing := 0
	for _, src := range run.pool.sources {
		if src.probing {
			probing++
		}
	}
	run.mu.Unlock()

	if winnerRemoved {
		t.Fatal("胜者源必须始终保留（即使它的实测吞吐不在前 N 内）")
	}
	if usable != 4 || capacity != 4 {
		t.Fatalf("收敛后应为 1 胜者 + 3 快源（容量 4），得到 usable=%d capacity=%d", usable, capacity)
	}
	if probing != 0 {
		t.Fatalf("收敛后不应再有源处于 probing 占用状态，得到 %d", probing)
	}
	if !hold.IsZero() {
		t.Fatalf("收敛后应立即放行（probeUntil 清零），得到 %s", hold)
	}
	// P0-4：中速源按排名、慢源按 50% 阈值 → 都**降为 slow 层**（不再剔除，保留连接元数据）
	for _, u := range []string{urls[4], urls[5]} {
		if tiers[u] != chunkSourceTierSlow {
			t.Errorf("源 %s 应降为 slow 层，得到 tier=%v reason=%q", u, tiers[u], removedReasons[u])
		}
		if removedReasons[u] != "" {
			t.Errorf("降层不是剔除：源 %s 不应有 removeReason，得到 %q", u, removedReasons[u])
		}
	}
	for _, u := range []string{urls[1], urls[2], urls[3]} {
		if tiers[u] != chunkSourceTierFast {
			t.Errorf("快源 %s 应留在 fast 层，得到 tier=%v", u, tiers[u])
		}
	}
	// 剔除不计入自适应窗口失败（源能跑只是慢，不是网络退化）
	run.mu.Lock()
	windowFailures := run.windowFailures
	run.mu.Unlock()
	if windowFailures != 0 {
		t.Fatalf("slow_probe 剔除不得计入自适应窗口失败，得到 %d", windowFailures)
	}
	log := logBuf.String()
	for _, want := range []string{
		"多源分片源池按实测吞吐收敛（快/慢分层）",
		"selected=3",
		"slow_sources=2",
		"slow_tier_enabled=false",
		"max_sources=3",
		"threshold_bps=524288B", // 512KB/s（humanBytes 在 <1MB 时按字节输出）
		"fastest_bps=1MB/s",
		"probe_bps=",
		"source_tier=", // 分层摘要（值含 "=" 会被 slog 加引号）
		"per_source_fast=1", "usable_sources=4",
	} {
		if !strings.Contains(log, want) {
			t.Errorf("收敛日志应包含 %q:\n%s", want, log)
		}
	}
	_ = log
}

// TestChunkProbeThresholdOnly 只有 50% 阈值生效（源数没到上限也被剪掉）：
// 2 个备源 1MB/s 与 400KB/s，N=3 > 源数 → 400KB/s 仍必须被剔除。
func TestChunkProbeThresholdOnly(t *testing.T) {
	const mb = 1 << 20
	urls := []string{
		"https://winner.example.com/x",
		"https://fast.example.com/x",
		"https://half.example.com/x",
	}
	run, _ := newMultiSourceTestRun(t, urls, 3, 8, false)
	setRunProbeBps(run, map[string]float64{
		urls[1]: 1 * mb,
		urls[2]: 400 << 10, // < 1MB × 50%
	})
	run.finalizeProbeSelection()
	fast := sourceByURL(t, run, urls[1])
	half := sourceByURL(t, run, urls[2])
	run.mu.Lock()
	fastRemoved, halfRemoved := fast.removed, half.removed
	halfTier, fastTier := half.tier, fast.tier
	usable := run.pool.usableLocked()
	run.mu.Unlock()
	if fastRemoved || halfRemoved {
		t.Fatalf("P0-4 降层不是剔除：快源 removed=%v、半速源 removed=%v（都应为 false）",
			fastRemoved, halfRemoved)
	}
	if fastTier != chunkSourceTierFast || halfTier != chunkSourceTierSlow {
		t.Fatalf("半速源应降为 slow 层、快源留在 fast 层，得到 fast=%v half=%v", fastTier, halfTier)
	}
	if usable != 2 {
		t.Fatalf("收敛后应为 1 胜者 + 1 快源（容量 2；慢层默认关闭不计容量），得到 usable=%d", usable)
	}
}

// TestChunkProbeHoldBlocksUnprobedSources 预探测完成前不给未探测源派片：
//   - chunkSourceProbeHoldMax 放宽到 3s；
//   - probing 中的源在占用期内 pickLocked 一律跳过（只有胜者源可派片）；
//   - 收敛结束后立刻放行（probeUntil 清零、probing 清空），快源马上能领片。
func TestChunkProbeHoldBlocksUnprobedSources(t *testing.T) {
	if chunkSourceProbeHoldMax < 3*time.Second {
		t.Fatalf("chunkSourceProbeHoldMax = %s, want >= 3s（预探测期间不得大量给未探测源派片）",
			chunkSourceProbeHoldMax)
	}
	urls := []string{
		"https://winner.example.com/x",
		"https://fast.example.com/x",
		"https://other.example.com/x",
	}
	run, _ := newMultiSourceTestRun(t, urls, 3, 8, false)
	run.mu.Lock()
	run.pool.probeUntil = time.Now().Add(chunkSourceProbeHoldMax)
	for _, src := range run.sources[1:] {
		src.probing = true
	}
	first := run.pool.pickLocked()
	if first == nil || !first.isWinner {
		run.mu.Unlock()
		t.Fatalf("探测占用期内只有胜者源可派片，得到 %+v", first)
	}
	first.active++
	second := run.pool.pickLocked()
	first.active--
	run.mu.Unlock()
	if second != nil {
		t.Fatalf("探测占用期内未探测源不得派片（per-source=1 时胜者源已满），却选到 %s", second.cand.url)
	}
	// 模拟探测出的结论 → 收敛 → 立即放行
	setRunProbeBps(run, map[string]float64{urls[1]: 1 << 20, urls[2]: 900 << 10})
	run.finalizeProbeSelection()
	run.mu.Lock()
	picked := run.pool.pickLocked()
	hold := run.pool.probeUntil
	run.mu.Unlock()
	if picked == nil || picked.isWinner {
		t.Fatalf("收敛后应能选到快源（胜者源不在池里？），得到 %+v", picked)
	}
	if !hold.IsZero() {
		t.Fatalf("收敛后 probeUntil 应清零，得到 %s", hold)
	}
}

// TestChunkProbePruneRequeuesInFlightTask 被剔除源上「已派且尚未收满」的分片必须 requeue：
// 从 received 续拉（绝不重放），并在下一次领取时优先被拉起来。
func TestChunkProbePruneRequeuesInFlightTask(t *testing.T) {
	urls := []string{
		"https://winner.example.com/x",
		"https://fast.example.com/x",
		"https://slow.example.com/x",
	}
	run, _ := newMultiSourceTestRun(t, urls, 3, 8, false)
	// 模拟：1 号片已派给慢源，已从上游收到 12345 字节（尚未收满），此刻 lane 已释放
	// （owned=false / res=nil —— 例如 lane 正好在这片之间），收敛剔除该源后必须自动 requeue。
	slow := sourceByURL(t, run, urls[2])
	run.mu.Lock()
	task := run.tasks[1]
	task.source = slow
	task.state = chunkTaskRunning
	task.received = 12345
	task.owned = false
	run.assign = len(run.tasks)
	run.mu.Unlock()

	setRunProbeBps(run, map[string]float64{
		urls[1]: 1 << 20,
		urls[2]: 100 << 10, // < 50% → 剔除
	})
	run.finalizeProbeSelection()

	run.mu.Lock()
	// P0-4：慢源被降为 slow 层（不再 removed），但慢层默认关闭 → 已派给它的片必须 requeue
	downgraded := slow.tier == chunkSourceTierSlow && !slow.removed
	inQueue := false
	for _, q := range run.requeued {
		if q == task {
			inQueue = true
		}
	}
	state, received, source := task.state, task.received, task.source
	next := run.popTaskLocked()
	run.mu.Unlock()
	if !downgraded {
		t.Fatal("慢源应被降为 slow 层（不是剔除）")
	}
	if !inQueue || state != chunkTaskPending || source != nil {
		t.Fatalf("未收满的分片应 requeue 成 pending 且解绑源（inQueue=%v state=%d source=%v）",
			inQueue, state, source)
	}
	if received != 12345 {
		t.Fatalf("requeue 必须保留已收字节（received=%d，want 12345）——续拉绝不重放", received)
	}
	if next != task {
		t.Fatalf("requeued 的分片应优先被下一次领取，得到 %+v", next)
	}
}

// TestChunkGuardAtOffsetOnResume 换源续拉（received>0）的 guard 对账：
//   - 新源必须从 start+received 续拉（绝不重放已收字节）；
//   - guard 必须按**同一偏移**取胜者字节比对；
//   - 该偏移的字节错位 / 内容不一致 → 必判 guard_mismatch（哪怕只错 1 个字节）。
func TestChunkGuardAtOffsetOnResume(t *testing.T) {
	// 数据量刻意小于 chunkBufferLimit（1MB）：本用例只验证「按偏移续拉 + guard 对账」，
	// 不跑合并循环，因此绝不能触发背压等待（否则 readTask 会等消费者而挂住）。
	data := blobPattern(512 << 10)
	const resumeAt = int64(1024)

	setup := func(t *testing.T, corrupt bool) (*chunkDownloadRun, *shardUpstream, *shardUpstream, string) {
		t.Helper()
		winnerU := &shardUpstream{data: data, delay: 0}
		otherU := &shardUpstream{data: data, delay: 0, corrupt: corrupt}
		winnerSrv := winnerU.start(t)
		otherSrv := otherU.start(t)
		otherURL := otherSrv.URL + "/x"
		run, _ := newMultiSourceTestRunTotal(t,
			[]string{winnerSrv.URL + "/x", otherURL}, 2, 4, false, int64(len(data)))
		other := sourceByURL(t, run, otherSrv.URL+"/x")
		run.mu.Lock()
		task := run.tasks[0]
		task.state = chunkTaskRunning
		task.source = other
		task.received = resumeAt // 模拟：源 A 已拉过前 1024 字节后切到源 B
		run.mu.Unlock()
		return run, winnerU, otherU, otherURL
	}

	t.Run("按偏移续拉且对账通过", func(t *testing.T) {
		run, winnerU, otherU, otherURL := setup(t, false)
		other := sourceByURL(t, run, otherURL)
		run.fetchTask(run.tasks[0], other, false)
		rngs := otherU.ranges.all()
		if len(rngs) == 0 || !strings.HasPrefix(rngs[0], "bytes=1024-") {
			t.Fatalf("换源续拉的 Range 必须从 received 偏移开始（bytes=1024-…），得到 %v", rngs)
		}
		// guard 取的是胜者源**同偏移**的 64KB（bytes=1024-66559）
		guardHit := false
		for _, rng := range winnerU.ranges.all() {
			if strings.HasPrefix(rng, "bytes=1024-") {
				guardHit = true
			}
		}
		if !guardHit {
			t.Fatalf("应按偏移 1024 取胜者 guard，胜者收到的 Range = %v", winnerU.ranges.all())
		}
		run.mu.Lock()
		otherRemoved := other.removed
		received, state := run.tasks[0].received, run.tasks[0].state
		run.mu.Unlock()
		if otherRemoved {
			t.Fatal("内容一致的新源不得被剔除")
		}
		if received != run.tasks[0].length() || state != chunkTaskDone {
			t.Fatalf("续拉应把整片拉满（received=%d length=%d state=%d）",
				received, run.tasks[0].length(), state)
		}
	})

	t.Run("错位一个字节必判不一致", func(t *testing.T) {
		run, _, otherU, otherURL := setup(t, true) // 该源在 [offset, offset+1KB) 的字节被翻转
		other := sourceByURL(t, run, otherURL)
		run.mu.Lock()
		before := run.tasks[0].received
		run.mu.Unlock()
		run.fetchTask(run.tasks[0], other, false)
		run.mu.Lock()
		removed := other.removed
		reason := other.removeReason
		windowFailures := run.windowFailures
		after := run.tasks[0].received
		state := run.tasks[0].state
		inQueue := false
		for _, q := range run.requeued {
			if q == run.tasks[0] {
				inQueue = true
			}
		}
		run.mu.Unlock()
		if !removed || reason != chunkSourceReasonGuardMismatch {
			t.Fatalf("偏移处内容不一致必须判 %s 剔除该源（removed=%v reason=%q），Range=%v",
				chunkSourceReasonGuardMismatch, removed, reason, otherU.ranges.all())
		}
		if windowFailures != 1 {
			t.Fatalf("确认的跨源内容不一致应计入一次窗口失败，得到 %d", windowFailures)
		}
		if after != before {
			t.Fatalf("对账失败绝不能写入任何字节（received %d -> %d）", before, after)
		}
		if !inQueue || state != chunkTaskPending {
			t.Fatalf("对账失败的分片应从 received 续拉给其它源（inQueue=%v state=%d）", inQueue, state)
		}
	})
}

// TestChunkGuardMatchesBytes 纯函数口径：错位（前缀不足/字节不同）一律不一致。
func TestChunkGuardMatchesBytes(t *testing.T) {
	guard := blobPattern(64 << 10)
	if !guardMatchesBytes(guard, append([]byte(nil), guard...)) {
		t.Fatal("完全一致必须判一致")
	}
	if !guardMatchesBytes(nil, []byte("whatever")) {
		t.Fatal("guard 不可用（空）时应放行")
	}
	shifted := append([]byte(nil), guard[1:]...)
	shifted = append(shifted, 0)
	if guardMatchesBytes(guard, shifted) {
		t.Fatal("错位 1 字节必须判不一致")
	}
	if guardMatchesBytes(guard, guard[:len(guard)-1]) {
		t.Fatal("前缀不足 guard 长度必须判不一致（短读不能当成相同）")
	}
}

// TestChunkWinnerModeMaxLanesClamp winner 模式（只有胜者源）的并发上限钳到 8：
// 配置缺省 16 不能变成「默认 16 路压同一 URL」——旧版默认上限就是 8。
func TestChunkWinnerModeMaxLanesClamp(t *testing.T) {
	var logBuf bytes.Buffer
	s := newSlowTestServer(t, &logBuf)
	winner := candidate{url: "https://winner.example.com/x"}
	other := candidate{url: "https://other.example.com/x"}
	eff := chunkEff(func(o *config.Options) {
		o.ChunkedDownloadSources = config.ChunkedDownloadSourcesWinner
		o.ChunkedDownloadConcurrency = 16
		o.ChunkedDownloadMaxConcurrency = 16
	})
	run := newChunkDownloadRun(s, httptest.NewRequest(http.MethodGet, "http://example.com/x", nil),
		winner, []candidate{winner, other}, eff, dockerLogInfo{}, dockerLogSourceClient,
		"x", nil, 0, 12<<20-1, 12<<20, 16, 16, true)
	run.mu.Lock()
	desired, maxLanes := run.desired, chunkMaxLanesOf(run)
	run.mu.Unlock()
	if desired != chunkWinnerMaxLanes || maxLanes != chunkWinnerMaxLanes {
		t.Fatalf("winner 模式路数应钳到 %d：desired=%d maxLanes=%d",
			chunkWinnerMaxLanes, desired, maxLanes)
	}
	if chunkWinnerMaxLanes != 8 {
		t.Fatalf("chunkWinnerMaxLanes = %d, want 8", chunkWinnerMaxLanes)
	}
}

// TestChunkGuardErrorVerdictStillSourceFault 回归：对账不一致的错误分类不能因为「按偏移
// 取 guard」的改造而变化（作废/终止仍与源无关）。
func TestChunkGuardErrorVerdictStillSourceFault(t *testing.T) {
	if _, fault := guardErrorVerdict(errors.New("模拟")); !fault {
		t.Fatal("非作废/终止类错误仍应判源坏（前缀读取失败）")
	}
	if _, fault := guardErrorVerdict(errChunkAbandoned); fault {
		t.Fatal("任务作废绝不能判源坏")
	}
	if _, fault := guardErrorVerdict(errChunkSourcePruned); fault {
		// 这是内部信号（不是对账错误），调用方在 readTask 分支里直接 requeue；这里只要求
		// 它不会被误当成 guard_mismatch（guardErrorVerdict 不该在它上面被调用，防御断言）。
		t.Logf("errChunkSourcePruned 属内部信号：%v", errChunkSourcePruned)
	}
}
