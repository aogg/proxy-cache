package proxy

// chunk_slow_test.go —— 慢分片看门狗（chunkslow.go）的锁定用例（2026-12-11）。
//
// 实测背景（真实 277MB docker layer、生产配置 11 源、90 秒窗口、每次清空缓存/镜像）：
// 同一份最终代码三次干净窗口 338KB/s、161KB/s、1.15MB/s，另一时间点 1.42MB/s、2.64MB/s、
// 1.54MB/s——**波动 7 倍**。日志显示源池已按预探测收敛（top-3 + 50% 阈值），但下载**中途**
// 某个源变慢时没有任何机制把它换掉：有序输出被「游标所在分片」的慢源钉住，4MB 分片在
// 30KB/s 下要 130 秒，整条流几乎停住。
//
// 本文件锁定：
//  1. 阈值 = max(32KB/s, 全局聚合速率的公平份额 × 30%)，且「公平份额」按在飞路数归一化
//     （否则 4 路健康分片各占聚合 25% < 30%，每一条健康 lane 都会自触发换源）；
//  2. 触发条件全满足才换源（观察期 3s / 本次尝试已收 >0 / 存在其它可用源 / 重排预算未用尽）；
//  3. 换源状态机：按 start+received 续拉、slowHits++、慢源冷却、同一源 2 次即剔除
//     （reason=slow_source，不计自适应窗口失败）、该源未收满分片全部重新排队；
//  4. 每片最多重排 2 次 → 用尽后看门狗彻底收手（所有源都慢时不 livelock）；
//  5. 端到端：httptest 慢源（前 1MB 正常、之后掉到 20KB/s）在几秒内被换掉，客户端仍拿到
//     逐字节一致的完整内容（无重复/空洞）；
//  6. 端到端：健康多源（4 路满速）**不会**误报慢源（口径修正的回归护栏）；
//  7. 预探测阈值容错：最快源 < 100KB/s 时跳过 50% 比例剔除（只保留 top-N 上限）。

import (
	"bytes"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"proxy-cache/cache"
	"proxy-cache/config"
)

// //////////////////  1. 阈值与触发条件（纯函数）  //////////////////////////////////////////////

// TestChunkSlowShardThreshold 阈值口径：max(32KB/s, 聚合速率 / 在飞路数 × 30%)。
func TestChunkSlowShardThreshold(t *testing.T) {
	const mb = float64(1 << 20)
	cases := []struct {
		name  string
		agg   float64
		lanes int
		want  float64
	}{
		{"单路：等价于字面公式（聚合 × 30%）", 1 * mb, 1, 0.30 * mb},
		{"单路低吞吐：退回 32KB/s 下限", 100 << 10, 1, float64(chunkSlowMinBps)},
		{"4 路：按公平份额归一化（2MB/s ÷ 4 × 30%）", 2 * mb, 4, 0.30 * 2 * mb / 4},
		{"8 路：同样是公平份额", 4 * mb, 8, 0.30 * 4 * mb / 8},
		{"lanes=0 按 1 路处理", 1 * mb, 0, 0.30 * mb},
		{"聚合为 0：只保留下限", 0, 4, float64(chunkSlowMinBps)},
	}
	for _, c := range cases {
		if got := chunkSlowShardThreshold(c.agg, c.lanes); got != c.want {
			t.Errorf("%s：threshold(%v, %d) = %v, want %v", c.name, c.agg, c.lanes, got, c.want)
		}
	}
	// 4 路健康分片：每路恰好是聚合的 25%，字面 30% 阈值会自触发；归一化后不会
	agg := 4 * 500 << 10 // 4 路 × 500KB/s = 2MB/s
	perLane := 500 << 10
	th := chunkSlowShardThreshold(float64(agg), 4)
	if th >= float64(perLane) {
		t.Fatalf("4 路健康 lane（每路 %d B/s）不应低于阈值 %v（否则健康 lane 会自己触发换源）", perLane, th)
	}
	if literal := float64(agg) * chunkSlowAggShareRatio; float64(perLane) >= literal {
		t.Fatalf("本用例前提被破坏：perLane=%d 应低于字面 30%% 阈值 %v", perLane, literal)
	}
}

// TestChunkSlowShardTrigger 触发条件：任一条件不满足都不得换源（尤其「重排预算用尽」
// 必须在所有源都慢时立刻收手，否则会 livelock）。
func TestChunkSlowShardTrigger(t *testing.T) {
	const (
		lowRate   = 5 << 10  // 5KB/s
		threshold = 32 << 10 // 32KB/s
	)
	cases := []struct {
		name    string
		bps     float64
		th      float64
		elapsed time.Duration
		bytes   int64
		others  int
		used    int
		want    bool
	}{
		{"全部满足：换源", lowRate, threshold, 4 * time.Second, 512 << 10, 2, 0, true},
		{"速率高于阈值：不换", 64 << 10, threshold, 4 * time.Second, 512 << 10, 2, 0, false},
		{"观察期未满（2s < 3s）：不换", lowRate, threshold, 2 * time.Second, 512 << 10, 2, 0, false},
		{"本次尝试一个字节都没收到：交给 read-timeout", lowRate, threshold, 4 * time.Second, 0, 2, 0, false},
		{"没有其它可用源（winner 模式）：永不换源", lowRate, threshold, 4 * time.Second, 512 << 10, 0, 0, false},
		{"重排预算用尽（2 次）：看门狗收手，回到既有失败语义", lowRate, threshold, 4 * time.Second, 512 << 10, 2, 2, false},
		{"阈值为 0（防御）：不换", lowRate, 0, 4 * time.Second, 512 << 10, 2, 0, false},
	}
	for _, c := range cases {
		if got := chunkSlowShardTrigger(c.bps, c.th, c.elapsed, c.bytes, c.others, c.used); got != c.want {
			t.Errorf("%s：trigger = %v, want %v", c.name, got, c.want)
		}
	}
}

// //////////////////  2. 换源状态机（不跑网络）  //////////////////////////////////////////////////

// 准备一个分片：绑定到指定源、标记为在跑、已收 received 字节。
func prepareRunningTask(run *chunkDownloadRun, idx int, src *chunkSource, received int64, owned bool) *chunkTask {
	task := run.tasks[idx]
	run.mu.Lock()
	task.source = src
	task.state = chunkTaskRunning
	task.received = received
	task.owned = owned
	run.mu.Unlock()
	return task
}

// slowWatchFixture 构造一个「本窗口很慢、观察期已过、已收过字节」的观测状态。
func slowWatchFixture(now time.Time) *chunkSlowWatch {
	return &chunkSlowWatch{
		attemptStart:   now.Add(-4 * time.Second),
		attemptBytes:   512 << 10,
		windowStart:    now.Add(-2500 * time.Millisecond),
		windowBytes:    5 << 10,
		attemptSkipped: 0,
	}
}

// TestChunkSlowShardRequeueStateMachine 换源状态机（确定性、不跑网络）：
//   - 第一次判慢：该源 slowHits=1（不剔除）、该片从 received 重新排队、该源进入慢源冷却；
//   - 第二次判慢：slowHits=2 → 该源剔除（reason=slow_source，windowFailures 保持 0），
//     该源上其它未收满分片一并重新排队；
//   - 第三次：该片重排预算用尽，看门狗不再触发（所有源都慢时不 livelock）。
func TestChunkSlowShardRequeueStateMachine(t *testing.T) {
	run, logBuf := newMultiSourceTestRun(t, multiSourceURLs(3), 2, 4, false)
	src := run.sources[1]
	task := prepareRunningTask(run, 1, src, 512<<10, true)
	// 另一个未收满的分片也绑在同一源上（第一次判慢时它还没被 lane 持有）
	other := prepareRunningTask(run, 2, src, 1<<20, false)

	// ---- 第一次判慢 ----
	now := time.Now()
	watch := slowWatchFixture(now)
	err := run.slowShardCheck(task, src, watch, now)
	if !errors.Is(err, errChunkSlowShard) {
		t.Fatalf("第一条慢分片信号应为 errChunkSlowShard，得到 %v", err)
	}
	var slowErr *chunkSlowShardError
	if !errors.As(err, &slowErr) {
		t.Fatalf("慢分片信号应携带观测数据（*chunkSlowShardError），得到 %T", err)
	}
	if slowErr.obs.bps <= 0 || slowErr.obs.threshold < float64(chunkSlowMinBps) {
		t.Fatalf("观测数据不合理：bps=%v threshold=%v", slowErr.obs.bps, slowErr.obs.threshold)
	}
	if slowErr.obs.attemptBytes != 512<<10 {
		t.Fatalf("观测到的本次尝试字节数 = %d, want %d", slowErr.obs.attemptBytes, 512<<10)
	}
	run.handleSlowShard(task, src, &slowErr.obs)

	run.mu.Lock()
	slowHits := src.slowHits
	removed := src.removed
	cooling := !src.slowUntil.IsZero() && time.Now().Before(src.slowUntil)
	state := task.state
	requeued := 0
	for _, t2 := range run.requeued {
		if t2 == task {
			requeued++
		}
	}
	gotReceived := task.received
	windowFailures := run.windowFailures
	slowRequeues := task.slowRequeues
	run.mu.Unlock()
	if slowHits != 1 {
		t.Fatalf("第一次判慢后 slowHits = %d, want 1", slowHits)
	}
	if removed {
		t.Fatal("第一次判慢不得剔除源（阈值是 2 次）")
	}
	if !cooling {
		t.Fatal("被判慢的源必须进入慢源冷却（否则同一条 lane 会立刻领回同一片继续被钉住）")
	}
	if state != chunkTaskPending || requeued != 1 {
		t.Fatalf("该片应从 received 重新排队（state=%v requeued=%d）", state, requeued)
	}
	if gotReceived != 512<<10 {
		t.Fatalf("重新排队必须保留已收字节（received=%d, want %d）", gotReceived, 512<<10)
	}
	if slowRequeues != 1 {
		t.Fatalf("该片的重排次数 = %d, want 1", slowRequeues)
	}
	if windowFailures != 0 {
		t.Fatalf("判慢绝不累计自适应窗口失败（慢 ≠ 网络退化），得到 %d", windowFailures)
	}
	log := logBuf.String()
	if !strings.Contains(log, "多源分片检测到慢源，按偏移续拉换源") {
		t.Fatalf("应记录慢源检测日志:\n%s", log)
	}
	for _, field := range []string{"shard=", "offset=", "window_bps=", "threshold=", "slow_hits=1", "usable_sources="} {
		if !strings.Contains(log, field) {
			t.Errorf("慢源检测日志缺少字段 %q:\n%s", field, log)
		}
	}

	// ---- 第二次判慢：该源被剔除 ----
	// 模拟该源又被派了一片（冷却期已过 / 其它 lane 领到），重新走一次判慢
	run.mu.Lock()
	run.requeued = run.requeued[:0]
	task.owned = true
	task.state = chunkTaskRunning
	task.source = src
	run.mu.Unlock()
	now2 := time.Now()
	watch2 := slowWatchFixture(now2)
	err2 := run.slowShardCheck(task, src, watch2, now2)
	if !errors.Is(err2, errChunkSlowShard) {
		t.Fatalf("第二次慢分片信号应为 errChunkSlowShard，得到 %v", err2)
	}
	var slowErr2 *chunkSlowShardError
	if errors.As(err2, &slowErr2) {
		run.handleSlowShard(task, src, &slowErr2.obs)
	} else {
		run.handleSlowShard(task, src, nil)
	}

	run.mu.Lock()
	removed = src.removed
	reason := src.removeReason
	windowFailures = run.windowFailures
	slowRequeues = task.slowRequeues
	requeuedOther := false
	for _, t2 := range run.requeued {
		if t2 == other {
			requeuedOther = true
		}
	}
	otherState := other.state
	run.mu.Unlock()
	if !removed {
		t.Fatal("同一源累计 2 次判慢后必须从可用源池剔除")
	}
	if reason != chunkSourceReasonSlowSource {
		t.Fatalf("剔除 reason = %q, want %q", reason, chunkSourceReasonSlowSource)
	}
	if windowFailures != 0 {
		t.Fatalf("慢源剔除绝不累计自适应窗口失败，得到 %d", windowFailures)
	}
	if slowRequeues != 2 {
		t.Fatalf("该片重排次数 = %d, want 2", slowRequeues)
	}
	if !requeuedOther || otherState != chunkTaskPending {
		t.Fatalf("被剔除源上其它未收满分片必须一并重新排队（requeued=%v state=%v）",
			requeuedOther, otherState)
	}
	log = logBuf.String()
	if !strings.Contains(log, "多源分片慢源已剔除") || !strings.Contains(log, "reason=slow_source") {
		t.Fatalf("应记录慢源剔除日志（reason=slow_source）:\n%s", log)
	}
	if !strings.Contains(log, "window_failure=false") {
		t.Errorf("慢源剔除日志必须标明不计窗口失败:\n%s", log)
	}

	// ---- 第三次：重排预算用尽，看门狗对本片彻底收手（不 livelock） ----
	now3 := time.Now()
	if err := run.slowShardCheck(task, src, slowWatchFixture(now3), now3); err != nil {
		t.Fatalf("重排预算用尽后看门狗必须收手（不得再触发换源），得到 %v", err)
	}
	run.mu.Lock()
	finalRequeues := task.slowRequeues
	run.mu.Unlock()
	if finalRequeues != chunkSlowShardMaxRequeues {
		t.Fatalf("重排次数应停在 %d，得到 %d", chunkSlowShardMaxRequeues, finalRequeues)
	}
}

// TestChunkSlowShardBackpressureDoesNotLookSlow 背压等待必须从窗口里剔除：
// 游标被别的片钉住时，健康快源也会 0 字节/窗口——若不剔除等待时长就会被误判成慢源
// （那会把快源剔除，是最坏的一种回归）。
func TestChunkSlowShardBackpressureDoesNotLookSlow(t *testing.T) {
	run, _ := newMultiSourceTestRun(t, multiSourceURLs(3), 2, 4, false)
	src := run.sources[1]
	task := prepareRunningTask(run, 1, src, 1<<20, true)

	now := time.Now()
	watch := newChunkSlowWatch(now, 0)
	watch.note(1 << 20) // 第一窗口读满 1MB（快源）
	// 之后被背压卡住 10 秒（游标被别的片钉住），期间一个字节都没读
	watch.skip(10 * time.Second)
	if err := run.slowShardCheck(task, src, watch, now.Add(10*time.Second)); err != nil {
		t.Fatalf("背压等待不得被判成慢分片，得到 %v", err)
	}
	// 真正从上游变慢（没有任何背压剔除，2s 只收到 5KB）时才判慢
	watch2 := newChunkSlowWatch(now.Add(-4*time.Second), 512<<10)
	watch2.windowStart = now.Add(-2500 * time.Millisecond)
	watch2.windowBytes = 5 << 10
	if err := run.slowShardCheck(task, src, watch2, now); !errors.Is(err, errChunkSlowShard) {
		t.Fatalf("无背压的 5KB/s 应判慢分片，得到 %v", err)
	}
}

// //////////////////  3. 预探测阈值容错  ////////////////////////////////////////////////////////

// TestChunkProbeThresholdTolerance 预探测最快源 < 100KB/s 时跳过 50% 比例剔除：
// 64KB 探测在「并发探测 + TLS 建连」下实测只有 25~53KB/s，按 50% 剔除会把真正能跑
// 200KB/s+ 的源砍掉（实测曾收敛到只剩 1 个慢源、窗口只有 57KB/s）。top-N 上限仍生效。
func TestChunkProbeThresholdTolerance(t *testing.T) {
	const kb = float64(1 << 10)
	// 最快源 90KB/s < 100KB/s：跳过比例剔除，能力通过的 3 个源全保留（N=3）
	urls := multiSourceURLs(4)
	run, logBuf := newMultiSourceTestRun(t, urls, 2, 4, false)
	setRunProbeBps(run, map[string]float64{
		urls[1]: 90 * kb,
		urls[2]: 60 * kb,
		urls[3]: 40 * kb,
	})
	run.finalizeProbeSelection()
	run.mu.Lock()
	usable := run.pool.usableLocked()
	removed := 0
	for _, src := range run.sources[1:] {
		if src.removed {
			removed++
		}
	}
	run.mu.Unlock()
	if usable != 4 || removed != 0 {
		t.Fatalf("最快源 <100KB/s 时必须跳过 50%% 比例剔除（1 胜者 + 3 备源全保留），得到 usable=%d removed=%d",
			usable, removed)
	}
	log := logBuf.String()
	if !strings.Contains(log, "threshold_applied=false") {
		t.Errorf("收敛日志应标明本轮跳过了比例剔除:\n%s", log)
	}

	// 最快源 400KB/s >= 100KB/s：50% 比例剔除照旧生效（150KB/s / 50KB/s 都被剔除）
	urls2 := multiSourceURLs(4)
	run2, _ := newMultiSourceTestRun(t, urls2, 2, 4, false)
	setRunProbeBps(run2, map[string]float64{
		urls2[1]: 400 * kb,
		urls2[2]: 150 * kb,
		urls2[3]: 50 * kb,
	})
	run2.finalizeProbeSelection()
	run2.mu.Lock()
	usable2 := run2.pool.usableLocked()
	removed2, slow2 := 0, 0
	for _, src := range run2.sources[1:] {
		if src.removed {
			removed2++
		}
		if src.tier == chunkSourceTierSlow {
			slow2++
		}
	}
	run2.mu.Unlock()
	// P0-4：低于阈值/排名外的源不再「剔除」，而是降为 slow 层（默认不派片、不计容量）
	if usable2 != 2 || removed2 != 0 || slow2 != 2 {
		t.Fatalf("最快源 >=100KB/s 时慢源应降为 slow 层（1 胜者 + 1 快源可用，2 慢源降层），得到 usable=%d removed=%d slow=%d",
			usable2, removed2, slow2)
	}
}

// //////////////////  4. 端到端（httptest 假上游）  //////////////////////////////////////////////

// throttledShardUpstream 支持 Range 的假上游：响应体前 fastBytes 字节全速写出，之后按
// slowChunk/slowDelay 限速——模拟实测里「前 1MB 正常、之后掉到 5KB/s」的镜像源。
type throttledShardUpstream struct {
	data      []byte
	fastBytes int64
	slowChunk int
	slowDelay time.Duration
	ranges    rangeRecorder
	hits      atomic.Int64
}

func (u *throttledShardUpstream) start(t *testing.T) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		u.hits.Add(1)
		start, end := 0, len(u.data)-1
		if rng := r.Header.Get("Range"); rng != "" {
			s, e := parseBytesRange(rng, len(u.data))
			if s < 0 || e < s {
				http.Error(w, "bad range", http.StatusRequestedRangeNotSatisfiable)
				return
			}
			start, end = s, e
			u.ranges.add(rng)
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(u.data)))
			w.Header().Set("Content-Length", strconv.Itoa(end-start+1))
			w.WriteHeader(http.StatusPartialContent)
		} else {
			w.Header().Set("Content-Length", strconv.Itoa(len(u.data)))
			w.Header().Set("Accept-Ranges", "bytes")
			w.WriteHeader(http.StatusOK)
		}
		body := u.data[start : end+1]
		fast := u.fastBytes
		if fast > int64(len(body)) {
			fast = int64(len(body))
		}
		if fast > 0 {
			if _, err := w.Write(body[:fast]); err != nil {
				return
			}
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
		}
		for off := fast; off < int64(len(body)); {
			if r.Context().Err() != nil {
				return
			}
			n := int64(u.slowChunk)
			if int64(len(body))-off < n {
				n = int64(len(body)) - off
			}
			if _, err := w.Write(body[off : off+n]); err != nil {
				return
			}
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
			off += n
			time.Sleep(u.slowDelay)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

// TestChunkSlowSourceSwitchedMidDownload 端到端：一个源前 1MB 正常、之后掉到 20KB/s，
// 多源分片必须在中途把它换掉（不是等这片慢慢拉完），客户端拿到的内容仍逐字节一致。
func TestChunkSlowSourceSwitchedMidDownload(t *testing.T) {
	data := blobPattern(12 << 20)
	fast := &shardUpstream{data: data, delay: 2 * time.Millisecond}
	slow := &throttledShardUpstream{
		data: data, fastBytes: 1 << 20,
		slowChunk: 4 << 10, slowDelay: 200 * time.Millisecond, // 约 20KB/s
	}
	fastSrv := fast.start(t)
	slowSrv := slow.start(t)

	var logBuf bytes.Buffer
	s := newSlowTestServer(t, &logBuf)
	eff := multiSourceEff(nil)
	eff.URLRedirect = []config.URLRedirectItem{
		{Template: fastSrv.URL + "/$1"},
		{Template: slowSrv.URL + "/$1"},
	}

	begin := time.Now()
	rec, _, _, err := runStreamFetch(t, s, eff, slowPath, "", func(ent *cache.Entry) {})
	elapsed := time.Since(begin)
	if err != nil {
		t.Fatalf("中途换源后应完整返回: %v（耗时 %s）", err, elapsed)
	}
	if !bytes.Equal(rec.Body.Bytes(), data) {
		t.Fatalf("客户端应收到完整且逐字节一致的内容（got %d, want %d 字节，无重复/空洞）",
			rec.Body.Len(), len(data))
	}
	// 慢源前 1MB 全速 ⇒ 若没有看门狗，剩余 2MB 在 20KB/s 下要 100 秒；换源后必须几秒完成
	if elapsed > 20*time.Second {
		t.Fatalf("慢源未被及时换掉：12MB 耗时 %s（看门狗应在几秒内换源）", elapsed)
	}
	log := logBuf.String()
	if !strings.Contains(log, "多源分片检测到慢源，按偏移续拉换源") {
		t.Fatalf("应记录「按偏移续拉换源」日志:\n%s", log)
	}
	if !strings.Contains(log, "offset=") || !strings.Contains(log, "window_bps=") ||
		!strings.Contains(log, "threshold=") || !strings.Contains(log, "usable_sources=") {
		t.Errorf("换源日志缺少关键字段（offset/window_bps/threshold/usable_sources）:\n%s", log)
	}
	if strings.Contains(log, "分片下载失败") {
		t.Fatalf("换源不应演变成整条流失败:\n%s", log)
	}
	t.Logf("慢源中途换源完成：耗时 %s", elapsed.Round(time.Millisecond))
}

// TestChunkWatchdogNoFalsePositiveOnHealthySources 健康多源（4 路满速）不得误报慢源：
// 默认配置就是「胜者源 + top-3」= 4 路，每路只占聚合吞吐约 25%，若阈值用字面的「聚合
// 的 30%」，每一条健康 lane 都会自触发换源——这里锁住「不许出现慢源日志」。
func TestChunkWatchdogNoFalsePositiveOnHealthySources(t *testing.T) {
	data := blobPattern(24 << 20)
	ups := make([]*shardUpstream, 0, 4)
	for i := 0; i < 5; i++ {
		ups = append(ups, &shardUpstream{data: data, delay: 2 * time.Millisecond})
	}
	items := make([]config.URLRedirectItem, 0, len(ups))
	srvs := make([]*httptest.Server, 0, len(ups))
	for _, u := range ups {
		srv := u.start(t)
		srvs = append(srvs, srv)
		items = append(items, config.URLRedirectItem{Template: srv.URL + "/$1"})
	}
	var logBuf bytes.Buffer
	s := newSlowTestServer(t, &logBuf)
	eff := multiSourceEff(func(o *config.Options) {
		o.ChunkedDownloadConcurrency = 4
		o.ChunkedDownloadMaxConcurrency = 4
		o.ChunkedDownloadMaxSources = 3
	})
	eff.URLRedirect = items

	rec, _, _, err := runStreamFetch(t, s, eff, slowPath, "", func(ent *cache.Entry) {})
	if err != nil {
		t.Fatalf("健康多源应完整返回: %v", err)
	}
	if !bytes.Equal(rec.Body.Bytes(), data) {
		t.Fatalf("客户端应收到逐字节一致的内容（got %d, want %d）", rec.Body.Len(), len(data))
	}
	log := logBuf.String()
	if strings.Contains(log, "多源分片检测到慢源") || strings.Contains(log, "多源分片慢源已剔除") {
		t.Fatalf("健康满速多源不得误报慢源（阈值口径被写坏了）:\n%s", log)
	}
	if len(srvs) != len(items) {
		t.Fatalf("测试装置异常：%d 个上游 / %d 个模板", len(srvs), len(items))
	}
}
