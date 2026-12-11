package proxy

// chunk_source_failure_test.go —— 2026-12-11 现场实测暴露的三个回归的锁定用例：
//
//  1. **源能力问题不得计入自适应窗口失败**：实测开头 1 秒内连剔 7 个坏源（401 / 403 / 525 /
//     DNS 失败 / 忽略 Range），每次剔除都 windowFailures++，自适应看到 6 次失败后把并发
//     从 8 一路砸到 2；而这些源是「一开始就没有分片能力」，不是「当前网络退化」。修复后
//     windowFailures 保持 0、路数只按 min(max-concurrency, 可用源数 × per-source) 收敛。
//     反向用例保证真正的数据通路失败（read_failure）依旧回退一路。
//  2. **guard 误判**：只有 errors.Is(err, errChunkGuardMismatch) 才能判源坏；任务被并发
//     作废（errChunkAbandoned）绝不能算到源头上（实测 kspeeder 因此被误剔除，而它与胜者
//     同偏移 64KB 的 sha256 完全一致）。同时锁定「对账从该片起点开始读」的对齐前提。
//  3. **容量上限在所有路径生效**：源剔除后 desired / 自适应路数当场钳制到
//     min(max-concurrency, 可用源数 × per-source)，不允许出现 lanes=6 而容量只有 2。
//
// 另外覆盖 chunkprobe.go 的源池预探测（能力筛查 + 分类 + 不影响并发）。

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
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

// newMultiSourceTestRun 构造一个多源分片运行态（不启动 lane、不发任何请求）：
// urls[0] 是胜者源，其余是备源；per-source=1、分片 3MB、总长 12MB（4 个分片任务）。
func newMultiSourceTestRun(t *testing.T, urls []string, laneCount, maxLanes int, adaptive bool) (*chunkDownloadRun, *bytes.Buffer) {
	t.Helper()
	return newMultiSourceTestRunTotal(t, urls, laneCount, maxLanes, adaptive, 12<<20)
}

// newMultiSourceTestRunTotal 同上，但可指定对象总长（预探测分类等用例需要与假上游一致）。
func newMultiSourceTestRunTotal(t *testing.T, urls []string, laneCount, maxLanes int, adaptive bool, total int64) (*chunkDownloadRun, *bytes.Buffer) {
	t.Helper()
	if len(urls) == 0 {
		t.Fatal("至少需要一个源")
	}
	var logBuf bytes.Buffer
	s := newSlowTestServer(t, &logBuf)
	cands := make([]candidate, 0, len(urls))
	for _, u := range urls {
		cands = append(cands, candidate{url: u})
	}
	eff := chunkEff(func(o *config.Options) {
		o.ChunkedDownloadSources = config.ChunkedDownloadSourcesMulti
		o.ChunkedDownloadPerSource = 1
		o.ChunkedDownloadConcurrency = laneCount
		o.ChunkedDownloadMaxConcurrency = maxLanes
		o.ChunkedDownloadAdaptive = adaptive
	})
	run := newChunkDownloadRun(s, httptest.NewRequest(http.MethodGet, "http://example.com/x", nil),
		cands[0], cands, eff, dockerLogInfo{}, dockerLogSourceClient, "x", nil,
		0, total-1, total, laneCount, maxLanes, adaptive)
	return run, &logBuf
}

func multiSourceURLs(n int) []string {
	out := make([]string, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, fmt.Sprintf("https://mirror-%d.example.com/x", i))
	}
	return out
}

// //////////////////  1. 源能力问题 vs 窗口失败  //////////////////////////////////////////////

// TestChunkCapabilityFailuresDoNotBackOffLanes 复现实测场景：9 个可用源（1 胜者 + 8 备）、
// per-source=1、初始并发 8、上限 16；开头连续剔除 7 个「没有分片能力」的源（401/403 →
// bad_content_range、忽略 Range → range_unsupported、HTML 反爬 → html_page、DNS/建连失败
// → connect_failure）。断言：
//   - windowFailures 始终为 0（源能力问题绝不触发并发回退）；
//   - 期望路数 = min(初始 8, 可用 2 × 1) = 2，而不是被自适应一路砸到 2 以下的「误回退」；
//   - 自适应控制器的 lanes/maxLanes/minLanes 与 desired 同口径（任何路径都不得超过容量）；
//   - 剔除日志带 window_failure=false 与收敛后的 lanes/usable_sources。
func TestChunkCapabilityFailuresDoNotBackOffLanes(t *testing.T) {
	run, logBuf := newMultiSourceTestRun(t, multiSourceURLs(9), 8, 16, true)
	run.mu.Lock()
	initDesired := run.desired
	run.mu.Unlock()
	if initDesired != 8 {
		t.Fatalf("9 源 × per-source 1 的初始路数应被上限 8 收敛到 8，得到 %d", initDesired)
	}
	// 实测的 7 个坏源，按真实分类剔除（顺序与证据一致：401/403/525、忽略 Range、HTML、DNS）
	kinds := []chunkSourceFailure{
		chunkFailureBadRange,         // 401 docker.aityp.com / 403 daocloud / 525 dockermirror
		chunkFailureBadRange,         //
		chunkFailureBadRange,         //
		chunkFailureRangeUnsupported, // docker.gh-proxy.com 回 200（忽略 Range）
		chunkFailureHTML,             // HTML 反爬页
		chunkFailureConnect,          // dockerpull.cn DNS 失败
		chunkFailureConnect,          // 建连失败
	}
	for i, kind := range kinds {
		src := run.sources[i+1]
		run.markSourceBad(src, kind, fmt.Errorf("模拟坏源 #%d（%s）", i, kind.reason))
		run.mu.Lock()
		badWindow := run.windowFailures
		badDesired := run.desired
		capacity := run.pool.capacityLocked()
		run.mu.Unlock()
		if badWindow != 0 {
			t.Fatalf("第 %d 个源（%s）被剔除后 windowFailures=%d，源能力问题绝不允许计入自适应窗口失败",
				i, kind.reason, badWindow)
		}
		if badDesired > capacity {
			t.Fatalf("第 %d 个源被剔除后 desired=%d 超过容量 %d（容量上限必须在剔除瞬间生效）",
				i, badDesired, capacity)
		}
	}
	run.mu.Lock()
	desired, lanes, maxLanes, minLanes := run.desired, run.adaptive.lanes, run.adaptive.maxLanes, run.adaptive.minLanes
	usable, capacity := run.pool.usableLocked(), run.pool.capacityLocked()
	windowFailures := run.windowFailures
	run.mu.Unlock()
	if usable != 2 || capacity != 2 {
		t.Fatalf("剔掉 7 个坏源后应剩 2 个可用源（容量 2），得到 usable=%d capacity=%d", usable, capacity)
	}
	if windowFailures != 0 {
		t.Fatalf("整个剔除过程 windowFailures 必须保持 0，得到 %d", windowFailures)
	}
	if desired != 2 || lanes != 2 || maxLanes != 2 || minLanes != 2 {
		t.Fatalf("路数应收敛到容量 2：desired=%d lanes=%d maxLanes=%d minLanes=%d",
			desired, lanes, maxLanes, minLanes)
	}
	// 再结算一个窗口（模拟「坏源剔除后继续跑」）：自适应即使想加路也不能超过容量
	run.mu.Lock()
	run.windowBytes = 4 << 20
	run.windowStart = time.Now().Add(-2 * chunkAdaptiveWindow)
	run.mu.Unlock()
	run.settleWindow(time.Now(), false)
	run.mu.Lock()
	desired, lanes = run.desired, run.adaptive.lanes
	run.mu.Unlock()
	if desired > capacity || lanes > capacity {
		t.Fatalf("窗口结算后 desired=%d lanes=%d 超过容量 %d（容量钳制未在所有路径生效）",
			desired, lanes, capacity)
	}
	log := logBuf.String()
	if !strings.Contains(log, "window_failure=false") {
		t.Errorf("剔除日志应显式标注 window_failure=false（便于排障确认没有误回退）:\n%s", log)
	}
	if !strings.Contains(log, "多源分片剔除一个源") {
		t.Errorf("应留下剔除日志:\n%s", log)
	}
}

// TestChunkDataPathFailureStillBacksOff 反向保证：真正的数据通路失败（读中途失败 / 超时 /
// 提前 EOF）仍然计入窗口失败并回退一路，不会被本次修复「一起放行」。
func TestChunkDataPathFailureStillBacksOff(t *testing.T) {
	run, _ := newMultiSourceTestRun(t, multiSourceURLs(4), 4, 8, true)
	// read_failure 只剔除一个源（容量 4 → 3，路数随之收敛到 3），同时 windowFailures+1
	run.markSourceBad(run.sources[1], chunkFailureRead, errors.New("读取中途超时"))
	run.mu.Lock()
	afterRemove := run.desired
	windowFailures := run.windowFailures
	run.mu.Unlock()
	if windowFailures != 1 {
		t.Fatalf("数据通路失败必须计入窗口失败，windowFailures=%d want 1", windowFailures)
	}
	if afterRemove != 3 {
		t.Fatalf("剔除一个源后容量 3，desired 应为 3，得到 %d", afterRemove)
	}
	run.mu.Lock()
	run.windowBytes = 4 << 20
	run.windowStart = time.Now().Add(-2 * chunkAdaptiveWindow)
	run.mu.Unlock()
	run.settleWindow(time.Now(), false)
	run.mu.Lock()
	afterWindow := run.adaptive.lanes
	run.mu.Unlock()
	if afterWindow != 2 {
		t.Fatalf("窗口内出现数据通路失败应回退一路（3 → 2），得到 %d", afterWindow)
	}
}

// TestChunkLaneCapacityClampImmediate 容量钳制必须在「源剔除」「窗口结算」「补 lane」三条
// 路径都生效；任何一条把 desired/自适应路数抬到容量之上都必须被立刻钳回。
func TestChunkLaneCapacityClampImmediate(t *testing.T) {
	run, _ := newMultiSourceTestRun(t, multiSourceURLs(3), 3, 8, true)
	run.markSourceBad(run.sources[1], chunkFailureBadRange, errors.New("401"))
	run.mu.Lock()
	capacity := run.pool.capacityLocked()
	if capacity != 2 {
		run.mu.Unlock()
		t.Fatalf("容量应为 2，得到 %d", capacity)
	}
	// 人为把两个口径都抬到容量之上（模拟「加路后源刚好被剔除」的竞态），clamp 必须钳回
	run.desired = 9
	run.adaptive.lanes = 9
	run.adaptive.maxLanes = 9
	run.clampLanesLocked()
	desired, lanes, maxLanes := run.desired, run.adaptive.lanes, run.adaptive.maxLanes
	limit := run.laneLimitLocked()
	run.mu.Unlock()
	if desired != capacity || lanes != capacity || maxLanes != capacity || limit != capacity {
		t.Fatalf("钳制后应全部等于容量 %d：desired=%d lanes=%d maxLanes=%d limit=%d",
			capacity, desired, lanes, maxLanes, limit)
	}
}

// //////////////////  2. guard 误判  //////////////////////////////////////////////////////////

// TestGuardErrorVerdict 只有确认的内容不一致才判源坏；作废/终止与源无关。
func TestGuardErrorVerdict(t *testing.T) {
	cases := []struct {
		name        string
		err         error
		sourceFault bool
		window      bool
		reason      string
	}{
		{"内容不一致", fmt.Errorf("前 64KB 不一致: %w", errChunkGuardMismatch), true, true, chunkSourceReasonGuardMismatch},
		{"分片已作废", errChunkAbandoned, false, false, ""},
		{"流已终止", errChunkAborted, false, false, ""},
		{"包装后的作废", fmt.Errorf("读取失败: %w", errChunkAbandoned), false, false, ""},
		{"对账前缀读失败", io.ErrUnexpectedEOF, true, true, chunkSourceReasonReadFailure},
		{"nil", nil, false, false, ""},
	}
	for _, c := range cases {
		kind, fault := guardErrorVerdict(c.err)
		if fault != c.sourceFault {
			t.Fatalf("%s: sourceFault=%v want %v", c.name, fault, c.sourceFault)
		}
		if fault && (kind.reason != c.reason || kind.window != c.window) {
			t.Fatalf("%s: kind=%+v want reason=%s window=%v", c.name, kind, c.reason, c.window)
		}
	}
}

// TestFeedGuardPrefixAbandonedNotSourceBad 复现实测误判：任务被并发作废时，feedGuardPrefix
// 必须返回 errChunkAbandoned（与源无关），调用方只 requeue/退出——绝不判源坏、绝不计窗口。
func TestFeedGuardPrefixAbandonedNotSourceBad(t *testing.T) {
	run, _ := newMultiSourceTestRun(t, multiSourceURLs(2), 2, 4, false)
	backup := run.sources[1]
	data := blobPattern(chunkGuardBytes)
	task := run.tasks[1]
	task.guard = append([]byte(nil), data...)
	stream := &chunkStream{first: append([]byte(nil), data...)}

	// 基线：字节完全一致 → 对账通过
	if err := run.feedGuardPrefix(task, stream, task.guard); err != nil {
		t.Fatalf("对齐且内容一致时对账应通过，得到 %v", err)
	}

	// 任务被并发作废（回退胜者单流）：即使字节完全一致也必须返回 errChunkAbandoned
	task2 := &chunkTask{index: 2, start: 0, end: int64(chunkGuardBytes) - 1, state: chunkTaskRunning, abandoned: true}
	task2.guard = append([]byte(nil), data...)
	stream2 := &chunkStream{first: append([]byte(nil), data...)}
	err := run.feedGuardPrefix(task2, stream2, task2.guard)
	if !errors.Is(err, errChunkAbandoned) {
		t.Fatalf("已作废的分片对账应返回 errChunkAbandoned，得到 %v", err)
	}
	if kind, fault := guardErrorVerdict(err); fault {
		t.Fatalf("作废绝不能被判成源坏，得到 kind=%+v", kind)
	}
	run.mu.Lock()
	removed, windowFailures := backup.removed, run.windowFailures
	run.mu.Unlock()
	if removed {
		t.Fatal("任务作废不得剔除源（实测 kspeeder 就是这样被误判 guard_mismatch）")
	}
	if windowFailures != 0 {
		t.Fatalf("任务作废不得计入窗口失败，得到 %d", windowFailures)
	}

	// 本流已终止：返回 errChunkAborted（同属与源无关）
	run.mu.Lock()
	run.aborted = true
	run.mu.Unlock()
	task3 := &chunkTask{index: 3, start: 0, end: int64(chunkGuardBytes) - 1, state: chunkTaskRunning}
	task3.guard = append([]byte(nil), data...)
	if err := run.feedGuardPrefix(task3, &chunkStream{first: append([]byte(nil), data...)}, task3.guard); !errors.Is(err, errChunkAborted) {
		t.Fatalf("已终止的流对账应返回 errChunkAborted，得到 %v", err)
	}
}

// TestFeedGuardPrefixComparesFromShardStart 锁定「对账必须从该片起点开始读」的对齐前提：
// guard 取的是 [task.start, task.start+64KB)，因此流的首字节必须正好是片起点；错位一个
// 字节就必须判不一致（否则「拿不同偏移的字节乱比」会变成新的误判来源）。
func TestFeedGuardPrefixComparesFromShardStart(t *testing.T) {
	run, _ := newMultiSourceTestRun(t, multiSourceURLs(2), 2, 4, false)
	data := blobPattern(chunkGuardBytes + 8)
	const shardStart = int64(4096)
	task := &chunkTask{index: 1, start: shardStart, end: shardStart + int64(chunkGuardBytes) - 1, state: chunkTaskRunning}
	task.guard = append([]byte(nil), data[:chunkGuardBytes]...)

	// 对齐：流从片起点开始 → 一致，且这 64KB 被写入分片缓冲
	stream := &chunkStream{first: append([]byte(nil), data[:chunkGuardBytes]...)}
	if err := run.feedGuardPrefix(task, stream, task.guard); err != nil {
		t.Fatalf("从片起点开始时对账应通过，得到 %v", err)
	}
	if got := run.taskReceived(task); got != int64(chunkGuardBytes) {
		t.Fatalf("对账通过后应写入 %d 字节前缀，得到 %d", chunkGuardBytes, got)
	}

	// 错位一个字节（不是从片起点读）→ 必须判不一致
	task2 := &chunkTask{index: 2, start: shardStart, end: shardStart + int64(chunkGuardBytes) - 1, state: chunkTaskRunning}
	task2.guard = append([]byte(nil), data[:chunkGuardBytes]...)
	stream2 := &chunkStream{first: append([]byte(nil), data[1:1+chunkGuardBytes]...)}
	err := run.feedGuardPrefix(task2, stream2, task2.guard)
	if !errors.Is(err, errChunkGuardMismatch) {
		t.Fatalf("错位（非片起点）必须判 errChunkGuardMismatch，得到 %v", err)
	}
	if _, fault := guardErrorVerdict(err); !fault {
		t.Fatal("确认的内容不一致必须判源坏")
	}
}

// //////////////////  3. 源池预探测  //////////////////////////////////////////////////////////

// probeUpstream 预探测测试用的假上游：按 mode 决定对 Range 请求的响应。
type probeUpstream struct {
	mode    string // ok / ignore_range / forbidden / html
	data    []byte
	hits    atomic.Int64
	rangeOK atomic.Int64
	lastRng atomic.Value // string
}

func (u *probeUpstream) start(t *testing.T) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		u.hits.Add(1)
		rng := r.Header.Get("Range")
		if rng != "" {
			u.rangeOK.Add(1)
			u.lastRng.Store(rng)
		}
		switch u.mode {
		case "forbidden":
			w.WriteHeader(http.StatusForbidden)
			return
		case "html":
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("<html><body>blocked</body></html>"))
			return
		}
		if rng == "" {
			w.Header().Set("Content-Length", strconv.Itoa(len(u.data)))
			w.Header().Set("Accept-Ranges", "bytes")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(u.data)
			return
		}
		if u.mode == "ignore_range" {
			w.Header().Set("Content-Length", strconv.Itoa(len(u.data)))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(u.data)
			return
		}
		start, end := parseBytesRange(rng, len(u.data))
		if start < 0 || end < start {
			http.Error(w, "bad range", http.StatusRequestedRangeNotSatisfiable)
			return
		}
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(u.data)))
		w.Header().Set("Content-Length", strconv.Itoa(end-start+1))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(u.data[start : end+1])
	}))
	t.Cleanup(srv.Close)
	return srv
}

// TestChunkProbeSourceClassification 预探测的分类必须与剔除 reason 枚举一致：
// 206 → 可用；200（忽略 Range）→ range_unsupported；403 → bad_content_range；
// HTML 反爬页 → html_page；连不上（端口不可达）→ connect_failure。
func TestChunkProbeSourceClassification(t *testing.T) {
	data := blobPattern(1 << 20)
	cases := []struct {
		mode       string
		ok         bool
		wantReason string
	}{
		{"ok", true, ""},
		{"ignore_range", false, chunkSourceReasonRangeUnsupported},
		{"forbidden", false, chunkSourceReasonBadRange},
		{"html", false, chunkSourceReasonHTMLPage},
	}
	for _, c := range cases {
		t.Run(c.mode, func(t *testing.T) {
			up := &probeUpstream{mode: c.mode, data: data}
			srv := up.start(t)
			run, _ := newMultiSourceTestRunTotal(t,
				[]string{srv.URL + "/x", srv.URL + "/y"}, 2, 4, false, int64(len(data)))
			out := run.probeSource(context.Background(), run.sources[1])
			if out.ok != c.ok {
				t.Fatalf("ok=%v want %v（err=%v）", out.ok, c.ok, out.err)
			}
			if !c.ok && out.reason != c.wantReason {
				t.Fatalf("reason=%s want %s", out.reason, c.wantReason)
			}
			if c.ok {
				if got := up.rangeOK.Load(); got != 1 {
					t.Fatalf("可用源应只收到 1 条 Range 预探测请求，得到 %d", got)
				}
				rng, _ := up.lastRng.Load().(string)
				// 预探测只取 64KB：区间终点 = 起点 + 64KB - 1
				if !strings.HasSuffix(rng, fmt.Sprintf("-%d", chunkGuardBytes-1)) {
					t.Fatalf("预探测区间应恰好 64KB，得到 %q", rng)
				}
			}
		})
	}
	t.Run("connect_failure", func(t *testing.T) {
		run, _ := newMultiSourceTestRunTotal(t,
			[]string{"https://mirror-0.example.com/x", "http://127.0.0.1:1/x"}, 2, 4, false, 1<<20)
		out := run.probeSource(context.Background(), run.sources[1])
		if out.ok || out.reason != chunkSourceReasonConnectFailure {
			t.Fatalf("端口不可达应判 connect_failure，得到 ok=%v reason=%s err=%v", out.ok, out.reason, out.err)
		}
	})
}

// TestChunkPreprobeScreensBadSources 端到端：commit 后预探测并行筛掉坏源（403 / 忽略 Range /
// HTML 反爬），坏源只收到「预探测那一条」请求，分片字节全部来自好源，客户端内容完整一致，
// 且全程不出现自适应失败回退（windowFailures=0 → 没有 failure_backoff 决策）。
func TestChunkPreprobeScreensBadSources(t *testing.T) {
	data := blobPattern(12 << 20)
	winnerU := &shardUpstream{data: data, delay: 2 * time.Millisecond}
	goodU := &shardUpstream{data: data, delay: 2 * time.Millisecond}
	badRange := &probeUpstream{mode: "ignore_range", data: data}
	badHTML := &probeUpstream{mode: "html", data: data}
	winner := winnerU.start(t)
	good := goodU.start(t)
	badRangeSrv := badRange.start(t)
	badHTMLSrv := badHTML.start(t)

	var logBuf bytes.Buffer
	s := newSlowTestServer(t, &logBuf)
	eff := multiSourceEff(func(o *config.Options) {
		o.ChunkedDownloadAdaptive = true
		o.ChunkedDownloadConcurrency = 4
		o.ChunkedDownloadMaxConcurrency = 8
	})
	eff.URLRedirect = []config.URLRedirectItem{
		{Template: winner.URL + "/$1"},
		{Template: good.URL + "/$1"},
		{Template: badRangeSrv.URL + "/$1"},
		{Template: badHTMLSrv.URL + "/$1"},
	}
	rec, _, _, err := runStreamFetch(t, s, eff, slowPath, "", func(ent *cache.Entry) {})
	if err != nil {
		t.Fatalf("坏源应被预探测筛掉后完整交付，得到错误: %v\n日志:\n%s", err, logBuf.String())
	}
	if !bytes.Equal(rec.Body.Bytes(), data) {
		t.Fatalf("客户端内容必须完整一致（got %d, want %d）", rec.Body.Len(), len(data))
	}
	log := logBuf.String()
	if !strings.Contains(log, "多源分片预探测剔除不可用源") {
		t.Fatalf("应记录预探测剔除日志:\n%s", log)
	}
	for _, want := range []string{
		"reason=" + chunkSourceReasonRangeUnsupported,
		"reason=" + chunkSourceReasonHTMLPage,
	} {
		if !strings.Contains(log, want) {
			t.Errorf("预探测剔除日志应包含 %s:\n%s", want, log)
		}
	}
	if strings.Contains(log, "reason=failure_backoff") {
		t.Errorf("源能力问题不得触发自适应失败回退:\n%s", log)
	}
	// 坏源只应收到「预探测的那一条 Range」请求：绝不进源池承担分片
	if got := badRange.rangeOK.Load(); got != 1 {
		t.Errorf("忽略 Range 的坏源应只收到 1 条预探测 Range 请求（实际 %d）", got)
	}
	if got := badHTML.rangeOK.Load(); got != 1 {
		t.Errorf("HTML 反爬坏源应只收到 1 条预探测 Range 请求（实际 %d）", got)
	}
}

// TestChunkPreprobeDisabledInWinnerMode 预探测只服务多源分片：winner 模式（现行为）绝不多发
// 任何探测请求，保证默认行为与旧版一致。
func TestChunkPreprobeDisabledInWinnerMode(t *testing.T) {
	var logBuf bytes.Buffer
	s := newSlowTestServer(t, &logBuf)
	eff := chunkEff(func(o *config.Options) {
		o.ChunkedDownloadSources = config.ChunkedDownloadSourcesWinner
	})
	run := newChunkDownloadRun(s, httptest.NewRequest(http.MethodGet, "http://example.com/x", nil),
		candidate{url: "https://mirror-0.example.com/x"},
		[]candidate{{url: "https://mirror-0.example.com/x"}, {url: "https://mirror-1.example.com/x"}},
		eff, dockerLogInfo{}, dockerLogSourceClient, "x", nil, 0, 12<<20-1, 12<<20, 2, 4, false)
	stop := run.startSourcePreprobe()
	stop()
	if strings.Contains(logBuf.String(), "预探测") {
		t.Fatalf("winner 模式不应启动预探测:\n%s", logBuf.String())
	}
	run.mu.Lock()
	n := 0
	for _, src := range run.pool.sources {
		if src.probing {
			n++
		}
	}
	run.mu.Unlock()
	if n != 0 {
		t.Fatalf("winner 模式下不应有源被探测标记，得到 %d", n)
	}
}
