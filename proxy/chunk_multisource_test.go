package proxy

// chunk_multisource_test.go —— 多源分片（chunked-download-sources: multi）的单测与端到端：
//   - 分片计划：首片 + 常规片、每片 [3MB,100MB]、尾巴并片、自动档/显式钳制；
//   - 源池：round-robin 分配、单源在飞上限、已剔除源跳过、容量 = 源数 × per-source；
//   - 并发上限：初始/最大路数被「可用源数 × 单源上限」收窄，源剔除后自动收敛；
//   - Range 探测：胜者未声明 Accept-Ranges 但 Range 回 206 可用；某源 Range 回 200 被
//     剔除并换源；guard 不一致的源被剔除、分片换源重拉；
//   - 所有源都不支持 Range/全部失败 → 回退胜者单流（已有用例另测）。
//
// 全部基于 httptest 内存上游（无外网），数据一致性以逐字节比较为准。

import (
	"bytes"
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

// //////////////////  分片计划  ////////////////////////////////////////////////////////////////

// TestPlanChunkTasks 验证「首片 + 常规片」计划：首尾相接、铺满、每片 [3MB,100MB]；
// 尾巴不足 3MB 时并进前一片；超过 100MB 的对象按常规片切。
func TestPlanChunkTasks(t *testing.T) {
	const mb = int64(1 << 20)
	check := func(t *testing.T, ranges []chunkRange, start, end, min, max int64) {
		t.Helper()
		if len(ranges) == 0 {
			t.Fatalf("分片计划为空")
		}
		if ranges[0].start != start || ranges[len(ranges)-1].end != end {
			t.Fatalf("分片未覆盖 [%d,%d]: %v", start, end, ranges)
		}
		for i, rg := range ranges {
			size := rg.end - rg.start + 1
			if size < min || size > max {
				t.Fatalf("第 %d 片大小 %d 越界 [%d,%d]（全部: %v）", i, size, min, max, ranges)
			}
			if i > 0 && rg.start != ranges[i-1].end+1 {
				t.Fatalf("第 %d 片起点 %d ≠ 上一片终点+1 %d（空洞/重叠）", i, rg.start, ranges[i-1].end+1)
			}
		}
	}
	t.Run("12MB 首片3+常规3", func(t *testing.T) {
		ranges := planChunkTasks(0, 12*mb-1, 3*mb, 3*mb)
		check(t, ranges, 0, 12*mb-1, 3*mb, 100*mb)
		if len(ranges) != 4 {
			t.Fatalf("12MB/3MB 应切 4 片，得到 %d: %v", len(ranges), ranges)
		}
	})
	t.Run("5MB 尾巴并进首片", func(t *testing.T) {
		ranges := planChunkTasks(0, 5*mb-1, 3*mb, 3*mb)
		check(t, ranges, 0, 5*mb-1, 3*mb, 100*mb)
		if len(ranges) != 1 {
			t.Fatalf("首片 3MB + 2MB 尾巴应并成 1 片，得到 %v", ranges)
		}
	})
	t.Run("100.5MB 尾巴让出3MB", func(t *testing.T) {
		total := int64(100*mb + 512*1024)
		ranges := planChunkTasks(0, total-1, 3*mb, 100*mb)
		check(t, ranges, 0, total-1, 3*mb, 100*mb)
	})
	t.Run("250MB 常规100MB", func(t *testing.T) {
		total := int64(250 * mb)
		ranges := planChunkTasks(0, total-1, 3*mb, 100*mb)
		check(t, ranges, 0, total-1, 3*mb, 100*mb)
	})
	t.Run("小于3MB不分片", func(t *testing.T) {
		total := int64(2 * mb)
		ranges := planChunkTasks(0, total-1, 3*mb, 3*mb)
		if len(ranges) != 1 || ranges[0].start != 0 || ranges[0].end != total-1 {
			t.Fatalf("小于 3MB 应单任务覆盖全区间，得到 %v", ranges)
		}
	})
	t.Run("配置低于下限被钳制", func(t *testing.T) {
		// first/shard 均配 1MB：内部钳到 3MB，再按计划切片
		ranges := planChunkTasks(0, 10*mb-1, 1*mb, 1*mb)
		check(t, ranges, 0, 10*mb-1, 3*mb, 100*mb)
	})
}

// //////////////////  源池  ////////////////////////////////////////////////////////////////////

// TestChunkSourcePoolRoundRobinCap 验证 round-robin 分配、单源在飞上限、已剔除源跳过。
func TestChunkSourcePoolRoundRobinCap(t *testing.T) {
	sources := []*chunkSource{
		{cand: candidate{url: "https://a.example/x"}},
		{cand: candidate{url: "https://b.example/x"}},
		{cand: candidate{url: "https://c.example/x"}},
	}
	p := newChunkSourcePool(sources, 1, 1, false, 0, false)
	got := make([]int, 0, 3)
	for i := 0; i < 3; i++ {
		s := p.pickLocked()
		if s == nil {
			t.Fatalf("第 %d 次应能选到源", i)
		}
		idx := -1
		for j, cand := range sources {
			if cand == s {
				idx = j
			}
		}
		got = append(got, idx)
		s.active++
	}
	if got[0] == got[1] || got[1] == got[2] || got[0] == got[2] {
		t.Fatalf("per-source=1 时 3 次选择应落在不同源，得到 %v", got)
	}
	if s := p.pickLocked(); s != nil {
		t.Fatalf("三个源都达到在飞上限时应选不到源，却拿到 %s", s.cand.url)
	}
	// 释放一个槽位后应能继续选到它
	sources[got[0]].active--
	if s := p.pickLocked(); s != sources[got[0]] {
		t.Fatalf("释放槽位后应重新选到该源，得到 %v", s)
	}
	// 剔除一个源：永远跳过
	sources[1].removed = true
	sources[got[1]].active = 0
	for i := 0; i < 10; i++ {
		if s := p.pickLocked(); s == sources[1] {
			t.Fatal("已剔除的源不应再被选中")
		}
	}
}

// TestChunkMultiSourceLaneCapacity 验证多源模式的初始/最大路数 =
// min(配置值, 可用源数 × per-source)，且源被剔除后路数自动收敛。
func TestChunkMultiSourceLaneCapacity(t *testing.T) {
	var logBuf bytes.Buffer
	s := newSlowTestServer(t, &logBuf)
	winner := candidate{url: "https://a.example/x"}
	other := candidate{url: "https://b.example/x"}
	eff := config.Options{
		Rule:                          "multi-cap-test",
		ChunkedDownloadEnabled:        true,
		ChunkedDownloadSources:        config.ChunkedDownloadSourcesMulti,
		ChunkedDownloadPerSource:      1,
		ChunkedDownloadConcurrency:    8,
		ChunkedDownloadMaxConcurrency: 40,
		ChunkedDownloadShardSize:      3 << 20,
		ChunkedDownloadFirstShardSize: 3 << 20,
		ChunkedDownloadAdaptive:       true,
	}
	run := newChunkDownloadRun(s, httptest.NewRequest(http.MethodGet, "http://example.com/x", nil),
		winner, []candidate{winner, other}, eff, dockerLogInfo{}, dockerLogSourceClient,
		"x", nil, 0, 12<<20-1, 12<<20, 8, 40, true)
	if run.sourcesMode != config.ChunkedDownloadSourcesMulti {
		t.Fatalf("sourcesMode = %q, want multi", run.sourcesMode)
	}
	// P0-4：快层单源上限默认 4 → 2 源容量 = 8，初始/上限都被钳到容量 8（配置初始 8）
	if run.desired != 8 {
		t.Fatalf("2 源 × 快层单源 4 的初始路数应为 min(8, 8) = 8，得到 %d", run.desired)
	}
	if run.adaptive == nil || run.adaptive.maxLanes != 8 {
		t.Fatalf("最大路数应被容量 8 收窄，得到 %+v", run.adaptive)
	}
	if got := len(run.tasks); got != 4 {
		t.Fatalf("12MB/3MB 应有 4 个分片任务，得到 %d", got)
	}
	// 剔除一个源：快层容量降为 1 × 4 = 4，路数应立刻收敛到 4（markSourceBadLocked 内
	// 就已钳制，不必等 ensureLanes；ensureLanes 只是再确认一次）
	run.markSourceBad(run.sources[1], chunkFailureRead, nil)
	run.ensureLanes()
	run.mu.Lock()
	desired, lanes := run.desired, run.adaptive.lanes
	run.mu.Unlock()
	if desired != 4 || lanes != 4 {
		t.Fatalf("剔除一个源后路数应收敛到 4（1 源 × 快层 4），得到 desired=%d lanes=%d", desired, lanes)
	}
}

// //////////////////  多源分片端到端  //////////////////////////////////////////////////////////

// shardUpstream 多源分片测试用的假上游：
//   - 无 Range：200 全量（可隐藏 Accept-Ranges，模拟「不声明但实际支持」的镜像站）；
//   - 有 Range：默认 206 精确 Content-Range；ignoreRange=true 时回 200 全量；
//     corrupt=true 时把该区间前 1KB 字节翻转（guard 对账必须发现）。
//
// 同时统计请求数、Range 请求、单源最大并发。
type shardUpstream struct {
	data             []byte
	hideAcceptRanges bool
	ignoreRange      bool
	corrupt          bool
	delay            time.Duration
	hits             atomic.Int64
	active           atomic.Int64
	maxActive        atomic.Int64
	ranges           rangeRecorder
}

func (u *shardUpstream) start(t *testing.T) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		u.hits.Add(1)
		cur := u.active.Add(1)
		for {
			old := u.maxActive.Load()
			if cur <= old || u.maxActive.CompareAndSwap(old, cur) {
				break
			}
		}
		defer u.active.Add(-1)
		rng := r.Header.Get("Range")
		if rng == "" {
			w.Header().Set("Content-Length", strconv.Itoa(len(u.data)))
			if !u.hideAcceptRanges {
				w.Header().Set("Accept-Ranges", "bytes")
			}
			w.WriteHeader(http.StatusOK)
			writeShardSlow(w, r, u.data, u.delay)
			return
		}
		u.ranges.add(rng)
		if u.ignoreRange {
			w.Header().Set("Content-Length", strconv.Itoa(len(u.data)))
			w.WriteHeader(http.StatusOK)
			writeShardSlow(w, r, u.data, u.delay)
			return
		}
		start, end := parseBytesRange(rng, len(u.data))
		if start < 0 || end < start {
			http.Error(w, "bad range", http.StatusRequestedRangeNotSatisfiable)
			return
		}
		body := append([]byte(nil), u.data[start:end+1]...)
		if u.corrupt {
			n := len(body)
			if n > 1024 {
				n = 1024
			}
			for i := 0; i < n; i++ {
				body[i] ^= 0xff
			}
		}
		w.Header().Set("Content-Range", "bytes "+strconv.Itoa(start)+"-"+strconv.Itoa(end)+"/"+strconv.Itoa(len(u.data)))
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		w.WriteHeader(http.StatusPartialContent)
		writeShardSlow(w, r, body, u.delay)
	}))
	t.Cleanup(srv.Close)
	return srv
}

// writeShardSlow 按 delay 分块写（delay<=0 时一次写完），并尊重客户端取消。
func writeShardSlow(w http.ResponseWriter, r *http.Request, data []byte, delay time.Duration) {
	if delay <= 0 {
		_, _ = w.Write(data)
		return
	}
	const chunk = 64 << 10
	for off := 0; off < len(data); off += chunk {
		if r.Context().Err() != nil {
			return
		}
		end := off + chunk
		if end > len(data) {
			end = len(data)
		}
		if _, err := w.Write(data[off:end]); err != nil {
			return
		}
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		time.Sleep(delay)
	}
}

// multiSourceEff 组装多源分片的生效配置：2 源 × per-source 1、初始/最大 4、3MB 分片。
func multiSourceEff(mutate func(o *config.Options)) config.Options {
	eff := chunkEff(func(o *config.Options) {
		o.ChunkedDownloadSources = config.ChunkedDownloadSourcesMulti
		o.ChunkedDownloadPerSource = 1
		o.ChunkedDownloadFastPerSource = 1 // 端到端用例按旧口径断言单源在飞 ≤1
		o.ChunkedDownloadConcurrency = 4
		o.ChunkedDownloadMaxConcurrency = 4
		o.ChunkedDownloadShardSize = 3 << 20
		o.ChunkedDownloadFirstShardSize = 3 << 20
		o.ChunkedDownloadAdaptive = false
	})
	if mutate != nil {
		mutate(&eff)
	}
	return eff
}

// TestChunkMultiSourceSharding 两个健康源：分片真的落到不同源、单源并发不超过 per-source、
// 客户端拿到与原始数据逐字节一致的完整内容。
func TestChunkMultiSourceSharding(t *testing.T) {
	data := blobPattern(12 << 20)
	winnerU := &shardUpstream{data: data, delay: 2 * time.Millisecond}
	otherU := &shardUpstream{data: data, delay: 2 * time.Millisecond}
	winner := winnerU.start(t)
	other := otherU.start(t)

	var logBuf bytes.Buffer
	s := newSlowTestServer(t, &logBuf)
	eff := multiSourceEff(nil)
	eff.URLRedirect = []config.URLRedirectItem{
		{Template: winner.URL + "/$1"},
		{Template: other.URL + "/$1"},
	}
	rec, _, _, err := runStreamFetch(t, s, eff, slowPath, "", func(ent *cache.Entry) {})
	if err != nil {
		t.Fatalf("多源分片应完整返回: %v", err)
	}
	if !bytes.Equal(rec.Body.Bytes(), data) {
		t.Fatalf("客户端应收到完整且逐字节一致的内容（got %d, want %d）", rec.Body.Len(), len(data))
	}
	if len(winnerU.ranges.all()) == 0 {
		t.Error("胜者源应承担至少一个 Range 分片")
	}
	if len(otherU.ranges.all()) == 0 {
		t.Error("第二个源应承担至少一个 Range 分片（多源分配未生效）")
	}
	if got := otherU.maxActive.Load(); got > 1 {
		t.Errorf("per-source=1 时第二源在飞并发 = %d，不能超过 1", got)
	}
	log := logBuf.String()
	if !strings.Contains(log, "多源分片源池已构建") || !strings.Contains(log, "mode=multi") {
		t.Errorf("应记录多源源池与 mode=multi:\n%s", log)
	}
}

// TestChunkMultiSourceRangeProbe 胜者未声明 Accept-Ranges（但 Range 实际回 206）：
// chunked-download-range-probe 开启时仍能进入分片模式并完成。
func TestChunkMultiSourceRangeProbe(t *testing.T) {
	data := blobPattern(12 << 20)
	winnerU := &shardUpstream{data: data, hideAcceptRanges: true, delay: 2 * time.Millisecond}
	otherU := &shardUpstream{data: data, hideAcceptRanges: true, delay: 2 * time.Millisecond}
	winner := winnerU.start(t)
	other := otherU.start(t)

	var logBuf bytes.Buffer
	s := newSlowTestServer(t, &logBuf)
	eff := multiSourceEff(func(o *config.Options) { o.ChunkedDownloadRangeProbe = true })
	eff.URLRedirect = []config.URLRedirectItem{
		{Template: winner.URL + "/$1"},
		{Template: other.URL + "/$1"},
	}
	rec, _, _, err := runStreamFetch(t, s, eff, slowPath, "", nil)
	if err != nil {
		t.Fatalf("Range 探测开启时应完成: %v", err)
	}
	if !bytes.Equal(rec.Body.Bytes(), data) {
		t.Fatalf("客户端应收到完整内容（got %d, want %d）", rec.Body.Len(), len(data))
	}
	if len(winnerU.ranges.all()) == 0 {
		t.Error("胜者源应至少收到一条 Range 请求（探测/分片）")
	}
	if !strings.Contains(logBuf.String(), "range_probe=true") {
		t.Errorf("日志应说明本次走 Range 探测:\n%s", logBuf.String())
	}
}

// TestChunkMultiSourceRangeUnsupportedSwitch 某源对 Range 回 200：只剔除该源并把分片
// 换给其它源，整体仍完整交付（不因一个源不支持 Range 而整体回退失败）。
func TestChunkMultiSourceRangeUnsupportedSwitch(t *testing.T) {
	data := blobPattern(12 << 20)
	winnerU := &shardUpstream{data: data, hideAcceptRanges: true, delay: 2 * time.Millisecond}
	badU := &shardUpstream{data: data, hideAcceptRanges: true, ignoreRange: true}
	winner := winnerU.start(t)
	bad := badU.start(t)

	var logBuf bytes.Buffer
	s := newSlowTestServer(t, &logBuf)
	eff := multiSourceEff(func(o *config.Options) { o.ChunkedDownloadRangeProbe = true })
	eff.URLRedirect = []config.URLRedirectItem{
		{Template: winner.URL + "/$1"},
		{Template: bad.URL + "/$1"},
	}
	rec, _, _, err := runStreamFetch(t, s, eff, slowPath, "", nil)
	if err != nil {
		t.Fatalf("单源不支持 Range 时应换源完成: %v", err)
	}
	if !bytes.Equal(rec.Body.Bytes(), data) {
		t.Fatalf("客户端应收到完整内容（got %d, want %d）", rec.Body.Len(), len(data))
	}
	log := logBuf.String()
	if !strings.Contains(log, "reason=range_unsupported") {
		t.Errorf("应记录被剔除源的 reason=range_unsupported:\n%s", log)
	}
	// 可能由「源池预探测」抢先把该源筛掉（chunkprobe.go），也可能是分片 lane 撞上后剔除；
	// 两种路径都必须留下「剔除」日志（文案分别是「预探测剔除不可用源」「剔除一个源」）。
	if !strings.Contains(log, "剔除") {
		t.Errorf("应记录源被剔除:\n%s", log)
	}
}

// TestChunkMultiSourceGuardMismatch 非胜者源内容与胜者不一致：guard 前 64KB 对账不一致 →
// 该源被剔除、分片换源重拉，客户端拿到的仍是胜者内容（坏字节绝不进流/缓存）。
func TestChunkMultiSourceGuardMismatch(t *testing.T) {
	data := blobPattern(12 << 20)
	winnerU := &shardUpstream{data: data, delay: 2 * time.Millisecond}
	badU := &shardUpstream{data: data, corrupt: true, delay: 2 * time.Millisecond}
	winner := winnerU.start(t)
	bad := badU.start(t)

	var logBuf bytes.Buffer
	s := newSlowTestServer(t, &logBuf)
	eff := multiSourceEff(nil)
	eff.URLRedirect = []config.URLRedirectItem{
		{Template: winner.URL + "/$1"},
		{Template: bad.URL + "/$1"},
	}
	if len(badU.ranges.all()) != 0 {
		t.Fatal("测试前不应有请求")
	}
	rec, _, _, err := runStreamFetch(t, s, eff, slowPath, "", nil)
	if err != nil {
		t.Fatalf("guard 不一致应换源完成: %v", err)
	}
	if !bytes.Equal(rec.Body.Bytes(), data) {
		t.Fatalf("坏源字节绝不能进入客户端流（got %d, want %d）", rec.Body.Len(), len(data))
	}
	log := logBuf.String()
	if !strings.Contains(log, "跨源对账不一致") || !strings.Contains(log, "reason=guard_mismatch") {
		t.Errorf("应记录 guard 对账失败并剔除该源:\n%s", log)
	}
	if len(badU.ranges.all()) == 0 {
		t.Error("坏源应至少收到一条 Range 请求（对账发生在真实拉取时）")
	}
}

// TestChunkMultiSourceGuardUnavailable 胜者本身不支持 Range：guard 取不到 → 只 Warn 一次并
// 跳过跨源对账，由支持 Range 的另一源把分片拉完（降级不阻断）。
func TestChunkMultiSourceGuardUnavailable(t *testing.T) {
	data := blobPattern(12 << 20)
	winnerU := &shardUpstream{data: data, hideAcceptRanges: true, ignoreRange: true, delay: 2 * time.Millisecond}
	otherU := &shardUpstream{data: data, hideAcceptRanges: true, delay: 2 * time.Millisecond}
	winner := winnerU.start(t)
	other := otherU.start(t)

	var logBuf bytes.Buffer
	s := newSlowTestServer(t, &logBuf)
	eff := multiSourceEff(func(o *config.Options) { o.ChunkedDownloadRangeProbe = true })
	eff.URLRedirect = []config.URLRedirectItem{
		{Template: winner.URL + "/$1"},
		{Template: other.URL + "/$1"},
	}
	rec, _, _, err := runStreamFetch(t, s, eff, slowPath, "", nil)
	if err != nil {
		t.Fatalf("胜者无 Range 时应由其它源完成: %v\n日志:\n%s", err, logBuf.String())
	}
	if !bytes.Equal(rec.Body.Bytes(), data) {
		t.Fatalf("客户端应收到完整内容（got %d, want %d）", rec.Body.Len(), len(data))
	}
	if !strings.Contains(logBuf.String(), "跳过跨源对账") {
		t.Errorf("guard 不可用时应 Warn 跳过对账:\n%s", logBuf.String())
	}
}

// TestResolveChunkedDownloadRangeProbeGate 门控矩阵：胜者未声明 Accept-Ranges 时，
// range-probe 开=进入（rangeProbe=true），关=reason=no_range。
func TestResolveChunkedDownloadRangeProbeGate(t *testing.T) {
	total := int64(128 << 20)
	res := &probeResult{status: http.StatusOK, url: "https://mirror.example.com/file",
		header: http.Header{"Content-Length": []string{strconv.FormatInt(total, 10)}}}
	base := config.Options{
		ChunkedDownloadEnabled:        true,
		ChunkedDownloadMinSize:        64 << 20,
		ChunkedDownloadConcurrency:    4,
		ChunkedDownloadMaxConcurrency: 8,
	}
	r := httptest.NewRequest(http.MethodGet, "http://example.com/file", nil)

	off := base
	off.ChunkedDownloadRangeProbe = false
	g := resolveChunkedDownload(r, res, off, 0, total, 0, true)
	if g.enabled || g.reason != blobAddReasonNoRange {
		t.Fatalf("range-probe 关闭时应 reason=no_range，得到 enabled=%v reason=%s", g.enabled, g.reason)
	}
	on := base
	on.ChunkedDownloadRangeProbe = true
	g = resolveChunkedDownload(r, res, on, 0, total, 0, true)
	if !g.enabled || !g.rangeProbe {
		t.Fatalf("range-probe 开启时应进入分片并标记 rangeProbe，得到 enabled=%v probe=%v reason=%s",
			g.enabled, g.rangeProbe, g.reason)
	}
	// 小于 3MB 的对象即使门槛为 0 也不分片
	small := &probeResult{status: http.StatusOK, url: "https://mirror.example.com/x",
		header: http.Header{"Content-Length": []string{strconv.Itoa(2 << 20)}, "Accept-Ranges": []string{"bytes"}}}
	o := on
	o.ChunkedDownloadMinSize = 0
	g = resolveChunkedDownload(r, small, o, 0, 2<<20, 0, true)
	if g.enabled || g.reason != chunkReasonShardTooSmall {
		t.Fatalf("小于 3MB 应 reason=chunked_shard_too_small，得到 enabled=%v reason=%s", g.enabled, g.reason)
	}
}
