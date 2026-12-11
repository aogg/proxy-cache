package proxy

// chunk_test.go —— 真分片下载（chunkfetch.go / chunkmerge.go，P2-1 + P2-2）的单测：
//   - planChunkRanges：区间切分（整除、尾巴不整除由末片吸收、字节数少于片数、空区间）；
//   - validateChunkRange：206 + Content-Range 起点/终点/总长完全一致的矩阵；
//   - resolveChunkedDownload：启用门槛矩阵（关闭 / 非 GET / 客户端 Range / 总长不可知 /
//     体积低于门槛（min-size 边界）/ 胜者非 200 / 缺 Accept-Ranges / 剩余不足 / 全部满足）；
//   - chunkAdaptive：基线不加路、增益达标继续加、连续两个窗口增益不足冻结、失败/回退一路、
//     下限 2 路、回退后冷却窗口不加路（迟滞）；
//   - chunkDownloadRun.takeBlock：乱序到达仍按绝对偏移严格有序输出、头片未就绪时零字节输出
//     （头阻塞但不断流）、游标越过终点即完成；
//   - 端到端（httptest 假上游，非外网）：分片并发完整交付、上游忽略 Range 立即回退胜者单流
//     且字节不重复不回退、分片重试耗尽按「commit 后失败」终止（已发字节不回退）、客户端
//     断开立即终止全部分片、真分片与慢速升级互斥（分片接管时第二候选零请求）。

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

// intPtr *int 取址助手（测试用）。
func intPtr(v int) *int { return &v }

// //////////////////  分片计划（纯逻辑）  ////////////////////////////////////////////////////

// TestPlanChunkRanges 验证区间切分：各片首尾相接、互不重叠、正好铺满；尾巴由末片吸收；
// 字节数不足片数时收敛片数；空区间返回 nil。
func TestPlanChunkRanges(t *testing.T) {
	tests := []struct {
		name  string
		start int64
		end   int64
		n     int
		want  []chunkRange
	}{
		{name: "整除四片", start: 0, end: 399, n: 4, want: []chunkRange{{0, 99}, {100, 199}, {200, 299}, {300, 399}}},
		{name: "尾巴不整除末片吸收", start: 0, end: 100, n: 4, want: []chunkRange{{0, 24}, {25, 49}, {50, 74}, {75, 100}}},
		{name: "非零起点", start: 1000, end: 1009, n: 3, want: []chunkRange{{1000, 1002}, {1003, 1005}, {1006, 1009}}},
		{name: "单字节区间", start: 7, end: 7, n: 4, want: []chunkRange{{7, 7}}},
		{name: "字节数少于片数按字节数收敛", start: 0, end: 2, n: 8, want: []chunkRange{{0, 0}, {1, 1}, {2, 2}}},
		{name: "n=0 按 1 片处理", start: 0, end: 9, n: 0, want: []chunkRange{{0, 9}}},
		{name: "空区间返回 nil", start: 10, end: 9, n: 4, want: nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := planChunkRanges(tt.start, tt.end, tt.n)
			if len(got) != len(tt.want) {
				t.Fatalf("planChunkRanges(%d,%d,%d) = %d 片, want %d 片: %v",
					tt.start, tt.end, tt.n, len(got), len(tt.want), got)
			}
			for i := range got {
				if got[i] != tt.want[i] {
					t.Fatalf("第 %d 片 = %v, want %v（全部: %v）", i, got[i], tt.want[i], got)
				}
			}
			// 不变量：首尾相接、互不重叠、正好铺满（区间完整性红线）
			for i := 1; i < len(got); i++ {
				if got[i].start != got[i-1].end+1 {
					t.Fatalf("第 %d 片起点 %d ≠ 上一片终点+1 %d（出现空洞或重叠）", i, got[i].start, got[i-1].end+1)
				}
			}
			if len(got) > 0 && (got[0].start != tt.start || got[len(got)-1].end != tt.end) {
				t.Fatalf("分片未覆盖请求区间 [%d,%d]: %v", tt.start, tt.end, got)
			}
		})
	}
}

// TestValidateChunkRange 验证分片响应校验：必须 206 且 Content-Range 起点/终点/总长与
// 请求完全一致（含 Content-Length 与区间长度不符、负 Content-Length 等）。
func TestValidateChunkRange(t *testing.T) {
	hdr := func(kv ...string) http.Header {
		h := http.Header{}
		for i := 0; i+1 < len(kv); i += 2 {
			h.Set(kv[i], kv[i+1])
		}
		return h
	}
	tests := []struct {
		name      string
		status    int
		header    http.Header
		wantStart int64
		wantEnd   int64
		wantTotal int64
		wantErr   bool
	}{
		{name: "完全一致通过", status: 206,
			header:    hdr("Content-Range", "bytes 100-999/5000", "Content-Length", "900"),
			wantStart: 100, wantEnd: 999, wantTotal: 5000},
		{name: "200 忽略 Range 拒绝", status: 200,
			header:    hdr("Content-Length", "5000"),
			wantStart: 100, wantEnd: 999, wantTotal: 5000, wantErr: true},
		{name: "起点不匹配拒绝", status: 206,
			header:    hdr("Content-Range", "bytes 99-999/5000", "Content-Length", "901"),
			wantStart: 100, wantEnd: 999, wantTotal: 5000, wantErr: true},
		{name: "终点被上游缩短拒绝", status: 206,
			header:    hdr("Content-Range", "bytes 100-500/5000", "Content-Length", "401"),
			wantStart: 100, wantEnd: 999, wantTotal: 5000, wantErr: true},
		{name: "总长不一致拒绝", status: 206,
			header:    hdr("Content-Range", "bytes 100-999/5001", "Content-Length", "900"),
			wantStart: 100, wantEnd: 999, wantTotal: 5000, wantErr: true},
		{name: "Content-Length 与区间长度不符拒绝", status: 206,
			header:    hdr("Content-Range", "bytes 100-999/5000", "Content-Length", "899"),
			wantStart: 100, wantEnd: 999, wantTotal: 5000, wantErr: true},
		{name: "缺 Content-Range 拒绝", status: 206,
			header:    hdr("Content-Length", "900"),
			wantStart: 100, wantEnd: 999, wantTotal: 5000, wantErr: true},
		{name: "总长不可知 wantTotal=0 不校验总长", status: 206,
			header:    hdr("Content-Range", "bytes 0-9/123", "Content-Length", "10"),
			wantStart: 0, wantEnd: 9, wantTotal: 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateChunkRange(tt.status, tt.header, tt.wantStart, tt.wantEnd, tt.wantTotal)
			if (err != nil) != tt.wantErr {
				t.Fatalf("validateChunkRange err = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

// TestResolveChunkedDownloadGates 验证真分片下载的启用门槛矩阵：全部满足才启用，
// 任一不满足都退回旧行为并给出明确 reason（小文件/非 Range 是常态）。
func TestResolveChunkedDownloadGates(t *testing.T) {
	newRes := func(status int, h http.Header) *probeResult {
		return &probeResult{status: status, header: h, url: "https://mirror.example.com/file"}
	}
	totalHdr := func(size int64, acceptRanges bool) http.Header {
		h := http.Header{}
		h.Set("Content-Length", strconv.FormatInt(size, 10))
		if acceptRanges {
			h.Set("Accept-Ranges", "bytes")
		}
		return h
	}
	const total = int64(128 << 20)
	full := func(o *config.Options) {
		o.ChunkedDownloadEnabled = true
		o.ChunkedDownloadMinSize = 64 << 20
		o.ChunkedDownloadConcurrency = 4
		o.ChunkedDownloadMaxConcurrency = 8
	}
	tests := []struct {
		name        string
		mutate      func(*config.Options)
		method      string
		rangeHeader string
		res         *probeResult
		knownTotal  int64
		escalatable bool
		alreadySent int64
		wantEnabled bool
		wantReason  string
	}{
		{name: "开关关闭", mutate: func(o *config.Options) { o.ChunkedDownloadEnabled = false },
			res: newRes(200, totalHdr(total, true)), knownTotal: total, escalatable: true,
			wantReason: chunkReasonDisabled},
		{name: "非 GET", mutate: full, method: http.MethodHead,
			res: newRes(200, totalHdr(total, true)), knownTotal: total, escalatable: true,
			wantReason: chunkReasonNotGet},
		{name: "客户端自带 Range", mutate: full, rangeHeader: "bytes=0-",
			res: newRes(200, totalHdr(total, true)), knownTotal: total, escalatable: true,
			wantReason: chunkReasonClientRange},
		{name: "总长不可知", mutate: full,
			res: newRes(200, totalHdr(0, true)), knownTotal: 0, escalatable: false,
			wantReason: blobAddReasonTotalUnknown},
		{name: "min-size 边界（差 1 字节不启用）", mutate: func(o *config.Options) {
			full(o)
			o.ChunkedDownloadMinSize = total // 门槛 = 128MB，对象 128MB-1 差 1 字节
		}, res: newRes(200, totalHdr(total-1, true)), knownTotal: total - 1, escalatable: true,
			wantReason: chunkReasonTooSmall},
		{name: "min-size 边界（刚好等于门槛启用）", mutate: full,
			res: newRes(200, totalHdr(total, true)), knownTotal: total, escalatable: true,
			wantEnabled: true},
		{name: "min-size=0 不设门槛", mutate: func(o *config.Options) {
			full(o)
			o.ChunkedDownloadMinSize = 0
		}, res: newRes(200, totalHdr(4<<20, true)), knownTotal: 4 << 20, escalatable: true,
			wantEnabled: true},
		{name: "胜者非 200", mutate: full,
			res: newRes(206, totalHdr(total, true)), knownTotal: total, escalatable: true,
			wantReason: chunkReasonNoWinnerCandidate},
		{name: "上游未声明支持 Range", mutate: full,
			res: newRes(200, totalHdr(total, false)), knownTotal: total, escalatable: true,
			wantReason: blobAddReasonNoRange},
		{name: "剩余不足 1MB", mutate: full, alreadySent: total - (512 << 10),
			res: newRes(200, totalHdr(total, true)), knownTotal: total, escalatable: true,
			wantReason: chunkReasonRemainingSmall},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			o := config.Options{}
			tt.mutate(&o)
			method := tt.method
			if method == "" {
				method = http.MethodGet
			}
			r := httptest.NewRequest(method, "http://example.com/file", nil)
			if tt.rangeHeader != "" {
				r.Header.Set("Range", tt.rangeHeader)
			}
			g := resolveChunkedDownload(r, tt.res, o, 0, tt.knownTotal, tt.alreadySent, tt.escalatable)
			if g.enabled != tt.wantEnabled {
				t.Fatalf("enabled = %v, want %v（reason=%s）", g.enabled, tt.wantEnabled, g.reason)
			}
			if !tt.wantEnabled && g.reason != tt.wantReason {
				t.Errorf("reason = %q, want %q", g.reason, tt.wantReason)
			}
		})
	}
}

// //////////////////  自适应并发（纯逻辑）  //////////////////////////////////////////////////

// TestChunkAdaptiveAddBackoffFreeze 验证自适应状态机：基线不加路 → 增益达标继续加 →
// 连续两个窗口增益不足冻结（不再加路）→ 失败回退一路并进入冷却（迟滞）→ 下限 2 路。
func TestChunkAdaptiveAddBackoffFreeze(t *testing.T) {
	a := newChunkAdaptive(2, 4, 2*time.Second)
	if a.lanes != 2 {
		t.Fatalf("初始路数 = %d, want 2", a.lanes)
	}
	// 第 1 个窗口：基线，不加路
	dec := a.observe(1<<20, 2*time.Second, 0)
	if dec.reason != "window_baseline" || a.lanes != 2 {
		t.Fatalf("基线窗口应不加路: reason=%s lanes=%d", dec.reason, a.lanes)
	}
	// 第 2 个窗口：加一路（3）
	dec = a.observe(1<<20, 2*time.Second, 0)
	if dec.reason != "add_lane" || a.lanes != 3 {
		t.Fatalf("基线后应加一路: reason=%s lanes=%d", dec.reason, a.lanes)
	}
	// 第 3 个窗口：吞吐翻倍（增益 100%）→ 达标，继续加（4，到上限）
	dec = a.observe(2<<20, 2*time.Second, 0)
	if dec.reason != "gain_ok" || dec.gain < chunkAdaptiveGainThreshold {
		t.Fatalf("增益应达标: reason=%s gain=%.3f", dec.reason, dec.gain)
	}
	dec = a.observe(2<<20, 2*time.Second, 0)
	if dec.reason != "add_lane" || a.lanes != 4 {
		t.Fatalf("增益达标应继续加路到上限 4: reason=%s lanes=%d", dec.reason, a.lanes)
	}
	for i := 0; i < 3; i++ {
		a.observe(2<<20, 2*time.Second, 0)
		if a.lanes != 4 {
			t.Fatalf("到上限后不应再加路: lanes=%d want 4", a.lanes)
		}
	}

	// 另一个控制器：加路后连续两个窗口增益不足 → 冻结
	b := newChunkAdaptive(2, 8, 2*time.Second)
	b.observe(1<<20, 2*time.Second, 0) // 基线
	b.observe(1<<20, 2*time.Second, 0) // 加一路（3）
	b.observe(1<<20, 2*time.Second, 0) // 增益 0% → streak=1
	b.observe(1<<20, 2*time.Second, 0) // 加一路（4），addPending
	b.observe(1<<20, 2*time.Second, 0) // 增益 0% → streak=2 → 冻结
	if !b.frozen {
		t.Fatal("连续两个窗口增益不足应冻结加路")
	}
	before := b.lanes
	for i := 0; i < 3; i++ {
		dec = b.observe(1<<20, 2*time.Second, 0)
		if b.lanes != before || dec.reason != "frozen" {
			t.Fatalf("冻结后不应再加路: reason=%s lanes=%d want %d", dec.reason, b.lanes, before)
		}
	}

	// 失败回退一路 + 冷却（迟滞）：每个失败窗口只减一路，冷却窗口内不加路
	c := newChunkAdaptive(3, 8, 2*time.Second)
	dec = c.observe(1<<20, 2*time.Second, 1)
	if dec.reason != "failure_backoff" || c.lanes != 2 {
		t.Fatalf("失败应回退一路: reason=%s lanes=%d", dec.reason, c.lanes)
	}
	dec = c.observe(1<<20, 2*time.Second, 0)
	if dec.reason != "cooldown" || c.lanes != 2 {
		t.Fatalf("回退后的冷却窗口不应加路: reason=%s lanes=%d", dec.reason, c.lanes)
	}
	dec = c.observe(1<<20, 2*time.Second, 1)
	if dec.reason != "failure_backoff_floor" || c.lanes != 2 {
		t.Fatalf("已在下限时失败不再减路: reason=%s lanes=%d", dec.reason, c.lanes)
	}
}

// //////////////////  有序合并（乱序 / 头阻塞）  ////////////////////////////////////////////

// newMergeTestRun 构造一个不启动任何 lane 的合并运行态（纯内存，无网络）：
// planStart=0、planEnd=end、按 n 片切分，便于直接验证 takeBlock 的有序/头阻塞语义。
func newMergeTestRun(t *testing.T, end int64, n int) (*chunkDownloadRun, *bytes.Buffer) {
	t.Helper()
	var logBuf bytes.Buffer
	s := newSlowTestServer(t, &logBuf)
	eff := config.Options{Rule: "chunk-merge-test", ChunkedDownloadEnabled: true}
	run := newChunkDownloadRun(s, httptest.NewRequest(http.MethodGet, "http://example.com/x", nil),
		candidate{url: "https://mirror.example.com/x"}, nil, eff, dockerLogInfo{}, dockerLogSourceClient,
		"x", nil, 0, end, end+1, n, n, false)
	// 合并语义测试要精确控制「切 n 片」：直接用 planChunkRanges 覆盖分片计划（新的
	// 生产计划按 shard-size 切片，30 字节这种小数据会收敛成 1 片，无法验证乱序/头阻塞）。
	ranges := planChunkRanges(0, end, n)
	tasks := make([]*chunkTask, 0, len(ranges))
	for i, rg := range ranges {
		tasks = append(tasks, &chunkTask{index: i, start: rg.start, end: rg.end, state: chunkTaskRunning})
	}
	run.mu.Lock()
	run.tasks = tasks
	run.assign = len(tasks)
	run.requeued = nil
	run.winnerTask = nil
	run.mu.Unlock()
	return run, &logBuf
}

// fillChunkData 把一段字节一次性写进某片缓冲并置 Done（模拟该片已到齐）。
func fillChunkData(t *testing.T, run *chunkDownloadRun, idx int, data []byte) {
	t.Helper()
	run.mu.Lock()
	err := run.tasks[idx].appendLocked(data)
	if err == nil && run.tasks[idx].received >= run.tasks[idx].length() {
		run.tasks[idx].state = chunkTaskDone
	}
	run.mu.Unlock()
	run.broadcast()
	if err != nil {
		t.Fatalf("填充第 %d 片失败: %v", idx, err)
	}
}

// TestChunkMergeOutOfOrderOrdered 乱序到达仍按绝对偏移严格有序输出：
// 先把后片的字节灌满，再灌头片；takeBlock 必须按 0,1,2... 顺序吐出，绝不乱序。
func TestChunkMergeOutOfOrderOrdered(t *testing.T) {
	const n = 3
	const size = int64(30)
	run, _ := newMergeTestRun(t, size-1, n)
	ranges := planChunkRanges(0, size-1, n)
	data := blobPattern(int(size))

	// 后两片先到（模拟并发分片先于头片返回）
	fillChunkData(t, run, 1, data[ranges[1].start:ranges[1].end+1])
	fillChunkData(t, run, 2, data[ranges[2].start:ranges[2].end+1])

	// 此时合并游标在头片、头片没数据：takeBlock 必须阻塞（不能把后片字节提前写出去）。
	// 用独立协程持续消费，避免主协程与它抢同一块数据。
	blocks := make(chan []byte)
	errCh := make(chan error, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			block, err := run.takeBlock()
			if err != nil {
				errCh <- err
				return
			}
			if block == nil {
				return
			}
			blocks <- block
		}
	}()
	select {
	case b := <-blocks:
		t.Fatalf("头片未就绪时不应输出任何字节，却拿到了 %d 字节", len(b))
	case err := <-errCh:
		t.Fatalf("takeBlock 意外报错: %v", err)
	case <-time.After(120 * time.Millisecond):
	}
	// 头片到达后按序输出全部字节
	fillChunkData(t, run, 0, data[ranges[0].start:ranges[0].end+1])
	var out bytes.Buffer
drain:
	for {
		select {
		case b := <-blocks:
			out.Write(b)
		case err := <-errCh:
			t.Fatalf("takeBlock 失败: %v", err)
		case <-done:
			break drain
		}
	}
	if !bytes.Equal(out.Bytes(), data) {
		t.Fatalf("合并输出与原始数据不一致（got %d 字节, want %d）", out.Len(), len(data))
	}
	if !run.completed() {
		t.Fatal("游标应已越过计划终点（完成）")
	}
	// 已完成后再取：返回 (nil, nil)，绝不多吐字节
	if block, err := run.takeBlock(); block != nil || err != nil {
		t.Fatalf("完成后 takeBlock = (%v, %v), want (nil, nil)", block, err)
	}
}

// TestChunkMergeFailedTask 片终态失败：游标走到该片时必须返回错误（构成空洞，无法安全补完），
// 且此前的字节已按序交付（不回退）。
func TestChunkMergeFailedTask(t *testing.T) {
	const n = 2
	const size = int64(20)
	run, _ := newMergeTestRun(t, size-1, n)
	ranges := planChunkRanges(0, size-1, n)
	data := blobPattern(int(size))
	fillChunkData(t, run, 0, data[ranges[0].start:ranges[0].end+1])
	run.mu.Lock()
	run.tasks[1].state = chunkTaskFailed
	run.tasks[1].err = errors.New("上游 500")
	run.mu.Unlock()

	var out bytes.Buffer
	var gotErr error
	for {
		block, err := run.takeBlock()
		if err != nil {
			gotErr = err
			break
		}
		if block == nil {
			break
		}
		out.Write(block)
	}
	if gotErr == nil {
		t.Fatal("片终态失败时必须返回错误（不能静默丢一段字节）")
	}
	if !strings.Contains(gotErr.Error(), "无法交付") {
		t.Errorf("错误应说明该片无法交付，实际: %v", gotErr)
	}
	if !bytes.Equal(out.Bytes(), data[ranges[0].start:ranges[0].end+1]) {
		t.Fatalf("失败前的已发字节应保持有序且不回退（got %d 字节）", out.Len())
	}
}

// //////////////////  端到端（httptest 假上游）  //////////////////////////////////////////////

// chunkEff 组装真分片下载的生效配置（docker 规则；小体积门槛便于用几 MB 数据验证）。
func chunkEff(mutate func(o *config.Options)) config.Options {
	o := config.Options{
		SuccessCheck:                  config.SuccessCheckContent,
		Rule:                          "chunk-test",
		RuleType:                      config.RuleTypeDocker,
		SlowDownloadSpeed:             100 << 20, // 阈值极高：若无互斥必然触发慢速升级
		SlowDownloadWindow:            200 * time.Millisecond,
		SlowDownloadMinRemaining:      1024,
		SlowDownloadMaxBehind:         1 << 20,
		BlobConcurrencyInterval:       200 * time.Millisecond, // 时间驱动补充：若无互斥也会补源
		ChunkedDownloadEnabled:        true,
		ChunkedDownloadConcurrency:    2,
		ChunkedDownloadMaxConcurrency: 4,
		ChunkedDownloadMinSize:        1 << 20,
		ChunkedDownloadAdaptive:       false, // 默认固定路数，保证测试确定性
		ChunkedDownloadSources:        config.ChunkedDownloadSourcesWinner,
		ChunkedDownloadShardSize:      3 << 20,
		ChunkedDownloadFirstShardSize: 3 << 20,
		ChunkedDownloadPerSource:      1,
	}
	if mutate != nil {
		mutate(&o)
	}
	return o
}

// chunkRangeUpstream 支持 Range 的假上游（分片端到端测试用）：
//   - 带 Range：解析 bytes=N-M，回 206 + 精确 Content-Range/Content-Length（记录请求头）；
//   - 无 Range：回 200 全量，声明 Content-Length + `Accept-Ranges: bytes`。
//
// mutate 可在写 body 前后插入「忽略 Range / 500 / 截断 / 限速」等异常行为。
func chunkRangeUpstream(t *testing.T, data []byte, rec *rangeRecorder, hits *atomic.Int64,
	rangeStatus int, truncate bool, slowChunk int, slowDelay time.Duration) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		rng := r.Header.Get("Range")
		if rng == "" {
			w.Header().Set("Content-Length", strconv.Itoa(len(data)))
			w.Header().Set("Accept-Ranges", "bytes")
			w.WriteHeader(http.StatusOK)
			writeChunkSlow(w, r, data, slowChunk, slowDelay)
			return
		}
		rec.add(rng)
		start, end := parseBytesRange(rng, len(data))
		if start < 0 || end < start {
			http.Error(w, "bad range", http.StatusRequestedRangeNotSatisfiable)
			return
		}
		if rangeStatus != 0 && rangeStatus != http.StatusPartialContent {
			http.Error(w, "range rejected", rangeStatus)
			return
		}
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
		w.Header().Set("Content-Length", strconv.Itoa(end-start+1))
		w.WriteHeader(http.StatusPartialContent)
		body := data[start : end+1]
		if truncate {
			body = body[:len(body)/2] // 声明完整长度但只写一半：读侧必然 unexpected EOF
		}
		_, _ = w.Write(body)
	}))
	t.Cleanup(srv.Close)
	return srv
}

// writeChunkSlow 按 chunk 大小限速写 body（chunk<=0 或 delay<=0 时一次写完）。
func writeChunkSlow(w http.ResponseWriter, r *http.Request, data []byte, chunk int, delay time.Duration) {
	if chunk <= 0 || delay <= 0 {
		_, _ = w.Write(data)
		return
	}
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

// TestChunkedDownloadEndToEnd 分片并发完整交付（假上游，非外网）：
// 胜者 200 + Accept-Ranges + 体积过门槛 → 真分片接管；除第 0 片（胜者既有连接）外每片一条
// Range 请求，客户端最终拿到与原始数据逐字节一致的完整 body，且写缓存条件不变。
func TestChunkedDownloadEndToEnd(t *testing.T) {
	data := blobPattern(10 << 20) // 4MB
	var hits atomic.Int64
	var ranges rangeRecorder
	srv := chunkRangeUpstream(t, data, &ranges, &hits, 0, false, 0, 0)

	var logBuf bytes.Buffer
	s := newSlowTestServer(t, &logBuf)
	// 固定 3 路：3 片（第 0 片用胜者既有连接，其余 2 片各一条 Range 请求）
	eff := chunkEff(func(o *config.Options) {
		o.ChunkedDownloadConcurrency = 3
		o.ChunkedDownloadMaxConcurrency = 3
	})
	eff.URLRedirect = []config.URLRedirectItem{{Template: srv.URL + "/$1"}}

	var finalized *cache.Entry
	rec, entry, committed, err := runStreamFetch(t, s, eff, slowPath, "", func(ent *cache.Entry) { finalized = ent })
	if err != nil {
		t.Fatalf("真分片下载应完整返回: %v", err)
	}
	if !committed {
		t.Fatal("流式回源应已 commit")
	}
	if rec.Code != http.StatusOK {
		t.Fatalf("Code = %d, want 200", rec.Code)
	}
	if !bytes.Equal(rec.Body.Bytes(), data) {
		t.Fatalf("客户端应收到与原始数据逐字节一致的完整 body（got %d 字节, want %d）",
			rec.Body.Len(), len(data))
	}
	if entry == nil || entry.Status != http.StatusOK {
		t.Fatalf("应返回完整缓存条目（entry=%v）", entry)
	}
	if finalized == nil {
		t.Fatal("完整交付后应调用 finalize 写缓存（条件不变）")
	}
	// 第 0 片用胜者既有连接（无 Range），其余 2 片各一条 Range 请求
	rs := ranges.all()
	if len(rs) != 2 {
		t.Fatalf("分片 Range 请求数 = %d, want 2（第 0 片必须用胜者既有连接）: %v", len(rs), rs)
	}
	log := logBuf.String()
	for _, want := range []string{
		"真分片下载接管本流", "reason=chunked_mode_takeover", "真分片下载开始", "真分片下载完成",
	} {
		if !strings.Contains(log, want) {
			t.Errorf("日志应包含 %q，实际:\n%s", want, log)
		}
	}
	// 互斥：分片接管后慢速升级/时间驱动补充一律不启用
	for _, banned := range []string{"下载过慢，升级多源并发续传", "补充多源并发下载"} {
		if strings.Contains(log, banned) {
			t.Errorf("分片模式下不应出现多源日志 %q:\n%s", banned, log)
		}
	}
}

// TestChunkedDownloaRangeIgnoredFallback 上游忽略 Range（对分片请求回 200）→ 立即放弃分片
// 模式、回退胜者单流：客户端仍拿到完整 body（已发字节不回退、不重复）。
func TestChunkedDownloadRangeIgnoredFallback(t *testing.T) {
	data := blobPattern(10 << 20)
	var hits atomic.Int64
	var ranges rangeRecorder
	// 胜者慢（保证第 0 片仍在读时其它片的 200 到达）；Range 请求一律回 200 全量
	srv := chunkRangeUpstream(t, data, &ranges, &hits, http.StatusOK, false, 32<<10, 2*time.Millisecond)

	var logBuf bytes.Buffer
	s := newSlowTestServer(t, &logBuf)
	eff := chunkEff(func(o *config.Options) { o.ChunkedDownloadConcurrency = 2 })
	eff.URLRedirect = []config.URLRedirectItem{{Template: srv.URL + "/$1"}}

	rec, _, _, err := runStreamFetch(t, s, eff, slowPath, "", nil)
	if err != nil {
		t.Fatalf("回退胜者单流后应完整返回: %v", err)
	}
	if !bytes.Equal(rec.Body.Bytes(), data) {
		t.Fatalf("回退后客户端应拿到完整 body（got %d 字节, want %d）", rec.Body.Len(), len(data))
	}
	log := logBuf.String()
	if !strings.Contains(log, "只剔除该源") || !strings.Contains(log, "reason=range_unsupported") {
		t.Errorf("应记录「上游忽略 Range，只剔除该源」:\n%s", log)
	}
	if !strings.Contains(log, "分片模式已回退胜者单流") {
		t.Errorf("应记录回退动作:\n%s", log)
	}
}

// TestChunkedDownloadSingleBadSourceFallsBack 单源分片持续 500：只剔除该源（不因一个源坏
// 整体失败），可用源归零后回退胜者单流把剩余字节续完——客户端仍拿到完整 body，写缓存条件
// 不变（这是多源分片「一个源坏不拖垮整体」的核心语义）。
func TestChunkedDownloadSingleBadSourceFallsBack(t *testing.T) {
	data := blobPattern(10 << 20)
	var hits atomic.Int64
	var ranges rangeRecorder
	srv := chunkRangeUpstream(t, data, &ranges, &hits, http.StatusInternalServerError, false, 0, 0)

	var logBuf bytes.Buffer
	s := newSlowTestServer(t, &logBuf)
	eff := chunkEff(func(o *config.Options) {
		o.ChunkedDownloadMinSize = 1 << 20
		o.ChunkedDownloadConcurrency = 2
		o.ChunkedDownloadMaxConcurrency = 2
	})
	eff.URLRedirect = []config.URLRedirectItem{{Template: srv.URL + "/$1"}}

	var finalized bool
	rec, _, committed, err := runStreamFetch(t, s, eff, slowPath, "", func(ent *cache.Entry) { finalized = true })
	if err != nil {
		t.Fatalf("单源分片坏应回退胜者单流完成，实际: %v", err)
	}
	if !committed {
		t.Fatal("流式回源应已 commit")
	}
	if !finalized {
		t.Error("回退后完整交付应照常写缓存（条件不变）")
	}
	if !bytes.Equal(rec.Body.Bytes(), data) {
		t.Fatalf("回退后客户端应拿到完整 body（got %d 字节, want %d）", rec.Body.Len(), len(data))
	}
	log := logBuf.String()
	if !strings.Contains(log, "多源分片剔除一个源") || !strings.Contains(log, "reason=bad_content_range") {
		t.Errorf("应记录源被剔除（reason=bad_content_range）:\n%s", log)
	}
	if !strings.Contains(log, "分片模式已回退胜者单流") {
		t.Errorf("应记录回退胜者单流:\n%s", log)
	}
}

// TestChunkedDownloadChunkFailureFatal 胜者既有连接中途截断 + 所有 Range 源 500：
// 没有任何源能续上剩余区间 → 按「commit 后失败」语义终止：返回错误、已发字节不回退、
// 不写缓存（带空洞的流绝不能当成功）。
func TestChunkedDownloadChunkFailureFatal(t *testing.T) {
	data := blobPattern(10 << 20)
	var hits atomic.Int64
	// 无 Range 请求：声明完整 Content-Length 但只写一半（胜者单流中途 EOF）；
	// 带 Range 请求：一律 500（没有任何源能续传）。
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if r.Header.Get("Range") != "" {
			http.Error(w, "range rejected", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		w.Header().Set("Accept-Ranges", "bytes")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(data[:len(data)/2])
	}))
	t.Cleanup(srv.Close)

	var logBuf bytes.Buffer
	s := newSlowTestServer(t, &logBuf)
	eff := chunkEff(func(o *config.Options) {
		o.ChunkedDownloadMinSize = 1 << 20
		o.ChunkedDownloadConcurrency = 2
		o.ChunkedDownloadMaxConcurrency = 2
	})
	eff.URLRedirect = []config.URLRedirectItem{{Template: srv.URL + "/$1"}}

	var finalized bool
	rec, _, committed, err := runStreamFetch(t, s, eff, slowPath, "", func(ent *cache.Entry) { finalized = true })
	if err == nil {
		t.Fatal("所有源都无法续上剩余区间时必须返回错误（不能把带空洞的流当成功）")
	}
	if !committed {
		t.Fatal("错误发生在 commit 之后（已写响应头），committed 应为 true")
	}
	if finalized {
		t.Error("失败时绝不能写缓存（半截数据绝不入库）")
	}
	if rec.Code != http.StatusOK {
		t.Errorf("Code = %d, want 200（commit 后状态码固化）", rec.Code)
	}
	if int64(rec.Body.Len()) > int64(len(data)) {
		t.Errorf("已发字节不应超过对象总长（got %d）", rec.Body.Len())
	}
	log := logBuf.String()
	if !strings.Contains(log, "真分片下载失败") {
		t.Errorf("应记录按 commit 后失败终止:\n%s", log)
	}
}

// TestChunkedDownloadMutualExclusion 与慢速升级/时间驱动补充互斥：分片接管时，
// 第二个候选（慢速升级/补充源本来会用的那一路）零请求。
func TestChunkedDownloadMutualExclusion(t *testing.T) {
	data := blobPattern(10 << 20)
	var winnerHits, otherHits atomic.Int64
	var ranges rangeRecorder
	// 胜者：慢（64KB/3ms），声明 Accept-Ranges；Range 请求同源同（快）内容
	winner := chunkRangeUpstream(t, data, &ranges, &winnerHits, 0, false, 64<<10, 3*time.Millisecond)
	// 第二个候选：本来会被慢速升级/时间驱动补充拉进来（记录请求数）
	other := chunkRangeUpstream(t, data, &rangeRecorder{}, &otherHits, 0, false, 0, 0)

	var logBuf bytes.Buffer
	s := newSlowTestServer(t, &logBuf)
	eff := chunkEff(func(o *config.Options) { o.ChunkedDownloadConcurrency = 2 })
	eff.URLRedirect = []config.URLRedirectItem{
		{Template: winner.URL + "/$1"},
		{Template: other.URL + "/$1"},
	}

	rec, _, _, err := runStreamFetch(t, s, eff, slowPath, "", nil)
	if err != nil {
		t.Fatalf("真分片下载应完整返回: %v", err)
	}
	if !bytes.Equal(rec.Body.Bytes(), data) {
		t.Fatalf("客户端应收到完整 body（got %d 字节）", rec.Body.Len())
	}
	if got := otherHits.Load(); got != 0 {
		t.Errorf("分片接管时第二候选不应收到任何请求（互斥），实际 %d 次", got)
	}
	log := logBuf.String()
	if !strings.Contains(log, "reason=chunked_mode_takeover") {
		t.Errorf("日志应说明由分片模式接管:\n%s", log)
	}
	if strings.Contains(log, "下载过慢，升级多源并发续传") || strings.Contains(log, "补充多源并发下载") {
		t.Errorf("分片模式下不应出现多源升级/补充日志:\n%s", log)
	}
}

// failingWriter 写到 limit 字节后开始返回错误（模拟 docker 客户端断开）。
type failingWriter struct {
	*httptest.ResponseRecorder
	limit int
	wrote int
}

func (w *failingWriter) Write(p []byte) (int, error) {
	if w.wrote+len(p) > w.limit {
		allowed := w.limit - w.wrote
		if allowed > 0 {
			_, _ = w.ResponseRecorder.Write(p[:allowed])
			w.wrote += allowed
		}
		return 0, fmt.Errorf("simulated client disconnect")
	}
	n, err := w.ResponseRecorder.Write(p)
	w.wrote += n
	return n, err
}

// TestChunkedDownloadClientDisconnect 客户端断开即停：写响应体失败后立即终止全部分片
// （关闭上游连接），返回 errClientDisconnected，不再写缓存。
func TestChunkedDownloadClientDisconnect(t *testing.T) {
	data := blobPattern(10 << 20)
	var hits atomic.Int64
	var ranges rangeRecorder
	// 上游限速：给客户端断开留出足够窗口（首块之后立刻断开）
	srv := chunkRangeUpstream(t, data, &ranges, &hits, 0, false, 16<<10, 2*time.Millisecond)

	var logBuf bytes.Buffer
	s := newSlowTestServer(t, &logBuf)
	eff := chunkEff(func(o *config.Options) { o.ChunkedDownloadConcurrency = 2 })
	eff.URLRedirect = []config.URLRedirectItem{{Template: srv.URL + "/$1"}}

	r := httptest.NewRequest(http.MethodGet, "http://"+slowHost+"/"+slowPath, nil)
	w := &failingWriter{ResponseRecorder: httptest.NewRecorder(), limit: 256 << 10}
	var finalized bool
	_, committed, err := s.fetchViaCandidatesStreaming(w, r, slowPath, eff, "MISS",
		func(ent *cache.Entry) { finalized = true }, time.Now())
	if !committed {
		t.Fatal("断开发生在 commit 之后，committed 应为 true")
	}
	if !errors.Is(err, errClientDisconnected) {
		t.Fatalf("应返回客户端断开错误（errClientDisconnected），实际: %v", err)
	}
	if finalized {
		t.Error("客户端断开时绝不写缓存")
	}
	if !strings.Contains(logBuf.String(), "客户端已断开") {
		t.Errorf("应记录客户端断开:\n%s", logBuf.String())
	}
}
