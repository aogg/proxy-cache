package proxy

// urlmultisource_test.go —— 「大体积完整 URL 目标多源加速」的判定与安全校验单测：
//   - resolveMultiSource 的门槛矩阵（关闭开关 / 非 GET / 非完整 URL / 候选不足 / 总长
//     不可知 / 体积不足 / 上游不支持 Range / 全部满足），以及 docker 通道语义不变；
//   - validateURLResumeRange 的加严分支（终点超出请求区间、声明总长与本次目标不一致、
//     非 206、起点不匹配、Content-Length 与区间长度不符、负 Content-Length）；
//   - responseRangeCapable 对 `Accept-Ranges` 与 206 的判定；
//   - 端到端（httptest 假上游，非外网）：完整 URL 目标在满足门槛时同样触发「下载过慢，
//     升级多源并发续传」，且绝不给客户端拼接错位字节；缺 `Accept-Ranges` 时不补源。

import (
	"bytes"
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

// urlMultiTarget 完整 URL 目标（GitHub release 资产形态；host 仅用于拼候选模板）。
const urlMultiTarget = "https://github.example.com/releases/download/v1/big-file.zip"

// urlMultiHeader 构造带 Content-Length / Accept-Ranges 的模拟响应。
func urlMultiHeader(size int64, acceptRanges string) http.Header {
	h := http.Header{}
	h.Set("Content-Length", strconv.FormatInt(size, 10))
	if acceptRanges != "" {
		h.Set("Accept-Ranges", acceptRanges)
	}
	return h
}

// urlMultiEff 组装完整 URL 通道的生效配置（非 docker 规则；阈值极高 + 窗口极短）。
func urlMultiEff(mutate func(o *config.Options)) config.Options {
	o := config.Options{
		SuccessCheck:             config.SuccessCheckContent,
		Rule:                     "url-multi-test",
		RuleType:                 config.RuleTypeWeb, // 非 docker：走完整 URL 通道
		SlowDownloadSpeed:        100 << 20,          // 阈值极高：限速胜者的窗口速率必然低于它
		SlowDownloadWindow:       200 * time.Millisecond,
		SlowDownloadMinRemaining: 1024,
		SlowDownloadMaxBehind:    1 << 20,
		SlowDownloadURLTargets:   true,
		SlowDownloadURLMinSize:   1024, // 测试数据 1MB，门槛调到 1KB 才允许补源
		// 显式关闭真分片（默认开启）：本文件只测完整 URL 多源链路，
		// 避免数据规模/门槛变化后被分片模式互斥接管而语义漂移。
		ChunkedDownloadEnabled: false,
	}
	if mutate != nil {
		mutate(&o)
	}
	return o
}

// TestResolveMultiSourceURLGates 逐项验证完整 URL 通道的启用门槛（全部满足才启用）。
func TestResolveMultiSourceURLGates(t *testing.T) {
	getBig := httptest.NewRequest(http.MethodGet, "/"+urlMultiTarget, nil)
	bigOK := &probeResult{status: http.StatusOK, header: urlMultiHeader(64<<20, "bytes")}

	tests := []struct {
		name     string
		mutate   func(o *config.Options)
		req      *http.Request
		target   string
		res      *probeResult
		cands    int
		wantOn   bool
		wantType string
		wantWhy  string
	}{
		{
			name:   "全部满足_启用",
			req:    getBig,
			target: urlMultiTarget, res: bigOK, cands: 2,
			wantOn: true, wantType: multiSourceURL,
		},
		{
			name:   "关闭开关_不启用",
			mutate: func(o *config.Options) { o.SlowDownloadURLTargets = false },
			req:    getBig, target: urlMultiTarget, res: bigOK, cands: 2,
			wantType: multiSourceURL, wantWhy: multiSourceReasonURLDisabled,
		},
		{
			name:   "非GET_不启用",
			req:    httptest.NewRequest(http.MethodHead, "/"+urlMultiTarget, nil),
			target: urlMultiTarget, res: bigOK, cands: 2,
			wantType: multiSourceURL, wantWhy: multiSourceReasonNotGet,
		},
		{
			name:   "非完整URL目标_不启用",
			req:    getBig,
			target: "v2/foo/blobs/sha256:abc", res: bigOK, cands: 2,
			wantType: multiSourceURL, wantWhy: multiSourceReasonNotFullURL,
		},
		{
			name: "候选不足2_不启用",
			req:  getBig, target: urlMultiTarget, res: bigOK, cands: 1,
			wantType: multiSourceURL, wantWhy: blobAddReasonCandidatesLT2,
		},
		{
			name: "总长不可知_不启用",
			req:  getBig, target: urlMultiTarget,
			res:      &probeResult{status: http.StatusOK, header: http.Header{}},
			cands:    2,
			wantType: multiSourceURL, wantWhy: blobAddReasonTotalUnknown,
		},
		{
			name:     "体积小于门槛_不启用",
			req:      getBig,
			target:   urlMultiTarget,
			res:      &probeResult{status: http.StatusOK, header: urlMultiHeader(1024-1, "bytes")},
			cands:    2,
			wantType: multiSourceURL, wantWhy: multiSourceReasonURLTooSmall,
		},
		{
			name:     "上游未声明Range_不启用",
			req:      getBig,
			target:   urlMultiTarget,
			res:      &probeResult{status: http.StatusOK, header: urlMultiHeader(64<<20, "none")},
			cands:    2,
			wantType: multiSourceURL, wantWhy: multiSourceReasonURLNoRange,
		},
		{
			name:   "206胜者_视为支持Range_启用",
			req:    getBig,
			target: urlMultiTarget,
			res: &probeResult{status: http.StatusPartialContent, header: func() http.Header {
				h := http.Header{}
				h.Set("Content-Range", fmt.Sprintf("bytes 0-%d/%d", (64<<20)-1, 64<<20))
				h.Set("Content-Length", "67108864")
				return h
			}()},
			cands:  2,
			wantOn: true, wantType: multiSourceURL,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			eff := urlMultiEff(tt.mutate)
			plan := resolveMultiSource(tt.req, tt.target, tt.res, eff, tt.cands)
			if plan.enabled != tt.wantOn {
				t.Fatalf("enabled = %v, want %v（reason=%q）", plan.enabled, tt.wantOn, plan.reason)
			}
			if plan.sourceType != tt.wantType {
				t.Errorf("sourceType = %q, want %q", plan.sourceType, tt.wantType)
			}
			if plan.reason != tt.wantWhy {
				t.Errorf("reason = %q, want %q", plan.reason, tt.wantWhy)
			}
		})
	}
}

// TestResolveMultiSourceDockerUnchanged 验证 docker 通道语义完全不变：
// 命中规则 type=docker 即启用（不看 URL 通道的尺寸/Range 门槛），且尺寸门槛为 0 时也不影响。
func TestResolveMultiSourceDockerUnchanged(t *testing.T) {
	eff := urlMultiEff(func(o *config.Options) {
		o.RuleType = config.RuleTypeDocker
		o.SlowDownloadURLTargets = false
	})
	req := httptest.NewRequest(http.MethodGet, "/v2/foo/blobs/sha256:abc", nil)
	res := &probeResult{status: http.StatusOK, header: http.Header{}} // 无 Content-Length 也照样启用
	plan := resolveMultiSource(req, "v2/foo/blobs/sha256:abc", res, eff, 2)
	if !plan.enabled || plan.sourceType != multiSourceDocker {
		t.Fatalf("docker 通道应无条件启用，实际 %+v", plan)
	}
}

// TestValidateURLResumeRange 逐项验证完整 URL 目标续传响应的加严校验（新增分支重点）。
func TestValidateURLResumeRange(t *testing.T) {
	const (
		offset = int64(100)
		total  = int64(1000)
		want   = int64(199)
	)
	cr := func(v string, cl int64) http.Header {
		h := http.Header{}
		h.Set("Content-Range", v)
		if cl >= 0 {
			h.Set("Content-Length", strconv.FormatInt(cl, 10))
		}
		return h
	}
	tests := []struct {
		name    string
		status  int
		header  http.Header
		offset  int64
		wantEnd int64
		wantTot int64
		wantErr string // 期望错误里包含的关键字（空 = 期望通过）
	}{
		{
			name: "合规闭区间", status: http.StatusPartialContent,
			header: cr("bytes 100-199/1000", 100), offset: offset, wantEnd: want, wantTot: total,
		},
		{
			name: "合规开区间", status: http.StatusPartialContent,
			header: cr("bytes 100-999/1000", 900), offset: offset, wantEnd: -1, wantTot: total,
		},
		{
			name: "非206_拒绝", status: http.StatusOK,
			header: cr("bytes 100-199/1000", 100), offset: offset, wantEnd: want, wantTot: total,
			wantErr: "≠ 206",
		},
		{
			name: "起点不匹配_拒绝", status: http.StatusPartialContent,
			header: cr("bytes 50-149/1000", 100), offset: offset, wantEnd: 149, wantTot: total,
			wantErr: "起始",
		},
		{
			name: "声明终点超出请求区间_拒绝", status: http.StatusPartialContent,
			header: cr("bytes 100-299/1000", 200), offset: offset, wantEnd: want, wantTot: total,
			wantErr: "超出请求终点",
		},
		{
			name: "声明总长与目标不一致_拒绝（镜像内容不同版本）", status: http.StatusPartialContent,
			header: cr("bytes 100-199/999", 100), offset: offset, wantEnd: want, wantTot: total,
			wantErr: "镜像内容不一致",
		},
		{
			name: "Content-Length与区间长度不符_拒绝", status: http.StatusPartialContent,
			header: cr("bytes 100-199/1000", 50), offset: offset, wantEnd: want, wantTot: total,
			wantErr: "Content-Length",
		},
		{
			name: "负Content-Length_拒绝", status: http.StatusPartialContent,
			header: func() http.Header {
				h := cr("bytes 100-199/1000", -1)
				h.Set("Content-Length", "-1")
				return h
			}(),
			offset: offset, wantEnd: want, wantTot: total,
			wantErr: "Content-Length",
		},
		{
			name: "缺Content-Range_拒绝", status: http.StatusPartialContent,
			header: http.Header{}, offset: offset, wantEnd: want, wantTot: total,
			wantErr: "Content-Range",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateURLResumeRange(tt.status, tt.header, tt.offset, tt.wantEnd, tt.wantTot)
			if tt.wantErr == "" {
				if err != nil {
					t.Fatalf("期望通过，实际报错: %v", err)
				}
				return
			}
			if err == nil {
				t.Fatalf("期望报错（含 %q），实际为 nil", tt.wantErr)
			}
			if !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("错误信息 %q 应包含 %q", err.Error(), tt.wantErr)
			}
		})
	}
}

// TestResponseRangeCapable 验证「上游是否声明支持 Range」的判定口径。
func TestResponseRangeCapable(t *testing.T) {
	cases := []struct {
		name   string
		status int
		ranges string
		want   bool
	}{
		{"206即支持", http.StatusPartialContent, "", true},
		{"Accept-Ranges bytes", http.StatusOK, "bytes", true},
		{"Accept-Ranges 大小写/空白容忍", http.StatusOK, " Bytes , none", true},
		{"Accept-Ranges none", http.StatusOK, "none", false},
		{"无声明", http.StatusOK, "", false},
	}
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			h := http.Header{}
			if tt.ranges != "" {
				h.Set("Accept-Ranges", tt.ranges)
			}
			if got := responseRangeCapable(tt.status, h); got != tt.want {
				t.Fatalf("responseRangeCapable(%d, %q) = %v, want %v", tt.status, tt.ranges, got, tt.want)
			}
		})
	}
}

// urlMultiSlowWinner 启动限速吐 200 + 完整 body 的假上游（模拟「能连上但很慢」的镜像），
// acceptRanges 非空时附带 Accept-Ranges 响应头（多源加速的硬门槛）。
func urlMultiSlowWinner(t *testing.T, data []byte, acceptRanges string, chunk int, delay time.Duration, hits *atomic.Int64) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		if acceptRanges != "" {
			w.Header().Set("Accept-Ranges", acceptRanges)
		}
		w.WriteHeader(http.StatusOK)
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
	}))
	t.Cleanup(srv.Close)
	return srv
}

// runURLStreamFetch 以完整 URL 目标直驱 fetchViaCandidatesStreaming（httptest 内存 Recorder）。
func runURLStreamFetch(t *testing.T, s *Server, eff config.Options, target string, finalize func(entry *cache.Entry)) (*httptest.ResponseRecorder, bool, error) {
	t.Helper()
	r := httptest.NewRequest(http.MethodGet, "/"+target, nil)
	rec := httptest.NewRecorder()
	_, committed, err := s.fetchViaCandidatesStreaming(rec, r, target, eff, "MISS", nil, time.Now())
	return rec, committed, err
}

// TestURLTargetMultiSourceEscalation 完整 URL 目标的判速升级全链路（假上游，非外网）：
// 胜者慢 + 声明 Accept-Ranges: bytes + 体积过门槛 + 候选 2 个 → 触发「下载过慢，升级多源
// 并发续传」，第二候选收到 Range 续传，客户端最终拿到与原始数据逐字节一致的完整 body。
func TestURLTargetMultiSourceEscalation(t *testing.T) {
	data := blobPattern(1 << 20) // 1MB
	var winnerHits, resumeHits atomic.Int64
	var ranges rangeRecorder
	winner := urlMultiSlowWinner(t, data, "bytes", 32<<10, 20*time.Millisecond, &winnerHits)
	resume := rangeCapableUpstream(t, data, &ranges, &resumeHits)

	var logBuf bytes.Buffer
	s := newSlowTestServer(t, &logBuf)
	eff := urlMultiEff(nil)
	eff.URLRedirect = []config.URLRedirectItem{
		{Template: winner.URL + "/$1"},
		{Template: resume.URL + "/$1"},
	}

	rec, committed, err := runURLStreamFetch(t, s, eff, urlMultiTarget, nil)
	if err != nil {
		t.Fatalf("完整 URL 目标多源续传应完整返回: %v", err)
	}
	if !committed {
		t.Fatal("流式回源应已 commit")
	}
	if rec.Code != http.StatusOK {
		t.Fatalf("Code = %d, want 200（升级绝不动客户端已见状态码）", rec.Code)
	}
	if !bytes.Equal(rec.Body.Bytes(), data) {
		t.Fatalf("客户端应收到与原始数据逐字节一致的完整 body（got %d 字节, want %d）", rec.Body.Len(), len(data))
	}
	log := logBuf.String()
	if !strings.Contains(log, "下载过慢，升级多源并发续传") {
		t.Fatalf("日志应记录判速升级，实际:\n%s", log)
	}
	if !strings.Contains(log, "source_type=url") {
		t.Errorf("升级日志应带来源类型 source_type=url（区分 docker / url），实际:\n%s", log)
	}
	if !strings.Contains(log, "reason=slow_window") {
		t.Errorf("升级日志应带进入多源的原因 reason=slow_window，实际:\n%s", log)
	}
	if got := resumeHits.Load(); got != 1 {
		t.Errorf("第二候选应恰好收到 1 次续传请求，得到 %d", got)
	}
	if rs := ranges.all(); len(rs) != 1 {
		t.Fatalf("第二候选收到的 Range 头 = %v, want 恰好 1 条", rs)
	}
}

// TestURLTargetNoRangeNoEscalation 完整 URL 目标缺 `Accept-Ranges` 时不补源：
// 体积与候选数都满足，但上游没有声明支持 Range → 维持单路（第二候选零请求）。
func TestURLTargetNoRangeNoEscalation(t *testing.T) {
	data := blobPattern(1 << 20)
	var winnerHits, resumeHits atomic.Int64
	winner := urlMultiSlowWinner(t, data, "", 32<<10, 20*time.Millisecond, &winnerHits)
	resume := rangeCapableUpstream(t, data, &rangeRecorder{}, &resumeHits)

	var logBuf bytes.Buffer
	s := newSlowTestServer(t, &logBuf)
	eff := urlMultiEff(nil)
	eff.URLRedirect = []config.URLRedirectItem{
		{Template: winner.URL + "/$1"},
		{Template: resume.URL + "/$1"},
	}

	rec, _, err := runURLStreamFetch(t, s, eff, urlMultiTarget, nil)
	if err != nil {
		t.Fatalf("单路慢速流应完整返回: %v", err)
	}
	if !bytes.Equal(rec.Body.Bytes(), data) {
		t.Fatalf("客户端应收到完整 body（got %d 字节）", rec.Body.Len())
	}
	if strings.Contains(logBuf.String(), "下载过慢，升级多源并发续传") {
		t.Errorf("上游未声明支持 Range 时不应补源，日志却含升级信息:\n%s", logBuf.String())
	}
	if got := resumeHits.Load(); got != 0 {
		t.Errorf("上游未声明支持 Range 时第二候选不应收到请求，实际 %d 次", got)
	}
}

// TestURLTargetTooSmallNoEscalation 体积低于 slow-download-url-min-size 时不补源
// （小文件多开一路源的握手成本高于收益）。
func TestURLTargetTooSmallNoEscalation(t *testing.T) {
	data := blobPattern(64 << 10) // 64KB
	var winnerHits, resumeHits atomic.Int64
	winner := urlMultiSlowWinner(t, data, "bytes", 8<<10, 20*time.Millisecond, &winnerHits)
	resume := rangeCapableUpstream(t, data, &rangeRecorder{}, &resumeHits)

	var logBuf bytes.Buffer
	s := newSlowTestServer(t, &logBuf)
	eff := urlMultiEff(func(o *config.Options) { o.SlowDownloadURLMinSize = 1 << 20 }) // 门槛 1MB > 64KB
	eff.URLRedirect = []config.URLRedirectItem{
		{Template: winner.URL + "/$1"},
		{Template: resume.URL + "/$1"},
	}

	rec, _, err := runURLStreamFetch(t, s, eff, urlMultiTarget, nil)
	if err != nil {
		t.Fatalf("单路慢速流应完整返回: %v", err)
	}
	if !bytes.Equal(rec.Body.Bytes(), data) {
		t.Fatalf("客户端应收到完整 body（got %d 字节）", rec.Body.Len())
	}
	if got := resumeHits.Load(); got != 0 {
		t.Errorf("体积低于门槛时不应补源，第二候选却收到 %d 次请求", got)
	}
}
