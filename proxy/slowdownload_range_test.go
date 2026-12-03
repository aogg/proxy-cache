package proxy

// slowdownload_range_test.go —— 续传区间「声明终点不得超出请求终点」校验的回归测试
// （审查问题 6）：旧版对所有续传源无条件校验 end 不超请求终点；改造完整 URL 通道时这道
// 校验被挪进 validateURLResumeRange（只对 url 通道生效），docker 通道因此少了一道。
// 本文件覆盖：
//   - validateResumeRangeEnd 的边界（等于/收窄通过、超出拒绝、开区间不校验、缺失头不拦）；
//   - docker 通道 settleSlowResume 实际拒绝「206 但声明终点超出请求终点」的续传源
//     （与旧版语义一致：剪枝、不留 res、错误信息点明超出请求终点）。

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"proxy-cache/config"
)

// TestValidateResumeRangeEnd 表驱动验证「声明终点不得超出请求终点」。
func TestValidateResumeRangeEnd(t *testing.T) {
	hdr := func(kv ...string) http.Header {
		h := http.Header{}
		for i := 0; i+1 < len(kv); i += 2 {
			h.Set(kv[i], kv[i+1])
		}
		return h
	}
	tests := []struct {
		name     string
		header   http.Header
		wantEnd  int64
		wantErrs []string // 非空 = 期望报错并包含这些子串
	}{
		{
			name:    "终点等于请求终点_通过",
			header:  hdr("Content-Range", "bytes 1000-1999/10000"),
			wantEnd: 1999,
		},
		{
			name:    "终点收窄_通过",
			header:  hdr("Content-Range", "bytes 1000-1499/10000"),
			wantEnd: 1999,
		},
		{
			name:     "终点超出请求终点_拒绝",
			header:   hdr("Content-Range", "bytes 1000-2999/10000"),
			wantEnd:  1999,
			wantErrs: []string{"2999", "1999", "超出请求终点"},
		},
		{
			name:    "开区间_不校验终点",
			header:  hdr("Content-Range", "bytes 1000-9999/10000"),
			wantEnd: -1,
		},
		{
			name:    "缺Content-Range_不拦（可解析性由validateResumeResponse负责）",
			header:  hdr("Content-Length", "10"),
			wantEnd: 1999,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateResumeRangeEnd(tt.header, tt.wantEnd)
			if len(tt.wantErrs) == 0 {
				if err != nil {
					t.Fatalf("期望通过，实际报错: %v", err)
				}
				return
			}
			if err == nil {
				t.Fatalf("期望报错，实际为 nil")
			}
			for _, want := range tt.wantErrs {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("错误信息 %q 应包含 %q", err.Error(), want)
				}
			}
		})
	}
}

// TestDockerResumeRejectsEndBeyondRequest 覆盖审查问题 6 的 docker 通道场景：
// Range 续传请求 bytes=1000-1999，上游回 206 却声明 bytes 1000-2999/10000（终点超出
// 请求终点）→ settleSlowResume 必须剪枝该源（src.res 保持 nil、src.err 说明超出请求终点），
// 绝不让它的字节进入有序合并。
func TestDockerResumeRejectsEndBeyondRequest(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// 故意返回超出所请求区间的 206（终点 2999 > 请求终点 1999）
		w.Header().Set("Content-Range", "bytes 1000-2999/10000")
		w.Header().Set("Content-Length", "2000")
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(bytes.Repeat([]byte("x"), 2000))
	}))
	t.Cleanup(up.Close)

	var logBuf bytes.Buffer
	s := newSlowTestServer(t, &logBuf)
	candURL := up.URL + "/v2/proxy-cache/blobs/sha256:aaaa"
	eff := slowEff([]config.URLRedirectItem{{Template: up.URL + "/$1"}}, config.RuleTypeDocker, nil)
	src := &slowSource{name: candURL, start: 1000, readPos: 1000, pending: true, end: 1999}
	m := newSlowMerger([]*slowSource{src}, 1000, 10000, 1<<20, quietLogger())
	m.urlTarget = false // docker 通道：走 validateResumeResponse + validateResumeRangeEnd
	r := httptest.NewRequest(http.MethodGet, "/v2/proxy-cache/blobs/sha256:aaaa", nil)

	s.settleSlowResume(r, src, m, candidate{url: candURL}, eff, "bytes=1000-1999", 1000, 1999,
		dockerLogInfo{}, dockerLogSourceClient)

	m.mu.Lock()
	srcErr, srcRes := src.err, src.res
	m.mu.Unlock()
	if srcErr == nil {
		t.Fatalf("声明终点超出请求终点时必须剪枝该源，实际 src.err = nil")
	}
	if !strings.Contains(srcErr.Error(), "超出请求终点") {
		t.Errorf("错误信息应点明「超出请求终点」，实际: %v", srcErr)
	}
	if srcRes != nil {
		t.Errorf("被剪枝的源不得保留活体 res（其字节绝不能进入合并），实际 res 非 nil")
	}
	if !strings.Contains(logBuf.String(), "续传响应声明与本次目标不一致") {
		t.Errorf("剪枝应有 Warn 留痕，日志:\n%s", logBuf.String())
	}
}

// TestDockerResumeAcceptsInRange 对照用例：终点恰好等于请求终点时 docker 通道必须放行
// （确认恢复的校验不会误伤合规续传源）。
func TestDockerResumeAcceptsInRange(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Range", "bytes 1000-1999/10000")
		w.Header().Set("Content-Length", "1000")
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(bytes.Repeat([]byte("y"), 1000))
	}))
	t.Cleanup(up.Close)

	var logBuf bytes.Buffer
	s := newSlowTestServer(t, &logBuf)
	candURL := up.URL + "/v2/proxy-cache/blobs/sha256:bbbb"
	eff := slowEff([]config.URLRedirectItem{{Template: up.URL + "/$1"}}, config.RuleTypeDocker, nil)
	src := &slowSource{name: candURL, start: 1000, readPos: 1000, pending: true, end: 1999}
	m := newSlowMerger([]*slowSource{src}, 1000, 10000, 1<<20, quietLogger())
	r := httptest.NewRequest(http.MethodGet, "/v2/proxy-cache/blobs/sha256:bbbb", nil)

	s.settleSlowResume(r, src, m, candidate{url: candURL}, eff, "bytes=1000-1999", 1000, 1999,
		dockerLogInfo{}, dockerLogSourceClient)

	m.mu.Lock()
	srcErr, srcRes := src.err, src.res
	m.mu.Unlock()
	if srcErr != nil {
		t.Fatalf("合规续传源不应被剪枝，实际 src.err = %v", srcErr)
	}
	if srcRes == nil {
		t.Fatalf("合规续传源应保留活体 res（进入有序合并）")
	}
	srcRes.Close()
}
