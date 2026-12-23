// gzip_replay_test.go —— gzip / Content-Encoding 归一化回放的黑盒回归（归一化合并
// MVP，语义变更：上游返回 Content-Encoding: gzip 的压缩流时，代理解一层传输编码后以
// 原样字节直供与落盘——客户端与缓存均收「内容块真身」，Content-Encoding 响应头剥离
//（缓存信封按 identity 语义记录）；MISS 与 HIT 的体逐字节等于解压原文，HIT 按 identity
// 语义回放（无 Content-Encoding，Content-Length 为归一化长度）。旧语义「代理原样落盘
// 不解压」已废止，见 README「传输表示识别与归一化」）。
//
// 确定性设计：客户端显式带 Accept-Encoding: gzip（白名单头透传上游 → Go 传输层不做
// 透明解压），上游恒定返回同一份预先生成的 gzip 压缩载荷；规则 match 精确锚定假上游
// Host:Port，请求以完整 URL 驱动（web 目标路径）。
package tests

import (
	"bytes"
	"compress/gzip"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"

	"proxy-cache/config"
)

// gzipReplayOriginal 预先压缩的响应载荷的解压原文（归一化后客户端与缓存应收到的字节）
// 与其压缩形态。
var (
	gzipReplayOriginal = []byte("proxy-cache gzip replay: 归一化合并后客户端与缓存均收原样字节，重复内容重复内容重复内容重复内容。")
	gzipReplayBody     = mustGzip(gzipReplayOriginal)
)

// mustGzip 生成 gzip 压缩载荷（测试期固定，失败即 panic 便于发现）。
func mustGzip(raw []byte) []byte {
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if _, err := zw.Write(raw); err != nil {
		panic("gzip 压缩失败: " + err.Error())
	}
	if err := zw.Close(); err != nil {
		panic("gzip 收尾失败: " + err.Error())
	}
	return buf.Bytes()
}

// TestGzipContentEncodingMissHitReplay 归一化合并 MVP：MISS 解一层传输编码直供原样字节
// 并归一化落盘；HIT 按 identity 语义回放（无 Content-Encoding，体=原文，Content-Length
// =归一化长度）；上游恰被请求 1 次（第二次命中本地缓存）。
func TestGzipContentEncodingMissHitReplay(t *testing.T) {
	var hits int
	srv := newUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		hits++
		w.Header().Set("Content-Type", "text/plain")
		w.Header().Set("Content-Encoding", "gzip")
		w.Header().Set("Content-Length", itoa(len(gzipReplayBody)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(gzipReplayBody)
	})
	hostPort := strings.TrimPrefix(srv.URL, "http://")
	env := newTestEnv(t, func(cfg *config.Config, rule *config.DomainRule) {
		rule.Match = `http://` + regexp.QuoteMeta(hostPort) + `/`
	})

	// web 目标以代理形态驱动：目标完整 URL 放在请求路径里（/<目标URL>）
	fetch := func() *httptest.ResponseRecorder {
		req := requestTo("http://registry.proxycache.test/" + srv.URL + "/assets/app.js")
		req.Header.Set("Accept-Encoding", "gzip")
		return runServe(env.srv, req)
	}

	// MISS：解一层传输编码 → 原样字节直供；Content-Encoding 剥离；归一化总长未知 →
	// 不声明 Content-Length（chunked）
	miss := fetch()
	if miss.Code != http.StatusOK {
		t.Fatalf("MISS Code = %d, want 200, body: %s", miss.Code, miss.Body.String())
	}
	if got := miss.Header().Get("Content-Encoding"); got != "" {
		t.Errorf("MISS Content-Encoding = %q, want 空（归一化后剥离传输编码头）", got)
	}
	if got := miss.Header().Get("Content-Type"); got != "text/plain" {
		t.Errorf("MISS Content-Type = %q, want text/plain", got)
	}
	if !bytes.Equal(miss.Body.Bytes(), gzipReplayOriginal) {
		t.Fatalf("MISS body 必须是解一层传输编码后的原样字节（长度 got=%d want=%d）",
			miss.Body.Len(), len(gzipReplayOriginal))
	}
	if got := miss.Header().Get("X-Cache"); got == "HIT" {
		t.Errorf("首次请求应为 MISS，实际 X-Cache=%q", got)
	}

	// HIT：identity 语义回放（无 Content-Encoding；Content-Length=归一化长度；体=原文）
	hit := fetch()
	if hit.Code != http.StatusOK {
		t.Fatalf("HIT Code = %d, want 200", hit.Code)
	}
	if got := hit.Header().Get("X-Cache"); got != "HIT" {
		t.Errorf("第二次请求应命中缓存 X-Cache=HIT，实际 %q", got)
	}
	if got := hit.Header().Get("Content-Encoding"); got != "" {
		t.Errorf("HIT Content-Encoding = %q, want 空（归一化存储后信封按 identity 记录）", got)
	}
	if got := hit.Header().Get("Content-Type"); got != "text/plain" {
		t.Errorf("HIT Content-Type = %q, want text/plain", got)
	}
	if !bytes.Equal(hit.Body.Bytes(), gzipReplayOriginal) {
		t.Fatalf("HIT body 必须与 MISS 原样字节一致（长度 got=%d want=%d）",
			hit.Body.Len(), len(gzipReplayOriginal))
	}
	if got, want := hit.Header().Get("Content-Length"), itoa(len(gzipReplayOriginal)); got != want {
		t.Errorf("HIT Content-Length = %q, want %q（归一化长度）", got, want)
	}
	if hits != 1 {
		t.Errorf("上游应恰被请求 1 次（第二次走本地缓存），实际 %d", hits)
	}
}
