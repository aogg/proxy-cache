package proxy

// part_lock_growth_test.go —— 审查 M-1 回归：无半截请求（非 blob / blob 但无半截）不得在
// cache 的 partLocks 注册表中新建并永久保留 key 条目，避免长期运行按不同 key 单调增长内存。

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"proxy-cache/cache"
	"proxy-cache/config"
)

// partLockFixture 构造缓存开启、半截续传开启、预取关闭的最小 Server 环境（假上游对所有
// 路径回 200 固定正文；缓存实例从 Server 的 cache.Manager 取真实生效实例，用于断言锁表）。
type partLockFixture struct {
	upstream *httptest.Server
	s        *Server
	disk     *cache.Cache
}

func newPartLockFixture(t *testing.T) *partLockFixture {
	t.Helper()
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/octet-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("lock-growth-body"))
	}))
	t.Cleanup(upstream.Close)

	cacheDir := t.TempDir()
	cfg := config.Default()
	cfg.Cache.Path = cacheDir
	cfg.Cache.Enabled = true
	prefetchOff := false
	cfg.DockerPrefetchEnabled = &prefetchOff
	chunkOff := false
	cfg.ChunkedDownloadEnabled = &chunkOff
	resumeOn := true
	cfg.DockerPartialResumeEnabled = &resumeOn
	templates := []config.URLRedirectItem{{Template: upstream.URL + "/$http.server.header.full_url_no_server"}}
	cfg.DomainRules = []config.DomainRule{{
		Name:        "part-lock-growth",
		Match:       `http://part-lock-growth\.example\.com:5480/`,
		URLRedirect: &templates,
	}}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate() 意外报错: %v", err)
	}
	caches := cache.NewManager(context.Background())
	s, err := New(cfg, caches, quietLogger())
	if err != nil {
		t.Fatalf("New() 意外报错: %v", err)
	}
	// 测试 digest 常量与固定正文无关：放开写缓存摘要强校验以覆盖成功写缓存 + 清理半截路径
	s.blobDigestVerify = func([]byte, string) (string, bool) { return "", true }

	probeReq := httptest.NewRequest(http.MethodGet,
		"http://part-lock-growth.example.com:5480/web/probe.txt", nil)
	eff := s.cfg.ResolveOptions(probeReq.Host, "web/probe.txt", false)
	disk, derr := s.cacheFor(eff)
	if derr != nil || disk == nil {
		t.Fatalf("获取 Server 生效缓存实例失败: disk=%v err=%v", disk, derr)
	}
	return &partLockFixture{upstream: upstream, s: s, disk: disk}
}

// TestNoPartRequestsDoNotGrowPartLocks 断言非 blob 请求与无半截 blob 请求均不在
// partLocks 中留下条目（请求前后 PartLockCount 恒为 0）。
func TestNoPartRequestsDoNotGrowPartLocks(t *testing.T) {
	fx := newPartLockFixture(t)
	if got := fx.disk.PartLockCount(); got != 0 {
		t.Fatalf("初始 partLocks 条目数 = %d, want 0", got)
	}

	// 1) 非 blob 可缓存 GET：不同 key 各请求一次，零额外开销、零锁表增长
	for i := 0; i < 8; i++ {
		target := "web/page-" + strconv.Itoa(i) + ".txt"
		r := httptest.NewRequest(http.MethodGet,
			"http://part-lock-growth.example.com:5480/"+target, nil)
		r.Host = "part-lock-growth.example.com:5480"
		w := httptest.NewRecorder()
		fx.s.ServeHTTP(w, r)
		if w.Code != http.StatusOK {
			t.Fatalf("非 blob GET %s Code = %d, want %d（body: %s）", target, w.Code, http.StatusOK, w.Body.String())
		}
		if got := fx.disk.PartLockCount(); got != 0 {
			t.Fatalf("非 blob GET %s 后 partLocks 条目数 = %d, want 0（不得按请求 key 增长）", target, got)
		}
	}

	// 2) blob 目标但无半截文件：不同 digest 各请求一次，零锁表增长
	for i := 0; i < 8; i++ {
		digest := "sha256:" + strings.Repeat(strconv.FormatInt(int64(i%10), 16)+"0", 32)
		target := "v2/" + prefetchName + "/blobs/" + digest
		r := httptest.NewRequest(http.MethodGet,
			"http://part-lock-growth.example.com:5480/"+target, nil)
		r.Host = "part-lock-growth.example.com:5480"
		w := httptest.NewRecorder()
		fx.s.ServeHTTP(w, r)
		if w.Code != http.StatusOK {
			t.Fatalf("blob GET %s Code = %d, want %d（body: %s）", target, w.Code, http.StatusOK, w.Body.String())
		}
		if !bytes.Equal(w.Body.Bytes(), []byte("lock-growth-body")) {
			t.Fatalf("blob GET %s body 不符（got %d 字节）", target, w.Body.Len())
		}
		if got := fx.disk.PartLockCount(); got != 0 {
			t.Fatalf("无半截 blob GET %s 后 partLocks 条目数 = %d, want 0（不得按请求 key 增长）", target, got)
		}
	}

	// 3) 预取失败保留半截路径的无半截抓取同样不建锁表条目
	if got := fx.disk.PartLockCount(); got != 0 {
		t.Fatalf("抓取前 partLocks 条目数 = %d, want 0", got)
	}
	needToken := capturePartDeleteToken(fx.disk, "key-without-part")
	if !needToken.captured || needToken.snapshot != nil {
		t.Fatalf("无半截 capturePartDeleteToken 应返回 captured=true snapshot=nil，got %+v", needToken)
	}
	if got := fx.disk.PartLockCount(); got != 0 {
		t.Fatalf("无半截 capturePartDeleteToken 后 partLocks 条目数 = %d, want 0", got)
	}
}
