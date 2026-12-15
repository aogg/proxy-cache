package proxy

// partial_review_test.go —— 毒半截根因修复的复审问题回归：
//   - inode 令牌删除（路径被并发替换时绝不误删新半截）
//   - 非单一候选来源摘要不符不误熔断（仅标记内容可疑）
//   - 好半截 + 坏候选：继续探测其它候选，保留半截并惩罚坏候选、不误熔断好源
//   - 抽样探测请求计数/总请求数可观测（不隐藏探测请求）
//   - 多点随机抽样范围有界且合法
//   - 区间请求 earlyCommit 后安全降级（同起点 206 透传：开区间/带终点/中途失败）
//   - 全部候选探测明确拒绝 Range 时按 invalid 丢弃半截并留痕
//   - 速度感知关闭时内容不符不记录熔断也不输出误导日志
//   - savePartialPartFrom / keepPrefetchPartial 正文 rename 失败保留旧 part/meta

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"proxy-cache/cache"
	"proxy-cache/config"
)

// TestRemovePartIfSameFilePreservesReplacedPart 验证 inode 令牌删除：路径已被并发替换为
// 新 inode 时不得按路径误删新半截/新 meta；只有当前句柄仍是路径指向的 inode 才删除。
func TestRemovePartIfSameFilePreservesReplacedPart(t *testing.T) {
	disk, err := cache.New(t.TempDir())
	if err != nil {
		t.Fatalf("cache.New: %v", err)
	}
	key := "k-remove-same-file"
	writePartWithMeta(t, disk, key, "sha256:old", []byte("old-prefix"), 10, "")
	oldFH, err := os.Open(disk.PartPath(key))
	if err != nil {
		t.Fatalf("打开旧半截失败: %v", err)
	}
	defer oldFH.Close()
	// 并发保存方 rename 替换为新的正确半截 + 新 meta
	newData := []byte("new-good-prefix")
	tmp := disk.PartPath(key) + ".new"
	if err := os.WriteFile(tmp, newData, 0o644); err != nil {
		t.Fatalf("写新半截失败: %v", err)
	}
	if err := os.Rename(tmp, disk.PartPath(key)); err != nil {
		t.Fatalf("替换半截失败: %v", err)
	}
	if disk.RemovePartIfSameFile(key, oldFH) {
		t.Fatal("路径已替换为新 inode 时 RemovePartIfSameFile 不得返回 true")
	}
	got, err := os.ReadFile(disk.PartPath(key))
	if err != nil || !bytes.Equal(got, newData) {
		t.Fatalf("新半截不得被误删（got=%q err=%v）", got, err)
	}
	if _, err := os.Stat(disk.PartMetaPath(key)); err != nil {
		t.Fatalf("新 meta 不得被误删: %v", err)
	}
	newFH, err := os.Open(disk.PartPath(key))
	if err != nil {
		t.Fatalf("打开新半截失败: %v", err)
	}
	defer newFH.Close()
	if !disk.RemovePartIfSameFile(key, newFH) {
		t.Fatal("当前路径仍指向同一 inode 时应删除成功")
	}
	if _, err := os.Stat(disk.PartPath(key)); !os.IsNotExist(err) {
		t.Error("同一 inode 删除后 part 应不存在")
	}
	if _, err := os.Stat(disk.PartMetaPath(key)); !os.IsNotExist(err) {
		t.Error("同一 inode 删除后 meta 应不存在")
	}
	if disk.RemovePartIfSameFile(key, nil) {
		t.Error("nil 句柄不得删除任何文件")
	}
}

// TestBlobNonExclusiveDigestMismatchDoesNotBreakCandidate 非单一候选来源（如续传前缀+
// 上游剩余、多源合并）摘要不符时只删除半截/标记内容可疑并记日志，绝不按 ent.Source
// 误熔断可能正确的上游源。
func TestBlobNonExclusiveDigestMismatchDoesNotBreakCandidate(t *testing.T) {
	fx := newResumeFixture(t, nil)
	fx.s.blobDigestVerify = nil
	content := hubBlobContent(0x91, 4096)
	poison := hubBlobContent(0x92, 4096)
	digest := realDigestOf(content)
	name, target := prefetchName, "v2/"+prefetchName+"/blobs/"+digest
	key := prefetchBlobKey(name, digest)
	r := prefetchBlobTestRequest(name, digest)
	eff := fx.effFor(r, target)
	writePartWithMeta(t, fx.disk, key, digest, content[:1024], 1024, "")
	badURL := "https://bad-non-exclusive.example/v2/x/blobs/" + digest
	ent := &cache.Entry{
		Status:   http.StatusOK,
		Header:   http.Header{"Content-Type": []string{"application/octet-stream"}},
		Body:     poison,
		StoredAt: time.Now(),
		Source:   badURL,
		// 续传路径（前缀+剩余）/多源合并：非单一候选来源
		SourceExclusive: false,
	}
	if res := fx.s.finalizeFetchEntry(r, key, target, ent, eff, fx.disk, dockerLogSourceResume); res.Cached() {
		t.Fatalf("摘要不符不应写缓存（res=%+v）", res)
	}
	if _, err := os.Stat(fx.disk.PartPath(key)); !os.IsNotExist(err) {
		t.Error("摘要不符仍必须删除毒半截")
	}
	if st := fx.s.speed.stateAt(candidateSpeedKey(badURL), time.Now(), eff); st.breaker {
		t.Error("非单一候选来源摘要不符绝不应熔断 ent.Source 候选")
	}
	logs := fx.logBuf.String()
	if !strings.Contains(logs, "非单一候选") || !strings.Contains(logs, "non_exclusive_source") {
		t.Errorf("应留痕非单一候选归因跳过，实际:\n%s", logs)
	}
	if strings.Contains(logs, "候选内容摘要不符，已立即熔断") {
		t.Errorf("不应输出候选熔断日志，实际:\n%s", logs)
	}
}

// serveSliceUpstream 测试辅助：按 Range 回 206 精确切片（支持开/闭区间），无 Range 回 200。
func serveSliceUpstream(t *testing.T, body []byte, onReq func()) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if onReq != nil {
			onReq()
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		rng := r.Header.Get("Range")
		if rng == "" {
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(body)))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(body)
			return
		}
		v := strings.TrimPrefix(strings.TrimSpace(rng), "bytes=")
		first, last, ok := strings.Cut(v, "-")
		if !ok {
			w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
			return
		}
		var start, end int
		if _, err := fmt.Sscanf(strings.TrimSpace(first), "%d", &start); err != nil || start < 0 || start >= len(body) {
			w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", len(body)))
			w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
			return
		}
		end = len(body) - 1
		if s := strings.TrimSpace(last); s != "" {
			if _, err := fmt.Sscanf(s, "%d", &end); err != nil || end < start {
				w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
				return
			}
			if end >= len(body) {
				end = len(body) - 1
			}
		}
		slice := body[start : end+1]
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(body)))
		w.Header().Set("Content-Length", fmt.Sprintf("%d", len(slice)))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(slice)
	}))
	t.Cleanup(srv.Close)
	return srv
}

// TestBlobResumeGoodPartialWithBadCandidate 好半截 + 坏候选：坏候选样本不一致时不得
// 立刻丢弃本地半截，而应继续探测其余候选；好候选匹配后保留半截正常续传，跳过并惩罚
// 坏候选（内容不符熔断），绝不误熔断好源。
func TestBlobResumeGoodPartialWithBadCandidate(t *testing.T) {
	content := hubBlobContent(0x93, 8192)
	poison := hubBlobContent(0x94, 8192)
	digest := realDigestOf(content)
	var badProbe, goodCalls atomic.Int32
	badSrv := serveSliceUpstream(t, poison, func() { badProbe.Add(1) })
	goodSrv := serveSliceUpstream(t, content, func() { goodCalls.Add(1) })

	cacheDir := t.TempDir()
	cfg := config.Default()
	cfg.Cache.Path = cacheDir
	prefetchOff := false
	cfg.DockerPrefetchEnabled = &prefetchOff
	templates := []config.URLRedirectItem{
		{Template: badSrv.URL + "/$http.server.header.full_url_no_server"},
		{Template: goodSrv.URL + "/$http.server.header.full_url_no_server"},
	}
	ruleType := config.RuleTypeDocker
	cfg.DomainRules = []config.DomainRule{{
		Name: "partial-review", Type: ruleType,
		Match:       `http://registry-proxy-cache\.linkease\.net:5480/`,
		URLRedirect: &templates,
	}}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	var logBuf bytes.Buffer
	s, err := New(cfg, cache.NewManager(nil), captureLogger(&logBuf))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	disk, err := cache.New(cacheDir)
	if err != nil {
		t.Fatalf("cache.New: %v", err)
	}
	key := prefetchBlobKey(prefetchName, digest)
	// 半截来源主机设为第三方（非两个候选之一）：好候选一致构成「非来源独立确认」，
	// 才允许惩罚不一致的坏候选（来源主机候选单独一致不能自证，见 I-2）。
	writePartWithMeta(t, disk, key, digest, content[:4096], 4096, "https://origin-third.example")

	w := httptest.NewRecorder()
	req := prefetchBlobTestRequest(prefetchName, digest)
	s.ServeHTTP(w, req)
	if w.Code != http.StatusOK || !bytes.Equal(w.Body.Bytes(), content) {
		t.Fatalf("应由好候选完成续传（code=%d got=%d want=%d）", w.Code, w.Body.Len(), len(content))
	}
	if _, err := os.Stat(disk.PartPath(key)); !os.IsNotExist(err) {
		t.Error("续传完成后半截应删除")
	}
	if e, ok := disk.Get(key); !ok || !bytes.Equal(e.Body, content) {
		t.Error("缓存应为完整正确原文")
	}
	target := "v2/" + prefetchName + "/blobs/" + digest
	eff := cfg.ResolveOptions(req.Host, target, false)
	if !s.speed.stateAt(candidateSpeedKey(badSrv.URL), time.Now(), eff).breaker {
		t.Error("与已证实半截不一致的坏候选应被惩罚熔断")
	}
	if s.speed.stateAt(candidateSpeedKey(goodSrv.URL), time.Now(), eff).breaker {
		t.Error("好候选绝不能被误熔断")
	}
	if badProbe.Load() < 1 || goodCalls.Load() < 2 {
		t.Errorf("坏候选应被探测后跳过、好候选应完成探测+续传（bad=%d good=%d）", badProbe.Load(), goodCalls.Load())
	}
	logs := logBuf.String()
	if !strings.Contains(logs, "跳过并惩罚样本不一致的坏候选") {
		t.Errorf("应留痕跳过并惩罚坏候选，实际:\n%s", logs)
	}
	if strings.Contains(logs, "内容级校验失败，丢弃半截") {
		t.Errorf("好半截不得被误丢弃，实际:\n%s", logs)
	}
}

// TestBlobResumePoisonPartialSourceSelfProofDoesNotBreakGoodCandidates（I-2 反向回归）：
// 毒半截来自候选 X（meta.SourceHost=X）；探测好候选 G1/G2 与毒半截不一致；最后来源
// 主机候选 X 返回与毒半截相同的毒字节（prefixProbeMatch 自证）。必须：判定本地半截
// 不可信并丢弃、干净全量回源返回正确原文；绝不惩罚/熔断不一致的好候选 G1/G2，也绝不
// 用 X 续传把毒内容发给客户端。
func TestBlobResumePoisonPartialSourceSelfProofDoesNotBreakGoodCandidates(t *testing.T) {
	content := hubBlobContent(0xb1, 8192)
	poison := hubBlobContent(0xb2, 8192)
	digest := realDigestOf(content)
	var good1Calls, good2Calls atomic.Int32
	var badRangeCalls atomic.Int32
	good1Srv := serveSliceUpstream(t, content, func() { good1Calls.Add(1) })
	good2Srv := serveSliceUpstream(t, content, func() { good2Calls.Add(1) })
	badSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rng := r.Header.Get("Range")
		if rng == "" {
			// 干净全量回源阶段坏源不可用：让干净回源落到好候选，避免把测试变成全量毒源测试
			http.Error(w, "bad source unavailable for full fetch", http.StatusServiceUnavailable)
			return
		}
		// 闭区间 = 前缀抽样探测（返回与毒半截一致的毒字节自证）；开区间 = 业务续传请求
		if strings.HasSuffix(strings.TrimSpace(rng), "-") {
			badRangeCalls.Add(1)
		}
		start, end := resumeParseClosedRange(rng, len(poison))
		if start < 0 {
			start = resumeParseRangeStart(rng)
			end = int64(len(poison)) - 1
		}
		slice := poison[start : end+1]
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(poison)))
		w.Header().Set("Content-Length", fmt.Sprintf("%d", len(slice)))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(slice)
	}))
	t.Cleanup(badSrv.Close)

	cacheDir := t.TempDir()
	cfg := config.Default()
	cfg.Cache.Path = cacheDir
	prefetchOff := false
	cfg.DockerPrefetchEnabled = &prefetchOff
	templates := []config.URLRedirectItem{
		{Template: good1Srv.URL + "/$http.server.header.full_url_no_server"},
		{Template: good2Srv.URL + "/$http.server.header.full_url_no_server"},
		{Template: badSrv.URL + "/$http.server.header.full_url_no_server"},
	}
	cfg.DomainRules = []config.DomainRule{{
		Name: "partial-review-poison-source", Type: config.RuleTypeDocker,
		Match:       `http://registry-proxy-cache\.linkease\.net:5480/`,
		URLRedirect: &templates,
	}}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	var logBuf bytes.Buffer
	s, err := New(cfg, cache.NewManager(nil), captureLogger(&logBuf))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	s.blobDigestVerify = nil
	disk, err := cache.New(cacheDir)
	if err != nil {
		t.Fatalf("cache.New: %v", err)
	}
	key := prefetchBlobKey(prefetchName, digest)
	writePartWithMeta(t, disk, key, digest, poison[:4096], 4096, partSourceHost(badSrv.URL))

	w := httptest.NewRecorder()
	req := prefetchBlobTestRequest(prefetchName, digest)
	s.ServeHTTP(w, req)
	if w.Code != http.StatusOK || !bytes.Equal(w.Body.Bytes(), content) {
		t.Fatalf("毒半截应被丢弃并干净回源返回正确原文（code=%d got=%d want=%d）", w.Code, w.Body.Len(), len(content))
	}
	if _, err := os.Stat(disk.PartPath(key)); !os.IsNotExist(err) {
		t.Error("仅来源主机候选自证一致时本地毒半截应被丢弃")
	}
	if e, ok := disk.Get(key); !ok || !bytes.Equal(e.Body, content) {
		t.Error("干净回源后缓存应为完整正确原文")
	}
	target := "v2/" + prefetchName + "/blobs/" + digest
	eff := cfg.ResolveOptions(req.Host, target, false)
	if s.speed.stateAt(candidateSpeedKey(good1Srv.URL), time.Now(), eff).breaker {
		t.Error("好候选 G1 绝不能因毒半截自证被误熔断")
	}
	if s.speed.stateAt(candidateSpeedKey(good2Srv.URL), time.Now(), eff).breaker {
		t.Error("好候选 G2 绝不能因毒半截自证被误熔断")
	}
	if badRangeCalls.Load() != 0 {
		t.Errorf("来源主机候选自证一致时不得用它发业务续传 Range（got %d 次）", badRangeCalls.Load())
	}
	if good1Calls.Load() < 1 || good2Calls.Load() < 1 {
		t.Errorf("两个好候选都应参与前缀抽样对账（good1=%d good2=%d）", good1Calls.Load(), good2Calls.Load())
	}
	logs := logBuf.String()
	if !strings.Contains(logs, "内容级校验失败") || !strings.Contains(logs, "仅来源主机候选自证一致") {
		t.Errorf("应留痕仅来源主机候选自证一致判定本地半截不可信，实际:\n%s", logs)
	}
	if strings.Contains(logs, "跳过并惩罚") {
		t.Errorf("未获独立确认时不得惩罚任何候选，实际:\n%s", logs)
	}
}

// TestPrefixProbeNon206StatusClassification（I-3）：前缀抽样探测仅把 200/416 判为
// rangeRejected（明确拒绝 Range → invalid）；401/403/404/429/5xx 等其余非 206 判
// prefixProbeFailed（无内容结论，不置 invalid、不删半截）。
func TestPrefixProbeNon206StatusClassification(t *testing.T) {
	data := hubBlobContent(0xb3, 2048)
	cases := []struct {
		status int
		want   prefixProbeVerdict
	}{
		{http.StatusOK, prefixProbeRangeRejected},
		{http.StatusRequestedRangeNotSatisfiable, prefixProbeRangeRejected},
		{http.StatusUnauthorized, prefixProbeFailed},
		{http.StatusForbidden, prefixProbeFailed},
		{http.StatusNotFound, prefixProbeFailed},
		{http.StatusTooManyRequests, prefixProbeFailed},
		{http.StatusInternalServerError, prefixProbeFailed},
		{http.StatusServiceUnavailable, prefixProbeFailed},
	}
	for _, tc := range cases {
		t.Run(fmt.Sprintf("status=%d", tc.status), func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.status)
				if tc.status == http.StatusOK {
					_, _ = w.Write(data)
				}
			}))
			t.Cleanup(srv.Close)
			s := newPartialTestServer(t)
			req := httptest.NewRequest(http.MethodGet, "http://example.test/v2/demo/app/blobs/sha256:aa", nil)
			cand := candidate{url: srv.URL + "/blob"}
			samples := []prefixSample{{off: 0, data: data}}
			verdict, requests := s.probePrefixSamplesAgainstCandidate(context.Background(), req, cand, config.Options{}, samples, int64(len(data)))
			if verdict != tc.want {
				t.Fatalf("status=%d verdict=%v, want %v", tc.status, verdict, tc.want)
			}
			if requests != 1 {
				t.Errorf("probe requests = %d, want 1", requests)
			}
		})
	}
}

// TestBlobResumeProbeTransientNon206KeepsPartial（I-3 集成）：多候选中单个镜像临时
// 503/404 不构成明确拒绝 Range，不置 invalid、不删其它候选可复用的大半截；全部候选探测
// 失败时半截保留（等下次重试），日志不得出现「上游明确拒绝按断点续传」丢弃结论。
func TestBlobResumeProbeTransientNon206KeepsPartial(t *testing.T) {
	content := hubBlobContent(0xb4, 8192)
	digest := realDigestOf(content)
	var hits atomic.Int32
	unavailable := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(unavailable.Close)
	unavailable2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	}))
	t.Cleanup(unavailable2.Close)

	cacheDir := t.TempDir()
	cfg := config.Default()
	cfg.Cache.Path = cacheDir
	prefetchOff := false
	cfg.DockerPrefetchEnabled = &prefetchOff
	templates := []config.URLRedirectItem{
		{Template: unavailable.URL + "/$http.server.header.full_url_no_server"},
		{Template: unavailable2.URL + "/$http.server.header.full_url_no_server"},
	}
	cfg.DomainRules = []config.DomainRule{{
		Name: "partial-review-i3", Type: config.RuleTypeDocker,
		Match:       `http://registry-proxy-cache\.linkease\.net:5480/`,
		URLRedirect: &templates,
	}}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	var logBuf bytes.Buffer
	s, err := New(cfg, cache.NewManager(nil), captureLogger(&logBuf))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	s.blobDigestVerify = nil
	disk, err := cache.New(cacheDir)
	if err != nil {
		t.Fatalf("cache.New: %v", err)
	}
	key := prefetchBlobKey(prefetchName, digest)
	writePartWithMeta(t, disk, key, digest, content[:4096], 4096, "")
	// 两个候选探测分别遇到临时 503/404：均不构成明确拒绝 Range（非 200/416），不置
	// invalid；干净全量也失败 → 已 commit 的响应截断，但大半截必须保留供下次重试。
	w := httptest.NewRecorder()
	s.ServeHTTP(w, prefetchBlobTestRequest(prefetchName, digest))
	if hits.Load() == 0 {
		t.Fatal("测试自检：503 上游应至少被探测")
	}
	if _, err := os.Stat(disk.PartPath(key)); err != nil {
		t.Errorf("探测遇到临时 503/404 不应置 invalid 删除大半截（stat err=%v）", err)
	}
	logs := logBuf.String()
	if strings.Contains(logs, "半截将按不可复用丢弃") {
		t.Errorf("临时 503/404 不应产生明确拒绝 Range 的丢弃留痕，实际:\n%s", logs)
	}
	if !strings.Contains(logs, "半截前缀内容校验探测失败") {
		t.Errorf("应留痕探测失败，实际:\n%s", logs)
	}
}

// TestBlobResumeMatchedProbeClearsInvalid（I-4）：前候选探测明确拒绝 Range（200/416）
// 置 invalid，后候选前缀样本 match 证实半截一致但续传请求失败——返回 invalid 必须被
// matchedProbe 清掉，调用方不得删除刚被对账证实的半截。
func TestBlobResumeMatchedProbeClearsInvalid(t *testing.T) {
	content := hubBlobContent(0xb5, 8192)
	digest := realDigestOf(content)
	half := 4096
	// 候选 A：对探测 Range 回 200 全量（明确拒绝 → invalid）；对全量 GET 回 503
	aSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Range") != "" {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(aSrv.Close)
	// 候选 B：探测闭区间回正确 206 样本（match 证实半截一致）；业务续传开区间回 503
	var bCalls atomic.Int32
	bSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		bCalls.Add(1)
		rng := r.Header.Get("Range")
		if rng == "" {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		if strings.HasSuffix(strings.TrimSpace(rng), "-") {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		start, end := resumeParseClosedRange(rng, len(content))
		if start < 0 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		slice := content[start : end+1]
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(content)))
		w.Header().Set("Content-Length", fmt.Sprintf("%d", len(slice)))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(slice)
	}))
	t.Cleanup(bSrv.Close)

	cacheDir := t.TempDir()
	cfg := config.Default()
	cfg.Cache.Path = cacheDir
	prefetchOff := false
	cfg.DockerPrefetchEnabled = &prefetchOff
	tpl := []config.URLRedirectItem{
		{Template: aSrv.URL + "/$http.server.header.full_url_no_server"},
		{Template: bSrv.URL + "/$http.server.header.full_url_no_server"},
	}
	cfg.DomainRules = []config.DomainRule{{
		Name: "partial-review-i4", Type: config.RuleTypeDocker,
		Match:       `http://registry-proxy-cache\.linkease\.net:5480/`,
		URLRedirect: &tpl,
	}}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	var logBuf bytes.Buffer
	s, err := New(cfg, cache.NewManager(nil), captureLogger(&logBuf))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	s.blobDigestVerify = nil
	disk, err := cache.New(cacheDir)
	if err != nil {
		t.Fatalf("cache.New: %v", err)
	}
	key := prefetchBlobKey(prefetchName, digest)
	writePartWithMeta(t, disk, key, digest, content[:half], int64(half), "")

	w := httptest.NewRecorder()
	s.ServeHTTP(w, prefetchBlobTestRequest(prefetchName, digest))
	// 匹配过半截但续传失败 + 干净全量也失败（两候选全量 503）→ 响应截断，但已证实
	// 一致的半截必须保留（invalid 被 matchedProbe 清掉）
	if _, err := os.Stat(disk.PartPath(key)); err != nil {
		t.Errorf("matchedProbe 为真时不得删除已获抽样证实的半截（stat err=%v）", err)
	}
	if bCalls.Load() < 2 {
		t.Errorf("候选 B 应完成探测 match + 业务续传尝试（calls=%d）", bCalls.Load())
	}
	if strings.Contains(logBuf.String(), "半截将按不可复用丢弃") {
		t.Errorf("matchedProbe 为真时不应输出按不可复用丢弃日志，实际:\n%s", logBuf.String())
	}
}

// TestFinalizeDoesNotDeleteConcurrentlyReplacedPartial（I-5）：finalizeFetchEntry 删除
// 半截前按身份令牌核对（PartLock 内）：resume 传校验句柄 inode 令牌；client/prefetch
// 传下载开始前抓取的 inode+长度+meta 快照。并发保存方替换为新半截时绝不误删；快照
// 对应的原半截未变时才删除。
func TestFinalizeDoesNotDeleteConcurrentlyReplacedPartial(t *testing.T) {
	fx := newResumeFixture(t, nil)
	fx.s.blobDigestVerify = nil
	content := hubBlobContent(0xb6, 4096)
	poison := hubBlobContent(0xb7, 4096)
	digest := realDigestOf(content)
	target := "v2/" + prefetchName + "/blobs/" + digest
	key := prefetchBlobKey(prefetchName, digest)
	r := prefetchBlobTestRequest(prefetchName, digest)
	eff := fx.effFor(r, target)
	mkPoisonEntry := func(tgt string) *cache.Entry {
		h := http.Header{}
		h.Set("Content-Type", "application/octet-stream")
		return &cache.Entry{Status: http.StatusOK, Header: h, Body: poison, StoredAt: time.Now()}
	}
	replacePart := func(disk *cache.Cache, k, dgst string, data []byte) {
		t.Helper()
		tmp := disk.PartPath(k) + ".replaced"
		if err := os.WriteFile(tmp, data, 0o644); err != nil {
			t.Fatalf("写替换半截失败: %v", err)
		}
		if err := os.Rename(tmp, disk.PartPath(k)); err != nil {
			t.Fatalf("替换半截 rename 失败: %v", err)
		}
		sum := sha256.Sum256(data)
		if err := disk.WritePartMeta(k, cache.PartMeta{
			Version: cache.PartMetaVersion, Key: k, Digest: dgst,
			Size: int64(len(data)), SHA256: hex.EncodeToString(sum[:]),
		}); err != nil {
			t.Fatalf("写新 meta 失败: %v", err)
		}
	}

	t.Run("resume文件令牌路径已替换不误删", func(t *testing.T) {
		writePartWithMeta(t, fx.disk, key, digest, content[:1024], 1024, "")
		oldFH, err := os.Open(fx.disk.PartPath(key))
		if err != nil {
			t.Fatalf("打开旧半截失败: %v", err)
		}
		defer oldFH.Close()
		newData := content[:2048]
		replacePart(fx.disk, key, digest, newData)
		if res := fx.s.finalizeFetchEntry(r, key, target, mkPoisonEntry(target), eff, fx.disk, dockerLogSourceResume, partTokenForFile(oldFH)); res.Cached() {
			t.Fatalf("毒内容不应写缓存（res=%+v）", res)
		}
		got, err := os.ReadFile(fx.disk.PartPath(key))
		if err != nil || !bytes.Equal(got, newData) {
			t.Fatalf("并发替换的新半截不得被 finalize 按路径误删（got=%d want=%d err=%v）", len(got), len(newData), err)
		}
	})

	t.Run("clientPrefetch快照为无时不删新半截", func(t *testing.T) {
		name2 := prefetchName + "2"
		target2 := "v2/" + name2 + "/blobs/" + digest
		key2 := prefetchBlobKey(name2, digest)
		r2 := prefetchBlobTestRequest(name2, digest)
		eff2 := fx.effFor(r2, target2)
		ok := capturePartDeleteToken(fx.disk, key2) // 开始时无半截
		newData := content[:1536]
		writePartWithMeta(t, fx.disk, key2, digest, newData, int64(len(newData)), "")
		if res := fx.s.finalizeFetchEntry(r2, key2, target2, mkPoisonEntry(target2), eff2, fx.disk, dockerLogSourcePrefetch, ok); res.Cached() {
			t.Fatalf("毒内容不应写缓存（res=%+v）", res)
		}
		got, err := os.ReadFile(fx.disk.PartPath(key2))
		if err != nil || !bytes.Equal(got, newData) {
			t.Fatalf("下载期间并发保存的新半截不得被误删（got=%d want=%d err=%v）", len(got), len(newData), err)
		}
	})

	t.Run("快照对应原半截未变才删除", func(t *testing.T) {
		name3 := prefetchName + "3"
		target3 := "v2/" + name3 + "/blobs/" + digest
		key3 := prefetchBlobKey(name3, digest)
		r3 := prefetchBlobTestRequest(name3, digest)
		eff3 := fx.effFor(r3, target3)
		oldData := content[:1024]
		writePartWithMeta(t, fx.disk, key3, digest, oldData, int64(len(oldData)), "")
		tok := capturePartDeleteToken(fx.disk, key3)
		if res := fx.s.finalizeFetchEntry(r3, key3, target3, mkPoisonEntry(target3), eff3, fx.disk, dockerLogSourceClient, tok); res.Cached() {
			t.Fatalf("毒内容不应写缓存（res=%+v）", res)
		}
		if _, err := os.Stat(fx.disk.PartPath(key3)); !os.IsNotExist(err) {
			t.Error("身份未变的原半截在摘要不符时应被删除")
		}
	})

	t.Run("同inode被并发追加改写不误删", func(t *testing.T) {
		name4 := prefetchName + "4"
		target4 := "v2/" + name4 + "/blobs/" + digest
		key4 := prefetchBlobKey(name4, digest)
		r4 := prefetchBlobTestRequest(name4, digest)
		eff4 := fx.effFor(r4, target4)
		oldData := content[:1024]
		writePartWithMeta(t, fx.disk, key4, digest, oldData, int64(len(oldData)), "")
		tok := capturePartDeleteToken(fx.disk, key4)
		f, err := os.OpenFile(fx.disk.PartPath(key4), os.O_WRONLY|os.O_APPEND, 0o644)
		if err != nil {
			t.Fatalf("打开半截追加失败: %v", err)
		}
		_, _ = f.Write(content[1024:2048])
		_ = f.Close()
		if res := fx.s.finalizeFetchEntry(r4, key4, target4, mkPoisonEntry(target4), eff4, fx.disk, dockerLogSourceClient, tok); res.Cached() {
			t.Fatalf("毒内容不应写缓存（res=%+v）", res)
		}
		got, err := os.ReadFile(fx.disk.PartPath(key4))
		if err != nil || len(got) != 2048 {
			t.Errorf("同 inode 被并发追加改写后半截不得被误删（got=%d err=%v）", len(got), err)
		}
	})
}

// TestBlobProbeRequestCountObservable 抽样探测请求真实计数可观测：业务续传 1 次 +
// 探测请求按采样点数（多点抽样）全部计入总请求数，并输出 probe_requests 日志字段；
// 测试不把探测请求隐藏在业务计数之外。
func TestBlobProbeRequestCountObservable(t *testing.T) {
	fx := newResumeFixture(t, nil)
	fx.s.blobDigestVerify = nil
	content := hubBlobContent(0x95, 40000)
	digest := realDigestOf(content)
	fx.reg.setContent(digest, content)
	key := prefetchBlobKey(prefetchName, digest)
	const partSize = 20000
	writePartWithMeta(t, fx.disk, key, digest, content[:partSize], partSize, "")

	w := httptest.NewRecorder()
	fx.s.ServeHTTP(w, prefetchBlobTestRequest(prefetchName, digest))
	if w.Code != http.StatusOK || !bytes.Equal(w.Body.Bytes(), content) {
		t.Fatalf("续传失败 code=%d got=%d want=%d", w.Code, w.Body.Len(), len(content))
	}
	wantProbes := len(prefixSampleRanges(partSize))
	if wantProbes < 3 {
		t.Fatalf("大前缀应多点抽样（got %d 点）", wantProbes)
	}
	if got := fx.reg.probeCalls(digest); got != wantProbes {
		t.Errorf("抽样探测请求数 = %d, want %d", got, wantProbes)
	}
	if got := fx.reg.rec.calls(digest); got != 1 {
		t.Errorf("业务续传请求数 = %d, want 1", got)
	}
	if got, want := fx.reg.totalCalls(digest), 1+wantProbes; got != want {
		t.Errorf("真实 blob 总请求数 = %d, want %d（业务 1 + 探测 %d）", got, want, wantProbes)
	}
	if logs := fx.logBuf.String(); !strings.Contains(logs, fmt.Sprintf("probe_requests=%d", wantProbes)) {
		t.Errorf("命中日志应包含 probe_requests=%d，实际:\n%s", wantProbes, logs)
	}
}

// TestPrefixSampleRangesBoundedAndValid 多点随机抽样上限与合法性：采样点数 <=
// partProbeMaxSamples、单点 <=partSampleWindow（小前缀全量单点除外）、总字节 <=16KB、
// 区间均落在前缀内且大前缀覆盖首尾与内点。
func TestPrefixSampleRangesBoundedAndValid(t *testing.T) {
	sizes := []int64{1, 100, partSampleWindow, 2 * partSampleWindow, 2*partSampleWindow + 1,
		3 * partSampleWindow, 4 * partSampleWindow, 123456, 1 << 20}
	for _, size := range sizes {
		ranges := prefixSampleRanges(size)
		if len(ranges) == 0 || len(ranges) > partProbeMaxSamples {
			t.Fatalf("size=%d 采样点数 = %d，超出 [1,%d]", size, len(ranges), partProbeMaxSamples)
		}
		var total int64
		for _, rg := range ranges {
			if rg.start < 0 || rg.end < rg.start || rg.end >= size {
				t.Fatalf("size=%d 采样区间越界: %+v", size, rg)
			}
			n := rg.end - rg.start + 1
			if n > partSampleWindow && size > 2*partSampleWindow {
				t.Fatalf("size=%d 单点采样 %d 字节超过窗口上限 %d", size, n, partSampleWindow)
			}
			total += n
		}
		if total > int64(partProbeMaxSamples*partSampleWindow) {
			t.Fatalf("size=%d 采样总字节 %d 超过上限 %d", size, total, partProbeMaxSamples*partSampleWindow)
		}
		if size > 2*partSampleWindow {
			if ranges[0].start != 0 || ranges[len(ranges)-1].end != size-1 {
				t.Fatalf("size=%d 大前缀采样应覆盖首尾，实际 %+v", size, ranges)
			}
			if size >= 4*partSampleWindow && len(ranges) < 3 {
				t.Fatalf("size=%d 应包含内点采样多点，实际 %d 点", size, len(ranges))
			}
		}
	}
}

// TestBlobPoisonPartialRangeEarlyCommitFallback 区间请求 + 毒半截 + manifest 已知总长
// （earlyCommit=true）：响应头已 commit 206 后安全降级为「直接从上游同起点 206 透传」，
// 覆盖开区间 / 带终点 / 降级中途失败三种情况。
func TestBlobPoisonPartialRangeEarlyCommitFallback(t *testing.T) {
	content := hubBlobContent(0x96, 8192)
	poison := hubBlobContent(0x97, 4096)
	digest := realDigestOf(content)
	cases := []struct {
		name        string
		start       int
		end         int // <0 表示开区间
		abortAt     int
		wantBody    []byte
		wantCR      string
		wantLog     string
		wantNoCache bool
	}{
		{
			name: "开区间同起点206透传", start: 1024, end: -1,
			wantBody: content[1024:],
			wantCR:   fmt.Sprintf("bytes 1024-%d/%d", len(content)-1, len(content)),
			wantLog:  "已 commit 的 206 响应改为直接从上游同起点区间透传",
		},
		{
			name: "带终点区间206透传", start: 1024, end: 3071,
			wantBody: content[1024:3072],
			wantCR:   fmt.Sprintf("bytes 1024-3071/%d", len(content)),
			wantLog:  "已 commit 的 206 响应改为直接从上游同起点区间透传",
		},
		{
			name: "降级中途失败截断", start: 1024, end: -1, abortAt: 512,
			wantBody:    content[1024 : 1024+512],
			wantCR:      fmt.Sprintf("bytes 1024-%d/%d", len(content)-1, len(content)),
			wantLog:     "区间安全降级读上游失败",
			wantNoCache: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fx := newResumeFixture(t, nil)
			fx.s.blobDigestVerify = nil
			fx.reg.setContent(digest, content)
			fx.setManifestSize(digest, int64(len(content))) // earlyCommit=true（区间+总长已知）
			if tc.abortAt > 0 {
				fx.reg.setRangeAbort(digest, tc.abortAt)
			}
			key := prefetchBlobKey(prefetchName, digest)
			writePartWithMeta(t, fx.disk, key, digest, poison, int64(len(poison)), "")
			r := prefetchBlobTestRequest(prefetchName, digest)
			rangeHdr := fmt.Sprintf("bytes=%d-", tc.start)
			if tc.end >= 0 {
				rangeHdr = fmt.Sprintf("bytes=%d-%d", tc.start, tc.end)
			}
			r.Header.Set("Range", rangeHdr)
			w := httptest.NewRecorder()
			fx.s.ServeHTTP(w, r)
			if w.Code != http.StatusPartialContent {
				t.Fatalf("Code = %d, want 206, body: %s", w.Code, w.Body.String())
			}
			if got := w.Header().Get("Content-Range"); got != tc.wantCR {
				t.Errorf("Content-Range = %q, want %q", got, tc.wantCR)
			}
			if got := w.Body.Bytes(); !bytes.Equal(got, tc.wantBody) {
				t.Errorf("body 长度 = %d, want %d", len(got), len(tc.wantBody))
			}
			if _, err := os.Stat(fx.disk.PartPath(key)); !os.IsNotExist(err) {
				t.Error("毒半截应已丢弃")
			}
			if tc.wantNoCache {
				if _, ok := fx.disk.Get(key); ok {
					t.Error("降级中途失败不应写缓存")
				}
			}
			if logs := fx.logBuf.String(); !strings.Contains(logs, tc.wantLog) {
				t.Errorf("应留痕 %q，实际:\n%s", tc.wantLog, logs)
			}
		})
	}
}

// TestBlobAllCandidatesRejectProbeRangeDiscardsPartial 候选对抽样探测 Range 明确回非
// 206（200）：按 invalid 语义丢弃半截（即使后续干净回源成功也不得保留反复探测）。
func TestBlobAllCandidatesRejectProbeRangeDiscardsPartial(t *testing.T) {
	fx := newResumeFixture(t, nil)
	fx.s.blobDigestVerify = nil
	content := hubBlobContent(0x98, 8192)
	digest := realDigestOf(content)
	fx.reg.setContent(digest, content)
	fx.reg.setIgnore(digest) // 对 Range 一律回 200 全量（明确不支持 Range）
	key := prefetchBlobKey(prefetchName, digest)
	writePartWithMeta(t, fx.disk, key, digest, content[:4096], 4096, "")

	w := httptest.NewRecorder()
	fx.s.ServeHTTP(w, prefetchBlobTestRequest(prefetchName, digest))
	if w.Code != http.StatusOK || !bytes.Equal(w.Body.Bytes(), content) {
		t.Fatalf("干净全量回源应返回正确原文 code=%d got=%d", w.Code, w.Body.Len())
	}
	if _, err := os.Stat(fx.disk.PartPath(key)); !os.IsNotExist(err) {
		t.Error("全部候选明确拒绝 Range 时半截应按 invalid 丢弃")
	}
	logs := fx.logBuf.String()
	if !strings.Contains(logs, "上游明确拒绝按断点续传") {
		t.Errorf("应留痕上游明确拒绝按断点续传，实际:\n%s", logs)
	}
	if !strings.Contains(logs, "200/416") && !strings.Contains(logs, "明确拒绝按断点续传") {
		t.Errorf("应留痕探测阶段明确拒绝 Range（200/416），实际:\n%s", logs)
	}
}

// TestNoteCandidateContentFailureRespectsSpeedAwareOff 关闭速度感知时 noteCandidateContentFailure
// 提前返回：不记录熔断状态，也不输出误导性的「已立即熔断」日志；开启时才熔断。
func TestNoteCandidateContentFailureRespectsSpeedAwareOff(t *testing.T) {
	fx := newResumeFixture(t, nil)
	target := "v2/" + prefetchName + "/blobs/" + prefetchDigestLayer1
	r := prefetchBlobTestRequest(prefetchName, prefetchDigestLayer1)
	candURL := "https://bad-speed-off.example/v2/x/blobs/" + prefetchDigestLayer1

	effOff := fx.effFor(r, target)
	effOff.URLRedirectSpeedAware = false
	fx.s.noteCandidateContentFailure(candURL, effOff, "sha256:bad")
	if st := fx.s.speed.stateAt(candidateSpeedKey(candURL), time.Now(), effOff); st.breaker {
		t.Error("关闭速度感知时不应记录熔断")
	}
	if logs := fx.logBuf.String(); strings.Contains(logs, "已立即熔断") {
		t.Errorf("关闭速度感知时不得输出已熔断的误导日志:\n%s", logs)
	}

	effOn := fx.effFor(r, target)
	effOn.URLRedirectSpeedAware = true
	fx.s.noteCandidateContentFailure(candURL, effOn, "sha256:bad")
	if st := fx.s.speed.stateAt(candidateSpeedKey(candURL), time.Now(), effOn); !st.breaker {
		t.Error("开启速度感知时内容不符应记录熔断")
	}
}

// TestPartRenameFailurePreservesOldPartialAndMeta 正文 rename 失败保留旧 part/meta（不丢
// 旧好进度）；无旧 part 时按 fail-closed 回收新 meta，不留下失配半截。
func TestPartRenameFailurePreservesOldPartialAndMeta(t *testing.T) {
	s := newPartialTestServer(t)
	origRename := s.partRenameHook()
	digest := "sha256:rename-failure-test"

	t.Run("save旧半截保留", func(t *testing.T) {
		disk, err := cache.New(t.TempDir())
		if err != nil {
			t.Fatalf("cache.New: %v", err)
		}
		key := "k-save-rename-fail-old"
		old := hubBlobContent(0xa1, 1024)
		if !s.savePartialPart(disk, key, old, dockerLogInfo{digest: digest}) {
			t.Fatal("旧半截首次保存失败")
		}
		oldMeta, err := disk.ReadPartMeta(key)
		if err != nil {
			t.Fatalf("读旧 meta 失败: %v", err)
		}
		s.SetPartRenameForTest(func(oldpath, newpath string) error { return errors.New("injected rename failure") })
		newData := hubBlobContent(0xa2, 2048)
		if s.savePartialPart(disk, key, newData, dockerLogInfo{digest: digest}) {
			t.Fatal("rename 失败不应算新半截保留成功")
		}
		got, err := os.ReadFile(disk.PartPath(key))
		if err != nil || !bytes.Equal(got, old) {
			t.Fatalf("旧半截应原样保留（got=%d want=%d err=%v）", len(got), len(old), err)
		}
		meta, err := disk.ReadPartMeta(key)
		if err != nil {
			t.Fatalf("旧 meta 应保留: %v", err)
		}
		if meta.Size != oldMeta.Size || meta.SHA256 != oldMeta.SHA256 || meta.Digest != oldMeta.Digest {
			t.Errorf("旧 meta 应原样恢复，got=%+v want=%+v", meta, oldMeta)
		}
	})

	t.Run("save无旧半截回收meta", func(t *testing.T) {
		disk, err := cache.New(t.TempDir())
		if err != nil {
			t.Fatalf("cache.New: %v", err)
		}
		key := "k-save-rename-fail-none"
		s.SetPartRenameForTest(func(oldpath, newpath string) error { return errors.New("injected rename failure") })
		if s.savePartialPart(disk, key, hubBlobContent(0xa3, 1024), dockerLogInfo{digest: digest}) {
			t.Fatal("rename 失败不应算保留成功")
		}
		if _, err := os.Stat(disk.PartPath(key)); !os.IsNotExist(err) {
			t.Error("无旧半截时 rename 失败不得留下新 part")
		}
		if _, err := os.Stat(disk.PartMetaPath(key)); !os.IsNotExist(err) {
			t.Error("无旧半截时 rename 失败必须回收新 meta（fail-closed）")
		}
	})

	t.Run("prefetch旧半截保留", func(t *testing.T) {
		s.SetPartRenameForTest(origRename)
		disk, err := cache.New(t.TempDir())
		if err != nil {
			t.Fatalf("cache.New: %v", err)
		}
		key := "k-prefetch-rename-fail-old"
		old := hubBlobContent(0xa4, 1024)
		if !s.savePartialPart(disk, key, old, dockerLogInfo{digest: digest}) {
			t.Fatal("旧半截首次保存失败")
		}
		oldMeta, err := disk.ReadPartMeta(key)
		if err != nil {
			t.Fatalf("读旧 meta 失败: %v", err)
		}
		tmp, err := os.CreateTemp(disk.Dir(), "tmp-prefetch-*")
		if err != nil {
			t.Fatalf("建临时文件失败: %v", err)
		}
		newData := hubBlobContent(0xa5, 2048)
		if _, err := tmp.Write(newData); err != nil {
			t.Fatalf("写临时文件失败: %v", err)
		}
		_ = tmp.Close()
		s.SetPartRenameForTest(func(oldpath, newpath string) error { return errors.New("injected rename failure") })
		s.keepPrefetchPartial(disk, key, tmp.Name(), int64(len(newData)), dockerLogInfo{digest: digest})
		got, err := os.ReadFile(disk.PartPath(key))
		if err != nil || !bytes.Equal(got, old) {
			t.Fatalf("预取改名失败旧半截应原样保留（got=%d want=%d err=%v）", len(got), len(old), err)
		}
		meta, err := disk.ReadPartMeta(key)
		if err != nil {
			t.Fatalf("预取改名失败旧 meta 应保留: %v", err)
		}
		if meta.Size != oldMeta.Size || meta.SHA256 != oldMeta.SHA256 {
			t.Errorf("预取改名失败旧 meta 应原样恢复，got=%+v want=%+v", meta, oldMeta)
		}
		if _, err := os.Stat(tmp.Name()); err != nil {
			t.Errorf("预取改名失败临时文件应留给调用方清理: %v", err)
		}
	})
	t.Run("prefetch无旧半截回收meta", func(t *testing.T) {
		s.SetPartRenameForTest(origRename)
		disk, err := cache.New(t.TempDir())
		if err != nil {
			t.Fatalf("cache.New: %v", err)
		}
		key := "k-prefetch-rename-fail-none"
		tmp, err := os.CreateTemp(disk.Dir(), "tmp-prefetch-*")
		if err != nil {
			t.Fatalf("建临时文件失败: %v", err)
		}
		data := hubBlobContent(0xa7, 1024)
		if _, err := tmp.Write(data); err != nil {
			t.Fatalf("写临时文件失败: %v", err)
		}
		_ = tmp.Close()
		s.SetPartRenameForTest(func(oldpath, newpath string) error { return errors.New("injected rename failure") })
		s.keepPrefetchPartial(disk, key, tmp.Name(), int64(len(data)), dockerLogInfo{digest: digest})
		if _, err := os.Stat(disk.PartPath(key)); !os.IsNotExist(err) {
			t.Error("prefetch 无旧半截 rename 失败不得留下新 part")
		}
		if _, err := os.Stat(disk.PartMetaPath(key)); !os.IsNotExist(err) {
			t.Error("prefetch 无旧半截 rename 失败必须回收新 meta（fail-closed）")
		}
	})
}

// TestSourceExclusiveFromStreamAndPrefetchRealEntries（I-8）：SourceExclusive 由
// stream.go / prefetch 真实入口设置（而非测试手工给 Entry 赋值）——两条链路单一来源
// 返回摘要不符毒内容时都必须立即熔断该候选。流式入口走完整 ServeHTTP；预取入口走
// prefetchOneBlob → prefetchBlobStreaming → finalizeFetchEntry。
func TestSourceExclusiveFromStreamAndPrefetchRealEntries(t *testing.T) {
	t.Run("stream真实入口", func(t *testing.T) {
		fx := newResumeFixture(t, nil)
		fx.s.blobDigestVerify = nil
		content := hubBlobContent(0xc1, 4096)
		poison := hubBlobContent(0xc2, 4096)
		digest := realDigestOf(content)
		fx.reg.setContent(digest, poison) // 上游对目标 digest 返回毒内容
		key := prefetchBlobKey(prefetchName, digest)
		w := httptest.NewRecorder()
		fx.s.ServeHTTP(w, prefetchBlobTestRequest(prefetchName, digest))
		target := "v2/" + prefetchName + "/blobs/" + digest
		eff := fx.effFor(prefetchBlobTestRequest(prefetchName, digest), target)
		if !fx.s.speed.stateAt(candidateSpeedKey(fx.upstream.URL), time.Now(), eff).breaker {
			t.Error("stream 真实入口摘要不符应熔断来源候选（SourceExclusive 必须为 true）")
		}
		if _, ok := fx.disk.Get(key); ok {
			t.Error("摘要不符的毒内容不应写入缓存")
		}
		if !strings.Contains(fx.logBuf.String(), "候选内容摘要不符，已立即熔断") {
			t.Errorf("应留痕候选熔断，实际:\n%s", fx.logBuf.String())
		}
	})

	t.Run("prefetch真实入口", func(t *testing.T) {
		fx := newHubFixture(t, nil)
		fx.s.blobDigestVerify = nil
		content := hubBlobContent(0xc3, 4096)
		poison := hubBlobContent(0xc4, 4096)
		digest := realDigestOf(content)
		fx.reg.setContent(digest, poison)
		fx.reg.setChunkConfig(4096, 0)
		target := "v2/" + prefetchName + "/blobs/" + digest
		key := prefetchBlobKey(prefetchName, digest)
		r := prefetchBlobTestRequest(prefetchName, digest)
		eff := fx.effFor(r, target)
		fx.s.prefetchOneBlob(context.Background(), r, prefetchName, digest, eff, fx.disk)
		if !fx.s.speed.stateAt(candidateSpeedKey(fx.upstream.URL), time.Now(), eff).breaker {
			t.Error("prefetch 真实入口摘要不符应熔断来源候选（SourceExclusive 必须为 true）")
		}
		if _, ok := fx.disk.Get(key); ok {
			t.Error("摘要不符的毒内容不应写入缓存")
		}
	})
}

// TestProbePhaseTimeoutSlowUpstream（I-8）：探测阶段慢上游超时——候选级 probeTimeout
// 更小时按候选级收场；未配置候选级时受 partProbePhaseTimeout（5s）约束，到期返回
// prefixProbeFailed（无内容结论），不长期挂起。
func TestProbePhaseTimeoutSlowUpstream(t *testing.T) {
	data := hubBlobContent(0xc5, 2048)
	unblock := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-unblock:
		}
	}))
	t.Cleanup(func() {
		close(unblock)
		srv.Close()
	})
	s := newPartialTestServer(t)
	req := httptest.NewRequest(http.MethodGet, "http://example.test/v2/demo/app/blobs/sha256:aa", nil)
	samples := []prefixSample{{off: 0, data: data}}

	t.Run("候选级probeTimeout", func(t *testing.T) {
		cand := candidate{url: srv.URL + "/blob", probeTimeout: 120 * time.Millisecond}
		start := time.Now()
		verdict, _ := s.probePrefixSamplesAgainstCandidate(context.Background(), req, cand, config.Options{}, samples, int64(len(data)))
		elapsed := time.Since(start)
		if verdict != prefixProbeFailed {
			t.Errorf("verdict=%v, want prefixProbeFailed", verdict)
		}
		if elapsed > 2*time.Second {
			t.Errorf("候选级 probeTimeout=120ms 应快速收场，实际 %s", elapsed)
		}
	})

	t.Run("阶段5s超时", func(t *testing.T) {
		cand := candidate{url: srv.URL + "/blob"}
		start := time.Now()
		verdict, _ := s.probePrefixSamplesAgainstCandidate(context.Background(), req, cand, config.Options{}, samples, int64(len(data)))
		elapsed := time.Since(start)
		if verdict != prefixProbeFailed {
			t.Errorf("verdict=%v, want prefixProbeFailed", verdict)
		}
		if elapsed < 4*time.Second || elapsed > 8*time.Second {
			t.Errorf("阶段超时应接近 5s（实际 %s）", elapsed)
		}
	})
}

// TestProbeRequestDoesNotSendInternalMarkerInProduction 生产探测请求不发送任何内部标记头
// （仅测试经 Server 注入的 partProbeHeaders 提供识别头；默认 nil 时上行请求头无探测标记）。
func TestProbeRequestDoesNotSendInternalMarkerInProduction(t *testing.T) {
	data := hubBlobContent(0xa8, 2048)
	var sawMarker atomic.Bool
	var sawAnyExtra atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get(testPartProbeHeader) != "" {
			sawMarker.Store(true)
		}
		if r.Header.Get("X-Proxy") != "" {
			sawAnyExtra.Store(true)
		}
		w.Header().Set("Content-Range", fmt.Sprintf("bytes 0-%d/%d", len(data)-1, len(data)))
		w.Header().Set("Content-Length", fmt.Sprintf("%d", len(data)))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(data)
	}))
	t.Cleanup(srv.Close)

	s := newPartialTestServer(t)
	s.SetPartProbeHeadersForTest(nil) // 生产路径：零值 nil 不附加任何探测标记头
	req := httptest.NewRequest(http.MethodGet, "http://example.test/v2/demo/app/blobs/sha256:aa", nil)
	cand := candidate{url: srv.URL + "/blob"}
	samples := []prefixSample{{off: 0, data: append([]byte(nil), data...)}}
	verdict, requests := s.probePrefixSamplesAgainstCandidate(context.Background(), req, cand, config.Options{}, samples, int64(len(data)))
	if verdict != prefixProbeMatch || requests != 1 {
		t.Fatalf("探测结果 verdict=%v requests=%d, want match/1", verdict, requests)
	}
	if sawMarker.Load() || sawAnyExtra.Load() {
		t.Fatal("生产探测请求不得发送内部探测标记头")
	}
}

// TestPartMetaV1StillRejected 旧版本（v1）元数据半截仍直接丢弃，绝不复用。
func TestPartMetaV1StillRejected(t *testing.T) {
	fx := newResumeFixture(t, nil)
	fx.s.blobDigestVerify = nil
	content := hubBlobContent(0xa6, 4096)
	digest := realDigestOf(content)
	fx.reg.setContent(digest, content)
	key := prefetchBlobKey(prefetchName, digest)
	part := content[:1024]
	sum := sha256.Sum256(part)
	raw := fmt.Sprintf(`{"version":1,"key":%q,"digest":%q,"size":%d,"sha256":%q}`,
		key, digest, len(part), hex.EncodeToString(sum[:]))
	if err := os.WriteFile(fx.disk.PartPath(key), part, 0o644); err != nil {
		t.Fatalf("写半截失败: %v", err)
	}
	if err := os.WriteFile(fx.disk.PartMetaPath(key), []byte(raw), 0o644); err != nil {
		t.Fatalf("写 v1 meta 失败: %v", err)
	}
	w := httptest.NewRecorder()
	fx.s.ServeHTTP(w, prefetchBlobTestRequest(prefetchName, digest))
	if w.Code != http.StatusOK || !bytes.Equal(w.Body.Bytes(), content) {
		t.Fatalf("v1 半截应丢弃后干净回源（code=%d got=%d want=%d）", w.Code, w.Body.Len(), len(content))
	}
	if _, err := os.Stat(fx.disk.PartPath(key)); !os.IsNotExist(err) {
		t.Error("v1 半截应被丢弃（不得复用）")
	}
	if logs := fx.logBuf.String(); !strings.Contains(logs, "校验元数据版本不符") {
		t.Errorf("应留痕版本不符，实际:\n%s", logs)
	}
}
