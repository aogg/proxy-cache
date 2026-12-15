package proxy

// partial_provenance_regression_test.go —— 半截来源/内容校验根因回归：
// 覆盖 review 指出的核心缺口：自哈希元数据不等于内容属于目标 digest（毒半截带合法
// meta 仍必须被上游样本对账识别并首请求正确回源）、生产链路产毒半截后首请求自愈、
// 区间请求安全降级、摘要不符删除半截并对坏候选立即熔断、崩溃尾部截断、meta 发布
// 失败 fail-closed、SourceHost 脱敏、写侧内容校验与清理计数/锁。

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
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

// writePartWithMeta 写入半截文件 + 自洽 v2 校验元数据（不校验内容是否属于目标 digest，
// 用于模拟「毒半截 + 合法 meta」及崩溃尾部等场景）。
func writePartWithMeta(t *testing.T, disk *cache.Cache, key, digest string, data []byte, metaSize int64, sourceHost string) {
	t.Helper()
	if err := os.WriteFile(disk.PartPath(key), data, 0o644); err != nil {
		t.Fatalf("写半截失败: %v", err)
	}
	n := metaSize
	if n <= 0 || n > int64(len(data)) {
		n = int64(len(data))
	}
	sum := sha256.Sum256(data[:n])
	if err := disk.WritePartMeta(key, cache.PartMeta{
		Version:    cache.PartMetaVersion,
		Key:        key,
		Digest:     digest,
		Size:       n,
		SHA256:     hex.EncodeToString(sum[:]),
		SourceHost: sourceHost,
	}); err != nil {
		t.Fatalf("写半截元数据失败: %v", err)
	}
}

// TestBlobPoisonPartialWithValidMetaRejectedByContentValidation 毒半截（内容不是目标
// 原文）即使带完全自洽的 v2 校验元数据（Digest/Size/SHA256 全对得上本地字节），也必须
// 在复用前被上游样本对账识别：首次完整 GET 在同一请求内丢弃毒半截并干净回源拿到正确
// 原文，绝不把毒前缀回放给客户端。
func TestBlobPoisonPartialWithValidMetaRejectedByContentValidation(t *testing.T) {
	fx := newResumeFixture(t, nil)
	fx.s.blobDigestVerify = nil
	content := hubBlobContent(0x81, 8192)
	digest := realDigestOf(content)
	poison := hubBlobContent(0x82, 4096)
	fx.reg.setContent(digest, content)

	key := prefetchBlobKey(prefetchName, digest)
	target := "v2/" + prefetchName + "/blobs/" + digest
	writePartWithMeta(t, fx.disk, key, digest, poison, int64(len(poison)), "")

	w := httptest.NewRecorder()
	fx.s.ServeHTTP(w, prefetchBlobTestRequest(prefetchName, digest))
	if w.Code != http.StatusOK {
		t.Fatalf("Code = %d, want 200", w.Code)
	}
	if got := w.Body.Bytes(); !bytes.Equal(got, content) {
		t.Fatalf("首次请求应直接拿到正确原文（got %d 字节, want %d；毒前缀绝不能回放）", len(got), len(content))
	}
	if _, err := os.Stat(fx.disk.PartPath(key)); !os.IsNotExist(err) {
		t.Error("毒半截应已被丢弃")
	}
	if e, ok := fx.disk.Get(key); !ok || !bytes.Equal(e.Body, content) {
		t.Error("首次请求后缓存应为完整正确原文")
	}
	if fx.reg.probeCalls(digest) == 0 {
		t.Error("复用前必须向上游发前缀内容校验探测请求")
	}
	logs := fx.logBuf.String()
	if !strings.Contains(logs, "内容级校验失败") || !strings.Contains(logs, "前缀样本字节与本地半截不一致") {
		t.Errorf("应留痕内容级校验失败，实际:\n%s", logs)
	}
	_ = target
}

// TestBlobPoisonPartialRangeRequestSafeDegrade 毒半截（带合法 meta）+ 客户端起点 >0 的
// Range：绝不回放毒前缀切片，丢弃半截后走安全降级（旧版 206 透传从上游同起点返回正确
// 区间内容）。
func TestBlobPoisonPartialRangeRequestSafeDegrade(t *testing.T) {
	fx := newResumeFixture(t, nil)
	fx.s.blobDigestVerify = nil
	content := hubBlobContent(0x83, 8192)
	digest := realDigestOf(content)
	poison := hubBlobContent(0x84, 4096)
	fx.reg.setContent(digest, content)

	key := prefetchBlobKey(prefetchName, digest)
	writePartWithMeta(t, fx.disk, key, digest, poison, int64(len(poison)), "")
	start := 2048
	r := prefetchBlobTestRequest(prefetchName, digest)
	r.Header.Set("Range", fmt.Sprintf("bytes=%d-", start))
	w := httptest.NewRecorder()
	fx.s.ServeHTTP(w, r)
	if w.Code != http.StatusPartialContent {
		t.Fatalf("Code = %d, want 206, body: %s", w.Code, w.Body.String())
	}
	if got, want := w.Header().Get("Content-Range"), fmt.Sprintf("bytes %d-%d/%d", start, len(content)-1, len(content)); got != want {
		t.Errorf("Content-Range = %q, want %q", got, want)
	}
	if got := w.Body.Bytes(); !bytes.Equal(got, content[start:]) {
		t.Errorf("区间请求应安全降级返回正确原文区间（got %d 字节, want %d）", len(got), len(content)-start)
	}
	if _, err := os.Stat(fx.disk.PartPath(key)); !os.IsNotExist(err) {
		t.Error("毒半截应已被丢弃")
	}
	if logs := fx.logBuf.String(); !strings.Contains(logs, "内容级校验失败") {
		t.Errorf("应留痕内容级校验失败，实际:\n%s", logs)
	}
}

// TestBlobPoisonPrefixFromProductionPathHealedFirstRequest 生产链路回归：上游首次下载
// 中途返回毒字节并断连 → 客户端流式失败路径把毒前缀写成「带合法 meta（自哈希、目标
// digest、脱敏 SourceHost）」的半截；随后上游恢复正常原文 → 下一次首个请求必须识别
// 毒前缀并在本次请求内丢弃干净回源拿到正确内容（不能回放毒前缀等 finalize 摘要校验
// 失败让客户端重试）。
func TestBlobPoisonPrefixFromProductionPathHealedFirstRequest(t *testing.T) {
	fx := newResumeFixture(t, nil)
	fx.s.blobDigestVerify = nil
	content := hubBlobContent(0x85, 8192)
	digest := realDigestOf(content)
	poison := hubBlobContent(0x86, 8192)
	fx.reg.setContent(digest, poison)
	fx.reg.setAbort(digest, 4096) // 首路 200 写 4096 毒字节后断连

	key := prefetchBlobKey(prefetchName, digest)
	w1 := httptest.NewRecorder()
	fx.s.ServeHTTP(w1, prefetchBlobTestRequest(prefetchName, digest))
	if w1.Code != http.StatusOK {
		t.Fatalf("首路 Code = %d, want 200（commit 后截断）", w1.Code)
	}
	// 半截由真实生产路径产生：417 文件 + 自洽 meta
	meta, err := fx.disk.ReadPartMeta(key)
	if err != nil {
		t.Fatalf("生产路径失败保留半截后应写有校验元数据: %v", err)
	}
	if meta.Version != cache.PartMetaVersion || meta.Digest != digest || meta.Size != 4096 {
		t.Fatalf("生产路径半截 meta 异常: %+v", meta)
	}
	if strings.Contains(meta.SourceHost, "/v2/") || strings.Contains(meta.SourceHost, "/blobs/") {
		t.Errorf("SourceHost 应脱敏为 scheme://host，实际 %q", meta.SourceHost)
	}
	if meta.SourceHost == "" {
		t.Error("生产路径半截应记录脱敏来源主机（用于复用校验时避开原来源自证）")
	}

	// 上游恢复正常内容；下一次首请求
	fx.reg.setContent(digest, content)
	fx.reg.setAbort(digest, 0)
	w2 := httptest.NewRecorder()
	fx.s.ServeHTTP(w2, prefetchBlobTestRequest(prefetchName, digest))
	if w2.Code != http.StatusOK {
		t.Fatalf("第二个请求 Code = %d, want 200（已 commit 的 RESUME 响应继续写正确内容）", w2.Code)
	}
	if got := w2.Body.Bytes(); !bytes.Equal(got, content) {
		t.Fatalf("首个重试请求应直接拿到正确原文（got %d 字节, want %d）；毒前缀绝不能回放/拼接", len(got), len(content))
	}
	if _, ok := fx.disk.Get(key); !ok {
		t.Error("本次请求内干净回源后应写入正确缓存")
	}
	if _, err := os.Stat(fx.disk.PartPath(key)); !os.IsNotExist(err) {
		t.Error("毒半截应已被丢弃")
	}
	if logs := fx.logBuf.String(); !strings.Contains(logs, "内容级校验失败") || !strings.Contains(logs, "前缀样本字节与本地半截不一致") {
		t.Errorf("应留痕毒前缀被内容级校验拒绝，实际:\n%s", logs)
	}
}

// TestBlobResumeCrashTailTruncatedToVerifiedPrefix 崩溃残尾：半截文件比 meta 多出未入账
// 尾字节时只保留已校验前缀，续传 Range 从已校验长度开始，最终内容逐字节正确。
func TestBlobResumeCrashTailTruncatedToVerifiedPrefix(t *testing.T) {
	fx := newResumeFixture(t, nil)
	fx.s.blobDigestVerify = nil
	content := hubBlobContent(0x87, 8192)
	digest := realDigestOf(content)
	fx.reg.setContent(digest, content)
	key := prefetchBlobKey(prefetchName, digest)
	writePartWithMeta(t, fx.disk, key, digest, content[:6000], 4096, "")

	w := httptest.NewRecorder()
	fx.s.ServeHTTP(w, prefetchBlobTestRequest(prefetchName, digest))
	if w.Code != http.StatusOK || !bytes.Equal(w.Body.Bytes(), content) {
		t.Fatalf("崩溃残尾应被截断到已校验前缀并续传成功（code=%d got=%d want=%d）", w.Code, w.Body.Len(), len(content))
	}
	rs := fx.reg.rangesOf(digest)
	found := false
	for _, r := range rs {
		if r == "bytes=4096-" {
			found = true
		}
	}
	if !found {
		t.Errorf("续传 Range 应从已校验前缀 4096 开始，实际业务 Range=%v（探测=%v）", rs, fx.reg.probeRangesOf(digest))
	}
	if logs := fx.logBuf.String(); !strings.Contains(logs, "截断到已校验前缀") {
		t.Errorf("应留痕尾部截断，日志:\n%s", logs)
	}
}

// TestBlobDigestMismatchDeletesPartForAllWritersAndBreaksSource 任何写者（client /
// prefetch / resume）发生摘要不符时：立即删除 .part + .partmeta，并对产出错误内容的上游
// 候选立即打开熔断（避免下一次再优先选中同一坏源）。
func TestBlobDigestMismatchDeletesPartForAllWritersAndBreaksSource(t *testing.T) {
	fx := newResumeFixture(t, nil)
	fx.s.blobDigestVerify = nil
	content := hubBlobContent(0x88, 4096)
	poison := hubBlobContent(0x89, 4096)
	digest := realDigestOf(content)
	name, target := prefetchName, "v2/"+prefetchName+"/blobs/"+digest
	key := prefetchBlobKey(name, digest)
	r := prefetchBlobTestRequest(name, digest)
	eff := fx.effFor(r, target)

	writers := []string{dockerLogSourceClient, dockerLogSourcePrefetch, dockerLogSourceResume}
	for i, src := range writers {
		writePartWithMeta(t, fx.disk, key, digest, content[:1024], 1024, "")
		ent := &cache.Entry{
			Status:   http.StatusOK,
			Header:   http.Header{"Content-Type": []string{"application/octet-stream"}},
			Body:     poison,
			StoredAt: time.Now(),
			Source:   fmt.Sprintf("https://bad%d.example/v2/x/blobs/%s?token=secret", i, digest),
			// 单源完整内容（无本地半截/多源合并）才允许内容不符时熔断该候选
			SourceExclusive: true,
		}
		if res := fx.s.finalizeFetchEntry(r, key, target, ent, eff, fx.disk, src); res.Cached() {
			t.Fatalf("writer=%s 摘要不符不应写缓存（res=%+v）", src, res)
		}
		if _, err := os.Stat(fx.disk.PartPath(key)); !os.IsNotExist(err) {
			t.Errorf("writer=%s 摘要不符必须删除 .part", src)
		}
		if _, err := os.Stat(fx.disk.PartMetaPath(key)); !os.IsNotExist(err) {
			t.Errorf("writer=%s 摘要不符必须删除 .partmeta", src)
		}
		host := fmt.Sprintf("https://bad%d.example", i)
		st := fx.s.speed.stateAt(host, time.Now(), eff)
		if !st.breaker {
			t.Errorf("writer=%s 候选 %s 内容摘要不符应立即熔断", src, host)
		}
	}
	if logs := fx.logBuf.String(); !strings.Contains(logs, "候选内容摘要不符，已立即熔断") {
		t.Errorf("应留痕候选内容不符熔断，日志:\n%s", logs)
	}
}

// TestBlobBadCandidateDigestMismatchAvoidedOnNextRequest 坏候选返回整包毒内容（status 200）
// 导致首次完整 GET 摘要不符被拒入库并熔断该源；第二次请求自动避开坏源（排最后），由
// 好源返回正确原文并写缓存——至少第二次不再选中同一坏源。
func TestBlobBadCandidateDigestMismatchAvoidedOnNextRequest(t *testing.T) {
	content := hubBlobContent(0x8a, 8192)
	poison := hubBlobContent(0x8b, 8192)
	digest := realDigestOf(content)
	var badCalls, goodCalls atomic.Int32
	badSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		badCalls.Add(1)
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Length", fmt.Sprintf("%d", len(poison)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(poison)
	}))
	t.Cleanup(badSrv.Close)
	goodSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		goodCalls.Add(1)
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Length", fmt.Sprintf("%d", len(content)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(content)
	}))
	t.Cleanup(goodSrv.Close)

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
		Name: "partial-resume", Type: ruleType,
		Match:       `http://registry-proxy-cache\.linkease\.net:5480/`,
		URLRedirect: &templates,
	}}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate() 意外报错: %v", err)
	}
	var logBuf bytes.Buffer
	s, err := New(cfg, cache.NewManager(context.Background()), captureLogger(&logBuf))
	if err != nil {
		t.Fatalf("New() 意外报错: %v", err)
	}
	s.blobDigestVerify = nil

	w1 := httptest.NewRecorder()
	s.ServeHTTP(w1, prefetchBlobTestRequest(prefetchName, digest))
	if w1.Code != http.StatusOK {
		t.Fatalf("首次 Code = %d, want 200", w1.Code)
	}
	if badCalls.Load() != 1 {
		t.Fatalf("首次应只请求坏候选 1 次，实际 bad=%d good=%d", badCalls.Load(), goodCalls.Load())
	}
	key := prefetchBlobKey(prefetchName, digest)
	checkDisk := s.readableCache(prefetchBlobTestRequest(prefetchName, digest), cfg.ResolveOptions("registry-proxy-cache.linkease.net:5480", "v2/"+prefetchName+"/blobs/"+digest, false))
	if checkDisk != nil {
		if _, ok := checkDisk.Get(key); ok {
			t.Error("摘要不符的毒内容不应写入缓存")
		}
	}

	w2 := httptest.NewRecorder()
	s.ServeHTTP(w2, prefetchBlobTestRequest(prefetchName, digest))
	if w2.Code != http.StatusOK || !bytes.Equal(w2.Body.Bytes(), content) {
		t.Fatalf("第二次请求应由好源返回正确原文（code=%d got=%d want=%d）", w2.Code, w2.Body.Len(), len(content))
	}
	if badCalls.Load() != 1 {
		t.Errorf("坏源已立即熔断，第二次请求不应再优先选中它（bad 调数=%d）", badCalls.Load())
	}
	if goodCalls.Load() != 1 {
		t.Errorf("第二次请求应由好源完成（good 调数=%d）", goodCalls.Load())
	}
	disk, derr := cache.New(cacheDir)
	if derr != nil {
		t.Fatalf("cache.New: %v", derr)
	}
	if e, ok := disk.Get(key); !ok || !bytes.Equal(e.Body, content) {
		t.Error("第二次请求后缓存应为正确原文")
	}
	if logs := logBuf.String(); !strings.Contains(logs, "候选内容摘要不符，已立即熔断") {
		t.Errorf("应留痕坏源内容不符熔断，日志:\n%s", logs)
	}
}

// TestSavePartialPartMetaPublishFailureFailClosed meta 发布失败 fail-closed：新半截绝不
// 带着旧 meta（或无 meta）落盘；旧半截/旧 meta 保持原样。
func TestSavePartialPartMetaPublishFailureFailClosed(t *testing.T) {
	fx := newResumeFixture(t, nil)
	disk, err := cache.New(t.TempDir())
	if err != nil {
		t.Fatalf("cache.New: %v", err)
	}
	key := "k-meta-publish-fail"
	content := hubBlobContent(0x8c, 2048)
	// 让 WritePartMeta 的 rename 目标成为目录 → rename 失败；
	if err := os.MkdirAll(disk.PartMetaPath(key), 0o755); err != nil {
		t.Fatalf("建目录失败: %v", err)
	}
	if kept := fx.s.savePartialPart(disk, key, content[:1024], dockerLogInfo{digest: "sha256:aa"}); kept {
		t.Error("meta 发布失败时新半截不应算保留成功")
	}
	if _, err := os.Stat(disk.PartPath(key)); !os.IsNotExist(err) {
		t.Error("meta 发布失败时不得发布新半截文件（fail-closed）")
	}
}

// TestPartMetaSourceHostSanitized 元数据只落盘脱敏后的 scheme://host，不含完整 URL/
// 路径/query/userinfo/密码 token。
func TestPartMetaSourceHostSanitized(t *testing.T) {
	fx := newResumeFixture(t, nil)
	disk, err := cache.New(t.TempDir())
	if err != nil {
		t.Fatalf("cache.New: %v", err)
	}
	key := "k-source-host"
	content := hubBlobContent(0x8d, 1024)
	rawSource := "https://user:supersecret@mirror.example:8443/v2/app/blobs/sha256:abc?token=tok123#frag"
	if kept := fx.s.savePartialPart(disk, key, content, dockerLogInfo{digest: "sha256:abc", sourceHost: rawSource}); !kept {
		t.Fatal("保存半截失败")
	}
	meta, err := disk.ReadPartMeta(key)
	if err != nil {
		t.Fatalf("ReadPartMeta: %v", err)
	}
	if meta.SourceHost != "https://mirror.example:8443" {
		t.Errorf("SourceHost 脱敏错误: got %q want %q", meta.SourceHost, "https://mirror.example:8443")
	}
	raw, err := os.ReadFile(disk.PartMetaPath(key))
	if err != nil {
		t.Fatalf("读 meta 文件失败: %v", err)
	}
	for _, secret := range []string{"supersecret", "user:", "tok123", "/v2/", "token=", "#frag"} {
		if strings.Contains(string(raw), secret) {
			t.Errorf("元数据落盘内容泄漏了敏感字段 %q: %s", secret, raw)
		}
	}
}

// TestSavePartialPartVerifiesExistingContentAndDigest 写侧「进度不回退」判断必须校验
// 旧半截文件实际内容摘要、目标 digest 及与新前缀的重叠内容；损坏/错 digest/毒旧半截
// 不得因为「更长」而压住新的干净前缀。
func TestSavePartialPartVerifiesExistingContentAndDigest(t *testing.T) {
	fx := newResumeFixture(t, nil)
	disk, err := cache.New(t.TempDir())
	if err != nil {
		t.Fatalf("cache.New: %v", err)
	}
	content := hubBlobContent(0x8e, 4096)
	digest := "sha256:target"
	key := "k-write-verify"
	if !fx.s.savePartialPart(disk, key, content[:1024], dockerLogInfo{digest: digest}) {
		t.Fatal("首次保存失败")
	}
	// 篡改半截正文一个字节（meta 仍自洽于旧内容）：再保存更短干净前缀时必须重写
	f, err := os.OpenFile(disk.PartPath(key), os.O_RDWR, 0o644)
	if err != nil {
		t.Fatalf("打开半截失败: %v", err)
	}
	if _, err := f.WriteAt([]byte{content[10] ^ 0xff}, 10); err != nil {
		_ = f.Close()
		t.Fatalf("篡改半截失败: %v", err)
	}
	_ = f.Close()
	fx.s.savePartialPart(disk, key, content[:512], dockerLogInfo{digest: digest})
	got, _ := os.ReadFile(disk.PartPath(key))
	if !bytes.Equal(got, content[:512]) {
		t.Errorf("损坏旧半截应被新干净前缀重写（got %d 字节）", len(got))
	}
	// 内容自洽但 digest 与目标不符：同样应重写
	fx.s.savePartialPart(disk, key, content[:1024], dockerLogInfo{digest: "sha256:other"})
	fx.s.savePartialPart(disk, key, content[:384], dockerLogInfo{digest: digest})
	got, _ = os.ReadFile(disk.PartPath(key))
	if !bytes.Equal(got, content[:384]) {
		t.Errorf("旧 meta digest 与目标不符时应重写新前缀（got %d 字节）", len(got))
	}
	// 旧半截更长、meta 自洽且 digest 匹配，但内容与新前缀冲突（毒旧半截）：必须重写
	poison := hubBlobContent(0x8f, 1024)
	writePartWithMeta(t, disk, key, digest, poison, 1024, "")
	fx.s.savePartialPart(disk, key, content[:512], dockerLogInfo{digest: digest})
	got, _ = os.ReadFile(disk.PartPath(key))
	if !bytes.Equal(got, content[:512]) {
		t.Errorf("与新前缀内容冲突的更长旧半截应被重写（got %d 字节）", len(got))
	}
}

// TestPartMetaAndCleanLocking 验证 Clean / RemovePart 持分 key 锁，且 part+meta 一次清理
// 只计数 1（不重复 removed++）；Length LimitReader 防超大 meta。
func TestPartMetaAndCleanLocking(t *testing.T) {
	dir := t.TempDir()
	c, err := cache.New(dir)
	if err != nil {
		t.Fatalf("cache.New: %v", err)
	}
	key := "k-clean-lock"
	if err := os.WriteFile(c.PartPath(key), nil, 0o644); err != nil {
		t.Fatalf("写空半截失败: %v", err)
	}
	if err := c.WritePartMeta(key, cache.PartMeta{
		Version: cache.PartMetaVersion, Key: key, Digest: "sha256:x", Size: 0, SHA256: "x",
	}); err != nil {
		t.Fatalf("写 meta 失败: %v", err)
	}
	mu := c.PartLock(key)
	mu.Lock()
	done := make(chan int, 1)
	go func() { done <- c.Clean() }()
	select {
	case n := <-done:
		t.Fatalf("Clean 应等待半截写锁，实际在锁未释放时完成（removed=%d）", n)
	case <-time.After(80 * time.Millisecond):
	}
	mu.Unlock()
	select {
	case n := <-done:
		if n != 1 {
			t.Errorf("part+meta 一次清理应只计 1，实际 removed=%d", n)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("释放锁后 Clean 未完成")
	}
	if _, err := os.Stat(c.PartPath(key)); !os.IsNotExist(err) {
		t.Error("Clean 后 part 应删除")
	}
	if _, err := os.Stat(c.PartMetaPath(key)); !os.IsNotExist(err) {
		t.Error("Clean 后 meta 应删除")
	}
	// LimitReader：超大 meta 文件必须报错而不是读入内存
	bigKey := "k-big-meta"
	if err := os.WriteFile(c.PartMetaPath(bigKey), make([]byte, 70*1024), 0o644); err != nil {
		t.Fatalf("写大 meta 失败: %v", err)
	}
	if _, err := c.ReadPartMeta(bigKey); err == nil {
		t.Error("超大 meta 文件应返回错误（LimitReader 防御）")
	}
}

// TestPartLockSerializesRemoveAndReplacedPathRejected 并发删除与 TOCTOU 路径替换防线：
//   - RemovePart 与 Clean 一样必须持 partWriter 分 key 锁；锁未释放时删除阻塞。
//   - 续传句柄写入（appendPartChunk）前核对路径仍指向同一 inode：路径被并发 rename
//     替换即报错终止，绝不向旧 inode 追加后仍按新路径写缓存。
func TestPartLockSerializesRemoveAndReplacedPathRejected(t *testing.T) {
	fx := newResumeFixture(t, nil)
	disk, err := cache.New(t.TempDir())
	if err != nil {
		t.Fatalf("cache.New: %v", err)
	}
	t.Run("RemovePart持锁串行", func(t *testing.T) {
		key := "k-remove-lock"
		writePartWithMeta(t, disk, key, "sha256:x", []byte("12345"), 5, "")
		mu := disk.PartLock(key)
		mu.Lock()
		done := make(chan struct{})
		go func() { defer close(done); disk.RemovePart(key) }()
		select {
		case <-done:
			t.Fatal("RemovePart 应等待分 key 半截锁")
		case <-time.After(60 * time.Millisecond):
		}
		mu.Unlock()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("释放锁后 RemovePart 未完成")
		}
		if _, err := os.Stat(disk.PartPath(key)); !os.IsNotExist(err) {
			t.Error("RemovePart 后 part 应删除")
		}
		if _, err := os.Stat(disk.PartMetaPath(key)); !os.IsNotExist(err) {
			t.Error("RemovePart 后 meta 应删除")
		}
	})

	t.Run("appendPartChunk拒绝路径替换", func(t *testing.T) {
		key := "k-replaced-inode"
		if err := os.WriteFile(disk.PartPath(key), []byte("12345"), 0o644); err != nil {
			t.Fatalf("写半截失败: %v", err)
		}
		f, err := os.OpenFile(disk.PartPath(key), os.O_RDWR, 0o644)
		if err != nil {
			t.Fatalf("打开半截失败: %v", err)
		}
		defer f.Close()
		// 并发保存方 rename 替换路径为新 inode
		tmp := disk.PartPath(key) + ".new"
		if err := os.WriteFile(tmp, []byte("abcdef"), 0o644); err != nil {
			t.Fatalf("写新半截失败: %v", err)
		}
		if err := os.Rename(tmp, disk.PartPath(key)); err != nil {
			t.Fatalf("替换半截失败: %v", err)
		}
		if err := fx.s.appendPartChunk(disk, key, f, 5, []byte("ZZ")); err == nil {
			t.Fatal("路径已被替换为另一 inode 时追加必须报错终止（防 TOCTOU 错位）")
		}
		got, err := os.ReadFile(disk.PartPath(key))
		if err != nil || string(got) != "abcdef" {
			t.Errorf("新 inode 内容不应被旧句柄追加污染（got %q, err=%v）", got, err)
		}
	})
}
