package proxy

// partial_provenance_test.go —— blob 半截文件来源可信度/完整性校验回归：
// 旧版本残留的半截（无校验元数据）、带元数据但被篡改的半截、元数据长度不符的崩溃残留
// 都绝不能被续传回放给客户端；首次请求必须直接得到正确内容（不再依赖 digest 失败重试）。

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"proxy-cache/cache"
)

// TestBlobResumeTamperedPartWithMetadataRejected 带合法元数据的半截被篡改一字节：
// 来源校验流式计算前缀 sha256 发现不符 → 丢弃半截并按无半截全量回源，首次响应正确。
func TestBlobResumeTamperedPartWithMetadataRejected(t *testing.T) {
	fx := newResumeFixture(t, nil)
	fx.s.blobDigestVerify = nil
	content := hubBlobContent(0x71, 4096)
	digest := realDigestOf(content)
	fx.reg.setContent(digest, content)
	key := prefetchBlobKey(prefetchName, digest)
	fx.s.savePartialPart(fx.disk, key, content[:2048], dockerLogInfo{digest: digest})
	// 篡改半截前缀中的一个字节
	f, err := os.OpenFile(fx.disk.PartPath(key), os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatalf("打开半截失败: %v", err)
	}
	if _, err := f.WriteAt([]byte{content[100] ^ 0xff}, 100); err != nil {
		_ = f.Close()
		t.Fatalf("篡改半截失败: %v", err)
	}
	_ = f.Close()

	w := httptest.NewRecorder()
	fx.s.ServeHTTP(w, prefetchBlobTestRequest(prefetchName, digest))
	if w.Code != http.StatusOK || !bytes.Equal(w.Body.Bytes(), content) {
		t.Fatalf("首次请求应直接返回正确原文（code=%d got=%d want=%d）", w.Code, w.Body.Len(), len(content))
	}
	if e, ok := fx.disk.Get(key); !ok || !bytes.Equal(e.Body, content) {
		t.Error("首次请求后缓存应为完整正确原文")
	}
	if _, err := os.Stat(fx.disk.PartPath(key)); !errors.Is(err, fs.ErrNotExist) {
		t.Error("被篡改半截应已丢弃")
	}
	if logs := fx.logBuf.String(); !strings.Contains(logs, "半截文件来源不可信") || !strings.Contains(logs, "sha256") {
		t.Errorf("应留痕前缀 sha256 校验失败，实际:\n%s", logs)
	}
	if rs := fx.reg.rangesOf(digest); !rangesEqual(rs, []string{""}) {
		t.Errorf("上游收到的 Range 头 = %v, want [\"\"]（干净全量回源）", rs)
	}
}

// TestBlobResumePartMetaKeyMismatchRejected 校验元数据缓存键与半截文件不匹配（例如
// 文件/元数据被错配）：按来源不可信丢弃，首次请求正确全量回源。
func TestBlobResumePartMetaKeyMismatchRejected(t *testing.T) {
	fx := newResumeFixture(t, nil)
	fx.s.blobDigestVerify = nil
	content := hubBlobContent(0x72, 4096)
	digest := realDigestOf(content)
	fx.reg.setContent(digest, content)
	key := prefetchBlobKey(prefetchName, digest)
	if err := os.WriteFile(fx.disk.PartPath(key), content[:1024], 0o644); err != nil {
		t.Fatalf("写半截失败: %v", err)
	}
	sum := sha256.Sum256(content[:1024])
	raw, err := json.Marshal(cache.PartMeta{
		Version: cache.PartMetaVersion, Key: "other-key", Digest: digest, Size: 1024,
		SHA256: hex.EncodeToString(sum[:]),
	})
	if err != nil {
		t.Fatalf("序列化元数据失败: %v", err)
	}
	if err := os.WriteFile(fx.disk.PartMetaPath(key), raw, 0o644); err != nil {
		t.Fatalf("写元数据失败: %v", err)
	}

	w := httptest.NewRecorder()
	fx.s.ServeHTTP(w, prefetchBlobTestRequest(prefetchName, digest))
	if w.Code != http.StatusOK || !bytes.Equal(w.Body.Bytes(), content) {
		t.Fatalf("首次请求应直接返回正确原文（code=%d got=%d）", w.Code, w.Body.Len())
	}
	if _, err := os.Stat(fx.disk.PartPath(key)); !errors.Is(err, fs.ErrNotExist) {
		t.Error("错配半截应已丢弃")
	}
	if logs := fx.logBuf.String(); !strings.Contains(logs, "缓存键") {
		t.Errorf("应留痕缓存键不一致，实际:\n%s", logs)
	}
}

// TestBlobRangeLegacyPoisonPartFallsBackToUpstreamTail 客户端带起点 >0 的 Range 请求
// 撞上旧版毒半截（长度 > 起点）：毒半截绝不被切片回放，丢弃后按无半截走旧版 206 透传，
// 客户端拿到正确的区间内容（上游 Range 响应），日志留痕来源不可信。
func TestBlobRangeLegacyPoisonPartFallsBackToUpstreamTail(t *testing.T) {
	fx := newResumeFixture(t, nil)
	fx.s.blobDigestVerify = nil
	content := hubBlobContent(0x73, 8192)
	digest := realDigestOf(content)
	poison := hubBlobContent(0x74, 4096)
	fx.reg.setContent(digest, content)
	key := prefetchBlobKey(prefetchName, digest)
	start := 1024
	// 毒半截比客户端起点更长（旧行为会切片回放毒字节）；无校验元数据
	if err := os.WriteFile(fx.disk.PartPath(key), poison, 0o644); err != nil {
		t.Fatalf("预置毒半截失败: %v", err)
	}

	r := prefetchBlobTestRequest(prefetchName, digest)
	r.Header.Set("Range", fmt.Sprintf("bytes=%d-", start))
	w := httptest.NewRecorder()
	fx.s.ServeHTTP(w, r)
	if w.Code != http.StatusPartialContent {
		t.Fatalf("Code = %d, want %d, body: %s", w.Code, http.StatusPartialContent, w.Body.String())
	}
	if got, want := w.Header().Get("Content-Range"), fmt.Sprintf("bytes %d-%d/%d", start, len(content)-1, len(content)); got != want {
		t.Errorf("Content-Range = %q, want %q", got, want)
	}
	if got := w.Header().Get("X-Cache"); got != "BYPASS" {
		t.Errorf("X-Cache = %q, want BYPASS（半截不可信改走旧版 206 透传）", got)
	}
	if !bytes.Equal(w.Body.Bytes(), content[start:]) {
		t.Errorf("body 应为正确原文区间 content[%d:]（got %d 字节）", start, w.Body.Len())
	}
	if _, err := os.Stat(fx.disk.PartPath(key)); !errors.Is(err, fs.ErrNotExist) {
		t.Error("不可信半截应已丢弃")
	}
	if logs := fx.logBuf.String(); !strings.Contains(logs, "半截文件来源不可信") {
		t.Errorf("应留痕半截来源不可信，实际:\n%s", logs)
	}
}

// TestBlobResumePartMetaUpdatedAfterFailureKeepsProgress 续传中途失败（上游短 EOF）后：
// 半截保留更长前缀并同步刷新校验元数据（size/sha256 与文件一致），下一次请求能通过
// 来源校验并从更长前缀续传成功（进度不回退，不把有进展的半截误判不可信丢弃）。
func TestBlobResumePartMetaUpdatedAfterFailureKeepsProgress(t *testing.T) {
	fx := newResumeFixture(t, nil)
	fx.s.blobDigestVerify = nil
	content := hubBlobContent(0x75, 8192)
	digest := realDigestOf(content)
	half, short := 2048, 1024
	fx.reg.setContent(digest, content)
	fx.reg.setShort(digest, int64(short))
	key := prefetchBlobKey(prefetchName, digest)
	fx.s.savePartialPart(fx.disk, key, content[:half], dockerLogInfo{digest: digest})

	// 第一次：上游 206 声明总长但只发 short 字节后干净 EOF → 失败，半截增长到 half+short
	w := httptest.NewRecorder()
	fx.s.ServeHTTP(w, prefetchBlobTestRequest(prefetchName, digest))
	if w.Code != http.StatusOK {
		t.Fatalf("Code = %d, want %d（已 commit 的截断 200）", w.Code, http.StatusOK)
	}
	wantSize := int64(half + short)
	st, err := os.Stat(fx.disk.PartPath(key))
	if err != nil || st.Size() != wantSize {
		t.Fatalf("失败后半截大小 = (%v, %v), want %d", st, err, wantSize)
	}
	meta, err := fx.disk.ReadPartMeta(key)
	if err != nil {
		t.Fatalf("失败后应保留可读校验元数据: %v", err)
	}
	sum := sha256.Sum256(content[:wantSize])
	if meta.Size != wantSize || !strings.EqualFold(meta.SHA256, hex.EncodeToString(sum[:])) {
		t.Fatalf("校验元数据应刷新到更长前缀（size=%d hash=%s）, want size=%d", meta.Size, meta.SHA256, wantSize)
	}

	// 第二次：上游恢复正常 Range，应从 half+short 继续并拿到完整正确原文
	fx.reg.setShort(digest, 0)
	_ = os.Remove(fx.disk.FilePath(key)) // 确保走续传而非 HIT
	w2 := httptest.NewRecorder()
	fx.s.ServeHTTP(w2, prefetchBlobTestRequest(prefetchName, digest))
	if w2.Code != http.StatusOK || !bytes.Equal(w2.Body.Bytes(), content) {
		t.Fatalf("第二次请求应拿到完整正确原文（code=%d got=%d）", w2.Code, w2.Body.Len())
	}
	if rs := fx.reg.rangesOf(digest); len(rs) != 2 || rs[1] != fmt.Sprintf("bytes=%d-", wantSize) {
		t.Errorf("第二次续传 Range 应从更新后的前缀长度 %d 开始，实际 %v", wantSize, rs)
	}
	if e, ok := fx.disk.Get(key); !ok || !bytes.Equal(e.Body, content) {
		t.Error("第二次续传完成后缓存应为完整正确原文")
	}
}
