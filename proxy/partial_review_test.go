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
	if fx.s.finalizeFetchEntry(r, key, target, ent, eff, fx.disk, dockerLogSourceResume) {
		t.Fatal("摘要不符不应写缓存")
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
	writePartWithMeta(t, disk, key, digest, content[:4096], 4096, "")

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
	if !strings.Contains(logs, "抽样探测 Range 回非 206") && !strings.Contains(logs, "明确拒绝 Range") {
		t.Errorf("应留痕探测阶段明确拒绝 Range，实际:\n%s", logs)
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
	origRename := partRenameFile
	t.Cleanup(func() { partRenameFile = origRename })
	s := newPartialTestServer(t)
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
		partRenameFile = func(oldpath, newpath string) error { return errors.New("injected rename failure") }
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
		partRenameFile = func(oldpath, newpath string) error { return errors.New("injected rename failure") }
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
		partRenameFile = origRename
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
		partRenameFile = func(oldpath, newpath string) error { return errors.New("injected rename failure") }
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
		partRenameFile = origRename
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
		partRenameFile = func(oldpath, newpath string) error { return errors.New("injected rename failure") }
		s.keepPrefetchPartial(disk, key, tmp.Name(), int64(len(data)), dockerLogInfo{digest: digest})
		if _, err := os.Stat(disk.PartPath(key)); !os.IsNotExist(err) {
			t.Error("prefetch 无旧半截 rename 失败不得留下新 part")
		}
		if _, err := os.Stat(disk.PartMetaPath(key)); !os.IsNotExist(err) {
			t.Error("prefetch 无旧半截 rename 失败必须回收新 meta（fail-closed）")
		}
	})
}

// TestProbeRequestDoesNotSendInternalMarkerInProduction 生产探测请求不发送任何内部标记头
// （仅测试通过 PartProbeTestHook 注入识别头；默认 nil 时上行请求头无探测标记）。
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

	orig := PartProbeTestHook
	PartProbeTestHook = nil
	t.Cleanup(func() { PartProbeTestHook = orig })

	s := newPartialTestServer(t)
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
