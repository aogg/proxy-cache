package proxy

// stale_validation_review_test.go —— 复审修复 P3 / 备注「stale 仍执行强校验」补充单测：
//   - finalizeFetchEntry 在写令牌失效（stale）时仍执行成功判据 / HTML 防毒 / blob 摘要
//     强校验：有效内容返回 Stale（不写缓存），毒内容返回 NotCached，校验读取失败返回
//     Failed；HTML / 未过判据返回 NotCached，绝不提前按 Stale 放行；
//   - serveResumeComplete（完整半截收尾）stale + 毒半截（路径存在）：摘要校验失败走降级
//     全量回源，客户端拿到正确原文而非毒内容，不写缓存；
//   - 路径已删除/被替换时 serveResumeComplete 以已打开半截句柄的 Stat 长度与真实字节
//     完成摘要强校验与回放：路径已删除的毒半截（stale）仍先按句柄摘要校验失败再走
//     降级全量回源（不再因路径消失直接读回失败降级）；有效半截（stale 与非 stale）
//     直接按句柄校验/回放，上游 0 请求（stale 不写缓存，非 stale 正常写缓存）；路径
//     被替换为另一份文件时校验与回放仍使用句柄字节而非新路径内容；
//   - 句柄 Stat 失败（已关闭句柄）走原有「读回失败」降级全量回源路径；
//   - stale + 有效半截仍成功回放且不写缓存（与既有 200/206 打开句柄回放用例互补，
//     此用例覆盖路径仍存在的成功回放）。

import (
	"bytes"
	"errors"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"proxy-cache/cache"
)

// newRealDigestResumeEnv 构造使用真实 sha256 强校验（blobDigestVerify=nil）的续传夹具，
// 登记正确内容并返回 name/target/key/content/digest。
func newRealDigestResumeEnv(t *testing.T, seed byte, size int) (fx *resumeFixture, name, target, key string, content []byte, digest string) {
	t.Helper()
	fx = newResumeFixture(t, nil)
	fx.s.blobDigestVerify = nil // 走生产默认 sha256 强校验
	name = prefetchName
	content = hubBlobContent(seed, size)
	digest = realDigestOf(content)
	fx.reg.setContent(digest, content)
	target = "v2/" + name + "/blobs/" + digest
	key = prefetchBlobKey(name, digest)
	return fx, name, target, key, content, digest
}

// TestFinalizeFetchEntryStaleStillRunsValidation 验证 stale 不再提前跳过成功判据 / HTML /
// 摘要强校验：有效内容仍 Stale；毒内容 / HTML / 未过判据 NotCached；校验读取失败 Failed。
func TestFinalizeFetchEntryStaleStillRunsValidation(t *testing.T) {
	t.Run("有效blob内容_stale返回Stale且不写缓存", func(t *testing.T) {
		fx, name, target, key, content, digest := newRealDigestResumeEnv(t, 0x61, 2048)
		ticket := fx.disk.BeginWrite(key)
		defer ticket.End()
		if out := fx.disk.DeleteKey(key); out.Err != nil {
			t.Fatalf("DeleteKey(key=%q) 意外错误: %v", key, out.Err)
		}
		req := withWriteTicket(prefetchBlobTestRequest(name, digest), ticket)
		eff := fx.effFor(req, target)
		ent := &cache.Entry{
			Status:   http.StatusOK,
			Header:   http.Header{"Content-Type": []string{"application/octet-stream"}},
			Body:     content,
			StoredAt: time.Now(),
		}
		res := fx.s.finalizeFetchEntry(req, key, target, ent, eff, fx.disk, dockerLogSourceClient)
		if !res.Stale() || res.Cached() || res.Failed() || res.status != fetchFinalizeStale {
			t.Errorf("finalizeFetchEntry(有效内容 stale) = %+v，want Stale=true Cached=false Failed=false", res)
		}
		if !errors.Is(res.Error(), cache.ErrWriteStale) {
			t.Errorf("finalizeFetchEntry(有效内容 stale) Error() = %v, want ErrWriteStale", res.Error())
		}
		if _, serr := os.Stat(fx.disk.FilePath(key)); !errors.Is(serr, fs.ErrNotExist) {
			t.Errorf("有效内容 stale 不应写缓存，Stat err = %v, want NotExist", serr)
		}
		if logs := fx.logBuf.String(); strings.Contains(logs, "摘要不符") {
			t.Errorf("有效内容不应输出摘要不符日志，实际:\n%s", logs)
		}
	})

	t.Run("毒blob内容_stale返回NotCached而非Stale", func(t *testing.T) {
		fx, name, target, key, content, digest := newRealDigestResumeEnv(t, 0x62, 2048)
		poison := hubBlobContent(0x63, len(content))
		ticket := fx.disk.BeginWrite(key)
		defer ticket.End()
		fx.disk.DeleteKey(key)
		req := withWriteTicket(prefetchBlobTestRequest(name, digest), ticket)
		eff := fx.effFor(req, target)
		ent := &cache.Entry{
			Status:   http.StatusOK,
			Header:   http.Header{"Content-Type": []string{"application/octet-stream"}},
			Body:     poison,
			StoredAt: time.Now(),
		}
		res := fx.s.finalizeFetchEntry(req, key, target, ent, eff, fx.disk, dockerLogSourceClient)
		if res.status != fetchFinalizeNotCached || res.Cached() || res.Stale() || res.Failed() {
			t.Errorf("finalizeFetchEntry(毒内容 stale) = %+v，want NotCached=true Cached/Stale/Failed 均 false", res)
		}
		if _, serr := os.Stat(fx.disk.FilePath(key)); !errors.Is(serr, fs.ErrNotExist) {
			t.Errorf("毒内容 stale 不应写缓存，Stat err = %v, want NotExist", serr)
		}
		logs := fx.logBuf.String()
		if !strings.Contains(logs, "摘要不符") {
			t.Errorf("毒内容 stale 应执行摘要强校验并留痕「摘要不符」，实际:\n%s", logs)
		}
		if !strings.Contains(logs, "level=ERROR") {
			t.Errorf("毒内容 stale 摘要不符应为 Error 日志，实际:\n%s", logs)
		}
	})

	t.Run("HTML页面_stale返回NotCached而非Stale", func(t *testing.T) {
		fx, name, target, key, _, digest := newRealDigestResumeEnv(t, 0x64, 2048)
		ticket := fx.disk.BeginWrite(key)
		defer ticket.End()
		fx.disk.DeleteKey(key)
		req := withWriteTicket(prefetchBlobTestRequest(name, digest), ticket)
		eff := fx.effFor(req, target)
		ent := &cache.Entry{
			Status:   http.StatusOK,
			Header:   http.Header{"Content-Type": []string{"text/html; charset=utf-8"}},
			Body:     []byte("<html><body>anti-bot page</body></html>"),
			StoredAt: time.Now(),
		}
		res := fx.s.finalizeFetchEntry(req, key, target, ent, eff, fx.disk, dockerLogSourceClient)
		if res.status != fetchFinalizeNotCached || res.Stale() || res.Cached() || res.Failed() {
			t.Errorf("finalizeFetchEntry(HTML stale) = %+v，want NotCached（HTML 防毒守卫仍须执行）", res)
		}
		if _, serr := os.Stat(fx.disk.FilePath(key)); !errors.Is(serr, fs.ErrNotExist) {
			t.Errorf("HTML stale 不应写缓存，Stat err = %v, want NotExist", serr)
		}
		logs := fx.logBuf.String()
		if !strings.Contains(logs, "Content-Type 为 HTML 页面") {
			t.Errorf("HTML stale 应匹配 HTML 防毒守卫并留痕，实际:\n%s", logs)
		}
	})

	t.Run("未过成功判据_stale返回NotCached而非Stale", func(t *testing.T) {
		fx, name, target, key, _, digest := newRealDigestResumeEnv(t, 0x65, 2048)
		ticket := fx.disk.BeginWrite(key)
		defer ticket.End()
		fx.disk.DeleteKey(key)
		req := withWriteTicket(prefetchBlobTestRequest(name, digest), ticket)
		eff := fx.effFor(req, target)
		ent := &cache.Entry{
			Status:   http.StatusOK,
			Header:   http.Header{"Content-Type": []string{"application/octet-stream"}},
			Body:     nil, // 内容判据要求 body 非空
			StoredAt: time.Now(),
		}
		res := fx.s.finalizeFetchEntry(req, key, target, ent, eff, fx.disk, dockerLogSourceClient)
		if res.status != fetchFinalizeNotCached || res.Stale() || res.Cached() || res.Failed() {
			t.Errorf("finalizeFetchEntry(未过成功判据 stale) = %+v，want NotCached（成功判据仍须执行）", res)
		}
		if _, serr := os.Stat(fx.disk.FilePath(key)); !errors.Is(serr, fs.ErrNotExist) {
			t.Errorf("未过成功判据 stale 不应写缓存，Stat err = %v, want NotExist", serr)
		}
		logs := fx.logBuf.String()
		if !strings.Contains(logs, "回源成功但不写缓存") {
			t.Errorf("未过成功判据应留痕，实际:\n%s", logs)
		}
	})

	t.Run("摘要校验读取失败_stale返回Failed而非Stale", func(t *testing.T) {
		fx, name, target, key, _, digest := newRealDigestResumeEnv(t, 0x66, 2048)
		ticket := fx.disk.BeginWrite(key)
		defer ticket.End()
		fx.disk.DeleteKey(key)
		req := withWriteTicket(prefetchBlobTestRequest(name, digest), ticket)
		eff := fx.effFor(req, target)
		missing := filepath.Join(t.TempDir(), "missing-body")
		ent := &cache.Entry{
			Status: http.StatusOK,
			Header: http.Header{"Content-Type": []string{"application/octet-stream"}},
			BodyStream: &cache.BodyStream{
				Path:   missing,
				Offset: 0,
				Size:   128,
			},
			StoredAt: time.Now(),
		}
		res := fx.s.finalizeFetchEntry(req, key, target, ent, eff, fx.disk, dockerLogSourceClient)
		if !res.Failed() || res.status != fetchFinalizeFailed || res.Stale() || res.Cached() {
			t.Errorf("finalizeFetchEntry(校验读取失败 stale) = %+v，want Failed（读取失败不等同 stale 成功）", res)
		}
		if res.Error() == nil {
			t.Error("finalizeFetchEntry(校验读取失败 stale) Error() = nil, want 非 nil")
		}
		if _, serr := os.Stat(fx.disk.FilePath(key)); !errors.Is(serr, fs.ErrNotExist) {
			t.Errorf("校验读取失败 stale 不应写缓存，Stat err = %v, want NotExist", serr)
		}
		logs := fx.logBuf.String()
		if !strings.Contains(logs, "摘要复核失败") {
			t.Errorf("校验读取失败应留痕「摘要复核失败」，实际:\n%s", logs)
		}
	})
}

// TestResumeCompleteStalePoisonPartialDegradesAndValidReplays 验证 P3：stale + 完整毒半截
// （路径存在，或路径已删除但句柄仍可读）必须先按已打开句柄完成摘要强校验、失败后降级
// 全量回源，不得把毒内容当成功回放；stale + 有效半截仍成功回放且不写缓存。
func TestResumeCompleteStalePoisonPartialDegradesAndValidReplays(t *testing.T) {
	// 准备 stale 写令牌并保留同 inode 半截后续操作：先备份硬链接、打开句柄、BeginWrite，
	// 再 DeleteKey 使令牌失效并删除路径；restorePath=true 时用硬链接恢复同一 inode 路径。
	prepareStalePart := func(t *testing.T, fx *resumeFixture, key, digest string, data []byte, restorePath bool, backupName string) (*os.File, *cache.WriteTicket) {
		t.Helper()
		if err := os.WriteFile(fx.disk.PartPath(key), data, 0o644); err != nil {
			t.Fatalf("写半截失败: %v", err)
		}
		writePartWithMeta(t, fx.disk, key, digest, data, int64(len(data)), "")
		backup := filepath.Join(fx.disk.Dir(), backupName)
		if err := os.Link(fx.disk.PartPath(key), backup); err != nil {
			t.Fatalf("创建半截硬链接备份 %s 失败: %v", backupName, err)
		}
		t.Cleanup(func() { _ = os.Remove(backup) })
		partFile, err := os.OpenFile(fx.disk.PartPath(key), os.O_RDWR, 0o644)
		if err != nil {
			t.Fatalf("打开半截句柄失败: %v", err)
		}
		t.Cleanup(func() { _ = partFile.Close() })
		ticket := fx.disk.BeginWrite(key)
		t.Cleanup(ticket.End)
		if out := fx.disk.DeleteKey(key); out.Err != nil {
			t.Fatalf("DeleteKey(key=%q) 意外错误: %v", key, out.Err)
		}
		if restorePath {
			if lerr := os.Link(backup, fx.disk.PartPath(key)); lerr != nil {
				t.Fatalf("恢复同 inode 半截路径失败: %v", lerr)
			}
			t.Cleanup(func() { _ = os.Remove(fx.disk.PartPath(key)) })
		}
		return partFile, ticket
	}

	t.Run("路径存在_毒半截stale降级全量回源", func(t *testing.T) {
		fx, name, target, key, content, digest := newRealDigestResumeEnv(t, 0x71, 8192)
		poison := hubBlobContent(0x72, len(content))
		partFile, ticket := prepareStalePart(t, fx, key, digest, poison, true, ".tmp-linkbak-poison-exists")
		req := withWriteTicket(prefetchBlobTestRequest(name, digest), ticket)
		eff := fx.effFor(req, target)
		ent := fx.s.prefetchHubOrInit().registerResume(key, eff.Rule, name, digest, int64(len(content)), fx.s.log)
		var (
			finCalls int
			finRes   fetchFinalizeResult
		)
		finalize := func(e *cache.Entry) {
			finCalls++
			finRes = fx.s.finalizeFetchEntry(req, key, target, e, eff, fx.disk, dockerLogSourceClient)
		}
		w := httptest.NewRecorder()
		_, committed, err := fx.s.serveResumeComplete(w, req, key, target, digest, ent, eff,
			fx.disk, partFile, time.Now(), finalize)
		if err != nil {
			t.Fatalf("serveResumeComplete(毒半截 stale) 意外错误: %v", err)
		}
		if !committed {
			t.Error("serveResumeComplete(毒半截 stale) committed = false, want true（已降级全量回源写出响应）")
		}
		if w.Code != http.StatusOK {
			t.Fatalf("Code = %d, want 200；body=%s", w.Code, w.Body.String())
		}
		if !bytes.Equal(w.Body.Bytes(), content) {
			t.Errorf("客户端 body 应降级为正确原文（got %d 字节, poison match=%v），毒内容绝不能被当成功回放",
				w.Body.Len(), bytes.Equal(w.Body.Bytes(), poison))
		}
		if n := fx.reg.rec.calls(digest); n < 1 {
			t.Errorf("上游业务回源次数 = %d, want >=1（必须降级全量回源而非回放毒半截）", n)
		}
		if finCalls != 1 {
			t.Errorf("降级全量回源 finalize 调用次数 = %d, want 1", finCalls)
		}
		if !finRes.Stale() || finRes.Cached() {
			t.Errorf("降级全量回源 finalize 结果 = %+v, want Stale（同请求写令牌已失效不写缓存）", finRes)
		}
		if _, serr := os.Stat(fx.disk.FilePath(key)); !errors.Is(serr, fs.ErrNotExist) {
			t.Errorf("stale 后不应写正式缓存，Stat err = %v, want NotExist", serr)
		}
		if _, serr := os.Stat(fx.disk.PartPath(key)); !errors.Is(serr, fs.ErrNotExist) {
			t.Errorf("毒半截应已被丢弃，Stat err = %v, want NotExist", serr)
		}
		logs := fx.logBuf.String()
		if !strings.Contains(logs, "摘要不符") {
			t.Errorf("毒半截应触发摘要强校验并留痕「摘要不符」，实际:\n%s", logs)
		}
		if !strings.Contains(logs, "降级全量回源") {
			t.Errorf("毒半截应走降级全量回源路径并留痕，实际:\n%s", logs)
		}
		if strings.Contains(logs, "按成功回放") {
			t.Errorf("毒半截绝不能被当成功回放（不应出现「按成功回放」日志），实际:\n%s", logs)
		}
	})

	t.Run("路径已删除_毒半截stale仍校验失败", func(t *testing.T) {
		fx, name, target, key, content, digest := newRealDigestResumeEnv(t, 0x73, 4096)
		poison := hubBlobContent(0x74, len(content))
		partFile, ticket := prepareStalePart(t, fx, key, digest, poison, false, ".tmp-linkbak-poison-deleted")
		req := withWriteTicket(prefetchBlobTestRequest(name, digest), ticket)
		eff := fx.effFor(req, target)
		entry := &cache.Entry{
			Status:   http.StatusOK,
			Header:   http.Header{"Content-Type": []string{"application/octet-stream"}},
			StoredAt: time.Now(),
			BodyStream: &cache.BodyStream{
				Path:   fx.disk.PartPath(key),
				Offset: 0,
				Size:   int64(len(poison)),
			},
		}
		entry.AttachOpenFile(partFile)
		res := fx.s.finalizeFetchEntry(req, key, target, entry, eff, fx.disk,
			dockerLogSourceResume, partTokenForFile(partFile))
		if res.status != fetchFinalizeNotCached || res.Cached() || res.Stale() || res.Failed() {
			t.Errorf("路径已删除毒半截 stale finalize = %+v，want NotCached（不得以 stale 跳过摘要校验）", res)
		}
		if _, serr := os.Stat(fx.disk.FilePath(key)); !errors.Is(serr, fs.ErrNotExist) {
			t.Errorf("路径已删除毒半截 stale 不应写缓存，Stat err = %v, want NotExist", serr)
		}
		logs := fx.logBuf.String()
		if !strings.Contains(logs, "摘要不符") {
			t.Errorf("路径已删除时仍应基于已打开句柄完成摘要校验并留痕「摘要不符」，实际:\n%s", logs)
		}
		if strings.Contains(logs, "缓存写入因删除失效") {
			t.Errorf("毒半截校验失败不应走 stale 跳过写盘的日志，实际:\n%s", logs)
		}
	})

	t.Run("路径已删除_毒半截stale降级全量回源", func(t *testing.T) {
		fx, name, target, key, content, digest := newRealDigestResumeEnv(t, 0x75, 4096)
		poison := hubBlobContent(0x76, len(content))
		partFile, ticket := prepareStalePart(t, fx, key, digest, poison, false, ".tmp-linkbak-poison-deleted-fallback")
		req := withWriteTicket(prefetchBlobTestRequest(name, digest), ticket)
		eff := fx.effFor(req, target)
		ent := fx.s.prefetchHubOrInit().registerResume(key, eff.Rule, name, digest, int64(len(poison)), fx.s.log)
		finalize := func(e *cache.Entry) {
			_ = fx.s.finalizeFetchEntry(req, key, target, e, eff, fx.disk, dockerLogSourceClient)
		}
		w := httptest.NewRecorder()
		_, committed, err := fx.s.serveResumeComplete(w, req, key, target, digest, ent, eff,
			fx.disk, partFile, time.Now(), finalize)
		if err != nil {
			t.Fatalf("serveResumeComplete(路径已删除毒半截 stale) 意外错误: %v", err)
		}
		if !committed {
			t.Error("serveResumeComplete(路径已删除毒半截 stale) committed = false, want true")
		}
		if w.Code != http.StatusOK {
			t.Fatalf("Code = %d, want 200；body=%s", w.Code, w.Body.String())
		}
		if !bytes.Equal(w.Body.Bytes(), content) {
			t.Errorf("路径已删除后降级 body 应为正确原文（got %d 字节）", w.Body.Len())
		}
		if bytes.Equal(w.Body.Bytes(), poison) {
			t.Error("路径已删除毒半截绝不能被当成功回放给客户端")
		}
		if n := fx.reg.rec.calls(digest); n < 1 {
			t.Errorf("上游业务回源次数 = %d, want >=1（路径已删除毒半截也必须降级全量回源）", n)
		}
		if _, serr := os.Stat(fx.disk.FilePath(key)); !errors.Is(serr, fs.ErrNotExist) {
			t.Errorf("stale 后不应写正式缓存，Stat err = %v, want NotExist", serr)
		}
		if _, serr := os.Stat(fx.disk.PartMetaPath(key)); !errors.Is(serr, fs.ErrNotExist) {
			t.Errorf("毒半截元数据应已被丢弃，Stat err = %v, want NotExist", serr)
		}
		logs := fx.logBuf.String()
		if !strings.Contains(logs, "摘要不符") {
			t.Errorf("路径已删除毒半截应先按已打开句柄完成摘要强校验并留痕「摘要不符」，实际:\n%s", logs)
		}
		if !strings.Contains(logs, "降级全量回源") {
			t.Errorf("路径已删除毒半截摘要校验失败应留痕「降级全量回源」，实际:\n%s", logs)
		}
		if strings.Contains(logs, "降级既有全量回源") {
			t.Errorf("路径已删除时不应再走读回失败降级（句柄 Stat 可读），实际:\n%s", logs)
		}
		if strings.Contains(logs, "按成功回放") {
			t.Errorf("毒内容不得按成功回放，实际:\n%s", logs)
		}
	})

	t.Run("路径存在_有效半截stale成功回放不写缓存", func(t *testing.T) {
		fx, name, target, key, content, digest := newRealDigestResumeEnv(t, 0x77, 4096)
		partFile, ticket := prepareStalePart(t, fx, key, digest, content, true, ".tmp-linkbak-valid-exists")
		req := withWriteTicket(prefetchBlobTestRequest(name, digest), ticket)
		eff := fx.effFor(req, target)
		ent := fx.s.prefetchHubOrInit().registerResume(key, eff.Rule, name, digest, int64(len(content)), fx.s.log)
		w := httptest.NewRecorder()
		retEntry, committed, err := fx.s.serveResumeComplete(w, req, key, target, digest, ent, eff,
			fx.disk, partFile, time.Now(), nil)
		if err != nil {
			t.Fatalf("serveResumeComplete(有效半截 stale) 意外错误: %v", err)
		}
		if !committed {
			t.Error("serveResumeComplete(有效半截 stale) committed = false, want true")
		}
		if retEntry != nil {
			t.Errorf("stale 返回 entry = %+v, want nil（不提供给等待方回放）", retEntry)
		}
		if w.Code != http.StatusOK {
			t.Fatalf("Code = %d, want 200；body=%s", w.Code, w.Body.String())
		}
		if !bytes.Equal(w.Body.Bytes(), content) {
			t.Errorf("有效半截 stale 回放 body 长度 = %d, want %d", w.Body.Len(), len(content))
		}
		if n := fx.reg.totalCalls(digest); n != 0 {
			t.Errorf("有效半截 stale 不应触发上游回源，上游请求数 = %d, want 0", n)
		}
		if _, serr := os.Stat(fx.disk.FilePath(key)); !errors.Is(serr, fs.ErrNotExist) {
			t.Errorf("stale 不应写正式缓存，Stat err = %v, want NotExist", serr)
		}
		logs := fx.logBuf.String()
		if !strings.Contains(logs, "按成功回放") {
			t.Errorf("有效半截 stale 应按成功回放并留痕，实际:\n%s", logs)
		}
		if strings.Contains(logs, "降级全量回源") || strings.Contains(logs, "降级既有全量回源") {
			t.Errorf("有效半截 stale 不应降级全量回源，实际:\n%s", logs)
		}
		if strings.Contains(logs, "摘要不符") {
			t.Errorf("有效半截不应输出摘要不符日志，实际:\n%s", logs)
		}
	})
}

// TestServeResumeCompleteHandleValidationAndReplay 验证 3da7330 的句柄口径：
//   - 路径已删除 + 有效半截（stale / 非 stale）均按已打开句柄的 Stat 长度校验并回放，
//     不发上游请求（stale 不写缓存、非 stale 正常写缓存）；
//   - 路径被替换为另一份文件后，校验与回放使用已打开句柄的真实字节，不读新路径内容；
//     毒句柄不会被新路径上的正确内容掩盖，仍按摘要校验失败降级全量回源；
//   - 句柄 Stat 失败（已关闭句柄）走原有「读回失败」降级全量回源路径。
func TestServeResumeCompleteHandleValidationAndReplay(t *testing.T) {
	// replacePartFile 用新 inode 原子替换半截路径（绝不原地 truncate 已打开句柄的旧 inode）。
	replacePartFile := func(t *testing.T, fx *resumeFixture, key string, data []byte) {
		t.Helper()
		tmp, err := os.CreateTemp(fx.disk.Dir(), ".tmp-replace-*")
		if err != nil {
			t.Fatalf("创建替换半截临时文件失败: %v", err)
		}
		tmpName := tmp.Name()
		if _, werr := tmp.Write(data); werr != nil {
			_ = tmp.Close()
			_ = os.Remove(tmpName)
			t.Fatalf("写替换半截临时文件失败: %v", werr)
		}
		if cerr := tmp.Close(); cerr != nil {
			_ = os.Remove(tmpName)
			t.Fatalf("关闭替换半截临时文件失败: %v", cerr)
		}
		if rerr := os.Rename(tmpName, fx.disk.PartPath(key)); rerr != nil {
			_ = os.Remove(tmpName)
			t.Fatalf("替换半截路径 %s 失败: %v", fx.disk.PartPath(key), rerr)
		}
	}

	t.Run("路径已删除_有效半截stale按句柄校验回放不写缓存", func(t *testing.T) {
		fx, name, target, key, content, digest := newRealDigestResumeEnv(t, 0x81, 4096)
		writePartWithMeta(t, fx.disk, key, digest, content, int64(len(content)), "")
		partFile, err := os.OpenFile(fx.disk.PartPath(key), os.O_RDWR, 0o644)
		if err != nil {
			t.Fatalf("打开半截句柄失败: %v", err)
		}
		t.Cleanup(func() { _ = partFile.Close() })
		ticket := fx.disk.BeginWrite(key)
		t.Cleanup(ticket.End)
		if out := fx.disk.DeleteKey(key); out.Err != nil {
			t.Fatalf("DeleteKey(key=%q) 意外错误: %v", key, out.Err)
		}
		if _, serr := os.Stat(fx.disk.PartPath(key)); !errors.Is(serr, fs.ErrNotExist) {
			t.Fatalf("路径应已删除，Stat err = %v, want NotExist", serr)
		}
		req := withWriteTicket(prefetchBlobTestRequest(name, digest), ticket)
		eff := fx.effFor(req, target)
		ent := fx.s.prefetchHubOrInit().registerResume(key, eff.Rule, name, digest, int64(len(content)), fx.s.log)
		finCalls := 0
		finalize := func(e *cache.Entry) {
			finCalls++
			_ = fx.s.finalizeFetchEntry(req, key, target, e, eff, fx.disk, dockerLogSourceClient)
		}
		w := httptest.NewRecorder()
		retEntry, committed, err := fx.s.serveResumeComplete(w, req, key, target, digest, ent, eff,
			fx.disk, partFile, time.Now(), finalize)
		if err != nil {
			t.Fatalf("serveResumeComplete(路径已删除有效半截 stale) 意外错误: %v", err)
		}
		if !committed {
			t.Error("serveResumeComplete(路径已删除有效半截 stale) committed = false, want true")
		}
		if retEntry != nil {
			t.Errorf("路径已删除有效半截 stale 返回 entry = %+v, want nil", retEntry)
		}
		if finCalls != 0 {
			t.Errorf("路径已删除有效半截 stale 不应触发降级 finalize，finCalls = %d, want 0", finCalls)
		}
		if w.Code != http.StatusOK {
			t.Fatalf("Code = %d, want 200；body=%s", w.Code, w.Body.String())
		}
		if !bytes.Equal(w.Body.Bytes(), content) {
			t.Errorf("路径已删除有效半截 stale 回放 body 长度 = %d, want %d（应按已打开句柄回放）",
				w.Body.Len(), len(content))
		}
		if n := fx.reg.totalCalls(digest); n != 0 {
			t.Errorf("路径已删除有效半截 stale 上游请求数 = %d, want 0（不得降级全量回源）", n)
		}
		if n := fx.reg.rec.calls(digest); n != 0 {
			t.Errorf("路径已删除有效半截 stale 上游业务回源次数 = %d, want 0", n)
		}
		if _, serr := os.Stat(fx.disk.FilePath(key)); !errors.Is(serr, fs.ErrNotExist) {
			t.Errorf("路径已删除有效半截 stale 不应写正式缓存，Stat err = %v, want NotExist", serr)
		}
		if _, serr := os.Stat(fx.disk.PartPath(key)); !errors.Is(serr, fs.ErrNotExist) {
			t.Errorf("路径已删除后不应重建半截，Stat err = %v, want NotExist", serr)
		}
		logs := fx.logBuf.String()
		if !strings.Contains(logs, "缓存写入因删除失效") || !strings.Contains(logs, "按成功回放") {
			t.Errorf("路径已删除有效半截 stale 应留痕 stale 成功回放日志，实际:\n%s", logs)
		}
		if strings.Contains(logs, "降级全量回源") || strings.Contains(logs, "降级既有全量回源") {
			t.Errorf("路径已删除有效半截 stale 不应降级全量回源，实际:\n%s", logs)
		}
		if strings.Contains(logs, "摘要不符") {
			t.Errorf("路径已删除有效半截 stale 不应输出摘要不符日志，实际:\n%s", logs)
		}
	})

	t.Run("路径已删除_有效半截非stale写缓存", func(t *testing.T) {
		fx, name, target, key, content, digest := newRealDigestResumeEnv(t, 0x82, 4096)
		writePartWithMeta(t, fx.disk, key, digest, content, int64(len(content)), "")
		partFile, err := os.OpenFile(fx.disk.PartPath(key), os.O_RDWR, 0o644)
		if err != nil {
			t.Fatalf("打开半截句柄失败: %v", err)
		}
		t.Cleanup(func() { _ = partFile.Close() })
		ticket := fx.disk.BeginWrite(key)
		t.Cleanup(ticket.End)
		// 直接删除路径（不推进删除代际），保持写令牌有效：模拟「路径已删除但本次写入未 stale」。
		if rerr := os.Remove(fx.disk.PartPath(key)); rerr != nil {
			t.Fatalf("删除半截路径失败: %v", rerr)
		}
		if rerr := os.Remove(fx.disk.PartMetaPath(key)); rerr != nil && !errors.Is(rerr, fs.ErrNotExist) {
			t.Fatalf("删除半截元数据失败: %v", rerr)
		}
		req := withWriteTicket(prefetchBlobTestRequest(name, digest), ticket)
		eff := fx.effFor(req, target)
		ent := fx.s.prefetchHubOrInit().registerResume(key, eff.Rule, name, digest, int64(len(content)), fx.s.log)
		finCalls := 0
		finalize := func(e *cache.Entry) {
			finCalls++
			_ = fx.s.finalizeFetchEntry(req, key, target, e, eff, fx.disk, dockerLogSourceClient)
		}
		w := httptest.NewRecorder()
		retEntry, committed, err := fx.s.serveResumeComplete(w, req, key, target, digest, ent, eff,
			fx.disk, partFile, time.Now(), finalize)
		if err != nil {
			t.Fatalf("serveResumeComplete(路径已删除有效半截 非stale) 意外错误: %v", err)
		}
		if !committed {
			t.Error("serveResumeComplete(路径已删除有效半截 非stale) committed = false, want true")
		}
		if retEntry == nil {
			t.Error("路径已删除有效半截 非stale 返回 entry = nil, want 非 nil（已正常写入缓存）")
		}
		if finCalls != 0 {
			t.Errorf("路径已删除有效半截 非stale 不应触发降级 finalize，finCalls = %d, want 0", finCalls)
		}
		if w.Code != http.StatusOK {
			t.Fatalf("Code = %d, want 200；body=%s", w.Code, w.Body.String())
		}
		if !bytes.Equal(w.Body.Bytes(), content) {
			t.Errorf("路径已删除有效半截 非stale 回放 body 长度 = %d, want %d", w.Body.Len(), len(content))
		}
		if n := fx.reg.totalCalls(digest); n != 0 {
			t.Errorf("路径已删除有效半截 非stale 上游请求数 = %d, want 0（不得降级全量回源）", n)
		}
		if _, serr := os.Stat(fx.disk.FilePath(key)); serr != nil {
			t.Errorf("路径已删除有效半截 非stale 应正常写正式缓存，Stat err = %v, want nil", serr)
		}
		if e, ok := fx.disk.Get(key); !ok {
			t.Error("路径已删除有效半截 非stale 正式缓存应可读取，Get ok = false, want true")
		} else if !bytes.Equal(e.Body, content) {
			t.Errorf("路径已删除有效半截 非stale 缓存 body 长度 = %d, want %d（应为句柄真实字节）",
				len(e.Body), len(content))
		}
		if _, serr := os.Stat(fx.disk.PartPath(key)); !errors.Is(serr, fs.ErrNotExist) {
			t.Errorf("路径已删除有效半截 非stale 不应重建半截，Stat err = %v, want NotExist", serr)
		}
		logs := fx.logBuf.String()
		if !strings.Contains(logs, "写入缓存成功") {
			t.Errorf("路径已删除有效半截 非stale 应留痕写入缓存成功，实际:\n%s", logs)
		}
		if strings.Contains(logs, "缓存写入因删除失效") {
			t.Errorf("路径已删除有效半截 非stale 不应输出 stale 日志，实际:\n%s", logs)
		}
		if strings.Contains(logs, "降级全量回源") || strings.Contains(logs, "降级既有全量回源") {
			t.Errorf("路径已删除有效半截 非stale 不应降级全量回源，实际:\n%s", logs)
		}
		if strings.Contains(logs, "摘要不符") {
			t.Errorf("路径已删除有效半截 非stale 不应输出摘要不符日志，实际:\n%s", logs)
		}
	})

	t.Run("路径已替换_有效句柄stale校验回放使用句柄字节", func(t *testing.T) {
		fx, name, target, key, content, digest := newRealDigestResumeEnv(t, 0x83, 4096)
		poison := hubBlobContent(0x84, 2048) // 新路径内容长度与原文不同，验证长度也取句柄
		writePartWithMeta(t, fx.disk, key, digest, content, int64(len(content)), "")
		partFile, err := os.OpenFile(fx.disk.PartPath(key), os.O_RDWR, 0o644)
		if err != nil {
			t.Fatalf("打开半截句柄失败: %v", err)
		}
		t.Cleanup(func() { _ = partFile.Close() })
		ticket := fx.disk.BeginWrite(key)
		t.Cleanup(ticket.End)
		if out := fx.disk.DeleteKey(key); out.Err != nil {
			t.Fatalf("DeleteKey(key=%q) 意外错误: %v", key, out.Err)
		}
		replacePartFile(t, fx, key, poison)
		req := withWriteTicket(prefetchBlobTestRequest(name, digest), ticket)
		eff := fx.effFor(req, target)
		ent := fx.s.prefetchHubOrInit().registerResume(key, eff.Rule, name, digest, int64(len(content)), fx.s.log)
		finCalls := 0
		finalize := func(e *cache.Entry) {
			finCalls++
			_ = fx.s.finalizeFetchEntry(req, key, target, e, eff, fx.disk, dockerLogSourceClient)
		}
		w := httptest.NewRecorder()
		retEntry, committed, err := fx.s.serveResumeComplete(w, req, key, target, digest, ent, eff,
			fx.disk, partFile, time.Now(), finalize)
		if err != nil {
			t.Fatalf("serveResumeComplete(路径已替换有效句柄 stale) 意外错误: %v", err)
		}
		if !committed {
			t.Error("serveResumeComplete(路径已替换有效句柄 stale) committed = false, want true")
		}
		if retEntry != nil {
			t.Errorf("路径已替换有效句柄 stale 返回 entry = %+v, want nil", retEntry)
		}
		if finCalls != 0 {
			t.Errorf("路径已替换有效句柄 stale 不应触发降级 finalize，finCalls = %d, want 0", finCalls)
		}
		if w.Code != http.StatusOK {
			t.Fatalf("Code = %d, want 200；body=%s", w.Code, w.Body.String())
		}
		if !bytes.Equal(w.Body.Bytes(), content) {
			t.Errorf("路径已替换有效句柄 stale 回放 body = %d 字节, want %d 字节（应使用已打开句柄的原文而非新路径内容）",
				w.Body.Len(), len(content))
		}
		if bytes.Equal(w.Body.Bytes(), poison) {
			t.Error("路径已替换有效句柄 stale 回放了新路径内容，应使用已打开句柄的真实字节")
		}
		if n := fx.reg.totalCalls(digest); n != 0 {
			t.Errorf("路径已替换有效句柄 stale 上游请求数 = %d, want 0（校验应使用句柄字节）", n)
		}
		if _, serr := os.Stat(fx.disk.FilePath(key)); !errors.Is(serr, fs.ErrNotExist) {
			t.Errorf("路径已替换有效句柄 stale 不应写正式缓存，Stat err = %v, want NotExist", serr)
		}
		if got, rerr := os.ReadFile(fx.disk.PartPath(key)); rerr != nil {
			t.Errorf("替换后的新路径 %s 应保留，ReadFile err = %v", fx.disk.PartPath(key), rerr)
		} else if !bytes.Equal(got, poison) {
			t.Errorf("替换后的新路径内容被改动（got %d 字节），应保持原样 %d 字节", len(got), len(poison))
		}
		logs := fx.logBuf.String()
		if !strings.Contains(logs, "按成功回放") {
			t.Errorf("路径已替换有效句柄 stale 应按成功回放，实际:\n%s", logs)
		}
		if strings.Contains(logs, "降级全量回源") || strings.Contains(logs, "降级既有全量回源") {
			t.Errorf("路径已替换有效句柄 stale 不应降级全量回源，实际:\n%s", logs)
		}
		if strings.Contains(logs, "摘要不符") {
			t.Errorf("路径已替换有效句柄 stale 不应输出摘要不符日志，实际:\n%s", logs)
		}
	})

	t.Run("路径已替换_有效句柄非stale写缓存使用句柄字节", func(t *testing.T) {
		fx, name, target, key, content, digest := newRealDigestResumeEnv(t, 0x85, 4096)
		poison := hubBlobContent(0x86, 2048)
		writePartWithMeta(t, fx.disk, key, digest, content, int64(len(content)), "")
		partFile, err := os.OpenFile(fx.disk.PartPath(key), os.O_RDWR, 0o644)
		if err != nil {
			t.Fatalf("打开半截句柄失败: %v", err)
		}
		t.Cleanup(func() { _ = partFile.Close() })
		ticket := fx.disk.BeginWrite(key)
		t.Cleanup(ticket.End)
		replacePartFile(t, fx, key, poison)
		req := withWriteTicket(prefetchBlobTestRequest(name, digest), ticket)
		eff := fx.effFor(req, target)
		ent := fx.s.prefetchHubOrInit().registerResume(key, eff.Rule, name, digest, int64(len(content)), fx.s.log)
		finCalls := 0
		finalize := func(e *cache.Entry) {
			finCalls++
			_ = fx.s.finalizeFetchEntry(req, key, target, e, eff, fx.disk, dockerLogSourceClient)
		}
		w := httptest.NewRecorder()
		retEntry, committed, err := fx.s.serveResumeComplete(w, req, key, target, digest, ent, eff,
			fx.disk, partFile, time.Now(), finalize)
		if err != nil {
			t.Fatalf("serveResumeComplete(路径已替换有效句柄 非stale) 意外错误: %v", err)
		}
		if !committed {
			t.Error("serveResumeComplete(路径已替换有效句柄 非stale) committed = false, want true")
		}
		if retEntry == nil {
			t.Error("路径已替换有效句柄 非stale 返回 entry = nil, want 非 nil（已写入缓存）")
		}
		if finCalls != 0 {
			t.Errorf("路径已替换有效句柄 非stale 不应触发降级 finalize，finCalls = %d, want 0", finCalls)
		}
		if w.Code != http.StatusOK {
			t.Fatalf("Code = %d, want 200；body=%s", w.Code, w.Body.String())
		}
		if !bytes.Equal(w.Body.Bytes(), content) {
			t.Errorf("路径已替换有效句柄 非stale 回放 body = %d 字节, want %d 字节（应使用已打开句柄的原文）",
				w.Body.Len(), len(content))
		}
		if bytes.Equal(w.Body.Bytes(), poison) {
			t.Error("路径已替换有效句柄 非stale 回放了新路径内容，应使用已打开句柄的真实字节")
		}
		if n := fx.reg.totalCalls(digest); n != 0 {
			t.Errorf("路径已替换有效句柄 非stale 上游请求数 = %d, want 0", n)
		}
		if e, ok := fx.disk.Get(key); !ok {
			t.Error("路径已替换有效句柄 非stale 正式缓存应可读取，Get ok = false, want true")
		} else if !bytes.Equal(e.Body, content) {
			t.Errorf("路径已替换有效句柄 非stale 缓存 body = %d 字节, want %d 字节（应为句柄真实字节）",
				len(e.Body), len(content))
		}
		if got, rerr := os.ReadFile(fx.disk.PartPath(key)); rerr != nil {
			t.Errorf("替换后的新路径 %s 应保留，ReadFile err = %v", fx.disk.PartPath(key), rerr)
		} else if !bytes.Equal(got, poison) {
			t.Errorf("替换后的新路径内容被改动（got %d 字节），应保持原样 %d 字节", len(got), len(poison))
		}
		logs := fx.logBuf.String()
		if !strings.Contains(logs, "写入缓存成功") {
			t.Errorf("路径已替换有效句柄 非stale 应留痕写入缓存成功，实际:\n%s", logs)
		}
		if strings.Contains(logs, "降级全量回源") || strings.Contains(logs, "降级既有全量回源") {
			t.Errorf("路径已替换有效句柄 非stale 不应降级全量回源，实际:\n%s", logs)
		}
		if strings.Contains(logs, "摘要不符") {
			t.Errorf("路径已替换有效句柄 非stale 不应输出摘要不符日志，实际:\n%s", logs)
		}
	})

	t.Run("路径已替换_毒句柄不被新路径正确内容掩盖", func(t *testing.T) {
		fx, name, target, key, content, digest := newRealDigestResumeEnv(t, 0x87, 4096)
		poison := hubBlobContent(0x88, len(content))
		writePartWithMeta(t, fx.disk, key, digest, poison, int64(len(poison)), "")
		partFile, err := os.OpenFile(fx.disk.PartPath(key), os.O_RDWR, 0o644)
		if err != nil {
			t.Fatalf("打开半截句柄失败: %v", err)
		}
		t.Cleanup(func() { _ = partFile.Close() })
		ticket := fx.disk.BeginWrite(key)
		t.Cleanup(ticket.End)
		if out := fx.disk.DeleteKey(key); out.Err != nil {
			t.Fatalf("DeleteKey(key=%q) 意外错误: %v", key, out.Err)
		}
		replacePartFile(t, fx, key, content) // 新路径内容是正确的，但句柄仍是毒内容
		req := withWriteTicket(prefetchBlobTestRequest(name, digest), ticket)
		eff := fx.effFor(req, target)
		ent := fx.s.prefetchHubOrInit().registerResume(key, eff.Rule, name, digest, int64(len(content)), fx.s.log)
		finCalls := 0
		var finRes fetchFinalizeResult
		finalize := func(e *cache.Entry) {
			finCalls++
			finRes = fx.s.finalizeFetchEntry(req, key, target, e, eff, fx.disk, dockerLogSourceClient)
		}
		w := httptest.NewRecorder()
		_, committed, err := fx.s.serveResumeComplete(w, req, key, target, digest, ent, eff,
			fx.disk, partFile, time.Now(), finalize)
		if err != nil {
			t.Fatalf("serveResumeComplete(路径已替换毒句柄 stale) 意外错误: %v", err)
		}
		if !committed {
			t.Error("serveResumeComplete(路径已替换毒句柄 stale) committed = false, want true")
		}
		if w.Code != http.StatusOK {
			t.Fatalf("Code = %d, want 200；body=%s", w.Code, w.Body.String())
		}
		if !bytes.Equal(w.Body.Bytes(), content) {
			t.Errorf("路径已替换毒句柄 stale 降级 body = %d 字节, want %d 字节（应为正确原文）",
				w.Body.Len(), len(content))
		}
		if bytes.Equal(w.Body.Bytes(), poison) {
			t.Error("路径已替换毒句柄 stale 泄露了句柄毒内容，客户端应收到正确原文")
		}
		if n := fx.reg.totalCalls(digest); n < 1 {
			t.Errorf("路径已替换毒句柄 stale 上游请求数 = %d, want >=1（毒句柄必须校验失败并降级全量回源）", n)
		}
		if finCalls != 1 {
			t.Errorf("路径已替换毒句柄 stale 降级 finalize 调用次数 = %d, want 1", finCalls)
		}
		if !finRes.Stale() || finRes.Cached() {
			t.Errorf("路径已替换毒句柄 stale 降级 finalize 结果 = %+v, want Stale（同请求写令牌已失效）", finRes)
		}
		if _, serr := os.Stat(fx.disk.FilePath(key)); !errors.Is(serr, fs.ErrNotExist) {
			t.Errorf("路径已替换毒句柄 stale 不应写正式缓存，Stat err = %v, want NotExist", serr)
		}
		if got, rerr := os.ReadFile(fx.disk.PartPath(key)); rerr != nil {
			t.Errorf("替换后的新路径 %s 应保留（身份令牌不得误删新 inode），ReadFile err = %v", fx.disk.PartPath(key), rerr)
		} else if !bytes.Equal(got, content) {
			t.Errorf("替换后的新路径内容被改动（got %d 字节），应保持原样 %d 字节", len(got), len(content))
		}
		logs := fx.logBuf.String()
		if !strings.Contains(logs, "摘要不符") {
			t.Errorf("路径已替换毒句柄 stale 应按句柄摘要强校验并留痕「摘要不符」，实际:\n%s", logs)
		}
		if !strings.Contains(logs, "降级全量回源") {
			t.Errorf("路径已替换毒句柄 stale 摘要校验失败应留痕「降级全量回源」，实际:\n%s", logs)
		}
		if strings.Contains(logs, "降级既有全量回源") {
			t.Errorf("路径已替换毒句柄 stale 不应走读回失败降级，实际:\n%s", logs)
		}
		if strings.Contains(logs, "按成功回放") {
			t.Errorf("路径已替换毒句柄 stale 不得按成功回放，实际:\n%s", logs)
		}
	})

	t.Run("句柄Stat失败_读回失败降级全量回源", func(t *testing.T) {
		fx, name, target, key, content, digest := newRealDigestResumeEnv(t, 0x89, 4096)
		writePartWithMeta(t, fx.disk, key, digest, content, int64(len(content)), "")
		partFile, err := os.OpenFile(fx.disk.PartPath(key), os.O_RDWR, 0o644)
		if err != nil {
			t.Fatalf("打开半截句柄失败: %v", err)
		}
		if cerr := partFile.Close(); cerr != nil {
			t.Fatalf("关闭半截句柄失败: %v", cerr)
		}
		t.Cleanup(func() { _ = partFile.Close() })
		if _, serr := partFile.Stat(); serr == nil {
			t.Fatal("测试前置失败：已关闭句柄 Stat() 应返回错误，实际 err = nil")
		}
		ticket := fx.disk.BeginWrite(key)
		t.Cleanup(ticket.End)
		req := withWriteTicket(prefetchBlobTestRequest(name, digest), ticket)
		eff := fx.effFor(req, target)
		ent := fx.s.prefetchHubOrInit().registerResume(key, eff.Rule, name, digest, int64(len(content)), fx.s.log)
		finCalls := 0
		var finRes fetchFinalizeResult
		finalize := func(e *cache.Entry) {
			finCalls++
			finRes = fx.s.finalizeFetchEntry(req, key, target, e, eff, fx.disk, dockerLogSourceClient)
		}
		w := httptest.NewRecorder()
		_, committed, err := fx.s.serveResumeComplete(w, req, key, target, digest, ent, eff,
			fx.disk, partFile, time.Now(), finalize)
		if err != nil {
			t.Fatalf("serveResumeComplete(句柄Stat失败) 意外错误: %v", err)
		}
		if !committed {
			t.Error("serveResumeComplete(句柄Stat失败) committed = false, want true（已降级全量回源写出响应）")
		}
		if w.Code != http.StatusOK {
			t.Fatalf("Code = %d, want 200；body=%s", w.Code, w.Body.String())
		}
		if !bytes.Equal(w.Body.Bytes(), content) {
			t.Errorf("句柄Stat失败降级 body = %d 字节, want %d 字节（应为正确原文）",
				w.Body.Len(), len(content))
		}
		if n := fx.reg.totalCalls(digest); n < 1 {
			t.Errorf("句柄Stat失败上游请求数 = %d, want >=1（必须降级全量回源）", n)
		}
		if finCalls != 1 {
			t.Errorf("句柄Stat失败降级 finalize 调用次数 = %d, want 1", finCalls)
		}
		if !finRes.Cached() {
			t.Errorf("句柄Stat失败降级 finalize 结果 = %+v, want Cached（有效写令牌正常写缓存）", finRes)
		}
		if e, ok := fx.disk.Get(key); !ok {
			t.Error("句柄Stat失败降级后正式缓存应可读取，Get ok = false, want true")
		} else if !bytes.Equal(e.Body, content) {
			t.Errorf("句柄Stat失败降级后缓存 body = %d 字节, want %d 字节", len(e.Body), len(content))
		}
		if _, serr := os.Stat(fx.disk.PartPath(key)); !errors.Is(serr, fs.ErrNotExist) {
			t.Errorf("句柄Stat失败降级写缓存后半截应被清理，Stat err = %v, want NotExist", serr)
		}
		logs := fx.logBuf.String()
		if !strings.Contains(logs, "半截已完整但读回失败") {
			t.Errorf("句柄Stat失败应留痕「半截已完整但读回失败」，实际:\n%s", logs)
		}
		if !strings.Contains(logs, "降级既有全量回源") {
			t.Errorf("句柄Stat失败应留痕「降级既有全量回源」，实际:\n%s", logs)
		}
		if strings.Contains(logs, "摘要不符") {
			t.Errorf("句柄Stat失败降级不应输出摘要不符日志，实际:\n%s", logs)
		}
	})
}
