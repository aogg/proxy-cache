package proxy

// prefetch_stale_subscriber_review_test.go —— 复审修复 P5 预取 stale 搭车收尾补充单测：
//   - 预取 stale（删除代际失效）+ 有搭车订阅者：订阅者收到完整内容（X-Cache: PREFETCH），
//     终态为 prefetchStreamStale（非 failed），日志按 Info 记录未写入缓存与搭车完成，
//     不出现「预取失败广播」Warn；预取临时文件在订阅者仍消费时保留、订阅者结束后清理；
//   - 无订阅者时预取 stale 立即清理临时文件（见 stale_review_test.go 的既有用例，已适配）。

import (
	"bytes"
	"context"
	"errors"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"proxy-cache/cache"
)

// gatedResponseWriter 在首次 Write 时发信号并阻塞，直到测试 release：用于确定性保持
// 搭车订阅者在预取 finishStale 之后仍处于活跃状态（验证临时文件延后清理）。
type gatedResponseWriter struct {
	rec     *httptest.ResponseRecorder
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (w *gatedResponseWriter) Header() http.Header  { return w.rec.Header() }
func (w *gatedResponseWriter) WriteHeader(code int) { w.rec.WriteHeader(code) }
func (w *gatedResponseWriter) Write(p []byte) (int, error) {
	w.once.Do(func() {
		close(w.entered)
		<-w.release
	})
	return w.rec.Write(p)
}
func (w *gatedResponseWriter) Flush() {}

// TestPrefetchStaleWithSubscriberDeliversFullContentAndDeferredCleanup 验证 P5：
// 预取删除后进入 stale 终态时，搭车订阅者仍拿到完整内容并按正常完成 Info 收尾；
// 临时文件在订阅者消费期间保留，订阅者注销后清理。
func TestPrefetchStaleWithSubscriberDeliversFullContentAndDeferredCleanup(t *testing.T) {
	fx := newResumeFixture(t, nil)
	fx.s.blobDigestVerify = nil // 走生产默认 sha256 强校验（内容与 digest 真实匹配）
	name := prefetchName
	content := hubBlobContent(0x55, 8192)
	digest := realDigestOf(content)
	fx.reg.setContent(digest, content)
	fx.reg.setChunkConfig(1024, 0)
	hold := fx.reg.armHold(digest) // 首块后阻塞：确定订阅者挂上后再删除并放行
	var holdOnce sync.Once
	releaseHold := func() { holdOnce.Do(func() { close(hold) }) }
	defer releaseHold()

	target := "v2/" + name + "/blobs/" + digest
	key := prefetchBlobKey(name, digest)
	r := prefetchBlobTestRequest(name, digest)
	eff := fx.effFor(r, target)

	prefetchDone := make(chan struct{})
	go func() {
		defer close(prefetchDone)
		fx.s.prefetchOneBlob(context.Background(), r, name, digest, eff, fx.disk)
	}()
	ent := hubWaitEntry(t, fx.s, key, 3*time.Second)
	if !ent.waitHeaderReady(3 * time.Second) {
		t.Fatal("等待预取响应头快照就绪超时")
	}
	tmpPath := hubWaitTmpPath(t, ent, 3*time.Second)
	resumeWaitUntil(t, 3*time.Second, func() bool { return ent.writtenOf() > 0 }, "等待预取首块落盘超时")

	// 客户端搭车（gated writer 首次写入即阻塞，确保订阅者不会提前注销）。
	gw := &gatedResponseWriter{
		rec:     httptest.NewRecorder(),
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	var writerOnce sync.Once
	releaseWriter := func() { writerOnce.Do(func() { close(gw.release) }) }
	defer releaseWriter()
	clientDone := make(chan struct{})
	go func() {
		defer close(clientDone)
		fx.s.ServeHTTP(gw, prefetchBlobTestRequest(name, digest))
	}()
	hubWaitSubCount(t, ent, 1, 3*time.Second)

	// 删除推进代际使预取写令牌失效；随后放行上游读完剩余内容进入 EOF/finalize stale。
	if out := fx.disk.DeleteKey(key); out.Err != nil {
		t.Fatalf("DeleteKey(key=%q) 意外错误: %v", key, out.Err)
	}
	releaseHold()

	select {
	case <-prefetchDone:
	case <-time.After(10 * time.Second):
		t.Fatal("预取 stale 收尾 10s 内未结束")
	}
	select {
	case <-gw.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("搭车订阅者 3s 内未开始写响应体")
	}

	// 预取已收尾（stale），但订阅者仍阻塞在响应写入中：临时文件必须保留。
	if st, terr := ent.terminal(); st != prefetchStreamStale || !errors.Is(terr, cache.ErrWriteStale) {
		t.Errorf("预取 stale 终态 = (state=%v err=%v), want (prefetchStreamStale, cache.ErrWriteStale)", st, terr)
	}
	if got := fx.s.prefetchHubOrInit().lookup(key); got != nil {
		t.Errorf("stale 后 hub 条目应已移除，lookup 仍返回 %+v", got)
	}
	if _, serr := os.Stat(tmpPath); serr != nil {
		t.Errorf("仍有搭车订阅者时预取临时文件 %s 应保留，Stat err = %v", tmpPath, serr)
	}
	if _, ok := fx.disk.Get(key); ok {
		t.Error("预取 stale 不应写入正式缓存")
	}
	logsBefore := fx.logBuf.String()
	if strings.Contains(logsBefore, "预取失败广播") || strings.Contains(logsBefore, "预取 blob 回源失败") {
		t.Errorf("预取 stale 不应出现失败广播/回源失败 Warn，实际:\n%s", logsBefore)
	}
	if strings.Contains(logsBefore, "预取 blob 写入缓存完成") {
		t.Errorf("预取 stale 不应输出写入缓存完成日志，实际:\n%s", logsBefore)
	}
	staleLines := logLinesOf(logsBefore, "预取 blob 未写入缓存（缓存键已因删除失效")
	if len(staleLines) == 0 {
		t.Errorf("应记录预取 stale 未写入缓存 Info 日志，实际:\n%s", logsBefore)
	}
	for _, ln := range staleLines {
		if !strings.Contains(ln, "level=INFO") {
			t.Errorf("预取 stale 未写入缓存日志应为 Info（非 Warn/Error），实际: %s", ln)
		}
	}

	// 放行订阅者：客户端应收到完整内容，随后订阅注销并清理临时文件。
	releaseWriter()
	select {
	case <-clientDone:
	case <-time.After(10 * time.Second):
		t.Fatal("搭车客户端 10s 内未结束")
	}
	if got := gw.rec.Code; got != 200 {
		t.Errorf("搭车响应 Code = %d, want 200；body=%s", got, gw.rec.Body.String())
	}
	if got := gw.rec.Header().Get("X-Cache"); got != prefetchCacheStatus {
		t.Errorf("搭车响应 X-Cache = %q, want %q", got, prefetchCacheStatus)
	}
	if !bytes.Equal(gw.rec.Body.Bytes(), content) {
		t.Errorf("搭车响应 body 长度 = %d, want %d（订阅者应收到完整内容）", gw.rec.Body.Len(), len(content))
	}
	if _, serr := os.Stat(tmpPath); !errors.Is(serr, fs.ErrNotExist) {
		t.Errorf("订阅者结束后预取临时文件 %s 应已清理，Stat err = %v, want NotExist", tmpPath, serr)
	}
	if n := countTmpPattern(t, fx.disk.Dir(), ".tmp-prefetch-"); n != 0 {
		t.Errorf("订阅者结束后残留 .tmp-prefetch-* 文件 %d 个, want 0", n)
	}
	if _, ok := fx.disk.Get(key); ok {
		t.Error("预取 stale + 搭车完成后仍不应写入正式缓存")
	}
	logs := fx.logBuf.String()
	rideLines := logLinesOf(logs, "搭车完成（在途预取层已完整回放；预取缓存写入因删除失效未落盘）")
	if len(rideLines) == 0 {
		t.Errorf("搭车 stale 完成应输出 Info 完成日志，实际:\n%s", logs)
	}
	for _, ln := range rideLines {
		if !strings.Contains(ln, "level=INFO") {
			t.Errorf("搭车 stale 完成日志应为 Info（非 Warn/Error），实际: %s", ln)
		}
	}
	if strings.Contains(logs, "预取失败广播") {
		t.Errorf("预取 stale 搭车完成不应输出「预取失败广播」Warn，实际:\n%s", logs)
	}
	if strings.Contains(logs, "level=ERROR") {
		t.Errorf("预取 stale 收尾不应记录 Error 日志，实际:\n%s", logs)
	}
}
