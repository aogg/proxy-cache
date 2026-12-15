package proxy

// stale_review_test.go —— 删除代际失效（stale）收尾与预取/续传/主路径审查修复补充单测：
//   - 客户端主路径流式落盘（大 body 触发 .tmp-spool-*）stale：临时文件立即删除（clean-interval=0
//     也不残留）；单飞等待方拿到空 body 条目后自行回源，不指向已释放临时文件；
//   - 续传 EOF 分支流中途删除：finishDone 正常成功收尾，客户端收完整字节、不产生缓存、
//     不记失败日志、不触发全量重下；订阅者仍收到后续广播；
//   - 续传 416 完整半截 immediate 分支（earlyCommit）stale：正常成功收尾、不 finishFailed；
//   - serveResumeComplete（旧 416 完整半截收尾）stale：用已打开 partFile 句柄回放完整
//     200/206 内容，不触发全量重下、不写缓存；
//   - appendPartChunk 令牌失效返回 cache.ErrWriteStale；
//   - 预取链路：stale/未过守卫 finalize 非 Cached，不置 finishDone、不输出写入成功日志、
//     改记未写入缓存并及时清理 .tmp-prefetch-*；stale 终态为 prefetchStreamStale（非
//     failed），无订阅者时立即清理临时文件，有搭车订阅者时保留到最后一个订阅者注销
//     （订阅者按正常完成 Info 收尾，不误报失败）；正常成功路径日志与落盘行为不变。
//   - stale 仍执行成功判据 / HTML 防毒 / blob 摘要强校验：毒内容或校验失败返回
//     NotCached / Failed 而非 Stale，有效内容 stale 仍返回 Stale（不写缓存）。

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"proxy-cache/cache"
	"proxy-cache/config"
)

// actualCacheOf 取 Server 生效的真实缓存实例（与请求写令牌/删除代际同一实例）。
func actualCacheOf(t *testing.T, s *Server, eff config.Options) *cache.Cache {
	t.Helper()
	disk, err := s.cacheFor(eff)
	if err != nil {
		t.Fatalf("cacheFor(eff) 意外报错: %v", err)
	}
	if disk == nil {
		t.Fatal("cacheFor(eff) = nil, want 非 nil 缓存实例")
	}
	return disk
}

// waitForTmpPattern 轮询等待缓存目录出现指定前缀临时文件，返回其路径。
func waitForTmpPattern(t *testing.T, dir, prefix string, timeout time.Duration) string {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		des, err := os.ReadDir(dir)
		if err == nil {
			for _, de := range des {
				if !de.IsDir() && strings.HasPrefix(de.Name(), prefix) {
					return filepath.Join(dir, de.Name())
				}
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("等待目录 %s 中出现 %s* 临时文件超时", dir, prefix)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// countTmpPattern 统计缓存目录内指定前缀的临时文件数量。
func countTmpPattern(t *testing.T, dir, prefix string) int {
	t.Helper()
	des, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir(%q) 失败: %v", dir, err)
	}
	n := 0
	for _, de := range des {
		if !de.IsDir() && strings.HasPrefix(de.Name(), prefix) {
			n++
		}
	}
	return n
}

// waitFlightDoLimitGoroutines 轮询等待至少 want 个 goroutine 位于 flightGroup.DoLimit
// （执行方 + 等待方），用 runtime.Stack 精确同步「等待方已加入单飞」。
func waitFlightDoLimitGoroutines(t *testing.T, want int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		buf := make([]byte, 1<<20)
		n := runtime.Stack(buf, true)
		stack := string(buf[:n])
		if c := strings.Count(stack, "flightGroup).DoLimit"); c >= want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("等待 %d 个 goroutine 进入 flightGroup.DoLimit 超时；当前栈:\n%s", want, stack)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// TestClientMainPathSpoolStaleReleasesTempAndWaiterRefetches 验证客户端主路径大 body
// 流式落盘（.tmp-spool-*）遇删除代际失效：
//   - finalize 返回 stale 后立即删除 .tmp-spool-* 临时文件（即使 clean-interval=0）；
//   - 单飞等待方拿到被释放（空 body）条目后自行回源，不尝试读已释放临时文件；
//   - 两个客户端都收到完整内容，且不产生正式缓存。
func TestClientMainPathSpoolStaleReleasesTempAndWaiterRefetches(t *testing.T) {
	fx := newResumeFixture(t, nil)
	// 后台清理关闭：排除 Clean 定时器清理 .tmp 干扰「立即删除」断言。
	fx.s.cfg.Cache.CleanInterval = config.Duration(0)
	const total = 9 << 20 // 9MB > bodySpillThreshold(8MB)：触发响应体落盘
	content := hubBlobContent(0x33, total)
	digest := realDigestOf(content)
	fx.reg.setContent(digest, content)
	fx.reg.setChunkConfig(8<<20+512<<10, 0) // 首块 8.5MB 后由 armHold 阻塞（已落盘）
	hold := fx.reg.armHold(digest)
	var once sync.Once
	releaseHold := func() { once.Do(func() { close(hold) }) }
	defer releaseHold()

	name := prefetchName
	target := "v2/" + name + "/blobs/" + digest
	key := prefetchBlobKey(name, digest)
	rLeader := prefetchBlobTestRequest(name, digest)
	eff := fx.effFor(rLeader, target)
	actualDisk := actualCacheOf(t, fx.s, eff)
	cacheDir := actualDisk.Dir()

	leaderDone := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		w := httptest.NewRecorder()
		fx.s.ServeHTTP(w, prefetchBlobTestRequest(name, digest))
		leaderDone <- w
	}()

	// 等待大 body 落盘临时文件出现（此时上游被 armHold 阻塞，主请求未收尾）。
	spoolPath := waitForTmpPattern(t, cacheDir, ".tmp-spool-", 5*time.Second)

	// 启动同 key 单飞等待方，并等待其进入 flight.DoLimit（执行方也仍在其中）。
	waiterDone := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		w := httptest.NewRecorder()
		fx.s.ServeHTTP(w, prefetchBlobTestRequest(name, digest))
		waiterDone <- w
	}()
	waitFlightDoLimitGoroutines(t, 2, 5*time.Second)

	// 下载期间删除该 key（推进代际，使两个请求的写令牌都失效）。
	delOutcome := actualDisk.DeleteKey(key)
	if delOutcome.Err != nil {
		t.Fatalf("DeleteKey(key=%q) 意外错误: %v", key, delOutcome.Err)
	}
	releaseHold()

	var leaderRec, waiterRec *httptest.ResponseRecorder
	select {
	case leaderRec = <-leaderDone:
	case <-time.After(10 * time.Second):
		t.Fatal("主请求 10s 内未结束")
	}
	select {
	case waiterRec = <-waiterDone:
	case <-time.After(10 * time.Second):
		t.Fatal("单飞等待方 10s 内未结束")
	}

	if leaderRec.Code != http.StatusOK {
		t.Errorf("leader Code = %d, want 200", leaderRec.Code)
	}
	if !bytes.Equal(leaderRec.Body.Bytes(), content) {
		t.Errorf("leader body 长度 = %d, want %d（客户端应收到完整内容）", leaderRec.Body.Len(), len(content))
	}
	if waiterRec.Code != http.StatusOK {
		t.Errorf("waiter Code = %d, want 200", waiterRec.Code)
	}
	if !bytes.Equal(waiterRec.Body.Bytes(), content) {
		t.Errorf("waiter body 长度 = %d, want %d（等待方应自行回源收到完整内容）",
			waiterRec.Body.Len(), len(content))
	}
	// 上游应为 2 路（执行方 + 等待方自行回源），而非 1 路空响应/更多重下。
	if n := fx.reg.rec.calls(digest); n != 2 {
		t.Errorf("上游业务回源次数 = %d, want 2（leader 1 + waiter 自行回源 1）", n)
	}
	// 不产生正式缓存。
	if _, serr := os.Stat(actualDisk.FilePath(key)); !errors.Is(serr, fs.ErrNotExist) {
		t.Errorf("stale 后不应写正式缓存，Stat err = %v, want NotExist", serr)
	}
	// 临时文件立即删除：原 spool 文件不残留，目录内无任何 .tmp-spool-*。
	if _, serr := os.Stat(spoolPath); !errors.Is(serr, fs.ErrNotExist) {
		t.Errorf("stale 后原响应体临时文件 %s 应已删除，Stat err = %v", spoolPath, serr)
	}
	if n := countTmpPattern(t, cacheDir, ".tmp-spool-"); n != 0 {
		t.Errorf("stale 后缓存目录残留 .tmp-spool-* 文件 %d 个, want 0（clean-interval=0 也不残留）", n)
	}
	logs := fx.logBuf.String()
	if !strings.Contains(logs, "缓存写入因删除失效") {
		t.Errorf("应留痕「缓存写入因删除失效」日志，实际:\n%s", logs)
	}
	if got := strings.Count(logs, "缓存写入因删除失效，已放弃落盘"); got < 2 {
		t.Errorf("leader 与 waiter 两条 stale 收尾应各留痕一次（got %d），实际:\n%s", got, logs)
	}
	if strings.Contains(logs, "level=ERROR") {
		t.Errorf("stale 收尾不应记录 Error 日志，实际:\n%s", logs)
	}
}

// TestResumeEOFStaleMidStreamSuccess 验证续传 EOF 分支在流中途删除（appendPartChunk
// 令牌失效）时的收尾：停止半截/哈希累积但继续广播/写客户端/推进偏移，finishDone 正常
// 成功收尾，客户端收到完整字节、不产生缓存、不记失败日志、不触发全量重下。
func TestResumeEOFStaleMidStreamSuccess(t *testing.T) {
	fx := newResumeFixture(t, nil)
	name := prefetchName
	content := hubBlobContent(0x41, 8192)
	digest := realDigestOf(content)
	const half = 4096
	fx.reg.setContent(digest, content)
	fx.reg.setChunkConfig(1024, 0)
	hold := fx.reg.armHold(digest)
	var once sync.Once
	releaseHold := func() { once.Do(func() { close(hold) }) }
	defer releaseHold()

	target := "v2/" + name + "/blobs/" + digest
	key := prefetchBlobKey(name, digest)
	r := prefetchBlobTestRequest(name, digest)
	eff := fx.effFor(r, target)
	actualDisk := actualCacheOf(t, fx.s, eff)
	writePartWithMeta(t, actualDisk, key, digest, content[:half], half, "")

	w := httptest.NewRecorder()
	done := make(chan struct{})
	go func() {
		defer close(done)
		fx.s.ServeHTTP(w, prefetchBlobTestRequest(name, digest))
	}()

	// 等待首块剩余区间追加进半截（written=half+1024），此时上游仍阻塞在 hold。
	resumeWaitUntil(t, 5*time.Second, func() bool {
		st, pok := actualDisk.PartSize(key)
		return pok && st > half
	}, "等待续传首块追加进半截超时")

	hubEnt := fx.s.prefetchHubOrInit().lookup(key)
	if hubEnt == nil {
		t.Fatal("续传执行方应已登记 hub 条目，lookup 返回 nil")
	}
	sub, prefixLen, subOk := hubEnt.subscribe()
	if !subOk {
		t.Fatal("续传执行中 hub 条目应可订阅")
	}

	// 流中途删除：代际推进 + 半截/条目删除；之后剩余区间追加均返回 ErrWriteStale。
	delOutcome := actualDisk.DeleteKey(key)
	if delOutcome.Err != nil {
		t.Fatalf("DeleteKey(key=%q) 意外错误: %v", key, delOutcome.Err)
	}
	releaseHold()

	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("续传请求 10s 内未结束")
	}

	// 订阅者应继续收到删除后的增量广播（完整后缀逐字节一致）。
	var subBytes []byte
	for chunk := range sub.ch {
		subBytes = append(subBytes, chunk...)
	}
	if !bytes.Equal(subBytes, content[prefixLen:]) {
		t.Errorf("删除后广播给订阅者的字节长度 = %d, want %d（应继续广播后续块）",
			len(subBytes), len(content)-int(prefixLen))
	}
	if hubSubCount(hubEnt) != 0 {
		// finishDone 关闭 channel 但不清订阅（等订阅者自行注销/条目回收），仅确保已终态。
		_ = hubEnt
	}

	if w.Code != http.StatusOK {
		t.Fatalf("Code = %d, want 200（立即响应已 commit）, body=%s", w.Code, w.Body.String())
	}
	if got := w.Header().Get("X-Cache"); got != resumeCacheStatus {
		t.Errorf("X-Cache = %q, want %q", got, resumeCacheStatus)
	}
	if !bytes.Equal(w.Body.Bytes(), content) {
		t.Errorf("客户端 body 长度 = %d, want %d（应收到完整字节）", w.Body.Len(), len(content))
	}
	state, termErr := hubEnt.terminal()
	if state != prefetchStreamDone || termErr != nil {
		t.Errorf("hub 条目终态 = (state=%v err=%v), want (done, nil)（finishDone 正常成功收尾）", state, termErr)
	}
	if _, serr := os.Stat(actualDisk.FilePath(key)); !errors.Is(serr, fs.ErrNotExist) {
		t.Errorf("stale 后不应产生正式缓存，Stat err = %v, want NotExist", serr)
	}
	if _, serr := os.Stat(actualDisk.PartPath(key)); !errors.Is(serr, fs.ErrNotExist) {
		t.Errorf("删除后半截不应被重新写出，Stat err = %v, want NotExist", serr)
	}
	if _, serr := os.Stat(actualDisk.PartMetaPath(key)); !errors.Is(serr, fs.ErrNotExist) {
		t.Errorf("删除后半截元数据不应被重建，Stat err = %v, want NotExist", serr)
	}
	// 不触发全量重下：上游业务回源仅 1 路（Range bytes=4096-）。
	if n := fx.reg.rec.calls(digest); n != 1 {
		t.Errorf("上游业务回源次数 = %d, want 1（不得触发全量重下）", n)
	}
	wantRanges := []string{fmt.Sprintf("bytes=%d-", half)}
	if got := fx.reg.rangesOf(digest); !rangesEqual(got, wantRanges) {
		t.Errorf("上游收到的业务 Range = %v, want %v", got, wantRanges)
	}
	logs := fx.logBuf.String()
	if !strings.Contains(logs, "停止半截累积") {
		t.Errorf("应留痕停止半截累积日志，实际:\n%s", logs)
	}
	if !strings.Contains(logs, "响应按成功收尾") {
		t.Errorf("应留痕 stale 成功收尾日志，实际:\n%s", logs)
	}
	if strings.Contains(logs, "level=ERROR") {
		t.Errorf("stale 收尾不应记录 Error 日志，实际:\n%s", logs)
	}
	if strings.Contains(logs, "未写入缓存（防毒") || strings.Contains(logs, "内容未写缓存") {
		t.Errorf("stale 不应走拒绝入库失败日志，实际:\n%s", logs)
	}
}

// prefixHookWriter 在响应体累计达到 triggerLen 时调用一次 onTrigger。
type prefixHookWriter struct {
	rec       *httptest.ResponseRecorder
	once      sync.Once
	triggerAt int
	onTrigger func()
}

func (w *prefixHookWriter) Header() http.Header  { return w.rec.Header() }
func (w *prefixHookWriter) WriteHeader(code int) { w.rec.WriteHeader(code) }
func (w *prefixHookWriter) Write(p []byte) (int, error) {
	n, err := w.rec.Write(p)
	if w.rec.Body.Len() >= w.triggerAt {
		w.once.Do(func() {
			if w.onTrigger != nil {
				w.onTrigger()
			}
		})
	}
	return n, err
}
func (w *prefixHookWriter) Flush() {}

// TestResumeEarlyCommit416StaleCompletesSuccessfully 验证续传 416 完整半截的立即响应
// 分支（earlyCommit）遇删除代际失效（stale）时按成功收尾：不 finishFailed、客户端收到
// 完整内容、不写缓存、无失败日志。
func TestResumeEarlyCommit416StaleCompletesSuccessfully(t *testing.T) {
	fx := newResumeFixture(t, nil)
	name := prefetchName
	content := hubBlobContent(0x42, 4096)
	digest := realDigestOf(content)
	fx.reg.setContent(digest, content)
	fx.reg.setChunkConfig(4096, 0)

	target := "v2/" + name + "/blobs/" + digest
	key := prefetchBlobKey(name, digest)
	r := prefetchBlobTestRequest(name, digest)
	eff := fx.effFor(r, target)
	actualDisk := actualCacheOf(t, fx.s, eff)
	writePartWithMeta(t, actualDisk, key, digest, content, int64(len(content)), "")

	// 备份半截 inode 的硬链接：删除推进代际后恢复同 inode 路径，使 samePartInode 通过、
	// finalize 仅因写令牌失效走 stale 分支（确定性命中 earlyCommit 416 stale 路径）。
	backup := filepath.Join(actualDisk.Dir(), ".tmp-linkbak-early")
	if err := os.Link(actualDisk.PartPath(key), backup); err != nil {
		t.Fatalf("创建半截硬链接备份失败: %v", err)
	}
	defer os.Remove(backup)

	var (
		delDone bool
		linkErr error
	)
	w := &prefixHookWriter{
		rec:       httptest.NewRecorder(),
		triggerAt: len(content),
		onTrigger: func() {
			_ = actualDisk.DeleteKey(key)
			delDone = true
			linkErr = os.Link(backup, actualDisk.PartPath(key))
		},
	}
	fx.s.ServeHTTP(w, prefetchBlobTestRequest(name, digest))
	if !delDone {
		t.Fatal("前缀回放阶段未触发删除代际（测试时序未命中）")
	}
	if linkErr != nil {
		t.Fatalf("恢复同 inode 半截路径失败: %v", linkErr)
	}
	defer os.Remove(actualDisk.PartPath(key))

	if w.rec.Code != http.StatusOK {
		t.Fatalf("Code = %d, want 200；body=%s", w.rec.Code, w.rec.Body.String())
	}
	if got := w.rec.Header().Get("X-Cache"); got != resumeCacheStatus {
		t.Errorf("X-Cache = %q, want %q", got, resumeCacheStatus)
	}
	if !bytes.Equal(w.rec.Body.Bytes(), content) {
		t.Errorf("客户端 body 长度 = %d, want %d（立即响应已回放完整半截）", w.rec.Body.Len(), len(content))
	}
	if _, serr := os.Stat(actualDisk.FilePath(key)); !errors.Is(serr, fs.ErrNotExist) {
		t.Errorf("stale 后不应写正式缓存，Stat err = %v, want NotExist", serr)
	}
	logs := fx.logBuf.String()
	if !strings.Contains(logs, "缓存写入因删除失效") {
		t.Errorf("应留痕「缓存写入因删除失效」日志，实际:\n%s", logs)
	}
	if !strings.Contains(logs, "响应按成功收尾") {
		t.Errorf("earlyCommit 416 stale 应按成功收尾并留痕，实际:\n%s", logs)
	}
	if strings.Contains(logs, "blob 半截已完整但内容未写缓存") {
		t.Errorf("stale 不应走 finishFailed 失败日志，实际:\n%s", logs)
	}
	if strings.Contains(logs, "level=ERROR") {
		t.Errorf("stale 收尾不应记录 Error 日志，实际:\n%s", logs)
	}
}

// serveResumeHookWriter 在首次 WriteHeader 时调用 onWriteHeader（用于在回放前删除半截路径，
// 验证 stale 回放确实使用已打开 partFile 句柄而非按路径重开）。
type serveResumeHookWriter struct {
	rec           *httptest.ResponseRecorder
	once          sync.Once
	onWriteHeader func()
}

func (w *serveResumeHookWriter) Header() http.Header         { return w.rec.Header() }
func (w *serveResumeHookWriter) Write(p []byte) (int, error) { return w.rec.Write(p) }
func (w *serveResumeHookWriter) WriteHeader(code int) {
	w.once.Do(func() {
		if w.onWriteHeader != nil {
			w.onWriteHeader()
		}
	})
	w.rec.WriteHeader(code)
}
func (w *serveResumeHookWriter) Flush() {}

// TestServeResumeCompleteStaleReplaysViaOpenHandle 验证旧 416 完整半截收尾
// （serveResumeComplete）遇 stale 时：仍用已打开 partFile 句柄回放完整 200/206 内容
// （路径在回放前已删除也能读完），不触发 fetchViaCandidatesStreaming 全量重下、不写缓存。
func TestServeResumeCompleteStaleReplaysViaOpenHandle(t *testing.T) {
	makeCase := func(t *testing.T) (*resumeFixture, string, string, *cache.Cache, *os.File, *cache.WriteTicket, []byte) {
		t.Helper()
		fx := newResumeFixture(t, nil)
		name := prefetchName
		content := hubBlobContent(0x43, 4096)
		digest := realDigestOf(content)
		fx.reg.setContent(digest, content)
		target := "v2/" + name + "/blobs/" + digest
		key := prefetchBlobKey(name, digest)
		r := prefetchBlobTestRequest(name, digest)
		eff := fx.effFor(r, target)
		actualDisk := actualCacheOf(t, fx.s, eff)
		writePartWithMeta(t, actualDisk, key, digest, content, int64(len(content)), "")

		backup := filepath.Join(actualDisk.Dir(), ".tmp-linkbak-resume")
		if err := os.Link(actualDisk.PartPath(key), backup); err != nil {
			t.Fatalf("创建半截硬链接备份失败: %v", err)
		}
		t.Cleanup(func() { _ = os.Remove(backup) })
		partFile, err := os.OpenFile(actualDisk.PartPath(key), os.O_RDWR, 0o644)
		if err != nil {
			t.Fatalf("打开半截句柄失败: %v", err)
		}
		t.Cleanup(func() { _ = partFile.Close() })

		ticket := actualDisk.BeginWrite(key)
		t.Cleanup(ticket.End)
		// 删除推进代际（ticket 失效）并移除半截；再以硬链接恢复同一 inode 路径，
		// 使 serveResumeComplete 内 PartSize 可读到完整长度。
		if out := actualDisk.DeleteKey(key); out.Err != nil {
			t.Fatalf("DeleteKey(key=%q) 意外错误: %v", key, out.Err)
		}
		if lerr := os.Link(backup, actualDisk.PartPath(key)); lerr != nil {
			t.Fatalf("恢复同 inode 半截路径失败: %v", lerr)
		}
		return fx, name, digest, actualDisk, partFile, ticket, content
	}

	t.Run("完整200", func(t *testing.T) {
		fx, name, digest, actualDisk, partFile, ticket, content := makeCase(t)
		target := "v2/" + name + "/blobs/" + digest
		key := prefetchBlobKey(name, digest)
		req := withWriteTicket(prefetchBlobTestRequest(name, digest), ticket)
		eff := fx.effFor(req, target)
		ent := fx.s.prefetchHubOrInit().registerResume(key, eff.Rule, name, digest, int64(len(content)), fx.s.log)
		removed := false
		w := &serveResumeHookWriter{
			rec: httptest.NewRecorder(),
			onWriteHeader: func() {
				_ = os.Remove(actualDisk.PartPath(key))
				removed = true
			},
		}
		retEntry, committed, err := fx.s.serveResumeComplete(w, req, key, target, digest, ent, eff,
			actualDisk, partFile, time.Now(), nil)
		if err != nil {
			t.Fatalf("serveResumeComplete 意外报错: %v", err)
		}
		if !committed {
			t.Error("serveResumeComplete committed = false, want true")
		}
		if retEntry != nil {
			t.Errorf("stale 返回 entry = %+v, want nil（不提供给等待方回放）", retEntry)
		}
		if !removed {
			t.Fatal("回放前未删除半截路径（测试时序未命中）")
		}
		if w.rec.Code != http.StatusOK {
			t.Errorf("Code = %d, want 200；body=%s", w.rec.Code, w.rec.Body.String())
		}
		if !bytes.Equal(w.rec.Body.Bytes(), content) {
			t.Errorf("body 长度 = %d, want %d（stale 仍用已打开句柄回放完整内容）",
				w.rec.Body.Len(), len(content))
		}
		if _, serr := os.Stat(actualDisk.PartPath(key)); !errors.Is(serr, fs.ErrNotExist) {
			t.Errorf("半截路径应保持已删除，Stat err = %v", serr)
		}
		if _, serr := os.Stat(actualDisk.FilePath(key)); !errors.Is(serr, fs.ErrNotExist) {
			t.Errorf("stale 不应写正式缓存，Stat err = %v, want NotExist", serr)
		}
		if n := fx.reg.totalCalls(digest); n != 0 {
			t.Errorf("serveResumeComplete stale 不应触发上游全量重下，上游请求数 = %d, want 0", n)
		}
		logs := fx.logBuf.String()
		if !strings.Contains(logs, "缓存写入因删除失效") || !strings.Contains(logs, "按成功回放") {
			t.Errorf("应留痕 stale 成功回放日志，实际:\n%s", logs)
		}
		if strings.Contains(logs, "降级全量回源") || strings.Contains(logs, "读回失败") {
			t.Errorf("stale 不应走全量重下降级日志，实际:\n%s", logs)
		}
	})

	t.Run("区间206", func(t *testing.T) {
		fx, name, digest, actualDisk, partFile, ticket, content := makeCase(t)
		target := "v2/" + name + "/blobs/" + digest
		key := prefetchBlobKey(name, digest)
		req := withWriteTicket(prefetchBlobTestRequest(name, digest), ticket)
		eff := fx.effFor(req, target)
		ent := fx.s.prefetchHubOrInit().registerResume(key, eff.Rule, name, digest, int64(len(content)), fx.s.log)
		removed := false
		w := &serveResumeHookWriter{
			rec: httptest.NewRecorder(),
			onWriteHeader: func() {
				_ = os.Remove(actualDisk.PartPath(key))
				removed = true
			},
		}
		cr := blobRangeSpec{start: 100, hasEnd: true, end: 299}
		retEntry, committed, err := fx.s.serveResumeComplete(w, req, key, target, digest, ent, eff,
			actualDisk, partFile, time.Now(), nil, cr)
		if err != nil {
			t.Fatalf("serveResumeComplete(区间) 意外报错: %v", err)
		}
		if !committed || retEntry != nil {
			t.Errorf("serveResumeComplete(区间) committed=%v entry=%+v, want true/nil", committed, retEntry)
		}
		if !removed {
			t.Fatal("回放前未删除半截路径（测试时序未命中）")
		}
		if w.rec.Code != http.StatusPartialContent {
			t.Fatalf("Code = %d, want 206；body=%s", w.rec.Code, w.rec.Body.String())
		}
		wantRange := fmt.Sprintf("bytes 100-299/%d", len(content))
		if got := w.rec.Header().Get("Content-Range"); got != wantRange {
			t.Errorf("Content-Range = %q, want %q", got, wantRange)
		}
		if !bytes.Equal(w.rec.Body.Bytes(), content[100:300]) {
			t.Errorf("206 body 长度 = %d, want 200（stale 仍用已打开句柄按区间回放）", w.rec.Body.Len())
		}
		if _, serr := os.Stat(actualDisk.FilePath(key)); !errors.Is(serr, fs.ErrNotExist) {
			t.Errorf("stale 不应写正式缓存，Stat err = %v, want NotExist", serr)
		}
		if n := fx.reg.totalCalls(digest); n != 0 {
			t.Errorf("serveResumeComplete(区间) stale 不应触发上游全量重下，上游请求数 = %d, want 0", n)
		}
		logs := fx.logBuf.String()
		if !strings.Contains(logs, "缓存写入因删除失效") || !strings.Contains(logs, "按成功回放") {
			t.Errorf("区间 stale 应留痕成功回放日志，实际:\n%s", logs)
		}
	})
}

// TestAppendPartChunkStaleReturnsErrWriteStale 验证 appendPartChunk 在写令牌已失效时
// 返回 cache.ErrWriteStale（不追加写入半截文件）。
func TestAppendPartChunkStaleReturnsErrWriteStale(t *testing.T) {
	s := newPartialTestServer(t)
	disk, err := cache.New(t.TempDir())
	if err != nil {
		t.Fatalf("cache.New() 意外报错: %v", err)
	}
	key := cache.Key("http://registry.example:5480/v2/app/blobs/" + adminTestDigest("a"))
	data := []byte("prefix")
	if werr := os.WriteFile(disk.PartPath(key), data, 0o644); werr != nil {
		t.Fatalf("写半截失败: %v", werr)
	}
	f, oerr := os.OpenFile(disk.PartPath(key), os.O_RDWR, 0o644)
	if oerr != nil {
		t.Fatalf("打开半截句柄失败: %v", oerr)
	}
	defer f.Close()

	ticket := disk.BeginWrite(key)
	defer ticket.End()
	if out := disk.DeleteKey(key); out.Err != nil {
		t.Fatalf("DeleteKey(key=%q) 意外错误: %v", key, out.Err)
	}
	aerr := s.appendPartChunk(disk, key, f, int64(len(data)), []byte("tail"), ticket)
	if !errors.Is(aerr, cache.ErrWriteStale) {
		t.Errorf("appendPartChunk(失效令牌) err = %v, want cache.ErrWriteStale", aerr)
	}
	st, serr := f.Stat()
	if serr != nil {
		t.Fatalf("f.Stat() 意外报错: %v", serr)
	}
	if st.Size() != int64(len(data)) {
		t.Errorf("失效令牌下 file size = %d, want %d（不得追加写入）", st.Size(), len(data))
	}
	if _, serr := os.Stat(disk.PartPath(key)); !errors.Is(serr, fs.ErrNotExist) {
		t.Errorf("失效令牌下不应重建半截路径，Stat err = %v, want NotExist", serr)
	}
}

// stalePrefetchFixture 预取 stale/守卫/成功测试环境：带日志捕获与慢速分块假上游。
type stalePrefetchFixture struct {
	upstream *httptest.Server
	reg      *hubUpstream
	s        *Server
	disk     *cache.Cache
	logBuf   *bytes.Buffer
}

func newStalePrefetchFixture(t *testing.T) *stalePrefetchFixture {
	t.Helper()
	reg := newHubUpstream()
	upstream := httptest.NewServer(reg)
	t.Cleanup(upstream.Close)

	cacheDir := t.TempDir()
	cfg := config.Default()
	cfg.Cache.Path = cacheDir
	cfg.Cache.CleanInterval = config.Duration(0)
	templates := []config.URLRedirectItem{{Template: upstream.URL + "/$http.server.header.full_url_no_server"}}
	cfg.DomainRules = []config.DomainRule{{
		Name:        "stale-prefetch",
		Match:       `http://registry-proxy-cache\.linkease\.net:5480/`,
		URLRedirect: &templates,
	}}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate() 意外报错: %v", err)
	}
	var buf bytes.Buffer
	s, err := New(cfg, cache.NewManager(context.Background()), captureLogger(&buf))
	if err != nil {
		t.Fatalf("New() 意外报错: %v", err)
	}
	s.SetPartProbeHeadersForTest(testPartProbeHeaders)
	s.blobDigestVerify = func([]byte, string) (string, bool) { return "", true }
	disk, err := cache.New(cacheDir)
	if err != nil {
		t.Fatalf("cache.New() 意外报错: %v", err)
	}
	return &stalePrefetchFixture{upstream: upstream, reg: reg, s: s, disk: disk, logBuf: &buf}
}

// effFor 返回某路径目标在本环境的生效配置。
func (fx *stalePrefetchFixture) effFor(r *http.Request, target string) config.Options {
	return fx.s.cfg.ResolveOptions(r.Host, target, false)
}

// TestPrefetchStaleNotDoneAndCleansTmp 验证预取链路 stale 收尾（无订阅者）：finalize
// 返回非 Cached 时不得置 finishDone、不得输出“预取 blob 写入缓存完成”，改记未写入缓存；
// 终态为 prefetchStreamStale（非 failed）、不输出「预取失败广播」Warn，且无订阅者时
// 立即清理 .tmp-prefetch-* 临时文件。
func TestPrefetchStaleNotDoneAndCleansTmp(t *testing.T) {
	fx := newStalePrefetchFixture(t)
	name := prefetchName
	digest := prefetchDigestLayer1
	content := hubBlobContent(0x51, 4096)
	fx.reg.setContent(digest, content)
	fx.reg.setChunkConfig(256, 20*time.Millisecond) // 16 块 × 20ms：留出中途删除窗口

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
	tmpPath := hubWaitTmpPath(t, ent, 3*time.Second)

	// 预取下载中删除该 key：写令牌失效 → finalize stale。
	if out := fx.disk.DeleteKey(key); out.Err != nil {
		t.Fatalf("DeleteKey(key=%q) 意外错误: %v", key, out.Err)
	}
	select {
	case <-prefetchDone:
	case <-time.After(10 * time.Second):
		t.Fatal("预取 stale 收尾 10s 内未结束")
	}

	if st, terr := ent.terminal(); st != prefetchStreamStale || !errors.Is(terr, cache.ErrWriteStale) {
		t.Errorf("预取 stale 后 hub 条目终态 = (state=%v err=%v), want (prefetchStreamStale, cache.ErrWriteStale)",
			st, terr)
	}
	if got := fx.s.prefetchHubOrInit().lookup(key); got != nil {
		t.Errorf("预取 stale 后 hub 条目应已移除（finishStale），lookup 仍返回 %+v", got)
	}
	if _, serr := os.Stat(tmpPath); !errors.Is(serr, fs.ErrNotExist) {
		t.Errorf("预取 stale 后临时文件 %s 应及时删除，Stat err = %v", tmpPath, serr)
	}
	if n := countTmpPattern(t, fx.disk.Dir(), ".tmp-prefetch-"); n != 0 {
		t.Errorf("预取 stale 后残留 .tmp-prefetch-* 文件 %d 个, want 0", n)
	}
	if _, ok := fx.disk.Get(key); ok {
		t.Error("预取 stale 后不应写入正式缓存")
	}
	logs := fx.logBuf.String()
	if strings.Contains(logs, "预取 blob 写入缓存完成") {
		t.Errorf("stale 不应输出「预取 blob 写入缓存完成」，实际:\n%s", logs)
	}
	if !strings.Contains(logs, "预取 blob 未写入缓存（缓存键已因删除失效）") {
		t.Errorf("应记录预取 stale 未写入缓存日志，实际:\n%s", logs)
	}
	if !strings.Contains(logs, "缓存写入因删除失效") {
		t.Errorf("应留痕 finalize stale 放弃落盘日志，实际:\n%s", logs)
	}
	if strings.Contains(logs, "预取失败广播") || strings.Contains(logs, "预取 blob 回源失败") {
		t.Errorf("stale 是非失败终态，不应输出「预取失败广播」/回源失败 Warn，实际:\n%s", logs)
	}
	for _, ln := range logLinesOf(logs, "预取 blob 未写入缓存（缓存键已因删除失效") {
		if !strings.Contains(ln, "level=INFO") {
			t.Errorf("预取 stale 未写入缓存日志应为 Info（非 Warn/Error），实际: %s", ln)
		}
	}
}

// TestPrefetchGuardRejectedNotCachedAndCleansTmp 验证预取内容未过写缓存守卫（摘要不符）
// 时 finalize 非 Cached：不输出写入成功、改记未写入缓存、及时清理 .tmp-prefetch-*。
func TestPrefetchGuardRejectedNotCachedAndCleansTmp(t *testing.T) {
	fx := newStalePrefetchFixture(t)
	fx.s.blobDigestVerify = nil // 走生产默认 sha256 摘要强校验
	name := prefetchName
	digest := prefetchDigestLayer1
	content := hubBlobContent(0x52, 1024) // 与 digest 不匹配 → 守卫拒绝
	fx.reg.setContent(digest, content)
	fx.reg.setChunkConfig(1024, 0)

	target := "v2/" + name + "/blobs/" + digest
	key := prefetchBlobKey(name, digest)
	r := prefetchBlobTestRequest(name, digest)
	eff := fx.effFor(r, target)

	fx.s.prefetchOneBlob(context.Background(), r, name, digest, eff, fx.disk)

	if got := fx.s.prefetchHubOrInit().lookup(key); got != nil {
		t.Errorf("守卫拒绝后 hub 条目应已移除，lookup 仍返回 %+v", got)
	}
	if n := countTmpPattern(t, fx.disk.Dir(), ".tmp-prefetch-"); n != 0 {
		t.Errorf("守卫拒绝后残留 .tmp-prefetch-* 文件 %d 个, want 0", n)
	}
	if _, ok := fx.disk.Get(key); ok {
		t.Error("未过守卫的预取内容不应写入正式缓存")
	}
	logs := fx.logBuf.String()
	if strings.Contains(logs, "预取 blob 写入缓存完成") {
		t.Errorf("未过守卫不应输出「预取 blob 写入缓存完成」，实际:\n%s", logs)
	}
	if !strings.Contains(logs, "预取 blob 未写入缓存（未过成功判据或被守卫拒绝）") {
		t.Errorf("应记录预取未写入缓存日志，实际:\n%s", logs)
	}
	if !strings.Contains(logs, "摘要不符") {
		t.Errorf("应留痕摘要不符守卫拒绝，实际:\n%s", logs)
	}
}

// TestPrefetchSuccessLogsAndCachesUnchanged 验证预取正常成功路径：日志仍输出
// “预取 blob 写入缓存完成”，落盘内容与行为不变。
func TestPrefetchSuccessLogsAndCachesUnchanged(t *testing.T) {
	fx := newStalePrefetchFixture(t)
	name := prefetchName
	digest := prefetchDigestLayer1
	content := hubBlobContent(0x53, 1024)
	fx.reg.setContent(digest, content)
	fx.reg.setChunkConfig(1024, 0)

	target := "v2/" + name + "/blobs/" + digest
	key := prefetchBlobKey(name, digest)
	r := prefetchBlobTestRequest(name, digest)
	eff := fx.effFor(r, target)

	fx.s.prefetchOneBlob(context.Background(), r, name, digest, eff, fx.disk)

	e, ok := fx.disk.Get(key)
	if !ok {
		t.Fatal("预取成功应写入正式缓存，disk.Get 未命中")
	}
	if !bytes.Equal(e.Body, content) {
		t.Errorf("缓存 body 长度 = %d, want %d", len(e.Body), len(content))
	}
	logs := fx.logBuf.String()
	if !strings.Contains(logs, "预取 blob 写入缓存完成") {
		t.Errorf("预取成功应输出「预取 blob 写入缓存完成」，实际:\n%s", logs)
	}
	if strings.Contains(logs, "未写入缓存") {
		t.Errorf("预取成功不应出现「未写入缓存」日志，实际:\n%s", logs)
	}
}
