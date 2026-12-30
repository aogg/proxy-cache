package proxy

// blob_share_download_test.go —— 「同一尚未下载完成的文件共享同一个下载任务」功能单测：
// 普通 docker 客户端冷缓存 MISS 成为流式执行方时也登记在途层（prefetch_hub），同 blob
// 的并发请求（flight 等待方超限自救等）全部搭上这一路，上游始终只有一路下载。全部使用
// httptest 假 registry 上游（不启动本服务、不发真实外网请求），缓存目录一律 t.TempDir()，
// 复用 prefetch_hub_test.go 的 hubFixture / hubUpstream（含 holdCont「首块后阻塞、放行后
// 继续发完」闸门）/ hubWaitEntry / hubWaitSubCount / blobConcGatedWriter 等既有测试基建。
// 覆盖：
//   - N 个并发客户端同 blob（hub 为空）：flight 合并出唯一执行方——上游对该 blob 仅 1 路
//     请求、全部客户端拿到完整一致 body（验收 1/4 主路径）；
//   - flight 等待方超限转搭车（holdCont 拉长执行方在途窗口跨过 flightWaitLimit）：
//     等待方 10s 超限后不开第二路，直接搭车拿到前缀+实时增量，X-Cache: PREFETCH；
//   - 预取撞上客户端执行方在途（flight 合并）：预取等待客户端那一路完成，不开第二路，
//     完成后缓存命中；
//   - 白盒：prefetchBlobStreaming 撞上 flight 窗口外的 hub 条目（客户端超限自救刚登记
//     的窗口）——done 等待其终态后共享缓存结果（errPrefetchWaitedInflightDone 哨兵）、
//     failed 按既有路径自行回源补齐；
//   - 执行方客户端中途断开：搭车订阅者收到 failed 广播优雅终止（截断前缀响应，不悬挂），
//     半截保留后后续请求干净回源拿到完整 body；全程无 goroutine 泄漏。

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"runtime"
	"strconv"
	"sync"
	"testing"
	"time"

	"proxy-cache/cache"
)

// TestClientExecutorHubNConcurrentSameBlob N 个并发客户端同 blob（hub 为空）：flight 合并
// 出唯一执行方、其余等待方共享其结果——上游对该 blob 仅 1 路请求，全部客户端拿到完整
// 一致 body（验收 1/4 的主路径：几乎同时到达的请求由 flight 原子合并，执行方唯一）。
func TestClientExecutorHubNConcurrentSameBlob(t *testing.T) {
	fx := newHubFixture(t, nil)
	name, digest := prefetchName, prefetchDigestLayer1
	content := hubBlobContent(0x71, 8192)
	fx.reg.setContent(digest, content)
	fx.reg.setChunkConfig(1024, 20*time.Millisecond) // 8 块 ≈ 160ms：远小于 flightWaitLimit，等待方在 flight 内共享结果

	// 8 个并发 GET 用同一栅栏同时放行（模拟 docker 并发拉同一层的真实并发形态）
	const clients = 8
	start := make(chan struct{})
	var wg sync.WaitGroup
	recs := make([]*httptest.ResponseRecorder, clients)
	for i := 0; i < clients; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			w := httptest.NewRecorder()
			fx.s.ServeHTTP(w, prefetchBlobTestRequest(name, digest))
			recs[i] = w
		}(i)
	}
	close(start)
	wg.Wait()

	for i, w := range recs {
		if w == nil {
			t.Fatalf("客户端 %d 未收到响应", i)
		}
		if w.Code != http.StatusOK {
			t.Errorf("客户端 %d Code = %d, want %d（body: %.200s）", i, w.Code, http.StatusOK, w.Body.String())
		}
		if w.Body.String() != string(content) {
			t.Errorf("客户端 %d body 与上游原文不一致（got %d 字节, want %d 字节, X-Cache=%q Code=%d）",
				i, w.Body.Len(), len(content), w.Header().Get("X-Cache"), w.Code)
		}
	}
	if n := fx.reg.rec.calls(digest); n != 1 {
		t.Errorf("上游对 blob 回源 %d 次, want 仅 1 路（并发请求应共享同一在途下载）", n)
	}
	// 执行方写缓存完成后条目置 done，缓存可命中且内容一致
	if e, ok := fx.disk.Get(prefetchBlobKey(name, digest)); ok {
		if !bytes.Equal(e.Body, content) {
			t.Errorf("缓存 body 与上游原文不一致（got %d 字节）", len(e.Body))
		}
		_ = e.Close()
	} else {
		t.Error("执行方完成后缓存应命中，disk.Get 未命中")
	}
}

// TestClientExecutorRidealongAfterFlightTimeout 两个客户端几乎同时到达同 blob（同栅栏放行，
// hub 尚无条目）：flight 原子合并出唯一执行方与等待方，上游对该 blob 仅 1 路请求、两个
// 客户端都拿到完整一致 body。执行方被 holdCont 阻塞在途跨过 flightWaitLimit=10s，等待方
// 超限自救后在途层登记撞上执行方条目转搭车（X-Cache: PREFETCH；旧版此时会各自从 0 开
// 第二路下载）。角色分配由调度决定（两个 goroutine 谁先到 flight 谁是执行方），断言按
// 「恰好一个执行方 MISS + 一个搭车方 PREFETCH」角色无关判定；goroutine 先后还可能让
// 等待方在搭车检查直搭（不经 flight 等待，同 PREFETCH）——两种时序断言一致。
func TestClientExecutorRidealongAfterFlightTimeout(t *testing.T) {
	fx := newHubFixture(t, nil)
	name, digest := prefetchName, prefetchDigestLayer2
	content := hubBlobContent(0x2d, 8192)
	fx.reg.setContent(digest, content)
	fx.reg.setChunkConfig(1024, 20*time.Millisecond)
	hold := fx.reg.armHoldCont(digest) // 执行方首块后阻塞：拉长在途窗口跨过 flightWaitLimit

	// 两个客户端同栅栏几乎同时放行：flight 原子合并出唯一执行方，另一方等待/搭车
	start := make(chan struct{})
	done1 := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		w := httptest.NewRecorder()
		<-start
		fx.s.ServeHTTP(w, prefetchBlobTestRequest(name, digest))
		done1 <- w
	}()
	done2 := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		w := httptest.NewRecorder()
		<-start
		fx.s.ServeHTTP(w, prefetchBlobTestRequest(name, digest))
		done2 <- w
	}()
	close(start)

	// 等执行方登记在途条目且快照就绪（首块已写出，仍阻塞在途）
	ent := hubWaitEntry(t, fx.s, prefetchBlobKey(name, digest), 2*time.Second)
	if !ent.waitHeaderReady(2 * time.Second) {
		t.Fatal("等待执行方响应头快照就绪超时")
	}
	if st := ent.stateOf(); st != prefetchStreamRunning {
		t.Fatalf("快照就绪后条目状态 = %v, want running（执行方应仍在途）", st)
	}
	// 等待方超限自救/直搭后订阅执行方条目（上限 20s = flightWaitLimit 余量）
	hubWaitSubCount(t, ent, 1, 20*time.Second)
	close(hold) // 放行执行方：继续分块发完剩余内容

	w1, w2 := <-done1, <-done2
	for i, w := range []*httptest.ResponseRecorder{w1, w2} {
		if w.Code != http.StatusOK {
			t.Errorf("客户端 %d Code = %d, want %d（body: %.200s）", i, w.Code, http.StatusOK, w.Body.String())
		}
		if w.Body.String() != string(content) {
			t.Errorf("客户端 %d body 与上游原文不一致（got %d 字节, want %d 字节）", i, w.Body.Len(), len(content))
		}
	}
	// 恰好一个执行方（MISS，响应来自自身回源）+ 一个搭车方（PREFETCH，拼执行方的
	// 前缀+增量）——绝不允许两个 MISS（= 第二路下载）
	xc1, xc2 := w1.Header().Get("X-Cache"), w2.Header().Get("X-Cache")
	if !((xc1 == "MISS" && xc2 == prefetchCacheStatus) || (xc1 == prefetchCacheStatus && xc2 == "MISS")) {
		t.Errorf("X-Cache 组合 = (%q, %q), want 恰好一个执行方 MISS + 一个搭车方 PREFETCH", xc1, xc2)
	}
	if n := fx.reg.rec.calls(digest); n != 1 {
		t.Errorf("上游对 blob 回源 %d 次, want 仅 1 路（超限自救必须转搭车而非第二路下载）", n)
	}
	// 完成后缓存命中且内容一致
	if e, ok := fx.disk.Get(prefetchBlobKey(name, digest)); ok {
		if !bytes.Equal(e.Body, content) {
			t.Errorf("缓存 body 与上游原文不一致（got %d 字节）", len(e.Body))
		}
		_ = e.Close()
	} else {
		t.Error("执行方完成后缓存应命中，disk.Get 未命中")
	}
}

// TestPrefetchWaitsForClientInflightDownload 预取撞上客户端执行方在途：预取经既有
// flightGroup 合并等待客户端那一路完成（不开第二路上游），完成后缓存命中（验收 2 主路径）。
func TestPrefetchWaitsForClientInflightDownload(t *testing.T) {
	fx := newHubFixture(t, nil)
	name, digest := prefetchName, prefetchDigestLayer1
	content := hubBlobContent(0x66, 8192)
	fx.reg.setContent(digest, content)
	fx.reg.setChunkConfig(1024, 20*time.Millisecond)
	hold := fx.reg.armHoldCont(digest)

	// 客户端执行方先行（首块后阻塞在途）
	execDone := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		w := httptest.NewRecorder()
		fx.s.ServeHTTP(w, prefetchBlobTestRequest(name, digest))
		execDone <- w
	}()
	ent := hubWaitEntry(t, fx.s, prefetchBlobKey(name, digest), 2*time.Second)
	if !ent.waitHeaderReady(2 * time.Second) {
		t.Fatal("等待执行方响应头快照就绪超时")
	}

	// 预取启动：撞上客户端在途回源（flight 合并等待，不重复下载）
	prefetchDone := make(chan struct{})
	go func() {
		defer close(prefetchDone)
		r := prefetchBlobTestRequest(name, digest)
		eff := fx.effFor(r, "v2/"+name+"/blobs/"+digest)
		fx.s.prefetchOneBlob(context.Background(), r, name, digest, eff, fx.disk)
	}()

	// 给预取足够时间进入等待（若实现错误地开了第二路，上游会立刻出现第 2 路请求——
	// 由下方 calls 断言兜底检出），再放行执行方
	time.Sleep(300 * time.Millisecond)
	close(hold)

	w := <-execDone
	select {
	case <-prefetchDone:
	case <-time.After(10 * time.Second):
		t.Fatal("等待预取任务结束超时（可能悬挂在在途等待上）")
	}
	if w.Code != http.StatusOK || w.Body.String() != string(content) {
		t.Errorf("客户端执行方响应 Code=%d body %d 字节, want 200 且完整 %d 字节", w.Code, w.Body.Len(), len(content))
	}
	if n := fx.reg.rec.calls(digest); n != 1 {
		t.Errorf("上游对 blob 回源 %d 次, want 仅客户端 1 路（预取应等待在途下载而非开第二路）", n)
	}
	if e, ok := fx.disk.Get(prefetchBlobKey(name, digest)); ok {
		if !bytes.Equal(e.Body, content) {
			t.Errorf("缓存 body 与上游原文不一致（got %d 字节）", len(e.Body))
		}
		_ = e.Close()
	} else {
		t.Error("完成后缓存应命中，disk.Get 未命中")
	}
}

// TestPrefetchBlobStreamingWaitsHubEntry 白盒：prefetchBlobStreaming 撞上 flight 窗口外的
// hub 条目（客户端超限自救刚登记的竞态窗口）——running 条目等待其终态：done 且缓存已写
// 盘时共享缓存结果返回 errPrefetchWaitedInflightDone 哨兵；failed 条目（已被移除）按既有
// 路径自行回源补齐。
func TestPrefetchBlobStreamingWaitsHubEntry(t *testing.T) {
	fx := newHubFixture(t, nil)
	name, digest := prefetchName, prefetchDigestLayer1
	content := hubBlobContent(0x4b, 4096)
	fx.reg.setContent(digest, content)
	fx.reg.setChunkConfig(1024, 10*time.Millisecond)
	key := prefetchBlobKey(name, digest)
	target := "v2/" + name + "/blobs/" + digest

	// //////////////////  case a：done 条目 → 等待终态后共享缓存结果  //////////////////////
	ent, existing := fx.s.prefetchHubOrInit().registerClient(key, "share-hub", name, digest, fx.s.log)
	if existing {
		t.Fatal("case a 登记撞车（existing=true），夹具不应有并发条目")
	}
	// 预取先行进入等待（lookup 到 running 条目后轮询终态），再补缓存与终态
	req := prefetchBlobTestRequest(name, digest)
	eff := fx.effFor(req, target)
	type prefetchRes struct {
		entry *cache.Entry
		err   error
	}
	resCh := make(chan prefetchRes, 1)
	go func() {
		e, err := fx.s.prefetchBlobStreaming(context.Background(), req, key, target, digest, eff, fx.disk, nil)
		resCh <- prefetchRes{entry: e, err: err}
	}()
	time.Sleep(150 * time.Millisecond) // 确保 prefetchBlobStreaming 已 lookup 并进入 waitTerminal 轮询
	// 模拟在途那一路完成：缓存原子落盘（直接 Set 模拟 finalizeFetchEntry 的写缓存结果）
	if serr := fx.disk.Set(key, &cache.Entry{Status: http.StatusOK, Header: http.Header{}, Body: content, StoredAt: time.Now()}); serr != nil {
		t.Fatalf("case a 预写缓存失败: %v", serr)
	}
	ent.finishDone() // EOF 收尾（无订阅者，缓存已就绪）
	select {
	case res := <-resCh:
		if !errors.Is(res.err, errPrefetchWaitedInflightDone) {
			t.Fatalf("case a err = %v, want errPrefetchWaitedInflightDone 哨兵", res.err)
		}
		if res.entry == nil {
			t.Fatal("case a 应返回共享到的缓存条目（非 nil entry）")
		}
		// Open 返回流式条目（Body 不物化）：按 BodySize 断言内容长度
		if res.entry.BodySize() != int64(len(content)) {
			t.Errorf("case a 共享到的缓存条目 BodySize = %d, want %d", res.entry.BodySize(), len(content))
		}
	case <-time.After(5 * time.Second):
		t.Fatal("case a 等待 prefetchBlobStreaming 返回超时")
	}
	if n := fx.reg.rec.calls(digest); n != 0 {
		t.Errorf("case a 上游对 blob 回源 %d 次, want 0（应共享缓存结果而非下载）", n)
	}

	// //////////////////  case b：failed 条目 → 移除后自行回源补齐  //////////////////////
	digest2 := prefetchDigestLayer2
	content2 := hubBlobContent(0x5e, 4096)
	fx.reg.setContent(digest2, content2)
	key2 := prefetchBlobKey(name, digest2)
	target2 := "v2/" + name + "/blobs/" + digest2
	ent2, existing2 := fx.s.prefetchHubOrInit().registerClient(key2, "share-hub", name, digest2, fx.s.log)
	if existing2 {
		t.Fatal("case b 登记撞车（existing=true）")
	}
	ent2.finishFailed(errors.New("在途执行方失败广播"))
	req2 := prefetchBlobTestRequest(name, digest2)
	eff2 := fx.effFor(req2, target2)
	resCh2 := make(chan error, 1)
	go func() {
		_, err := fx.s.prefetchBlobStreaming(context.Background(), req2, key2, target2, digest2, eff2, fx.disk, nil)
		resCh2 <- err
	}()
	select {
	case err := <-resCh2:
		if err != nil {
			t.Fatalf("case b 自行回源失败: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("case b 等待自行回源完成超时")
	}
	if n := fx.reg.rec.calls(digest2); n != 1 {
		t.Errorf("case b 上游对 blob 回源 %d 次, want 1（failed 后应自行回源补齐）", n)
	}
	if e, ok := fx.disk.Get(key2); ok {
		if !bytes.Equal(e.Body, content2) {
			t.Errorf("case b 缓存 body 与上游原文不一致（got %d 字节）", len(e.Body))
		}
		_ = e.Close()
	} else {
		t.Error("case b 自行回源后缓存应命中")
	}
}

// TestSelfRescueRidealongViaRegisterClient 白盒（确定性）：模拟 flight 等待方超限自救的
// 调用形态——同 key 已有 running 在途条目（另一路执行方正在推进），直调
// fetchViaCandidatesStreaming（shareHub 置位，与 handleGet 超限自救调用同参）：
// registerClient 撞上既有条目必须立即转搭车（返回 handled 信号 nil,true,nil），搭车响应
// X-Cache: PREFETCH、body = 前缀 + 实时增量完整拼接、上游零请求（绝不开第二路）。
func TestSelfRescueRidealongViaRegisterClient(t *testing.T) {
	fx := newHubFixture(t, nil)
	name, digest := prefetchName, prefetchDigestLayer1
	content := hubBlobContent(0x77, 4096)
	fx.reg.setContent(digest, content) // 假上游备好内容：若实现错误地自行回源会被 calls 断言抓出
	fx.reg.setChunkConfig(1024, 10*time.Millisecond)
	key := prefetchBlobKey(name, digest)
	target := "v2/" + name + "/blobs/" + digest

	// 手动登记在途条目并模拟执行方推进：attachFile + 快照就绪 + 写入首块前缀
	ent, existing := fx.s.prefetchHubOrInit().registerClient(key, "share-hub", name, digest, fx.s.log)
	if existing {
		t.Fatal("登记撞车（existing=true），夹具不应有并发条目")
	}
	tmp, terr := os.CreateTemp(fx.disk.Dir(), prefetchTmpPattern)
	if terr != nil {
		t.Fatalf("创建模拟共享临时文件失败: %v", terr)
	}
	defer os.Remove(tmp.Name())
	ent.attachFile(tmp, tmp.Name())
	header := http.Header{}
	header.Set("Content-Type", "application/octet-stream")
	header.Set("Content-Length", strconv.Itoa(len(content)))
	header.Set("Docker-Content-Digest", digest)
	ent.setSnapshot(http.StatusOK, header, "http://fake-upstream/blob")

	// 执行方那一路在后台按块推进（先写盘后广播，与真实执行方同一契约），最后置 done
	executor := make(chan struct{})
	go func() {
		defer close(executor)
		for off := 0; off < len(content); off += 1024 {
			end := off + 1024
			if end > len(content) {
				end = len(content)
			}
			if err := ent.writeBroadcast(content[off:end]); err != nil {
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
		ent.finishDone()
	}()

	// 自救形态调用（与 handleGet 的 errFlightWaitTimeout 分支同参同形态）
	w := httptest.NewRecorder()
	r := prefetchBlobTestRequest(name, digest)
	eff := fx.effFor(r, target)
	entry, committed, ferr := fx.s.fetchViaCandidatesStreaming(w, r, target, eff, "MISS",
		func(*cache.Entry) {}, time.Now(), partialSink{key: key, disk: fx.disk, shareHub: true})
	if ferr != nil || entry != nil || !committed {
		t.Fatalf("转搭车应返回 handled 信号 (nil, true, nil)，got (entry=%v, committed=%v, err=%v)", entry, committed, ferr)
	}
	<-executor
	if w.Code != http.StatusOK {
		t.Fatalf("搭车响应 Code = %d, want %d（body: %.200s）", w.Code, http.StatusOK, w.Body.String())
	}
	if got := w.Header().Get("X-Cache"); got != prefetchCacheStatus {
		t.Errorf("搭车响应 X-Cache = %q, want %q", got, prefetchCacheStatus)
	}
	if w.Body.String() != string(content) {
		t.Errorf("搭车 body 与上游原文不一致（got %d 字节, want %d 字节）", w.Body.Len(), len(content))
	}
	if n := fx.reg.rec.calls(digest); n != 0 {
		t.Errorf("上游对 blob 回源 %d 次, want 0（自救必须转搭车在途那一路，绝不开第二路）", n)
	}
}

// TestClientExecutorDisconnectedRidealongDegrades 执行方客户端中途断开：搭车订阅者收到
// failed 广播优雅终止（已 commit 的截断前缀响应，不悬挂不死锁）；半截保留后后续请求干净
// 回源拿到完整 body；全程无 goroutine 泄漏（验收 3）。
func TestClientExecutorDisconnectedRidealongDegrades(t *testing.T) {
	fx := newHubFixture(t, nil)
	name, digest := prefetchName, prefetchDigestLayer2
	content := hubBlobContent(0x39, 8192)
	fx.reg.setContent(digest, content)
	fx.reg.setChunkConfig(1024, 20*time.Millisecond)
	hold := fx.reg.armHoldCont(digest)

	goroutineBase := runtime.NumGoroutine() // 泄漏基线（夹具稳定后采样）

	// 执行方：先成功后断开的可控 writer（首块正常写出，放行后写失败模拟 docker 断开）
	gated := newBlobConcGatedWriter()
	execDone := make(chan *blobConcGatedWriter, 1)
	go func() {
		fx.s.ServeHTTP(gated, prefetchBlobTestRequest(name, digest))
		execDone <- gated
	}()
	ent := hubWaitEntry(t, fx.s, prefetchBlobKey(name, digest), 2*time.Second)
	if !ent.waitHeaderReady(2 * time.Second) {
		t.Fatal("等待执行方响应头快照就绪超时")
	}

	// 搭车方：执行方在途时到达（搭车检查直搭，不经 flight 等待）
	rideDone := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		w := httptest.NewRecorder()
		fx.s.ServeHTTP(w, prefetchBlobTestRequest(name, digest))
		rideDone <- w
	}()
	hubWaitSubCount(t, ent, 1, 5*time.Second) // 搭车方已订阅执行方那一路

	// 执行方断开（先置写失败再放行：恢复后首块即写失败 → 断开即停 → finishFailed 广播）
	gated.failFromNow()
	close(hold)

	wE := <-execDone
	var wR *httptest.ResponseRecorder
	select {
	case wR = <-rideDone:
	case <-time.After(10 * time.Second):
		t.Fatal("等待搭车方响应结束超时（可能悬挂在 failed 广播或增量等待上）")
	}
	if wE.writeErrCount() == 0 {
		t.Error("执行方应已触发客户端断开（writeErrCount > 0），断开即停语义未生效")
	}
	// 搭车方：已 commit（响应头写出），收到 failed 广播后优雅终止——body 为已回放前缀的
	// 截断形态（完整内容的前缀且短于完整长度），绝不悬挂到活性超时
	if wR.Code != http.StatusOK {
		t.Errorf("搭车方 Code = %d, want %d（已 commit 的截断响应）", wR.Code, http.StatusOK)
	}
	if wR.Body.Len() >= len(content) {
		t.Errorf("搭车方 body %d 字节, want 截断前缀（< %d 字节，执行方断开未拼出完整内容）", wR.Body.Len(), len(content))
	}
	if !bytes.HasPrefix(content, wR.Body.Bytes()) {
		t.Error("搭车方已回放内容必须是上游原文的前缀（绝不出现错位字节）")
	}
	// 条目已按 failed 移除（后续请求不再撞死流）
	if cur := fx.s.prefetchHubOrInit().lookup(prefetchBlobKey(name, digest)); cur != nil {
		t.Errorf("failed 收场后条目应已移除，lookup 仍命中 state=%v", cur.stateOf())
	}

	// 后续请求（模拟 docker 重试）：干净回源/半截续传拿到完整 body，上游第 2 路成功
	wC := httptest.NewRecorder()
	fx.s.ServeHTTP(wC, prefetchBlobTestRequest(name, digest))
	if wC.Code != http.StatusOK {
		t.Fatalf("后续请求 Code = %d, want %d（body: %.200s）", wC.Code, http.StatusOK, wC.Body.String())
	}
	if wC.Body.String() != string(content) {
		t.Errorf("后续请求 body 与上游原文不一致（got %d 字节, want %d 字节）", wC.Body.Len(), len(content))
	}
	if n := fx.reg.rec.calls(digest); n != 2 {
		t.Errorf("上游对 blob 回源 %d 次, want 2（执行方断开 1 路 + 后续请求补齐 1 路）", n)
	}

	// goroutine 泄漏兜底检查：等待计数稳定后对比基线，容差 4 = httptest 上游 keep-alive
	// 连接的读 goroutine（不随单请求结束回收，由测试夹具 t.Cleanup 的 upstream.Close 统一
	// 回收）——功能级悬挂/死锁已由上方「各请求全部完成 + 条目移除 + 上游计数」断言覆盖，
	// 本检查只兜「持续增长的真泄漏」（如 running 条目滞留导致的等待 goroutine 堆积）。
	stable, last := runtime.NumGoroutine(), -1
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		n := runtime.NumGoroutine()
		if n == last && n <= goroutineBase+4 {
			stable = n
			break
		}
		last = n
		time.Sleep(100 * time.Millisecond)
	}
	if n := runtime.NumGoroutine(); n > goroutineBase+4 && n >= stable {
		t.Errorf("goroutine 泄漏：基线 %d，结束后仍 %d（超出 httptest 连接池容差）", goroutineBase, n)
	}
}
