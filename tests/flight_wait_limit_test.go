// flight_wait_limit_test.go —— blob 在途流共享（搭车）新契约与 flightWaitLimit（10s 单飞
// 等待上限）现行语义的黑盒回归（6308dcd「同一在途文件共享下载任务」后的对齐版）：
//  1. 并发等待方直接搭车（TestConcurrentWaiterAttachesToInflight）：普通客户端流式回源
//     执行方（registerClient 登记，与预取/续传条目同一注册表、同一搭车机制）在途下载中
//    （哪怕跨过 flightWaitLimit=10s 窗口），并发 blob GET 缓存 MISS 直接搭车（X-Cache:
//     PREFETCH，磁盘前缀 + 实时增量拼接出完整 body）——不进 flight 等待、更不会在超限后
//     发起第二路完整下载，上游对该 blob 只有执行方一路请求。旧契约「等待方 10s 超限放弃
//     flight 等待、自行走候选回源（第二路下载）」已废止：flight 超限自救在在途层登记时撞
//     上执行方条目即转搭车（registerClientStreamingHub，见 prefetch_hub.go / stream.go；
//     proxy 包 TestClientExecutorRidealongAfterFlightTimeout 覆盖该超限自救形态）；
//  2. 在途执行方失败兜底（TestInflightExecutorFailsWaiterTerminatesThenResumeRecovers）：
//     执行方上游流中途失败 → hub failed 广播 → 搭车订阅者优雅终止（已 commit 的截断前缀
//     响应，失败后绝不自行开第二路完整下载）→ 执行方半截保留（进度不回退）→ 后续请求从
//     断点续传/干净回源补齐完整内容并写缓存——等待方绝不饿死，任何在途失败都有确定的数
//     据兜底收敛路径（旧兜底「超限自行回源」的新形态收敛于此）；
//  3. blob 半截续传执行方在途时的并发搭车（TestFlightWaitLimitRidealongPreventsSecondDownload
//     保留）：续传条目与客户端/预取条目同一注册表、同一搭车机制（前缀校验闸门约束不变）
//     ——上游只有执行方一路 Range 请求，防重复下载边界不因执行方来源而变化。
//
// flight 10s 等待机制的现行收窄口径（代码依据 proxy/proxy.go「未命中：单飞回源并写缓存」
// 注释段）：blob 主路径的 flight 等待窗口本体保留——执行方快速完成时等待方经 flight 拿
// 完整条目回放仍是最快路径（proxy 包 TestClientExecutorHubNConcurrentSameBlob 覆盖），
// 10s 上限只在极小竞态窗口触达且结局是转搭车；非 blob 目标（manifest / web 完整 URL，
// 后者保持无限期等待）不参与在途层共享，「超限后自行回源」的旧语义保持不变。极端竞态下
//（在途层登记重试 3 轮耗尽、同 key 条目高频终态翻转）放弃共享按既有路径干净回源，正确
// 性无碍、仅少一次搭车机会。
//
// 确定性设计：执行方上游按块慢速流出（用例 1 节奏跨过 flightWaitLimit，证明 10s 窗口外
// 依然是搭车）或闸门挂起（用例 2 首块之前挂起、搭车订阅经日志「搭车在途」留痕轮询确认
// 后放行再失败）；等待方在「上游已被执行方请求命中」（= hub 已登记且执行流已开启）后
// 启动，状态轮询同步、无 sleep 赌时序。用例 1 整体耗时 ≈ 13s（执行方慢速流出 12.8s）。
package tests

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strconv"
	"testing"
	"time"

	"proxy-cache/config"
)

// chunk64K 失败兜底用例的首块大小：执行方上游中断前流出的前缀字节数。
const chunk64K = 64 * 1024

// flightData flight 测试 blob：512KB。
var flightData = blobPattern(512 * 1024)

// flightDigest / flightTarget / flightBlobPath flight 测试 blob 标识。
func flightDigest() string   { return digestOf(flightData) }
func flightTarget() string   { return blobTarget("app/flight", flightDigest()) }
func flightBlobPath() string { return "/" + flightTarget() }

// flightUpstream 状态分流的假上游：首次请求慢速流出（chunk × delay，保证执行方在途窗口
// 覆盖 flightWaitLimit），后续请求（任一兜底补齐路）立即吐完整 200——模拟「镜像站补齐
// 路很快」的现实形态，也让总耗时可控。
func flightUpstream(t *testing.T, data []byte, chunk int, delay time.Duration) (*httptest.Server, *hitsCounter) {
	t.Helper()
	var hits hitsCounter
	srv := newUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		n := hits.Add(1)
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		w.WriteHeader(http.StatusOK)
		if n > 1 { // 补齐路：快速完整响应
			_, _ = w.Write(data)
			return
		}
		for off := 0; off < len(data); off += chunk {
			if r.Context().Err() != nil {
				return
			}
			end := off + chunk
			if end > len(data) {
				end = len(data)
			}
			if _, err := w.Write(data[off:end]); err != nil {
				return
			}
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
			time.Sleep(delay)
		}
	})
	return srv, &hits
}

// waitDone 等待一次流式响应收尾，超时 fatal（防悬挂静默拖满整体测试超时）。
func waitDone(t *testing.T, done chan struct{}, timeout time.Duration, what string) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(timeout):
		t.Fatalf("等待 %s 超时（%s）", what, timeout)
	}
}

// TestConcurrentWaiterAttachesToInflight 新契约主体：并发等待方直接搭车在途执行方流——
// 客户端流式回源执行方在途下载中（慢速流出跨过 flightWaitLimit=10s 窗口），并发 blob
// GET 缓存 MISS 直接搭车（X-Cache: PREFETCH，磁盘前缀 + 实时增量拼接出完整 body）：不进
// flight 等待、无超限留痕、无第二路下载（上游恰被请求 1 次）、执行方不受影响继续完整
// 送出、缓存落盘正确。旧契约「等待方 10s 超限自行走候选回源（第二路完整下载）」废止。
func TestConcurrentWaiterAttachesToInflight(t *testing.T) {
	srv, hits := flightUpstream(t, flightData, chunk32K, 800*time.Millisecond) // 首路 16×800ms=12.8s > 10s
	env := newTestEnv(t, func(cfg *config.Config, rule *config.DomainRule) {
		rule.URLRedirect = &[]config.URLRedirectItem{{Template: srv.URL + "/$1"}}
	})

	baseline := runtime.NumGoroutine()
	cw1 := &countingWriter{ResponseWriter: httpRecorder()} // 执行方
	done1 := env.serveWithWriter(http.MethodGet, flightBlobPath(), nil, cw1)
	waitFor(t, 5*time.Second, "执行方请求到达上游", func() bool { return hits.Load() >= 1 })

	cw2 := &countingWriter{ResponseWriter: httpRecorder()} // 并发等待方（直接搭车）
	done2 := env.serveWithWriter(http.MethodGet, flightBlobPath(), nil, cw2)
	waitDone(t, done2, 20*time.Second, "搭车等待方响应完成")
	if code := cw2.Header().Get("X-Cache"); code != "PREFETCH" {
		t.Fatalf("并发等待方应直接搭车在途执行方流（X-Cache: PREFETCH），实际 X-Cache=%q", code)
	}
	if got := cw2.Bytes(); got != int64(len(flightData)) {
		t.Fatalf("搭车等待方应拼接出完整 %d 字节（磁盘前缀+实时增量），实际 %d", len(flightData), got)
	}
	if !bytesEqual(cw2.body(), flightData) {
		t.Fatalf("搭车等待方内容应与原文逐字节一致")
	}
	if n := countLines(env.logText(), "单飞回源超限"); n != 0 {
		t.Errorf("新契约下不应出现 flight 超限自行回源留痕（等待方必搭车、不开第二路），实际 %d 行:\n%v", n, logLines(env.logText(), "单飞回源超限"))
	}
	if n := countLines(env.logText(), "搭车在途"); n == 0 {
		t.Errorf("应留搭车日志（source=ridealong 的搭车 commit 留痕），日志:\n%v", logLines(env.logText(), "搭车"))
	}
	waitDone(t, done1, 20*time.Second, "执行方完整响应完成")
	if got := cw1.Bytes(); got != int64(len(flightData)) {
		t.Fatalf("执行方应继续完整送出 %d 字节（不受等待方搭车影响），实际 %d", len(flightData), got)
	}
	if !bytesEqual(cw1.body(), flightData) {
		t.Fatalf("执行方内容应与原文逐字节一致")
	}
	if n := hits.Load(); n != 1 {
		t.Errorf("上游应只收到执行方那 1 路请求（并发等待方搭车，绝无第二路下载），实际 %d", n)
	}
	assertEntryBody(t, env, flightTarget(), flightData)
	if _, exists := env.partSize(flightTarget()); exists {
		t.Errorf("完整下载不应留下半截文件")
	}
	// slack 放宽到 8：两路客户端 × 上游 keep-alive 空闲连接（transport readLoop/writeLoop
	// 与服务端 conn）会驻留到 IdleConnTimeout，属连接池常态而非代理内部泄漏（看门狗/
	// AfterFunc/pump 泄漏会让计数远超此值）。
	assertGoroutinesSettle(t, baseline, 8, 5*time.Second)
}

// TestInflightExecutorFailsWaiterTerminatesThenResumeRecovers 在途执行方失败的数据兜底：
// 执行方上游流在首块后中断（上游中途失败）→ hub failed 广播 → 搭车订阅者优雅终止（已
// commit 的截断前缀响应，失败后绝不自行开第二路完整下载）→ 执行方半截保留（进度不回退）
// → 后续请求从断点续传/干净回源补齐完整内容并写缓存、半截清空——等待方绝不饿死，任何
// 在途失败都有确定的数据兜底收敛路径。
func TestInflightExecutorFailsWaiterTerminatesThenResumeRecovers(t *testing.T) {
	// startGate 首路闸门：关闭 = 放行执行方上游写首块（随后不写满 Content-Length 即返回
	// = 连接中断，执行方读上游失败）。挂起在首块之前，保证搭车订阅先于全部数据建立——
	// 搭车等待方的前缀与增量都来自执行方放行后的广播，断言逐字节确定。
	startGate := make(chan struct{})
	var hits hitsCounter
	srv := newUpstream(t, func(w http.ResponseWriter, r *http.Request) {
		n := hits.Add(1)
		if n == 1 { // 执行方首路：响应头 + 首块后挂起，等闸门放行后中断收场
			w.Header().Set("Content-Length", strconv.Itoa(len(flightData)))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(flightData[:chunk64K])
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
			<-startGate
			return // Content-Length 声明未写满即返回：连接中断（上游中途失败）
		}
		// 补齐路（执行方失败后的后续请求）：Range 续传 206 / 完整 GET 200 快速完整响应
		start, _ := parseTestRange(r.Header.Get("Range"), len(flightData))
		if start < 0 {
			start = 0
		}
		body := flightData[start:]
		if start > 0 {
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, len(flightData)-1, len(flightData)))
			w.Header().Set("Content-Length", strconv.Itoa(len(body)))
			w.WriteHeader(http.StatusPartialContent)
		} else {
			w.Header().Set("Content-Length", strconv.Itoa(len(body)))
			w.WriteHeader(http.StatusOK)
		}
		_, _ = w.Write(body)
	})
	env := newTestEnv(t, func(cfg *config.Config, rule *config.DomainRule) {
		rule.URLRedirect = &[]config.URLRedirectItem{{Template: srv.URL + "/$1"}}
	})

	baseline := runtime.NumGoroutine()
	cw1 := &countingWriter{ResponseWriter: httpRecorder()} // 执行方
	done1 := env.serveWithWriter(http.MethodGet, flightBlobPath(), nil, cw1)
	waitFor(t, 5*time.Second, "执行方请求到达上游", func() bool { return hits.Load() >= 1 })

	cw2 := &countingWriter{ResponseWriter: httpRecorder()} // 并发搭车等待方
	done2 := env.serveWithWriter(http.MethodGet, flightBlobPath(), nil, cw2)
	waitFor(t, 5*time.Second, "搭车订阅建立（搭车 commit 日志留痕）", func() bool {
		return countLines(env.logText(), "搭车在途") >= 1
	})
	close(startGate) // 触发执行方上游中途失败
	waitDone(t, done1, 10*time.Second, "执行方失败终止")
	waitDone(t, done2, 10*time.Second, "搭车订阅者 failed 广播后终止")

	if got := cw1.Bytes(); got != int64(chunk64K) {
		t.Fatalf("执行方应写出首块 %d 字节后随上游中断终止，实际 %d", int64(chunk64K), got)
	}
	if code := cw2.Header().Get("X-Cache"); code != "PREFETCH" {
		t.Fatalf("等待方应搭车在途执行方流（X-Cache: PREFETCH），实际 X-Cache=%q", code)
	}
	if got := cw2.Bytes(); got != int64(chunk64K) {
		t.Fatalf("搭车等待方应收到截断前缀 %d 字节（failed 广播终止，绝不拿到完整内容=绝无第二路），实际 %d", int64(chunk64K), got)
	}
	if !bytesEqual(cw2.body(), flightData[:chunk64K]) {
		t.Fatalf("搭车等待方内容必须是原文前缀（绝无错位字节）")
	}
	if n := hits.Load(); n != 1 {
		t.Errorf("执行方失败后上游应仍只有 1 路请求（等待方失败兜底绝不自行开第二路），实际 %d", n)
	}
	if n := countLines(env.logText(), "单飞回源超限"); n != 0 {
		t.Errorf("失败兜底不得以 flight 超限自行回源形式出现，超限留痕 %d 行", n)
	}
	if size, exists := env.partSize(flightTarget()); !exists || size != int64(chunk64K) {
		t.Fatalf("执行方中断后应保留半截前缀 %d 字节（进度不回退），实际 exists=%v size=%d", int64(chunk64K), exists, size)
	}

	// 后续请求（模拟 docker 重试）：从断点续传/干净回源补齐完整内容——等待方的数据兜底
	// 收敛点；补齐后缓存完整落盘、半截清空
	w3 := env.get(flightTarget(), nil)
	if w3.Code != http.StatusOK {
		t.Fatalf("补齐请求 Code = %d, want %d（body: %.200s）", w3.Code, http.StatusOK, w3.Body.String())
	}
	if w3.Body.String() != string(flightData) {
		t.Fatalf("补齐请求应拿到完整 %d 字节且与原文逐字节一致，实际 %d 字节", len(flightData), w3.Body.Len())
	}
	assertEntryBody(t, env, flightTarget(), flightData)
	if _, exists := env.partSize(flightTarget()); exists {
		t.Errorf("补齐完成后半截文件应已删除")
	}
	assertGoroutinesSettle(t, baseline, 8, 5*time.Second)
}

// TestFlightWaitLimitRidealongPreventsSecondDownload blob 半截续传执行方在途时并发 GET
// 搭车（防重复下载边界）：续传条目与预取/客户端条目同一注册表、同一搭车机制——上游只有
// 执行方那一路 Range 请求（hits==1、带 Range 头），等待方经 X-Cache: PREFETCH 拼接完整
// 内容，不进 flight 等待、不产生第二路完整下载（「不得两路各下完整一遍」的正面断言）。
func TestFlightWaitLimitRidealongPreventsSecondDownload(t *testing.T) {
	var lastRange hitsCounter // 收到的非 Range 请求计数（>0 即出现了第二路全量下载）
	srv, hits := upstreamCustom(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Range") == "" {
			lastRange.Add(1) // 完整 GET = 第二路下载：契约破戒，计数留证
		}
		start, _ := parseTestRange(r.Header.Get("Range"), len(flightData))
		if start < 0 {
			start = 0
		}
		body := flightData[start:]
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, len(flightData)-1, len(flightData)))
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		w.WriteHeader(http.StatusPartialContent)
		for off := 0; off < len(body); off += chunk32K {
			if r.Context().Err() != nil {
				return
			}
			end := off + chunk32K
			if end > len(body) {
				end = len(body)
			}
			if _, err := w.Write(body[off:end]); err != nil {
				return
			}
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
			time.Sleep(400 * time.Millisecond) // 8 块 ≈3.2s，搭车窗口稳定
		}
	})
	env := newTestEnv(t, func(cfg *config.Config, rule *config.DomainRule) {
		rule.URLRedirect = &[]config.URLRedirectItem{{Template: srv.URL + "/$1"}}
	})
	env.seedPart(flightTarget(), flightData, 64*1024)

	baseline := runtime.NumGoroutine()
	cw1 := &countingWriter{ResponseWriter: httpRecorder()} // 续传执行方
	done1 := env.serveWithWriter(http.MethodGet, flightBlobPath(), nil, cw1)
	waitFor(t, 5*time.Second, "执行方 Range 请求到达上游", func() bool { return hits.Load() >= 1 })

	cw2 := &countingWriter{ResponseWriter: httpRecorder()} // 并发搭车方
	done2 := env.serveWithWriter(http.MethodGet, flightBlobPath(), nil, cw2)
	waitDone(t, done2, 20*time.Second, "搭车方响应完成")
	if code := cw2.Header().Get("X-Cache"); code != "PREFETCH" {
		t.Fatalf("并发 GET 应搭车在途续传流（X-Cache: PREFETCH），实际 X-Cache=%q", code)
	}
	if got := cw2.Bytes(); got != int64(len(flightData)) {
		t.Fatalf("搭车方应拼接出完整 %d 字节，实际 %d", len(flightData), got)
	}
	if !bytesEqual(cw2.body(), flightData) {
		t.Fatalf("搭车方内容应与原文逐字节一致（磁盘前缀 + 实时增量）")
	}
	if n := countLines(env.logText(), "搭车"); n == 0 {
		t.Errorf("应留搭车日志（拼接磁盘前缀+实时增量），日志:\n%v", logLines(env.logText(), "source=ridealong"))
	}
	if n := countLines(env.logText(), "单飞回源超限"); n != 0 {
		t.Errorf("在途流存在时不应走到 flight 超限，日志出现超限留痕 %d 行", n)
	}
	waitDone(t, done1, 20*time.Second, "续传执行方响应完成")
	if got := cw1.Bytes(); got != int64(len(flightData)) {
		t.Fatalf("执行方应完整送出 %d 字节，实际 %d", len(flightData), got)
	}
	if !bytesEqual(cw1.body(), flightData) {
		t.Fatalf("执行方内容应与原文逐字节一致")
	}
	if n := hits.Load(); n != 1 {
		t.Errorf("上游应只收到执行方那 1 路请求（防重复下载），实际 %d", n)
	}
	if n := lastRange.Load(); n != 0 {
		t.Errorf("不得出现第二路完整下载（无 Range 完整 GET 请求 %d 次）", n)
	}
	assertEntryBody(t, env, flightTarget(), flightData)
	if _, exists := env.partSize(flightTarget()); exists {
		t.Errorf("续传完成后半截文件应已删除")
	}
	assertGoroutinesSettle(t, baseline, 3, 5*time.Second)
}
