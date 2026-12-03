package proxy

// streaming_semantics_test.go —— 流式回源失败语义与候选成败结算的回归测试（审查问题 1/3/4/5）：
//  1. 单飞等待方收到 errStreamingCommitted 时**不得静默 200 空 body**：执行方 commit 后
//     失败，等待方必须走自救（自行流式回源）或落 502（旧实现直接 return → net/http 补
//     200 + 0 字节空响应）；
//  2. 完整 URL 目标改走流式后仍保留 fallback-direct：候选全败且尚未 commit 时直连原始
//     URL 回放（关掉 fallback-direct 才 502）；web 目标不把上游 4xx 透传给客户端；
//  3. 候选成败结算：探测通过不再即记成功——「头快身断」按失败累计（连续失败达阈值熔断）、
//     干净 EOF 才清零、客户端主动断开不计失败；
//  4. 上游 chunked 断流（无 Content-Length）时中止连接，客户端读到传输错误而不是一个
//     「语法完整、长度不对」的 200 响应。
//
// 全部使用 httptest 假上游（绝不访问外网），缓存目录一律 t.TempDir()。

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"proxy-cache/cache"
	"proxy-cache/config"
)

// //////////////////  夹具  //////////////////////////////////////////////////////////////

// streamSemanticsMatch 固定入站 Host 对应的规则匹配正则（路径目标场景）。
const streamSemanticsMatch = `http://stream-semantics\.example\.com:5480/`

// streamSemanticsPath 非 blob 的不可变路径目标：可缓存 → 走单飞（flight）分支；
// 非 blob → 不触发半截续传/预取搭车，隔离本文件要验证的流式失败语义。
const streamSemanticsPath = "v2/stream-semantics/manifests/sha256:abababababababababababababababababababababababababababababababab"

// newStreamSemanticsServer 构建「路径目标 + 单候选」的 Server：缓存开启（走单飞 MISS
// 路径）、docker 预取关闭（隔离异步旁路）、服务日志写入 logBuf。
func newStreamSemanticsServer(t *testing.T, logBuf *bytes.Buffer, upstreamURL string) *Server {
	t.Helper()
	cfg := config.Default()
	cfg.Cache.Path = t.TempDir()
	cfg.Cache.Enabled = true
	prefetchOff := false
	cfg.DockerPrefetchEnabled = &prefetchOff
	// 显式关闭真分片（默认开启）：本文件只测流式失败/commit 语义，
	// 避免数据规模/门槛变化后被分片模式接管而语义漂移。
	chunkOff := false
	cfg.ChunkedDownloadEnabled = &chunkOff
	tpl := upstreamURL + "/$http.server.header.full_url_no_server"
	cfg.DomainRules = []config.DomainRule{{
		Name:        "stream-semantics",
		Type:        config.RuleTypeDocker,
		Match:       streamSemanticsMatch,
		URLRedirect: &[]config.URLRedirectItem{{Template: tpl}},
	}}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate() 意外报错: %v", err)
	}
	s, err := New(cfg, cache.NewManager(context.Background()), captureLogger(logBuf))
	if err != nil {
		t.Fatalf("New() 意外报错: %v", err)
	}
	return s
}

// streamResult 一次客户端 GET 的结果（状态码 / body / 读 body 的错误）。
type streamResult struct {
	// status HTTP 状态码（请求本身失败时为 0）。
	status int
	// body 已读到的 body 字节。
	body []byte
	// err 请求或读 body 的错误（上游断流时这里应非 nil）。
	err error
}

// getStream 发起一次 GET 并读完 body（供并发用例收集执行方/等待方结果）。
// 入站 Host 必须显式指定为规则里的 Host（httptest 服务器监听的是 127.0.0.1:随机端口，
// 路径目标的规则匹配与缓存 key 都按入站 Host 计算，不显式指定会命中 global-default）。
func getStream(rawURL string) streamResult {
	req, err := http.NewRequest(http.MethodGet, rawURL, nil)
	if err != nil {
		return streamResult{err: err}
	}
	req.Host = "stream-semantics.example.com:5480"
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return streamResult{err: err}
	}
	defer resp.Body.Close()
	body, rerr := io.ReadAll(resp.Body)
	return streamResult{status: resp.StatusCode, body: body, err: rerr}
}

// handlerTracker 统计在途 handler 数，供用例在断言日志前等待全部 handler 退出：
// 日志缓冲区（captureLogger 包的是 *bytes.Buffer）只受 syncBuf 的写锁保护，读 String()
// 与仍在写的 handler 并发会被 -race 判数据竞争。
type handlerTracker struct {
	// mu 保护 active/served。
	mu sync.Mutex
	// active 当前在途 handler 数。
	active int
	// served 是否已至少服务过一次请求（避免「请求还没进来就判空闲」）。
	served bool
}

// wrap 包一层 Handle：进入 +1、退出 -1（panic 退出同样会执行 defer）。
func (h *handlerTracker) wrap(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h.mu.Lock()
		h.active++
		h.mu.Unlock()
		defer func() {
			h.mu.Lock()
			h.active--
			h.served = true
			h.mu.Unlock()
		}()
		next.ServeHTTP(w, r)
	})
}

// waitIdle 阻塞到「已服务过请求且当前无在途 handler」，超时判失败。
func (h *handlerTracker) waitIdle(t *testing.T, d time.Duration) {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		h.mu.Lock()
		idle := h.served && h.active == 0
		h.mu.Unlock()
		if idle {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("等待 handler 退出超时（%s）", d)
}

// //////////////////  1：单飞等待方不得静默 200 空 body  ////////////////////////////////////

// TestFlightWaiterNotSilentOnCommittedFailure 覆盖审查问题 1：
//   - 执行方（首个请求）在 commit 后遇到上游断流 → 其 fn 返回 errStreamingCommitted；
//   - 等待方（同 key 并发请求）共享到同一个错误：本连接一个字节都没写出，旧实现在
//     errStreamingCommitted 分支直接 return，net/http 给等待方补 200 + 0 字节（客户端
//     拿到「成功」的空响应）；修复后等待方自行流式回源，候选全败落 502。
//
// 时序：上游首个请求写 1KB 后挂住（执行方已 commit 并阻塞在读上游），此时启动等待方并
// 等它注册在途等待，再放行上游断连。
func TestFlightWaiterNotSilentOnCommittedFailure(t *testing.T) {
	firstWritten := make(chan struct{})
	release := make(chan struct{})
	var hits atomic.Int64
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hits.Add(1) == 1 {
			// 执行方这一路：200（不声明 Content-Length）、写 1KB 后挂住，放行后断连
			w.Header().Set("Content-Type", "application/octet-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(bytes.Repeat([]byte("a"), 1024))
			hubFlush(w)
			close(firstWritten)
			<-release
			panic(http.ErrAbortHandler) // commit 后上游断流
		}
		// 等待方自救时的重试：503 → 候选全败 → 502（绝不是 200 空 body）
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(up.Close)

	var logBuf bytes.Buffer
	s := newStreamSemanticsServer(t, &logBuf, up.URL)
	tracker := &handlerTracker{}
	proxySrv := httptest.NewServer(tracker.wrap(s))
	t.Cleanup(proxySrv.Close)
	reqURL := proxySrv.URL + "/" + streamSemanticsPath

	// 执行方：拿到响应头（commit 已发生）后继续读 body（被上游挂住）
	execCh := make(chan streamResult, 1)
	go func() { execCh <- getStream(reqURL) }()
	select {
	case <-firstWritten:
	case <-time.After(5 * time.Second):
		t.Fatal("上游首个请求未到达，无法构造单飞等待场景")
	}

	// 等待方：同 key 并发请求 → 注册为单飞等待方
	waiterCh := make(chan streamResult, 1)
	go func() { waiterCh <- getStream(reqURL) }()
	// 给等待方足够时间完成「加入在途调用」再放行上游（本地 httptest 往返 < 10ms）
	time.Sleep(300 * time.Millisecond)
	close(release)

	waiter := awaitResult(t, waiterCh, "等待方")
	if waiter.status == http.StatusOK && len(waiter.body) == 0 {
		t.Fatalf("等待方拿到 200 + 0 字节空 body（审查问题 1 的静默返回），日志:\n%s", logBuf.String())
	}
	if waiter.status != http.StatusBadGateway {
		t.Errorf("等待方状态码 = %d, want %d（自救回源候选全败应 502）", waiter.status, http.StatusBadGateway)
	}
	if len(waiter.body) == 0 {
		t.Errorf("等待方应拿到 502 错误说明 body，实际为空")
	}
	// 执行方：连接被中止（未声明长度 → 客户端读到传输错误），绝不能再拿到 200 完整响应
	exec := awaitResult(t, execCh, "执行方")
	if exec.err == nil && exec.status == http.StatusOK {
		t.Errorf("执行方在上游断流后不应读到「完整」的 200 响应（status=%d, body=%d 字节）",
			exec.status, len(exec.body))
	}
	// 日志断言前必须等全部 handler 退出（日志缓冲区不支持并发读）
	tracker.waitIdle(t, 5*time.Second)
	if !strings.Contains(logBuf.String(), "等待方自行走候选回源") {
		t.Errorf("应走「等待方自救」路径并留痕，日志:\n%s", logBuf.String())
	}
}

// awaitResult 等待一次客户端结果（超时即判失败，避免用例挂死）。
func awaitResult(t *testing.T, ch chan streamResult, who string) streamResult {
	t.Helper()
	select {
	case r := <-ch:
		return r
	case <-time.After(15 * time.Second):
		t.Fatalf("%s 的结果等待超时（用例可能挂死）", who)
		return streamResult{}
	}
}

// //////////////////  4：上游 chunked 断流必须中止连接  //////////////////////////////////////

// TestUpstreamChunkedTruncationAbortsConnection 覆盖审查问题 4/5：
// 上游无 Content-Length（Go 按 chunked 编码回复）时 commit 后断流：若 handler 正常
// return，net/http 会补上 chunked 终结块，客户端看到一个「语法完整、长度不对」的 200；
// 修复后 panic(http.ErrAbortHandler) 中止连接，客户端读 body 必然报传输错误。
func TestUpstreamChunkedTruncationAbortsConnection(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// 不设 Content-Length：Go 按 chunked 编码流式回写
		w.Header().Set("Content-Type", "application/octet-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(bytes.Repeat([]byte("b"), 2048))
		hubFlush(w)
		panic(http.ErrAbortHandler) // 上游中途断流
	}))
	t.Cleanup(up.Close)

	var logBuf bytes.Buffer
	s := newStreamSemanticsServer(t, &logBuf, up.URL)
	tracker := &handlerTracker{}
	proxySrv := httptest.NewServer(tracker.wrap(s))
	t.Cleanup(proxySrv.Close)

	got := getStream(proxySrv.URL + "/" + streamSemanticsPath)
	if got.err == nil {
		t.Fatalf("上游 chunked 断流时客户端应读到传输错误（连接应被中止），实际读到 %d 字节且无错误",
			len(got.body))
	}
	// 必须真的是「流式回源读上游失败」这一路（而不是候选阶段就失败）
	tracker.waitIdle(t, 5*time.Second)
	if !strings.Contains(logBuf.String(), "流式回源读上游失败") {
		t.Errorf("应命中 commit 后读上游失败路径并留痕，日志:\n%s", logBuf.String())
	}
}

// //////////////////  3：完整 URL 流式路径保留 fallback-direct  ////////////////////////////

// failingUpstream 启动一个只回固定状态码的假「镜像站」，请求计数写入 hits。
func failingUpstream(t *testing.T, status int, hits *atomic.Int64) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hits != nil {
			hits.Add(1)
		}
		w.WriteHeader(status)
	}))
	t.Cleanup(srv.Close)
	return srv
}

// directUpstream 启动一个回完整 body（带 Content-Length）的假「原始 URL」。
func directUpstream(t *testing.T, data []byte, hits *atomic.Int64) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hits != nil {
			hits.Add(1)
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		w.Header().Set("Content-Type", "application/octet-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(data)
	}))
	t.Cleanup(srv.Close)
	return srv
}

// TestURLStreamFallbackDirectOnCandidateExhaustion 覆盖审查问题 3 的主场景：
// 完整 URL 目标（web）改走流式管线后，候选全败且尚未 commit 时，fallback-direct=true
// 必须直连原始 URL 并回放成功（旧行为：直接 502，配置的直连兜底形同虚设）。
func TestURLStreamFallbackDirectOnCandidateExhaustion(t *testing.T) {
	data := blobPattern(8 << 10)
	var directHits, failHits atomic.Int64
	direct := directUpstream(t, data, &directHits)
	fail1 := failingUpstream(t, http.StatusServiceUnavailable, &failHits)
	fail2 := failingUpstream(t, http.StatusBadGateway, &failHits)

	var logBuf bytes.Buffer
	s := newSlowTestServer(t, &logBuf)
	eff := urlMultiEff(func(o *config.Options) { o.FallbackDirect = true })
	eff.URLRedirect = []config.URLRedirectItem{
		{Template: fail1.URL + "/$1"},
		{Template: fail2.URL + "/$1"},
	}
	target := direct.URL + "/releases/download/v1/big-file.zip"

	rec, committed, err := runURLStreamFetch(t, s, eff, target, nil)
	if err != nil {
		t.Fatalf("候选全败但 fallback-direct=true 时应直连成功，实际报错: %v", err)
	}
	if !committed {
		t.Fatal("直连回放后应标记已 commit（响应已写出）")
	}
	if rec.Code != http.StatusOK {
		t.Fatalf("Code = %d, want 200（直连成功）", rec.Code)
	}
	if !bytes.Equal(rec.Body.Bytes(), data) {
		t.Fatalf("直连回放 body 与原始数据不一致（got %d 字节, want %d）", rec.Body.Len(), len(data))
	}
	if directHits.Load() != 1 {
		t.Errorf("直连原始 URL 应恰好请求 1 次，实际 %d", directHits.Load())
	}
	if failHits.Load() == 0 {
		t.Errorf("候选镜像应被尝试过（候选全败是触发直连回退的前提）")
	}
	if !strings.Contains(logBuf.String(), "回退直连原始 URL（完整 URL 流式路径") {
		t.Errorf("应留痕「完整 URL 流式路径回退直连」，日志:\n%s", logBuf.String())
	}
}

// TestURLStreamNoFallbackIs502 覆盖审查问题 3 的关闭场景：fallback-direct=false 时
// 候选全败必须 502（不直连、不把镜像站的 4xx/5xx 透传给客户端），且不得 commit。
func TestURLStreamNoFallbackIs502(t *testing.T) {
	fail1 := failingUpstream(t, http.StatusNotFound, nil)
	fail2 := failingUpstream(t, http.StatusNotFound, nil)

	var logBuf bytes.Buffer
	s := newSlowTestServer(t, &logBuf)
	eff := urlMultiEff(func(o *config.Options) { o.FallbackDirect = false })
	eff.URLRedirect = []config.URLRedirectItem{
		{Template: fail1.URL + "/$1"},
		{Template: fail2.URL + "/$1"},
	}
	target := "https://github.example.com/releases/download/v1/big-file.zip"

	rec, committed, err := runURLStreamFetch(t, s, eff, target, nil)
	if err == nil {
		t.Fatalf("fallback-direct=false 时候选全败应返回错误")
	}
	if committed {
		t.Fatalf("候选全败时绝不应 commit（客户端未收到任何响应字节）")
	}
	if rec.Body.Len() != 0 {
		t.Errorf("未 commit 时不应向客户端写 body，实际 %d 字节", rec.Body.Len())
	}
	if !strings.Contains(err.Error(), "fallback-direct 已关闭") {
		t.Errorf("错误信息应说明 fallback-direct 已关闭，实际: %v", err)
	}
}

// TestWebTargetDoesNotPassThroughUpstream4xx 覆盖审查问题 3 的第二点：完整 URL（web）目标
// 即使是流式路径，也**不得**把上游明确 4xx 透传给客户端（4xx 透传只服务 docker registry
// 语义）；GET 与 HEAD 都必须落 502。
func TestWebTargetDoesNotPassThroughUpstream4xx(t *testing.T) {
	var logBuf bytes.Buffer
	notFound := failingUpstream(t, http.StatusNotFound, nil)
	tpls := []config.URLRedirectItem{{Template: notFound.URL + "/$1"}, {Template: notFound.URL + "/$1"}}
	fallbackOff := false
	cfg := config.Default()
	cfg.Cache.Enabled = false
	cfg.FallbackDirect = &fallbackOff
	cfg.DomainRules = []config.DomainRule{{
		Name:        "web-4xx-not-passthrough",
		Type:        config.RuleTypeWeb,
		Match:       `http://web-target\.example\.com:5480/`,
		URLRedirect: &tpls,
	}}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate() 意外报错: %v", err)
	}
	s, err := New(cfg, nil, captureLogger(&logBuf))
	if err != nil {
		t.Fatalf("New() 意外报错: %v", err)
	}

	target := "https://github.example.com/releases/download/v1/big-file.zip"
	for _, method := range []string{http.MethodGet, http.MethodHead} {
		t.Run(method, func(t *testing.T) {
			r := httptest.NewRequest(method, "http://web-target.example.com:5480/"+target, nil)
			w := httptest.NewRecorder()
			s.ServeHTTP(w, r)
			if w.Code != http.StatusBadGateway {
				t.Fatalf("%s Code = %d, want %d（web 目标不把上游 404 透传给客户端）",
					method, w.Code, http.StatusBadGateway)
			}
		})
	}
}

// //////////////////  4：候选成败结算（熔断降级）  //////////////////////////////////////////

// truncateAwareUpstream 可切换「头快身断 / 完整返回」的假上游：
//   - truncate=true：200（不声明 Content-Length）、写 1KB 后断连（commit 后上游失败）；
//   - truncate=false：200 + 完整 body + Content-Length（干净 EOF）。
type truncateAwareUpstream struct {
	// truncate 当前是否按「头快身断」应答（atomic，测试中途可切换）。
	truncate atomic.Bool
	// data 完整应答时返回的 body。
	data []byte
}

func (u *truncateAwareUpstream) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/octet-stream")
	if u.truncate.Load() {
		w.WriteHeader(http.StatusOK) // 不声明长度：chunked
		_, _ = w.Write(bytes.Repeat([]byte("c"), 1024))
		hubFlush(w)
		panic(http.ErrAbortHandler)
	}
	w.Header().Set("Content-Length", strconv.Itoa(len(u.data)))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(u.data)
}

// speedAwareEff 组装启用候选速度记忆 + 熔断的 docker 直驱生效配置。
func speedAwareEff(items []config.URLRedirectItem) config.Options {
	return slowEff(items, config.RuleTypeDocker, func(o *config.Options) {
		o.URLRedirectSpeedAware = true
		o.URLRedirectSpeedTTL = 10 * time.Minute
		o.URLRedirectSpeedMinSamples = 3
		o.URLRedirectBreakerFailures = 3
		o.URLRedirectBreakerCooldown = time.Minute
	})
}

// driveStreamFetch 以 docker blob 路径目标直驱流式回源（Recorder 作客户端）。
func driveStreamFetch(t *testing.T, s *Server, eff config.Options, target string) (bool, error) {
	t.Helper()
	r := httptest.NewRequest(http.MethodGet, "/"+target, nil)
	rec := httptest.NewRecorder()
	_, committed, err := s.fetchViaCandidatesStreaming(rec, r, target, eff, "BYPASS", nil, time.Now())
	return committed, err
}

// TestCandidateTruncatedBodyCountsAsFailure 覆盖审查问题 4 的核心：
// 「TTFB 快、下几十 KB 就断」的源每次都被旧实现记成功并清零熔断 → 永不降级。
// 修复后：commit 后上游读失败记失败，连续两次后计数为 2，第三次达阈值打开熔断；
// 并且这些断流尝试**不产生**速度样本（samples 保持 0）。
func TestCandidateTruncatedBodyCountsAsFailure(t *testing.T) {
	up := &truncateAwareUpstream{data: blobPattern(4 << 10)}
	up.truncate.Store(true)
	srv := httptest.NewServer(up)
	t.Cleanup(srv.Close)

	var logBuf bytes.Buffer
	s := newSlowTestServer(t, &logBuf)
	eff := speedAwareEff([]config.URLRedirectItem{{Template: srv.URL + "/$1"}})
	target := "v2/proxy-cache/blobs/sha256:" + strings.Repeat("cd", 32)
	key := candidateSpeedKey(srv.URL + "/" + target)

	state := func() candidateState { return s.speed.stateAt(key, time.Now(), eff) }

	for i := 1; i <= 2; i++ {
		committed, err := driveStreamFetch(t, s, eff, target)
		if !committed {
			t.Fatalf("第 %d 次：上游已写出响应头，应已 commit", i)
		}
		if err == nil {
			t.Fatalf("第 %d 次：commit 后上游断流必须返回错误", i)
		}
		if got := state().consecutiveFailures; got != i {
			t.Fatalf("第 %d 次断流后连续失败计数 = %d, want %d（探测通过不得再被记成功）", i, got, i)
		}
	}
	if got := state().samples; got != 0 {
		t.Errorf("断流的尝试不应产生速度样本，samples = %d, want 0", got)
	}
	// 第三次：连续失败达到阈值（3）→ 熔断打开
	if _, err := driveStreamFetch(t, s, eff, target); err == nil {
		t.Fatal("第三次断流应返回错误")
	}
	st := state()
	if st.consecutiveFailures != 3 {
		t.Errorf("第三次断流后连续失败计数 = %d, want 3", st.consecutiveFailures)
	}
	if !st.breaker {
		t.Errorf("连续失败达到阈值后应打开熔断（该源在冷却期内排到候选顺序最后）")
	}
	if !strings.Contains(logBuf.String(), "候选熔断打开") {
		t.Errorf("熔断打开应有 Warn 留痕，日志:\n%s", logBuf.String())
	}
}

// TestCandidateCleanEOFClearsFailures 覆盖审查问题 4：只有干净 EOF（完整读完 body）才记成功。
// 先累积两次断流失败，再让上游完整应答一次 → 连续失败清零、熔断解除。
func TestCandidateCleanEOFClearsFailures(t *testing.T) {
	up := &truncateAwareUpstream{data: blobPattern(4 << 10)}
	up.truncate.Store(true)
	srv := httptest.NewServer(up)
	t.Cleanup(srv.Close)

	var logBuf bytes.Buffer
	s := newSlowTestServer(t, &logBuf)
	eff := speedAwareEff([]config.URLRedirectItem{{Template: srv.URL + "/$1"}})
	target := "v2/proxy-cache/blobs/sha256:" + strings.Repeat("ef", 32)
	key := candidateSpeedKey(srv.URL + "/" + target)

	for i := 0; i < 2; i++ {
		if _, err := driveStreamFetch(t, s, eff, target); err == nil {
			t.Fatalf("第 %d 次断流应返回错误", i+1)
		}
	}
	if got := s.speed.stateAt(key, time.Now(), eff).consecutiveFailures; got != 2 {
		t.Fatalf("断流两次后连续失败计数 = %d, want 2", got)
	}

	// 完整应答：干净 EOF → 记成功 → 连续失败清零
	up.truncate.Store(false)
	committed, err := driveStreamFetch(t, s, eff, target)
	if err != nil || !committed {
		t.Fatalf("完整应答应成功返回（committed=%v, err=%v）", committed, err)
	}
	st := s.speed.stateAt(key, time.Now(), eff)
	if st.consecutiveFailures != 0 {
		t.Errorf("干净 EOF 后连续失败计数 = %d, want 0（只有完整交付才记成功）", st.consecutiveFailures)
	}
	if st.breaker {
		t.Errorf("干净 EOF 后不应仍处于熔断")
	}
}

// TestCandidateClientDisconnectDoesNotCountFailure 覆盖审查问题 4 的「排除客户端主动断开」：
// 客户端写失败（broken pipe）终止流时，该候选既不计成功也不计失败（保持既有
// 「被取消 / 客户端断开不计失败」口径）。
func TestCandidateClientDisconnectDoesNotCountFailure(t *testing.T) {
	// 上游持续吐大块数据（> 探测首块 64KB），保证断开发生在流式读循环里
	data := blobPattern(256 << 10)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		w.WriteHeader(http.StatusOK)
		for off := 0; off < len(data); off += 32 << 10 {
			end := off + (32 << 10)
			if end > len(data) {
				end = len(data)
			}
			if _, err := w.Write(data[off:end]); err != nil {
				return
			}
			hubFlush(w)
		}
	}))
	t.Cleanup(srv.Close)

	var logBuf bytes.Buffer
	s := newSlowTestServer(t, &logBuf)
	eff := speedAwareEff([]config.URLRedirectItem{{Template: srv.URL + "/$1"}})
	target := "v2/proxy-cache/blobs/sha256:" + strings.Repeat("12", 32)
	key := candidateSpeedKey(srv.URL + "/" + target)

	// 客户端只接受 1KB 后写失败（模拟 docker 断开）
	w := newBreakAfterWriter(1024)
	r := httptest.NewRequest(http.MethodGet, "/"+target, nil)
	_, committed, err := s.fetchViaCandidatesStreaming(w, r, target, eff, "BYPASS", nil, time.Now())
	if !committed {
		t.Fatal("客户端断开前响应头应已 commit")
	}
	if !errors.Is(err, errClientDisconnected) {
		t.Fatalf("客户端断开应返回 errClientDisconnected，实际: %v", err)
	}
	st := s.speed.stateAt(key, time.Now(), eff)
	if st.consecutiveFailures != 0 {
		t.Errorf("客户端主动断开不计候选失败，consecutiveFailures = %d, want 0", st.consecutiveFailures)
	}
	if st.samples != 0 {
		t.Errorf("客户端断开不应产生速度样本，samples = %d, want 0", st.samples)
	}
}
