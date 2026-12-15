package proxy

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"proxy-cache/config"
)

// abCountingWriter 统计上游 handler 实际写出的 body 字节数。
type abCountingWriter struct {
	http.ResponseWriter
	n *atomic.Int64
}

func (w abCountingWriter) Write(p []byte) (int, error) {
	n, err := w.ResponseWriter.Write(p)
	w.n.Add(int64(n))
	return n, err
}

// abStreamSingleEff 单源流式配置（关闭真分片/多源，走单源读循环）。
func abStreamSingleEff(srv *httptest.Server) config.Options {
	return config.Options{
		URLRedirect:              []config.URLRedirectItem{{Template: srv.URL + "/$1"}},
		SuccessCheck:             config.SuccessCheckContent,
		Rule:                     "netlimit-test",
		ChunkedDownloadEnabled:   false,
		SlowDownloadSpeed:        0,
		SlowDownloadWindow:       0,
		SlowDownloadMaxBehind:    0,
		SlowDownloadMinRemaining: 0,
	}
}

func runABStreamFetch(t *testing.T, s *Server, eff config.Options, target string, ctx context.Context) (*httptest.ResponseRecorder, error) {
	t.Helper()
	r := httptest.NewRequest(http.MethodGet, "http://"+slowHost+"/"+target, nil)
	if ctx != nil {
		r = r.WithContext(ctx)
	}
	rec := httptest.NewRecorder()
	_, _, err := s.fetchViaCandidatesStreaming(rec, r, target, eff, "MISS", nil, time.Now())
	return rec, err
}

// TestABNetRecvNoDuplicateCount（问题 9）：真实读点链路 netRecv 只计量一次——单源流式
// 端到端接收总量 == 上游实际写出字节；预取单流同样精确；缓存 HIT 不经过限速/计量。
func TestABNetRecvNoDuplicateCount(t *testing.T) {
	abTestReset(t)
	data := blobPattern(512 << 10)
	var written atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", strconvItoa(len(data)))
		w.WriteHeader(http.StatusOK)
		_, _ = abCountingWriter{ResponseWriter: w, n: &written}.Write(data)
	}))
	defer srv.Close()
	s := newSlowTestServer(t, &bytes.Buffer{})
	eff := abStreamSingleEff(srv)
	chunkNetReset()
	rec, err := runABStreamFetch(t, s, eff, slowPath, nil)
	if err != nil {
		t.Fatalf("单源流式失败: %v", err)
	}
	if !bytes.Equal(rec.Body.Bytes(), data) {
		t.Fatal("单源流式内容不一致")
	}
	procRecv, _ := ChunkNetStats()
	writtenN := written.Load()
	if procRecv != writtenN || procRecv != int64(len(data)) {
		t.Fatalf("单源流式 netRecv 应精确等于 socket 读入字节 %d（写出 %d），得到 %d",
			len(data), writtenN, procRecv)
	}
	// 预取单流端到端计量
	env := newABPrefetchEnv(t, []*httptest.Server{srv}, "sha256:aa11", func(c *config.Config) {
		c.ChunkedDownloadBShardEnabled = boolPtr(false)
		c.ChunkedDownloadSources = strPtr(config.ChunkedDownloadSourcesWinner)
	})
	var hits atomic.Int64
	envUp := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Length", strconvItoa(len(data)))
		w.WriteHeader(http.StatusOK)
		_, _ = abCountingWriter{ResponseWriter: w, n: &hits}.Write(data)
	}))
	defer envUp.Close()
	// 重新建未绑定旧 server 的 env
	env = newABPrefetchEnv(t, []*httptest.Server{envUp}, "sha256:aa11", func(c *config.Config) {
		c.ChunkedDownloadBShardEnabled = boolPtr(false)
		c.ChunkedDownloadSources = strPtr(config.ChunkedDownloadSourcesWinner)
	})
	chunkNetReset()
	hits.Store(0)
	r := env.request()
	env.s.prefetchOneBlob(context.Background(), r, env.name, "sha256:aa11", env.eff(r), env.disk)
	procRecv, _ = ChunkNetStats()
	hitsN := hits.Load()
	if hitsN != int64(len(data)) {
		t.Fatalf("预取上游写出字节应等于内容长度: %d vs %d", hitsN, len(data))
	}
	if procRecv != hitsN {
		t.Fatalf("预取单流 netRecv 应精确等于实际 socket 读入 %d，得到 %d", hitsN, procRecv)
	}
}

// TestABRateLimitEndToEndAndCancel（问题 9）：限速等待真实生效；客户端/ctx 取消立即
// 退出不悬挂；缓存 HIT 本地回放绝不受限速/计量影响；预取单流同样受限速。
func TestABRateLimitEndToEndAndCancel(t *testing.T) {
	abTestReset(t)
	t.Cleanup(chunkRateLimitReset)
	t.Run("stream_rate_limit_and_cancel", func(t *testing.T) {
		abTestReset(t)
		t.Cleanup(chunkRateLimitReset)
		data := blobPattern(512 << 10)
		release := make(chan struct{})
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Length", strconvItoa(len(data)))
			w.WriteHeader(http.StatusOK)
			fl, _ := w.(http.Flusher)
			for off := 0; off < len(data); off += 64 << 10 {
				select {
				case <-release:
				case <-r.Context().Done():
					return
				}
				end := off + 64<<10
				if end > len(data) {
					end = len(data)
				}
				if _, err := w.Write(data[off:end]); err != nil {
					return
				}
				if fl != nil {
					fl.Flush()
				}
			}
		}))
		defer srv.Close()
		close(release)
		s := newSlowTestServer(t, &bytes.Buffer{})
		eff := abStreamSingleEff(srv)
		// 限速 512KB/s burst 64KB：512KB 至少需要约 0.8s
		ConfigureChunkRateLimit(512<<10, 64<<10)
		start := time.Now()
		rec, err := runABStreamFetch(t, s, eff, slowPath, nil)
		elapsed := time.Since(start)
		if err != nil {
			t.Fatalf("限速下载失败: %v", err)
		}
		if !bytes.Equal(rec.Body.Bytes(), data) {
			t.Fatal("限速下载内容不一致")
		}
		if elapsed < 300*time.Millisecond {
			t.Fatalf("限速未真实生效：512KB@512KB/s 耗时过短 %s", elapsed)
		}
		waitMs, throttled := ChunkRateLimitStats()
		if waitMs <= 0 || throttled <= 0 {
			t.Fatalf("限速统计应记录等待/被限流字节: waitMs=%d throttled=%d", waitMs, throttled)
		}

		// 取消：极低速率下读取/限速等待中取消请求 ctx 必须立即退出
		abTestReset(t)
		t.Cleanup(chunkRateLimitReset)
		ConfigureChunkRateLimit(1<<10, 1)
		slowSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Length", strconvItoa(len(data)))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(data)
		}))
		defer slowSrv.Close()
		eff2 := abStreamSingleEff(slowSrv)
		ctx, cancel := context.WithCancel(context.Background())
		resCtx := make(chan error, 1)
		go func() {
			_, err := runABStreamFetch(t, s, eff2, slowPath, ctx)
			resCtx <- err
		}()
		select {
		case <-resCtx:
			// 可能尚未进入等待就出错；继续取消校验
		case <-time.After(150 * time.Millisecond):
		}
		cancelStart := time.Now()
		cancel()
		select {
		case err := <-resCtx:
			if err == nil {
				t.Fatal("ctx 取消后应返回取消错误")
			}
			if time.Since(cancelStart) > time.Second {
				t.Fatalf("ctx 取消后限速等待未立即退出（耗时 %s）", time.Since(cancelStart))
			}
		case <-time.After(2 * time.Second):
			t.Fatal("ctx 取消后下载调用悬挂（限速等待未检查取消）")
		}
	})
	t.Run("prefetch_rate_limit_and_cache_hit_not_limited", func(t *testing.T) {
		abTestReset(t)
		t.Cleanup(chunkRateLimitReset)
		data := blobPattern(256 << 10)
		var hits atomic.Int64
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hits.Add(1)
			w.Header().Set("Content-Type", "application/octet-stream")
			w.Header().Set("Content-Length", strconvItoa(len(data)))
			w.Header().Set("Docker-Content-Digest", "sha256:bb22")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(data)
		}))
		defer srv.Close()
		digest := "sha256:bb22"
		env := newABPrefetchEnv(t, []*httptest.Server{srv}, digest, func(c *config.Config) {
			c.ChunkedDownloadBShardEnabled = boolPtr(false)
			c.ChunkedDownloadSources = strPtr(config.ChunkedDownloadSourcesWinner)
		})
		ConfigureChunkRateLimit(256<<10, 64<<10)
		r := env.request()
		start := time.Now()
		env.s.prefetchOneBlob(context.Background(), r, env.name, digest, env.eff(r), env.disk)
		elapsed := time.Since(start)
		if elapsed < 200*time.Millisecond {
			t.Fatalf("预取单流限速未生效：256KB@256KB/s 耗时 %s", elapsed)
		}
		if _, err := env.disk.Open(env.key); err != nil {
			t.Fatalf("限速预取应仍完整写缓存: %v", err)
		}
		// 缓存 HIT 本地回放不受限速影响、不产生 netRecv
		ConfigureChunkRateLimit(1, 1)
		waitBefore, _ := ChunkRateLimitStats()
		chunkNetReset()
		hitsBefore := hits.Load()
		rec := httptest.NewRecorder()
		req := prefetchBlobTestRequest(env.name, digest)
		start = time.Now()
		env.s.ServeHTTP(rec, req)
		hitElapsed := time.Since(start)
		waitAfter, _ := ChunkRateLimitStats()
		if rec.Code != http.StatusOK || !bytes.Equal(rec.Body.Bytes(), data) {
			t.Fatalf("缓存 HIT 内容不符: code=%d bytes=%d", rec.Code, rec.Body.Len())
		}
		if hitElapsed > 200*time.Millisecond {
			t.Fatalf("缓存 HIT 不应被限速拖慢，耗时 %s", hitElapsed)
		}
		if got := hits.Load(); got != hitsBefore {
			t.Fatalf("缓存 HIT 不应再回源，hits=%d->%d", hitsBefore, got)
		}
		if waitAfter != waitBefore {
			t.Fatalf("缓存 HIT 不应消费限速等待: waitMs=%d->%d", waitBefore, waitAfter)
		}
		if recv, _ := ChunkNetStats(); recv != 0 {
			t.Fatalf("缓存 HIT 不应计上游 netRecv，得到 %d", recv)
		}
	})
}

func strconvItoa(n int) string {
	return strconv.Itoa(n)
}

// TestABBPauseCancelsRateLimitWait（问题 6/9）：B lane 卡在全局限速等待时，A 抢占暂停必须
// 取消限速等待上下文使 lane 立刻退出并归还 B 票；暂停不标坏源。
func TestABBPauseCancelsRateLimitWait(t *testing.T) {
	abTestReset(t)
	t.Cleanup(chunkRateLimitReset)
	ConfigureChunkQuotaLimits(2, 1, 1)
	defer ConfigureChunkQuotaLimits(defaultChunkMaxInflight, defaultChunkAFloor, defaultChunkBMax)
	const total = 4 << 20
	data := blobPattern(total)
	upU := &abRangeServer{data: data}
	srv := upU.start(t)
	eff := abTestEff(func(o *config.Options) {
		o.ChunkedDownloadVerifyEnabled = false
		o.ChunkedDownloadTailRaceEnabled = false
		o.ChunkedDownloadRaceStrategyAEnabled = false
		o.ChunkedDownloadASlowResliceEnabled = false
		o.ChunkedDownloadConcurrency = 1
		o.ChunkedDownloadMaxConcurrency = 1
		o.ChunkedDownloadPerSource = 2
		o.ChunkedDownloadFastPerSource = 2
	})
	run, _, logBuf := abTestRunWithServersLS(t, total, eff, dockerLogSourcePrefetch, srv)
	// 极低限速：lane 读完首块后必然卡在限速等待
	ConfigureChunkRateLimit(1<<10, 1)
	done := make(chan error, 1)
	go func() {
		done <- run.merge(func([]byte) {}, func() bool { return false }, func(time.Time, int) {})
	}()
	deadline := time.Now().Add(5 * time.Second)
	for {
		if ChunkQuotaSnapshot().usedB == 1 && len(upU.seenRequests()) > 0 {
			break
		}
		if time.Now().After(deadline) {
			run.abortAll("timeout")
			<-done
			t.Fatalf("等待 B lane 进入限速等待超时\n%s", logBuf.String())
		}
		time.Sleep(time.Millisecond)
	}
	// 占满 A 票使 A 无余票，再触发抢占暂停
	aTicket, ok := chunkQuota.acquireQuotaTicket(quotaKindA)
	if !ok {
		run.abortAll("timeout")
		<-done
		t.Fatalf("A 票应可占用: %+v", ChunkQuotaSnapshot())
	}
	start := time.Now()
	if n := run.preemptForA(); n == 0 {
		aTicket.release()
		run.abortAll("timeout")
		<-done
		t.Fatal("preemptForA 应暂停 B")
	}
	// 限速等待必须被取消上下文唤醒，B lane 快速退出并归还票
	deadline = time.Now().Add(1 * time.Second)
	for {
		snap := ChunkQuotaSnapshot()
		if snap.usedB == 0 && snap.usedA == 1 {
			break
		}
		if time.Now().After(deadline) {
			aTicket.release()
			run.abortAll("timeout")
			<-done
			t.Fatalf("暂停未取消限速等待/B 票未归还（耗时 %s）: %+v\n%s", time.Since(start), snap, logBuf.String())
		}
		time.Sleep(time.Millisecond)
	}
	if time.Since(start) > 500*time.Millisecond {
		t.Fatalf("暂停取消限速等待过慢: %s", time.Since(start))
	}
	run.mu.Lock()
	srcBad := false
	for _, src := range run.pool.sources {
		if src != nil && (src.removed || src.failures > 0) {
			srcBad = true
		}
	}
	paused := run.ab.paused
	run.mu.Unlock()
	if !paused {
		t.Fatal("B 应处于暂停态")
	}
	if srcBad {
		t.Fatalf("限速等待被暂停取消不得标坏源\n%s", logBuf.String())
	}
	aTicket.release()
	run.abortAll("test end")
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("清理后 merge 未退出")
	}
}

// TestABProbeAndGuardNetRecvSingleCountAndRateCancel：probe/guard 首块链路 netRecv 单次计量
// 与限速等待可被 ctx 取消：
//   - probeSource 首块（readProbeFirst 唯一计量点）不得重复计数，进程 netRecv == 实际读入；
//   - probe 限速等待在父 ctx 取消后立即返回，不悬挂；
//   - feedGuardPrefix 消费 readProbeFirst 已计量的首块时只更新本层统计，不再计进程 netRecv；
//   - guard body 读取触发限速等待时，run 取消上下文可立即唤醒并返回取消错误。
func TestABProbeAndGuardNetRecvSingleCountAndRateCancel(t *testing.T) {
	t.Run("probe_first_block_single_count", func(t *testing.T) {
		abTestReset(t)
		u := &abRangeServer{data: blobPattern(256 << 10)}
		srv := u.start(t)
		run, _, _ := abTestRunWithServers(t, 256<<10, abTestEff(nil), srv)
		src := abFindSourceByURL(run, srv.URL)
		if src == nil {
			t.Fatal("源池缺少源")
		}
		chunkNetReset()
		out := run.probeSource(context.Background(), src)
		if !out.ok {
			t.Fatalf("probeSource 应成功: %+v", out)
		}
		recv, _ := ChunkNetStats()
		want := chunkSourceProbeBytes
		if recv != want {
			t.Fatalf("probe 首块 netRecv 应精确等于读入 %d（不得重复计数），得到 %d", want, recv)
		}
	})
	t.Run("probe_rate_limit_ctx_cancel", func(t *testing.T) {
		abTestReset(t)
		t.Cleanup(chunkRateLimitReset)
		ConfigureChunkRateLimit(1<<10, 1)
		u := &abRangeServer{data: blobPattern(256 << 10)}
		srv := u.start(t)
		run, _, _ := abTestRunWithServers(t, 256<<10, abTestEff(nil), srv)
		src := abFindSourceByURL(run, srv.URL)
		if src == nil {
			t.Fatal("源池缺少源")
		}
		chunkNetReset()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		resCh := make(chan sourceProbeOutcome, 1)
		go func() { resCh <- run.probeSource(ctx, src) }()
		waitThrottled := time.Now().Add(2 * time.Second)
		for {
			if _, throttled := ChunkRateLimitStats(); throttled > 0 {
				break
			}
			if time.Now().After(waitThrottled) {
				cancel()
				t.Fatal("probe 读取未进入限速等待")
			}
			time.Sleep(time.Millisecond)
		}
		start := time.Now()
		cancel()
		select {
		case out := <-resCh:
			if out.ok || out.err == nil {
				t.Fatalf("ctx 取消后 probe 应失败返回: %+v", out)
			}
			if d := time.Since(start); d > time.Second {
				t.Fatalf("probe 限速等待未被 ctx 立即取消，耗时 %s", d)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("probe 限速等待在 ctx 取消后悬挂")
		}
	})
	t.Run("guard_first_block_precounted_no_duplicate", func(t *testing.T) {
		abTestReset(t)
		run, _ := newMultiSourceTestRun(t, multiSourceURLs(1), 1, 1, false)
		guard := blobPattern(64 << 10)
		task := &chunkTask{index: 0, start: 0, end: int64(len(guard)) - 1, state: chunkTaskRunning}
		stream := &chunkStream{first: append([]byte(nil), guard...)}
		chunkNetReset()
		if err := run.feedGuardPrefix(task, stream, 0, guard); err != nil {
			t.Fatalf("guard 对账应通过: %v", err)
		}
		if recv, _ := ChunkNetStats(); recv != 0 {
			t.Fatalf("guard 首块已在 readProbeFirst 计 netRecv，feedGuardPrefix 不得重复计，得到 %d", recv)
		}
		run.mu.Lock()
		layerRecv, windowRecv := run.netRecvTotal, run.windowRecv
		run.mu.Unlock()
		if layerRecv != int64(len(guard)) || windowRecv != int64(len(guard)) {
			t.Fatalf("guard 首块应只更新本层/窗口统计: layer=%d window=%d want=%d",
				layerRecv, windowRecv, len(guard))
		}
	})
	t.Run("guard_rate_limit_wait_canceled_by_run_ctx", func(t *testing.T) {
		abTestReset(t)
		t.Cleanup(chunkRateLimitReset)
		ConfigureChunkRateLimit(1<<10, 1)
		run, _ := newMultiSourceTestRun(t, multiSourceURLs(1), 1, 1, false)
		run.mu.Lock()
		oldCancel := run.resetRunContextLocked()
		runCancel := run.cancelLimit
		run.mu.Unlock()
		if oldCancel != nil {
			oldCancel()
		}
		if runCancel == nil {
			t.Fatal("run 取消上下文未建立")
		}
		guard := blobPattern(64 << 10)
		task := &chunkTask{index: 0, start: 0, end: int64(len(guard)) - 1, state: chunkTaskRunning}
		wd := newProgressWatchdog(context.Background(), 0)
		defer wd.Stop()
		stream := &chunkStream{body: bytes.NewReader(guard), wd: wd}
		errCh := make(chan error, 1)
		go func() { errCh <- run.feedGuardPrefix(task, stream, 0, guard) }()
		waitThrottled := time.Now().Add(2 * time.Second)
		for {
			if _, throttled := ChunkRateLimitStats(); throttled > 0 {
				break
			}
			if time.Now().After(waitThrottled) {
				runCancel()
				t.Fatal("guard body 读取未进入限速等待")
			}
			time.Sleep(time.Millisecond)
		}
		start := time.Now()
		runCancel()
		select {
		case err := <-errCh:
			if !errors.Is(err, errRateLimitCanceled) && !errors.Is(err, context.Canceled) {
				t.Fatalf("guard 限速等待取消应返回取消错误，得到 %v", err)
			}
			if d := time.Since(start); d > time.Second {
				t.Fatalf("guard 限速等待未被 run 上下文立即取消，耗时 %s", d)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("guard 限速等待在上下文取消后悬挂")
		}
	})
}
