package proxy

import (
	"bytes"
	"context"
	"fmt"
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

// TestABConcurrentABRaceTailQuotaStress（问题 6/16）：A+B+策略A竞速+尾部竞速真实并发压测：
// 账本峰值不超过上限、任意时刻 used==usedA+usedB、票幂等释放、内容逐字节正确。
// A/B 启动用同步信号编排而非靠同时启动撞竞态：先让 A 产生分片进度打开 B 门禁并挂起
// 在数据面（仍持 A 票、未完成），再启动 B 真实进入数据面，随后补上第二个 A 让 A+B 并发
// 占票与数据面重叠，最后放行 A 完成全程下载；B 不再因「A 刚登记关闸」偶发 errABGateClosed。
func TestABConcurrentABRaceTailQuotaStress(t *testing.T) {
	abTestReset(t)
	ConfigureChunkQuotaLimits(12, 4, 8)
	defer ConfigureChunkQuotaLimits(defaultChunkMaxInflight, defaultChunkAFloor, defaultChunkBMax)
	const total = 12 << 20
	data := blobPattern(total)
	// A 级请求写满 320KB（> 首片 256KB 闸门、< 512KB 块长）后挂起等待 releaseA：此时
	// 首片已出现进度（门禁打开）、A 仍占着 A 票且任务未完成；小块（竞速首块/探测）照常写完。
	const aHoldBytes = 320 << 10
	releaseA := make(chan struct{})
	var releaseOnce sync.Once
	releaseAllA := func() { releaseOnce.Do(func() { close(releaseA) }) }
	defer releaseAllA()
	var bServed atomic.Int64
	mkUp := func() *httptest.Server {
		u := &abRangeServer{data: data}
		u.fn = func(w http.ResponseWriter, r *http.Request, start, end int64) bool {
			isA := strings.HasSuffix(r.URL.Path, "-0") || strings.HasSuffix(r.URL.Path, "-1")
			body := data[start : end+1]
			status := http.StatusPartialContent
			if r.Header.Get("Range") == "" {
				body = data
				status = http.StatusOK
			}
			w.Header().Set("Content-Type", "application/octet-stream")
			w.Header().Set("Accept-Ranges", "bytes")
			if status == http.StatusPartialContent {
				w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
			}
			w.Header().Set("Content-Length", strconv.Itoa(len(body)))
			w.WriteHeader(status)
			fl, _ := w.(http.Flusher)
			written := 0
			for off := 0; off < len(body); off += 64 << 10 {
				if r.Context().Err() != nil {
					return true
				}
				n := 64 << 10
				if n > len(body)-off {
					n = len(body) - off
				}
				if _, err := w.Write(body[off : off+n]); err != nil {
					return true
				}
				if fl != nil {
					fl.Flush()
				}
				written += n
				if !isA {
					bServed.Add(int64(n))
				}
				if isA && written >= aHoldBytes && written < len(body) {
					select {
					case <-releaseA:
					case <-r.Context().Done():
						return true
					}
				}
				time.Sleep(3 * time.Millisecond)
			}
			return true
		}
		return u.start(t)
	}
	s1 := mkUp()
	s2 := mkUp()
	eff := abTestEff(func(o *config.Options) {
		o.ChunkedDownloadVerifyEnabled = false
		o.ChunkedDownloadTailRaceEnabled = true
		o.ChunkedDownloadTailRaceBlocks = 2
		o.ChunkedDownloadRaceStrategyAEnabled = true
		o.ChunkedDownloadRaceSources = 2
		o.ChunkedDownloadASlowResliceEnabled = false
		o.ChunkedDownloadBGateRatio = 0.1
		o.ChunkedDownloadBGateHysteresis = 0
		o.ChunkedDownloadConcurrency = 4
		o.ChunkedDownloadMaxConcurrency = 4
		o.ChunkedDownloadPerSource = 2
		o.ChunkedDownloadFastPerSource = 4
		o.ChunkedDownloadShardSize = 3 << 20
		o.ChunkedDownloadFirstShardSize = 3 << 20
		o.ChunkedDownloadBlockSize = 512 << 10
	})
	items := []config.URLRedirectItem{
		{Template: s1.URL + "/$1"},
		{Template: s2.URL + "/$1"},
	}
	eff.URLRedirect = items
	type job struct {
		run     *chunkDownloadRun
		buf     bytes.Buffer
		err     error
		started bool
	}
	jobs := make([]*job, 4)
	var wg sync.WaitGroup
	var stopPoll atomic.Bool
	var pollErr atomic.Value
	var maxSeen atomic.Int64
	startPoll := func() {
		for !stopPoll.Load() {
			snap := ChunkQuotaSnapshot()
			if snap.used != snap.usedA+snap.usedB {
				pollErr.Store(fmt.Sprintf("used != usedA+usedB: %+v", snap))
				return
			}
			if snap.used > 12 || snap.peak > 12 {
				pollErr.Store(fmt.Sprintf("used/peak 超过上限 12: %+v", snap))
				return
			}
			for {
				old := maxSeen.Load()
				if snap.used <= old || maxSeen.CompareAndSwap(old, snap.used) {
					break
				}
			}
		}
	}
	go startPoll()
	defer stopPoll.Store(true)
	// 先构造 2 个 A run + 2 个 B run（真实数据面），再按同步条件编排启动顺序。
	for i := 0; i < 4; i++ {
		levelA := i < 2
		target := fmt.Sprintf("%s-%d", slowPath, i)
		req := httptest.NewRequest(http.MethodGet, "http://"+slowHost+"/"+target, nil)
		cands := ExpandCandidates(eff.URLRedirect, NewRequestVars(req, target), eff)
		var logBuf bytes.Buffer
		srv := newSlowTestServer(t, &logBuf)
		logSource := dockerLogSourceClient
		if !levelA {
			logSource = dockerLogSourcePrefetch
		}
		run := newChunkDownloadRun(srv, req, cands[0], cands, eff, dockerLogInfo{},
			logSource, target, nil, 0, int64(total-1), total, 4, 4, false)
		if !levelA {
			run.setABLevel(levelB, fmt.Sprintf("stress-b-%d", i))
		}
		jobs[i] = &job{run: run}
	}
	startJob := func(j *job) {
		j.started = true
		wg.Add(1)
		go func(j *job) {
			defer wg.Done()
			j.err = j.run.merge(func(p []byte) { j.buf.Write(p) }, func() bool { return false }, func(time.Time, int) {})
		}(j)
	}
	waitCond := func(desc string, cond func() bool) {
		t.Helper()
		deadline := time.Now().Add(15 * time.Second)
		for !cond() {
			if time.Now().After(deadline) {
				detail := fmt.Sprintf("activeA=%d activeB=%d quota=%+v gate=%+v bServed=%d",
					chunkLevelMgr.activeACount(), chunkLevelMgr.activeBCount(), ChunkQuotaSnapshot(),
					chunkLevelMgr.bGateSnapshot(), bServed.Load())
				releaseAllA()
				for _, j := range jobs {
					if j != nil && j.started {
						j.run.abortAll("stress wait timeout: " + desc)
					}
				}
				stopPoll.Store(true)
				waiter := make(chan struct{})
				go func() { wg.Wait(); close(waiter) }()
				select {
				case <-waiter:
				case <-time.After(5 * time.Second):
				}
				t.Fatalf("等待条件超时: %s (%s)", desc, detail)
			}
			time.Sleep(2 * time.Millisecond)
		}
	}
	// 1) 先启动 A run #0：等 A 真实出现分片进度（门禁按 ratio=0.1 打开），此时 A 挂在
	// 数据面请求上（未完成、仍占 A 票），不存在「A 刚登记关闸」的竞态窗口。
	startJob(jobs[0])
	waitCond("A 级 run 登记并出现分片进度、B 门禁打开", func() bool {
		snap := chunkLevelMgr.bGateSnapshot()
		return chunkLevelMgr.activeACount() == 1 && chunkLevelMgr.activeBCount() == 0 &&
			snap.open && snap.progressedA > 0
	})
	// 2) 门禁稳定打开后启动 2 个 B run：等它们真正进入合并数据面并持 B 票、上游已回数据。
	startJob(jobs[2])
	startJob(jobs[3])
	waitCond("B 级 run 进入合并数据面并持 B 票回数据", func() bool {
		q := ChunkQuotaSnapshot()
		return chunkLevelMgr.activeACount() == 1 && chunkLevelMgr.activeBCount() == 2 &&
			q.usedB > 0 && q.used == q.usedA+q.usedB && bServed.Load() > 0
	})
	// 3) 再启动第二个 A run：与已挂起的 A #0 和正在下载的 B 真实并发重叠（4 个 run 同
	// 时在飞，A#1 已起 lane 占票；B 此刻仍 active 且数据面在跑）。
	startJob(jobs[1])
	waitCond("第二个 A run 启动 lane 与 A/B 并发", func() bool {
		q := ChunkQuotaSnapshot()
		return chunkLevelMgr.activeACount() == 2 && chunkLevelMgr.activeBCount() == 2 &&
			jobs[1].run.liveLanes() > 0 && q.used == q.usedA+q.usedB
	})
	// 放行全部 A 数据面请求，4 个作业继续真实并发下载到结束。
	releaseAllA()
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		stopPoll.Store(true)
		for _, j := range jobs {
			if j.started {
				j.run.abortAll("stress timeout")
			}
		}
		<-done
		t.Fatal("并发压测下载超时")
	}
	stopPoll.Store(true)
	if v := pollErr.Load(); v != nil {
		t.Fatalf("账本并发不变量失败: %v", v)
	}
	if maxSeen.Load() == 0 {
		t.Fatal("并发压测期间账本应有真实占票")
	}
	for i, j := range jobs {
		if j.err != nil {
			t.Fatalf("job %d 下载失败: %v", i, j.err)
		}
		if j.buf.Len() != len(data) || !bytes.Equal(j.buf.Bytes(), data) {
			t.Fatalf("job %d 内容不一致: got=%d want=%d", i, j.buf.Len(), len(data))
		}
	}
	if q := ChunkQuotaSnapshot(); q.used != 0 || q.usedA != 0 || q.usedB != 0 || q.peak > 12 {
		t.Fatalf("完成后账本异常: %+v", q)
	}
	// 幂等释放：重复 release 不得扣别人的票、不得为负
	ta, ok := chunkQuota.acquireQuotaTicket(quotaKindA)
	if !ok {
		t.Fatal("acquire A ticket 失败")
	}
	tb, ok := chunkQuota.acquireQuotaTicket(quotaKindB)
	if !ok {
		t.Fatal("acquire B ticket 失败")
	}
	ta.release()
	ta.release()
	tb.release()
	tb.release()
	chunkQuota.releaseQuota(quotaKindA)
	chunkQuota.releaseQuota(quotaKindB)
	if q := ChunkQuotaSnapshot(); q.used != 0 || q.usedA != 0 || q.usedB != 0 {
		t.Fatalf("幂等/夹零释放后账本应为 0: %+v", q)
	}
	if chunkLevelMgr.activeACount() != 0 || chunkLevelMgr.activeBCount() != 0 || chunkQuota.preemptorCount() != 0 {
		t.Fatalf("压测后分层状态未清理: activeA=%d activeB=%d preemptors=%d",
			chunkLevelMgr.activeACount(), chunkLevelMgr.activeBCount(), chunkQuota.preemptorCount())
	}
}

// TestABVerifyFailureOnlyBlockAndPanicFatal（问题 16）：校验失败只重下该块并换源（其它块
// 不重下、日志 verify_failed）；校验 panic 致命终止且不写缓存。
func TestABVerifyFailureOnlyBlockAndPanicFatal(t *testing.T) {
	t.Run("verify_failed_redownload_only_bad_block", func(t *testing.T) {
		abTestReset(t)
		const total = 6 << 20
		const blockSize = 512 << 10
		data := blobPattern(total)
		u1 := &abRangeServer{data: data}
		u2 := &abRangeServer{data: data}
		s1 := u1.start(t)
		s2 := u2.start(t)
		eff := abTestEff(func(o *config.Options) {
			o.ChunkedDownloadVerifyEnabled = true
			o.ChunkedDownloadVerifyThreads = 2
			o.ChunkedDownloadVerifyBlockSize = 1 << 20
			o.ChunkedDownloadTailRaceEnabled = false
			o.ChunkedDownloadRaceStrategyAEnabled = false
			o.ChunkedDownloadASlowResliceEnabled = false
			o.ChunkedDownloadBlockSize = blockSize
			o.ChunkedDownloadShardSize = 3 << 20
			o.ChunkedDownloadFirstShardSize = 3 << 20
			o.ChunkedDownloadConcurrency = 2
			o.ChunkedDownloadMaxConcurrency = 2
			o.ChunkedDownloadPerSource = 2
			o.ChunkedDownloadFastPerSource = 2
		})
		run, _, logBuf := abTestRunWithServers(t, total, eff, s1, s2)
		const failOffset = int64(1 << 20)
		var failedOnce atomic.Bool
		var mu sync.Mutex
		callByOffset := map[int64]int{}
		run.verifier.fn = func(blockIndex int, offset int64, b []byte) error {
			mu.Lock()
			callByOffset[offset]++
			mu.Unlock()
			if offset == failOffset && failedOnce.CompareAndSwap(false, true) {
				return fmt.Errorf("injected verify failure at %d", offset)
			}
			return nil
		}
		var outMu sync.Mutex
		var got bytes.Buffer
		if err := run.merge(func(p []byte) {
			outMu.Lock()
			got.Write(p)
			outMu.Unlock()
		}, func() bool { return false }, func(time.Time, int) {}); err != nil {
			t.Fatalf("校验失败只重下坏块后应成功: %v\n%s", err, logBuf.String())
		}
		outMu.Lock()
		body := append([]byte(nil), got.Bytes()...)
		outMu.Unlock()
		if len(body) != len(data) || !bytes.Equal(body, data) {
			t.Fatalf("校验重下后内容不一致: got=%d want=%d", len(body), len(data))
		}
		if !strings.Contains(logBuf.String(), "verify_failed") {
			t.Fatalf("应记录 verify_failed\n%s", logBuf.String())
		}
		mu.Lock()
		if callByOffset[failOffset] < 2 {
			mu.Unlock()
			t.Fatalf("坏块应被校验两次（失败+重下），调用=%v", callByOffset)
		}
		for off, n := range callByOffset {
			if off != failOffset && n != 1 {
				mu.Unlock()
				t.Fatalf("其它块不应被重下/重复校验: offset=%d calls=%d", off, n)
			}
		}
		mu.Unlock()
		// 断言真实 Range 请求：只有失败块被请求多次，其它块各一次（长度=块长的 Range）
		count := func(servers ...*abRangeServer) map[int64]int {
			m := map[int64]int{}
			for _, srv := range servers {
				for _, rng := range srv.seenRequests() {
					start, end := parseBytesRange(rng, len(data))
					if start < 0 || end < start || int64(end-start+1) != blockSize {
						continue
					}
					m[int64(start)]++
				}
			}
			return m
		}
		reqs := count(u1, u2)
		if reqs[failOffset] < 2 {
			t.Fatalf("坏块应重下（Range 请求>=2），得到 %d，全部=%v", reqs[failOffset], reqs)
		}
		for off, n := range reqs {
			if off != failOffset && n != 1 {
				t.Fatalf("其它块不应重下: offset=%d RangeCalls=%d all=%v", off, n, reqs)
			}
		}
		// 换源断言：坏块首次由某源下载并在校验失败后被判坏（verify_failed），
		// 重下请求必须来自另一健康源（两源都收到过该块 Range，且坏源仅首次那一次）
		countOn := func(srv *abRangeServer) int {
			n := 0
			for _, rng := range srv.seenRequests() {
				start, end := parseBytesRange(rng, len(data))
				if start < 0 || end < start || int64(end-start+1) != blockSize {
					continue
				}
				if int64(start) == failOffset {
					n++
				}
			}
			return n
		}
		c1, c2 := countOn(u1), countOn(u2)
		if c1 < 1 || c2 < 1 {
			t.Fatalf("坏块重下必须换源（两源各至少收到一次该块 Range）: u1=%d u2=%d all=%v", c1, c2, reqs)
		}
		run.mu.Lock()
		var badSrc *chunkSource
		for _, src := range run.pool.sources {
			if src != nil && src.removed {
				if badSrc != nil {
					run.mu.Unlock()
					t.Fatalf("校验失败换源只应剔除坏源，实际多个源被剔除\n%s", logBuf.String())
				}
				badSrc = src
			}
		}
		run.mu.Unlock()
		if badSrc == nil || badSrc.removeReason != chunkSourceReasonVerifyFailed {
			t.Fatalf("校验失败应把坏源标记 verify_failed 剔除，得到 %v", badSrc)
		}
		badCount, goodCount := 0, 0
		switch {
		case strings.HasPrefix(badSrc.cand.url, s1.URL):
			badCount, goodCount = c1, c2
		case strings.HasPrefix(badSrc.cand.url, s2.URL):
			badCount, goodCount = c2, c1
		default:
			t.Fatalf("无法识别坏源 URL: %q", badSrc.cand.url)
		}
		if badCount != 1 || goodCount < 1 {
			t.Fatalf("重下必须由另一健康源完成（坏源仅首次该块 1 次）: bad=%d good=%d u1=%d u2=%d",
				badCount, goodCount, c1, c2)
		}
		if q := ChunkQuotaSnapshot(); q.used != 0 {
			t.Fatalf("完成后账本应归零: %+v", q)
		}
	})
	t.Run("verify_panic_fatal_no_cache", func(t *testing.T) {
		abTestReset(t)
		data := blobPattern(4 << 20)
		digest := "sha256:" + strings.Repeat("77", 32)
		u := &abRangeServer{data: data}
		srv := u.start(t)
		env := newABPrefetchEnv(t, []*httptest.Server{srv}, digest, func(c *config.Config) {
			c.ChunkedDownloadVerifyEnabled = boolPtr(true)
			c.ChunkedDownloadVerifyThreads = intPtr(2)
			c.ChunkedDownloadVerifyBlockSize = bytesPtr(1 << 20)
			c.ChunkedDownloadSources = strPtr(config.ChunkedDownloadSourcesWinner)
		})
		env.s.SetChunkVerifyFunc(func(blockIndex int, offset int64, b []byte) error {
			panic("verify panic injected")
		})
		r := env.request()
		env.s.prefetchOneBlob(context.Background(), r, env.name, digest, env.eff(r), env.disk)
		if _, err := env.disk.Open(env.key); err == nil {
			t.Fatal("校验 panic 致命终止后绝不能写缓存")
		}
		log := env.logBuf.String()
		if !strings.Contains(log, "校验发生 panic") && !strings.Contains(log, "校验 panic") {
			t.Fatalf("应记录校验 panic 致命终止\n%s", log)
		}
		if q := ChunkQuotaSnapshot(); q.used != 0 {
			t.Fatalf("panic 终止后账本应归零: %+v", q)
		}
	})
}

// TestABStreamTruncatedSwitchesSource（问题 16 断流换源）：一个源 Range 响应中途断流
// （头快身断），该源经软失败剔除后由健康源完成该块与整文件，逐字节一致。
func TestABStreamTruncatedSwitchesSource(t *testing.T) {
	abTestReset(t)
	const total = 4 << 20
	data := blobPattern(total)
	badU := &abRangeServer{data: data}
	badU.fn = func(w http.ResponseWriter, r *http.Request, start, end int64) bool {
		if r.Header.Get("Range") == "" {
			return false
		}
		length := end - start + 1
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
		w.Header().Set("Content-Length", strconv.Itoa(int(length)))
		w.WriteHeader(http.StatusPartialContent)
		// 只写前 8KB 后断流（提前 EOF）
		_, _ = w.Write(data[start : start+minInt64(8<<10, length)])
		return true
	}
	goodU := &abRangeServer{data: data}
	bad := badU.start(t)
	good := goodU.start(t)
	eff := abTestEff(func(o *config.Options) {
		o.ChunkedDownloadVerifyEnabled = false
		o.ChunkedDownloadTailRaceEnabled = false
		o.ChunkedDownloadRaceStrategyAEnabled = false
		o.ChunkedDownloadASlowResliceEnabled = false
		o.ChunkedDownloadBlockSize = 1 << 20
		o.ChunkedDownloadShardSize = 3 << 20
		o.ChunkedDownloadFirstShardSize = 3 << 20
		o.ChunkedDownloadConcurrency = 2
		o.ChunkedDownloadMaxConcurrency = 2
		o.ChunkedDownloadPerSource = 2
		o.ChunkedDownloadFastPerSource = 2
	})
	run, _, logBuf := abTestRunWithServers(t, total, eff, good, bad)
	// 确保坏源被分配到任务且断流后由健康源换源完成
	badSrc := abFindSourceByURL(run, bad.URL)
	goodSrc := abFindSourceByURL(run, good.URL)
	if badSrc == nil || goodSrc == nil {
		t.Fatal("源池缺少源")
	}
	run.mu.Lock()
	run.pool.sources = []*chunkSource{goodSrc, badSrc}
	// 让第一块先绑定坏源（从 bad 无法读满 → 软失败达阈值剔除 → 自动换源）
	if len(run.tasks) > 0 {
		run.tasks[0].source = badSrc
	}
	run.mu.Unlock()
	var outMu sync.Mutex
	var got bytes.Buffer
	if err := run.merge(func(p []byte) {
		outMu.Lock()
		got.Write(p)
		outMu.Unlock()
	}, func() bool { return false }, func(time.Time, int) {}); err != nil {
		t.Fatalf("断流后换源应完成: %v\n%s", err, logBuf.String())
	}
	outMu.Lock()
	body := append([]byte(nil), got.Bytes()...)
	outMu.Unlock()
	if len(body) != len(data) || !bytes.Equal(body, data) {
		t.Fatalf("断流换源后内容不一致: got=%d want=%d", len(body), len(data))
	}
	run.mu.Lock()
	badRemoved := badSrc.removed
	run.mu.Unlock()
	if !badRemoved {
		t.Fatalf("头快身断的坏源应被剔除并换源\n%s", logBuf.String())
	}
	if q := ChunkQuotaSnapshot(); q.used != 0 {
		t.Fatalf("完成后账本应归零: %+v", q)
	}
}

func minInt64(a, b int64) int64 {
	if a < b {
		return a
	}
	return b
}

// TestABKeyMatchesCacheKeyAndNormalizeDefault（问题 10/17）：abKeyOrDefault 复用 cacheKeyInput
// 的缓存键口径（完整 URL 目标 ≠ 路径目标），不手写 BuildMatchStr 导致不一致。
func TestABKeyMatchesCacheKeyAndNormalizeDefault(t *testing.T) {
	abTestReset(t)
	// 路径目标：Host+target
	reqPath := httptest.NewRequest(http.MethodGet, "http://example.com/path-target", nil)
	runPath := &chunkDownloadRun{r: reqPath, target: "path-target"}
	if got, want := runPath.abKeyOrDefault(), cacheKeyInputForTest(reqPath, "path-target", false); got != want {
		t.Fatalf("路径目标归属键不一致: got=%q want=%q", got, want)
	}
	// 完整 URL 目标：target 原文（不拼 Host）
	const fullURL = "https://files.example.com/dir/blob.bin"
	reqFull := httptest.NewRequest(http.MethodGet, "http://proxy.example.com/"+fullURL, nil)
	runFull := &chunkDownloadRun{r: reqFull, target: fullURL}
	if got, want := runFull.abKeyOrDefault(), cacheKeyInputForTest(reqFull, fullURL, true); got != want {
		t.Fatalf("完整 URL 目标归属键不一致: got=%q want=%q", got, want)
	}
	if runFull.abKeyOrDefault() == runPath.abKeyOrDefault() {
		t.Fatal("完整 URL 与路径目标键不应相同")
	}
	// 默认值断言：总开关默认关闭、A 卡顿阈值默认公平份额归一化（normalize=true）
	cfg := config.Default()
	if cfg.GlobalChunkedDownloadMultiSourceAB() {
		t.Fatal("多源分片 AB 总开关默认必须关闭")
	}
	if !cfg.GlobalChunkedDownloadASlowShareNormalize() {
		t.Fatal("A 卡顿阈值默认应按公平份额归一化（normalize=true）")
	}
	eff := abTestEff(nil)
	if !eff.ChunkedDownloadASlowShareNormalize {
		t.Fatal("abTestEff 默认应使用公平份额归一化（normalize=true）")
	}
}

func cacheKeyInputForTest(r *http.Request, target string, fullURL bool) string {
	return cache.Key(cacheKeyInput(r, target, fullURL))
}
