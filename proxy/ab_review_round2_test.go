// ab_review_round2_test.go —— 第二轮 review 10 条问题的真实数据面/并发回归测试：
// 非块对齐 R0 再分片无空洞、健康主路竞速胜出不被取消、guard 不可得非源坏、
// 预取归属持有到 finalize 之后、owner/hook 原子绑定窗口、预取任务超时取消、
// bIntent token 隔离、提升 A 不消耗首个 A 首片快速路径资格。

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

	"proxy-cache/config"
)

// TestABResliceUnalignedR0RaceFirstBlockNoGap（问题 1）：竞速开启使首块放大为非块对齐
// 长度（3MB 分片 5%=157287，block=64KB），真实下载触发再分片得到块对齐 R0；R0 落入
// 非块对齐旧任务且游标仍在 R0 前时，旧任务不得提前 abandoned，否则 [t.start,R0-1] 出现
// 区间空洞（游标到时报「分片计划未覆盖偏移」）。断言逐字节一致、无空洞、确有非对齐 R0。
func TestABResliceUnalignedR0RaceFirstBlockNoGap(t *testing.T) {
	abTestReset(t)
	const total = 24 << 20
	const shardSize = 3 << 20
	// 100KB 块与 3MB 分片不整除，且竞速首块放大到 157287（非块对齐），保证块对齐的新网格
	// 起点 R0 必严格落入某个旧任务内部（不会恰好落在旧任务/分片边界）。
	const blockSize = 100 << 10
	data := blobPattern(total)
	var fastAgain atomic.Bool
	started := time.Now()
	delayFn := func() time.Duration {
		if fastAgain.Load() {
			return 0
		}
		if time.Since(started) < 700*time.Millisecond {
			return 10 * time.Millisecond // 初始快阶段：产生 >=3 个高速样本
		}
		return 120 * time.Millisecond // 慢阶段：客户端快速消费，游标空等慢分片上游
	}
	u1 := &abRangeServer{data: data}
	u2 := &abRangeServer{data: data}
	u1.fn = func(w http.ResponseWriter, r *http.Request, start, end int64) bool {
		abWriteThrottledRange(w, r, data, start, end, delayFn)
		return true
	}
	u2.fn = func(w http.ResponseWriter, r *http.Request, start, end int64) bool {
		abWriteThrottledRange(w, r, data, start, end, delayFn)
		return true
	}
	s1 := u1.start(t)
	s2 := u2.start(t)
	eff := abTestEff(func(o *config.Options) {
		o.ChunkedDownloadVerifyEnabled = false
		o.ChunkedDownloadTailRaceEnabled = false
		o.ChunkedDownloadRaceStrategyAEnabled = true
		o.ChunkedDownloadRaceSources = 2
		o.ChunkedDownloadRaceStrategyARatio = 0.05
		o.ChunkedDownloadASlowResliceEnabled = true
		o.ChunkedDownloadASlowShareNormalize = true
		o.ChunkedDownloadASlowRatio = 0.60
		o.ChunkedDownloadAvgWindow = 200 * time.Millisecond
		o.ChunkedDownloadAvgSamples = 3
		o.ChunkedDownloadMaxReslice = 2
		o.ChunkedDownloadResliceMinInterval = 10 * time.Millisecond
		o.ChunkedDownloadShardSize = shardSize
		o.ChunkedDownloadFirstShardSize = shardSize
		o.ChunkedDownloadBlockSize = blockSize
		o.ChunkedDownloadConcurrency = 1
		o.ChunkedDownloadMaxConcurrency = 1
		o.ChunkedDownloadPerSource = 2
		o.ChunkedDownloadFastPerSource = 2
	})
	run, _, logBuf := abTestRunWithServers(t, total, eff, s1, s2)
	wantFirst := shardRaceThreshold(shardSize, 0.05)
	if got := run.tasks[0].length(); got != wantFirst {
		t.Fatalf("竞速开启时首块应放大到 5%% 门槛 %d，得到 %d", wantFirst, got)
	}
	var outMu sync.Mutex
	var got bytes.Buffer
	var sawUnalignedR0 atomic.Bool
	writeFn := func(p []byte) {
		outMu.Lock()
		got.Write(p)
		outMu.Unlock()
		run.mu.Lock()
		resliced := run.ab.resliceCount > 0
		if resliced {
			maxGen := 0
			for _, sh := range run.ab.shards {
				if sh != nil && sh.gen > maxGen {
					maxGen = sh.gen
				}
			}
			r0 := int64(-1)
			if maxGen > 0 {
				for _, sh := range run.ab.shards {
					if sh != nil && sh.gen == maxGen && (r0 < 0 || sh.start < r0) {
						r0 = sh.start
					}
				}
			}
			if r0 >= 0 {
				for _, tk := range run.tasks {
					if tk != nil && tk.resliceGen < maxGen && tk.start < r0 && r0 <= tk.end && tk.start != r0 {
						sawUnalignedR0.Store(true)
						break
					}
				}
			}
		}
		run.mu.Unlock()
		if resliced {
			fastAgain.Store(true) // 已触发再分片：解除上游节流快速收尾
			return
		}
	}
	done := make(chan error, 1)
	go func() {
		done <- run.merge(writeFn, func() bool { return false }, func(time.Time, int) {})
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("非块对齐 R0 再分片下载失败（疑区间空洞）：%v\n%s", err, logBuf.String())
		}
	case <-time.After(30 * time.Second):
		run.abortAll("timeout")
		select {
		case <-done:
		case <-time.After(2 * time.Second):
		}
		run.mu.Lock()
		next, active, resliceCount := run.next, run.active, run.ab.resliceCount
		desired, wsUsed := run.desired, run.wsBufUsed
		driver := run.taskAtLocked(next)
		var dinfo string
		if driver != nil {
			dinfo = fmt.Sprintf("driver(idx=%d start=%d end=%d gen=%d state=%d owned=%v recv=%d buf=%d ver=%v res=%v)",
				driver.index, driver.start, driver.end, driver.resliceGen, driver.state,
				driver.owned, driver.received, driver.bufBytes, driver.verified, driver.res != nil)
		}
		run.mu.Unlock()
		t.Fatalf("非块对齐 R0 再分片下载超时 next=%d active=%d desired=%d wsUsed=%d resliceCount=%d %s\n%s",
			next, active, desired, wsUsed, resliceCount, dinfo, logBuf.String())
	}
	outMu.Lock()
	body := append([]byte(nil), got.Bytes()...)
	outMu.Unlock()
	if len(body) != len(data) || !bytes.Equal(body, data) {
		firstDiff := -1
		for i := 0; i < len(body) && i < len(data); i++ {
			if body[i] != data[i] {
				firstDiff = i
				break
			}
		}
		t.Fatalf("再分片后内容不一致: got=%d want=%d firstDiff=%d\n%s", len(body), len(data), firstDiff, logBuf.String())
	}
	run.mu.Lock()
	resliceCount := run.ab.resliceCount
	run.mu.Unlock()
	if resliceCount == 0 {
		t.Fatalf("真实下载应触发至少一次再分片\n%s", logBuf.String())
	}
	if !sawUnalignedR0.Load() {
		run.mu.Lock()
		var info []string
		for _, sh := range run.ab.shards {
			info = append(info, fmt.Sprintf("sh(%d,%d,gen=%d)", sh.start, sh.end, sh.gen))
		}
		for _, tk := range run.tasks {
			if tk != nil && tk.resliceGen == 0 && tk.shardIndex == 0 {
				info = append(info, fmt.Sprintf("t0(%d,%d)", tk.start, tk.end))
			}
		}
		run.mu.Unlock()
		t.Fatalf("测试未命中「R0 非块对齐切入旧任务」场景 shards=%v\n%s", info, logBuf.String())
	}
	if strings.Contains(logBuf.String(), "分片计划未覆盖偏移") {
		t.Fatalf("不得出现区间空洞错误\n%s", logBuf.String())
	}
	if q := waitChunkQuotaZero(t, 2*time.Second); q.used != 0 || q.usedA != 0 || q.usedB != 0 {
		t.Fatalf("完成后账本应归零: %+v", q)
	}
}

// TestABRaceMainWinsHealthyNoRequeueNoDuplicateRange（问题 2）：健康主路先达 5% 门槛
// 胜出后，主路 ctx 不得被 cancelRace 连带取消：无重复 Range、无重新排队/失败、不误计
// 窗口失败、内容逐字节一致、票归零。
func TestABRaceMainWinsHealthyNoRequeueNoDuplicateRange(t *testing.T) {
	abTestReset(t)
	const total = 3 << 20
	const block = 1 << 20
	data := blobPattern(total)
	fastU := &abRangeServer{data: data}
	slowU := &abRangeServer{data: data}
	slowU.fn = func(w http.ResponseWriter, r *http.Request, start, end int64) bool {
		if r.Header.Get("Range") == "" {
			return false
		}
		body := data[start : end+1]
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		w.WriteHeader(http.StatusPartialContent)
		fl, _ := w.(http.Flusher)
		for off := 0; off < len(body); off += 64 << 10 {
			select {
			case <-r.Context().Done():
				return true
			default:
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
			select {
			case <-r.Context().Done():
				return true
			case <-time.After(20 * time.Millisecond):
			}
		}
		return true
	}
	fast := fastU.start(t)
	slow := slowU.start(t)
	eff := abTestEff(func(o *config.Options) {
		o.ChunkedDownloadVerifyEnabled = false
		o.ChunkedDownloadTailRaceEnabled = false
		o.ChunkedDownloadASlowResliceEnabled = false
		o.ChunkedDownloadRaceStrategyAEnabled = true
		o.ChunkedDownloadRaceSources = 2
		o.ChunkedDownloadRaceStrategyARatio = 0.05
		o.ChunkedDownloadBlockSize = block
		o.ChunkedDownloadShardSize = 3 << 20
		o.ChunkedDownloadFirstShardSize = 3 << 20
		o.ChunkedDownloadConcurrency = 1
		o.ChunkedDownloadMaxConcurrency = 1
		o.ChunkedDownloadPerSource = 2
		o.ChunkedDownloadFastPerSource = 2
	})
	run, _, logBuf := abTestRunWithServers(t, len(data), eff, fast, slow)
	fastSrc := abFindSourceByURL(run, fast.URL)
	slowSrc := abFindSourceByURL(run, slow.URL)
	if fastSrc == nil || slowSrc == nil {
		t.Fatal("源池缺少快/慢源")
	}
	run.mu.Lock()
	run.pool.sources = []*chunkSource{fastSrc, slowSrc}
	run.mu.Unlock()
	if got := run.tasks[0].length(); got != block {
		t.Fatalf("首块长度应为 %d，得到 %d", block, got)
	}
	var got bytes.Buffer
	if err := run.merge(func(p []byte) {
		got.Write(p)
	}, func() bool { return false }, func(time.Time, int) {}); err != nil {
		t.Fatalf("健康主路胜出后下载失败: %v\n%s", err, logBuf.String())
	}
	if len(got.Bytes()) != len(data) || !bytes.Equal(got.Bytes(), data) {
		t.Fatalf("内容不一致: got=%d want=%d", got.Len(), len(data))
	}
	log := logBuf.String()
	if !strings.Contains(log, "竞速策略A保留先到的一路") || !strings.Contains(log, "winner=winner_stream") {
		t.Fatalf("应记录健康主路胜出\n%s", log)
	}
	if strings.Contains(log, "分片读取失败") || strings.Contains(log, "上游提前 EOF") {
		t.Fatalf("主路胜出后不得因 ctx 被取消而读失败/重排\n%s", log)
	}
	run.mu.Lock()
	attempts := run.tasks[0].attempts
	windowFailures := run.windowFailures
	fastFailures := fastSrc.failures
	slowFailures := slowSrc.failures
	fastRemoved := fastSrc.removed
	slowRemoved := slowSrc.removed
	slowAttempts := slowSrc.slowHits
	run.mu.Unlock()
	if attempts != 0 {
		t.Fatalf("主路胜出的首块不应重新排队/失败 attempt=%d", attempts)
	}
	if windowFailures != 0 {
		t.Fatalf("主路胜出路径不得误计窗口失败 windowFailures=%d", windowFailures)
	}
	if fastFailures != 0 || slowFailures != 0 || fastRemoved || slowRemoved || slowAttempts != 0 {
		t.Fatalf("源失败状态异常: fastFail=%d slowFail=%d fastRemoved=%v slowRemoved=%v slowHits=%d",
			fastFailures, slowFailures, fastRemoved, slowRemoved, slowAttempts)
	}
	countFullBlock := func(u *abRangeServer) int {
		n := 0
		for _, rng := range u.seenRequests() {
			s, e := parseBytesRange(rng, len(data))
			if s == 0 && e == block-1 {
				n++
			}
		}
		return n
	}
	if n := countFullBlock(fastU); n != 1 {
		t.Fatalf("健康主路首块应只发起 1 次完整 Range（无重复），实际 %d 次，全部=%v", n, fastU.seenRequests())
	}
	if q := ChunkQuotaSnapshot(); q.used != 0 || q.usedA != 0 || q.usedB != 0 {
		t.Fatalf("完成后账本应归零: %+v", q)
	}
}

// TestABGuardUnavailableHealthySourceRetryCompletes（问题 3）：胜者源 guard 请求临时失败
// （非源内容问题）时，健康非胜者源不得被 removed、不得计窗口失败；失效 guard 缓存后退避
// 重试/换源，最终完成逐字节一致下载。
func TestABGuardUnavailableHealthySourceRetryCompletes(t *testing.T) {
	abTestReset(t)
	const total = 2 << 20
	data := blobPattern(total)
	var guardFails atomic.Int32
	winnerU := &abRangeServer{data: data}
	winnerU.fn = func(w http.ResponseWriter, r *http.Request, start, end int64) bool {
		if r.Header.Get("Range") == "" {
			return false
		}
		// 第一次 guard 请求临时失败（不是内容不一致）；之后正常返回胜者同偏移字节。
		if guardFails.Add(1) == 1 {
			http.Error(w, "temporary guard failure", http.StatusBadGateway)
			return true
		}
		return false
	}
	goodU := &abRangeServer{data: data}
	winner := winnerU.start(t)
	good := goodU.start(t)
	eff := abTestEff(func(o *config.Options) {
		o.ChunkedDownloadVerifyEnabled = false
		o.ChunkedDownloadTailRaceEnabled = false
		o.ChunkedDownloadRaceStrategyAEnabled = false
		o.ChunkedDownloadASlowResliceEnabled = false
		o.ChunkedDownloadBlockSize = 512 << 10
		o.ChunkedDownloadShardSize = 3 << 20
		o.ChunkedDownloadFirstShardSize = 3 << 20
		o.ChunkedDownloadConcurrency = 1
		o.ChunkedDownloadMaxConcurrency = 1
		o.ChunkedDownloadPerSource = 2
		o.ChunkedDownloadFastPerSource = 2
	})
	run, _, logBuf := abTestRunWithServers(t, total, eff, winner, good)
	goodSrc := abFindSourceByURL(run, good.URL)
	if goodSrc == nil || goodSrc.isWinner {
		t.Fatal("需要健康非胜者源")
	}
	// 只派发健康非胜者源（guard 取自 run.cand = winner 候选），确保每次都要走 guard 对账。
	run.mu.Lock()
	run.pool.sources = []*chunkSource{goodSrc}
	run.mu.Unlock()
	var got bytes.Buffer
	if err := run.merge(func(p []byte) {
		got.Write(p)
	}, func() bool { return false }, func(time.Time, int) {}); err != nil {
		t.Fatalf("guard 临时不可得后应重试完成下载: %v\n%s", err, logBuf.String())
	}
	if len(got.Bytes()) != len(data) || !bytes.Equal(got.Bytes(), data) {
		t.Fatalf("内容不一致: got=%d want=%d", got.Len(), len(data))
	}
	log := logBuf.String()
	if !strings.Contains(log, "跨源 guard 不可用") {
		t.Fatalf("应记录 guard 不可用\n%s", log)
	}
	run.mu.Lock()
	removed := goodSrc.removed
	failures := goodSrc.failures
	windowFailures := run.windowFailures
	run.mu.Unlock()
	if removed || failures != 0 {
		t.Fatalf("guard 不可得不得把健康源判坏: removed=%v failures=%d reason=%q\n%s",
			removed, failures, goodSrc.removeReason, log)
	}
	if windowFailures != 0 {
		t.Fatalf("guard 不可得不得计入窗口失败: windowFailures=%d", windowFailures)
	}
	if strings.Contains(log, "guard_mismatch") {
		t.Fatalf("guard 不可得不得按 guard_mismatch 判源坏\n%s", log)
	}
	if q := ChunkQuotaSnapshot(); q.used != 0 {
		t.Fatalf("完成后账本应归零: %+v", q)
	}
}

// TestABPrefetchOwnerHeldUntilFinalize（问题 4）：B merge 完成后到 finalize（含摘要校验/
// 落盘）期间，预占的 owner 与 activeB 仍持有，B 不能重复 claim，A 接管必须等待 finalize
// 结束（不双写）。
func TestABPrefetchOwnerHeldUntilFinalize(t *testing.T) {
	abTestReset(t)
	data := blobPattern(4 << 20)
	digest := "sha256:" + strings.Repeat("cc", 32)
	u := &abRangeServer{data: data}
	srv := u.start(t)
	env := newABPrefetchEnv(t, []*httptest.Server{srv}, digest, nil)
	verifyEntered := make(chan struct{})
	releaseVerify := make(chan struct{})
	var enterOnce sync.Once
	env.s.blobDigestVerify = func(body []byte, dgst string) (string, bool) {
		enterOnce.Do(func() { close(verifyEntered) })
		<-releaseVerify
		return "", true
	}
	r := env.request()
	eff := env.eff(r)
	prefetchDone := make(chan struct{})
	go func() {
		defer close(prefetchDone)
		env.s.prefetchOneBlob(context.Background(), r, env.name, digest, eff, env.disk)
	}()
	select {
	case <-verifyEntered:
	case <-time.After(10 * time.Second):
		t.Fatalf("等待 B finalize 摘要校验开始超时\n%s", env.logBuf.String())
	}
	if !strings.Contains(env.logBuf.String(), "B级目标已登记") {
		t.Fatalf("测试未进入 B 分片引擎 abBeginMerge 路径\n%s", env.logBuf.String())
	}
	if o := chunkLevelMgr.ownerOf(env.key); o == nil || o.level != levelB {
		t.Fatalf("finalize 期间 B 归属必须仍持有: owner=%+v\n%s", o, env.logBuf.String())
	}
	if got := chunkLevelMgr.activeBCount(); got != 1 {
		t.Fatalf("finalize 期间 activeB 应仍为 1，得到 %d", got)
	}
	if o, err := claimBOwner(env.key); err == nil {
		if o != nil {
			o.release()
		}
		t.Fatal("owner/activeB 持有期间第二个 B 不得 claim 成功")
	}
	// A 接管：owner 转移会触发停止旧 B，并等待旧 B 释放（release 要到 finalize 之后）。
	aID := chunkLevelMgr.allocRunID()
	aClaimDone := make(chan bool, 1)
	go func() {
		ok, _ := chunkLevelMgr.claimOwner(env.key, levelA, aID)
		aClaimDone <- ok
	}()
	select {
	case ok := <-aClaimDone:
		t.Fatalf("finalize 未结束前 A 接管不得开始双写（claim 提前返回 ok=%v）", ok)
	case <-time.After(150 * time.Millisecond):
		// 仍阻塞在等待旧 B done（finalize 未放行）：符合单一归属语义。
	}
	close(releaseVerify)
	select {
	case <-prefetchDone:
	case <-time.After(10 * time.Second):
		t.Fatal("放行 finalize 后预取未完成")
	}
	select {
	case ok := <-aClaimDone:
		if !ok {
			t.Fatal("旧 B 释放后 A 接管应成功")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("A 接管应随旧 B 释放而完成")
	}
	e, err := env.disk.Open(env.key)
	if err != nil {
		t.Fatalf("预取应写入缓存: %v\n%s", err, env.logBuf.String())
	}
	if e.BodySize() != int64(len(data)) {
		t.Fatalf("缓存长度不符: %d vs %d", e.BodySize(), len(data))
	}
	_ = e.Close()
	chunkLevelMgr.releaseOwner(env.key, aID)
	chunkLevelMgr.unregisterOwnerHooks(aID)
	if chunkLevelMgr.activeBCount() != 0 || chunkQuota.preemptorCount() != 0 {
		t.Fatalf("完成后 B 状态应清理: activeB=%d preemptors=%d",
			chunkLevelMgr.activeBCount(), chunkQuota.preemptorCount())
	}
	if q := ChunkQuotaSnapshot(); q.used != 0 {
		t.Fatalf("完成后账本应归零: %+v", q)
	}
}

// TestABOwnerHooksAtomicVsAClaimAndPromote（问题 5）：多 goroutine A claim vs B 注册/
// 搭车提升并发窗口：claim/hook 绑定必须原子——A 接管成功必已停止旧 B（有 stop hook），
// B attach/claim 成功前绝不能出现无 hook 的 B 写者，搭车提升不能漏触发提升回调。
func TestABOwnerHooksAtomicVsAClaimAndPromote(t *testing.T) {
	for iter := 0; iter < 80; iter++ {
		for _, mode := range []string{"preclaimed_attach", "atomic_claim"} {
			verifyOwnerWindowIteration(t, mode, iter)
		}
	}
}

func verifyOwnerWindowIteration(t *testing.T, mode string, iter int) {
	t.Helper()
	m := newLevelManager()
	now := time.Unix(9000+int64(iter), 0)
	m.setClock(func() time.Time { return now })
	m.setGateConfig(0.5, 0)
	m.evalBGate(now, 0.5, 0) // 无 A：门禁立即打开
	key := "k"
	bRun := m.allocRunID()
	aRun := m.allocRunID()
	if mode == "preclaimed_attach" {
		if ok, _ := m.claimOwner(key, levelB, bRun); !ok {
			t.Fatalf("[%s#%d] B 预占失败", mode, iter)
		}
	}
	var stopped, promotedHook atomic.Int32
	var attachOK, attachPromoted, aOK atomic.Bool
	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(3)
	stopFn := func() {
		stopped.Add(1)
		m.unregisterOwnerHooks(bRun) // 模拟旧 B 已收尾退出：关闭 done 唤醒等待方
	}
	promoteFn := func() bool {
		promotedHook.Add(1)
		return true
	}
	go func() {
		defer wg.Done()
		<-start
		if mode == "preclaimed_attach" {
			ok, prom, _, _ := m.attachBOwnerHooks(key, bRun, promoteFn, stopFn)
			attachOK.Store(ok)
			attachPromoted.Store(prom)
		} else {
			ok, _, _ := m.claimOwnerWithHooks(key, levelB, bRun, true, promoteFn, stopFn)
			attachOK.Store(ok)
		}
	}()
	go func() {
		defer wg.Done()
		<-start
		ok, _ := m.claimOwner(key, levelA, aRun)
		aOK.Store(ok)
	}()
	go func() {
		defer wg.Done()
		<-start
		m.promoteToA(key)
	}()
	close(start)
	wg.Wait()
	o := m.ownerOf(key)
	if attachOK.Load() && aOK.Load() && stopped.Load() == 0 {
		t.Fatalf("[%s#%d] A 接管成功但未停止旧 B（stop hook 未被调用）owner=%+v attachOK=%v aOK=%v",
			mode, iter, o, attachOK.Load(), aOK.Load())
	}
	if aOK.Load() && (o == nil || o.runID != aRun) {
		t.Fatalf("[%s#%d] A claim 成功但 owner 不是 A runID: owner=%+v aRun=%d",
			mode, iter, o, aRun)
	}
	if o != nil && o.runID == bRun && o.level == levelB && !attachOK.Load() {
		t.Fatalf("[%s#%d] 无 hooks 的 B owner 仍在（双写风险）: owner=%+v", mode, iter, o)
	}
	if o != nil && o.level == levelA && o.runID == bRun {
		if promotedHook.Load() == 0 && !attachPromoted.Load() {
			t.Fatalf("[%s#%d] 搭车提升漏触发（既未调 promote hook 也未返回 promoted）owner=%+v",
				mode, iter, o)
		}
	}
	m.unregisterOwnerHooks(bRun)
	m.unregisterOwnerHooks(aRun)
	if o != nil {
		m.releaseOwner(key, o.runID)
	}
}

// TestABPrefetchTimeoutCancelsEngineAndSingleStream（问题 6）：预取 blob 独立 ctx 超时
// 必须能打断已进入的分片引擎读/限速等待与单流读/限速等待，及时返回并释放票与归属。
func TestABPrefetchTimeoutCancelsEngineAndSingleStream(t *testing.T) {
	modes := []struct {
		name     string
		bShard   bool
		blocked  bool
		rate     int64
		burst    int64
		useOwner bool
	}{
		{"engine_limiter_wait", true, false, 64 << 10, 1 << 20, true},
		{"engine_blocked_read", true, true, 0, 0, true},
		{"single_limiter_wait", false, false, 64 << 10, 1 << 20, false},
		{"single_blocked_read", false, true, 0, 0, false},
	}
	for _, m := range modes {
		t.Run(m.name, func(t *testing.T) {
			abTestReset(t)
			data := blobPattern(4 << 20)
			digest := "sha256:" + strings.Repeat("7a", 32)
			blocked := m.blocked
			var upstreamCanceled atomic.Int32
			u := &abRangeServer{data: data}
			u.fn = func(w http.ResponseWriter, r *http.Request, start, end int64) bool {
				if !blocked {
					return false
				}
				body := data[start : end+1]
				status := http.StatusPartialContent
				if r.Header.Get("Range") == "" {
					body = data
					status = http.StatusOK
				}
				w.Header().Set("Content-Type", "application/octet-stream")
				w.Header().Set("Content-Length", strconv.Itoa(len(body)))
				w.Header().Set("Docker-Content-Digest", digest)
				w.Header().Set("Accept-Ranges", "bytes")
				if status == http.StatusPartialContent {
					w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
				}
				w.WriteHeader(status)
				fl, _ := w.(http.Flusher)
				// 先写 64KB 让探测首块返回，然后阻塞直到请求被取消（超时关闭连接）。
				n := 64 << 10
				if n > len(body) {
					n = len(body)
				}
				if _, err := w.Write(body[:n]); err != nil {
					upstreamCanceled.Add(1)
					return true
				}
				if fl != nil {
					fl.Flush()
				}
				<-r.Context().Done()
				upstreamCanceled.Add(1)
				return true
			}
			srv := u.start(t)
			env := newABPrefetchEnv(t, []*httptest.Server{srv}, digest, func(c *config.Config) {
				c.ChunkedDownloadBShardEnabled = boolPtr(m.bShard)
				if !m.bShard {
					c.ChunkedDownloadSources = strPtr(config.ChunkedDownloadSourcesWinner)
				}
			})
			if m.rate > 0 {
				ConfigureChunkRateLimit(m.rate, m.burst)
				defer ConfigureChunkRateLimit(0, 0)
			}
			r := env.request()
			eff := env.eff(r)
			ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
			defer cancel()
			start := time.Now()
			done := make(chan struct{})
			go func() {
				defer close(done)
				env.s.prefetchOneBlob(ctx, r, env.name, digest, eff, env.disk)
			}()
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Fatalf("预取任务未在超时后及时返回（耗时 %s）\n%s", time.Since(start), env.logBuf.String())
			}
			if elapsed := time.Since(start); elapsed > 3*time.Second {
				t.Fatalf("超时取消后返回过慢: %s", elapsed)
			}
			if _, err := env.disk.Open(env.key); err == nil {
				t.Fatal("超时取消的预取不得写入缓存")
			}
			if blocked {
				deadline := time.Now().Add(2 * time.Second)
				for upstreamCanceled.Load() == 0 && time.Now().Before(deadline) {
					time.Sleep(2 * time.Millisecond)
				}
				if upstreamCanceled.Load() == 0 {
					t.Fatalf("超时应取消/关闭已进入的上游读连接\n%s", env.logBuf.String())
				}
			}
			deadline := time.Now().Add(2 * time.Second)
			for time.Now().Before(deadline) {
				q := ChunkQuotaSnapshot()
				if q.used == 0 && q.usedA == 0 && q.usedB == 0 &&
					chunkLevelMgr.activeBCount() == 0 && chunkQuota.preemptorCount() == 0 {
					break
				}
				time.Sleep(2 * time.Millisecond)
			}
			if q := ChunkQuotaSnapshot(); q.used != 0 || q.usedA != 0 || q.usedB != 0 {
				t.Fatalf("超时后账本/票应释放归零: %+v", q)
			}
			if chunkLevelMgr.activeBCount() != 0 || chunkQuota.preemptorCount() != 0 {
				t.Fatalf("超时后 B 状态应清理: activeB=%d preemptors=%d",
					chunkLevelMgr.activeBCount(), chunkQuota.preemptorCount())
			}
			if m.useOwner && chunkLevelMgr.ownerLevel(env.key) != levelNone {
				t.Fatalf("超时后归属应释放，得到 %v", chunkLevelMgr.ownerLevel(env.key))
			}
		})
	}
}

// TestABBIntentTokenClearAndExpire（问题 7）：bIntent 带唯一 token；旧持有者 clear/旧
// timer expire 不得误删同 key 刷新后的新意图；prefetchOneBlob 只按自身 token 清理。
func TestABBIntentTokenClearAndExpire(t *testing.T) {
	t.Run("manager_token_isolation", func(t *testing.T) {
		m := newLevelManager()
		now := time.Unix(7000, 0)
		m.setClock(func() time.Time { return now })
		m.setGateConfig(0.5, 0)
		id, _ := m.registerARun("a", 100)
		m.updateARun(id, 100, 0, true)
		m.evalBGate(now, 0.5, 0)
		tok1 := m.recordBIntentStart("k", time.Minute, nil)
		tok2 := m.recordBIntentStart("k", time.Minute, nil)
		if tok1 == 0 || tok2 == 0 || tok1 == tok2 {
			t.Fatalf("同 key 刷新必须分配不同 token: %d %d", tok1, tok2)
		}
		m.clearBIntent("k", tok1)
		if !m.bIntentPending("k") {
			t.Fatal("旧 token clear 不得删除刷新后的新意图")
		}
		m.expireBIntent("k", tok1)
		if !m.bIntentPending("k") {
			t.Fatal("旧 token expire 不得删除刷新后的新意图")
		}
		m.expireBIntent("k", tok2)
		if m.bIntentPending("k") {
			t.Fatal("匹配 token 的 expire 应清理意图")
		}
	})
	t.Run("prefetch_clears_only_own_token", func(t *testing.T) {
		abTestReset(t)
		data := blobPattern(2 << 20)
		digest := "sha256:" + strings.Repeat("5c", 32)
		u := &abRangeServer{data: data}
		srv := u.start(t)
		env := newABPrefetchEnv(t, []*httptest.Server{srv}, digest, nil)
		chunkLevelMgr.setGateConfig(0.5, 0)
		id, _ := chunkLevelMgr.registerARun("a", 100)
		chunkLevelMgr.updateARun(id, 100, 0, true)
		chunkLevelMgr.evalBGate(time.Now(), 0.5, 0)
		if chunkLevelMgr.bGateOpen() {
			t.Fatal("门禁应关闭以停留在意图等待阶段")
		}
		r := env.request()
		eff := env.eff(r)
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() {
			defer close(done)
			env.s.prefetchOneBlob(ctx, r, env.name, digest, eff, env.disk)
		}()
		var oldTok uint64
		deadline := time.Now().Add(3 * time.Second)
		for {
			chunkLevelMgr.mu.Lock()
			if it := chunkLevelMgr.bIntents[env.key]; it != nil {
				oldTok = it.token
			}
			chunkLevelMgr.mu.Unlock()
			if oldTok != 0 {
				break
			}
			if time.Now().After(deadline) {
				cancel()
				<-done
				t.Fatal("等待 prefetchOneBlob 登记意图超时")
			}
			time.Sleep(2 * time.Millisecond)
		}
		newTok := chunkLevelMgr.recordBIntentStart(env.key, time.Minute, func() {})
		if newTok == oldTok {
			cancel()
			<-done
			t.Fatalf("刷新意图应产生新 token: %d", newTok)
		}
		cancel()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Fatal("取消后 prefetchOneBlob 未返回")
		}
		if !chunkLevelMgr.bIntentPending(env.key) {
			t.Fatal("prefetchOneBlob 退出只应清理自身 token，不得删除新意图")
		}
		chunkLevelMgr.clearBIntent(env.key, newTok)
		if chunkLevelMgr.bIntentPending(env.key) {
			t.Fatal("按新 token 应可清理新意图")
		}
	})
}

// TestABPromotedADoesNotConsumeFirstFastClaim（问题 8）：B 搭车提升/预取预占提升的 A
// 不消耗「首个真正客户端 A」首片快速路径资格；提升后第一个真实客户端 A 仍启用
// firstShardFast/firstGateActive（first_a=true）。
func TestABPromotedADoesNotConsumeFirstFastClaim(t *testing.T) {
	// 管理器级：提升 A 用 registerARunNoFirst 不消费资格，第一个真实 A 仍 isFirst=true。
	m := newLevelManager()
	if id0, _ := m.claimOwner("k", levelB, 10); !id0 {
		t.Fatal("B claim 失败")
	}
	m.promoteToA("k")
	promotedID := m.registerARunNoFirst("k", 4)
	realID, isFirst := m.registerARun("real-client", 4)
	if !isFirst {
		t.Fatal("提升 A 后第一个真正客户端 A 仍应拿到 isFirst=true（首片快速路径资格）")
	}
	m.removeARun(promotedID)
	m.removeARun(realID)
	m.releaseOwner("k", 10)

	// 真实数据面：已有提升的 activeA（不消费资格）时，第一个客户端 A run 启用快速路径+闸门。
	abTestReset(t)
	const total = 4 << 20
	data := blobPattern(total)
	u := &abRangeServer{data: data}
	srv := u.start(t)
	eff := abTestEff(func(o *config.Options) {
		o.ChunkedDownloadVerifyEnabled = false
		o.ChunkedDownloadTailRaceEnabled = false
		o.ChunkedDownloadRaceStrategyAEnabled = false
		o.ChunkedDownloadASlowResliceEnabled = false
		o.ChunkedDownloadFirstShardFastpath = true
		o.ChunkedDownloadFirstRaceGateBytes = 256 << 10
		o.ChunkedDownloadFirstRaceGateTimeout = 2 * time.Second
		o.ChunkedDownloadConcurrency = 2
		o.ChunkedDownloadMaxConcurrency = 2
		o.ChunkedDownloadPerSource = 2
		o.ChunkedDownloadFastPerSource = 2
	})
	chunkLevelMgr.setGateConfig(0.5, 0)
	if ok, _ := chunkLevelMgr.claimOwner("simulated-b-promoted", levelB, 999); !ok {
		t.Fatal("模拟 B owner 失败")
	}
	chunkLevelMgr.promoteToA("simulated-b-promoted")
	promotedAID := chunkLevelMgr.registerARunNoFirst("simulated-b-promoted", 4)
	defer func() {
		chunkLevelMgr.removeARun(promotedAID)
		chunkLevelMgr.releaseOwner("simulated-b-promoted", 999)
	}()
	run, _, logBuf := abTestRunWithServers(t, total, eff, srv)
	var got bytes.Buffer
	if err := run.merge(func(p []byte) {
		got.Write(p)
	}, func() bool { return false }, func(time.Time, int) {}); err != nil {
		t.Fatalf("客户端 A 下载失败: %v\n%s", err, logBuf.String())
	}
	if !bytes.Equal(got.Bytes(), data) {
		t.Fatalf("客户端 A 内容不一致: got=%d want=%d", got.Len(), len(data))
	}
	run.mu.Lock()
	firstShardFast := run.ab.firstShardFast
	firstGateActive := run.ab.firstGateActive
	run.mu.Unlock()
	if !firstShardFast || !firstGateActive {
		t.Fatalf("提升 A 不得消耗资格：第一个真实客户端 A 应启用首片快速路径+闸门 fast=%v gate=%v\n%s",
			firstShardFast, firstGateActive, logBuf.String())
	}
	if !strings.Contains(logBuf.String(), "first_a=true") || !strings.Contains(logBuf.String(), "first_shard_fast=true") {
		t.Fatalf("客户端 A 日志应标 first_a=true/first_shard_fast=true\n%s", logBuf.String())
	}
	if q := ChunkQuotaSnapshot(); q.used != 0 {
		t.Fatalf("完成后账本应归零: %+v", q)
	}
}
