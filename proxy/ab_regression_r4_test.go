// ab_regression_r4_test.go —— 第三轮公网长超时测速回归（r3 卡死 / 多路误再分片 / 慢备源准入）：
//   - 再分片跨 R0 旧任务块头裁剪：新网格首块竞速放大（非对齐 R0）+ verify 开启 + 真实下载
//     合并逐字节一致、无「块缓冲长度不符」循环、不卡死、无票泄漏；
//   - A 卡顿触发门禁：游标缓冲/已完成/分片就绪不得触发；多路正常下载（每片约 1/8 平均）
//     默认公平份额不误触发；显式 normalize=false 仍按字面 60% 工作；
//   - 源池准入：胜者实测吞吐参与比例参考（快胜者+慢备源降层/不派片/不竞速/不降路）；
//     全部源都慢且相近时保留多源并发；单可用源容量允许到 max-concurrency（8 路）。

package proxy

import (
	"bytes"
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

// abWriteThrottledRange 按 64KB 分块写出 Range 响应体，每块后按 delay 等待（<=0 不等待）。
func abWriteThrottledRange(w http.ResponseWriter, r *http.Request, data []byte, start, end int64, delay func() time.Duration) {
	if start < 0 || end < start || end >= int64(len(data)) {
		http.Error(w, "bad range", http.StatusRequestedRangeNotSatisfiable)
		return
	}
	body := data[start : end+1]
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(http.StatusPartialContent)
	fl, _ := w.(http.Flusher)
	for off := 0; off < len(body); off += 64 << 10 {
		if r.Context().Err() != nil {
			return
		}
		n := 64 << 10
		if n > len(body)-off {
			n = len(body) - off
		}
		if _, err := w.Write(body[off : off+n]); err != nil {
			return
		}
		if fl != nil {
			fl.Flush()
		}
		if delay != nil {
			if d := delay(); d > 0 {
				select {
				case <-r.Context().Done():
					return
				case <-time.After(d):
				}
			}
		}
	}
}

// waitChunkQuotaZero 等待在飞账本归零（merge 返回后残余 lane 协程可能尚在收尾，最多等 timeout；
// 仍非零则判票泄漏并由调用方检查快照）。
func waitChunkQuotaZero(t *testing.T, timeout time.Duration) quotaSnapshot {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		q := ChunkQuotaSnapshot()
		if q.used == 0 && q.usedA == 0 && q.usedB == 0 {
			return q
		}
		if !time.Now().Before(deadline) {
			return q
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// newABOfflineRunTotal 构造一个 AB 新引擎运行态（不启动 lane/网络），可指定路数与自适应。
func newABOfflineRunTotal(t *testing.T, total int64, eff config.Options, urls []string,
	laneCount, maxLanes int, adaptive bool) (*chunkDownloadRun, *bytes.Buffer) {
	t.Helper()
	var logBuf bytes.Buffer
	s := newSlowTestServer(t, &logBuf)
	cands := make([]candidate, 0, len(urls))
	for _, u := range urls {
		cands = append(cands, candidate{url: u})
	}
	req := httptest.NewRequest(http.MethodGet, "http://example.com/x", nil)
	run := newChunkDownloadRun(s, req, cands[0], cands, eff, dockerLogInfo{},
		dockerLogSourceClient, "x", nil, 0, total-1, total, laneCount, maxLanes, adaptive)
	if run.ab == nil {
		t.Fatal("应启用 AB 新引擎")
	}
	return run, &logBuf
}

// abNewRunWithServersLanes 同 abTestRunWithServers，可指定初始/最大路数与自适应开关。
func abNewRunWithServersLanes(t *testing.T, dataLen int, eff config.Options, laneCount, maxLanes int,
	adaptive bool, servers ...*httptest.Server) (*chunkDownloadRun, *bytes.Buffer) {
	t.Helper()
	items := make([]config.URLRedirectItem, 0, len(servers))
	for _, srv := range servers {
		items = append(items, config.URLRedirectItem{Template: srv.URL + "/$1"})
	}
	eff.URLRedirect = items
	req := httptest.NewRequest(http.MethodGet, "http://"+slowHost+"/"+slowPath, nil)
	candidates := ExpandCandidates(eff.URLRedirect, NewRequestVars(req, slowPath), eff)
	var logBuf bytes.Buffer
	s := newSlowTestServer(t, &logBuf)
	run := newChunkDownloadRun(s, req, candidates[0], candidates, eff, dockerLogInfo{},
		dockerLogSourceClient, slowPath, nil, 0, int64(dataLen-1), int64(dataLen),
		laneCount, maxLanes, adaptive)
	if run.ab == nil {
		t.Fatal("应启用多源分片 AB 新引擎")
	}
	return run, &logBuf
}

// TestABResliceCrossR0VerifyRealDownload（r3 回归）：再分片后旧任务跨 R0 的块头被裁剪交付
// （不越过新网格起点 R0），新网格首块被竞速放大（非对齐 R0）、work-stealing 后台校验开启、
// 真实下载合并：逐字节一致、无「块缓冲长度不符」循环、不卡死、无票泄漏。
func TestABResliceCrossR0VerifyRealDownload(t *testing.T) {
	abTestReset(t)
	const total = 12 << 20
	const shardSize = 3 << 20
	const blockSize = 100 << 10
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
		o.ChunkedDownloadRaceStrategyAEnabled = true
		o.ChunkedDownloadRaceSources = 2
		o.ChunkedDownloadRaceStrategyARatio = 0.05
		o.ChunkedDownloadASlowResliceEnabled = false // 手工触发，精确命中 r3 场景
		o.ChunkedDownloadShardSize = shardSize
		o.ChunkedDownloadFirstShardSize = shardSize
		o.ChunkedDownloadBlockSize = blockSize
		o.ChunkedDownloadConcurrency = 4
		o.ChunkedDownloadMaxConcurrency = 4
		o.ChunkedDownloadPerSource = 2
		o.ChunkedDownloadFastPerSource = 4
	})
	run, logBuf := abNewRunWithServersLanes(t, total, eff, 4, 4, false, s1, s2)
	wantFirst := shardRaceThreshold(shardSize, 0.05)
	if got := run.tasks[0].length(); got != wantFirst {
		t.Fatalf("竞速开启时首块应被放大到 5%% 门槛 %d，得到 %d", wantFirst, got)
	}

	// 选一个旧任务起点作为游标 c：按 5s 预估对齐出的 R0 落在某个旧任务内部（非边界）、
	// 且 R0 距该任务起点 < 64KB（一次读块即可跨过 R0），同时 R0 在新网格首分片内。
	run.mu.Lock()
	sh0 := run.ab.shards[0]
	oldTasks := append([]*chunkTask(nil), run.tasks...)
	var (
		cur      int64 = -1
		curIdx         = -1
		oldCross *chunkTask
		dec      resliceDecision
	)
	for i, tk := range oldTasks {
		if tk == nil || tk.resliceGen != 0 || tk.shardIndex != 0 || tk.start <= 0 {
			continue
		}
		c := tk.start
		d, ok := computeResliceDecision(c, run.planStart, run.planEnd,
			sh0.start, sh0.end, blockSize, shardSize, 120<<10, 1<<20, 1, time.Second, 0)
		if !ok || d.R0 <= c || d.R0 > sh0.end {
			continue
		}
		var cross *chunkTask
		for _, x := range oldTasks {
			if x != nil && x.resliceGen == 0 && !x.abandoned && x.start < d.R0 && x.end >= d.R0 {
				cross = x
				break
			}
		}
		if cross == nil || d.R0 == cross.start || d.R0-cross.start >= chunkReadBufSize {
			continue
		}
		cur, curIdx, oldCross, dec = c, i, cross, d
		break
	}
	if cur < 0 || oldCross == nil {
		run.mu.Unlock()
		t.Fatal("未找到满足「R0 非块对齐且落入旧任务内部（距起点<64KB）」的再分片点")
	}
	if !run.applyResliceLocked(dec, 0, sh0, time.Now(), 120<<10, 1<<20, 1, 600<<10) {
		run.mu.Unlock()
		t.Fatal("applyResliceLocked 应成功")
	}
	if oldCross.abandoned || oldCross.start >= dec.R0 || oldCross.end < dec.R0 {
		run.mu.Unlock()
		t.Fatalf("跨 R0 旧任务应保留且跨过 R0: [%d-%d] R0=%d abandoned=%v",
			oldCross.start, oldCross.end, dec.R0, oldCross.abandoned)
	}
	// 预置旧跨 R0 任务为已校验完成的缓冲：按真实读块 64KB 切分，首块头（64KB）跨过 R0
	// （R0-oldCross.start < 64KB），复现 r3 的「旧任务 read chunk 跨 R0」交付场景。
	rest := append([]byte(nil), data[oldCross.start:oldCross.end+1]...)
	firstN := len(rest)
	if firstN > chunkReadBufSize {
		firstN = chunkReadBufSize
	}
	oldCross.buf = [][]byte{rest[:firstN]}
	if firstN < len(rest) {
		oldCross.buf = append(oldCross.buf, rest[firstN:])
	}
	oldCross.bufBytes = len(rest)
	oldCross.received = oldCross.length()
	oldCross.state = chunkTaskDone
	oldCross.verified = true
	// 游标之前任务标记已消费跳过，游标从 cur（旧任务起点）进入真实下载合并。
	for i := 0; i < curIdx; i++ {
		tk := run.tasks[i]
		if tk == nil {
			continue
		}
		tk.abandoned = true
		tk.state = chunkTaskDone
		tk.verified = true
		tk.buf = nil
		tk.bufBytes = 0
		tk.received = 0
	}
	run.next = cur
	run.assign = curIdx
	// 新网格首块（R0 起）应被竞速放大为非块对齐长度
	var newFirst *chunkTask
	for _, tk := range run.tasks {
		if tk != nil && tk.resliceGen > 0 && tk.start == dec.R0 {
			newFirst = tk
			break
		}
	}
	if newFirst == nil || newFirst.length() != wantFirst {
		run.mu.Unlock()
		t.Fatalf("新网格首块应存在且被竞速放大为 %d，得到 %+v", wantFirst, newFirst)
	}
	run.mu.Unlock()

	var outMu sync.Mutex
	var got bytes.Buffer
	// 游标从 cur 开始（模拟更早字节已交付），输出应为 data[cur:]；拼上前缀后整文件比对。
	got.Write(data[:cur])
	done := make(chan error, 1)
	go func() {
		done <- run.merge(func(p []byte) {
			outMu.Lock()
			got.Write(p)
			outMu.Unlock()
		}, func() bool { return false }, func(time.Time, int) {})
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("跨 R0 verify 再分片真实下载失败: %v\n%s", err, logBuf.String())
		}
	case <-time.After(30 * time.Second):
		run.abortAll("test timeout")
		select {
		case <-done:
		case <-time.After(2 * time.Second):
		}
		run.mu.Lock()
		next, active, resliceCount := run.next, run.active, run.ab.resliceCount
		run.mu.Unlock()
		t.Fatalf("跨 R0 verify 再分片下载超时 next=%d active=%d reslice=%d\n%s",
			next, active, resliceCount, logBuf.String())
	}
	outMu.Lock()
	body := append([]byte(nil), got.Bytes()...)
	outMu.Unlock()
	if len(body) != len(data) || !bytes.Equal(body, data) {
		t.Fatalf("跨 R0 再分片输出不一致: got=%d want=%d", len(body), len(data))
	}
	logs := logBuf.String()
	if strings.Contains(logs, "块缓冲长度不符") {
		t.Fatalf("不得出现「块缓冲长度不符」循环\n%s", logs)
	}
	if strings.Contains(logs, "分片计划未覆盖偏移") {
		t.Fatalf("不得出现区间空洞错误\n%s", logs)
	}
	if !strings.Contains(logs, "触发再分片") {
		t.Fatalf("日志应记录触发再分片\n%s", logs)
	}
	run.mu.Lock()
	resliceCount := run.ab.resliceCount
	dropped := run.ab.droppedBytes
	oldCrossAbandoned := oldCross.abandoned
	bufUsed, active := run.wsBufUsed, run.active
	run.mu.Unlock()
	if resliceCount != 1 || dropped <= 0 {
		t.Fatalf("再分片状态异常: count=%d dropped=%d", resliceCount, dropped)
	}
	if !oldCrossAbandoned {
		t.Fatal("游标越过 R0 后跨 R0 旧任务应作废")
	}
	if bufUsed != 0 || active != 0 {
		t.Fatalf("完成后 WS 缓冲槽/活跃 lane 应归零: bufUsed=%d active=%d", bufUsed, active)
	}
	if q := waitChunkQuotaZero(t, 2*time.Second); q.used != 0 || q.usedA != 0 || q.usedB != 0 {
		t.Fatalf("完成后账本应归零: %+v", q)
	}
}

// TestABResliceTriggerGating A 卡顿再分片触发门禁：
//   - 游标 driver 已有缓冲字节 / 已完成 / 已校验/校验中 / 分片全部块已有数据 → 不触发；
//   - 游标确实空等上游（无缓冲、未就绪）且 v_shard==0（窗口零增长）→ 允许触发；
//   - 客户端停滞（stalledWindows>=2）→ 不触发。
func TestABResliceTriggerGating(t *testing.T) {
	abTestReset(t)
	mkRun := func(t *testing.T) (*chunkDownloadRun, *chunkShard) {
		t.Helper()
		eff := abTestEff(nil)
		run, _ := newABOfflineRunTotal(t, 12<<20, eff, []string{"http://example/1"}, 2, 2, false)
		run.mu.Lock()
		run.ab.level = levelA
		run.ab.resliceEnabled = true
		run.next = 512 << 10
		run.active = 2
		run.desired = 2
		run.ab.resliceCount = 0
		run.mu.Unlock()
		return run, run.ab.shards[0]
	}
	// prime 推进一个采样窗口并调用 resliceTick：返回是否触发再分片。
	prime := func(run *chunkDownloadRun, sh *chunkShard, nextDelta, shardDelta int64,
		stalled int, mutate func(driver *chunkTask)) bool {
		run.mu.Lock()
		t0 := time.Unix(8000, 0)
		run.ab.sampler.windowStart = t0
		run.ab.sampler.samples = 3
		run.ab.sampler.avgBps = 4 << 20
		run.ab.sampler.recent = []float64{4 << 20, 4 << 20, 4 << 20}
		run.ab.sampler.stalledWindows = stalled
		run.ab.sampler.lastClient = run.next
		run.ab.sampler.lastShardRecv = sh.received
		run.next += nextDelta
		sh.received += shardDelta
		driver := run.taskAtLocked(run.next)
		if driver != nil {
			driver.state = chunkTaskRunning
			driver.owned = true
		}
		if mutate != nil {
			mutate(driver)
		}
		run.mu.Unlock()
		return run.resliceTick(t0.Add(time.Second))
	}

	t.Run("基线_空等慢片触发", func(t *testing.T) {
		abTestReset(t)
		run, sh := mkRun(t)
		if !prime(run, sh, 1<<20, 100<<10, 0, nil) {
			t.Fatal("游标空等慢分片（片速远低于公平份额）应触发再分片")
		}
		run.mu.Lock()
		ok := run.ab.resliceCount == 1 && sh.resliced
		run.mu.Unlock()
		if !ok {
			t.Fatal("应执行一次再分片并标记原片 resliced")
		}
		run.mu.Lock()
		run.aborted = true
		run.mu.Unlock()
	})

	t.Run("driver已缓冲不触发", func(t *testing.T) {
		abTestReset(t)
		run, sh := mkRun(t)
		if prime(run, sh, 1<<20, 0, 0, func(d *chunkTask) {
			if d != nil {
				d.buf = [][]byte{make([]byte, 1024)}
				d.bufBytes = 1024
			}
		}) {
			t.Fatal("driver 任务已有缓冲字节（客户端在消费缓冲）不得触发再分片")
		}
		run.mu.Lock()
		count := run.ab.resliceCount
		run.mu.Unlock()
		if count != 0 {
			t.Fatalf("不应追加新网格: count=%d", count)
		}
	})

	t.Run("driver已完成或已校验不触发", func(t *testing.T) {
		for _, mode := range []string{"done", "verified", "verifying"} {
			t.Run(mode, func(t *testing.T) {
				abTestReset(t)
				run, sh := mkRun(t)
				if prime(run, sh, 1<<20, 0, 0, func(d *chunkTask) {
					if d == nil {
						return
					}
					switch mode {
					case "done":
						d.state = chunkTaskDone
					case "verified":
						d.verified = true
					case "verifying":
						d.state = chunkTaskVerifying
						d.verifying = true
					}
				}) {
					t.Fatalf("driver 状态 %s（数据已就绪）不得触发再分片", mode)
				}
			})
		}
	})

	t.Run("分片全部块已有数据不触发", func(t *testing.T) {
		abTestReset(t)
		run, sh := mkRun(t)
		if prime(run, sh, 1<<20, 0, 0, func(d *chunkTask) {
			// prime 已在 run.mu 下调用 mutate，这里直接改分片块状态（不可重复加锁）
			for _, b := range sh.blocks {
				if b != nil && !b.abandoned {
					b.received = b.length()
				}
			}
		}) {
			t.Fatal("分片全部块已有数据（整片就绪）不得触发再分片")
		}
	})

	t.Run("v_shard为0且游标确实空等可触发", func(t *testing.T) {
		abTestReset(t)
		run, sh := mkRun(t)
		if !prime(run, sh, 1<<20, 0, 0, nil) {
			t.Fatal("游标确实空等上游且 v_shard==0（非客户端停滞）时允许触发再分片")
		}
	})

	t.Run("客户端停滞不触发", func(t *testing.T) {
		abTestReset(t)
		run, sh := mkRun(t)
		if prime(run, sh, 0, 0, 1, nil) {
			t.Fatal("客户端停滞（stalledWindows>=2）不得触发再分片")
		}
	})
}

// TestABResliceNoFalseTriggerMultiLaneNormal（r1 回归）：8 lanes 正常下载、每片约总平均的
// 1/8 时，默认公平份额（v_k < 0.60×v_avg/lanes）不误触发 reslice、不追加新网格；
// 显式 normalize=false 仍按字面 60% 判定（同条件下触发）。
func TestABResliceNoFalseTriggerMultiLaneNormal(t *testing.T) {
	abTestReset(t)
	mk := func(t *testing.T, normalize bool) (*chunkDownloadRun, *chunkShard) {
		t.Helper()
		eff := abTestEff(func(o *config.Options) {
			o.ChunkedDownloadASlowShareNormalize = normalize
			o.ChunkedDownloadShardSize = 30 << 20
			o.ChunkedDownloadFirstShardSize = 30 << 20
			o.ChunkedDownloadConcurrency = 8
			o.ChunkedDownloadMaxConcurrency = 8
		})
		run, _ := newABOfflineRunTotal(t, 60<<20, eff, []string{"http://example/1"}, 8, 8, false)
		run.mu.Lock()
		run.ab.level = levelA
		run.ab.resliceEnabled = true
		run.next = 512 << 10
		run.active = 8
		run.desired = 8
		sh := run.ab.shards[0]
		sh.received = 512 << 10
		run.mu.Unlock()
		return run, sh
	}

	t.Run("默认公平份额_8路正常不触发", func(t *testing.T) {
		abTestReset(t)
		run, sh := mk(t, true)
		run.mu.Lock()
		tasksBefore := len(run.tasks)
		run.mu.Unlock()
		t0 := time.Unix(9000, 0)
		for i := 1; i <= 4; i++ {
			run.mu.Lock()
			run.ab.sampler.windowStart = t0.Add(time.Duration(i-1) * time.Second)
			run.ab.sampler.samples = 3
			run.ab.sampler.avgBps = 1 << 20
			run.ab.sampler.recent = []float64{1 << 20, 1 << 20, 1 << 20}
			run.ab.sampler.stalledWindows = 0
			run.ab.sampler.lastClient = run.next
			run.ab.sampler.lastShardRecv = sh.received
			run.next += 1 << 20
			sh.received += 125 << 10 // 每片约总平均 1/8（125KB/s vs 1MB/s）
			if d := run.taskAtLocked(run.next); d != nil {
				d.state = chunkTaskRunning
				d.owned = true
			}
			run.mu.Unlock()
			if run.resliceTick(t0.Add(time.Duration(i) * time.Second)) {
				t.Fatalf("第 %d 窗口：8 路正常下载每片约 1/8 平均不应触发再分片", i)
			}
		}
		run.mu.Lock()
		resliceCount, tasksAfter := run.ab.resliceCount, len(run.tasks)
		resliced := sh.resliced
		run.mu.Unlock()
		if resliceCount != 0 || tasksAfter != tasksBefore || resliced {
			t.Fatalf("多路正常下载不得再分片/追加新网格: count=%d tasks=%d->%d resliced=%v",
				resliceCount, tasksBefore, tasksAfter, resliced)
		}
	})

	t.Run("显式false仍按字面60%触发", func(t *testing.T) {
		abTestReset(t)
		run, sh := mk(t, false)
		t0 := time.Unix(9500, 0)
		run.mu.Lock()
		run.ab.sampler.windowStart = t0
		run.ab.sampler.samples = 3
		run.ab.sampler.avgBps = 1 << 20
		run.ab.sampler.recent = []float64{1 << 20, 1 << 20, 1 << 20}
		run.ab.sampler.stalledWindows = 0
		run.ab.sampler.lastClient = run.next
		run.ab.sampler.lastShardRecv = sh.received
		run.next += 1 << 20
		sh.received += 125 << 10
		if d := run.taskAtLocked(run.next); d != nil {
			d.state = chunkTaskRunning
			d.owned = true
		}
		run.mu.Unlock()
		if !run.resliceTick(t0.Add(time.Second)) {
			t.Fatal("显式 normalize=false 时 125KB/s < 0.60×1MB/s 应按字面口径触发再分片")
		}
	})
}

// TestABProbeTierClassifyWinnerVsBackup 源池准入纯函数判定：
//   - 快胜者（17MB/s）+ 慢备源（42KB/s）→ 备源 slow（参考胜者速度，不再因非胜者 fastest
//     <100KB/s 跳过过滤）；
//   - 多源相近慢源（都约 50KB/s）→ 参考 <100KB/s 跳过比例门槛，保留多源并发；
//   - 中等比例边界（参考 1MB/s，阈值 512KB/s）：恰好等于阈值保留 fast，低 1KB 进 slow。
func TestABProbeTierClassifyWinnerVsBackup(t *testing.T) {
	const kb = float64(1 << 10)
	const mb = float64(1 << 20)
	type tc struct {
		name      string
		winnerBps float64
		bps       []float64
		limit     int
		wantFast  []bool
		wantRef   float64
		wantThr   float64
		wantApply bool
	}
	cases := []tc{
		{
			name: "快胜者慢备源剔除", winnerBps: 17 * mb, bps: []float64{42 * kb},
			limit: 3, wantFast: []bool{false}, wantRef: 17 * mb, wantThr: 8.5 * mb, wantApply: true,
		},
		{
			name: "多源相近慢源保留", winnerBps: 50 * kb, bps: []float64{52 * kb, 48 * kb},
			limit: 3, wantFast: []bool{true, true}, wantRef: 52 * kb, wantThr: 0, wantApply: false,
		},
		{
			name: "中等比例边界_等于阈值保留", winnerBps: 1 * mb, bps: []float64{900 * kb, 512 * kb, 511 * kb},
			limit: 3, wantFast: []bool{true, true, false}, wantRef: 1 * mb, wantThr: 512 * kb, wantApply: true,
		},
		{
			name: "中等比例边界_topN", winnerBps: 1 * mb, bps: []float64{900 * kb, 800 * kb, 700 * kb},
			limit: 2, wantFast: []bool{true, true, false}, wantRef: 1 * mb, wantThr: 512 * kb, wantApply: true,
		},
		{
			name: "备源快于胜者时以可用最佳吞吐为参考", winnerBps: 500 * kb, bps: []float64{2 * mb, 1 * mb, 999 * kb},
			limit: 3, wantFast: []bool{true, true, false}, wantRef: 2 * mb, wantThr: 1 * mb, wantApply: true,
		},
		{
			name: "快胜者旁低速备源即使低于100KB也按比例降层", winnerBps: 17 * mb, bps: []float64{42 * kb},
			limit: 3, wantFast: []bool{false}, wantRef: 17 * mb, wantThr: 8.5 * mb, wantApply: true,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			fast, thr, applied, ref := classifyProbeSourceTiers(c.bps, c.winnerBps, c.limit,
				chunkSourceProbeMinRatio, chunkSourceProbeFastestMinBps)
			if ref != c.wantRef || thr != c.wantThr || applied != c.wantApply {
				t.Fatalf("判定元组不符: ref=%v want=%v thr=%v want=%v applied=%v want=%v",
					ref, c.wantRef, thr, c.wantThr, applied, c.wantApply)
			}
			if len(fast) != len(c.wantFast) {
				t.Fatalf("fast 长度=%d want=%d", len(fast), len(c.wantFast))
			}
			for i := range fast {
				if fast[i] != c.wantFast[i] {
					t.Fatalf("第 %d 个备源 fast=%v want=%v（bps=%v）", i, fast[i], c.wantFast[i], c.bps[i])
				}
			}
		})
	}
}

// TestABSlowBackupNotDispatchedOrRaced 慢备源准入（单测）：
// 胜者 17MB/s 配 42KB/s 备源 → 备源降 slow（不参与常规派片/竞速/慢层准入），窗口失败 0、
// 路数不降；单快源容量允许到 max-concurrency（8 路）且 8 路都派给胜者。
func TestABSlowBackupNotDispatchedOrRaced(t *testing.T) {
	abTestReset(t)
	eff := abTestEff(func(o *config.Options) {
		o.ChunkedDownloadConcurrency = 8
		o.ChunkedDownloadMaxConcurrency = 8
		o.ChunkedDownloadFastPerSource = 4
		o.ChunkedDownloadPerSource = 1
	})
	urls := []string{"https://winner.example/x", "https://slow.example/x"}
	run, logBuf := newABOfflineRunTotal(t, 24<<20, eff, urls, 8, 8, true)
	run.mu.Lock()
	var win, slow *chunkSource
	for _, s := range run.sources {
		if s.isWinner {
			win = s
		} else {
			slow = s
		}
	}
	win.probed = true
	win.probeBps = 17 << 20
	slow.probed = true
	slow.probeBps = 42 << 10
	run.mu.Unlock()
	if win == nil || slow == nil {
		t.Fatal("测试准备失败：源池缺少胜者/备源")
	}
	run.finalizeProbeSelection()
	run.mu.Lock()
	slowTier, slowRemoved := slow.tier, slow.removed
	fastUsable, slowUsable := run.pool.fastUsableLocked(), run.pool.slowUsableLocked()
	capacity, desired := run.pool.capacityLocked(), run.desired
	backups := run.pickABRaceBackupsLocked(win, 2)
	singleBackup := run.pickRaceBackupLocked(win)
	slowAdmit, _ := run.slowAdmitLocked(run.tasks[1])
	slowPick := run.pool.pickSlowLocked(time.Now())
	// 8 路都应派给胜者；第 9 次应无源（单源上限 = max-concurrency = 8）
	pickedWinner := 0
	for i := 0; i < 8; i++ {
		s := run.pool.pickLocked()
		if s != win {
			run.mu.Unlock()
			t.Fatalf("第 %d 次选源应选胜者，得到 %v", i+1, s)
		}
		win.active++
		pickedWinner++
	}
	extra := run.pool.pickLocked()
	win.active = 0
	// 绑定到慢备源的未完成片必须可被识别为已剔除（立即交还队列），不计窗口失败
	task := run.tasks[1]
	task.source = slow
	task.state = chunkTaskRunning
	task.received = 100
	pruned := run.taskSourcePrunedLocked(task)
	run.requeueTaskLocked(task)
	requeuedPending := task.state == chunkTaskPending && task.source == nil && task.received == 100
	windowFailures := run.windowFailures
	finalDesired := run.desired
	run.mu.Unlock()

	if slowTier != chunkSourceTierSlow || slowRemoved {
		t.Fatalf("慢备源应降为 slow 层（非 removed），得到 tier=%v removed=%v", slowTier, slowRemoved)
	}
	if fastUsable != 1 || slowUsable != 1 {
		t.Fatalf("分层应 fast=1 slow=1，得到 fast=%d slow=%d", fastUsable, slowUsable)
	}
	if capacity != 8 || desired != 8 || finalDesired != 8 {
		t.Fatalf("单快源容量/路数应为 8（max-concurrency，不再被 fastPerSource=4 卡住）: capacity=%d desired=%d final=%d",
			capacity, desired, finalDesired)
	}
	if len(backups) != 0 || singleBackup != nil {
		t.Fatalf("慢备源不得成为竞速备源: backups=%d single=%v", len(backups), singleBackup)
	}
	if slowAdmit || slowPick != nil {
		t.Fatalf("慢层默认关闭时慢备源不得准入: admit=%v pick=%v", slowAdmit, slowPick)
	}
	if pickedWinner != 8 || extra != nil {
		t.Fatalf("单快源应可派满 8 路且第 9 路无源: picked=%d extra=%v", pickedWinner, extra)
	}
	if !pruned || !requeuedPending {
		t.Fatalf("绑定慢备源的未完成片应交还队列（保留 received）: pruned=%v pending=%v", pruned, requeuedPending)
	}
	if windowFailures != 0 {
		t.Fatalf("慢备源降层/收回不得计入窗口失败，得到 %d", windowFailures)
	}
	log := logBuf.String()
	if !strings.Contains(log, "多源分片源池按实测吞吐收敛（快/慢分层）") ||
		!strings.Contains(log, "selected=0") || !strings.Contains(log, "slow_sources=1") {
		t.Errorf("收敛日志应显示慢备源降层（selected=0 slow_sources=1）:\n%s", log)
	}
	run.mu.Lock()
	run.aborted = true
	run.mu.Unlock()
}

// TestABSlowBackupExcludedDataPlane 慢备源真实数据面：胜者快、备源实测慢（64KB 探测被拖慢
// 到 <100KB/s）→ 备源降 slow；整个下载只对备源发过探测请求（无分片/竞速请求）、内容逐字节
// 一致、窗口失败 0、路数保持 max-concurrency（8 路）。
func TestABSlowBackupExcludedDataPlane(t *testing.T) {
	abTestReset(t)
	const total = 24 << 20
	data := blobPattern(total)
	var (
		winnerActive atomic.Int64
		winnerMax    atomic.Int64
		backupProbes atomic.Int64
		backupTasks  atomic.Int64
	)
	winnerU := &abRangeServer{data: data}
	winnerU.fn = func(w http.ResponseWriter, r *http.Request, start, end int64) bool {
		cur := winnerActive.Add(1)
		defer winnerActive.Add(-1)
		for {
			old := winnerMax.Load()
			if cur <= old || winnerMax.CompareAndSwap(old, cur) {
				break
			}
		}
		abWriteThrottledRange(w, r, data, start, end, func() time.Duration {
			return 20 * time.Millisecond
		})
		return true
	}
	backupU := &abRangeServer{data: data}
	backupU.fn = func(w http.ResponseWriter, r *http.Request, start, end int64) bool {
		rng := r.Header.Get("Range")
		if end-start+1 == chunkSourceProbeBytes && strings.HasPrefix(rng, "bytes=0-") {
			backupProbes.Add(1)
		} else {
			backupTasks.Add(1)
		}
		select {
		case <-r.Context().Done():
			return true
		case <-time.After(700 * time.Millisecond):
		}
		abWriteThrottledRange(w, r, data, start, end, nil)
		return true
	}
	s1 := winnerU.start(t)
	s2 := backupU.start(t)
	eff := abTestEff(func(o *config.Options) {
		o.ChunkedDownloadVerifyEnabled = false
		o.ChunkedDownloadTailRaceEnabled = false
		// 竞速备源排除由单测（TestABSlowBackupNotDispatchedOrRaced）锁定；本数据面用例
		// 关闭首块竞速，避免预探测结论落定前的首块竞速请求干扰「慢备源不被分片」断言。
		o.ChunkedDownloadRaceStrategyAEnabled = false
		o.ChunkedDownloadRaceSources = 2
		o.ChunkedDownloadASlowResliceEnabled = false
		o.ChunkedDownloadShardSize = 3 << 20
		o.ChunkedDownloadFirstShardSize = 3 << 20
		o.ChunkedDownloadBlockSize = 512 << 10
		o.ChunkedDownloadConcurrency = 8
		o.ChunkedDownloadMaxConcurrency = 8
		o.ChunkedDownloadPerSource = 1
		o.ChunkedDownloadFastPerSource = 4
	})
	run, logBuf := abNewRunWithServersLanes(t, total, eff, 8, 8, true, s1, s2)
	var outMu sync.Mutex
	var got bytes.Buffer
	done := make(chan error, 1)
	go func() {
		done <- run.merge(func(p []byte) {
			outMu.Lock()
			got.Write(p)
			outMu.Unlock()
		}, func() bool { return false }, func(time.Time, int) {})
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("慢备源排除后下载失败: %v\n%s", err, logBuf.String())
		}
	case <-time.After(20 * time.Second):
		run.abortAll("test timeout")
		select {
		case <-done:
		case <-time.After(2 * time.Second):
		}
		t.Fatalf("慢备源排除后下载超时\n%s", logBuf.String())
	}
	outMu.Lock()
	body := append([]byte(nil), got.Bytes()...)
	outMu.Unlock()
	if len(body) != len(data) || !bytes.Equal(body, data) {
		t.Fatalf("输出内容不一致: got=%d want=%d", len(body), len(data))
	}
	if n := backupTasks.Load(); n != 0 {
		t.Fatalf("慢备源不得被分派分片或参与竞速（收到 %d 个非探测请求）\n%s", n, logBuf.String())
	}
	if n := backupProbes.Load(); n < 1 {
		t.Fatalf("慢备源应只收到预探测请求（实际 %d）\n%s", n, logBuf.String())
	}
	run.mu.Lock()
	var slowSrc *chunkSource
	fastUsable := run.pool.fastUsableLocked()
	for _, s := range run.pool.sources {
		if s != nil && !s.isWinner {
			slowSrc = s
		}
	}
	slowTier := chunkSourceTier(-1)
	if slowSrc != nil {
		slowTier = slowSrc.tier
	}
	capacity, desired, windowFailures := run.pool.capacityLocked(), run.desired, run.windowFailures
	run.mu.Unlock()
	if fastUsable != 1 || slowTier != chunkSourceTierSlow {
		t.Fatalf("源池应收敛为仅胜者 fast + 慢备源 slow: fast=%d slowTier=%v", fastUsable, slowTier)
	}
	if capacity != 8 || desired != 8 {
		t.Fatalf("单快源容量/路数应保持 max-concurrency=8，不得降路: capacity=%d desired=%d", capacity, desired)
	}
	if windowFailures != 0 {
		t.Fatalf("慢备源不得导致窗口失败/降路，得到 windowFailures=%d", windowFailures)
	}
	if winnerMax.Load() < 5 {
		t.Fatalf("单快源应使用到多路（>=5），实际胜者峰值并发=%d", winnerMax.Load())
	}
	if q := waitChunkQuotaZero(t, 2*time.Second); q.used != 0 || q.usedA != 0 || q.usedB != 0 {
		t.Fatalf("完成后账本应归零: %+v", q)
	}
}

// TestABSingleFastSourceFullLanesCapacity 容量口径：
//   - AB 总开关开启且只有一个可用源（或源池只剩胜者）→ 容量到 max-concurrency（8），
//     与 winner 模式 8 路一致，不再被 fastPerSource=4 硬卡到 4；
//   - 多快源仍按 可用源数 × fastPerSource 且不超过 max-concurrency。
func TestABSingleFastSourceFullLanesCapacity(t *testing.T) {
	abTestReset(t)
	mkEff := func() config.Options {
		return abTestEff(func(o *config.Options) {
			o.ChunkedDownloadConcurrency = 8
			o.ChunkedDownloadMaxConcurrency = 8
			o.ChunkedDownloadFastPerSource = 4
		})
	}
	runSingle, _ := newABOfflineRunTotal(t, 24<<20, mkEff(),
		[]string{"https://winner.example/x"}, 8, 8, true)
	runSingle.mu.Lock()
	capSingle := runSingle.pool.capacityLocked()
	desiredSingle := runSingle.desired
	maxLanesSingle := runSingle.adaptive.maxLanes
	picked := 0
	for i := 0; i < 8; i++ {
		if s := runSingle.pool.pickLocked(); s != nil {
			s.active++
			picked++
		}
	}
	extra := runSingle.pool.pickLocked()
	runSingle.mu.Unlock()
	if capSingle != 8 || desiredSingle != 8 || maxLanesSingle != 8 || picked != 8 || extra != nil {
		t.Fatalf("单可用源容量应到 max-concurrency=8 且可派 8 路: capacity=%d desired=%d max=%d picked=%d extra=%v",
			capSingle, desiredSingle, maxLanesSingle, picked, extra)
	}

	runMulti, _ := newABOfflineRunTotal(t, 24<<20, mkEff(),
		[]string{"https://a.example/x", "https://b.example/x", "https://c.example/x"}, 8, 8, true)
	runMulti.mu.Lock()
	capMulti := runMulti.pool.capacityLocked()
	desiredMulti := runMulti.desired
	runMulti.mu.Unlock()
	if capMulti != 8 || desiredMulti != 8 {
		t.Fatalf("多快源容量应按 源数×fastPerSource=12 且不超过 max-concurrency=8: capacity=%d desired=%d",
			capMulti, desiredMulti)
	}
}
