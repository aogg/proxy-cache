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

// TestABFirstVsSubsequentARealDataPlane（问题 11/16）：首个 A 启用首片快速路径+闸门，
// 活跃 A 集合非空期间后续 A 不再走首片特殊路径（first_a=false/first_shard_fast=false）。
func TestABFirstVsSubsequentARealDataPlane(t *testing.T) {
	abTestReset(t)
	const total = 4 << 20
	data := blobPattern(total)
	u := &abRangeServer{data: data}
	u.fn = func(w http.ResponseWriter, r *http.Request, start, end int64) bool {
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
			time.Sleep(3 * time.Millisecond)
		}
		return true
	}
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
	mkRun := func(target string) (*chunkDownloadRun, *bytes.Buffer) {
		req := httptest.NewRequest(http.MethodGet, "http://"+slowHost+"/"+target, nil)
		effCopy := eff
		effCopy.URLRedirect = []config.URLRedirectItem{{Template: srv.URL + "/$1"}}
		cands := ExpandCandidates(effCopy.URLRedirect, NewRequestVars(req, target), effCopy)
		var logBuf bytes.Buffer
		s := newSlowTestServer(t, &logBuf)
		run := newChunkDownloadRun(s, req, cands[0], cands, effCopy, dockerLogInfo{},
			dockerLogSourceClient, target, nil, 0, int64(total-1), total, 2, 2, false)
		return run, &logBuf
	}
	run1, log1 := mkRun(slowPath + "-first")
	var mu1 sync.Mutex
	var out1 bytes.Buffer
	done1 := make(chan error, 1)
	go func() {
		done1 <- run1.merge(func(p []byte) {
			mu1.Lock()
			out1.Write(p)
			mu1.Unlock()
		}, func() bool { return false }, func(time.Time, int) {})
	}()
	// 等第一个 A 完成 activeA/首片闸门登记
	deadline := time.Now().Add(3 * time.Second)
	for {
		run1.mu.Lock()
		registered := run1.ab.firstShardFast && run1.ab.key != ""
		run1.mu.Unlock()
		if registered {
			break
		}
		if time.Now().After(deadline) {
			run1.abortAll("timeout")
			<-done1
			t.Fatalf("等待首个 A 登记超时\n%s", log1.String())
		}
		time.Sleep(time.Millisecond)
	}
	run2, log2 := mkRun(slowPath + "-second")
	var mu2 sync.Mutex
	var out2 bytes.Buffer
	done2 := make(chan error, 1)
	go func() {
		done2 <- run2.merge(func(p []byte) {
			mu2.Lock()
			out2.Write(p)
			mu2.Unlock()
		}, func() bool { return false }, func(time.Time, int) {})
	}()
	for i, d := range []chan error{done1, done2} {
		select {
		case err := <-d:
			if err != nil {
				t.Fatalf("A run %d 下载失败: %v", i+1, err)
			}
		case <-time.After(15 * time.Second):
			t.Fatal("A 下载未完成")
		}
	}
	run1.mu.Lock()
	r1Fast, r1GateActive := run1.ab.firstShardFast, run1.ab.firstGateActive
	run1.mu.Unlock()
	run2.mu.Lock()
	r2Fast, r2GateActive, r2GateOpen := run2.ab.firstShardFast, run2.ab.firstGateActive, run2.ab.firstGateOpen
	run2.mu.Unlock()
	if !r1Fast || !r1GateActive {
		t.Fatalf("首个 A 应启用首片快速路径+闸门: fast=%v gateActive=%v", r1Fast, r1GateActive)
	}
	if r2Fast || r2GateActive || !r2GateOpen {
		t.Fatalf("活跃 A 非空期间后续 A 不得启用首片特殊路径: fast=%v gateActive=%v gateOpen=%v",
			r2Fast, r2GateActive, r2GateOpen)
	}
	if !strings.Contains(log1.String(), "first_a=true") || !strings.Contains(log1.String(), "first_shard_fast=true") {
		t.Fatalf("首个 A 日志应标 first_a=true/first_shard_fast=true\n%s", log1.String())
	}
	if !strings.Contains(log2.String(), "first_a=false") || !strings.Contains(log2.String(), "first_shard_fast=false") {
		t.Fatalf("后续 A 日志应标 first_a=false/first_shard_fast=false\n%s", log2.String())
	}
	for i, b := range [][]byte{out1.Bytes(), out2.Bytes()} {
		if len(b) != len(data) || !bytes.Equal(b, data) {
			t.Fatalf("A run %d 内容不一致: got=%d want=%d", i+1, len(b), len(data))
		}
	}
	if q := ChunkQuotaSnapshot(); q.used != 0 {
		t.Fatalf("完成后账本应归零: %+v", q)
	}
}

// TestABCrossRunResumePointValidation（问题 6）：跨 run B 暂停位点按 key 校验 TTL/总长/
// 来源后安全丢弃重下（记录原因与参与校验字段），不能静默 `_ = rp`。
func TestABCrossRunResumePointValidation(t *testing.T) {
	cases := []struct {
		name       string
		mutate     func(*resumePoint)
		wantReason string
	}{
		{"total_mismatch", func(rp *resumePoint) { rp.Total = 12345; rp.SourceURL = "" }, "total_mismatch"},
		{"source_changed", func(rp *resumePoint) { rp.Total = 4 << 20; rp.SourceURL = "http://old.example.invalid/blob" }, "source_changed"},
		{"valid_but_no_partial", func(rp *resumePoint) {
			rp.Total = 4 << 20
			rp.SourceURL = ""
			rp.VerifiedBitmap = []uint64{0x3}
			rp.GuardAnchorHash = [32]byte{1}
		}, "resume_discarded_no_partial"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			abTestReset(t)
			data := blobPattern(4 << 20)
			digest := "sha256:" + strings.Repeat("aa", 32)
			u := &abRangeServer{data: data}
			srv := u.start(t)
			env := newABPrefetchEnv(t, []*httptest.Server{srv}, digest, nil)
			rp := resumePoint{Key: env.key, Offset: 1 << 20, Total: 4 << 20}
			tc.mutate(&rp)
			chunkLevelMgr.saveResumePoint(rp, time.Hour)
			r := env.request()
			env.s.prefetchOneBlob(context.Background(), r, env.name, digest, env.eff(r), env.disk)
			log := env.logBuf.String()
			if !strings.Contains(log, "B 暂停位点校验未通过") && !strings.Contains(log, "B 暂停位点校验通过") {
				t.Fatalf("应记录跨 run 位点校验结果\n%s", log)
			}
			if !strings.Contains(log, "reason="+tc.wantReason) {
				t.Fatalf("位点丢弃原因应为 %s\n%s", tc.wantReason, log)
			}
			if tc.wantReason == "resume_discarded_no_partial" &&
				(!strings.Contains(log, "verified_blocks=2") || !strings.Contains(log, "guard_anchor=true")) {
				t.Fatalf("应记录参与校验的位点字段\n%s", log)
			}
			if chunkLevelMgr.resumeCount() != 0 {
				t.Fatalf("位点应被安全丢弃清理，剩余 %d", chunkLevelMgr.resumeCount())
			}
			e, err := env.disk.Open(env.key)
			if err != nil {
				t.Fatalf("安全丢弃后应整 blob 重下写缓存: %v\n%s", err, log)
			}
			_ = e.Close()
		})
	}
	// TTL 过期清理
	abTestReset(t)
	rp := resumePoint{Key: "expired-key", Offset: 1, Total: 10}
	chunkLevelMgr.saveResumePoint(rp, time.Millisecond)
	time.Sleep(5 * time.Millisecond)
	got, expired := chunkLevelMgr.lookupResumePoint("expired-key", time.Now())
	if got != nil || !expired {
		t.Fatalf("TTL 过期位点应返回 expired 并删除: rp=%+v expired=%v", got, expired)
	}
}

// TestABGuardUnavailableStrictRejectsNonWinner（问题 1/3）：严格引擎下非胜者源拿不到
// 跨源 guard 时绝不默认信任其字节：关闭连接、判该路失败并换源/重新排队，不把未对账
// 内容拼进缓冲。
func TestABGuardUnavailableStrictRejectsNonWinner(t *testing.T) {
	abTestReset(t)
	const total = 4 << 20
	data := blobPattern(total)
	// 胜者候选对 Range 返回 200（声明 Accept-Ranges 但实际忽略 Range）→ guard 请求不可得
	winnerU := &abRangeServer{data: data}
	winnerU.fn = func(w http.ResponseWriter, r *http.Request, start, end int64) bool {
		if r.Header.Get("Range") == "" {
			return false
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(data)
		return true
	}
	goodRangeU := &abRangeServer{data: data}
	winner := winnerU.start(t)
	goodRange := goodRangeU.start(t)
	eff := abTestEff(func(o *config.Options) {
		o.ChunkedDownloadVerifyEnabled = false
		o.ChunkedDownloadTailRaceEnabled = false
		o.ChunkedDownloadRaceStrategyAEnabled = false
		o.ChunkedDownloadASlowResliceEnabled = false
		o.ChunkedDownloadPerSource = 2
		o.ChunkedDownloadFastPerSource = 2
	})
	run, _, logBuf := abTestRunWithServers(t, total, eff, winner, goodRange)
	nonWinner := abFindSourceByURL(run, goodRange.URL)
	winnerSrc := abFindSourceByURL(run, winner.URL)
	if nonWinner == nil || winnerSrc == nil || !winnerSrc.isWinner {
		t.Fatal("源池/胜者标记异常")
	}
	task := run.tasks[0]
	run.mu.Lock()
	task.state = chunkTaskRunning
	task.source = nonWinner
	run.next = task.start
	run.mu.Unlock()
	run.fetchTask(task, nonWinner, false)
	run.mu.Lock()
	removed := nonWinner.removed
	reason := nonWinner.removeReason
	failures := nonWinner.failures
	windowFailures := run.windowFailures
	pending := task.state == chunkTaskPending
	received := task.received
	bufBytes := task.bufBytes
	winnerRemoved := winnerSrc.removed
	run.mu.Unlock()
	if removed {
		t.Fatalf("guard 不可得是「该路不可用/非源坏」，绝不能剔除健康非胜者源，reason=%q\n%s", reason, logBuf.String())
	}
	if failures != 0 || windowFailures != 0 {
		t.Fatalf("guard 不可得不得累计源失败或窗口失败：failures=%d windowFailures=%d", failures, windowFailures)
	}
	if !pending {
		t.Fatalf("guard 不可得后任务应重新排队重试/换源，state=%v", task.state)
	}
	if received != 0 || bufBytes != 0 {
		t.Fatalf("未对账字节绝不能进入缓冲：received=%d buf=%d", received, bufBytes)
	}
	if winnerRemoved {
		t.Fatal("胜者源不应因 guard 不可得被误判坏（不得默认信任非胜者但也不能误伤胜者）")
	}
	logs := logBuf.String()
	if !strings.Contains(logs, "跨源 guard 不可用") {
		t.Fatalf("应记录 guard 不可用拒绝\n%s", logs)
	}
	if strings.Contains(logs, "guard_mismatch") || strings.Contains(logs, "多源分片剔除一个源") {
		t.Fatalf("guard 不可得不得按 guard_mismatch 判源坏/写剔除日志\n%s", logs)
	}
}

// TestABPreemptorStableIDOutOfOrder（问题 6）：preemptor 稳定 ID 注销——两个 B run 乱序
// 结束只删自己的回调，不误删/不泄漏死回调。
func TestABPreemptorStableIDOutOfOrder(t *testing.T) {
	l := newQuotaLedger(10)
	var c1, c2 atomic.Int32
	u1 := l.registerPreemptor(func() int { c1.Add(1); return 1 })
	u2 := l.registerPreemptor(func() int { c2.Add(1); return 1 })
	if l.preemptorCount() != 2 {
		t.Fatalf("应登记 2 个回调，得到 %d", l.preemptorCount())
	}
	// 先注销第一个
	u1()
	u1() // 幂等
	if l.preemptorCount() != 1 {
		t.Fatalf("注销后应剩 1 个回调，得到 %d", l.preemptorCount())
	}
	for _, fn := range l.snapshotPreemptors() {
		fn()
	}
	if c1.Load() != 0 || c2.Load() != 1 {
		t.Fatalf("只应调用第二个回调: c1=%d c2=%d", c1.Load(), c2.Load())
	}
	u2()
	if l.preemptorCount() != 0 {
		t.Fatalf("全部注销后应为 0，得到 %d", l.preemptorCount())
	}
}
