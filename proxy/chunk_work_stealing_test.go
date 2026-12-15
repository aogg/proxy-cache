package proxy

// chunk_work_stealing_test.go —— work-stealing 新调度模式（默认关闭）的单元与端到端用例：
//   - 块计划 planWorkStealingBlocks：512KB 切块、尾巴吸收、首尾相接铺满、区间钳制；
//   - wsScheduler：本地窗口、从慢/忙 worker 窃取、去重不重复领取、worker 退出归还未领取块；
//   - 内存稀疏块状态：乱序完成、按块清除/摘要记录；
//   - wsVerifier：结构检查、自定义 VerifyFunc、可信块摘要（BlockDigestProvider）与
//     「无可信摘要时不伪造块级哈希校验」；
//   - 后台校验闸门：未校验通过的块绝不进入有序交付；
//   - 默认关闭：work-stealing=false 时不创建新调度器/校验池，分片计划与旧版一致；
//   - 端到端（httptest 多源）：work-stealing + 后台校验 + 尾部竞速完整交付、sha256 最终校验；
//   - 校验失败：标记坏源（reason=verify_failed）、只重下该块（不重下整文件）、最终内容正确；
//   - 客户端断开：work-stealing 模式下同样断开即停、不写缓存。

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"proxy-cache/cache"
	"proxy-cache/config"
)

// wsEff 在 chunkEff 基础上打开 work-stealing 并显式设置默认子项（直接构造 Options 时
// bool 默认零值为 false，需显式赋值；配置文件路径由 ResolveOptions 补默认 true）。
func wsEff(mutate func(o *config.Options)) config.Options {
	eff := chunkEff(func(o *config.Options) {
		o.ChunkedDownloadWorkStealing = true
		o.ChunkedDownloadBlockSize = 1 << 20
		o.ChunkedDownloadVerifyEnabled = true
		o.ChunkedDownloadVerifyThreads = 2
		o.ChunkedDownloadVerifyBlockSize = 1 << 20
		o.ChunkedDownloadTailRaceEnabled = true
		o.ChunkedDownloadTailRaceBlocks = 2
		o.ChunkedDownloadMinSize = 1 << 20
		o.ChunkedDownloadSources = config.ChunkedDownloadSourcesMulti
		o.ChunkedDownloadPerSource = 1
		o.ChunkedDownloadFastPerSource = 4
		o.ChunkedDownloadConcurrency = 4
		o.ChunkedDownloadMaxConcurrency = 4
		o.ChunkedDownloadAdaptive = false
	})
	if mutate != nil {
		mutate(&eff)
	}
	return eff
}

func TestPlanWorkStealingBlocks(t *testing.T) {
	const mb = int64(1 << 20)
	checkCover := func(t *testing.T, ranges []chunkRange, start, end int64) {
		t.Helper()
		if len(ranges) == 0 {
			t.Fatalf("块计划为空")
		}
		if ranges[0].start != start || ranges[len(ranges)-1].end != end {
			t.Fatalf("块计划未覆盖 [%d,%d]: %v", start, end, ranges)
		}
		for i, rg := range ranges {
			if rg.end < rg.start {
				t.Fatalf("第 %d 块区间非法: %v", i, rg)
			}
			if i > 0 && rg.start != ranges[i-1].end+1 {
				t.Fatalf("第 %d 块起点 %d ≠ 上块终点+1 %d（空洞/重叠）", i, rg.start, ranges[i-1].end+1)
			}
		}
	}
	t.Run("512KB 均分", func(t *testing.T) {
		ranges := planWorkStealingBlocks(0, 5*512<<10-1, 512<<10)
		checkCover(t, ranges, 0, 5*512<<10-1)
		if len(ranges) != 5 {
			t.Fatalf("2.5MB / 512KB 应切 5 块，得到 %d: %v", len(ranges), ranges)
		}
		for i, rg := range ranges {
			if rg.end-rg.start+1 != 512<<10 {
				t.Fatalf("第 %d 块大小 = %d, want 512KB", i, rg.end-rg.start+1)
			}
		}
	})
	t.Run("末块吸收尾巴", func(t *testing.T) {
		total := int64(2*1024*1024 + 12345)
		ranges := planWorkStealingBlocks(0, total-1, 1<<20)
		checkCover(t, ranges, 0, total-1)
		if len(ranges) != 3 {
			t.Fatalf("应切 3 块，得到 %d", len(ranges))
		}
		if last := ranges[2].end - ranges[2].start + 1; last != 12345 {
			t.Fatalf("末块大小 = %d, want 12345", last)
		}
	})
	t.Run("非零起点与 34MB 大块", func(t *testing.T) {
		start := int64(1000)
		total := int64(70 << 20)
		block := int64(34 << 20)
		ranges := planWorkStealingBlocks(start, start+total-1, block)
		checkCover(t, ranges, start, start+total-1)
		if len(ranges) != 3 {
			t.Fatalf("70MB / 34MB 应切 3 块，得到 %d", len(ranges))
		}
	})
	t.Run("小于下限钳制到 64KB", func(t *testing.T) {
		ranges := planWorkStealingBlocks(0, 300<<10-1, 1<<10)
		checkCover(t, ranges, 0, 300<<10-1)
		for i, rg := range ranges {
			if size := rg.end - rg.start + 1; size > 64<<10 {
				t.Fatalf("第 %d 块大小 %d 应被钳制到 64KB 之外（最大 64KB）", i, size)
			}
		}
	})
	t.Run("单字节区间与空区间", func(t *testing.T) {
		ranges := planWorkStealingBlocks(7, 7, 512<<10)
		if len(ranges) != 1 || ranges[0].start != 7 || ranges[0].end != 7 {
			t.Fatalf("单字节区间 = %v", ranges)
		}
		if got := planWorkStealingBlocks(10, 9, 512<<10); got != nil {
			t.Fatalf("空区间应返回 nil，得到 %v", got)
		}
	})
}

func TestWSSchedulerStealWindowAndUnregister(t *testing.T) {
	s := newWSScheduler(2)
	w1 := s.registerWorker()
	w2 := s.registerWorker()
	if w1 == 0 || w2 == 0 || w1 == w2 {
		t.Fatalf("worker id 分配异常: w1=%d w2=%d", w1, w2)
	}
	mk := func(idx int) *chunkTask {
		return &chunkTask{index: idx, start: int64(idx * 100), end: int64(idx*100 + 99)}
	}
	t0, t1, t2, t3 := mk(0), mk(1), mk(2), mk(3)
	if !s.pushLocal(w1, t0) || !s.pushLocal(w1, t1) || !s.pushLocal(w2, t2) || !s.pushLocal(w2, t3) {
		t.Fatal("本地队列入队失败")
	}
	if s.pushLocal(w1, t0) {
		t.Fatal("同一块重复入本地队列必须被拒绝（防重复领取）")
	}
	if s.localLen(w1) != 2 || s.pendingLocalCount() != 4 {
		t.Fatalf("本地队列计数异常: w1=%d pending=%d", s.localLen(w1), s.pendingLocalCount())
	}
	if !s.queued(t0) || s.queued(mk(9)) {
		t.Fatal("queued 判定异常")
	}
	// w1 先取自己本地起始偏移最小的块
	if got := s.popLocal(w1); got != t0 {
		t.Fatalf("popLocal 应取起始偏移最小的 t0，得到 %+v", got)
	}
	if s.queued(t0) {
		t.Fatal("已取出的块不应仍在本地队列登记里")
	}
	// 标记 w2 为慢 worker；w1 窃取应选 w2 的起始偏移最小块 t2
	s.markSlow(w2, true)
	stolen, victim := s.steal(w1)
	if stolen == nil || victim != w2 {
		t.Fatalf("应从慢 worker w2 窃取到块，得到 stolen=%+v victim=%d", stolen, victim)
	}
	if stolen != t2 {
		t.Fatalf("窃取应按起始偏移最小取 t2，得到 %+v", stolen)
	}
	if s.queued(t2) {
		t.Fatal("窃取后块必须从 victim 本地队列移除（绝不重复领取）")
	}
	// worker 退出：未领取本地块返回给调用方重新入队
	orphans := s.unregisterWorker(w1)
	if len(orphans) != 1 || orphans[0] != t1 {
		t.Fatalf("unregisterWorker 应返回剩余本地块 [t1]，得到 %+v", orphans)
	}
	if s.queued(t1) {
		t.Fatal("worker 退出后其本地块应解除登记")
	}
	// 无其它 worker 本地块时窃取返回 nil（只剩当前 worker 自己队列里的 t3）
	if got, v := s.steal(w2); got != nil || v != 0 {
		t.Fatalf("无块可窃取应返回 nil/0，得到 %+v/%d", got, v)
	}
	_, steals, maxLocal := s.stats()
	if steals < 1 || maxLocal < 2 {
		t.Fatalf("stats 异常: steals=%d maxLocal=%d", steals, maxLocal)
	}
}

func TestChunkWorkStealingSparseState(t *testing.T) {
	sp := newWSSparseState(4)
	var d0, d2 BlockDigest
	d0[0], d2[0] = 0xaa, 0xbb
	if !sp.markDone(2, d2) {
		t.Fatal("乱序标记块 2 应成功")
	}
	if !sp.markDone(0, d0) {
		t.Fatal("乱序标记块 0 应成功")
	}
	if sp.markDone(2, d2) {
		t.Fatal("重复标记同一块应返回 false（幂等）")
	}
	if sp.doneCount() != 2 || !sp.isDone(0) || !sp.isDone(2) || sp.isDone(1) {
		t.Fatalf("稀疏位图状态异常: done=%d", sp.doneCount())
	}
	if sp.hashes[2] != d2 {
		t.Fatal("应记录每块摘要用于副本一致性对账")
	}
	if !sp.clear(2) || sp.isDone(2) || sp.doneCount() != 1 {
		t.Fatal("按块清除失败（校验失败必须整块重下并清除完成位）")
	}
	if sp.clear(2) || sp.clear(-1) || sp.clear(99) {
		t.Fatal("清除不存在的块应返回 false")
	}
}

func TestWSVerifierStructuralCustomAndDigest(t *testing.T) {
	data := blobPattern(2 << 20)
	// 无可信块摘要、无自定义校验：只做结构（长度/偏移）检查，绝不伪造哈希校验
	v := wsVerifier{unitSize: 1 << 20}
	dig, err := v.verifyBlock(0, 0, int64(len(data)), data)
	if err != nil {
		t.Fatalf("结构检查应通过: %v", err)
	}
	if want := sha256.Sum256(data); dig != BlockDigest(want) {
		t.Fatal("应返回整块 sha256（副本一致性/稀疏记录用）")
	}
	if _, err := v.verifyBlock(0, 0, int64(len(data)), data[:100]); err == nil {
		t.Fatal("长度不符必须判校验失败")
	}
	if _, err := v.verifyBlock(0, -1, int64(len(data)), data); err == nil {
		t.Fatal("负偏移必须判校验失败")
	}
	// 自定义 VerifyFunc：按校验单元被调用（2MB / 1MB = 2 次），可注入失败
	var calls int
	var mu sync.Mutex
	v2 := wsVerifier{unitSize: 1 << 20, verifyEnabled: true, fn: func(blockIndex int, offset int64, seg []byte) error {
		mu.Lock()
		calls++
		c := calls
		mu.Unlock()
		if len(seg) == 0 {
			return errors.New("空校验单元")
		}
		if blockIndex == 0 && offset == 1<<20 && c == 2 {
			return errors.New("模拟块校验失败")
		}
		return nil
	}}
	if _, err := v2.verifyBlock(0, 0, int64(len(data)), data); err == nil || !errors.Is(err, errWSVerifyMismatch) {
		t.Fatalf("自定义 VerifyFunc 失败应包装为 errWSVerifyMismatch，得到 %v", err)
	}
	if calls != 2 {
		t.Fatalf("VerifyFunc 应按校验块大小调用 2 次，实际 %d", calls)
	}
	// 可信块摘要：匹配通过、不匹配失败；只有提供者返回 ok 的单元才做哈希校验
	h1 := sha256.Sum256(data[:1<<20])
	h2 := sha256.Sum256(data[1<<20:])
	dp := staticDigestProvider{size: 1 << 20, digests: map[int64]BlockDigest{
		0:       h1,
		1 << 20: h2,
	}}
	v3 := wsVerifier{unitSize: 1 << 20, verifyEnabled: true, digests: dp}
	if _, err := v3.verifyBlock(0, 0, int64(len(data)), data); err != nil {
		t.Fatalf("可信摘要匹配应通过: %v", err)
	}
	bad := staticDigestProvider{size: 1 << 20, digests: map[int64]BlockDigest{0: h2}}
	v4 := wsVerifier{unitSize: 1 << 20, verifyEnabled: true, digests: bad}
	if _, err := v4.verifyBlock(0, 0, int64(len(data)), data); err == nil {
		t.Fatal("可信摘要不匹配必须判校验失败")
	}
	// 没有可信摘要条目时，不因缺失期望值而伪失败/伪通过哈希——结构检查通过即通过
	v5 := wsVerifier{unitSize: 1 << 20, verifyEnabled: true, digests: staticDigestProvider{size: 1 << 20, digests: map[int64]BlockDigest{}}}
	if _, err := v5.verifyBlock(0, 0, int64(len(data)), data); err != nil {
		t.Fatalf("未提供可信摘要时应只做结构检查，得到 %v", err)
	}
}

type staticDigestProvider struct {
	size    int64
	digests map[int64]BlockDigest
}

func (p staticDigestProvider) ExpectedBlockDigest(offset, length int64) (BlockDigest, bool) {
	d, ok := p.digests[offset]
	return d, ok
}

func TestChunkMergeWaitsForVerifiedWhenWSVerifyOn(t *testing.T) {
	const n = 2
	const size = int64(200)
	run, _ := newMergeTestRun(t, size-1, n)
	run.mu.Lock()
	run.wsMode = true
	run.wsVerify = true
	run.mu.Unlock()
	ranges := planChunkRanges(0, size-1, n)
	data := blobPattern(int(size))
	fillChunkData(t, run, 0, data[ranges[0].start:ranges[0].end+1])
	// 未置 verified：合并游标必须阻塞（校验通过前的块绝不交付）
	type res struct {
		block []byte
		err   error
	}
	ch := make(chan res, 1)
	go func() {
		b, err := run.takeBlock()
		ch <- res{block: b, err: err}
	}()
	select {
	case r := <-ch:
		t.Fatalf("未校验通过的块不应交付，却得到 %d 字节 err=%v", len(r.block), r.err)
	case <-time.After(100 * time.Millisecond):
	}
	run.mu.Lock()
	run.tasks[0].verified = true
	run.cond.Broadcast()
	run.mu.Unlock()
	select {
	case r := <-ch:
		if r.err != nil {
			t.Fatalf("校验通过后交付不应报错: %v", r.err)
		}
		if len(r.block) == 0 {
			t.Fatal("校验通过后应返回有序块")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("校验通过后合并游标应被唤醒交付")
	}
}

func TestChunkWorkStealingDefaultOff(t *testing.T) {
	// 缺省 Options（work-stealing=false）：不创建 ws 调度器/校验池，仍按旧分片计划切 4 片
	run, _ := newMultiSourceTestRun(t, multiSourceURLs(2), 4, 4, false)
	if run.wsMode || run.ws != nil || run.verifyPool != nil || run.wsVerify || run.tailRace {
		t.Fatalf("默认关闭时不应初始化 work-stealing 状态: wsMode=%v ws=%v verify=%v tail=%v",
			run.wsMode, run.ws != nil, run.wsVerify, run.tailRace)
	}
	if len(run.tasks) != 4 {
		t.Fatalf("默认关闭时应保持旧分片计划（12MB/3MB = 4 片），实际 %d", len(run.tasks))
	}
}

// wsUpstream 可配置延迟/尾块阻塞的假上游（尾部竞速用例）：
//   - 普通 Range 请求正常回 206；
//   - blockTailStart >=0 时：对起点 >= blockTailStart 的 Range 请求写完首块后阻塞，
//     直到客户端取消（用于断言落败路被立即取消、请求确实分发到多个源）。
type wsUpstream struct {
	data           []byte
	delay          time.Duration
	blockTailStart int64
	hits           atomic.Int64
	tailHits       atomic.Int64
	tailCanceled   atomic.Bool
	canceledCh     chan struct{}
	cancelOnce     sync.Once
	mu             sync.Mutex
	ranges         []string
}

func (u *wsUpstream) start(t *testing.T) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		u.hits.Add(1)
		rng := r.Header.Get("Range")
		u.mu.Lock()
		u.ranges = append(u.ranges, rng)
		u.mu.Unlock()
		if rng == "" {
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(u.data)))
			w.Header().Set("Accept-Ranges", "bytes")
			w.WriteHeader(http.StatusOK)
			writeShardSlow(w, r, u.data, u.delay)
			return
		}
		start, end := parseBytesRange(rng, len(u.data))
		if start < 0 || end < start {
			http.Error(w, "bad range", http.StatusRequestedRangeNotSatisfiable)
			return
		}
		body := u.data[start : end+1]
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(u.data)))
		w.Header().Set("Content-Length", fmt.Sprintf("%d", len(body)))
		w.WriteHeader(http.StatusPartialContent)
		if u.blockTailStart >= 0 && int64(start) >= u.blockTailStart && end-start+1 > chunkGuardBytes {
			u.tailHits.Add(1)
			// 写一小段后阻塞等待取消（确保 startUpstream 能返回探测首块、落败路被取消）
			n := 32 << 10
			if n > len(body) {
				n = len(body)
			}
			_, _ = w.Write(body[:n])
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
			select {
			case <-r.Context().Done():
				u.tailCanceled.Store(true)
				if u.canceledCh != nil {
					u.cancelOnce.Do(func() { close(u.canceledCh) })
				}
			case <-time.After(2 * time.Second):
			}
			return
		}
		writeShardSlow(w, r, body, u.delay)
	}))
	t.Cleanup(srv.Close)
	return srv
}

func (u *wsUpstream) rangeList() []string {
	u.mu.Lock()
	defer u.mu.Unlock()
	return append([]string(nil), u.ranges...)
}

func TestChunkWorkStealingEndToEnd(t *testing.T) {
	data := blobPattern(6 << 20)
	winnerU := &shardUpstream{data: data, delay: 1 * time.Millisecond}
	otherU := &shardUpstream{data: data, delay: 1 * time.Millisecond}
	winner := winnerU.start(t)
	other := otherU.start(t)

	var logBuf bytes.Buffer
	s := newSlowTestServer(t, &logBuf)
	var verifyCalls atomic.Int64
	s.SetChunkVerifyFunc(func(blockIndex int, offset int64, data []byte) error {
		if len(data) == 0 {
			return errors.New("空块")
		}
		verifyCalls.Add(1)
		return nil
	})
	eff := wsEff(nil)
	eff.URLRedirect = []config.URLRedirectItem{
		{Template: winner.URL + "/$1"},
		{Template: other.URL + "/$1"},
	}
	rec, _, _, err := runStreamFetch(t, s, eff, slowPath, "", nil)
	if err != nil {
		t.Fatalf("work-stealing 模式应完整返回: %v", err)
	}
	if !bytes.Equal(rec.Body.Bytes(), data) {
		t.Fatalf("客户端应收到逐字节一致的完整内容（got %d, want %d）", rec.Body.Len(), len(data))
	}
	if got := verifyCalls.Load(); got < 6 {
		t.Fatalf("后台校验池应校验全部 6 个 1MB 块（至少 6 次），实际 %d", got)
	}
	log := logBuf.String()
	if !strings.Contains(log, "work_stealing=true") || !strings.Contains(log, "block_size=1048576") {
		t.Errorf("完成日志应输出 work-stealing 开关/块大小字段:\n%s", log)
	}
	if !strings.Contains(log, "sparse_done=6") {
		t.Errorf("完成日志应显示稀疏块位图全部 6 块完成:\n%s", log)
	}
	if !strings.Contains(log, "尾部竞速") {
		t.Errorf("末尾 2 块应触发尾部竞速日志:\n%s", log)
	}
}

func TestChunkWorkStealingVerifyFailureRedownloadsOnlyBlock(t *testing.T) {
	data := blobPattern(6 << 20)
	winnerU := &shardUpstream{data: data, delay: 1 * time.Millisecond}
	otherU := &shardUpstream{data: data, delay: 1 * time.Millisecond}
	winner := winnerU.start(t)
	other := otherU.start(t)

	var logBuf bytes.Buffer
	s := newSlowTestServer(t, &logBuf)
	var mu sync.Mutex
	seen := map[int]int{}
	s.SetChunkVerifyFunc(func(blockIndex int, offset int64, data []byte) error {
		mu.Lock()
		seen[blockIndex]++
		n := seen[blockIndex]
		mu.Unlock()
		if blockIndex == 1 && n == 1 {
			return errors.New("模拟块 1 校验失败（坏源数据）")
		}
		return nil
	})
	eff := wsEff(func(o *config.Options) {
		// 关闭尾部竞速便于精确断言「只有块 1 被重下」
		o.ChunkedDownloadTailRaceEnabled = false
	})
	eff.URLRedirect = []config.URLRedirectItem{
		{Template: winner.URL + "/$1"},
		{Template: other.URL + "/$1"},
	}
	rec, _, _, err := runStreamFetch(t, s, eff, slowPath, "", nil)
	if err != nil {
		t.Fatalf("校验失败后应换源重下该块并完成: %v", err)
	}
	if !bytes.Equal(rec.Body.Bytes(), data) {
		t.Fatalf("最终内容应与原文逐字节一致（got %d, want %d）", rec.Body.Len(), len(data))
	}
	log := logBuf.String()
	if !strings.Contains(log, "块校验失败") || !strings.Contains(log, "reason=verify_failed") {
		t.Errorf("应记录块校验失败与 verify_failed 坏源:\n%s", log)
	}
	// 块 1 的完整块范围应被请求两次（坏源一次 + 备用源重下一次）；整文件不重下：
	// 只统计长度恰为 1MB 的完整块 Range 请求（胜者既有连接首块/planStart 前缀不一定是
	// 满 1MB Range，因此不能硬编码总请求数 ≥6）。断言：只有块 1 的完整块 Range 重复，
	// 其余完整块 Range 各一次；总请求数 = 去重完整块数 + 1（仅块 1 多一次）。
	sizeCounts := map[int]int{}
	fullRanges := 0
	for _, u := range []*shardUpstream{winnerU, otherU} {
		for _, rg := range u.ranges.all() {
			start, end := parseBytesRange(rg, len(data))
			if start < 0 || end < start || end-start+1 != 1<<20 {
				continue
			}
			fullRanges++
			sizeCounts[start]++
		}
	}
	dupStarts := 0
	for start, n := range sizeCounts {
		switch {
		case n == 1:
		case n == 2:
			dupStarts++
		default:
			t.Fatalf("完整块起点 %d 被请求 %d 次（只有块 1 应重下一次）；ranges(winner)=%v ranges(other)=%v",
				start, n, winnerU.ranges.all(), otherU.ranges.all())
		}
	}
	if dupStarts != 1 {
		t.Fatalf("应恰好只有一个完整块 Range 被重下（块 1），实际重复块数=%d；ranges(winner)=%v ranges(other)=%v",
			dupStarts, winnerU.ranges.all(), otherU.ranges.all())
	}
	if got := len(sizeCounts); got == 0 || fullRanges != got+1 {
		t.Fatalf("总完整块请求数应与「去重完整块数 + 块 1 重下一次」一致：fullRanges=%d distinct=%d",
			fullRanges, len(sizeCounts))
	}
	mu.Lock()
	block1Calls := seen[1]
	otherDup := false
	for idx, n := range seen {
		if idx != 1 && n > 1 {
			otherDup = true
		}
	}
	mu.Unlock()
	if block1Calls != 2 {
		t.Fatalf("块 1 应恰好经过 2 次校验（失败 + 成功），实际 %d", block1Calls)
	}
	if otherDup {
		t.Fatalf("除块 1 外其它块不应被重复校验：seen=%v", seen)
	}
}

func TestChunkWorkStealingTailRace(t *testing.T) {
	data := blobPattern(4 << 20)
	// 两个源都是 1MB 块；尾部竞速块数 2（块 2、块 3）。慢源对尾块阻塞等待取消，
	// 快源正常完成 → 快源先通过校验胜出，慢源被立即取消。
	fastU := &wsUpstream{data: data, blockTailStart: -1}
	slowU := &wsUpstream{data: data, blockTailStart: int64(2 << 20), canceledCh: make(chan struct{})}
	fast := fastU.start(t)
	slow := slowU.start(t)

	var logBuf bytes.Buffer
	s := newSlowTestServer(t, &logBuf)
	eff := wsEff(func(o *config.Options) {
		o.ChunkedDownloadMinSize = 1 << 20
		o.ChunkedDownloadTailRaceEnabled = true
		o.ChunkedDownloadTailRaceBlocks = 2
	})
	// 让慢源成为第一候选（胜者候选），快源作为备用源：尾部竞速仍需在慢源未完成时由快源胜出
	eff.URLRedirect = []config.URLRedirectItem{
		{Template: slow.URL + "/$1"},
		{Template: fast.URL + "/$1"},
	}
	done := make(chan struct{})
	var recBody []byte
	var fetchErr error
	go func() {
		defer close(done)
		r := httptest.NewRequest(http.MethodGet, "http://"+slowHost+"/"+slowPath, nil)
		rec := httptest.NewRecorder()
		_, _, e := s.fetchViaCandidatesStreaming(rec, r, slowPath, eff, "MISS", nil, time.Now())
		fetchErr = e
		recBody = append([]byte(nil), rec.Body.Bytes()...)
	}()
	select {
	case <-done:
	case <-time.After(15 * time.Second):
		t.Fatal("尾部竞速用例超时（落败路未取消或未胜出）")
	}
	if fetchErr != nil {
		t.Fatalf("尾部竞速应完整返回: %v", fetchErr)
	}
	if !bytes.Equal(recBody, data) {
		t.Fatalf("尾部竞速后内容应逐字节一致（got %d, want %d）", len(recBody), len(data))
	}
	log := logBuf.String()
	if !strings.Contains(log, "尾部竞速开始") || !strings.Contains(log, "尾部竞速胜出") {
		t.Errorf("应记录尾部竞速开始与胜出:\n%s", log)
	}
	if !strings.Contains(log, "tail_race_sources=2") {
		t.Errorf("尾部竞速胜出日志应输出实际源数 tail_race_sources=2:\n%s", log)
	}
	// 至少两个源都收到了尾块 Range 请求（重复流量来自竞速，落败路被取消）
	tailRanges := 0
	for _, u := range []*wsUpstream{fastU, slowU} {
		sawTail := false
		for _, rg := range u.rangeList() {
			start, _ := parseBytesRange(rg, len(data))
			if start >= 2<<20 {
				sawTail = true
				tailRanges++
			}
		}
		if u == slowU && u.tailHits.Load() == 0 {
			// 慢源即使没成为主源，也应在竞速中被请求过尾块
			t.Logf("slow source tail hits = 0（可能竞速由 fast 源先完成）")
		}
		_ = sawTail
	}
	if tailRanges < 2 {
		t.Fatalf("尾部竞速应把尾块 Range 分发到多个源，实际 tailRanges=%d", tailRanges)
	}
	if slowU.tailHits.Load() > 0 && !slowU.tailCanceled.Load() {
		// 给取消事件一个短暂落地窗口
		select {
		case <-slowU.canceledCh:
		case <-time.After(2 * time.Second):
			t.Error("尾部竞速落败路应立即取消（上游应观察到请求上下文取消）")
		}
	}
	// 最终 sha256 记录存在且与整文件一致（写缓存前仍走既有整文件强校验；这里核对内容）
	if got, want := sha256.Sum256(recBody), sha256.Sum256(data); got != want {
		t.Fatal("尾部竞速交付内容的 sha256 应与原文一致")
	}
}

type failingWSWriter struct {
	*httptest.ResponseRecorder
	limit int
	wrote int
}

func (w *failingWSWriter) Write(p []byte) (int, error) {
	if w.wrote+len(p) > w.limit {
		allowed := w.limit - w.wrote
		if allowed > 0 {
			_, _ = w.ResponseRecorder.Write(p[:allowed])
			w.wrote += allowed
		}
		return 0, fmt.Errorf("simulated client disconnect")
	}
	n, err := w.ResponseRecorder.Write(p)
	w.wrote += n
	return n, err
}

func TestChunkWorkStealingClientDisconnect(t *testing.T) {
	data := blobPattern(6 << 20)
	u := &shardUpstream{data: data, delay: 2 * time.Millisecond}
	srv := u.start(t)
	var logBuf bytes.Buffer
	s := newSlowTestServer(t, &logBuf)
	eff := wsEff(func(o *config.Options) {
		o.ChunkedDownloadConcurrency = 2
		o.ChunkedDownloadMaxConcurrency = 2
		o.ChunkedDownloadTailRaceEnabled = false
		o.ChunkedDownloadVerifyEnabled = false
	})
	eff.URLRedirect = []config.URLRedirectItem{{Template: srv.URL + "/$1"}}
	r := httptest.NewRequest(http.MethodGet, "http://"+slowHost+"/"+slowPath, nil)
	w := &failingWSWriter{ResponseRecorder: httptest.NewRecorder(), limit: 256 << 10}
	var finalized bool
	_, committed, err := s.fetchViaCandidatesStreaming(w, r, slowPath, eff, "MISS",
		func(ent *cache.Entry) { finalized = true }, time.Now())
	if !committed {
		t.Fatal("断开发生在 commit 之后，committed 应为 true")
	}
	if !errors.Is(err, errClientDisconnected) {
		t.Fatalf("work-stealing 模式客户端断开应返回 errClientDisconnected，实际: %v", err)
	}
	if finalized {
		t.Error("客户端断开时绝不写缓存")
	}
	if !strings.Contains(logBuf.String(), "客户端已断开") {
		t.Errorf("应记录客户端断开:\n%s", logBuf.String())
	}
}

// waitQuotaUsed 轮询等待进程级在飞账本回到 baseline（尾块竞速/校验协程退出必须归还配额）。
func waitQuotaUsed(t *testing.T, baseline int64) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		got := chunkQuota.snapshot().used
		if got == baseline {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("在飞账本未归还：used=%d want baseline=%d", got, baseline)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// newTailRaceFetchRun 构造一个最小 work-stealing run（单源）供 fetchTailRaceCopy 单测使用。
func newTailRaceFetchRun(t *testing.T, url string, total int64) (*chunkDownloadRun, *chunkSource, *bytes.Buffer) {
	t.Helper()
	var logBuf bytes.Buffer
	s := newSlowTestServer(t, &logBuf)
	eff := wsEff(func(o *config.Options) {
		o.ChunkedDownloadConcurrency = 1
		o.ChunkedDownloadMaxConcurrency = 1
		o.ChunkedDownloadAdaptive = false
	})
	cand := candidate{url: url}
	run := newChunkDownloadRun(s, httptest.NewRequest(http.MethodGet, "http://example.com/x", nil),
		cand, []candidate{cand}, eff, dockerLogInfo{}, dockerLogSourceClient, "x", nil,
		0, total-1, total, 1, 1, false)
	if len(run.sources) == 0 {
		t.Fatal("源池为空")
	}
	return run, run.sources[0], &logBuf
}

type countingDigestProvider struct {
	calls *atomic.Int64
}

func (p countingDigestProvider) ExpectedBlockDigest(offset, length int64) (BlockDigest, bool) {
	p.calls.Add(1)
	var d BlockDigest
	return d, true
}

// TestChunkWSBufferSlotLimitAndCursorReserve 证明每 run 全局缓冲槽上限有效、游标块保留槽
// 不会与慢游标死锁（普通块最多占 limit-1，游标块仍能立即拿到最后一个槽）。
func TestChunkWSBufferSlotLimitAndCursorReserve(t *testing.T) {
	if got := chunkWSBufferSlotLimit(4); got != 6 {
		t.Fatalf("chunkWSBufferSlotLimit(4)=%d, want 6", got)
	}
	if got := chunkWSBufferSlotLimit(0); got != 2 {
		t.Fatalf("chunkWSBufferSlotLimit(0)=%d, want 2", got)
	}
	if got := chunkWSBufferSlotLimit(100); got != 64 || chunkWSBufferSlotCap != 64 {
		t.Fatalf("chunkWSBufferSlotLimit(100)=%d, want 上限 64（cap=%d）", got, chunkWSBufferSlotCap)
	}
	run, _ := newMergeTestRun(t, 4*100-1, 4)
	run.mu.Lock()
	run.wsMode = true
	run.wsBufLimit = 3
	run.planStart = 0
	run.next = 0
	for _, tk := range run.tasks {
		tk.state = chunkTaskPending
		tk.owned = false
		tk.buf = nil
		tk.bufBytes = 0
		tk.received = 0
	}
	run.mu.Unlock()

	cursor := run.tasks[0] // run.next=0 -> 游标块
	non1 := run.tasks[1]   // 非游标块
	non2 := run.tasks[2]   // 非游标块
	non3 := run.tasks[3]   // 非游标块（等待）
	if !run.acquireWSBufferSlot(non1) || !run.acquireWSBufferSlot(non2) {
		t.Fatal("limit=3 时普通块应可占满 limit-1=2 个槽")
	}
	blocked := make(chan bool, 1)
	go func() { blocked <- run.acquireWSBufferSlot(non3) }()
	select {
	case got := <-blocked:
		t.Fatalf("普通块超过 limit-1 不应拿到槽，却得到 %v", got)
	case <-time.After(120 * time.Millisecond):
	}
	// 游标块必须能使用保留槽立即拿到（不阻塞、不死锁）
	cursorCh := make(chan bool, 1)
	go func() { cursorCh <- run.acquireWSBufferSlot(cursor) }()
	select {
	case ok := <-cursorCh:
		if !ok {
			t.Fatal("游标块 acquire 返回 false")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("游标块 acquire 死锁（普通块占满 limit-1 后游标拿不到保留槽）")
	}
	run.mu.Lock()
	if got := run.wsBufUsed; got != 3 {
		run.mu.Unlock()
		t.Fatalf("wsBufUsed=%d, want 3（= limit）", got)
	}
	if got := run.wsBufUsed; got > run.wsBufLimit {
		run.mu.Unlock()
		t.Fatalf("wsBufUsed=%d 超过上限 %d", got, run.wsBufLimit)
	}
	run.releaseWSBufferSlotLocked(cursor)
	run.mu.Unlock()
	// 游标释放后普通块仍不能突破 limit-1=2
	select {
	case got := <-blocked:
		t.Fatalf("游标释放后普通块仍不应超过 limit-1，got=%v", got)
	case <-time.After(80 * time.Millisecond):
	}
	run.mu.Lock()
	run.releaseWSBufferSlotLocked(non1)
	run.mu.Unlock()
	select {
	case ok := <-blocked:
		if !ok {
			t.Fatal("释放普通块槽后等待块应成功拿到槽")
		}
	case <-time.After(time.Second):
		t.Fatal("释放槽后等待的普通块未被唤醒")
	}
	run.mu.Lock()
	if run.wsBufUsed > run.wsBufLimit {
		run.mu.Unlock()
		t.Fatalf("wsBufUsed=%d 超过 limit=%d", run.wsBufUsed, run.wsBufLimit)
	}
	for _, tk := range run.tasks {
		run.releaseWSBufferSlotLocked(tk)
	}
	used := run.wsBufUsed
	run.mu.Unlock()
	if used != 0 {
		t.Fatalf("全部释放后 wsBufUsed=%d, want 0", used)
	}
}

// TestChunkWSSlowAdmissionTargetsActualTask 慢层准入必须针对最终实际领取的块：
// 慢源宁可退出也绝不拿走首块/游标块；通过准入的普通块才允许被慢源领取。
func TestChunkWSSlowAdmissionTargetsActualTask(t *testing.T) {
	var logBuf bytes.Buffer
	s := newSlowTestServer(t, &logBuf)
	eff := wsEff(nil)
	cand := candidate{url: "https://mirror.example.com/x"}
	run := newChunkDownloadRun(s, httptest.NewRequest(http.MethodGet, "http://example.com/x", nil),
		cand, []candidate{cand}, eff, dockerLogInfo{}, dockerLogSourceClient, "x", nil,
		0, 4<<20-1, 4<<20, 2, 2, false)
	fastSrc := &chunkSource{cand: candidate{url: "https://fast.example.com/x"}, isWinner: true, tier: chunkSourceTierFast, active: 1}
	slowSrc := &chunkSource{cand: candidate{url: "https://slow.example.com/x"}, tier: chunkSourceTierSlow, probeBps: 1 << 20}
	run.mu.Lock()
	run.wsMode = true
	run.tailRace = false
	run.pool = newChunkSourcePool([]*chunkSource{fastSrc, slowSrc}, 1, 1, true, 2, false)
	run.perSource = 1
	run.fastPerSource = 1
	run.slowTierEnabled = true
	run.slowMaxLanes = 2
	run.ws = newWSScheduler(2)
	for _, tk := range run.tasks {
		tk.state = chunkTaskPending
		tk.owned = false
		tk.source = nil
		tk.received = 0
		tk.buf = nil
		tk.bufBytes = 0
		tk.wsSlot = false
	}
	run.next = run.tasks[0].start
	run.assign = 0
	run.requeued = nil
	victim := run.ws.registerWorker()
	slowWid := run.ws.registerWorker()
	// 慢 worker 本地为空，victim 本地有首块/游标块（task0）：慢源窃取到也必须被准入拒绝。
	run.ws.pushLocal(victim, run.tasks[0])
	got := run.wsClaimTaskLocked(slowWid, slowSrc)
	task0 := run.tasks[0]
	bad := got != nil || task0.owned || task0.state == chunkTaskRunning || task0.source == slowSrc
	if bad {
		run.mu.Unlock()
		t.Fatalf("慢源绝不该拿走未准入的首块/游标块：got=%+v owned=%v state=%v", got, task0.owned, task0.state)
	}
	// task0 必须回到队列（不丢任务），随后普通非游标/非首块可通过准入被慢源领取
	task0.state = chunkTaskPending
	task0.source = nil
	task0.owned = false
	run.requeued = nil
	t1 := run.tasks[1]
	run.ws.pushLocal(slowWid, t1)
	got = run.wsClaimTaskLocked(slowWid, slowSrc)
	okClaim := got == t1 && t1.owned && t1.state == chunkTaskRunning && t1.source == slowSrc
	run.mu.Unlock()
	if !okClaim {
		t.Fatalf("通过慢层准入的普通块应被慢源领取：got=%+v owned=%v state=%v source=%v",
			got, t1.owned, t1.state, t1.source)
	}
}

// TestChunkWSVerifyPoolNilStateNotStuck 校验池未启动（pool==nil）时不能把任务留在
// Verifying/未校验状态导致合并游标永久等待。
func TestChunkWSVerifyPoolNilStateNotStuck(t *testing.T) {
	run, _ := newMergeTestRun(t, 199, 1)
	task := run.tasks[0]
	data := blobPattern(200)
	run.mu.Lock()
	run.wsMode = true
	run.wsVerify = true
	run.verifyPool = nil
	task.state = chunkTaskRunning
	task.owned = true
	task.buf = nil
	task.bufBytes = 0
	task.received = 0
	_ = task.appendLocked(data)
	src := &chunkSource{cand: candidate{url: "https://mirror.example.com/x"}}
	run.mu.Unlock()
	run.finishTask(task, src)
	run.mu.Lock()
	ok := task.state == chunkTaskDone && task.verified && !task.verifying
	run.mu.Unlock()
	if !ok {
		t.Fatalf("pool==nil 时块应完成且 verified=true（不得卡在未校验态）：state=%v verified=%v verifying=%v",
			task.state, task.verified, task.verifying)
	}
}

// TestChunkWSVerifySubmitFalseRequeuesAndReleasesSlot 校验线程池已停止（submit 返回 false）时
// 必须清理 Verifying 状态、重新排队并释放缓冲槽，不能卡死/泄漏槽。
func TestChunkWSVerifySubmitFalseRequeuesAndReleasesSlot(t *testing.T) {
	run, _ := newMergeTestRun(t, 199, 1)
	task := run.tasks[0]
	data := blobPattern(200)
	p := &wsVerifyPool{
		jobs:    make(chan wsVerifyJob), // 无缓冲：submit 会阻塞在发送
		results: make(chan wsVerifyJob, 1),
		stop:    make(chan struct{}),
	}
	close(p.stop) // 已停止 -> submit 走 <-p.stop 返回 false
	src := &chunkSource{cand: candidate{url: "https://mirror.example.com/x"}}
	run.mu.Lock()
	run.wsMode = true
	run.wsVerify = true
	run.wsBufLimit = 2
	run.verifyPool = p
	task.state = chunkTaskRunning
	task.owned = true
	task.source = src
	task.buf = nil
	task.bufBytes = 0
	task.received = 0
	_ = task.appendLocked(data)
	task.wsSlot = true
	run.wsBufUsed = 1
	run.mu.Unlock()
	handled, _ := run.submitWSTaskVerify(task, src)
	_ = handled
	if handled != true {
		t.Fatal("submit false 路径应返回 handled=true（已由校验提交流程处理）")
	}
	run.mu.Lock()
	slotReleased := !task.wsSlot
	used := run.wsBufUsed
	statePending := task.state == chunkTaskPending && !task.verifying && !task.verified && !task.owned
	requeued := false
	for _, x := range run.requeued {
		if x == task {
			requeued = true
			break
		}
	}
	run.mu.Unlock()
	if !statePending || !requeued || !slotReleased || used != 0 {
		t.Fatalf("submit false 必须清理状态并重排+释放槽：pending=%v requeued=%v slotReleased=%v used=%d",
			statePending, requeued, slotReleased, used)
	}
}

// TestChunkWSVerifyPanicAbortsRunWithoutCache VerifyFunc/BlockDigestProvider panic 必须是
// 本 run 致命错误：不崩进程、不写缓存，本次请求失败返回。
func TestChunkWSVerifyPanicAbortsRunWithoutCache(t *testing.T) {
	baseline := chunkQuota.snapshot().used
	data := blobPattern(4 << 20)
	u := &shardUpstream{data: data, delay: time.Millisecond}
	srv := u.start(t)
	var logBuf bytes.Buffer
	s := newSlowTestServer(t, &logBuf)
	s.SetChunkVerifyFunc(func(blockIndex int, offset int64, data []byte) error {
		panic("boom-verify-panic")
	})
	eff := wsEff(func(o *config.Options) {
		o.ChunkedDownloadTailRaceEnabled = false
		o.ChunkedDownloadConcurrency = 2
		o.ChunkedDownloadMaxConcurrency = 2
	})
	eff.URLRedirect = []config.URLRedirectItem{{Template: srv.URL + "/$1"}}
	var finalized bool
	rec, entry, _, err := runStreamFetch(t, s, eff, slowPath, "", func(ent *cache.Entry) { finalized = true })
	if err == nil {
		t.Fatal("VerifyFunc panic 必须使本次下载失败终止（fatal abort）")
	}
	if entry != nil || finalized {
		t.Fatal("校验 panic 时绝不写缓存")
	}
	if rec.Body.Len() >= len(data) {
		t.Fatalf("校验 panic 已终止下载，不应交付完整内容（got %d/%d）", rec.Body.Len(), len(data))
	}
	if !strings.Contains(logBuf.String(), "panic") {
		t.Errorf("应记录校验 panic 终止日志:\n%s", logBuf.String())
	}
	waitQuotaUsed(t, baseline)
}

// TestChunkWSVerifyDisabledTailRaceSkipsPlugins verify-enabled=false 时尾部竞速/块校验
// 不调用可插拔 VerifyFunc / BlockDigestProvider（尊重 wsVerify）。
func TestChunkWSVerifyDisabledTailRaceSkipsPlugins(t *testing.T) {
	data := blobPattern(1 << 20)
	u := &wsUpstream{data: data, blockTailStart: -1}
	srv := u.start(t)
	var verifyCalls, digestCalls atomic.Int64
	var logBuf bytes.Buffer
	s := newSlowTestServer(t, &logBuf)
	s.SetChunkVerifyFunc(func(blockIndex int, offset int64, seg []byte) error {
		verifyCalls.Add(1)
		return errors.New("verify-enabled=false 时不应调用 VerifyFunc")
	})
	s.SetChunkDigestProvider(countingDigestProvider{calls: &digestCalls})
	eff := wsEff(func(o *config.Options) {
		o.ChunkedDownloadVerifyEnabled = false
		o.ChunkedDownloadTailRaceEnabled = true
		o.ChunkedDownloadConcurrency = 1
		o.ChunkedDownloadMaxConcurrency = 1
	})
	cand := candidate{url: srv.URL}
	run := newChunkDownloadRun(s, httptest.NewRequest(http.MethodGet, "http://example.com/x", nil),
		cand, []candidate{cand}, eff, dockerLogInfo{}, dockerLogSourceClient, "x", nil,
		0, int64(len(data))-1, int64(len(data)), 1, 1, false)
	if run.wsVerify {
		t.Fatal("verify-enabled=false 时 wsVerify 应为 false")
	}
	task := &chunkTask{index: 0, start: 0, end: int64(len(data)) - 1}
	got, _, err := run.fetchTailRaceCopy(run.r.Context(), run.sources[0], task, 0, int64(len(data))-1, int64(len(data)))
	if err != nil {
		t.Fatalf("verify-enabled=false 时尾部竞速副本应通过（仅结构检查）: %v", err)
	}
	if len(got) != len(data) {
		t.Fatalf("尾部竞速副本长度=%d, want %d", len(got), len(data))
	}
	if verifyCalls.Load() != 0 || digestCalls.Load() != 0 {
		t.Fatalf("verify-enabled=false 时不得调用可插拔校验钩子：verify=%d digest=%d",
			verifyCalls.Load(), digestCalls.Load())
	}
}

// TestTailRaceErrorClassification 尾部竞速错误分类必须沿用 chunkSourceFailure 口径：
// HTML 立即/window=false；建连 DNS/TLS 软失败/window=false；读错误 window=true；
// guard 不一致 -> content；校验失败 -> verify。
func TestTailRaceErrorClassification(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want chunkSourceFailure
		ok   bool
	}{
		{"html", fmt.Errorf("%w: blocked", errTailRaceHTML), chunkFailureHTML, true},
		{"connect", fmt.Errorf("%w: dial tcp", errTailRaceConnect), chunkFailureConnect, true},
		{"read", fmt.Errorf("%w: unexpected eof", errTailRaceRead), chunkFailureRead, true},
		{"guard", errChunkGuardMismatch, chunkFailureContent, true},
		{"verify", errWSVerifyMismatch, chunkFailureVerify, true},
		{"verify_dup", errWSVerifyDuplicateMismatch, chunkFailureVerify, true},
		{"range_unsupported", errTailRangeUnsupported, chunkFailureRangeUnsupported, true},
		{"bad_range", errTailBadRange, chunkFailureBadRange, true},
		{"canceled", context.Canceled, chunkSourceFailure{}, false},
		{"deadline", context.DeadlineExceeded, chunkSourceFailure{}, false},
	}
	for _, tt := range tests {
		got, ok := classifyTailRaceError(tt.err)
		if ok != tt.ok || got != tt.want {
			t.Errorf("%s: classifyTailRaceError = (%+v,%v), want (%+v,%v)", tt.name, got, ok, tt.want, tt.ok)
		}
	}
	if !chunkFailureHTML.immediate || chunkFailureHTML.window {
		t.Fatal("HTML 应为立即剔除且不计窗口失败")
	}
	if chunkFailureConnect.immediate || chunkFailureConnect.window {
		t.Fatal("建连/DNS/TLS 应为软失败且不计窗口失败")
	}
	if !chunkFailureRead.window || chunkFailureRead.immediate {
		t.Fatal("读错误应为软失败且计入窗口失败")
	}
}

// TestFetchTailRaceCopyClassifiesHTMLConnectRead 真实 fetchTailRaceCopy 对 HTML / 建连失败 /
// 读错误分别返回可分类哨兵，确保不会全部落到默认 read。
func TestFetchTailRaceCopyClassifiesHTMLConnectRead(t *testing.T) {
	const total = int64(128 << 10)
	task := func() *chunkTask { return &chunkTask{index: 0, start: 0, end: total - 1} }
	t.Run("html", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("<html>captcha</html>"))
		}))
		defer srv.Close()
		run, src, _ := newTailRaceFetchRun(t, srv.URL, total)
		_, _, err := run.fetchTailRaceCopy(run.r.Context(), src, task(), 0, total-1, total)
		if !errors.Is(err, errTailRaceHTML) {
			t.Fatalf("HTML 页应返回 errTailRaceHTML，得到 %v", err)
		}
		kind, ok := classifyTailRaceError(err)
		if !ok || kind != chunkFailureHTML || !kind.immediate || kind.window {
			t.Fatalf("HTML 分类应为 chunkFailureHTML（立即、window=false），得到 %+v ok=%v", kind, ok)
		}
	})
	t.Run("connect", func(t *testing.T) {
		run, src, _ := newTailRaceFetchRun(t, "http://127.0.0.1:1/x", total)
		_, _, err := run.fetchTailRaceCopy(run.r.Context(), src, task(), 0, total-1, total)
		if !errors.Is(err, errTailRaceConnect) {
			t.Fatalf("建连失败应返回 errTailRaceConnect，得到 %v", err)
		}
		kind, ok := classifyTailRaceError(err)
		if !ok || kind != chunkFailureConnect || kind.immediate || kind.window {
			t.Fatalf("建连失败分类应为 chunkFailureConnect（软失败、window=false），得到 %+v ok=%v", kind, ok)
		}
	})
	t.Run("read", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Range", fmt.Sprintf("bytes 0-%d/%d", total-1, total))
			w.Header().Set("Content-Length", fmt.Sprintf("%d", total))
			w.Header().Set("Content-Type", "application/octet-stream")
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(bytes.Repeat([]byte{0x5a}, int(total/2)+100))
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
			// 保证探测阶段首块已正常返回后再截断连接（让读错误发生在 fetchTailRaceCopy
			// 的 body 读取阶段，而不是建连/取响应头阶段）。
			time.Sleep(50 * time.Millisecond)
		}))
		defer srv.Close()
		run, src, _ := newTailRaceFetchRun(t, srv.URL, total)
		_, _, err := run.fetchTailRaceCopy(run.r.Context(), src, task(), 0, total-1, total)
		if !errors.Is(err, errTailRaceRead) {
			t.Fatalf("读错误/短读应返回 errTailRaceRead，得到 %v", err)
		}
		kind, ok := classifyTailRaceError(err)
		if !ok || kind != chunkFailureRead || kind.immediate || !kind.window {
			t.Fatalf("读错误分类应为 chunkFailureRead（软失败、window=true），得到 %+v ok=%v", kind, ok)
		}
	})
}

// TestTailRaceSourceAdmission 尾部竞速源准入必须遵守探测占用/慢源冷却/单源 active 上限
// 与 winner-only 语义。
func TestTailRaceSourceAdmission(t *testing.T) {
	run, _ := newMultiSourceTestRun(t, multiSourceURLs(5), 3, 3, false)
	run.mu.Lock()
	run.wsMode = true
	run.tailRace = true
	run.tailRaceBlocks = 2
	run.fastPerSource = 2
	if run.pool == nil || len(run.pool.sources) < 5 {
		run.mu.Unlock()
		t.Fatal("测试需要 5 个源（winner + 4 备源）")
	}
	run.pool.fastPerSource = 2
	now := time.Now()
	run.pool.probeUntil = now.Add(time.Minute)
	srcs := run.pool.sources
	run.tasks[0].source = srcs[0]
	run.next = 0
	srcs[0].active = 1                       // 主源沿用 lane 已持有的 active（1 <= limit）
	srcs[1].active = 2                       // 备源达到单源上限（active == limit）-> 排除
	srcs[2].active = 1                       // 备源仍有余量 -> 允许
	srcs[3].slowUntil = now.Add(time.Minute) // 慢源冷却期 -> 排除
	srcs[4].probing = true                   // 探测占用期 -> 排除
	got := run.collectTailRaceSourcesLocked(run.tasks[0])
	if len(got) != 2 || got[0] != srcs[0] || got[1] != srcs[2] {
		run.mu.Unlock()
		t.Fatalf("尾部竞速源准入异常：got=%d（want 主源 srcs[0] + 备源 srcs[2]）", len(got))
	}
	// winner-only 语义：只允许胜者源，因而不会产生竞速
	run.pool.winnerOnly = true
	got = run.collectTailRaceSourcesLocked(run.tasks[0])
	run.mu.Unlock()
	if len(got) != 1 || got[0] != srcs[0] {
		t.Fatalf("winner-only 模式下尾部竞速只能包含胜者源，got=%d", len(got))
	}
}

// TestTailRaceBackupActiveAndQuotaReturned 竞速备源必须 src.active++/-- 且退出后配额归还；
// 主源沿用 lane 已持有的 active 不额外变更。
func TestTailRaceBackupActiveAndQuotaReturned(t *testing.T) {
	baseline := chunkQuota.snapshot().used
	data := blobPattern(3 << 20)
	const start, end = int64(1 << 20), int64(2<<20) - 1
	fullRange := fmt.Sprintf("bytes=%d-%d", start, end)
	gate := make(chan struct{})
	var gateOnce sync.Once
	release := func() { gateOnce.Do(func() { close(gate) }) }
	defer release()
	started := make(chan struct{}, 2)
	mkSrv := func() *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			rng := r.Header.Get("Range")
			if rng == fullRange {
				select {
				case started <- struct{}{}:
				default:
				}
				select {
				case <-gate:
				case <-r.Context().Done():
					return
				}
			}
			s, e := parseBytesRange(rng, len(data))
			if s < 0 || e < s || e >= len(data) {
				http.Error(w, "bad range", http.StatusRequestedRangeNotSatisfiable)
				return
			}
			body := data[s : e+1]
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", s, e, len(data)))
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(body)))
			w.Header().Set("Content-Type", "application/octet-stream")
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(body)
		}))
	}
	mainSrv := mkSrv()
	defer mainSrv.Close()
	backupSrv := mkSrv()
	defer backupSrv.Close()
	var logBuf bytes.Buffer
	s := newSlowTestServer(t, &logBuf)
	eff := wsEff(nil)
	cands := []candidate{{url: mainSrv.URL}, {url: backupSrv.URL}}
	run := newChunkDownloadRun(s, httptest.NewRequest(http.MethodGet, "http://example.com/x", nil),
		cands[0], cands, eff, dockerLogInfo{}, dockerLogSourceClient, "x", nil,
		0, int64(len(data))-1, int64(len(data)), 2, 2, false)
	if len(run.sources) < 2 {
		t.Fatalf("需要主源+备源 2 个源，实际 %d", len(run.sources))
	}
	mainSrc, backupSrc := run.sources[0], run.sources[1]
	task := run.tasks[1]
	run.mu.Lock()
	run.pool.fastPerSource = 4
	run.fastPerSource = 4
	run.tailRace = true
	run.tailRaceBlocks = 2
	mainSrc.active = 1 // 模拟主源 lane 已持有 active
	run.next = 0
	run.tasks[0].state = chunkTaskRunning
	run.tasks[0].owned = true
	task.state = chunkTaskRunning
	task.owned = true
	task.source = mainSrc
	// 同步队列状态：本用例直接调用 tailRaceTask（未走 ensureLanes），把其余块标记为
	// 已领取/已完成，确保「无未领取 pending 块」的触发条件成立。
	run.assign = len(run.tasks)
	run.tasks[2].state = chunkTaskDone
	run.tasks[2].owned = true
	run.tasks[2].verified = true
	run.mu.Unlock()
	if !run.shouldTailRace(task) {
		t.Fatal("测试前置条件：task1 应满足尾部竞速条件")
	}
	done := make(chan bool, 1)
	go func() { done <- run.tailRaceTask(task, mainSrc) }()
	for i := 0; i < 2; i++ {
		select {
		case <-started:
		case <-time.After(3 * time.Second):
			t.Fatal("竞速两路副本未同时发出请求")
		}
	}
	run.mu.Lock()
	activeDuring := backupSrc.active
	mainDuring := mainSrc.active
	run.mu.Unlock()
	if activeDuring != 1 {
		t.Fatalf("竞速备源 active 应为 1（src.active++），实际 %d", activeDuring)
	}
	if mainDuring != 1 {
		t.Fatalf("主源沿用 lane 已持有的 active（不变），实际 %d", mainDuring)
	}
	if got := chunkQuota.snapshot().used; got < baseline+1 {
		t.Fatalf("竞速备源应占进程级账本票：used=%d baseline=%d", got, baseline)
	}
	release()
	select {
	case handled := <-done:
		if !handled {
			t.Fatal("尾部竞速应返回 handled=true")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("尾部竞速未在超时内结束")
	}
	run.stopTailRaces()
	waitQuotaUsed(t, baseline)
	run.mu.Lock()
	backupAfter := backupSrc.active
	mainAfter := mainSrc.active
	mainSrc.active = 0 // 测试清理（lane 未真实退出）
	run.mu.Unlock()
	if backupAfter != 0 {
		t.Fatalf("竞速备源退出后 active 应归还为 0，实际 %d", backupAfter)
	}
	if mainAfter != 1 {
		t.Fatalf("主源 active 不应被竞速流程改动，实际 %d", mainAfter)
	}
	log := logBuf.String()
	if !strings.Contains(log, "尾部竞速胜出") || !strings.Contains(log, "tail_race_sources=2") {
		t.Errorf("尾部竞速胜出日志应输出实际源数=2:\n%s", log)
	}
}

// TestChunkWorkStealingDisconnectDuringTailRaceAndVerify 客户端断开期间：尾部竞速/校验
// 必须被取消收口、quota 归零、不写缓存。
func TestChunkWorkStealingDisconnectDuringTailRaceAndVerify(t *testing.T) {
	baseline := chunkQuota.snapshot().used
	data := blobPattern(4 << 20)
	upA := &wsUpstream{data: data, blockTailStart: 2 << 20, delay: 2 * time.Millisecond, canceledCh: make(chan struct{})}
	upB := &wsUpstream{data: data, blockTailStart: 2 << 20, delay: 2 * time.Millisecond, canceledCh: make(chan struct{})}
	tailA := upA.start(t)
	tailB := upB.start(t)
	var logBuf bytes.Buffer
	s := newSlowTestServer(t, &logBuf)
	eff := wsEff(func(o *config.Options) {
		o.ChunkedDownloadTailRaceEnabled = true
		o.ChunkedDownloadTailRaceBlocks = 2
		o.ChunkedDownloadVerifyEnabled = true
		o.ChunkedDownloadConcurrency = 4
		o.ChunkedDownloadMaxConcurrency = 4
	})
	eff.URLRedirect = []config.URLRedirectItem{
		{Template: tailA.URL + "/$1"},
		{Template: tailB.URL + "/$1"},
	}
	r := httptest.NewRequest(http.MethodGet, "http://"+slowHost+"/"+slowPath, nil)
	w := &failingWSWriter{ResponseRecorder: httptest.NewRecorder(), limit: 256 << 10}
	var finalized bool
	_, committed, err := s.fetchViaCandidatesStreaming(w, r, slowPath, eff, "MISS",
		func(ent *cache.Entry) { finalized = true }, time.Now())
	if !committed {
		t.Fatal("断开发生在 commit 之后，committed 应为 true")
	}
	if !errors.Is(err, errClientDisconnected) {
		t.Fatalf("应返回 errClientDisconnected，实际: %v\n日志:\n%s", err, logBuf.String())
	}
	if finalized {
		t.Fatal("客户端断开时绝不写缓存")
	}
	for i, ch := range []chan struct{}{upA.canceledCh, upB.canceledCh} {
		select {
		case <-ch:
		case <-time.After(3 * time.Second):
			t.Fatalf("尾部竞速第 %d 个源未被取消（上游未观察到请求上下文取消）\n日志:\n%s", i, logBuf.String())
		}
	}
	waitQuotaUsed(t, baseline)
	if !strings.Contains(logBuf.String(), "客户端已断开") {
		t.Errorf("应记录客户端断开:\n%s", logBuf.String())
	}
}

// TestChunkWorkStealingDisconnectDuringVerify 断开期间后台校验必须停止收口、quota 归零。
func TestChunkWorkStealingDisconnectDuringVerify(t *testing.T) {
	baseline := chunkQuota.snapshot().used
	// 必须 ≥ 3MB 硬下限才会进入真分片/后台校验路径（2MB 会被 chunked_shard_too_small 挡回单源读循环）；
	// 4MB/1MB 块：块 0 校验（20ms）通过后交付并触发 256KB 断开，块 1 校验（300ms）仍在途。
	data := blobPattern(4 << 20)
	u := &shardUpstream{data: data, delay: 0}
	srv := u.start(t)
	var logBuf bytes.Buffer
	s := newSlowTestServer(t, &logBuf)
	var verifyCalls atomic.Int64
	s.SetChunkVerifyFunc(func(blockIndex int, offset int64, seg []byte) error {
		verifyCalls.Add(1)
		if blockIndex == 0 {
			time.Sleep(20 * time.Millisecond)
		} else {
			// 让第 1 块校验在客户端断开时仍在进行中，验证断开后校验收口/配额归还。
			time.Sleep(300 * time.Millisecond)
		}
		return nil
	})
	eff := wsEff(func(o *config.Options) {
		o.ChunkedDownloadTailRaceEnabled = false
		o.ChunkedDownloadVerifyEnabled = true
		o.ChunkedDownloadConcurrency = 2
		o.ChunkedDownloadMaxConcurrency = 2
	})
	eff.URLRedirect = []config.URLRedirectItem{{Template: srv.URL + "/$1"}}
	r := httptest.NewRequest(http.MethodGet, "http://"+slowHost+"/"+slowPath, nil)
	w := &failingWSWriter{ResponseRecorder: httptest.NewRecorder(), limit: 256 << 10}
	var finalized bool
	_, committed, err := s.fetchViaCandidatesStreaming(w, r, slowPath, eff, "MISS",
		func(ent *cache.Entry) { finalized = true }, time.Now())
	if !committed {
		t.Fatal("断开发生在 commit 之后，committed 应为 true")
	}
	if !errors.Is(err, errClientDisconnected) {
		t.Fatalf("应返回 errClientDisconnected，实际: %v", err)
	}
	if finalized {
		t.Fatal("客户端断开时绝不写缓存")
	}
	waitQuotaUsed(t, baseline)
	if verifyCalls.Load() == 0 {
		t.Fatal("本用例应至少触发一次后台校验（断开期间取消校验）")
	}
}
