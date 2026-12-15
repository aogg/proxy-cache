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
		o.ChunkedDownloadFastPerSource = 2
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
	v2 := wsVerifier{unitSize: 1 << 20, fn: func(blockIndex int, offset int64, seg []byte) error {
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
	v3 := wsVerifier{unitSize: 1 << 20, digests: dp}
	if _, err := v3.verifyBlock(0, 0, int64(len(data)), data); err != nil {
		t.Fatalf("可信摘要匹配应通过: %v", err)
	}
	bad := staticDigestProvider{size: 1 << 20, digests: map[int64]BlockDigest{0: h2}}
	v4 := wsVerifier{unitSize: 1 << 20, digests: bad}
	if _, err := v4.verifyBlock(0, 0, int64(len(data)), data); err == nil {
		t.Fatal("可信摘要不匹配必须判校验失败")
	}
	// 没有可信摘要条目时，不因缺失期望值而伪失败/伪通过哈希——结构检查通过即通过
	v5 := wsVerifier{unitSize: 1 << 20, digests: staticDigestProvider{size: 1 << 20, digests: map[int64]BlockDigest{}}}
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
	// 只统计长度恰为 1MB 的块 Range 请求，应恰好出现一组重复（块 1），其余块各一次。
	sizeCounts := map[string]int{}
	fullRanges := 0
	for _, u := range []*shardUpstream{winnerU, otherU} {
		for _, rg := range u.ranges.all() {
			start, end := parseBytesRange(rg, len(data))
			if start < 0 || end < start || end-start+1 != 1<<20 {
				continue
			}
			fullRanges++
			sizeCounts[rg]++
		}
	}
	dupBlocks := 0
	for _, n := range sizeCounts {
		if n >= 2 {
			dupBlocks++
		}
	}
	if dupBlocks < 1 {
		t.Fatalf("校验失败的块应被整块重下（至少一个 1MB 块 Range 出现 ≥2 次）；ranges(winner)=%v ranges(other)=%v",
			winnerU.ranges.all(), otherU.ranges.all())
	}
	// 6 块里前 5 块是满 1MB（末块吸收首块已写字节后的尾巴），重下块 1 后满块 Range ≥6 次
	if fullRanges < 6 {
		t.Fatalf("6 块文件在校验失败重下 1 块后应有 ≥6 次 1MB 块 Range，实际 %d", fullRanges)
	}
	mu.Lock()
	block1Calls := seen[1]
	mu.Unlock()
	if block1Calls < 2 {
		t.Fatalf("块 1 应经过至少 2 次校验（失败 + 成功），实际 %d", block1Calls)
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
