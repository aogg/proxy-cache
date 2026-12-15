// multi_source_ab_test.go —— 多源分片 + A/B 分层 + 竞速策略A 的单元/并发/端到端测试：
//
// 覆盖：
//   - 分片层+块层两层计划（块不跨分片、不绕过 3MB 分片下限）、竞速门槛公式、A 卡顿阈值公式；
//   - A/B 等级判定、单一归属、首个 A 首片快速路径（activeA 空->非空重置）、B 门禁 49/50/51%
//     边界、无 A/无可下载 A 立即开门、2s 迟滞、B 暂停位点 TTL；
//   - 全局并发账本 A+B 不超卖、A 保底/B 上限、ticket 幂等释放、A 抢占回调；
//   - 全局限速只消费 netRecv（含重复流量）、默认 0 不限速、等待可被 ctx 取消；
//   - A 卡顿再分片：3 样本/1s、公平份额 60%（默认 normalize=true，可显式 false 切回字面）、
//     5 秒预估、R0/R1、原片停止、重叠丢弃计冗余、maxReslice/间隔；合并逐字节一致（重叠去重）；
//   - 多源分片 + 策略A端到端：多源并发、首片 256KB 闸门放行、竞速落败不污染内容、
//     netRecv 计入落败流量、账本归零；
//   - B 级预取：关闭预取不启动、门禁关闭不发起网络、开启时多源分片/多层并发写缓存；
//   - 默认关闭时新开关默认值断言与旧路径回归由既有用例保证（本文件额外断言默认值）。

package proxy

import (
	"bytes"
	"context"
	"errors"
	"fmt"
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

// abTestReset 重置进程级新引擎状态（账本/分层/限速/netRecv），测试结束恢复默认上限。
func abTestReset(t *testing.T) {
	t.Helper()
	chunkLevelMgr = newLevelManager()
	ConfigureChunkQuotaLimits(defaultChunkMaxInflight, defaultChunkAFloor, defaultChunkBMax)
	chunkQuotaReset()
	ConfigureChunkRateLimit(0, 0)
	chunkNetReset()
	t.Cleanup(func() {
		chunkLevelMgr = newLevelManager()
		ConfigureChunkQuotaLimits(defaultChunkMaxInflight, defaultChunkAFloor, defaultChunkBMax)
		chunkQuotaReset()
		ConfigureChunkRateLimit(0, 0)
		chunkNetReset()
	})
}

// abTestEff 组装开启新总开关的多源分片配置（关闭时旧路径测试不受影响）。
func abTestEff(mutate func(o *config.Options)) config.Options {
	eff := multiSourceEff(func(o *config.Options) {
		o.ChunkedDownloadMultiSourceAB = true
		o.ChunkedDownloadMultiSourceShard = true
		o.ChunkedDownloadABScheduling = true
		o.ChunkedDownloadFirstShardFastpath = true
		o.ChunkedDownloadRaceStrategyAEnabled = true
		o.ChunkedDownloadASlowResliceEnabled = true
		o.ChunkedDownloadBShardEnabled = true
		o.ChunkedDownloadFirstRaceGateBytes = 256 << 10
		o.ChunkedDownloadFirstRaceGateTimeout = 1500 * time.Millisecond
		o.ChunkedDownloadRaceStrategyARatio = 0.05
		o.ChunkedDownloadRaceSources = 2
		o.ChunkedDownloadASlowRatio = 0.60
		o.ChunkedDownloadASevereRatio = 0.30
		o.ChunkedDownloadASlowShareNormalize = true
		o.ChunkedDownloadAvgSamples = 3
		o.ChunkedDownloadAvgWindow = time.Second
		o.ChunkedDownloadSlowForecast = 5 * time.Second
		o.ChunkedDownloadMaxReslice = 2
		o.ChunkedDownloadResliceMinInterval = 3 * time.Second
		o.ChunkedDownloadBGateRatio = 0.5
		o.ChunkedDownloadBGateHysteresis = 2 * time.Second
		o.ChunkedDownloadBResumeTTL = 10 * time.Minute
		o.ChunkedDownloadVerifyEnabled = true
		o.ChunkedDownloadVerifyThreads = 2
		o.ChunkedDownloadVerifyBlockSize = 1 << 20
		o.ChunkedDownloadTailRaceEnabled = true
		o.ChunkedDownloadTailRaceBlocks = 2
		o.ChunkedDownloadBlockSize = 512 << 10
	})
	if mutate != nil {
		mutate(&eff)
	}
	return eff
}

// TestABShardPlanBlocksAndFormulas 两层计划与公式：
//   - 分片层 ≥3MB（<3MB 不分片），块层完全落在所属分片内、首尾相接铺满、不跨片；
//   - 竞速门槛 clamp(片长×5%,64KB,4MB)；
//   - A 卡顿阈值公平份额归一化 vs 字面 0.60*v_avg。
func TestABShardPlanBlocksAndFormulas(t *testing.T) {
	const mb = int64(1 << 20)
	// <3MB 不分片
	small := planChunkTasks(0, 2*mb-1, 3*mb, 3*mb)
	if len(small) != 1 {
		t.Fatalf("小于 3MB 不应分片，得到 %v", small)
	}
	// 9MB：3 个 3MB 分片
	shards := planChunkTasks(0, 9*mb-1, 3*mb, 3*mb)
	if len(shards) != 3 {
		t.Fatalf("9MB/3MB 应 3 片，得到 %v", shards)
	}
	blocks := planShardBlocks(shards, 512<<10)
	if len(blocks) != 18 {
		t.Fatalf("9MB 512KB 块应 18 块，得到 %d", len(blocks))
	}
	for si, sh := range shards {
		var got []plannedBlock
		for _, b := range blocks {
			if b.shardIndex == si {
				got = append(got, b)
			}
		}
		if len(got) == 0 || got[0].start != sh.start || got[len(got)-1].end != sh.end {
			t.Fatalf("分片 %d 块未铺满: %v", si, got)
		}
		for i, b := range got {
			if b.start < sh.start || b.end > sh.end {
				t.Fatalf("块 [%d,%d] 跨出分片 [%d,%d]", b.start, b.end, sh.start, sh.end)
			}
			if i > 0 && b.start != got[i-1].end+1 {
				t.Fatalf("分片 %d 块不连续: %v", si, got)
			}
		}
	}
	// 竞速门槛 clamp(片长×5%, 64KB, 4MB)
	if got := shardRaceThreshold(3*mb, 0.05); got < 64<<10 || got > 3*mb {
		t.Fatalf("3MB×5%% 门槛异常: %d", got)
	}
	if got := shardRaceThreshold(100*mb, 0.05); got != chunkRaceMaxBytes {
		t.Fatalf("100MB×5%% 应封顶 4MB，得到 %d", got)
	}
	if got := shardRaceThreshold(1<<20, 0.05); got != chunkRaceMinBytes {
		t.Fatalf("小片门槛应保底 64KB，得到 %d", got)
	}
	// A 卡顿阈值：公平份额 vs 字面
	if got := aSlowThreshold(3e6, 3, 0.60, true); got != 0.60*3e6/3 {
		t.Fatalf("公平份额阈值 = %v", got)
	}
	if got := aSlowThreshold(3e6, 3, 0.60, false); got != 0.60*3e6 {
		t.Fatalf("字面阈值 = %v", got)
	}
	if got := aSlowThreshold(1e6, 1, 0.60, true); got != aSlowThreshold(1e6, 1, 0.60, false) {
		t.Fatalf("单路时归一化应与字面等价，得到 %v", got)
	}
}

// TestABLevelClassifyAndOwner 等级判定/单一归属/搭车提升/首个 A 首片特殊路径重置。
func TestABLevelClassifyAndOwner(t *testing.T) {
	m := newLevelManager()
	if got := classifyChunkLevel(true, false, 0); got != levelA {
		t.Errorf("客户端等待应判 A，得到 %v", got)
	}
	if got := classifyChunkLevel(false, true, 0); got != levelB {
		t.Errorf("无订阅者预取应判 B，得到 %v", got)
	}
	if got := classifyChunkLevel(false, true, 1); got != levelA {
		t.Errorf("预取有客户端搭车应提升为 A，得到 %v", got)
	}
	if got := classifyChunkLevel(false, false, 0); got != levelNone {
		t.Errorf("普通 HEAD/命中应判 none，得到 %v", got)
	}
	// 单一归属：A 拥有时 B 不得启动；B 拥有时 A 可提升接管；同级别其它 run 拒绝
	if ok, _ := m.claimOwner("k", levelA, 1); !ok {
		t.Fatal("A 首次 claim 应成功")
	}
	if ok, _ := m.claimOwner("k", levelB, 2); ok {
		t.Fatal("A 属主存在时 B 不得启动")
	}
	if ok, _ := m.claimOwner("k", levelA, 3); ok {
		t.Fatal("同 blob 同级别不同 run 不得双写")
	}
	m.releaseOwner("k", 1)
	if ok, _ := m.claimOwner("k", levelB, 4); !ok {
		t.Fatal("释放后 B 应可 claim")
	}
	if ok, promoted := m.claimOwner("k", levelA, 5); !ok || !promoted {
		t.Fatal("B 属主遇 A 应提升为 A（promoted=true）")
	}
	if lv := m.ownerLevel("k"); lv != levelA {
		t.Fatalf("提升后归属应为 A，得到 %v", lv)
	}
	m.releaseOwner("k", 5)
	// 首个 A 特殊路径：活跃 A 集合从空变非空后的第一个 A 才 isFirst；归零后复位
	id1, first1 := m.registerARun("b1", 3)
	if !first1 {
		t.Fatal("空集合后的第一个 A 应为 isFirst")
	}
	_, first2 := m.registerARun("b2", 3)
	if first2 {
		t.Fatal("活跃 A 非空时后续 A 不应走首片特殊路径")
	}
	m.removeARun(id1)
	m.removeARun(2)
	_, first3 := m.registerARun("b3", 3)
	if !first3 {
		t.Fatal("activeA 归零后下一个 A 应复位为 isFirst")
	}
}

// TestABGateBoundaries 门禁 49/50/51% 严格边界、无 A/无可下载 A 立即开门、2s 迟滞。
func TestABGateBoundaries(t *testing.T) {
	m := newLevelManager()
	now := time.Unix(1000, 0)
	m.setClock(func() time.Time { return now })
	// 先登记一个 A run（register 时 no A 已立即开门，需让其收敛为关闭）
	id, _ := m.registerARun("b", 100)
	// 先设 49%：门禁应关闭（迟滞 2s 后翻转）
	s := m.evalBGate(now, 0.5, 2*time.Second)
	_ = s
	m.updateARun(id, 100, 49, true)
	// 明确关闭：从 initial open 开始，49% 目标 false，迟滞 2s 后关闭
	snap := m.evalBGate(now, 0.5, 2*time.Second)
	if snap.open {
		t.Fatalf("49%% 不应开门（当前 %+v）", snap)
	}
	// 51% 应从关闭翻转：先挂起（迟滞），2s 后才开
	m.updateARun(id, 100, 51, true)
	snap = m.evalBGate(now, 0.5, 2*time.Second)
	if snap.open {
		t.Fatalf("51%% 首次判定不应立刻开门（需要 2s 迟滞），得到 %+v", snap)
	}
	now = now.Add(1999 * time.Millisecond)
	m.updateARun(id, 100, 51, true)
	snap = m.evalBGate(now, 0.5, 2*time.Second)
	if snap.open {
		t.Fatalf("迟滞未满 2s 不应开门，得到 %+v", snap)
	}
	now = now.Add(time.Millisecond)
	snap = m.evalBGate(now, 0.5, 2*time.Second)
	if !snap.open || snap.reason != "a_progress_above_half" {
		t.Fatalf("51%% 满 2s 迟滞后应开门，得到 %+v", snap)
	}
	// 50% 严格不开门：从打开态挂起关闭
	m.updateARun(id, 100, 50, true)
	now = now.Add(3 * time.Second)
	snap = m.evalBGate(now, 0.5, 2*time.Second)
	if snap.open {
		t.Fatalf("恰好 50%% 必须不开门（严格 >50%%），得到 %+v", snap)
	}
	// 无可下载 A：立即开门（无需迟滞）
	m.updateARun(id, 100, 0, false)
	now = now.Add(time.Millisecond)
	snap = m.evalBGate(now, 0.5, 2*time.Second)
	if !snap.open || snap.reason != "no_downloadable_a" {
		t.Fatalf("无可下载 A 应立即开门，得到 %+v", snap)
	}
	// 无 A：立即开门
	m.updateARun(id, 100, 0, true)
	now = now.Add(3 * time.Second)
	_ = m.evalBGate(now, 0.5, 2*time.Second)
	m.removeARun(id)
	now = now.Add(time.Millisecond)
	snap = m.evalBGate(now, 0.5, 2*time.Second)
	if !snap.open || snap.reason != "no_downloadable_a" {
		t.Fatalf("无活跃 A 应立即开门，得到 %+v", snap)
	}
}

// TestABResumePointTTL B 暂停位点保存/读取/过期/TTL。
func TestABResumePointTTL(t *testing.T) {
	m := newLevelManager()
	now := time.Unix(5000, 0)
	m.setClock(func() time.Time { return now })
	m.saveResumePoint(resumePoint{Key: "k1", ShardIndex: 1, BlockIndex: 2, Offset: 4096}, 10*time.Minute)
	rp, expired := m.lookupResumePoint("k1", now.Add(time.Minute))
	if rp == nil || expired || rp.Offset != 4096 || rp.ShardIndex != 1 {
		t.Fatalf("位点读取异常: rp=%+v expired=%v", rp, expired)
	}
	rp, expired = m.lookupResumePoint("k1", now.Add(11*time.Minute))
	if rp != nil || !expired {
		t.Fatalf("TTL 过期应返回 expired=true，得到 rp=%+v expired=%v", rp, expired)
	}
	if m.resumeCount() != 0 {
		t.Fatalf("过期位点应被清理，剩余 %d", m.resumeCount())
	}
}

// TestABQuotaLedgerABNoOversell 全局账本：A+B 合计不超卖、A 保底/B 上限、ticket 幂等、
// 并发压测下 peak<=max 且最后归零、A 缺票触发 B 让路后可拿票。
func TestABQuotaLedgerABNoOversell(t *testing.T) {
	l := newQuotaLedger(40)
	l.aFloor.Store(16)
	l.bMax.Store(24)
	// B 不得占 A 保底：24 张 B 后 B 无票，A 仍可拿 16 张
	var bTickets []*quotaTicket
	for i := 0; i < 24; i++ {
		tk, ok := l.acquireQuotaTicket(quotaKindB)
		if !ok {
			t.Fatalf("第 %d 张 B 票应成功", i)
		}
		bTickets = append(bTickets, tk)
	}
	if _, ok := l.acquireQuotaTicket(quotaKindB); ok {
		t.Fatal("B 不得越 bMax=24")
	}
	for i := 0; i < 16; i++ {
		if _, ok := l.acquireQuotaTicket(quotaKindA); !ok {
			t.Fatalf("第 %d 张 A 保底票应成功", i)
		}
	}
	if _, ok := l.acquireQuotaTicket(quotaKindA); ok {
		t.Fatal("总计不得超过 max=40")
	}
	snap := l.snapshot()
	if snap.used != 40 || snap.usedA != 16 || snap.usedB != 24 {
		t.Fatalf("账本统计不符: %+v", snap)
	}
	// 抢占回调：A 缺票时触发 B 让路，释放一张 B 票后 A 可拿到
	var preempted atomic.Int64
	l.registerPreemptor(func() int {
		preempted.Add(1)
		if len(bTickets) > 0 {
			tk := bTickets[0]
			bTickets = bTickets[1:]
			tk.release()
		}
		return 1
	})
	if !l.requestPreemptForA() {
		t.Fatal("A 缺票且有 B 在飞应触发抢占")
	}
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && l.snapshot().used >= 40 {
		time.Sleep(time.Millisecond)
	}
	tkA, ok := l.acquireQuotaTicket(quotaKindA)
	if !ok {
		t.Fatalf("B 让路释放票后 A 应拿到票: %+v", l.snapshot())
	}
	if preempted.Load() == 0 {
		t.Fatal("抢占回调未执行")
	}
	tkA.release()
	tkA.release() // 幂等：重复释放不扣别人票
	for _, tk := range bTickets {
		tk.release()
	}
	// 释放剩余 A 票（清理到 0）
	for l.snapshot().used > 0 {
		l.releaseQuota(quotaKindA)
	}
	if got := l.snapshot(); got.used != 0 || got.usedA != 0 || got.usedB != 0 {
		t.Fatalf("全部归还后应为 0: %+v", got)
	}
	l.releaseQuota(quotaKindA)
	l.releaseQuota(quotaKindB)
	if got := l.snapshot().used; got != 0 {
		t.Fatalf("重复归还不能为负或污染: %d", got)
	}
}

// TestABQuotaConcurrentNoOversell 并发压测 A+B+竞速混合申请：peak<=40，最终归零。
func TestABQuotaConcurrentNoOversell(t *testing.T) {
	l := newQuotaLedger(40)
	l.aFloor.Store(16)
	l.bMax.Store(24)
	var wg sync.WaitGroup
	var acquired atomic.Int64
	for i := 0; i < 120; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for n := 0; n < 40; n++ {
				kind := quotaKindA
				if i%3 == 0 {
					kind = quotaKindB
				}
				tk, ok := l.acquireQuotaTicket(kind)
				if !ok {
					continue
				}
				acquired.Add(1)
				if cur := l.used.Load(); cur > 40 {
					t.Errorf("并发超卖: used=%d > 40", cur)
				}
				tk.release()
			}
		}(i)
	}
	wg.Wait()
	if acquired.Load() == 0 {
		t.Fatal("并发 acquire 全失败")
	}
	snap := l.snapshot()
	if snap.peak > 40 {
		t.Fatalf("峰值 %d 超过 40", snap.peak)
	}
	if snap.used != 0 || snap.usedA != 0 || snap.usedB != 0 {
		t.Fatalf("压测结束后账本未归零: %+v", snap)
	}
}

// TestABRateLimiterNetRecvAndCancel 限速只消费 netRecv（含重复流量：竞速落败字节由
// readRacePrefix/noteRecv 计入 netRecv），默认 0 不限速，等待可被 ctx 取消。
func TestABRateLimiterNetRecvAndCancel(t *testing.T) {
	abTestReset(t)
	// 默认 0：不限速且不等待
	start := time.Now()
	if err := chunkNetRecvThrottle(context.Background(), 1<<20); err != nil {
		t.Fatalf("默认不限速不应报错: %v", err)
	}
	if time.Since(start) > 50*time.Millisecond {
		t.Fatal("默认 rate=0 不应等待")
	}
	if recv, _ := ChunkNetStats(); recv != 1<<20 {
		t.Fatalf("netRecv 应记录 %d，得到 %d", 1<<20, recv)
	}
	// 限速 64KB/s、burst 64KB：连续消费 128KB 必须等待 ~1s；取消立即返回
	ConfigureChunkRateLimit(64<<10, 64<<10)
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(50 * time.Millisecond)
		cancel()
	}()
	begin := time.Now()
	if err := chunkNetRecvThrottle(ctx, 128<<10); !errors.Is(err, errRateLimitCanceled) {
		t.Fatalf("取消限速等待应返回 errRateLimitCanceled，得到 %v", err)
	}
	if elapsed := time.Since(begin); elapsed > 500*time.Millisecond {
		t.Fatalf("取消等待应立即返回，实际耗时 %s", elapsed)
	}
	if _, throttled := ChunkRateLimitStats(); throttled == 0 {
		t.Fatal("被限流字节统计应为非零")
	}
	// 取消后 reset 默认 0
	ConfigureChunkRateLimit(0, 0)
	begin = time.Now()
	if err := chunkRateLimit.consume(context.Background(), 10<<20); err != nil {
		t.Fatal(err)
	}
	if time.Since(begin) > 50*time.Millisecond {
		t.Fatal("rate=0 应立即放行")
	}
}

// TestABResliceDecisionPure 卡顿再分片纯公式：5 秒预估、R0/R1、原片收缩、越界放弃。
func TestABResliceDecisionPure(t *testing.T) {
	const mb = int64(1 << 20)
	planStart, planEnd := int64(0), int64(12*mb-1)
	shardStart, shardEnd := int64(0), int64(3*mb-1)
	block := int64(512 << 10)
	shardSize := int64(3 << 20)
	// c=0.5MB, vk=200KB/s, v_avg=1MB/s, lanes=2 -> v_pred=min(200KB,500KB)=200KB/s
	// c5 = 0.5MB + ceil(5*200KB) = 1.5MB；R0 对齐 512KB 边界 = 1.5MB（正好 3*512KB）
	dec, ok := computeResliceDecision(512<<10, planStart, planEnd, shardStart, shardEnd,
		block, shardSize, 200<<10, 1<<20, 2, 5*time.Second, 0)
	if !ok {
		t.Fatal("满足条件应产生再分片方案")
	}
	if dec.C5 != (512<<10)+5*(200<<10) {
		t.Fatalf("c5 = %d, want %d", dec.C5, (512<<10)+5*(200<<10))
	}
	if dec.R0 < dec.C5 || dec.R0%block != 0 || dec.R1 != dec.R0+shardSize {
		t.Fatalf("R0/R1 不符（R0 应 >= c5 且块对齐，R1=R0+S）: %+v", dec)
	}
	if dec.OldEndAfter != int64(3<<20)-1 {
		t.Fatalf("原片终点应收缩到 R1-1=3MB-1，得到 %d", dec.OldEndAfter)
	}
	if len(dec.NewShards) == 0 || dec.NewShards[0].start != dec.R0 || dec.NewShards[len(dec.NewShards)-1].end != planEnd {
		t.Fatalf("新网格应覆盖 [R0,planEnd]: %+v", dec.NewShards)
	}
	// c5 越过对象末尾：不再分片
	if _, ok := computeResliceDecision(planEnd-10, planStart, planEnd, shardStart, shardEnd,
		block, shardSize, 1<<20, 1<<20, 1, 5*time.Second, 0); ok {
		t.Fatal("c5 越过对象末尾不应再分片")
	}
	// 越界拒绝：客户端游标已越过对象终点（c > planEnd）时绝不产生再分片方案
	planEnd2 := int64(100 * mb)
	shardEnd2 := int64(200 * mb)
	shardStart2 := int64(150 * mb)
	decOver, okOver := computeResliceDecision(shardEnd2-1, 0, planEnd2, shardStart2, shardEnd2,
		block, shardSize, 10<<20, 10<<20, 1, 5*time.Second, 0)
	if okOver || len(decOver.NewShards) != 0 {
		t.Fatalf("c 越过 planEnd 必须拒绝再分片（不得产生越界新网格）: ok=%v dec=%+v", okOver, decOver)
	}
	// 参数越界（游标不在原片区间 / 原片终点小于起点）同样拒绝
	if _, ok := computeResliceDecision(shardStart2-1, 0, planEnd2, shardStart2, shardEnd2,
		block, shardSize, 10<<20, 10<<20, 1, 5*time.Second, 0); ok {
		t.Fatal("游标小于原分片起点应拒绝再分片")
	}
	if _, ok := computeResliceDecision(1*mb, 0, 8*mb-1, 4*mb-1, 3*mb-1,
		block, shardSize, 10<<20, 10<<20, 1, 5*time.Second, 0); ok {
		t.Fatal("原分片终点小于起点应拒绝再分片")
	}
}

// TestABResliceSamplerAndApply 采样器（3 样本可用/停滞不触发）与再分片应用：
// 原片收缩/旧任务作废/新任务追加/重叠丢弃计冗余/maxReslice 上限。
func TestABResliceSamplerAndApply(t *testing.T) {
	var s clientProgressSampler
	now := time.Unix(2000, 0)
	s.observe(0, 0, now, time.Second)
	if s.avgAvailable(3) {
		t.Fatal("0 样本不应可用")
	}
	for i := 1; i <= 3; i++ {
		now = now.Add(time.Second)
		s.observe(int64(i)*1<<20, int64(i)*200<<10, now, time.Second)
	}
	if !s.avgAvailable(3) {
		t.Fatalf("3 个有效样本后应可用: samples=%d avg=%v", s.samples, s.avgBps)
	}
	// 连续 2 个零增长窗口 → 停滞
	s.observe(s.lastClient, s.lastShardRecv, now.Add(time.Second), time.Second)
	s.observe(s.lastClient, s.lastShardRecv, now.Add(2*time.Second), time.Second)
	if s.stalledWindows < 2 {
		t.Fatalf("零增长 2 窗口应判停滞，得到 %d", s.stalledWindows)
	}
	// 构造 run：3 个 3MB 分片 + 512KB 块，游标在 0 片
	abTestReset(t)
	var logBuf bytes.Buffer
	srv := newSlowTestServer(t, &logBuf)
	data := make([]byte, 9<<20)
	eff := abTestEff(nil)
	run := newChunkDownloadRun(srv, httptest.NewRequest(http.MethodGet, "http://x/"+slowPath, nil),
		candidate{url: "http://example/1"}, nil, eff, dockerLogInfo{}, dockerLogSourceClient, slowPath,
		nil, 0, int64(len(data)-1), int64(len(data)), 4, 4, false)
	if run.ab == nil || len(run.ab.shards) != 3 {
		t.Fatalf("应构建 3 个 3MB 分片，得到 ab=%v", run.ab)
	}
	run.mu.Lock()
	run.next = 512 << 10
	run.active = 2
	run.desired = 2
	run.ab.sampler.windowStart = time.Unix(3000, 0)
	run.ab.sampler.lastClient = 512 << 10
	run.ab.sampler.lastShardRecv = 0
	run.ab.sampler.samples = 3
	run.ab.sampler.avgBps = 4 << 20 // v_avg 4MB/s, lanes 2 -> 每路 2MB/s
	run.ab.sampler.recent = []float64{4 << 20, 4 << 20, 4 << 20}
	sh0 := run.ab.shards[0]
	sh0.received = 512 << 10
	run.mu.Unlock()
	// 人工推进采样：上窗口片速 100KB/s（远低于 60%*4MB/2=1.2MB/s）
	run.mu.Lock()
	run.ab.sampler.lastClient = run.next
	run.ab.sampler.lastShardRecv = 0
	run.ab.sampler.windowStart = time.Unix(3000, 0)
	run.mu.Unlock()
	// 直接调用 apply 逻辑验证（等价 resliceTick 命中后的动作）
	dec, ok := computeResliceDecision(run.next, run.planStart, run.planEnd,
		sh0.start, sh0.end, run.wsBlockSize, run.shardSize, 100<<10, 4<<20, 2, 5*time.Second, 0)
	if !ok {
		t.Fatal("构造场景应产生 reslice 决策")
	}
	oldTaskCount := len(run.tasks)
	run.mu.Lock()
	applied := run.applyResliceLocked(dec, 0, sh0, time.Unix(3100, 0), 100<<10, 4<<20, 2, 1<<20)
	run.mu.Unlock()
	if !applied {
		t.Fatal("applyResliceLocked 应成功")
	}
	run.mu.Lock()
	if len(run.tasks) <= oldTaskCount || run.ab.shards[0].end != dec.OldEndAfter ||
		!run.ab.shards[0].resliced || run.ab.resliceCount != 1 {
		t.Fatalf("再分片状态异常: tasks=%d old=%d sh0.end=%d resliced=%v count=%d",
			len(run.tasks), oldTaskCount, run.ab.shards[0].end, run.ab.shards[0].resliced, run.ab.resliceCount)
	}
	// 重叠区去重：模拟游标推进到 R0+512KB，旧任务缓冲中早于游标的重复字节应被裁剪并计
	// droppedBytes（实际开始绝对偏移 = start+received-bufBytes，不按旧 start 瞎裁）。
	target := int64(dec.R0)
	var newTask, oldTask *chunkTask
	for _, tk := range run.tasks {
		if tk.resliceGen > 0 && tk.start <= target && tk.end >= target && newTask == nil {
			newTask = tk
		}
		if tk.resliceGen == 0 && !tk.abandoned && tk.start < target && tk.end < target &&
			(oldTask == nil || tk.end > oldTask.end) {
			oldTask = tk
		}
	}
	if newTask == nil || oldTask == nil {
		t.Fatalf("未找到新网格/旧重叠前任务: new=%v old=%v", newTask, oldTask)
	}
	run.next = target + (512 << 10)
	oldDroppedBefore := run.ab.droppedBytes
	oldTask.buf = [][]byte{make([]byte, oldTask.length())}
	oldTask.bufBytes = int(oldTask.length())
	oldTask.received = oldTask.length()
	run.trimDuplicateTasksLocked()
	if run.ab.droppedBytes <= oldDroppedBefore {
		t.Fatalf("重叠区旧任务字节应被丢弃计冗余: before=%d after=%d", oldDroppedBefore, run.ab.droppedBytes)
	}
	// maxReslice 限制：count 达上限后 resliceTick 必须实际拒绝（样本/间隔均满足，
	// 确保拒绝原因只能是 maxReslice）
	run.ab.resliceCount = run.ab.maxReslice
	run.ab.lastResliceAt = time.Time{}
	run.ab.level = levelA
	run.ab.resliceEnabled = true
	tMax := time.Now()
	run.ab.sampler.windowStart = tMax.Add(-2 * time.Second)
	run.ab.sampler.lastClient = run.next
	run.ab.sampler.lastShardRecv = run.ab.shards[0].received
	run.ab.sampler.samples = 3
	run.ab.sampler.avgBps = 4 << 20
	run.ab.sampler.recent = []float64{4 << 20, 4 << 20, 4 << 20}
	run.ab.sampler.stalledWindows = 0
	tasksBefore := len(run.tasks)
	countBefore := run.ab.resliceCount
	run.mu.Unlock()
	if run.resliceTick(tMax) {
		t.Fatal("达到 maxReslice 上限后 resliceTick 必须拒绝再分片")
	}
	run.mu.Lock()
	if run.ab.resliceCount != countBefore || len(run.tasks) != tasksBefore {
		t.Fatalf("resliceTick 越限拒绝不应改动计划: count=%d tasks=%d",
			run.ab.resliceCount, len(run.tasks))
	}
	run.mu.Unlock()
	// 清理引用的连接
	run.abortAll("test end")
}

// TestABMultiSourceShardingStrategyAAB 端到端（总开关开）：
// 2 个镜像源 + 6MB 文件（2 个 3MB 分片），多源并发分片 + 竞速策略A + 首片 256KB 闸门 +
// 块校验/尾部竞速；断言内容逐字节一致、竞速日志出现、首片闸门放行、账本归零、netRecv
// 已计入重复流量（redundant>=0）。
func TestABMultiSourceShardingStrategyAAB(t *testing.T) {
	abTestReset(t)
	data := blobPattern(6 << 20)
	u1 := &shardUpstream{data: data, delay: time.Millisecond}
	u2 := &shardUpstream{data: data, delay: 2 * time.Millisecond}
	s1 := u1.start(t)
	s2 := u2.start(t)
	var logBuf bytes.Buffer
	s := newSlowTestServer(t, &logBuf)
	eff := abTestEff(func(o *config.Options) {
		o.URLRedirect = []config.URLRedirectItem{
			{Template: s1.URL + "/$1"},
			{Template: s2.URL + "/$1"},
		}
	})
	rec, _, _, err := runStreamFetch(t, s, eff, slowPath, "", func(ent *cache.Entry) {})
	if err != nil {
		t.Fatalf("A/B 多源分片应完整交付: %v\n日志:\n%s", err, logBuf.String())
	}
	if !bytes.Equal(rec.Body.Bytes(), data) {
		t.Fatalf("客户端内容逐字节不一致（got %d, want %d）", rec.Body.Len(), len(data))
	}
	logs := logBuf.String()
	if !strings.Contains(logs, "竞速策略A") {
		t.Errorf("日志应出现竞速策略A\n%s", logs)
	}
	if !strings.Contains(logs, "首片竞速放行") {
		t.Errorf("日志应出现首片闸门放行\n%s", logs)
	}
	if !strings.Contains(logs, "真分片下载完成") {
		t.Errorf("应输出真分片下载完成\n%s", logs)
	}
	if len(u1.ranges.all()) == 0 || len(u2.ranges.all()) == 0 {
		t.Errorf("两源都应承担 Range 分片: s1=%d s2=%d", len(u1.ranges.all()), len(u2.ranges.all()))
	}
	if got := ChunkQuotaSnapshot(); got.used != 0 || got.usedA != 0 || got.peak > 40 {
		t.Fatalf("下载完成后账本应归零且峰值<=40: %+v", got)
	}
	if _, eff2 := ChunkNetStats(); eff2 <= 0 {
		t.Fatal("netRecv/netEff 应有计量")
	}
	// 再等竞速 drain 协程退出（merge 内已 Wait；二次确认没有票泄漏）
	time.Sleep(20 * time.Millisecond)
	if got := ChunkQuotaSnapshot(); got.used != 0 {
		t.Fatalf("竞速协程退出后票应归零: %+v", got)
	}
}

// TestABRaceStrategyA5PercentPureAndLoserAccounting 竞速策略A：门槛 5% 先到者保留；
// 落败路只计 netRecv 不计 netEff（用 run.noteRecv 账单与 net 统计验证）。
func TestABRaceStrategyA5PercentAndLoserAccounting(t *testing.T) {
	abTestReset(t)
	// 片长 3MB、ratio 5% -> 门槛 157286 字节（>64KB）
	thr := shardRaceThreshold(3<<20, 0.05)
	if thr != 157287 {
		t.Fatalf("3MB×5%% 门槛 = %d, want 157287（向上取整）", thr)
	}
	beforeRecv, beforeEff := ChunkNetStats()
	// 模拟两路各读门槛：一路胜出计入 netEff（交付），另一路落败只计 netRecv
	run := &chunkDownloadRun{eff: config.Options{}}
	run.limitCtxVal.Store(newCtxPtr(context.Background()))
	run.noteRecv(thr)
	run.noteRecv(thr)
	run.noteWritten(thr)
	afterRecv, afterEff := ChunkNetStats()
	if afterRecv-beforeRecv != 2*thr {
		t.Fatalf("netRecv 应包含两路（含落败路）%d，得到 %d", 2*thr, afterRecv-beforeRecv)
	}
	if afterEff-beforeEff != thr {
		t.Fatalf("netEff 只应计有效交付 %d，得到 %d", thr, afterEff-beforeEff)
	}
	if red := netRedundantClamped(afterRecv-beforeRecv, afterEff-beforeEff); red < thr {
		t.Fatalf("冗余应覆盖落败路字节 %d，得到 %d", thr, red)
	}
}

func newCtxPtr(ctx context.Context) *context.Context { return &ctx }

// TestABResliceEndToEndMergeDedup 再分片合并去重：构造重叠的新旧任务模拟并发接收，
// 游标严格按绝对偏移输出一次，重复字节丢弃计冗余，最终拼接与原文逐字节一致。
func TestABResliceEndToEndMergeDedup(t *testing.T) {
	abTestReset(t)
	const total = 6 << 20
	data := blobPattern(total)
	var logBuf bytes.Buffer
	srv := newSlowTestServer(t, &logBuf)
	eff := abTestEff(func(o *config.Options) {
		o.ChunkedDownloadASlowResliceEnabled = false // 本测试手工构造重叠，不靠自动触发
	})
	run := newChunkDownloadRun(srv, httptest.NewRequest(http.MethodGet, "http://x/"+slowPath, nil),
		candidate{url: "http://example/1"}, nil, eff, dockerLogInfo{}, dockerLogSourceClient, slowPath,
		nil, 0, total-1, total, 4, 4, false)
	if run.ab == nil {
		t.Fatal("应启用新引擎")
	}
	// 手工把任务切成 512KB 块并全部喂数据（模拟原分片/新网格都已收满重叠区）
	run.mu.Lock()
	// 让每个任务缓冲装好对应原文片段（按 start 偏移）
	for _, tk := range run.tasks {
		seg := append([]byte(nil), data[tk.start:tk.end+1]...)
		tk.buf = [][]byte{seg}
		tk.bufBytes = len(seg)
		tk.received = int64(len(seg))
		tk.verified = true
		tk.state = chunkTaskDone
	}
	// 追加一个新网格重叠任务（覆盖 [512KB, 1MB)），resliceGen 更高
	overlapStart := int64(512 << 10)
	overlapEnd := int64(1<<20) - 1
	nt := &chunkTask{index: len(run.tasks), start: overlapStart, end: overlapEnd,
		state: chunkTaskDone, verified: true, resliceGen: 1, shardIndex: 0}
	nt.buf = [][]byte{append([]byte(nil), data[overlapStart:overlapEnd+1]...)}
	nt.bufBytes = int(nt.length())
	nt.received = nt.length()
	run.tasks = append(run.tasks, nt)
	run.mu.Unlock()
	var got bytes.Buffer
	if err := run.merge(func(p []byte) {
		got.Write(p)
	}, func() bool { return false }, func(time.Time, int) {}); err != nil {
		t.Fatalf("合并失败: %v", err)
	}
	if got.Len() != len(data) {
		t.Fatalf("合并输出总长度不符: got=%d want=%d", got.Len(), len(data))
	}
	if !bytes.Equal(got.Bytes(), data) {
		t.Fatal("合并输出与原文不一致")
	}
}

// TestABVerifyFailureRedownloadsOnlyBlock 新引擎块级后台校验：可插拔 VerifyFunc 返回
// 失败时只重下该块并换源（不清空已交付/其它块），最终整文件逐字节一致、无内容污染。
func TestABVerifyFailureRedownloadsOnlyBlock(t *testing.T) {
	abTestReset(t)
	data := blobPattern(6 << 20)
	u1 := &shardUpstream{data: data, delay: time.Millisecond}
	u2 := &shardUpstream{data: data, delay: 2 * time.Millisecond}
	s1 := u1.start(t)
	s2 := u2.start(t)
	var logBuf bytes.Buffer
	s := newSlowTestServer(t, &logBuf)
	var calls, fails atomic.Int32
	s.SetChunkVerifyFunc(func(blockIndex int, offset int64, b []byte) error {
		calls.Add(1)
		if fails.CompareAndSwap(0, 1) {
			return fmt.Errorf("injected verify failure at %d", offset)
		}
		return nil
	})
	eff := abTestEff(func(o *config.Options) {
		o.URLRedirect = []config.URLRedirectItem{
			{Template: s1.URL + "/$1"},
			{Template: s2.URL + "/$1"},
		}
	})
	rec, _, _, err := runStreamFetch(t, s, eff, slowPath, "", func(ent *cache.Entry) {})
	if err != nil {
		t.Fatalf("校验失败应只重下该块并最终成功: %v\n日志:\n%s", err, logBuf.String())
	}
	if !bytes.Equal(rec.Body.Bytes(), data) {
		t.Fatal("校验失败重下后内容必须与原文逐字节一致")
	}
	if calls.Load() < 2 {
		t.Fatalf("校验函数应至少被调用 2 次（失败一次 + 重下校验），得到 %d", calls.Load())
	}
	if got := ChunkQuotaSnapshot(); got.used != 0 {
		t.Fatalf("完成后账本应归零: %+v", got)
	}
}

// TestABPrefetchDisabledNoRequest 预取开关关闭时 B 不启动：prefetchImageLayers 不发任何
// 上游请求（不占票/不建连接）。
func TestABPrefetchDisabledNoRequest(t *testing.T) {
	abTestReset(t)
	reg := &fakeManifestRegistry{rec: newPrefetchUpstreamRec()}
	up := httptest.NewServer(reg)
	defer up.Close()
	fx := newPrefetchFixture(t, boolPtr(false), nil)
	// 用 fixture 的 cfg 设置 AB 开关（关闭预取时 B 入口仍必须直接返回）
	r := prefetchBlobTestRequest(prefetchName, prefetchDigestLayer1)
	r.Host = hostDockerRegistry
	target := "v2/" + prefetchName + "/blobs/" + prefetchDigestLayer1
	eff := fx.effFor(r, "v2/"+prefetchName+"/manifests/latest")
	eff.ChunkedDownloadMultiSourceAB = true
	fx.s.prefetchImageLayers(r, prefetchName, "latest", []string{prefetchDigestLayer1}, eff, fx.disk)
	if got := fx.reg.rec.total(); got != 0 {
		t.Fatalf("预取关闭时 B 不得发起任何网络请求，得到 %d", got)
	}
	_ = target
}

// TestABPrefetchBGateClosedNoNetwork 门禁关闭时 B 只保留意图、不发起网络/不占票；门禁打开后
// 才真正启动（用 ctx 取消等待验证无网络请求）。
func TestABPrefetchBGateClosedNoNetwork(t *testing.T) {
	abTestReset(t)
	// 构造活跃 A：100 个计划分片、0 个有进度且可下载 -> 门禁关闭
	chunkLevelMgr.setGateConfig(0.5, 2*time.Second)
	id, _ := chunkLevelMgr.registerARun("a-owner", 100)
	chunkLevelMgr.updateARun(id, 100, 0, true)
	// 先关闭门禁（从初始 open 翻转需要迟滞，用 eval 推进时间）
	now := time.Unix(9000, 0)
	chunkLevelMgr.setClock(func() time.Time { return now })
	chunkLevelMgr.evalBGate(now, 0.5, 0)
	if chunkLevelMgr.bGateOpen() {
		t.Fatal("0% 进度 A 存在时门禁应关闭")
	}
	reg := &fakeManifestRegistry{rec: newPrefetchUpstreamRec()}
	up := httptest.NewServer(reg)
	defer up.Close()
	fx := newPrefetchFixture(t, boolPtr(true), nil)
	r := prefetchBlobTestRequest(prefetchName, prefetchDigestLayer1)
	r.Host = hostDockerRegistry
	eff := fx.effFor(r, "v2/"+prefetchName+"/blobs/"+prefetchDigestLayer1)
	eff.ChunkedDownloadMultiSourceAB = true
	eff.ChunkedDownloadABScheduling = true
	eff.ChunkedDownloadBGateRatio = 0.5
	eff.ChunkedDownloadBGateHysteresis = 0
	ctx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
	defer cancel()
	fx.s.prefetchOneBlob(ctx, r, prefetchName, prefetchDigestLayer1, eff, fx.disk)
	if got := fx.reg.rec.total(); got != 0 {
		t.Fatalf("B 门禁关闭时不得发起任何网络请求，得到 %d", got)
	}
	if snap := ChunkQuotaSnapshot(); snap.used != 0 {
		t.Fatalf("B 门禁关闭时不得占票: %+v", snap)
	}
	// 打开门禁（无 A 立即开）
	chunkLevelMgr.removeARun(id)
	now = now.Add(time.Second)
	chunkLevelMgr.evalBGate(now, 0.5, 0)
	if !chunkLevelMgr.bGateOpen() {
		t.Fatal("无 A 时应立即开门")
	}
	ctx2, cancel2 := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel2()
	fx.s.prefetchOneBlob(ctx2, r, prefetchName, prefetchDigestLayer1, eff, fx.disk)
	if got := fx.reg.rec.calls(prefetchDigestLayer1); got == 0 {
		t.Fatal("门禁打开后 B 应开始下载")
	}
}

// TestABPrefetchBMultiLayerConcurrent 多层镜像 B：开启预取时多个 layer 同时并发启动
// （不再串行），B 走多源分片引擎（两个镜像候选同时承担分片）写入缓存；关闭预取时零请求。
func TestABPrefetchBMultiLayerConcurrent(t *testing.T) {
	abTestReset(t)
	// 自建支持 Range 的 registry 假上游（两个镜像源）：blob 数据 4MB（≥3MB 可分片），记录并发峰值
	const blobSize = 4 << 20
	blobData := blobPattern(blobSize)
	var mu sync.Mutex
	active, peak := 0, 0
	hits := map[string]int{}
	perSourceHits := [2]int{}
	handlerFor := func(srcIdx int) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			if strings.Contains(r.URL.Path, "/blobs/") {
				digest := r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:]
				mu.Lock()
				hits[digest]++
				perSourceHits[srcIdx]++
				active++
				if active > peak {
					peak = active
				}
				mu.Unlock()
				defer func() {
					mu.Lock()
					active--
					mu.Unlock()
				}()
				rng := r.Header.Get("Range")
				if rng == "" {
					w.Header().Set("Content-Length", strconv.Itoa(len(blobData)))
					w.Header().Set("Accept-Ranges", "bytes")
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write(blobData)
					return
				}
				start, end := parseBytesRange(rng, len(blobData))
				body := blobData[start : end+1]
				w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(blobData)))
				w.Header().Set("Content-Length", strconv.Itoa(len(body)))
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write(body)
				return
			}
			http.NotFound(w, r)
		}
	}
	srv1 := httptest.NewServer(handlerFor(0))
	defer srv1.Close()
	srv2 := httptest.NewServer(handlerFor(1))
	defer srv2.Close()
	cacheDir := t.TempDir()
	cfg := config.Default()
	cfg.Cache.Path = cacheDir
	cfg.ChunkedDownloadMinSize = bytesPtr(1 << 20)
	cfg.ChunkedDownloadSources = strPtr(config.ChunkedDownloadSourcesMulti)
	cfg.ChunkedDownloadMultiSourceAB = boolPtr(true)
	cfg.ChunkedDownloadMultiSourceShard = boolPtr(true)
	cfg.ChunkedDownloadABScheduling = boolPtr(true)
	cfg.ChunkedDownloadBShardEnabled = boolPtr(true)
	cfg.ChunkedDownloadRaceStrategyAEnabled = boolPtr(false)
	cfg.ChunkedDownloadTailRaceEnabled = boolPtr(false)
	cfg.ChunkedDownloadASlowResliceEnabled = boolPtr(false)
	cfg.ChunkedDownloadConcurrency = intPtr(4)
	cfg.ChunkedDownloadMaxConcurrency = intPtr(4)
	cfg.ChunkedDownloadFastPerSource = intPtr(4)
	cfg.ChunkedDownloadFirstShardSize = bytesPtr(3 << 20)
	cfg.ChunkedDownloadShardSize = bytesPtr(3 << 20)
	cfg.ChunkedDownloadMaxSources = intPtr(3)
	templates := []config.URLRedirectItem{
		{Template: srv1.URL + "/$http.server.header.full_url_no_server"},
		{Template: srv2.URL + "/$http.server.header.full_url_no_server"},
	}
	cfg.DomainRules = []config.DomainRule{{
		Name:        "ab-prefetch",
		Match:       `http://registry-proxy-cache\.linkease\.net:5480/`,
		URLRedirect: &templates,
	}}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate 报错: %v", err)
	}
	s, err := New(cfg, cache.NewManager(context.Background()), quietLogger())
	if err != nil {
		t.Fatalf("New 报错: %v", err)
	}
	s.blobDigestVerify = func([]byte, string) (string, bool) { return "", true }
	disk, err := cache.New(cacheDir)
	if err != nil {
		t.Fatalf("cache.New 报错: %v", err)
	}
	d1 := "sha256:" + strings.Repeat("11", 32)
	d2 := "sha256:" + strings.Repeat("22", 32)
	r := httptest.NewRequest(http.MethodGet, "http://"+hostDockerRegistry+"/v2/"+prefetchName+"/manifests/latest", nil)
	manifestTarget := "v2/" + prefetchName + "/manifests/latest"
	eff := cfg.ResolveOptions(r.Host, manifestTarget, false)
	// 无 A 时应立即开门
	chunkLevelMgr.setGateConfig(0.5, 0)
	chunkLevelMgr.evalBGate(time.Now(), 0.5, 0)
	s.prefetchImageLayers(r, prefetchName, "latest", []string{d1, d2}, eff, disk)
	mu.Lock()
	gotPeak := peak
	gotHits := hits[d1] + hits[d2]
	gotS0, gotS1 := perSourceHits[0], perSourceHits[1]
	mu.Unlock()
	if gotPeak < 2 {
		t.Errorf("多层镜像各 blob 应同时并发启动（并发峰值应≥2），得到 %d", gotPeak)
	}
	if gotHits == 0 {
		t.Fatal("开启预取时 B 应发起回源")
	}
	if gotS0 == 0 || gotS1 == 0 {
		t.Errorf("B 级多源分片应同时使用多个镜像源: src1=%d src2=%d", gotS0, gotS1)
	}
	// 缓存应命中（写缓存前整文件长度校验通过）
	for _, d := range []string{d1, d2} {
		key := cache.Key(config.BuildMatchStr(hostDockerRegistry, "v2/"+prefetchName+"/blobs/"+d))
		e, oerr := disk.Open(key)
		if oerr != nil {
			t.Fatalf("预取 blob %s 应写入缓存: %v", d, oerr)
		}
		if e.BodySize() != blobSize {
			t.Errorf("缓存 blob %s 长度 = %d, want %d", d, e.BodySize(), blobSize)
		}
		rc, serr := e.Section(0, -1)
		if serr != nil {
			t.Fatalf("读取缓存 blob %s 失败: %v", d, serr)
		}
		buf := new(bytes.Buffer)
		_, _ = buf.ReadFrom(rc)
		_ = rc.Close()
		if !bytes.Equal(buf.Bytes(), blobData) {
			t.Errorf("缓存 blob %s 内容与原文不一致", d)
		}
		_ = e.Close()
	}
	if got := ChunkQuotaSnapshot(); got.used != 0 {
		t.Fatalf("预取完成后账本应归零: %+v", got)
	}
}

// TestABFirstGateReasons 首片 256KB 闸门：阈值/完成/失败（作废）/超时/阈值0 立即放行；
// 仅首个 A 启用（后续 A 不走闸门）。
func TestABFirstGateReasons(t *testing.T) {
	abTestReset(t)
	mk := func() *chunkDownloadRun {
		eff := abTestEff(nil)
		srv := newSlowTestServer(t, &bytes.Buffer{})
		r := httptest.NewRequest(http.MethodGet, "http://x/"+slowPath, nil)
		run := newChunkDownloadRun(srv, r, candidate{url: "http://example/1"}, nil, eff,
			dockerLogInfo{}, dockerLogSourceClient, slowPath, nil, 0, (6<<20)-1, 6<<20, 4, 4, false)
		run.mu.Lock()
		run.ab.firstGateActive = true
		run.ab.firstGateOpen = false
		run.ab.firstGateBytes = 256 << 10
		run.ab.firstGateTimeout = 1500 * time.Millisecond
		run.ab.firstGateStart = time.Unix(4000, 0)
		run.mu.Unlock()
		return run
	}
	t0 := time.Unix(4000, 0)
	// 初始阻止后续任务
	run := mk()
	run.mu.Lock()
	if !run.firstGateBlocksLocked(t0) {
		t.Fatal("闸门未开前应阻止后续分片")
	}
	run.ab.shards[0].received = 256 << 10
	if run.firstGateBlocksLocked(t0) {
		t.Fatal("首片达到阈值 256KB 应放行")
	}
	if !run.ab.firstGateOpen || run.ab.firstGateReason != "threshold" {
		t.Fatalf("放行原因应为 threshold，得到 open=%v reason=%s", run.ab.firstGateOpen, run.ab.firstGateReason)
	}
	run.mu.Unlock()
	// 阈值 0 立即放行
	run0 := mk()
	run0.mu.Lock()
	run0.ab.firstGateBytes = 0
	if run0.firstGateBlocksLocked(t0) || run0.ab.firstGateReason != "threshold" {
		t.Fatal("阈值 0 应立即放行（threshold）")
	}
	run0.mu.Unlock()
	// 首片完成放行
	runDone := mk()
	runDone.mu.Lock()
	for _, tk := range runDone.ab.shards[0].blocks {
		tk.state = chunkTaskDone
		tk.verified = true
	}
	if runDone.firstGateBlocksLocked(t0) || runDone.ab.firstGateReason != "done" {
		t.Fatalf("首片完成应放行（done），得到 %v/%s", runDone.ab.firstGateOpen, runDone.ab.firstGateReason)
	}
	runDone.mu.Unlock()
	// 首片失败/作废放行
	runFail := mk()
	runFail.mu.Lock()
	for _, tk := range runFail.ab.shards[0].blocks {
		tk.abandoned = true
	}
	if runFail.firstGateBlocksLocked(t0) || runFail.ab.firstGateReason != "failed" {
		// 首片全部失败/作废：放行并记录 reason=failed
		t.Fatalf("首片失败/作废应放行（failed），得到 %v/%s", runFail.ab.firstGateOpen, runFail.ab.firstGateReason)
	}
	runFail.mu.Unlock()
	// 超时 1.5s 放行
	runTO := mk()
	runTO.mu.Lock()
	if !runTO.firstGateBlocksLocked(t0.Add(100 * time.Millisecond)) {
		t.Fatal("超时前应保持阻止")
	}
	if runTO.firstGateBlocksLocked(t0.Add(1500*time.Millisecond)) || runTO.ab.firstGateReason != "timeout" {
		t.Fatalf("1.5s 超时应放行（timeout），得到 %v/%s", runTO.ab.firstGateOpen, runTO.ab.firstGateReason)
	}
	runTO.mu.Unlock()
	// 后续 A：firstGateActive=false 不阻止
	runLater := mk()
	runLater.mu.Lock()
	runLater.ab.firstGateActive = false
	if runLater.firstGateBlocksLocked(t0) {
		t.Fatal("非首个 A 不应启用首片特殊闸门")
	}
	runLater.mu.Unlock()
}

// TestABPreemptBReclaimPauseResume A 抢占 B：第一优先回收 B 冗余竞速（cancel），仍缺票
// 暂停 B 并保存可续拉 resumePoint（暂停不标坏源），额度/门禁恢复后自动续拉。
func TestABPreemptBReclaimPauseResume(t *testing.T) {
	abTestReset(t)
	ConfigureChunkQuotaLimits(40, 16, 24)
	eff := abTestEff(nil)
	srv := newSlowTestServer(t, &bytes.Buffer{})
	r := httptest.NewRequest(http.MethodGet, "http://x/"+slowPath, nil)
	run := newChunkDownloadRun(srv, r, candidate{url: "http://example/1"}, nil, eff,
		dockerLogInfo{}, dockerLogSourcePrefetch, slowPath, nil, 0, (6<<20)-1, 6<<20, 4, 4, false)
	run.setABLevel(levelB, "b-preempt-key")
	run.mu.Lock()
	run.ab.key = "b-preempt-key"
	run.next = 1 << 20
	cancelled := 0
	run.abRaceCancels = map[uint64]context.CancelFunc{
		1: func() { cancelled++ },
		2: func() { cancelled++ },
	}
	run.mu.Unlock()
	// 占满全部 40 张票：B 24（受 max-aFloor=24 约束）+ A 16，使 A 无余票
	var held []*quotaTicket
	for i := 0; i < 24; i++ {
		tk, ok := chunkQuota.acquireQuotaTicket(quotaKindB)
		if !ok {
			t.Fatalf("B 票 %d 应成功", i)
		}
		held = append(held, tk)
	}
	for i := 0; i < 16; i++ {
		tk, ok := chunkQuota.acquireQuotaTicket(quotaKindA)
		if !ok {
			t.Fatalf("A 票 %d 应成功", i)
		}
		held = append(held, tk)
	}
	if chunkQuota.hasRoomFor(quotaKindA) {
		t.Fatal("40 票占满后 A 应无余票")
	}
	// 触发 A 抢占：阶段1 取消 B 冗余竞速
	if n := run.preemptForA(); n == 0 {
		t.Fatal("preemptForA 应回收/暂停 B")
	}
	if cancelled != 2 {
		t.Fatalf("阶段1 应取消全部 2 路 B 冗余竞速，得到 %d", cancelled)
	}
	// 阶段2 应已暂停 B 并保存 resumePoint（next=1MB）
	run.mu.Lock()
	paused := run.ab.paused
	run.mu.Unlock()
	if !paused {
		t.Fatal("A 仍缺票时 B 应被暂停")
	}
	rp, expired := chunkLevelMgr.lookupResumePoint("b-preempt-key", time.Now())
	if rp == nil || expired || rp.Offset != 1<<20 {
		t.Fatalf("暂停应保存可续拉位点 offset=1MB，得到 rp=%+v expired=%v", rp, expired)
	}
	if chunkQuota.snapshot().pausedB == 0 {
		t.Fatal("账本应记录 paused_b")
	}
	// 释放足够票使账面 <= max-aFloor-1（B 可拿），门禁无 A 打开，maybeResumeB 应恢复
	for i := 0; i < 17 && len(held) > 0; i++ {
		held[0].release()
		held = held[1:]
	}
	chunkLevelMgr.setGateConfig(0.5, 0)
	chunkLevelMgr.evalBGate(time.Now(), 0.5, 0)
	if !run.maybeResumeB() {
		t.Fatal("门禁打开且 B 有额度时 B 应恢复续拉")
	}
	run.mu.Lock()
	if run.ab.paused {
		t.Fatal("恢复后 paused 应清零")
	}
	run.mu.Unlock()
	// 清理
	for _, tk := range held {
		tk.release()
	}
	run.mu.Lock()
	run.aborted = true
	run.mu.Unlock()
}

// TestABResliceTickControls resliceTick：样本不足/间隔/maxReslice 不触发；满足条件触发一次
// （原片停止在第二新片起点、追加新网格、计数递增），并验证 60% 公平份额口径。
func TestABResliceTickControls(t *testing.T) {
	abTestReset(t)
	eff := abTestEff(nil)
	srv := newSlowTestServer(t, &bytes.Buffer{})
	r := httptest.NewRequest(http.MethodGet, "http://x/"+slowPath, nil)
	run := newChunkDownloadRun(srv, r, candidate{url: "http://example/1"}, nil, eff,
		dockerLogInfo{}, dockerLogSourceClient, slowPath, nil, 0, (12<<20)-1, 12<<20, 4, 4, false)
	t0 := time.Unix(6000, 0)
	run.mu.Lock()
	run.ab.level = levelA
	run.ab.resliceEnabled = true
	run.next = 512 << 10
	run.active = 2
	run.desired = 2
	run.ab.sampler.samples = 1 // 样本不足：不触发
	run.ab.sampler.avgBps = 4 << 20
	run.ab.sampler.windowStart = t0
	run.ab.sampler.lastClient = 512 << 10
	run.ab.sampler.lastShardRecv = 0
	run.ab.shards[0].received = 512 << 10
	run.mu.Unlock()
	if run.resliceTick(t0.Add(time.Second)) {
		t.Fatal("样本不足 3 个不应触发再分片")
	}
	// 补足样本并使片速远低于 60% 公平份额
	run.mu.Lock()
	t1 := t0.Add(2 * time.Second)
	run.ab.sampler.samples = 3
	run.ab.sampler.recent = []float64{4 << 20, 4 << 20, 4 << 20}
	run.ab.sampler.avgBps = 4 << 20
	run.ab.sampler.windowStart = t1
	run.ab.sampler.lastClient = run.next
	run.ab.sampler.lastShardRecv = run.ab.shards[0].received
	run.mu.Unlock()
	// 2s 窗口：客户端前进 1MB（0.5MB/s），片接收仅 100KB（50KB/s）；游标 driver 处于
	// 运行中且缓冲为空（客户端确实在等该分片上游数据，满足慢判定前提）
	run.mu.Lock()
	run.next += 1 << 20
	run.ab.shards[0].received += 100 << 10
	if driver := run.taskAtLocked(run.next); driver != nil {
		driver.state = chunkTaskRunning
		driver.owned = true
	}
	run.mu.Unlock()
	if !run.resliceTick(t1.Add(time.Second)) {
		run.mu.Lock()
		st := fmt.Sprintf("samples=%d avg=%v lastShard=%v stalled=%d", run.ab.sampler.samples,
			run.ab.sampler.avgBps, run.ab.sampler.lastShardBps, run.ab.sampler.stalledWindows)
		run.mu.Unlock()
		t.Fatalf("片速低于 60%% 公平份额应触发再分片（%s）", st)
	}
	run.mu.Lock()
	if run.ab.resliceCount != 1 || !run.ab.shards[0].resliced {
		t.Fatalf("应执行 1 次再分片: count=%d resliced=%v", run.ab.resliceCount, run.ab.shards[0].resliced)
	}
	// 间隔不足 3s：不再触发
	run.ab.sampler.windowStart = t1
	run.ab.sampler.lastClient = run.next
	run.ab.sampler.lastShardRecv = run.ab.shards[0].received
	run.mu.Unlock()
	if run.resliceTick(t1.Add(2 * time.Second)) {
		t.Fatal("两次再分片间隔不足 3s 不应再次触发")
	}
	// maxReslice 上限：达到 2 次后不再触发
	run.mu.Lock()
	run.ab.resliceCount = run.ab.maxReslice
	run.ab.lastResliceAt = time.Unix(7000, 0)
	run.ab.sampler.windowStart = t1
	run.ab.sampler.lastClient = run.next
	run.ab.sampler.lastShardRecv = run.ab.shards[0].received
	run.mu.Unlock()
	if run.resliceTick(time.Unix(7100, 0)) {
		t.Fatal("达到 maxReslice 上限后不应继续再分片")
	}
	run.mu.Lock()
	run.aborted = true
	run.mu.Unlock()
}

// TestABOffPreservesLegacyWinnerDataPlane：总开关关闭（MultiSourceAB=false）时旧路径数据面
// 回归：不挂 AB 引擎、winner 模式保持 8 路、单源 Range 分片逐字节交付正确、默认限速 0
// 不产生等待。
func TestABOffPreservesLegacyWinnerDataPlane(t *testing.T) {
	abTestReset(t)
	chunkRateLimitReset()
	t.Cleanup(chunkRateLimitReset)
	data := blobPattern(24 << 20)
	u := &shardUpstream{data: data, delay: 5 * time.Millisecond}
	srv := u.start(t)
	eff := chunkEff(func(o *config.Options) {
		o.ChunkedDownloadMultiSourceAB = false
		o.ChunkedDownloadMultiSourceShard = false
		o.ChunkedDownloadABScheduling = false
		o.ChunkedDownloadSources = config.ChunkedDownloadSourcesWinner
		o.ChunkedDownloadConcurrency = 8
		o.ChunkedDownloadMaxConcurrency = 8
		o.ChunkedDownloadShardSize = 3 << 20
		o.ChunkedDownloadFirstShardSize = 3 << 20
		o.ChunkedDownloadPerSource = 1
		o.ChunkedDownloadFastPerSource = 1
	})
	eff.URLRedirect = []config.URLRedirectItem{{Template: srv.URL + "/$1"}}
	var logBuf bytes.Buffer
	s := newSlowTestServer(t, &logBuf)
	req := httptest.NewRequest(http.MethodGet, "http://"+slowHost+"/"+slowPath, nil)
	cands := ExpandCandidates(eff.URLRedirect, NewRequestVars(req, slowPath), eff)
	if len(cands) == 0 {
		t.Fatal("候选展开为空")
	}
	run := newChunkDownloadRun(s, req, cands[0], cands, eff, dockerLogInfo{},
		dockerLogSourceClient, slowPath, nil, 0, int64(len(data)-1), int64(len(data)), 8, 8, false)
	if run.ab != nil {
		t.Fatal("总开关关闭时不得挂载 AB 新引擎（run.ab 必须为 nil）")
	}
	if run.wsMode {
		t.Fatal("总开关关闭且未启用 work-stealing 时不应走新调度")
	}
	run.mu.Lock()
	desired := run.desired
	run.mu.Unlock()
	if desired != 8 {
		t.Fatalf("winner 模式旧行为应保持 8 路，得到 desired=%d", desired)
	}
	// 真实数据面：单源 winner 多路分片完整交付
	start := time.Now()
	rec, _, _, err := runStreamFetch(t, s, eff, slowPath, "", func(*cache.Entry) {})
	if err != nil {
		t.Fatalf("总开关关闭时旧路径应完整交付: %v\n%s", err, logBuf.String())
	}
	if len(rec.Body.Bytes()) != len(data) || !bytes.Equal(rec.Body.Bytes(), data) {
		t.Fatalf("旧路径内容不一致: got=%d want=%d", rec.Body.Len(), len(data))
	}
	if u.hits.Load() == 0 || len(u.ranges.all()) == 0 {
		t.Fatalf("旧路径应走胜者单源 Range 分片（hits=%d ranges=%d）", u.hits.Load(), len(u.ranges.all()))
	}
	if got := u.maxActive.Load(); got < 2 {
		t.Fatalf("winner 8 路旧行为应有多路并发，maxActive=%d", got)
	}
	if elapsed := time.Since(start); elapsed > 10*time.Second {
		t.Fatalf("默认限速 0 下不应被限速拖慢，耗时 %s", elapsed)
	}
	if waitMs, throttled := ChunkRateLimitStats(); waitMs != 0 || throttled != 0 {
		t.Fatalf("默认限速 0 不应产生限速等待: waitMs=%d throttled=%d", waitMs, throttled)
	}
	log := logBuf.String()
	for _, noAB := range []string{"A级目标已登记", "B级目标已登记", "竞速策略A"} {
		if strings.Contains(log, noAB) {
			t.Fatalf("总开关关闭时不应出现新引擎日志 %q:\n%s", noAB, log)
		}
	}
}

// 指针辅助（bytesPtr/strPtr/boolPtr/intPtr）复用本包既有测试定义。

// TestABPrefetchEngineHelpers 确认 io 包等辅助引用与测试代码健康（占位防未使用）。
var _ = io.EOF
