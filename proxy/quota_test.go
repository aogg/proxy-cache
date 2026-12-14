// quota_test.go —— P0-3 进程级在飞账本（≤40）的并发/幂等/不为负 + lane 计票端到端。
//
// 手工记录：「并发数，最大不能高于 40（支持env配置）」。账本红线：
//   - used 永不超过 max（并发 acquire 也不能超卖）；
//   - release 幂等（重复归还绝不让计数变负）；
//   - 竞速备源同样计票（否则账面 40、实际 80）——由 chunkrace.go 的用例覆盖计票点，
//     本文件覆盖账本本体与「整个分片下载的 used 峰值」。
package proxy

import (
	"bytes"
	"sync"
	"sync/atomic"
	"testing"

	"proxy-cache/config"
)

// TestQuotaLedgerConcurrentAcquireRelease 100 个 goroutine 并发 acquire/release：
//   - 任意时刻 used 不超过 max；
//   - 全部归还后 used == 0（永不为负）；
//   - 峰值不超过 max。
func TestQuotaLedgerConcurrentAcquireRelease(t *testing.T) {
	const (
		max    = 17
		worker = 100
	)
	l := newQuotaLedger(max)
	var (
		wg      sync.WaitGroup
		maxSeen atomic.Int64
		okCount atomic.Int64
	)
	for i := 0; i < worker; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for n := 0; n < 50; n++ {
				kind := quotaKindA
				if i%2 == 1 {
					kind = quotaKindB
				}
				if !l.acquireQuota(kind) {
					continue
				}
				okCount.Add(1)
				cur := l.used.Load()
				for {
					old := maxSeen.Load()
					if cur <= old || maxSeen.CompareAndSwap(old, cur) {
						break
					}
				}
				// 忙等一小段，制造并发争用
				for k := 0; k < 50; k++ {
					_ = l.used.Load()
				}
				l.releaseQuota(kind)
			}
		}(i)
	}
	wg.Wait()
	if okCount.Load() == 0 {
		t.Fatal("并发 acquire 全失败（账本没有可用额度）")
	}
	if got := l.used.Load(); got != 0 {
		t.Fatalf("全部归还后 used = %d，want 0（release 必须幂等且不为负）", got)
	}
	if got := maxSeen.Load(); got > max {
		t.Fatalf("used 峰值 %d 超过 max %d（超卖）", got, max)
	}
	if got := l.peak.Load(); got > max {
		t.Fatalf("peak 记录 %d 超过 max %d", got, max)
	}
	// 重复归还不允许变负
	l.releaseQuota(quotaKindA)
	l.releaseQuota(quotaKindB)
	if got := l.used.Load(); got < 0 {
		t.Fatalf("重复归还让 used 变负：%d", got)
	}
	if got := l.usedA.Load(); got < 0 {
		t.Fatalf("重复归还让 usedA 变负：%d", got)
	}
}

// TestQuotaLedgerUnlimited max=0 = 只记账不限制（回滚阶梯的一级）：acquire 永远成功。
func TestQuotaLedgerUnlimited(t *testing.T) {
	l := newQuotaLedger(0)
	for i := 0; i < 100; i++ {
		if !l.acquireQuota(quotaKindA) {
			t.Fatalf("max=0（只记账）时第 %d 次 acquire 必须成功", i)
		}
	}
	if got := l.used.Load(); got != 100 {
		t.Fatalf("max=0 时 used = %d，want 100（仍要记账）", got)
	}
	for i := 0; i < 100; i++ {
		l.releaseQuota(quotaKindA)
	}
	if got := l.used.Load(); got != 0 {
		t.Fatalf("归零后 used = %d，want 0", got)
	}
}

// TestQuotaLedgerClassB B 级（预取）受 bMax 与 A 保底额度约束；A 额度耗尽时不阻塞（返回 false）。
func TestQuotaLedgerClassB(t *testing.T) {
	l := newQuotaLedger(40)
	// 占满 A 保底之外的全部剩余（40 - 16 = 24），B 应拿不到票
	for i := 0; i < 24; i++ {
		if !l.acquireQuota(quotaKindA) {
			t.Fatalf("第 %d 张 A 票应成功", i)
		}
	}
	if l.acquireQuota(quotaKindB) {
		t.Fatal("B 不得侵占 A 的保底 16 张票")
	}
	// A 继续拿满 40
	for i := 0; i < 16; i++ {
		if !l.acquireQuota(quotaKindA) {
			t.Fatalf("第 %d 张 A 票应成功（A 可占满 40）", i+24)
		}
	}
	if l.acquireQuota(quotaKindA) {
		t.Fatal("A 也不得超过总上限 40")
	}
	// 额度耗尽且无 B 在飞：不产生抢占计数
	if got := l.snapshot().preemptions; got != 0 {
		t.Fatalf("没有 B 在飞时不应记抢占，得到 %d", got)
	}
	// 释放一张票后 B 仍不能拿（剩余空间被 A 保底占用）
	l.releaseQuota(quotaKindA)
	if l.acquireQuota(quotaKindB) {
		t.Fatal("剩余 1 张属于 A 保底额度，B 仍不得占用")
	}
	for i := 0; i < 39; i++ {
		l.releaseQuota(quotaKindA)
	}
	if got := l.used.Load(); got != 0 {
		t.Fatalf("全部归还后 used = %d，want 0", got)
	}
}

// TestChunkQuotaCapsInflightLanes 端到端：把进程级上限压到 1，多源分片仍必须完整交付，
// 但任何时刻在飞 lane ≤ 1；下载结束后账本归零（lane 退出 defer 归还）。
func TestChunkQuotaCapsInflightLanes(t *testing.T) {
	ConfigureChunkQuota(1)
	chunkQuotaReset() // 进程级峰值会被其它用例串味，必须先取干净基线
	t.Cleanup(func() {
		ConfigureChunkQuota(defaultChunkMaxInflight)
		chunkQuotaReset()
	})

	data := blobPattern(12 << 20)
	up1 := &shardUpstream{data: data, delay: 0}
	up2 := &shardUpstream{data: data, delay: 0}
	up3 := &shardUpstream{data: data, delay: 0}
	s1, s2, s3 := up1.start(t), up2.start(t), up3.start(t)

	var logBuf bytes.Buffer
	s := newSlowTestServer(t, &logBuf)
	eff := multiSourceEff(func(o *config.Options) {
		o.ChunkedDownloadPerSource = 1
		o.ChunkedDownloadFastPerSource = 1
		o.ChunkedDownloadConcurrency = 3
		o.ChunkedDownloadMaxConcurrency = 3
	})
	eff.URLRedirect = []config.URLRedirectItem{
		{Template: s1.URL + "/$1"},
		{Template: s2.URL + "/$1"},
		{Template: s3.URL + "/$1"},
	}
	rec, _, _, err := runStreamFetch(t, s, eff, slowPath, "", nil)
	if err != nil {
		t.Fatalf("账本上限 1 时仍必须完整交付: %v\n日志:\n%s", err, logBuf.String())
	}
	if !bytes.Equal(rec.Body.Bytes(), data) {
		t.Fatalf("客户端应收到完整内容（got %d, want %d）", rec.Body.Len(), len(data))
	}
	snap := ChunkQuotaSnapshot()
	if snap.peak > 1 {
		t.Fatalf("进程级账本峰值 %d 超过 max=1（lane 必须在 spawn 前 acquire）", snap.peak)
	}
	if snap.used != 0 || snap.usedA != 0 {
		t.Fatalf("下载结束后账本应归零，得到 used=%d usedA=%d", snap.used, snap.usedA)
	}
	if !bytes.Contains(logBuf.Bytes(), []byte("layer_net_recv=")) {
		t.Errorf("完成日志应输出 layer_net_recv/layer_net_eff/本层冗余口径:\n%s", logBuf.String())
	}
}

// TestQuotaLedgerSnapshot 快照字段与 ConfigureChunkQuota 语义（0 = 只记账）。
func TestQuotaLedgerSnapshot(t *testing.T) {
	old := chunkQuota.max.Load()
	t.Cleanup(func() { chunkQuota.max.Store(old) })
	ConfigureChunkQuota(3)
	if got := ChunkQuotaSnapshot().max; got != 3 {
		t.Fatalf("max = %d, want 3", got)
	}
	ConfigureChunkQuota(-5) // 防御：负数按 0（不限制）
	if got := ChunkQuotaSnapshot().max; got != 0 {
		t.Fatalf("负数应按 0（只记账）处理，得到 %d", got)
	}
}
