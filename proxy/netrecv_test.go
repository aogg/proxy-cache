// netrecv_test.go —— P0-1「速率口径 = 上游接收字节」的用例：
//   - 进程级 netRecv/netEff 计数器（含冗余计算、清零）；
//   - 自适应窗口结算使用 run.windowRecv（不是写给客户端的 windowBytes）；
//   - noteRecv/noteWritten 分别累加两个口径，互不污染。
package proxy

import (
	"strings"
	"testing"
	"time"
)

// TestChunkNetCounters 进程级计数器：recv/eff 独立累加，冗余 = recv-eff（展示取 max(0,…)）。
func TestChunkNetCounters(t *testing.T) {
	chunkNetReset()
	t.Cleanup(chunkNetReset)

	chunkNetRecvAdd(1000)
	chunkNetRecvAdd(500) // 竞速落败路/guard 一类重复流量
	chunkNetEffAdd(800)
	recv, eff := ChunkNetStats()
	if recv != 1500 || eff != 800 {
		t.Fatalf("netRecv/netEff = %d/%d, want 1500/800", recv, eff)
	}
	if got := chunkNetRedundant(); got != 700 {
		t.Fatalf("冗余 = %d, want 700（recv-eff）", got)
	}
	// 有效交付暂时领先接收窗口（例如缓存前缀回放）时冗余为负，展示口径必须夹到 0
	chunkNetEffAdd(1000)
	if got := chunkNetRedundant(); got != -300 {
		t.Fatalf("原始冗余 = %d, want -300（允许短暂为负）", got)
	}
	if got := chunkNetRedundantClamped(); got != 0 {
		t.Fatalf("展示冗余 = %d, want 0（取 max(0,…)）", got)
	}
	// 负数/零不累加
	chunkNetRecvAdd(-5)
	chunkNetEffAdd(0)
	recv, eff = ChunkNetStats()
	if recv != 1500 || eff != 1800 {
		t.Fatalf("非法增量不得改变计数，得到 %d/%d", recv, eff)
	}
}

// TestAdaptiveUsesRecvBytes 核心口径用例（假 reader 的等价物：直接构造「收到多、写出少」）：
//   - 窗口内 windowRecv = 4MB、windowBytes（写给客户端）= 1MB；
//   - settleWindow 之后自适应的 prevBps 必须等于 4MB/elapsed ≈ 2MB/s，
//     而不是 1MB/2s = 512KB/s（旧口径会对着头阻塞自动减路，越减越慢）。
func TestAdaptiveUsesRecvBytes(t *testing.T) {
	chunkNetReset()
	run, _ := newMultiSourceTestRun(t, multiSourceURLs(2), 2, 4, true)
	run.mu.Lock()
	run.windowRecv = 4 << 20
	run.windowBytes = 1 << 20
	run.windowStart = time.Now().Add(-chunkAdaptiveWindow)
	run.mu.Unlock()

	run.settleWindow(time.Now(), false)

	run.mu.Lock()
	prev := run.adaptive.prevBps
	windowRecv := run.windowRecv
	windowSent := run.windowBytes
	run.mu.Unlock()
	const wantBps = float64(4<<20) / 2.0 // 4MB / 2s = 2MB/s
	if prev < wantBps*0.9 || prev > wantBps*1.1 {
		t.Fatalf("自适应 prevBps = %.0f B/s, want ≈ %.0f（必须用上游接收字节而非写给客户端的字节）",
			prev, wantBps)
	}
	if windowRecv != 0 || windowSent != 0 {
		t.Fatalf("窗口结算后两个口径都应清零，得到 recv=%d sent=%d", windowRecv, windowSent)
	}
}

// TestNoteRecvAndWrittenSeparate noteRecv 只累加接收口径、noteWritten 只累加交付口径，
// 且 noteRecv 会同步进程级 netRecv 与本 run 的 netRecvTotal、noteWritten 同理。
func TestNoteRecvAndWrittenSeparate(t *testing.T) {
	chunkNetReset()
	t.Cleanup(chunkNetReset)
	run, _ := newMultiSourceTestRun(t, multiSourceURLs(2), 2, 4, false)
	run.noteRecv(4096)
	run.noteWritten(1024)
	run.mu.Lock()
	recv, sent := run.windowRecv, run.windowBytes
	layerRecv, layerEff := run.netRecvTotal, run.netEffTotal
	run.mu.Unlock()
	if recv != 4096 || sent != 1024 {
		t.Fatalf("windowRecv/windowBytes = %d/%d, want 4096/1024", recv, sent)
	}
	if layerRecv != 4096 || layerEff != 1024 {
		t.Fatalf("run 级 netRecvTotal/netEffTotal = %d/%d, want 4096/1024", layerRecv, layerEff)
	}
	netRecv, netEff := ChunkNetStats()
	if netRecv != 4096 || netEff != 1024 {
		t.Fatalf("进程级 netRecv/netEff = %d/%d, want 4096/1024", netRecv, netEff)
	}
}

// TestReadTaskCountsProbeFirstBlock P0-1：新 Range 流的探测首块（stream.first，最多 64KB）
// 经 appendBlock 入缓冲时必须同时计入接收口径——旧实现只 appendBlock，导致每条新 Range
// 流漏计首块、窗口速率系统性偏低，尾片可能误触发降速。
func TestReadTaskCountsProbeFirstBlock(t *testing.T) {
	chunkNetReset()
	t.Cleanup(chunkNetReset)
	run, _ := newMultiSourceTestRun(t, multiSourceURLs(2), 2, 4, false)
	first := make([]byte, 32<<10)
	task := &chunkTask{index: 1, start: 0, end: int64(len(first)) - 1, state: chunkTaskRunning}
	if err := run.readTask(task, run.sources[0], &chunkStream{first: first}); err != nil {
		t.Fatalf("readTask 意外报错: %v", err)
	}
	want := int64(len(first))
	run.mu.Lock()
	windowRecv, layerRecv := run.windowRecv, run.netRecvTotal
	run.mu.Unlock()
	procRecv, _ := ChunkNetStats()
	if windowRecv != want || layerRecv != want {
		t.Fatalf("首块必须计入本层/窗口接收口径：windowRecv=%d layerRecv=%d, want %d",
			windowRecv, layerRecv, want)
	}
	// stream.first 来自 readProbeFirst（已在唯一 socket 读点计进程 netRecv），readTask 不得重复计。
	if procRecv != 0 {
		t.Fatalf("stream.first 不得在 readTask 重复计进程 netRecv，procRecv=%d", procRecv)
	}
	if got := run.taskReceived(task); got != want {
		t.Fatalf("首块仍必须写入分片缓冲，received=%d, want %d", got, want)
	}
}

// TestSettleWindowLogsNetFields 决策日志必须能区分「接收 / 交付 / 冗余 / 账本 / 分层」（P0-8），
// 且进程级字段已改名 proc_net_*（避免被误当成本层指标）。
func TestSettleWindowLogsNetFields(t *testing.T) {
	chunkNetReset()
	run, logBuf := newMultiSourceTestRun(t, multiSourceURLs(2), 2, 4, true)
	run.mu.Lock()
	run.windowRecv = 2 << 20
	run.windowBytes = 3 << 19
	run.windowStart = time.Now().Add(-chunkAdaptiveWindow)
	run.mu.Unlock()
	run.settleWindow(time.Now(), true)
	log := logBuf.String()
	for _, want := range []string{
		"真分片下载自适应并发决策",
		"window_bytes=", "window_sent_bytes=", "window_speed=",
		"proc_net_recv=", "proc_net_eff=", "proc_net_redundant=",
		"quota_used=", "quota_max=", "source_tier=", "slow_tier=",
	} {
		if !strings.Contains(log, want) {
			t.Errorf("决策日志应包含 %q:\n%s", want, log)
		}
	}
}

// TestCompletionLogLayerNetFields 完成日志的本层口径必须来自 run 级累计值（并发下载时
// 进程级计数器会互相累加，不能当本层指标），进程级字段改名 proc_net_* 保留。
func TestCompletionLogLayerNetFields(t *testing.T) {
	chunkNetReset()
	t.Cleanup(chunkNetReset)
	run, logBuf := newMultiSourceTestRun(t, multiSourceURLs(2), 2, 4, false)
	// 进程级先有别的下载留下的噪声（3MB 收 / 3MB 交），本层只有 1MB 收 / 0.75MB 交
	chunkNetRecvAdd(3 << 20)
	chunkNetEffAdd(3 << 20)
	run.mu.Lock()
	run.netRecvTotal = 1 << 20
	run.netEffTotal = 3 << 18
	run.mu.Unlock()
	run.logCompletion()
	log := logBuf.String()
	for _, want := range []string{
		"真分片下载完成",
		"layer_net_recv=1048576", "layer_net_eff=786432", "layer_net_redundant=262144",
		"proc_net_recv=", "proc_net_eff=", "proc_net_redundant=",
	} {
		if !strings.Contains(log, want) {
			t.Errorf("完成日志应包含 %q:\n%s", want, log)
		}
	}
	if strings.Contains(log, " net_recv=") || strings.Contains(log, " net_eff=") ||
		strings.Contains(log, " net_redundant=") {
		t.Errorf("旧的无前缀 net_* 字段已改名，绝不能再出现（会被误读为本层指标）:\n%s", log)
	}
}
