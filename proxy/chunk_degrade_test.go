// chunk_degrade_test.go —— P0-2「没失败但掉速」的自适应回退用例。
//
// 既有状态机只有「失败才减路」，实测的坑是：某个源/链路变慢但没有任何 error，自适应
// 会一直维持高并发（白开连接、白占票）。本用例锁定：
//   - 聚合速率连续 2 个窗口低于「参考窗口」（掉速前的上一窗口）的 70% → 减 1 路；
//   - 单窗口抖动（掉下去又回来）不算掉速（只 pending，不背压）；
//   - 减路后进入与「加路增益」共用的 cooldown（2 个窗口内不再加/再减），避免震荡；
//   - 已在下限（chunkAdaptiveMinLanes）时只记录 degrade_floor，不再减路。
package proxy

import (
	"testing"
	"time"
)

// degStep 一个窗口的输入与期望决策。
type degStep struct {
	// recvMB 本窗口从上游接收的字节（MB）。
	recvMB float64
	// failures 本窗口失败数。
	failures int
	// wantReason 期望决策原因。
	wantReason string
	// wantLanes 期望决策后的目标路数。
	wantLanes int
}

// TestChunkAdaptiveDegrade 掉速回退的完整序列：基线 → 加路 → 掉速 pending → 回退 →
// 冷却（不震荡）→ 冷却结束后才允许重新探测加路。
func TestChunkAdaptiveDegrade(t *testing.T) {
	a := newChunkAdaptive(4, 8, 2*time.Second)
	steps := []degStep{
		{8, 0, "window_baseline", 4}, // 基线（4MB/s）
		{8, 0, "add_lane", 5},        // 加一路
		{8, 0, "gain_below_threshold", 5},
		{2, 0, "degrade_pending", 5}, // 掉到 1MB/s（< 4MB/s × 70%）→ 先观察
		{2, 0, "degrade_backoff", 4}, // 连续第 2 个窗口仍低于参考 → 回退一路
		{2, 0, "cooldown", 4},        // 冷却窗口 1：绝不加路
		{2, 0, "cooldown", 4},        // 冷却窗口 2
		{2, 0, "add_lane", 5},        // 冷却结束：允许再探一次（加一路）
	}
	for i, st := range steps {
		dec := a.observe(int64(st.recvMB*float64(1<<20)), 2*time.Second, st.failures)
		if dec.reason != st.wantReason || a.lanes != st.wantLanes {
			t.Fatalf("第 %d 个窗口: reason=%s lanes=%d, want reason=%s lanes=%d",
				i+1, dec.reason, a.lanes, st.wantReason, st.wantLanes)
		}
	}
}

// TestChunkAdaptiveDegradeTransient 单窗口抖动不掉路（掉下去又回来 → 恢复，不加不减）。
func TestChunkAdaptiveDegradeTransient(t *testing.T) {
	a := newChunkAdaptive(4, 8, 2*time.Second)
	a.observe(8<<20, 2*time.Second, 0) // 基线 4MB/s
	a.observe(8<<20, 2*time.Second, 0) // 加一路（5）
	dec := a.observe(2<<20, 2*time.Second, 0)
	if dec.reason != "degrade_pending" || a.lanes != 5 {
		t.Fatalf("首个掉速窗口只应 pending（lanes 不变），得到 reason=%s lanes=%d", dec.reason, a.lanes)
	}
	dec = a.observe(8<<20, 2*time.Second, 0)
	if dec.reason != "degrade_recovered" || a.lanes != 5 {
		t.Fatalf("速率恢复应清零掉速序列且不动路数，得到 reason=%s lanes=%d", dec.reason, a.lanes)
	}
}

// TestChunkAdaptiveDegradeAtFloor 已在下限时掉速只记录 degrade_floor，不再减路。
func TestChunkAdaptiveDegradeAtFloor(t *testing.T) {
	a := newChunkAdaptive(2, 2, 2*time.Second) // 下限 = 上限 = 2
	a.observe(8<<20, 2*time.Second, 0)         // 基线
	a.observe(8<<20, 2*time.Second, 0)         // lanes_at_max（不动）
	if dec := a.observe(1<<20, 2*time.Second, 0); dec.reason != "degrade_pending" {
		t.Fatalf("首个掉速窗口应 pending，得到 %s", dec.reason)
	}
	dec := a.observe(1<<20, 2*time.Second, 0)
	if dec.reason != "degrade_floor" || a.lanes != 2 {
		t.Fatalf("已在下限时应记录 degrade_floor 且不减路，得到 reason=%s lanes=%d", dec.reason, a.lanes)
	}
}

// TestChunkAdaptiveDegradeVsAddGainNoOscillation「回退/加路不震荡」5 序列：
// 掉速回退后，冷却窗口内绝不允许出现 add_lane；冷却结束后才恢复加路探测。
func TestChunkAdaptiveDegradeVsAddGainNoOscillation(t *testing.T) {
	type seqStep struct {
		recvMB    float64
		wantLanes int
		wantNoAdd bool
	}
	seq := []seqStep{
		{8, 4, true},  // 基线（不加）
		{8, 5, false}, // 加一路
		{8, 5, true},  // 增益不足（不加）
		{2, 5, true},  // 掉速 pending（不加）
		{2, 4, true},  // 回退一路
		{2, 4, true},  // cooldown
		{2, 4, true},  // cooldown
	}
	a := newChunkAdaptive(4, 8, 2*time.Second)
	for i, st := range seq {
		dec := a.observe(int64(st.recvMB*float64(1<<20)), 2*time.Second, 0)
		if a.lanes != st.wantLanes {
			t.Fatalf("第 %d 步 lanes=%d, want %d（reason=%s）", i+1, a.lanes, st.wantLanes, dec.reason)
		}
		if st.wantNoAdd && dec.reason == "add_lane" {
			t.Fatalf("第 %d 步不应加路（掉速/冷却期震荡），reason=%s", i+1, dec.reason)
		}
	}
}
