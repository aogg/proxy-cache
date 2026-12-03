package proxy

// candidatespeed_test.go —— 候选「实测速度记忆 + 连续失败熔断」的纯逻辑单测：
// 全部直接驱动 candidateSpeedStore / Server.speedOrder（不启动任何上游、不发网络请求）：
//   - 选源排序：有评分按速率降序、评分相同按 round-robin 轮换、无评分（冷启动）保持
//     round-robin 顺序、熔断中的候选排最后（仍可尝试）；
//   - 熔断状态机：连续失败达到阈值打开、任何成功立即解除并清零、冷却到期自动恢复并清零
//     连续失败计数、阈值<=0 时完全关闭；
//   - TTL：样本过期后回到「无评分」（冷启动顺序），不再影响排序。

import (
	"strings"
	"testing"
	"time"

	"proxy-cache/config"
)

// fakeClock 可推进的假时钟（注入 candidateSpeedStore.now，保证时序断言不依赖真实时间）。
type fakeClock struct {
	// t 当前假时刻。
	t time.Time
}

// now 返回当前假时刻。
func (c *fakeClock) now() time.Time { return c.t }

// advance 把假时钟向前推进 d。
func (c *fakeClock) advance(d time.Duration) { c.t = c.t.Add(d) }

// newSpeedTestStore 构造注入了假时钟的速度记忆表与 Server（仅 speed/log 两个字段被用到）。
func newSpeedTestStore(t *testing.T) (*candidateSpeedStore, *fakeClock, *Server) {
	t.Helper()
	clk := &fakeClock{t: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	st := newCandidateSpeedStore()
	st.now = clk.now
	return st, clk, &Server{speed: st, log: quietLogger()}
}

// speedEff 组装速度感知相关的生效配置（字段值即全局缺省值，可再覆盖）。
func speedEff(mutate func(o *config.Options)) config.Options {
	o := config.Options{
		URLRedirectSpeedAware:      true,
		URLRedirectSpeedTTL:        10 * time.Minute,
		URLRedirectSpeedMinSamples: 3,
		URLRedirectBreakerFailures: 3,
		URLRedirectBreakerCooldown: 10 * time.Minute,
	}
	if mutate != nil {
		mutate(&o)
	}
	return o
}

// speedCandidates 构造三个候选（慢 / 快 / 从未采样）。
func speedCandidates() []candidate {
	return []candidate{
		{url: "https://slow.example.com/obj"},
		{url: "https://fast.example.com/obj"},
		{url: "https://cold.example.com/obj"},
	}
}

// seedScore 给某个候选写入 n 条同速率样本（走真实 store 入口，与应用路径一致）。
func seedScore(st *candidateSpeedStore, clk *fakeClock, eff config.Options, rawURL string, rate float64, n int) {
	for i := 0; i < n; i++ {
		st.addSample(candidateSpeedKey(rawURL), rate, eff, clk.now())
		clk.advance(time.Second) // 拉开样本时间，避免被同一次 TTL 判定影响
	}
}

// TestCandidateSpeedKey 校验统计维度是「候选来源 host」：同一镜像站的不同路径共享一条
// 记忆；解析失败时退化为完整 URL。
func TestCandidateSpeedKey(t *testing.T) {
	cases := map[string]string{
		"https://gh-proxy.com/https://github.com/a/b.zip": "https://gh-proxy.com",
		"https://gh-proxy.com:8443/x?y=1":                 "https://gh-proxy.com:8443",
		"http://mirror.internal/v2/a/blobs/sha256:abc":    "http://mirror.internal",
		"not a url": "not a url",
	}
	for in, want := range cases {
		if got := candidateSpeedKey(in); got != want {
			t.Errorf("candidateSpeedKey(%q) = %q, want %q", in, got, want)
		}
	}
}

// TestSpeedOrderByScore 验证「有评分按速率从高到低」：
// fast(2MB/s) → slow(100KB/s) → cold(无评分)。
func TestSpeedOrderByScore(t *testing.T) {
	st, clk, s := newSpeedTestStore(t)
	eff := speedEff(nil)
	cands := speedCandidates()
	seedScore(st, clk, eff, cands[1].url, 2<<20, 3)
	seedScore(st, clk, eff, cands[0].url, 100<<10, 3)

	order, desc := s.speedOrder(cands, eff, 0)
	want := []int{1, 0, 2}
	if len(order) != len(want) {
		t.Fatalf("order = %v, want %v", order, want)
	}
	for i := range want {
		if order[i] != want[i] {
			t.Fatalf("order = %v, want %v（快源在前、慢源次之、冷启动最后）", order, want)
		}
	}
	if !strings.Contains(desc, "score=") || !strings.Contains(desc, "cold") {
		t.Errorf("排序说明应含各候选的评分/冷启动状态，实际: %q", desc)
	}
}

// TestSpeedOrderTieUsesRoundRobin 验证「评分相同按现有 round-robin 轮换」：
// 两个同分候选，start=0 时按原始顺序，start=1 时轮换到另一个在前。
func TestSpeedOrderTieUsesRoundRobin(t *testing.T) {
	st, clk, s := newSpeedTestStore(t)
	eff := speedEff(nil)
	cands := speedCandidates()
	seedScore(st, clk, eff, cands[0].url, 1<<20, 3)
	// 两个候选同速率：先给 cands[1] 补同样速率（EWMA 会不同，因此改用直接写同值样本后
	// 再校正：用相同速率的 3 个样本让两者 EWMA 都精确等于该速率）
	seedScore(st, clk, eff, cands[1].url, 1<<20, 3)

	order0, _ := s.speedOrder(cands, eff, 0)
	if order0[0] != 0 || order0[1] != 1 {
		t.Errorf("start=0 同分应按轮换位置排 0,1，实际 %v", order0)
	}
	order1, _ := s.speedOrder(cands, eff, 1)
	if order1[0] != 1 || order1[1] != 0 {
		t.Errorf("start=1 同分应轮换为 1,0，实际 %v", order1)
	}
}

// TestSpeedOrderColdStartKeepsRoundRobin 验证冷启动（完全没有样本）时顺序与旧版
// round-robin 完全一致：第 1 个请求 0,1,2，第 2 个请求 1,2,0。
func TestSpeedOrderColdStartKeepsRoundRobin(t *testing.T) {
	_, _, s := newSpeedTestStore(t)
	eff := speedEff(nil)
	cands := speedCandidates()

	for start, want := range map[int][]int{
		0: {0, 1, 2},
		1: {1, 2, 0},
		2: {2, 0, 1},
	} {
		order, _ := s.speedOrder(cands, eff, start)
		for i := range want {
			if order[i] != want[i] {
				t.Fatalf("start=%d order = %v, want %v（冷启动保持 round-robin）", start, order, want)
			}
		}
	}
}

// TestSpeedOrderBreakerLast 验证熔断中的候选排到最后（但仍出现在顺序里，绝不被删除）：
// 即使它的历史评分最高，冷却期内也只能排在最后才被放行。
func TestSpeedOrderBreakerLast(t *testing.T) {
	st, clk, s := newSpeedTestStore(t)
	eff := speedEff(nil)
	cands := speedCandidates()
	seedScore(st, clk, eff, cands[2].url, 9<<20, 3) // 冷候选历史评分最高
	for i := 0; i < eff.URLRedirectBreakerFailures; i++ {
		st.recordFailure(candidateSpeedKey(cands[2].url), eff, clk.now())
	}
	order, desc := s.speedOrder(cands, eff, 0)
	if order[len(order)-1] != 2 {
		t.Fatalf("熔断候选应排最后，实际 order=%v desc=%q", order, desc)
	}
	if len(order) != len(cands) {
		t.Fatalf("熔断候选不能被删除（路径目标无直连回退），order=%v", order)
	}
	if !strings.Contains(desc, "breaker(") {
		t.Errorf("排序说明应标注熔断状态，实际: %q", desc)
	}
}

// TestSpeedOrderDisabledKeepsLegacyOrder 验证 url-redirect-speed-aware=false 时
// 完全恢复旧行为：纯 round-robin 顺序，且不产生排序说明（调用方据此不输出排序日志）。
func TestSpeedOrderDisabledKeepsLegacyOrder(t *testing.T) {
	st, clk, s := newSpeedTestStore(t)
	eff := speedEff(func(o *config.Options) { o.URLRedirectSpeedAware = false })
	cands := speedCandidates()
	seedScore(st, clk, eff, cands[1].url, 9<<20, 3) // 有关闭开关时样本不参与排序

	order, desc := s.speedOrder(cands, eff, 1)
	want := []int{1, 2, 0}
	for i := range want {
		if order[i] != want[i] {
			t.Fatalf("关闭速度感知后应为纯轮换顺序 %v，实际 %v", want, order)
		}
	}
	if desc != "" {
		t.Errorf("关闭速度感知时不应产生排序说明，实际: %q", desc)
	}
}

// TestCandidateSpeedTTLExpiry 验证样本过期（TTL）后回到「无评分」：
// 过期前有评分、过期后 hasScore=false 且样本清零。
func TestCandidateSpeedTTLExpiry(t *testing.T) {
	st, clk, s := newSpeedTestStore(t)
	eff := speedEff(nil)
	cands := speedCandidates()
	seedScore(st, clk, eff, cands[0].url, 4<<20, 3)

	order, _ := s.speedOrder(cands, eff, 0)
	if order[0] != 0 {
		t.Fatalf("TTL 内应按评分优先 0，实际 %v", order)
	}
	clk.advance(eff.URLRedirectSpeedTTL + time.Minute)
	if got := st.stateAt(candidateSpeedKey(cands[0].url), clk.now(), eff); got.hasScore || got.samples != 0 {
		t.Fatalf("TTL 过期后应回到无评分（hasScore=false samples=0），实际 %+v", got)
	}
	order2, _ := s.speedOrder(cands, eff, 0)
	for i, want := range []int{0, 1, 2} {
		if order2[i] != want {
			t.Fatalf("TTL 过期后应回到冷启动轮换顺序，实际 %v", order2)
		}
	}
}

// TestCandidateBreakerStateMachine 验证熔断状态机的完整路径：
// 连续失败未达阈值不熔断 → 达到阈值打开 → 成功立即解除并清零 → 再次失败从头计数。
func TestCandidateBreakerStateMachine(t *testing.T) {
	st, clk, s := newSpeedTestStore(t)
	eff := speedEff(nil)
	key := "https://mirror.example.com"

	for i := 1; i < eff.URLRedirectBreakerFailures; i++ {
		consecutive, opened, _ := st.recordFailure(key, eff, clk.now())
		if opened || consecutive != i {
			t.Fatalf("第 %d 次失败不应熔断，实际 consecutive=%d opened=%v", i, consecutive, opened)
		}
		if st.stateAt(key, clk.now(), eff).breaker {
			t.Fatalf("第 %d 次失败不应处于熔断态", i)
		}
	}
	consecutive, opened, until := st.recordFailure(key, eff, clk.now())
	if !opened || consecutive != eff.URLRedirectBreakerFailures {
		t.Fatalf("达到阈值应打开熔断，实际 consecutive=%d opened=%v", consecutive, opened)
	}
	if until.IsZero() || !st.stateAt(key, clk.now(), eff).breaker {
		t.Fatalf("打开熔断后应处于冷却态，until=%v", until)
	}

	// 成功：立即解除并清零（不用等冷却到期）
	s.noteCandidateSuccess(key+"/x", eff) // noteCandidateSuccess 用完整 URL，key 会归一化到 host
	if got := st.stateAt(key, clk.now(), eff); got.breaker || got.consecutiveFailures != 0 {
		t.Fatalf("成功应解除熔断并清零连续失败，实际 %+v", got)
	}
	// 再次失败从头计数（第 1 次不熔断）
	if consecutive, opened, _ := st.recordFailure(key, eff, clk.now()); opened || consecutive != 1 {
		t.Fatalf("解除后再次失败应从头计数，实际 consecutive=%d opened=%v", consecutive, opened)
	}
}

// TestCandidateBreakerCooldownAutoRecover 验证「冷却结束自动恢复试探」：
// 冷却到期后熔断解除、连续失败计数清零（不会因为第一次失败就立刻再次熔断），
// 且该候选重新按评分参与排序。
func TestCandidateBreakerCooldownAutoRecover(t *testing.T) {
	st, clk, s := newSpeedTestStore(t)
	eff := speedEff(func(o *config.Options) {
		o.URLRedirectBreakerCooldown = time.Minute
		o.URLRedirectSpeedTTL = time.Hour // 评分不随冷却一起过期，便于验证恢复后重新参与排序
	})
	cands := speedCandidates()
	seedScore(st, clk, eff, cands[0].url, 8<<20, 3)
	for i := 0; i < eff.URLRedirectBreakerFailures; i++ {
		st.recordFailure(candidateSpeedKey(cands[0].url), eff, clk.now())
	}
	order, _ := s.speedOrder(cands, eff, 0)
	if order[len(order)-1] != 0 {
		t.Fatalf("冷却期内应排最后，实际 %v", order)
	}

	clk.advance(eff.URLRedirectBreakerCooldown + time.Second)
	got := st.stateAt(candidateSpeedKey(cands[0].url), clk.now(), eff)
	if got.breaker {
		t.Fatalf("冷却到期应解除熔断，实际 %+v", got)
	}
	if got.consecutiveFailures != 0 {
		t.Fatalf("冷却到期应清零连续失败计数，实际 %d", got.consecutiveFailures)
	}
	order2, _ := s.speedOrder(cands, eff, 0)
	if order2[0] != 0 {
		t.Fatalf("恢复后应按评分重新排到最前，实际 %v", order2)
	}
}

// TestCandidateBreakerDisabled 验证阈值/冷却 <=0 时熔断完全关闭：不打开、不建条目。
func TestCandidateBreakerDisabled(t *testing.T) {
	st, clk, _ := newSpeedTestStore(t)
	eff := speedEff(func(o *config.Options) { o.URLRedirectBreakerFailures = 0 })
	for i := 0; i < 10; i++ {
		if _, opened, _ := st.recordFailure("https://x.example.com", eff, clk.now()); opened {
			t.Fatal("阈值<=0 时不应打开熔断")
		}
	}
	if got := st.stateAt("https://x.example.com", clk.now(), eff); got.breaker {
		t.Fatal("阈值<=0 时不应有熔断状态")
	}
}

// TestCandidateSpeedSamplerWindow 验证采样窗口：字节数不足窗口时按 1s 结算（慢源降级），
// 一次流只结算一次样本（长流不会把一次异常速率反复放大成评分）。
func TestCandidateSpeedSamplerWindow(t *testing.T) {
	st, clk, s := newSpeedTestStore(t)
	eff := speedEff(func(o *config.Options) { o.URLRedirectSpeedMinSamples = 1 })
	res := &probeResult{url: "https://slow.example.com/big.zip"}
	p := s.newSpeedSampler(res, 100, eff)
	if p == nil {
		t.Fatal("速度感知开启时应创建采样器")
	}
	// 窗口内：只写了 200 字节、还没到 1s → 不结算
	p.observe(300)
	if got := st.stateAt(candidateSpeedKey(res.url), clk.now(), eff); got.samples != 0 {
		t.Fatalf("窗口未满不应结算样本，实际 samples=%d", got.samples)
	}
	// 满 1s：按 200 字节/1s 结算（慢源）
	clk.advance(candidateSpeedSampleWindow)
	p.observe(300)
	got := st.stateAt(candidateSpeedKey(res.url), clk.now(), eff)
	if got.samples != 1 {
		t.Fatalf("满 1s 应结算一个样本，实际 samples=%d", got.samples)
	}
	if got.score < 150 || got.score > 250 {
		t.Fatalf("样本速率应约为 200B/s，实际 %.0f", got.score)
	}
	// 再写一大块：已结算，不再产生第二个样本
	p.observe(300 + 4*candidateSpeedSampleBytes)
	if got := st.stateAt(candidateSpeedKey(res.url), clk.now(), eff); got.samples != 1 {
		t.Fatalf("一条流只应结算一个样本，实际 samples=%d", got.samples)
	}
}
