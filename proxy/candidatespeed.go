// candidatespeed.go —— url-redirect 候选的「实测速度记忆 + 连续失败熔断」：
//
// 目的：竞速（hedge）只保证「谁先回话」，不保证「谁下得快」。实测同一资产在不同镜像站
// 之间吞吐差 14 倍（929KB/s 对 65KB/s），而 round-robin 会把约 1/N 的请求派给最慢的那个
// ——这是「同一镜像有时 1 分钟有时 10 分钟」的主因。本文件让 selectCandidate 的放行顺序
// 变成「按实测下载速率从高到低」，慢源自动降级；连续失败的源进冷却队列（**仍排最后可
// 尝试**——路径目标没有直连回退，不能直接删候选）。
//
// 为什么不在探测阶段多读 256KB 来测速（借鉴 YunX / GitHubMirror 的做法）：
//   - 探测阶段的每一字节都发生在 commit 之前，多读 256KB 会把首字节时间直接推后：
//     65KB/s 的慢源要 4 秒，而 docker 客户端只等约 30s 响应头、curl 用户等的是首字节；
//   - 这段字节对落选的候选只能丢弃（不能复用给客户端，因为胜者可能不是它），
//     等于用「真实用户可见的首字节延迟」换「选源收益」，代价明显大于收益；
//   - 探测阶段的 TTFB 只反映「响应头快」，不反映吞吐：把它当速度信号会把「秒回但龟速」
//     的源排到最前，与目的正好相反。
// 因此本文件的评分输入**全部来自真实传输**，一分额外预读都没有：
//   - 正式样本：commit 之后主路径流式阶段的「首窗口」速率（读到 256KB 或满 1s 先到者
//     结算，见 speedSampler）——这些字节本来就要写给客户端，取速率是零成本；
//   - 冷启动：没有足够样本的候选保持现有 round-robin 顺序（不猜、不惩罚），
//     样本数达到 min-samples 前不参与评分排序。
// 样本只取「首窗口」，天然是单源速率：慢速升级至少要等满 slow-download-window（默认 10s）、
// 时间驱动补充至少等满 blob-concurrency-interval（默认 5m），都远晚于 1s 采样窗口，
// 因此多源合并后的聚合速率不会被误记成某一个源的速度。
//
// 熔断（breaker）语义：
//   - 候选一次尝试失败（网络错误 / 超时 / 未过 success-check）累加连续失败计数；
//     **被取消**（其他候选胜出 / 扫描总预算到期）与自引用候选跳过不计——那不是源的错；
//   - 连续失败达到 url-redirect-breaker-failures（默认 3）→ 进入冷却
//     url-redirect-breaker-cooldown（默认 10m），冷却期内排到候选顺序最后；
//   - 任何一次成功立即清零连续失败计数并解除熔断（不用等冷却）；
//   - 冷却到期自动解除并把计数清零（重新给一轮机会），否则第一次失败就会立刻再次熔断，
//     等于永久拉黑一个可能已经恢复的源。
// 记录维度是「候选来源」（scheme://host[:port]，见 candidateSpeedKey）：同一镜像站的
// 不同模板共享一条速度记忆；进程内存储，重启清零（可接受——冷启动退化为现状）。

package proxy

import (
	"fmt"
	"log/slog"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"

	"proxy-cache/config"
)

// 候选速度记忆与采样的内部常量。
const (
	// candidateSpeedAlpha EWMA 的新样本权重：0.35 让 3～4 个样本就能把一次离群值洗掉，
	// 同时保住「最近几个样本」的趋势（镜像站限速变化以分钟级为主）。
	candidateSpeedAlpha = 0.35
	// candidateSpeedSampleBytes 单个正式样本的采样字节上限：256KB。
	candidateSpeedSampleBytes = 256 << 10
	// candidateSpeedSampleWindow 单个正式样本的采样时长上限：1s。
	// 与字节上限「先到者结算」：快源约 0.26s 读到 256KB 就结算（不必等满 1s），
	// 慢源（65KB/s）1 秒只读到 65KB 也照样结算（再等只会让慢源更晚被降级）。
	candidateSpeedSampleWindow = time.Second
	// candidateSpeedMaxEntries 进程内统计条目上限（防御性内存上界）：key 是候选来源 host，
	// 正常配置下一只手数得过来；上限只兜底「模板里含入站 host 导致 key 空间发散」的极端情况。
	candidateSpeedMaxEntries = 1024
	// candidateSpeedEvictIdle 条目淘汰的空闲阈值：超过该时长既无样本也无失败即整条丢弃
	// （评分 TTL 只管「评分失效」，本阈值负责把整条统计从 map 里清出去）。
	candidateSpeedEvictIdle = 30 * time.Minute
)

// candidateSpeedKey 返回候选的统计维度 key：优先「scheme://host[:port]」——同一镜像站的
// 不同模板（如不同路径前缀、不同占位符）共享同一条速度记忆；URL 解析失败（异常模板
// 展开结果）时退化为完整候选 URL，保证总能得到一个稳定 key。
func candidateSpeedKey(rawURL string) string {
	u, err := url.Parse(rawURL)
	if err != nil || u.Host == "" {
		return rawURL
	}
	scheme := u.Scheme
	if scheme == "" {
		scheme = "http"
	}
	return scheme + "://" + u.Host
}

// candidateStat 一条候选来源（host）的速度记忆与熔断状态（只在 store 锁内读写）。
type candidateStat struct {
	// rateEWMA 指数加权移动平均速率（B/s）；samples 为 0 时无意义。
	rateEWMA float64
	// samples 当前 TTL 窗口内累计的正式样本数（TTL 过期后清零）。
	samples int
	// updatedAt 最后一次样本时刻（评分 TTL 的判定基线）。
	updatedAt time.Time
	// consecutiveFailures 连续失败次数（任何一次成功立即清零）。
	consecutiveFailures int
	// breakerUntil 熔断冷却截止时刻（零值 = 未熔断）。
	breakerUntil time.Time
	// lastFailureAt 最后一次失败时刻（仅用于日志与条目淘汰）。
	lastFailureAt time.Time
}

// candidateState 一次排序/日志所需的候选状态快照（由 stateAt 计算，见其注释）。
type candidateState struct {
	// score 评分（B/s）；hasScore=false 时无效。
	score float64
	// samples 当前有效样本数。
	samples int
	// hasScore 是否可参与评分排序（样本数 >= 生效 min-samples 且未过 TTL）。
	hasScore bool
	// breaker 是否处于熔断冷却中（冷却期内排到候选顺序最后）。
	breaker bool
	// breakerUntil 冷却截止时刻（breaker=true 时有效）。
	breakerUntil time.Time
	// consecutiveFailures 当前连续失败次数。
	consecutiveFailures int
}

// candidateSpeedStore 候选速度记忆与熔断状态的进程内存储（Server 级单例）。
type candidateSpeedStore struct {
	// mu 保护 stats（候选放行顺序与样本写入来自不同请求的并发 goroutine）。
	mu sync.Mutex
	// stats key = candidateSpeedKey → 统计。
	stats map[string]*candidateStat
	// now 当前时刻（测试注入假时钟用；nil = time.Now）。
	now func() time.Time
}

// newCandidateSpeedStore 创建空的候选速度记忆表。
func newCandidateSpeedStore() *candidateSpeedStore {
	return &candidateSpeedStore{stats: make(map[string]*candidateStat)}
}

// nowTime 返回当前时刻（测试可注入假时钟）。
func (st *candidateSpeedStore) nowTime() time.Time {
	if st != nil && st.now != nil {
		return st.now()
	}
	return time.Now()
}

// stateAt 返回该 key 在 now 时刻的排序状态，并顺手做两件惰性维护（都在锁内完成）：
//   - 评分 TTL 过期 → 清零样本与 EWMA（回到冷启动顺序：不惩罚也不优待）；
//   - 熔断冷却到期 → 解除熔断并把连续失败计数清零（「冷却结束自动恢复试探」：给该源
//     全新一轮机会，否则第一次失败就会立刻再次熔断，等于永久拉黑）。
//
// key 不存在时返回零值状态（无评分、未熔断 = 冷启动，按 round-robin 顺序）。
func (st *candidateSpeedStore) stateAt(key string, now time.Time, eff config.Options) candidateState {
	if st == nil {
		return candidateState{}
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	stat := st.stats[key]
	if stat == nil {
		return candidateState{}
	}
	st.refreshLocked(stat, now, eff)
	minSamples := eff.URLRedirectSpeedMinSamples
	if minSamples < 1 {
		minSamples = 1 // 显式 0/1 = 单个真实样本即可参与评分
	}
	return candidateState{
		score:               stat.rateEWMA,
		samples:             stat.samples,
		hasScore:            stat.samples >= minSamples && stat.rateEWMA > 0,
		breaker:             !stat.breakerUntil.IsZero() && now.Before(stat.breakerUntil),
		breakerUntil:        stat.breakerUntil,
		consecutiveFailures: stat.consecutiveFailures,
	}
}

// refreshLocked 施加「评分 TTL + 熔断冷却到期」两条惰性维护（调用方必须持锁）。
func (st *candidateSpeedStore) refreshLocked(stat *candidateStat, now time.Time, eff config.Options) {
	if stat.samples > 0 && (eff.URLRedirectSpeedTTL <= 0 || now.Sub(stat.updatedAt) > eff.URLRedirectSpeedTTL) {
		stat.samples, stat.rateEWMA, stat.updatedAt = 0, 0, time.Time{}
	}
	if !stat.breakerUntil.IsZero() && !now.Before(stat.breakerUntil) {
		stat.breakerUntil = time.Time{}
		stat.consecutiveFailures = 0
	}
}

// ensureLocked 取出（必要时创建）该 key 的统计条目，并在超过条目上限时淘汰过期条目
// （调用方必须持锁）。淘汰顺序：先按「空闲超过 candidateSpeedEvictIdle」清，仍超限则
// 反复淘汰最久没有活动的条目——绝不让 key 空间发散把内存吃满。
func (st *candidateSpeedStore) ensureLocked(key string, now time.Time) *candidateStat {
	if stat, ok := st.stats[key]; ok {
		return stat
	}
	if len(st.stats) >= candidateSpeedMaxEntries {
		for k, s := range st.stats {
			if now.Sub(s.updatedAt) > candidateSpeedEvictIdle && now.Sub(s.lastFailureAt) > candidateSpeedEvictIdle {
				delete(st.stats, k)
			}
		}
		for len(st.stats) >= candidateSpeedMaxEntries {
			var oldestKey string
			var oldestAt time.Time
			for k, s := range st.stats {
				at := s.updatedAt
				if s.lastFailureAt.After(at) {
					at = s.lastFailureAt
				}
				if oldestKey == "" || at.Before(oldestAt) {
					oldestKey, oldestAt = k, at
				}
			}
			if oldestKey == "" {
				break
			}
			delete(st.stats, oldestKey)
		}
	}
	stat := &candidateStat{}
	st.stats[key] = stat
	return stat
}

// addSample 记录一次正式速度样本（EWMA 并入），返回更新后的评分与样本数（供日志）。
// ttl<=0（显式关闭速度记忆）时直接忽略：不记录、不建条目。
func (st *candidateSpeedStore) addSample(key string, rateBps float64, eff config.Options, now time.Time) (score float64, samples int) {
	if st == nil || eff.URLRedirectSpeedTTL <= 0 || rateBps <= 0 {
		return 0, 0
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	stat := st.ensureLocked(key, now)
	// 先把过期的旧评分清掉：过期样本不该参与 EWMA（否则一次被限流的旧速率会拖住新样本）
	st.refreshLocked(stat, now, eff)
	if stat.samples == 0 || stat.rateEWMA <= 0 {
		stat.rateEWMA = rateBps
	} else {
		stat.rateEWMA = candidateSpeedAlpha*rateBps + (1-candidateSpeedAlpha)*stat.rateEWMA
	}
	stat.samples++
	stat.updatedAt = now
	return stat.rateEWMA, stat.samples
}

// recordFailure 记录一次候选失败：连续失败达到阈值即打开熔断冷却。
// 返回 (当前连续失败数, 本次是否新打开熔断, 冷却截止时刻)。
// 阈值或冷却 <=0 表示熔断关闭：不累加、不建条目（熔断关闭时失败计数没有任何消费方）。
// 已在冷却中时不延长冷却（以首次触发的冷却窗口为准，避免一个彻底不可用的源被无限延长）。
func (st *candidateSpeedStore) recordFailure(key string, eff config.Options, now time.Time) (consecutive int, opened bool, until time.Time) {
	if st == nil || eff.URLRedirectBreakerFailures <= 0 || eff.URLRedirectBreakerCooldown <= 0 {
		return 0, false, time.Time{}
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	stat := st.ensureLocked(key, now)
	stat.consecutiveFailures++
	stat.lastFailureAt = now
	if stat.consecutiveFailures >= eff.URLRedirectBreakerFailures && stat.breakerUntil.IsZero() {
		stat.breakerUntil = now.Add(eff.URLRedirectBreakerCooldown)
		return stat.consecutiveFailures, true, stat.breakerUntil
	}
	return stat.consecutiveFailures, false, stat.breakerUntil
}

// recordSuccess 记录一次候选成功：连续失败计数清零、熔断立即解除（不用等冷却）。
// 返回 (是否解除了熔断, 解除前的连续失败数) 供日志。
func (st *candidateSpeedStore) recordSuccess(key string, now time.Time) (recovered bool, previous int) {
	if st == nil {
		return false, 0
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	stat := st.stats[key]
	if stat == nil {
		return false, 0
	}
	recovered = !stat.breakerUntil.IsZero()
	previous = stat.consecutiveFailures
	stat.consecutiveFailures = 0
	stat.breakerUntil = time.Time{}
	return recovered, previous
}

// speedOrder 计算本轮候选的放行顺序（返回「原始下标」序列）以及可读的排序依据说明。
//
// 排序规则（与需求一一对应）：
//  1. 健康且有评分的候选：按评分从高到低；评分相同按现有 round-robin 轮换位置排；
//  2. 健康但无评分的候选（冷启动 / 样本不足 / 已过 TTL）：按 round-robin 轮换位置排
//     ——冷启动行为与旧版完全一致；
//  3. 熔断冷却中的候选：排到最后（仍会被放行尝试，只是优先级最低）。
//
// start 为本次请求的 round-robin 起始下标（第 1 个请求从 0 开始，之后逐次 +1）。
// url-redirect-speed-aware=false 时返回纯轮换顺序且说明为空（调用方据此跳过排序日志，
// 行为与旧版逐字节一致）。
func (s *Server) speedOrder(candidates []candidate, eff config.Options, start int) (order []int, desc string) {
	n := len(candidates)
	order = make([]int, n)
	if n == 0 {
		return order, ""
	}
	if !eff.URLRedirectSpeedAware {
		// 关闭速度感知：完全沿用旧的 round-robin 顺序（不排序、不记录、不熔断）
		for i := 0; i < n; i++ {
			order[i] = (start + i) % n
		}
		return order, ""
	}
	now := s.speed.nowTime()
	// rank 是排序用的临时结构：group 0 有评分 > 1 无评分 > 2 熔断中
	type rank struct {
		// idx 候选在原始列表中的下标。
		idx int
		// rot 该候选在本轮 round-robin 中的位置（0 = 本轮最先被轮到的候选）：
		// 同分 / 无评分时按它排序，因此冷启动顺序与旧版「(start+i)%n」逐项一致。
		rot int
		// group 排序分组（0 有评分 / 1 无评分 / 2 熔断中）。
		group int
		// state 该候选的评分与熔断状态快照。
		state candidateState
	}
	ranks := make([]rank, n)
	for i := 0; i < n; i++ {
		st := s.speed.stateAt(candidateSpeedKey(candidates[i].url), now, eff)
		group := 1
		switch {
		case st.breaker:
			group = 2
		case st.hasScore:
			group = 0
		}
		ranks[i] = rank{idx: i, rot: (i - start + n) % n, group: group, state: st}
	}
	sort.SliceStable(ranks, func(a, b int) bool {
		if ranks[a].group != ranks[b].group {
			return ranks[a].group < ranks[b].group
		}
		// 同属「有评分」组：评分高的先（评分相同回落到轮换位置）
		if ranks[a].group == 0 && ranks[a].state.score != ranks[b].state.score {
			return ranks[a].state.score > ranks[b].state.score
		}
		return ranks[a].rot < ranks[b].rot
	})
	parts := make([]string, 0, n)
	for i, rk := range ranks {
		order[i] = rk.idx
		parts = append(parts, fmt.Sprintf("%d:%s", rk.idx, candidateStateDesc(rk.state, now)))
	}
	return order, strings.Join(parts, " ")
}

// candidateStateDesc 把候选状态渲染成日志里的一行可读摘要（选源顺序日志用）：
// 形如 "score=929KB/s samples=4" / "cold"（无评分）/ "breaker(cooldown_left=8m0s ...)"；
// 冷却剩余按传入的 now 计算（与排序使用同一份时钟，测试注入假时钟时同样正确）。
func candidateStateDesc(st candidateState, now time.Time) string {
	switch {
	case st.breaker:
		return fmt.Sprintf("breaker(cooldown_left=%s consecutive_failures=%d)",
			st.breakerUntil.Sub(now).Round(time.Second), st.consecutiveFailures)
	case st.hasScore:
		return fmt.Sprintf("score=%s samples=%d", humanBytesPerSec(int64(st.score), time.Second), st.samples)
	case st.samples > 0:
		return fmt.Sprintf("cold(samples=%d)", st.samples)
	default:
		return "cold"
	}
}

// //////////////////  候选状态记录（选源管线调用点）  //////////////////////////////////////

// noteCandidateFailure 记录一次候选失败（熔断状态机入口）：连续失败达到阈值时输出
// Warn 级「候选熔断打开」日志。非熔断类失败（未达阈值）只更新状态、不刷日志——候选
// 失败本身已在 candidates.go 的既有 Warn 日志里留痕，这里只补状态变化的可观测性。
func (s *Server) noteCandidateFailure(candURL string, eff config.Options) {
	if s.speed == nil || !eff.URLRedirectSpeedAware {
		return
	}
	key := candidateSpeedKey(candURL)
	consecutive, opened, until := s.speed.recordFailure(key, eff, s.speed.nowTime())
	if !opened {
		return
	}
	s.log.Warn("候选熔断打开（连续失败达到阈值，冷却期内排到候选顺序最后，仍会尝试）",
		"candidate", truncate(candURL, 300),
		"host", key,
		"consecutive_failures", consecutive,
		"cooldown", eff.URLRedirectBreakerCooldown.String(),
		"until", until.Format(time.RFC3339))
}

// noteCandidateSuccess 记录一次候选成功：连续失败清零、熔断立即解除。
// 若本次成功解除了一个正在冷却中的熔断，输出 Info 级「候选熔断恢复」日志。
func (s *Server) noteCandidateSuccess(candURL string, eff config.Options) {
	if s.speed == nil || !eff.URLRedirectSpeedAware {
		return
	}
	key := candidateSpeedKey(candURL)
	recovered, previous := s.speed.recordSuccess(key, s.speed.nowTime())
	if !recovered {
		return
	}
	s.log.Info("候选熔断恢复（成功即解除熔断，连续失败计数清零）",
		"candidate", truncate(candURL, 300),
		"host", key,
		"consecutive_failures", previous)
}

// //////////////////  真实传输速度采样  ////////////////////////////////////////////////////

// speedSampler 一次流式回源的候选速度采样器：只统计真实传输（见文件头取舍说明）。
type speedSampler struct {
	// st 速度记忆表（nil = 关闭速度感知，observe 全部空转）。
	st *candidateSpeedStore
	// log 日志器（nil 时不输出样本日志）。
	log *slog.Logger
	// eff 本次请求的生效配置（取评分 TTL / min-samples）。
	eff config.Options
	// url 本次胜出候选的 URL（统计 key 由 candidateSpeedKey 从 host 截取）。
	url string
	// base 采样基线字节数（commit 与首块写出之后的总量）：探测阶段读到的首块不计入样本
	// ——那段时间主要花在建连 / 重定向 / token dance 上，混进来会系统性低估真实吞吐。
	base int64
	// startedAt 采样窗口起点（首块写完之后）。
	startedAt time.Time
	// done 样本已结算（一条流只记一次样本）。
	done bool
}

// newSpeedSampler 为本次胜出候选创建采样器：速度感知关闭（或 store 缺失）时返回 nil，
// 调用方对 nil 调用 observe 是安全的（空转）。
//
// base 传「commit 后已写出的总字节数」：采样只认此后的真实传输速率。
func (s *Server) newSpeedSampler(res *probeResult, base int64, eff config.Options) *speedSampler {
	if s.speed == nil || !eff.URLRedirectSpeedAware || eff.URLRedirectSpeedTTL <= 0 || res == nil {
		return nil
	}
	return &speedSampler{
		st:        s.speed,
		log:       s.log,
		eff:       eff,
		url:       res.url,
		base:      base,
		startedAt: s.speed.nowTime(),
	}
}

// observe 用「当前累计已写字节数」推进采样：读到 256KB 或满 1s（先到者）即结算一个样本
// 并停止采样（一条流只贡献一个样本，避免长流把一次异常速率反复放大成评分）。
func (p *speedSampler) observe(total int64) {
	if p == nil || p.done {
		return
	}
	got := total - p.base
	if got <= 0 {
		return
	}
	now := p.st.nowTime()
	elapsed := now.Sub(p.startedAt)
	if got < candidateSpeedSampleBytes && elapsed < candidateSpeedSampleWindow {
		return
	}
	if elapsed <= 0 {
		return
	}
	p.done = true
	rate := float64(got) / elapsed.Seconds()
	score, samples := p.st.addSample(candidateSpeedKey(p.url), rate, p.eff, now)
	if p.log == nil {
		return
	}
	p.log.Info("候选速度评分更新（按真实传输首窗口速率，未额外预读）",
		"candidate", truncate(p.url, 300),
		"host", candidateSpeedKey(p.url),
		"bytes", got,
		"elapsed", elapsed.Round(time.Millisecond).String(),
		"speed", humanBytesPerSec(got, elapsed),
		"samples", samples,
		"score", humanBytesPerSec(int64(score), time.Second))
}
