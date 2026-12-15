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
//   - 冷启动：没有足够样本的候选按「乐观先验」与当前最高分同档，靠 round-robin 轮换
//     位置轮流优先（不猜慢、不惩罚、也不永久排最后），保证它们能在有限请求内攒够样本；
//     全部候选都有评分后顺序自然收敛为「按实测速率从高到低」（见 speedOrder 注释）。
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
// 排序规则（乐观探索，见下方「为什么不能把无评分候选排在最后」）：
//  1. 健康但尚无评分的候选（冷启动 / 样本不足 / 已过 TTL）按**乐观先验**处理：参与排序
//     的分数取本轮健康候选中的最高实测分（全都没分时为 0），于是它们与当前最快的候选
//     同档，靠 round-robin 轮换位置轮流排到第一位——它们在有限请求内必然被放行并攒够样本；
//  2. 健康且有评分的候选：按实测评分从高到低；
//  3. 同分（含同为乐观先验的多个候选）按 round-robin 轮换位置排（rot 小的在前），
//     因此「全都没分」时顺序与旧版 (start+i)%n 逐字节一致；
//  4. 熔断冷却中的候选：排到最后（仍会被放行尝试——路径目标没有直连回退，不能删候选）。
//
// 为什么不能把无评分候选排在已评分候选之后（审查问题 2 的根因）：样本只来自**胜出**
// 候选（落选的在 commit 前就被取消，永远不会被采样）。若分组把「有评分」绝对优先，
// 一旦某个源先凑够 min-samples 就永久占据第一位并持续刷新评分，其余候选再也拿不到
// 样本——速度评分退化成「先到先得」，慢源也可能因先凑够样本而长期霸占第一位，
// 旧版 round-robin 的负载分散同时消失。乐观先验让「还没有证据」与「当前最快」同档，
// 用轮换位置分摊探索成本；等所有候选都攒够样本后，乐观先验自然不再生效，
// 顺序收敛为「按实测速率从高到低」。
//
// start 为本次请求的 round-robin 起始下标（第 1 个请求从 0 开始，之后逐次 +1）。
// url-redirect-speed-aware=false 时返回纯轮换顺序且说明为空（调用方据此跳过排序日志，
// 行为与旧版逐字节一致）；它同时是「乐观探索 + 熔断」的唯一关闭开关。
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
	// //////////////////  取状态快照 + 本轮最高实测分（乐观先验基准）  start  //////////////
	states := make([]candidateState, n)
	maxScore := 0.0
	for i := 0; i < n; i++ {
		st := s.speed.stateAt(candidateSpeedKey(candidates[i].url), now, eff)
		states[i] = st
		if !st.breaker && st.hasScore && st.score > maxScore {
			maxScore = st.score // 熔断中的评分不参与「本轮最快」的基准（不拿被熔断的源当先验）
		}
	}
	// //////////////////  取状态快照 + 本轮最高实测分（乐观先验基准）  end  ////////////////
	// rank 是排序用的临时结构
	type rank struct {
		// idx 候选在原始列表中的下标。
		idx int
		// rot 该候选在本轮 round-robin 中的位置（0 = 本轮最先被轮到的候选）。
		rot int
		// breaker 是否处于熔断冷却中（排最后）。
		breaker bool
		// score 参与排序的分数（B/s）：有评分 = 实测值；无评分 = 本轮最高分的乐观先验。
		score float64
		// optimistic 本次分数是否为乐观先验（日志说明用）。
		optimistic bool
		// state 该候选的评分与熔断状态快照（渲染说明用）。
		state candidateState
	}
	ranks := make([]rank, n)
	for i := 0; i < n; i++ {
		st := states[i]
		rk := rank{idx: i, rot: (i - start + n) % n, breaker: st.breaker, state: st}
		if st.hasScore {
			rk.score = st.score
		} else {
			// 乐观先验：把「还没有测速证据」视为当前最快档，与最高分候选靠轮换位置
			// 轮流优先，保证它会被放行并攒到样本（见函数注释）
			rk.score, rk.optimistic = maxScore, true
		}
		ranks[i] = rk
	}
	sort.SliceStable(ranks, func(a, b int) bool {
		ra, rb := ranks[a], ranks[b]
		if ra.breaker != rb.breaker {
			return !ra.breaker // 熔断中的一律排最后
		}
		if ra.breaker {
			// 两个都在熔断冷却中：按轮换位置（冷却结束自动恢复，不按旧评分排序）
			return ra.rot < rb.rot
		}
		if ra.score != rb.score {
			return ra.score > rb.score // 分数高的先
		}
		return ra.rot < rb.rot // 同分 / 同为乐观先验：按阶段轮换
	})
	parts := make([]string, 0, n)
	for i, rk := range ranks {
		order[i] = rk.idx
		parts = append(parts, fmt.Sprintf("%d:%s", rk.idx, candidateOrderDesc(rk.state, rk.optimistic, now)))
	}
	return order, strings.Join(parts, " ")
}

// candidateOrderDesc 渲染排序说明里的单个候选：无评分的健康候选标注「乐观探索」
// （按本轮最高分同档被放行，直到攒够样本），其余复用 candidateStateDesc。
func candidateOrderDesc(st candidateState, optimistic bool, now time.Time) string {
	if optimistic && !st.breaker {
		return candidateStateDesc(st, now) + "(乐观探索:按本轮最高分同档)"
	}
	return candidateStateDesc(st, now)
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

// recordContentFailure 记录一次候选「内容摘要不符」（上游返回了错误内容）：立即打开
// 熔断冷却（不等待连续失败阈值），冷却期内排到候选顺序最后（仍会最后尝试，路径目标
// 没有直连回退不能物理删除候选）。冷却时长取配置，配置关闭时兜底 10 分钟。
func (st *candidateSpeedStore) recordContentFailure(key string, eff config.Options, now time.Time) (until time.Time, opened bool) {
	if st == nil {
		return time.Time{}, false
	}
	cooldown := eff.URLRedirectBreakerCooldown
	if cooldown <= 0 {
		cooldown = 10 * time.Minute
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	stat := st.ensureLocked(key, now)
	stat.consecutiveFailures++
	stat.lastFailureAt = now
	if stat.breakerUntil.IsZero() || !now.Before(stat.breakerUntil) {
		stat.breakerUntil = now.Add(cooldown)
		return stat.breakerUntil, true
	}
	return stat.breakerUntil, false
}

// noteCandidateContentFailure 记录候选返回内容与目标 digest 不符（毒内容）：立即熔断
// 并留 Error 级日志，避免后续请求再次优先选中该坏源（至少第二次不再撞同一坏源）。
// url-redirect-speed-aware=false 时 speedOrder 不使用熔断/评分（纯 round-robin），
// 这里提前返回、不写状态也不输出「已立即熔断」误导日志；direct / part-resume 不是
// 可熔断候选，同样跳过。
func (s *Server) noteCandidateContentFailure(candURL string, eff config.Options, actualDigest string) {
	if s.speed == nil || !eff.URLRedirectSpeedAware ||
		strings.TrimSpace(candURL) == "" || candURL == "part-resume" || candURL == "direct" {
		return
	}
	key := candidateSpeedKey(candURL)
	until, opened := s.speed.recordContentFailure(key, eff, s.speed.nowTime())
	if !opened {
		return
	}
	s.log.Error("候选内容摘要不符，已立即熔断（冷却期内排到候选顺序最后，避免再次优先选到坏源）",
		"candidate", truncate(candURL, 300),
		"host", key,
		"actual_digest", actualDigest,
		"cooldown_until", until.Format(time.RFC3339))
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

// discard 放弃本次采样（不记样本）。调用点：本流升级为多源并发 / 由真分片接管之后——
// 那时的累计字节是 K 条连接的聚合吞吐，记到「胜出候选」名下会系统性高估它的单连接
// 速率（见文件头的采样取舍说明）。在升级发生时就结算掉，保证只把「纯单源」窗口记成样本。
func (p *speedSampler) discard() {
	if p == nil || p.done {
		return
	}
	p.done = true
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
