// chunkslow.go —— 多源分片的「慢分片看门狗」：下载**中途**某个源变慢时把它换掉。
//
// 实测动机（2026-12-11 17:30-17:46 UTC，真实 277MB docker layer，生产配置 11 源，90 秒窗口）：
// 同一份最终代码三次干净窗口 338KB/s、161KB/s、1.15MB/s，另一个时间点 1.42MB/s、2.64MB/s、
// 1.54MB/s——**波动 7 倍**。日志显示源池已按预探测收敛（top-3 + 50% 阈值），但下载中途某个源
// 变慢时**没有任何机制把它换掉**：有序输出被「游标所在分片」的慢源钉住，4MB 分片在 30KB/s
// 下要 130 秒，整条流几乎停住。
//
// 预探测只能看见「开场那一瞬间」的吞吐；镜像源的 limiter 是**运行期**生效的，所以必须有一个
// 运行期的观测闭环：
//
//   - 观测点：readTask 的读循环（唯一知道「这片这一刻从上游收到多少字节」的地方），按
//     chunkSlowWindow（2s）一个窗口统计 task.received 的增量（= 本窗口真正从上游收到的字节）；
//   - 触发条件（全部满足才换源）：
//     1. 本窗口速率 < max(32KB/s, 全局聚合速率公平份额的 30%)；
//     2. 该片**本次尝试**已持续 ≥ chunkSlowGrace（3s）——跳过 TLS 建连与 TCP 慢启动；
//     3. 该片本次尝试已收 >0 字节（一个字节都没到的停顿由 read-timeout 看门狗负责）；
//     4. 存在其它可用源（winner 模式只有 1 个源 → 看门狗永不触发，行为完全不变）；
//     5. 该片因「慢」重排的次数 < chunkSlowShardMaxRequeues（2 次）——防止所有源都慢时反复
//        换源 livelock；用尽后按普通失败语义继续（要么拉完，要么由 read-timeout/EOF 判失败）。
//   - 处理（fetchTask 的 slow 分支）：关闭该连接、把该片从 `start+received` 重新排队（已收
//     字节绝不重放，guard 对账仍按 `start+received` 取胜者同偏移 64KB）；该源 `slowHits++`，
//     并进入 chunkSlowSourceCooldown 的「慢源冷却」（本源 lane 主动让位，避免同一条 lane 立刻
//     又把这片领回来继续被同源钉住）。
//   - `slowHits >= 2`：把该源从可用源池剔除（reason=slow_source）。剔除**不计自适应窗口失败**
//     （慢 ≠ 网络退化，绝不允许据此回退并发），并把该源上所有未收满分片重新排队给快源。
//
// 阈值为什么是「聚合速率的公平份额」而不是字面的「聚合速率的 30%」：默认配置是「胜者源 +
// top-3」= 4 路在飞，健康时每路恰好只有聚合吞吐的约 1/4 = 25%，字面阈值 30% 会让**每一条
// 健康的 lane 自己触发换源**（4 路以上必然 < 30%）。所以按在飞路数归一化成「公平份额」再取
// 30%：4 路 500KB/s（聚合 2MB/s）→ 阈值 max(32KB/s, 2MB/s/4×30%) = 150KB/s，健康路不触发，
// 而 100KB/s 的落后路会触发。只有 1 路在飞时该式与字面公式完全等价（agg×30%）。

package proxy

import (
	"errors"
	"fmt"
	"time"
)

const (
	// chunkSlowWindow 慢分片看门狗的统计窗口：2s（与自适应窗口同量级，足够跨过抖动，
	// 又不至于让一个变慢的源继续占着游标太久）。
	chunkSlowWindow = 2 * time.Second
	// chunkSlowMinBps 触发下限：本窗口速率必须 < 32KB/s 才可能被判慢（与阈值取 max）。
	// 实测的钉死场景是 30KB/s 级的慢源，4MB 分片要 130 秒。
	chunkSlowMinBps = 32 << 10
	// chunkSlowAggShareRatio 全局聚合速率「公平份额」的比例阈值：本片速率低于
	// 「全局聚合 / 在飞路数 × 30%」即视为落后路。
	chunkSlowAggShareRatio = 0.30
	// chunkSlowGrace 该片本次尝试的观察期：至少持续 3s 才允许判慢（TLS 建连 + TCP 慢启动
	// 阶段吞吐天然低，不能一上来就换源）。
	chunkSlowGrace = 3 * time.Second
	// chunkSlowShardMaxRequeues 单个分片因「慢」重排的次数上限：防止所有源都慢时无限换源
	// （livelock）。用尽后看门狗对该片彻底收手，回到既有失败/重试/回退语义。
	chunkSlowShardMaxRequeues = 2
	// chunkSlowSourceLimit 同一个源被判慢多少次后从可用源池剔除（reason=slow_source）。
	chunkSlowSourceLimit = 2
	// chunkSlowSourceCooldown 慢源冷却时长：刚被判慢的源在这段时间内**不分配新片**，它的
	// lane 主动让位，避免「同一条 lane 立刻把同一片领回来继续被同一个慢源钉住」（实测若允许
	// 立刻重派，一次换源会退化成两个 5s 的慢窗口）。取 3s：既足够让别的 lane 把该片接走，
	// 又让「所有源都在冷却」这种极端情况最多只等 3s。
	chunkSlowSourceCooldown = 3 * time.Second
	// chunkSlowAggSampleMin 全局聚合速率采样的最小间隔（采样窗口太短会被抖动放大）。
	chunkSlowAggSampleMin = time.Second
)

// errChunkSlowShard 该片本窗口从上游收到的速率跌破「慢分片」阈值（看门狗的换源信号）。
//
// 它**不是失败**：fetchTask 据此关闭这条连接、把该片从 start+received 重新排队给其它源，
// 已收字节保留在缓冲里（绝不重放/重复）。只有重排次数用尽（chunkSlowShardMaxRequeues）后
// 才回到普通失败语义。
var errChunkSlowShard = errors.New("分片上游速率过低（慢分片）")

// chunkSlowObservation 一次慢分片判定的观测数据（日志字段与单测断言用）。
type chunkSlowObservation struct {
	// bps 本窗口本片的接收速率（B/s）。
	bps float64
	// threshold 本窗口的判定阈值（B/s）= max(32KB/s, 聚合公平份额×30%)。
	threshold float64
	// window 本窗口的实际时长。
	window time.Duration
	// attemptElapsed 该片本次尝试已持续的时长。
	attemptElapsed time.Duration
	// attemptBytes 该片本次尝试已从上游收到的字节数。
	attemptBytes int64
	// aggBps 触发时刻的全局聚合接收速率（B/s）。
	aggBps float64
	// lanes 触发时刻的在飞 lane 数（公平份额的分母）。
	lanes int
}

// chunkSlowShardError 携带观测数据的慢分片信号（errors.Is(err, errChunkSlowShard) 成立）。
type chunkSlowShardError struct {
	obs chunkSlowObservation
}

// Error 实现 error（日志里能直接看出「本窗口多慢、阈值多少」）。
func (e *chunkSlowShardError) Error() string {
	if e == nil {
		return errChunkSlowShard.Error()
	}
	return fmt.Sprintf("%s：本窗口 %s < 阈值 %s（尝试 %s，已收 %d 字节，聚合 %s / %d 路）",
		errChunkSlowShard.Error(),
		probeBpsLabel(e.obs.bps), probeBpsLabel(e.obs.threshold),
		e.obs.attemptElapsed.Round(time.Millisecond), e.obs.attemptBytes,
		probeBpsLabel(e.obs.aggBps), e.obs.lanes)
}

// Unwrap 让 errors.Is(err, errChunkSlowShard) 成立（判源口径与其它内部信号一致）。
func (e *chunkSlowShardError) Unwrap() error { return errChunkSlowShard }

// chunkSlowWatch 一片分片「本次尝试」内的慢速观测状态（只在 readTask 的读循环里使用，
// 同一时刻只有一条 lane 持有该片，因此无需加锁）。
type chunkSlowWatch struct {
	// attemptStart 本次尝试的开始时刻。
	attemptStart time.Time
	// attemptBytes 本次尝试已从上游收到的字节数（含探测阶段已读到的首块）。
	attemptBytes int64
	// windowStart / windowBytes 当前统计窗口的起点与窗口内收到的字节数。
	windowStart time.Time
	windowBytes int64
	// attemptSkipped / windowSkipped 「我们主动不读」的累计时长（背压等待）：这段既不计入
	// 速率的分母，也不计入观察期——游标被别的片钉住时，健康快源也会 0 字节/窗口，不剔除
	// 这段就会把快源误判成慢源（那是最坏的一种回归）。
	attemptSkipped time.Duration
	windowSkipped  time.Duration
}

// newChunkSlowWatch 创建观测状态；probeBytes 为本次尝试在 readTask 之前已经收到的字节
// （探测阶段的首块 chunkStream.first）——它只计入「本次尝试已收」，不计入第一个窗口的速率
// （那批字节的到达时间跨度包含建连/TLS，计进窗口会虚高本窗口吞吐）。
func newChunkSlowWatch(now time.Time, probeBytes int64) *chunkSlowWatch {
	if probeBytes < 0 {
		probeBytes = 0
	}
	return &chunkSlowWatch{attemptStart: now, attemptBytes: probeBytes, windowStart: now}
}

// skip 记一段「我们主动不读」的时长（背压等待），从速率分母与观察期里剔除。
func (w *chunkSlowWatch) skip(d time.Duration) {
	if w == nil || d <= 0 {
		return
	}
	w.attemptSkipped += d
	w.windowSkipped += d
}

// note 记一块刚收到的字节（读循环每次 appendBlock 成功后调用）。
func (w *chunkSlowWatch) note(n int64) {
	if w == nil || n <= 0 {
		return
	}
	w.windowBytes += n
	w.attemptBytes += n
}

// attemptElapsed 本次尝试「真正在读」的持续时长（已剔除背压等待）。
func (w *chunkSlowWatch) attemptElapsed(now time.Time) time.Duration {
	if w == nil {
		return 0
	}
	d := now.Sub(w.attemptStart) - w.attemptSkipped
	if d < 0 {
		return 0
	}
	return d
}

// windowElapsed 当前窗口「真正在读」的时长（已剔除背压等待）。
func (w *chunkSlowWatch) windowElapsed(now time.Time) time.Duration {
	if w == nil {
		return 0
	}
	d := now.Sub(w.windowStart) - w.windowSkipped
	if d < 0 {
		return 0
	}
	return d
}

// chunkSlowShardThreshold 本窗口的慢分片判定阈值（纯函数，可单测）：
// 全局聚合速率按在飞路数归一化成「公平份额」，取其 chunkSlowAggShareRatio（30%），
// 并以 chunkSlowMinBps（32KB/s）兜底。
//
// 单路在飞时（lanes<=1）等价于「聚合速率 × 30%」；多路在飞时按公平份额归一化，避免
// 每一条健康 lane 都因为「自己的份额本来就 < 聚合的 30%」而自触发换源。
func chunkSlowShardThreshold(aggBps float64, lanes int) float64 {
	if lanes < 1 {
		lanes = 1
	}
	if aggBps < 0 {
		aggBps = 0
	}
	th := aggBps * chunkSlowAggShareRatio / float64(lanes)
	if th < chunkSlowMinBps {
		th = chunkSlowMinBps
	}
	return th
}

// chunkSlowShardTrigger 判定是否满足「换源」的全部条件（纯函数，可单测）：
//   - slowRequeues < chunkSlowShardMaxRequeues（重排预算未用尽）；
//   - attemptElapsed >= chunkSlowGrace（跳过建连/慢启动）；
//   - attemptBytes > 0（本次尝试真的收到过字节；纯停顿交给 read-timeout 看门狗）；
//   - otherSources > 0（存在其它可用源——winner 模式恒为 0，看门狗不触发）；
//   - windowBps < threshold。
func chunkSlowShardTrigger(windowBps, threshold float64, attemptElapsed time.Duration, attemptBytes int64, otherSources, slowRequeues int) bool {
	if slowRequeues >= chunkSlowShardMaxRequeues {
		return false
	}
	if attemptElapsed < chunkSlowGrace {
		return false
	}
	if attemptBytes <= 0 {
		return false
	}
	if otherSources <= 0 {
		return false
	}
	if threshold <= 0 {
		return false
	}
	return windowBps < threshold
}

// globalAggBpsLocked 全局聚合接收速率（B/s）：以 run.recvTotal 的滑动采样估算。
//
// 采样是「距上次采样满 chunkSlowAggSampleMin 就重算一次」的懒采样：多路 lane 会各自在
// 自己的窗口边界上调用它，因此全局最多每秒重算一次，不会给读循环加锁负担。
// 数据停住时增量自然为 0 → 速率降到 0 → 阈值退回 32KB/s 兜底（正是钉死场景需要的判断）。
func (run *chunkDownloadRun) globalAggBpsLocked(now time.Time) float64 {
	if run.aggSampleAt.IsZero() {
		run.aggSampleAt = now
		run.aggSampleBytes = run.recvTotal
		return 0
	}
	elapsed := now.Sub(run.aggSampleAt)
	if elapsed < chunkSlowAggSampleMin {
		return run.aggBps
	}
	run.aggBps = float64(run.recvTotal-run.aggSampleBytes) / elapsed.Seconds()
	run.aggSampleAt = now
	run.aggSampleBytes = run.recvTotal
	return run.aggBps
}

// usableOthersLocked 除 src 之外的可用源数（run.mu 下调用；winner 模式按源池口径统计）。
func (run *chunkDownloadRun) usableOthersLocked(src *chunkSource) int {
	if run == nil || run.pool == nil {
		return 0
	}
	n := 0
	for _, s := range run.pool.sources {
		if s == nil || s == src || s.removed {
			continue
		}
		if run.pool.winnerOnly && !s.isWinner {
			continue
		}
		n++
	}
	return n
}

// sourceSlowCoolingLocked 该源是否处于「刚被判慢」的冷却期（run.mu 下调用）。
func (run *chunkDownloadRun) sourceSlowCoolingLocked(src *chunkSource, now time.Time) bool {
	return src != nil && !src.slowUntil.IsZero() && now.Before(src.slowUntil)
}

// slowShardCheck 读循环每读一块就调用一次：按 chunkSlowWindow 评估本片本窗口的接收速率，
// 命中慢分片条件时返回 *chunkSlowShardError（fetchTask 据此换源续拉）。
//
// 返回 nil = 本窗口无需换源（窗口未满 / 未命中条件）。未命中且本次尝试已过观察期时把窗口
// 滚到下一段：绝不用一个越拉越长的窗口把「后面才开始变慢」的源吞掉。
func (run *chunkDownloadRun) slowShardCheck(task *chunkTask, src *chunkSource, w *chunkSlowWatch, now time.Time) error {
	if run == nil || task == nil || w == nil {
		return nil
	}
	window := w.windowElapsed(now)
	if window < chunkSlowWindow {
		return nil
	}
	bps := 0.0
	if window > 0 {
		bps = float64(w.windowBytes) / window.Seconds()
	}
	attemptElapsed := w.attemptElapsed(now)
	run.mu.Lock()
	agg := run.globalAggBpsLocked(now)
	// 公平份额的分母取 max(在飞路数, 期望路数)：lane 补/减的瞬间 active 会短暂偏小，
	// 用 active 单独当时分母会把阈值抬到「健康 lane 也低于它」的水平，造成误换源。
	lanes := run.active
	if run.desired > lanes {
		lanes = run.desired
	}
	others := run.usableOthersLocked(src)
	used := task.slowRequeues
	run.mu.Unlock()
	threshold := chunkSlowShardThreshold(agg, lanes)
	if !chunkSlowShardTrigger(bps, threshold, attemptElapsed, w.attemptBytes, others, used) {
		// 未触发时怎么滚窗口：
		//   - 本窗口速率正常（≥阈值）→ 立刻滚：绝不让「上游先快后慢」被一个含快速期的长
		//     窗口平均掉（实测前 1MB 全速、之后 20KB/s 的源，若窗口从尝试起点一直算，要等到
		//     第 5 秒才判出来；滚窗口后第 4 秒就判出来了）；
		//   - 本窗口速率已经很低、只是观察期还没过（<3s）→ 不滚，等观察期一满就用这段平均
		//     速率判定：这样「一开始就慢」的源能在 3s 整被换掉，而不是再等一个 2s 窗口。
		if bps >= threshold || attemptElapsed >= chunkSlowGrace {
			w.windowStart = now
			w.windowBytes = 0
			w.windowSkipped = 0
		}
		return nil
	}
	obs := chunkSlowObservation{
		bps: bps, threshold: threshold, window: window,
		attemptElapsed: attemptElapsed, attemptBytes: w.attemptBytes,
		aggBps: agg, lanes: lanes,
	}
	// 占用一次重排预算（只有持有该片的 lane 会走到这里；加锁只是为了让单测与日志读到一致值）
	run.mu.Lock()
	task.slowRequeues++
	run.mu.Unlock()
	return &chunkSlowShardError{obs: obs}
}

// handleSlowShard 处理一次「慢分片换源」（fetchTask / 首片竞速调用）：
//   - 该源 slowHits++，并置慢源冷却（它的 lane 随即让位，避免同一 lane 立刻领回同一片）；
//   - 该片从 start+received 重新排队（已收字节绝不重放）；
//   - slowHits 达到 chunkSlowSourceLimit（2）→ 剔除该源（reason=slow_source，不计窗口失败、
//     不触发并发回退），并把该源上所有未收满分片重新排队给别的源。
func (run *chunkDownloadRun) handleSlowShard(task *chunkTask, src *chunkSource, obs *chunkSlowObservation) {
	if run == nil {
		return
	}
	now := time.Now()
	run.mu.Lock()
	slowHits := 0
	if src != nil {
		src.slowHits++
		slowHits = src.slowHits
		src.slowUntil = now.Add(chunkSlowSourceCooldown)
	}
	remove := src != nil && !src.removed && src.slowHits >= chunkSlowSourceLimit
	usable := 0
	if run.pool != nil {
		usable = run.pool.usableLocked()
	}
	shard, offset := 0, int64(0)
	if task != nil {
		offset = task.start + task.received
		// shard 键口径（审查 P1-1）：ab 引擎开启时 shardIndex 是真分片号；总开关关闭的
		// 旧调度路径 shardIndex 恒 0，必须回退块号 task.index，否则 Warn 排障日志的
		// shard 键从块号退化为恒 0。
		if run.ab != nil {
			shard = task.shardIndex
		} else {
			shard = task.index
		}
	}
	// 面板观测：该片真实换源一次（switches 与 task.slowRequeues 1:1；switchHosts 记录
	// 被换出的源，快照层拼「旧源→新源」轨迹）+ 事件「慢分片#N换源」。
	if run.ab != nil && task != nil && task.shardIndex >= 0 && task.shardIndex < len(run.ab.shards) {
		if sh := run.ab.shards[task.shardIndex]; sh != nil {
			sh.switches++
			if src != nil {
				sh.switchHosts = append(sh.switchHosts, hostOf(src.cand.url))
			}
			run.notePanelEventLocked(now, "慢分片#%d换源", task.shardIndex)
		}
	}
	run.mu.Unlock()

	candURL := ""
	if src != nil {
		candURL = src.cand.url
	}
	if obs == nil {
		obs = &chunkSlowObservation{}
	}
	run.s.log.Warn("多源分片检测到慢源，按偏移续拉换源",
		run.labels.attrs(run.logSource, "rule", run.eff.Rule,
			"candidate", truncate(candURL, 300),
			"shard", shard, "offset", offset,
			"window_bps", probeBpsLabel(obs.bps),
			"threshold", probeBpsLabel(obs.threshold),
			"agg_bps", probeBpsLabel(obs.aggBps),
			"lanes", obs.lanes,
			"attempt_elapsed", obs.attemptElapsed.Round(time.Millisecond).String(),
			"attempt_bytes", obs.attemptBytes,
			"slow_hits", slowHits,
			"usable_sources", usable,
			"reason", chunkSourceReasonSlowSource)...)

	// 该源被判慢：它的 lane 让位（lane 循环里检查冷却），本片与其他未收满分片交还队列
	run.requeueTask(task)
	if remove {
		run.markSourceSlow(src)
		// 面板观测：慢源剔除事件（首次剔除才记，与 Warn 日志同一口径）。
		run.notePanelEvent(now, "剔除%s(slow_source)", hostOf(candURL))
	}
}

// markSourceSlow 把一个「被判慢」的源从可用源池剔除（reason=slow_source）：
//   - 不计自适应窗口失败（chunkSourceFailure{}.window 为 false 的等价路径）：慢源是「这个源
//     不行」，不是「当前网络退化」，绝不允许据此回退并发；
//   - 立即收缩容量（markSourceBadLocked 内部钳制 desired 与自适应路数）；
//   - 该源上「已派且尚未收满」的分片全部重新排队（正被 lane 持有的那片由该 lane 自己发现
//     源已被剔除后交还，绝不两条 lane 同时往同一片缓冲追加字节）。
func (run *chunkDownloadRun) markSourceSlow(src *chunkSource) {
	if run == nil || src == nil {
		return
	}
	run.mu.Lock()
	first := run.markSourceBadLocked(src, chunkSourceReasonSlowSource, false)
	usable, desired, slowHits := 0, run.desired, src.slowHits
	if run.pool != nil {
		usable = run.pool.usableLocked()
	}
	// 被剔除源上未收满的分片：此刻未被 lane 持有的直接 requeue（从 received 续拉）
	requeued := run.requeueTasksOnRemovedSourcesLocked()
	run.mu.Unlock()
	run.broadcast()
	if !first {
		return
	}
	run.s.log.Warn("多源分片慢源已剔除（reason=slow_source，不计自适应窗口失败）",
		run.labels.attrs(run.logSource, "rule", run.eff.Rule,
			"candidate", truncate(src.cand.url, 300),
			"reason", chunkSourceReasonSlowSource,
			"slow_hits", slowHits,
			"usable_sources", usable, "per_source", run.perSource,
			"lanes", desired, "window_failure", false,
			"requeued", requeued,
			"mode", run.sourcesMode)...)
	// 源被剔除后容量收缩：唤醒合并循环补路 / 收敛
	run.ensureLanes()
}
