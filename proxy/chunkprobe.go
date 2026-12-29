// chunkprobe.go —— 多源分片的「源池轻量 Range 预探测 + 按实测吞吐收敛」。
//
// 实测动机（2026-12-11，真实 277MB docker layer，11 个镜像候选，multi 模式）：
//  1. 开头 1 秒内连续剔除 7 个坏源（401 / 403 / 525 / DNS 失败 / 忽略 Range），这些源不是
//     「慢慢变坏」，而是**一开始就没有分片能力**——让分片 lane 逐个去撞它们，代价是每个坏源
//     都占一路 lane 做一次注定失败的请求；
//  2. 剩下的源差别极大：11 个源一起上时吞吐在 105KB/s ~ 1.37MB/s 之间乱跳，只保留 3 个真正
//     可用的源（1panel / kspeeder / v2raya）+ 4MB 分片则稳定 439~449KB/s。**源池里混入慢源
//     会被有序输出的头阻塞放大**——游标卡在慢源那片，后面各片最多各存 1MB 然后全部停摆。
//
// 本文件做两件事（都在 commit 之后、首片已经在出数的前提下异步进行，绝不阻塞首片）：
//   - 能力筛查：对每个非胜者源做一次「64KB Range」轻量探测（短超时），验证能建连、206 +
//     合法 Content-Range、64KB 能真的读齐；失败源直接剔除、不进源池。探测**永远不计入自适应
//     窗口失败**（它是「筛掉没有分片能力的源」，不是「当前网络退化的证据」）。
//   - 吞吐测速：预探测同时记录「从发起请求（含建连/TLS）到读满 64KB 的 wall time」，换算
//     probeBps；全部探测结束后按 probeBps 收敛源池（chunked-download-max-sources，默认 3）：
//     只保留排名前 N 个非胜者源（胜者源始终保留、不占这 N 个名额），并把吞吐低于「参考
//     最快源（胜者实测吞吐与非胜者 fastest 取大）50%」的源降为 slow 层。胜者实测吞吐
//     复用真实下载传输统计（零额外流量），确保 17MB/s 胜者旁的 42KB/s 备源不会因非胜者
//     彼此 fastest<100KB/s 跳过过滤而被当成快源；全部源都慢且相近时仍保留多源并发。
//     被降层/剔除源上尚未收满的分片从 received 续拉给快源，绝不重放。
//
// 探测期间不超发：被探测的源在 chunkSourceProbeHoldMax（3s）内不分配给分片 lane（避免
// 64KB 探测与分片请求同时压同一个镜像源）；单个源探测一结束即可领片，全部结束后立即
// 解除占用（finalizeProbeSelection 清 probeUntil），按排名放行。
//
// 内容一致性不在预探测里判断：跨源字节仍由 fetchTask 的「按偏移 guard」逐字节对账 + 写缓存
// 前的 sha256/长度强校验兜底（预探测只做能力与速度筛查，不降低红线）。

package proxy

import (
	"context"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"proxy-cache/config"
)

const (
	// chunkSourceProbeTimeout 单源预探测的硬超时：64KB 在 4s 内都拉不齐的源，当分片源只会
	// 拖住有序游标（实测 3 个可用源单路 225~470KB/s，64KB 只需 0.14~0.3s）。
	chunkSourceProbeTimeout = 4 * time.Second
	// chunkSourceProbeBytes 单源预探测字节数：与 guard 同量级（64KB），只验证「206 + 区间
	// 合法 + 能真的给出这段字节」，不做内容对账。
	chunkSourceProbeBytes = int64(chunkGuardBytes)
	// chunkSourceProbeHoldMax 预探测「占用源选择」的最长时间：探测期间该源暂不分配给分片
	// lane，超过这个时间一律恢复可分配（探测本身继续跑，失败照旧剔除）。
	// 3s：源池收敛必须等探测出结果，1s 太短会让未探测完的源被大量派片（实测吞吐因此乱跳）；
	// 但它只影响「源选择」，首片照旧由胜者既有连接立刻出数，绝不阻塞首字节。
	chunkSourceProbeHoldMax = 3 * time.Second
	// chunkSourceProbeMinRatio 吞吐门槛比例：低于「最快源 probeBps 的 50%」的源直接剔除
	//（即使还没到 N 个上限）。半速源在有序输出里已经足以让游标长期等它。
	chunkSourceProbeMinRatio = 0.5
	// chunkSourceProbeFastestMinBps 比例门槛的**可信下限**：参考最快源（胜者实测吞吐与
	// 非胜者 fastest 取大）低于 100KB/s 时说明这一轮 64KB 探测的结论被「并发探测 + TLS
	// 建连」的固定成本主导（实测在 25~53KB/s 之间），此时按 50% 比例剔除会砍掉真正能跑
	// 200KB/s+ 的源（实测曾收敛到只剩 1 个慢源、窗口只有 57KB/s）。因此参考最快源不到
	// 这个值时**跳过 50% 比例门槛**，只保留 top-N 上限（所有源都慢但彼此相近仍保留多源
	// 并发）；胜者实测很快（>=100KB/s）时比例门槛照常生效，慢备源进 slow 层。
	chunkSourceProbeFastestMinBps = 100 << 10
	// chunkSourceProbeWinnerMinWindow 胜者实测吞吐的最小观测窗口：观测不足 200ms 时
	// 单次突发放大会高估胜者速度，此时不把胜者速度当比例参考（回退到非胜者彼此比较）。
	chunkSourceProbeWinnerMinWindow = 200 * time.Millisecond
)

// sourceProbeOutcome 一次源预探测的结果：ok=true 表示该源可承担分片；否则 reason 为剔除
// 原因枚举（chunkSourceReason*），err 为具体错误（日志用）。bps 为实测吞吐（B/s）。
type sourceProbeOutcome struct {
	ok      bool
	reason  string
	err     error
	bps     float64
	elapsed time.Duration
	// tier 准入档位（归一化合并 MVP；ok=true 时有意义：full=完整确认入池 / slow=初步
	// 一致入慢层）。
	tier string
}

// probeBpsLabel 把实测吞吐格式化为人类可读速率（日志字段；无样本输出 "-"）。
func probeBpsLabel(bps float64) string {
	if bps <= 0 {
		return "-"
	}
	return humanBytes(int64(bps)) + "/s"
}

// startSourcePreprobe 启动源池预探测（异步，绝不阻塞首片出数）。返回的 stop 函数会先取消
// 全部探测再等 goroutine 收手——调用方（merge）defer 它，保证不泄漏请求。
//
// 只在 multi 模式 + 有多个源时启用；winner 模式（现行为）完全不受影响。
func (run *chunkDownloadRun) startSourcePreprobe() func() {
	noop := func() {}
	if run == nil || run.pool == nil || run.pool.winnerOnly || !run.eff.ChunkedSourcesMulti() {
		return noop
	}
	run.mu.Lock()
	targets := make([]*chunkSource, 0, len(run.pool.sources))
	for _, src := range run.pool.sources {
		if src.removed || src.isWinner || src.probing {
			continue
		}
		// 已由其它 lane 在使用（active>0）的源同样要探测：它的实测吞吐（含当前争用）正是
		// 源池排名需要的依据，探测本身只有 64KB，不会显著影响该 lane。
		src.probing = true
		targets = append(targets, src)
	}
	if len(targets) > 0 {
		run.pool.probeUntil = time.Now().Add(chunkSourceProbeHoldMax)
	}
	run.mu.Unlock()
	if len(targets) == 0 {
		return noop
	}
	// 与客户端断开解耦：探测的取消只由 stop（merge 退出）或自身超时触发
	ctx, cancel := context.WithCancel(context.WithoutCancel(run.r.Context()))
	var wg sync.WaitGroup
	wg.Add(len(targets))
	for _, src := range targets {
		src := src
		go func() {
			defer wg.Done()
			out := run.probeSource(ctx, src)
			run.mu.Lock()
			if out.ok && out.bps > 0 {
				src.probeBps = out.bps
				src.probed = true
			}
			// 注意：这里**不**解除 probing——全部探测结束后由 finalizeProbeSelection 统一
			// 按排名放行（「预探测完成后再按排名放行」，避免慢源在收敛完成前抢到分片）。
			run.mu.Unlock()
			if out.ok || ctx.Err() != nil {
				return
			}
			run.markSourceBadPreprobe(src, out.reason, out.err)
			// 源被剔除后容量收缩（markSourceBadLocked 已钳制路数）：唤醒合并循环补路/收敛
			run.ensureLanes()
		}()
	}
	run.s.log.Debug("多源分片源池预探测已启动（每源 64KB Range + 短超时 + 实测吞吐排名；失败源直接不进源池）",
		run.labels.attrs(run.logSource, "rule", run.eff.Rule,
			"sources", len(targets), "per_source", run.perSource,
			"max_sources", run.maxSources,
			"mode", run.sourcesMode, "hold_max", chunkSourceProbeHoldMax.String())...)
	done := make(chan struct{})
	go func() {
		wg.Wait()
		// 全部探测结束：按实测吞吐收敛源池并立即解除「未探测完不派片」的占用。
		// 已取消（merge 退出）时不再做选择——没有后续分片要拉了。
		if ctx.Err() == nil {
			run.finalizeProbeSelection()
		}
		close(done)
	}()
	return func() {
		cancel()
		<-done
	}
}

// winnerMeasuredBpsLocked 胜者源的本轮实测吞吐（run.mu 下调用）：优先显式探测结论
// （测试注入），否则复用真实下载传输统计（recvBytes / recvStart..recvEnd），零额外请求。
// 观测窗口不足 chunkSourceProbeWinnerMinWindow 或没有数据时返回 0（不参与比例参考）。
func (run *chunkDownloadRun) winnerMeasuredBpsLocked() float64 {
	if run == nil || run.pool == nil {
		return 0
	}
	for _, src := range run.pool.sources {
		if src == nil || !src.isWinner {
			continue
		}
		if src.probed && src.probeBps > 0 {
			return src.probeBps
		}
		if src.recvBytes <= 0 || src.recvStart.IsZero() {
			return 0
		}
		end := src.recvEnd
		if end.IsZero() || end.Before(src.recvStart) {
			end = time.Now()
		}
		elapsed := end.Sub(src.recvStart)
		if elapsed < chunkSourceProbeWinnerMinWindow {
			return 0
		}
		return float64(src.recvBytes) / elapsed.Seconds()
	}
	return 0
}

// classifyProbeSourceTiers 源池分层纯函数（可单测）：bps 已按降序排列（备源预探测吞吐），
// winnerBps 为胜者实测吞吐（0 = 无观测/不参与）。参考最快源 = max(winnerBps, bps[0])：
//   - 参考最快源 < minRefBps（默认 100KB/s）→ 跳过比例门槛，只保留 topN（全部源都慢且
//     彼此相近时仍保留多源并发）；
//   - 否则阈值 = 参考最快源 × minRatio（默认 50%），排名 <= limit 且 bps >= 阈值的备源
//     留 fast；其余（慢于胜者/最佳吞吐 50% 或排名在外）进 slow 层（慢层默认关即不参与
//     分片与竞速）。
func classifyProbeSourceTiers(bps []float64, winnerBps float64, limit int,
	minRatio, minRefBps float64) (fast []bool, threshold float64, thresholdApplied bool, referenceBps float64) {
	n := len(bps)
	fast = make([]bool, n)
	if winnerBps < 0 {
		winnerBps = 0
	}
	reference := winnerBps
	if n > 0 && bps[0] > reference {
		reference = bps[0]
	}
	referenceBps = reference
	if n == 0 || reference <= 0 {
		return fast, 0, false, referenceBps
	}
	if minRatio <= 0 {
		minRatio = chunkSourceProbeMinRatio
	}
	if minRefBps <= 0 {
		minRefBps = chunkSourceProbeFastestMinBps
	}
	if limit < 1 {
		limit = 1
	}
	threshold = reference * minRatio
	thresholdApplied = true
	if reference < minRefBps {
		thresholdApplied = false
		threshold = 0
	}
	for i := 0; i < n && i < limit; i++ {
		if !thresholdApplied || bps[i] >= threshold {
			fast[i] = true
		}
	}
	return fast, threshold, thresholdApplied, referenceBps
}

// finalizeProbeSelection 预探测全部结束后按实测吞吐收敛源池（chunked-download-max-sources）：
//
//   - 胜者源始终保留、不占 N 个名额（既有连接负责 0 号片），但它的实测吞吐参与比例参考；
//   - 只对「有 probeBps 结论的非胜者源」排名，参考最快源 = max(胜者实测吞吐, 非胜者 fastest)；
//   - 参考最快源 >=100KB/s 时，吞吐低于「参考 × 50%」或排名在前 N 之外的源下沉 slow；
//     参考最快源 <100KB/s 时跳过比例门槛只保留 top-N（全慢相近仍多源并发）；
//   - 被降层源上「已派且尚未收满」的分片放回队列，从 received 续拉给快源，绝不重放；
//   - 放行：probeUntil 清零，让保留的源立刻可以领片（不必再等 3s 占用窗口）。
//
// 降层不计自适应窗口失败（源能跑只是慢，不是网络退化的证据）。
func (run *chunkDownloadRun) finalizeProbeSelection() {
	if run == nil || run.pool == nil {
		return
	}
	type probeStat struct {
		src  *chunkSource
		bps  float64
		rank int
		tier chunkSourceTier
	}
	var stats []probeStat
	run.mu.Lock()
	// 胜者实测吞吐（复用真实传输统计，零额外流量）：与备源探测吞吐同一口径做比例参考。
	winnerBps := run.winnerMeasuredBpsLocked()
	if winnerBps > 0 {
		for _, src := range run.pool.sources {
			if src != nil && src.isWinner {
				src.probeBps = winnerBps
				src.probed = true
				break
			}
		}
	}
	// 探测已结束：立刻解除占用，按排名放行保留的源（探测期间未探测完的源一律不派片）
	for _, src := range run.pool.sources {
		src.probing = false
		if src.removed || src.isWinner || !src.probed || src.probeBps <= 0 {
			continue
		}
		stats = append(stats, probeStat{src: src, bps: src.probeBps})
	}
	run.pool.probeUntil = time.Time{}
	// 同速按 URL 稳定排序：测试与日志可复现（不依赖 goroutine 完成顺序）
	sort.SliceStable(stats, func(i, j int) bool {
		if stats[i].bps != stats[j].bps {
			return stats[i].bps > stats[j].bps
		}
		return stats[i].src.cand.url < stats[j].src.cand.url
	})
	limit := run.maxSources
	if limit < config.ChunkedDownloadMaxSourcesMin {
		limit = config.DefaultChunkedDownloadMaxSources
	}
	bpsList := make([]float64, len(stats))
	for i := range stats {
		bpsList[i] = stats[i].bps
	}
	fastFlags, threshold, thresholdApplied, referenceBps := classifyProbeSourceTiers(
		bpsList, winnerBps, limit, chunkSourceProbeMinRatio, chunkSourceProbeFastestMinBps)
	// P0-4 分层：不再「剔除慢源」，而是**降为慢层**——保留连接元数据与 probeBps，慢层开关
	// 打开后可按准入公式放行；关闭时（默认）它们不参与派片，行为等价于旧的 slow_probe 剔除。
	// 能力问题的源仍在探测阶段直接 removed（tier=banned），语义完全不变。
	fastCount := 0
	for i := range stats {
		st := &stats[i]
		st.rank = i + 1
		st.src.probeRank = st.rank
		if fastFlags[i] {
			st.src.tier = chunkSourceTierFast
			st.tier = chunkSourceTierFast
			fastCount++
			continue
		}
		st.src.tier = chunkSourceTierSlow
		st.tier = chunkSourceTierSlow
	}
	// 降层后可能一个快源都不剩（全被剔除/降层）：置回退标记，避免合并游标死等。
	// 同样只看快层——慢源不供首片/游标片，不能在快层为空时充当兜底。
	if run.pool.fastUsableLocked() == 0 && !run.fallbackActive {
		run.needFallback = true
	}
	run.mu.Unlock()
	run.mu.Lock()
	// 降层/剔除源上「已派且尚未收满」的分片：此刻未被 lane 持有的直接 requeue（从 received
	// 续拉）；正被 lane 读取的由那条 lane 自己发现源已不可派后交还队列。
	requeued := run.requeueTasksOnRemovedSourcesLocked()
	usable, capacity := 0, 0
	tierSummary := ""
	if run.pool != nil {
		usable = run.pool.usableLocked()
		capacity = run.pool.capacityLocked()
		tierSummary = run.pool.tierSummaryLocked()
	}
	lanes := run.desired
	// 面板观测：探测收敛事件（真实入池/剔除计数——非胜者源中探测通过且保留的计入池、
	// 探测阶段失败剔除的计剔除；进行中「最近事件」与收尾「事件线」出处）。
	probePassed, probeFailed := 0, 0
	if run.pool != nil {
		for _, s := range run.pool.sources {
			if s == nil || s.isWinner {
				continue
			}
			if s.removed {
				probeFailed++
			} else if s.probed {
				probePassed++
			}
		}
	}
	// 事件措辞对齐修订版样例（审查 P2-3）：探测收敛(N入池/Y剔除)。
	run.notePanelEventLocked(time.Now(), "探测收敛(%d入池/%d剔除)", probePassed, probeFailed)
	run.mu.Unlock()
	run.broadcast()
	// 立即按排名放行：源池收敛前分片只能压在胜者源上，收敛完成后必须马上把快源的 lane
	// 拉起来（否则要等某条 lane 退出或周期节拍，白白浪费几秒带宽）。
	run.ensureLanes()
	if len(stats) == 0 {
		return
	}
	// 每个源的实测吞吐与层级一并输出（排障时直接看「谁进了快层、谁降到慢层、为什么」）
	parts := make([]string, 0, len(stats))
	for _, st := range stats {
		parts = append(parts, truncate(st.src.cand.url, 80)+"="+probeBpsLabel(st.bps)+"("+st.tier.String()+")")
	}
	run.s.log.Info("多源分片源池按实测吞吐收敛（快/慢分层）",
		run.labels.attrs(run.logSource, "rule", run.eff.Rule,
			"mode", run.sourcesMode,
			"selected", fastCount, "slow_sources", len(stats)-fastCount,
			"slow_tier_enabled", run.slowTierEnabled, "slow_max_lanes", run.slowMaxLanes,
			"max_sources", limit,
			"fastest_bps", probeBpsLabel(referenceBps),
			"winner_bps", probeBpsLabel(winnerBps),
			"threshold_bps", probeBpsLabel(threshold),
			"threshold_applied", thresholdApplied,
			"probe_bps", strings.Join(parts, "; "),
			"source_tier", tierSummary,
			"requeued", requeued,
			"usable_sources", usable, "capacity", capacity, "lanes", lanes,
			"per_source_fast", run.fastPerSource, "per_source_slow", run.perSource,
			"winner", truncate(run.cand.url, 300))...)
}

// probeSource 对一个源做一次轻量 Range 预探测（64KB / 短超时），并实测吞吐。
//
// 复用 startUpstream（请求头白名单 / 该源自己的代理与 TLS / docker token dance / 看门狗），
// 绝不另造一套回源逻辑；区间起点取分片计划起点，和真正要拉的分片同偏移。
//
// probeBps = 64KB / 「从发起请求到读满 64KB 的 wall time」：**含建连与 TLS**，反映真实首包
// 成本——这正是它比「声明长度/耗时」之类估算更可信的地方（实测慢源光 TLS 握手就要 3.5s）。
func (run *chunkDownloadRun) probeSource(parent context.Context, src *chunkSource) sourceProbeOutcome {
	start := run.planStart
	end := start + chunkSourceProbeBytes - 1
	if end > run.planEnd {
		end = run.planEnd
	}
	if src == nil || end < start {
		return sourceProbeOutcome{ok: true}
	}
	ctx, cancel := context.WithTimeout(parent, chunkSourceProbeTimeout)
	defer cancel()
	begin := time.Now()
	res, err := run.s.startUpstream(ctx, run.r, src.cand, run.eff,
		fmt.Sprintf("bytes=%d-%d", start, end), nil, nil)
	if err != nil {
		return sourceProbeOutcome{reason: chunkSourceReasonConnectFailure, err: err}
	}
	defer res.Close()
	if htmlPageContentType(res.header.Get("Content-Type")) {
		return sourceProbeOutcome{
			reason: chunkSourceReasonHTMLPage,
			err:    fmt.Errorf("预探测返回 HTML 页（content-type=%s）", res.header.Get("Content-Type")),
		}
	}
	if verr := validateChunkRange(res.status, res.header, start, end, run.total); verr != nil {
		if res.status == http.StatusOK {
			return sourceProbeOutcome{reason: chunkSourceReasonRangeUnsupported, err: verr}
		}
		return sourceProbeOutcome{reason: chunkSourceReasonBadRange, err: verr}
	}
	// 区间声明正确还不够：必须真的能把这 64KB 读齐（头快身断 / 提前 EOF 的源不能分片）
	need := end - start + 1
	got := int64(0)
	if n := int64(len(res.first)); n > 0 {
		got = n
		if got > need {
			got = need
		}
	}
	if got < need && res.body != nil {
		pr := &progressReader{r: res.body, wd: res.wd}
		buf := make([]byte, chunkReadBufSize)
		for got < need {
			want := need - got
			if want > int64(len(buf)) {
				want = int64(len(buf))
			}
			n, rerr := pr.Read(buf[:want])
			if n > 0 {
				// res.first 已在 readProbeFirst 计 netRecv+限速；这里只对后续 body 读取
				// 逐次计量+限速，绝不把首块重复计入。
				if terr := chunkNetRecvThrottle(ctx, int64(n)); terr != nil {
					return sourceProbeOutcome{
						reason:  chunkSourceReasonConnectFailure,
						elapsed: time.Since(begin),
						err:     fmt.Errorf("预探测限速等待取消: %w", terr),
					}
				}
				got += int64(n)
			}
			if rerr != nil {
				break
			}
		}
	}
	elapsed := time.Since(begin)
	if got < need {
		// 归一化合并 MVP：短读分级——≥16 字节已可完成表示识别，按档位准入而非一刀切
		// 失败（含 4s 超时触发的情形：能识别、够档位就放行，慢源经既有 50% 规则进慢层）
		if got >= chunkProbeTierIdentifyBytes {
			return run.probeReprOutcome(src, res, start, got, elapsed)
		}
		if ctx.Err() != nil {
			return sourceProbeOutcome{
				reason:  chunkSourceReasonConnectFailure,
				elapsed: elapsed,
				err:     fmt.Errorf("预探测 %s 内未拿到 %d 字节（已收 %d）", chunkSourceProbeTimeout, need, got),
			}
		}
		return sourceProbeOutcome{
			reason:  chunkSourceReasonBadRange,
			elapsed: elapsed,
			err:     fmt.Errorf("预探测区间字节不足（已收 %d/%d 字节）", got, need),
		}
	}
	// 归一化合并 MVP：表示识别 + 准入分级（读到这里说明探测区间字节已读齐，identity 源
	// 恒为 full 档；编码源按 A 规则不入分片 lane）。结构化日志供测试取证。
	repr, tier := run.probeIdentifyAndTier(src, res, start, got, elapsed, false)
	if repr != reprIdentity {
		return sourceProbeOutcome{
			reason:  chunkSourceReasonNonIdentityEncoding,
			err:     fmt.Errorf("源为传输编码表示（%s）：仅可整流参与，不入分片源池（不熔断）", repr.String()),
			elapsed: elapsed,
		}
	}
	if tier == probeTierIDOnly {
		return sourceProbeOutcome{
			reason:  chunkSourceReasonProbeTierLow,
			err:     fmt.Errorf("预探测样本 %d 字节仅够表示识别（不足 %d 入池档），本层不入分片池", got, chunkProbeTierFullBytes),
			elapsed: elapsed,
		}
	}
	bps := 0.0
	if elapsed > 0 {
		bps = float64(need) / elapsed.Seconds()
	}
	return sourceProbeOutcome{ok: true, bps: bps, elapsed: elapsed, tier: tier}
}

// probeIdentifyAndTier 探测响应的表示识别 + 结构化日志 + 准入分级（归一化合并 MVP）：
// 判定表主证=响应头 Content-Encoding(内容编码响应头)，佐证=探测首部魔数（起点=0 时
// 可交叉验证；起点>0 属中段字节，传空样本＝完全信响应头）。返回 (表示, 准入档位)；
// 档位 non_identity 表示编码源（A 规则剔除）。日志字段 candidate/header/magic/verdict/
// tier/probe_bytes 供测试取证。
func (run *chunkDownloadRun) probeIdentifyAndTier(src *chunkSource, res *probeResult, start, got int64, elapsed time.Duration, shortRead bool) (transportRepr, string) {
	headSample := res.first
	if start != 0 {
		headSample = nil
	}
	repr := identifyTransportRepr(res.header.Get("Content-Encoding"), headSample)
	tier := probeAdmissionTier(got)
	verdictTier := tier
	if repr != reprIdentity {
		verdictTier = probeTierEncoded
	}
	args := run.labels.attrs(run.logSource, "rule", run.eff.Rule,
		"candidate", truncate(src.cand.url, 300),
		"header", res.header.Get("Content-Encoding"),
		"magic", reprMagicLabel(headSample),
		"verdict", repr.String(),
		"tier", verdictTier, "probe_bytes", got)
	if shortRead {
		args = append(args, "short_read", true)
	}
	run.s.log.Info("源传输表示识别", args...)
	return repr, tier
}

// probeReprOutcome 短读情形（got < need 且 ≥16 字节）的准入分级：≥32KB 完整确认（ok，
// tier=full）、4KB~32KB 初步一致（ok，tier=slow，低 bps 经既有 50% 规则自然入慢层）、
// 16B~4KB 仅完成表示识别（本层不入分片池）；编码源一律按 A 规则剔除（不熔断）。
func (run *chunkDownloadRun) probeReprOutcome(src *chunkSource, res *probeResult, start, got int64, elapsed time.Duration) sourceProbeOutcome {
	repr, tier := run.probeIdentifyAndTier(src, res, start, got, elapsed, true)
	if repr != reprIdentity {
		return sourceProbeOutcome{
			reason:  chunkSourceReasonNonIdentityEncoding,
			err:     fmt.Errorf("源为传输编码表示（%s）：仅可整流参与，不入分片源池（不熔断）", repr.String()),
			elapsed: elapsed,
		}
	}
	switch tier {
	case probeTierFull, probeTierSlow:
		bps := 0.0
		if elapsed > 0 {
			bps = float64(got) / elapsed.Seconds()
		}
		return sourceProbeOutcome{ok: true, bps: bps, elapsed: elapsed, tier: tier}
	default:
		return sourceProbeOutcome{
			reason:  chunkSourceReasonProbeTierLow,
			err:     fmt.Errorf("预探测样本 %d 字节仅够表示识别（不足 %d 入池档），本层不入分片池", got, chunkProbeTierFullBytes),
			elapsed: elapsed,
		}
	}
}
