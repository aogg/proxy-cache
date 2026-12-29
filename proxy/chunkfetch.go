// chunkfetch.go —— 真分片下载（P2-1）的「调度与分片请求」半边，外加 P2-2 的智能并发。
//
// 与既有「多源加速」的本质区别：
//   - 多源加速（slowdownload.go / urlmultisource.go）是「多个候选源从**同一偏移**赛跑，
//     谁快用谁」——带宽被 N 路平分，落后的被剪枝，只增加容错、不增加吞吐；
//   - 真分片是「在**同一个胜出候选 URL 内**把剩余区间切成 K 段、K 条 Range 连接各拉一段、
//     按绝对偏移严格有序合并输出」——上游按连接限速时，聚合带宽可以叠加（本机实测 4 路
//     1.48 倍、8 路 1.56 倍）。
//
// 生效条件（全部满足，缺一即退回旧行为并 Debug 留痕原因）：
//   - GET 请求且客户端未带 Range（带了 Range 的请求只允许返回请求区间，分片会越过区间）；
//   - 总长已知（上游 Content-Length / Content-Range，docker blob 可用 manifest size 兜底）
//     且 ≥ chunked-download-min-size；
//   - 上游声明支持 Range（206 或 `Accept-Ranges: bytes`）；
//   - 已有胜出候选（本文件在候选竞速之后才被调用）。
//
// 互斥（硬性）：本文件接管本流时，stream.go 会把多源门控（resolveMultiSource）强制置为
// 不启用——慢速升级与时间驱动多源补充**一律不启用**，日志 reason=chunked_mode_takeover
// 说明由分片模式接管。绝不允许两套并发同时拉同一段字节。
//
// 失败语义（与既有「commit 后失败」一致）：
//   - 任一分片收到 200（上游忽略 Range）→ 立即放弃分片模式，回退「胜者单流」继续：
//     胜者既有连接还活着就直接把它的终点延到对象末尾接着读（零新连接、零重放），
//     胜者连接已关闭则用胜者候选 URL 发一条 Range 单流从游标续（见 activateFallback）；
//   - 分片真实失败按 chunkMaxAttempts 上限 + 退避重试；重试耗尽 = 该片构成空洞，无法安全
//     补完 → 置终态失败并终止本流（已发字节不回退、不重复，半截保留由 stream.go 负责）；
//   - 客户端断开 → 立即 abortAll 关闭全部分片连接（复用既有断开即停语义）。
//
// 区间完整性（红线）：每条分片响应必须 206，且 Content-Range 的起点/终点/对象总长与请求
// **完全一致**（validateChunkRange，复用 validateResumeResponse 的公共校验并加严）；
// 写给客户端的字节由 chunkmerge.go 按游标严格递增，未覆盖到 knownTotal 绝不判完成。

package proxy

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"proxy-cache/config"
)

// 真分片下载的内部常量（调度/请求/自适应侧）。
const (
	// chunkMaxAttempts 单片的最大尝试次数（首次 + 重试 2 次）：超过即判该片无法交付。
	// 取 3 与 YunX 的 CHUNK_RETRIES=3 同量级——再多只是反复烧建连成本，掩盖不了源的问题。
	chunkMaxAttempts = 3
	// chunkRetryBackoffBase 分片重试的线性退避基数：第 n 次重试等 base×n。
	chunkRetryBackoffBase = 300 * time.Millisecond
	// chunkRetryBackoffMax 分片重试退避上限（防退避过长把整条流拖死）。
	chunkRetryBackoffMax = 3 * time.Second
	// chunkAdaptiveWindow 自适应并发的统计窗口：2s（与 YunX 的采样节拍同量级，足够跨过
	// TCP 慢启动又不至于把「一次抖动」当成趋势）。
	chunkAdaptiveWindow = 2 * time.Second
	// chunkAdaptiveGainThreshold 加路增益阈值：加一路后窗口聚合吞吐提升 < 10% 视为「白加」。
	chunkAdaptiveGainThreshold = 0.10
	// chunkAdaptiveNoGainLimit 连续多少个窗口增益不足就冻结加路（不再增加并发）。
	chunkAdaptiveNoGainLimit = 2
	// chunkAdaptiveMinLanes 自适应下限：低于 2 路就没有「分片」的意义（等于单流）。
	chunkAdaptiveMinLanes = 2
	// chunkAdaptiveCooldownWindows 回退一路后的冷却窗口数（迟滞：防止「减了立刻又加」震荡）。
	chunkAdaptiveCooldownWindows = 2
	// chunkAdaptiveDegradeRatio 掉速回退阈值（P0-2）：没失败但窗口聚合速率低于上一窗口的
	// 70%，连续 chunkAdaptiveDegradeWindows 个窗口即回退一路（与加路增益共用 cooldown）。
	chunkAdaptiveDegradeRatio = 0.70
	// chunkAdaptiveDegradeWindows 掉速回退需要连续命中的窗口数（2：单个窗口抖动不算掉速）。
	chunkAdaptiveDegradeWindows = 2
	// chunkMinRemaining 剩余字节门槛：不足 1MB 的尾巴不值得切片（多付建连成本）。
	chunkMinRemaining = 1 << 20
)

// //////////////////  分片计划（纯逻辑，可单测）  //////////////////////////////////////////////

// chunkRange 一片分片的闭区间 [start,end]（绝对偏移）。
type chunkRange struct {
	// start 区间起点（含）。
	start int64
	// end 区间终点（含）。
	end int64
}

// planChunkRanges 把闭区间 [start,end] 均分为 n 片（纯函数）：
//   - 各片首尾相接、互不重叠、正好铺满 [start,end]（区间完整性红线：不许有空洞或重叠）；
//   - 不整除的尾巴全部由**最后一片**吸收（前 n-1 片等长），这样片边界只依赖总长，
//     不会因为四舍五入出现 1 字节的碎尾；
//   - 区间字节数不足 n 时按字节数收敛片数（每片 1 字节，绝不产出空片/负长度片）；
//   - end < start（空区间）返回 nil。
func planChunkRanges(start, end int64, n int) []chunkRange {
	if end < start {
		return nil
	}
	total := end - start + 1
	if n < 1 {
		n = 1
	}
	if int64(n) > total {
		n = int(total)
	}
	base := total / int64(n)
	out := make([]chunkRange, 0, n)
	cur := start
	for i := 0; i < n; i++ {
		size := base
		if i == n-1 {
			size = end - cur + 1 // 末片吸收不整除的尾巴
		}
		out = append(out, chunkRange{start: cur, end: cur + size - 1})
		cur += size
	}
	return out
}

// validateChunkRange 分片响应校验（在 validateResumeResponse 之上加严，两条通道共用）：
//  1. 复用既有校验：必须 206、Content-Range 可解析、起点等于请求偏移、Content-Length
//     与声明区间长度一致（防「头说一套、字节另一套」的失配源）；
//  2. 新增：**声明终点必须与请求终点完全一致**——分片区间是精确切分的，上游擅自缩短
//     （少给字节）会让该片永远到不了终点，擅自拉长（多给字节）会把越界字节拼进流里，
//     两种都必须判失败；
//  3. 新增：声明对象总长必须等于本次已知总长（wantTotal>0 时）——同一候选 URL 内的分片
//     本来内容一致，总长不符说明上游在本次下载期间换过内容（可变目标），拼起来必然是坏
//     数据，立即判失败、绝不进入客户端流与缓存。
//
// wantEnd < 0 表示开区间（不校验终点）；wantTotal <= 0 表示总长不可知（不校验）。
func validateChunkRange(status int, header http.Header, wantStart, wantEnd, wantTotal int64) error {
	if err := validateResumeResponse(status, header, wantStart); err != nil {
		return err
	}
	start, end, total, ok := parseContentRange(header.Get("Content-Range"))
	if !ok {
		// validateResumeResponse 已保证可解析，这里只是防御（等价于「声明不可信」）
		return fmt.Errorf("分片响应缺少可解析的 Content-Range 头")
	}
	if start != wantStart {
		return fmt.Errorf("分片响应 Content-Range 起点 %d ≠ 请求起点 %d", start, wantStart)
	}
	if wantEnd >= 0 && end != wantEnd {
		return fmt.Errorf("分片响应 Content-Range 终点 %d ≠ 请求终点 %d（分片区间必须完全一致）", end, wantEnd)
	}
	if wantTotal > 0 && total != wantTotal {
		return fmt.Errorf("分片响应 Content-Range 总长 %d ≠ 本次目标总长 %d（内容不一致，拒绝拼接）", total, wantTotal)
	}
	return nil
}

// //////////////////  启用门槛  //////////////////////////////////////////////////////////////

// 真分片下载「未启用 / 进入 / 接管」的原因枚举（日志 reason 字段；新增值已写进 README）。
const (
	// chunkReasonDisabled 开关关闭（显式 chunked-download-enabled: false；默认开启）。
	chunkReasonDisabled = "chunked_disabled"
	// chunkReasonNotGet 非 GET 请求（HEAD 无 body，分片无意义）。
	chunkReasonNotGet = "not_get"
	// chunkReasonClientRange 客户端自带 Range：只允许返回请求区间，分片会越过区间。
	chunkReasonClientRange = "client_range_request"
	// chunkReasonAlreadyComplete 已经写完（游标 >= 总长），无需分片。
	chunkReasonAlreadyComplete = "already_complete"
	// chunkReasonTooSmall 对象体积小于 chunked-download-min-size（小文件切片收益为负）。
	chunkReasonTooSmall = "chunked_too_small"
	// chunkReasonRemainingSmall 剩余字节不足 chunkMinRemaining（尾巴太小，切片收益为负）。
	chunkReasonRemainingSmall = "remaining_too_small"
	// chunkReasonShardTooSmall 对象总长不足硬下限 3MB（小于这个数不分片）。
	chunkReasonShardTooSmall = "chunked_shard_too_small"
	// chunkReasonNoWinnerCandidate 没有胜出候选 URL（防御分支）。
	chunkReasonNoWinnerCandidate = "no_winner_candidate"
	// chunkReasonNonIdentityEncoding 归一化直供（编码胜者）：多源升级与真分片接管一律
	// 禁用（stream.go 归一化分支单独留痕，取值与 multiSourceReasonNonIdentityEncoding 对应）。
	chunkReasonNonIdentityEncoding = "non_identity_encoding"
	// multiSourceReasonChunkedTakeover 进入原因：本流由分片调度器接管，慢速升级与时间驱动
	// 多源补充一律不启用（互斥；也用于「未补充多源并发」类的 reason 字段）。
	multiSourceReasonChunkedTakeover = "chunked_mode_takeover"
)

// chunkedGate 一次流式回源「是否启用真分片下载」的判定结果。
type chunkedGate struct {
	// enabled 是否启用（true 时本流由分片调度器接管）。
	enabled bool
	// reason 未启用原因（enabled=true 时为空；枚举见 chunkReason*）。
	reason string
	// total 对象总长（enabled=false 时可能是 0；仅用于日志）。
	total int64
	// rangeProbe 本次是否需要在调度阶段用一条 Range 请求实测（胜出响应未声明 Range，
	// 但 chunked-download-range-probe 开启）：返回 200 的源会被剔除/退回单流。
	rangeProbe bool
}

// resolveChunkedDownload 判定本次流式回源能否启用真分片下载（判定顺序 = 先开关、再语义、
// 最后尺寸/Range 门槛）：
//
//	GET + 无客户端 Range + 总长已知 + 体积过门槛 + 上游声明支持 Range + 有胜出候选
//
// res 为竞速胜出的探测结果（只读它已声明的响应头；**绝不为判定额外发请求或预读 body**）。
// winnerStart 为胜者流的起始绝对偏移（200 = 0），alreadySent 为已写给客户端的字节数
// （调用点通常在 commit + 写首块之前，因此为 0；保留参数以表达「分片只覆盖剩余区间」）。
func resolveChunkedDownload(r *http.Request, res *probeResult, eff config.Options, winnerStart, knownTotal, alreadySent int64, escalatable bool) chunkedGate {
	if !eff.ChunkedDownloadEnabled {
		return chunkedGate{reason: chunkReasonDisabled}
	}
	if r.Method != http.MethodGet {
		return chunkedGate{reason: chunkReasonNotGet}
	}
	// 客户端自带 Range：只允许返回它要的区间（blob 起点 0 的 Range 已在 handleGet 里剥离，
	// 到这里的 Range 是「真正的局部读取」，分片会把响应写到区间之外，绝对不能接管）
	if strings.TrimSpace(r.Header.Get("Range")) != "" {
		return chunkedGate{reason: chunkReasonClientRange}
	}
	if !escalatable || knownTotal <= 0 {
		// 总长不可知：既算不出分片区间，也无法校验完成度（复用既有枚举语义）
		return chunkedGate{reason: blobAddReasonTotalUnknown}
	}
	if eff.ChunkedDownloadMinSize > 0 && knownTotal < eff.ChunkedDownloadMinSize {
		return chunkedGate{reason: chunkReasonTooSmall, total: knownTotal}
	}
	// 分片硬下限：小于 3MB 的对象不分片（多付 Range 请求与建连成本，收益为负）
	if knownTotal < config.ChunkedShardMinSize {
		return chunkedGate{reason: chunkReasonShardTooSmall, total: knownTotal}
	}
	// 胜者必须是「从对象起点开始的完整 200 流」：分片计划从 winnerStart 铺到末尾，
	// 若胜者是 206（客户端 Range 语义）则分片会越过请求区间，语义不成立
	if res == nil || res.status != http.StatusOK || winnerStart != 0 {
		return chunkedGate{reason: chunkReasonNoWinnerCandidate, total: knownTotal}
	}
	// Range 能力：声明了 206 / Accept-Ranges: bytes 直接通过；否则在
	// chunked-download-range-probe 开启时仍然进入分片模式，但由调度器用一条真实
	// `Range: bytes=start-end` 实测——返回 200 的源被剔除/退回单流（实测 1panel
	// 不返回 Accept-Ranges 但对 Range 正确回 206，旧门控会把它挡在分片之外）。
	rangeProbe := false
	if !responseRangeCapable(res.status, res.header) {
		if !eff.ChunkedDownloadRangeProbe {
			return chunkedGate{reason: blobAddReasonNoRange, total: knownTotal}
		}
		rangeProbe = true
	}
	if res.url == "" {
		return chunkedGate{reason: chunkReasonNoWinnerCandidate, total: knownTotal}
	}
	start := winnerStart + alreadySent
	if start >= knownTotal {
		return chunkedGate{reason: chunkReasonAlreadyComplete, total: knownTotal}
	}
	if knownTotal-start < chunkMinRemaining {
		return chunkedGate{reason: chunkReasonRemainingSmall, total: knownTotal}
	}
	return chunkedGate{enabled: true, total: knownTotal, rangeProbe: rangeProbe}
}

// chunkSourcesModeDesc 分片来源模式的人类可读值（日志 mode 字段）。
func chunkSourcesModeDesc(eff config.Options) string {
	if eff.ChunkedSourcesMulti() {
		return config.ChunkedDownloadSourcesMulti
	}
	return config.ChunkedDownloadSourcesWinner
}

// chunkMaxLanesOf 本次运行态的并发上限（日志/观测）：自适应关闭时就是当前路数。
func chunkMaxLanesOf(run *chunkDownloadRun) int {
	if run == nil || run.adaptive == nil {
		if run == nil {
			return 0
		}
		return run.desired
	}
	return run.adaptive.maxLanes
}

// chunkUsableSourcesOf 当前可用源数（日志/观测；加锁读取）。
func chunkUsableSourcesOf(run *chunkDownloadRun) int {
	if run == nil {
		return 0
	}
	return run.usableRangeSources()
}

// //////////////////  自适应并发控制器（纯逻辑，可单测）  //////////////////////////////////////

// chunkAdaptiveDecision 一次窗口结算的决策结果（供日志与调用方应用）。
type chunkAdaptiveDecision struct {
	// reason 决策原因枚举（window_baseline / add_lane / gain_ok / gain_below_threshold /
	// gain_frozen / failure_backoff / degrade_pending / degrade_backoff / degrade_floor /
	// degrade_recovered / cooldown / frozen / lanes_at_max）。
	reason string
	// gain 本窗口相对上一窗口的吞吐增益（加路后的消费窗口才有意义；其余为 0）。
	gain float64
}

// chunkAdaptive 真分片下载的并发自适应控制器（P2-2）。
//
// 状态机（每个 chunkAdaptiveWindow 结算一次）：
//   - 基准窗口：先跑一个窗口拿到 prevBps 基线，不加路；
//   - 加路：基线有效、未冻结、未处于冷却、未到上限时，本窗口**末尾**加一路（addPending）；
//     下一个窗口比较「加路后的聚合吞吐」相对加路前窗口的增益；
//   - 增益判定：加路后的消费窗口增益 < 10% → noGainStreak+1；连续两个窗口 < 10% → 冻结
//     （本次下载不再加路）；增益 ≥ 10% → 清零 streak，允许继续加；
//   - 回退：窗口内出现任何失败（网络错误 / TLS / 区间声明不合规）→ 回退一路（不低于下限 2），
//     并进入 chunkAdaptiveCooldownWindows 个窗口的冷却（冷却期内不加路，迟滞防震荡）；
//   - 掉速回退（P0-2）：「没失败但聚合速率连续两个窗口低于参考窗口 70%」→ 回退一路
//     （不低于下限），与加路增益共用同一冷却；单窗口抖动不算掉速（掉速序列可恢复）；
//   - 上限 maxLanes、下限 chunkAdaptiveMinLanes；关闭自适应时本控制器不创建（固定并发）。
//
// 为什么是「加路后比较」而不是「每窗口无脑加」：本机实测 8 路之后每加一路的边际收益只剩
// 5%，继续加只会把建连成本与失败率抬上去；用「上一窗口」做对照能把「白加」识别出来并
// 及时停手。冻结是单向的：分片下载是分钟级的一次性传输，冻结后再解冻只会引入震荡。
type chunkAdaptive struct {
	// window 统计窗口（结算间隔）。
	window time.Duration
	// minLanes / maxLanes 路数下限与上限。
	minLanes int
	maxLanes int
	// lanes 当前目标路数（调用方据此补/减 lane）。
	lanes int
	// prevBps 上一窗口的聚合吞吐（B/s）：加路增益的比较基准。
	prevBps float64
	// addPending 上一窗口刚加过一路（本窗口的结果即「加路增益」）。
	addPending bool
	// noGainStreak 连续「加路后增益不足」的窗口数。
	noGainStreak int
	// cooldown 剩余冷却窗口数（回退后不计加路、也不连续掉速回退）。
	cooldown int
	// degradeStreak 连续「没失败但聚合速率掉到参考窗口 70% 以下」的窗口数（P0-2）。
	degradeStreak int
	// degradeRefBps 掉速判定的参考窗口速率（进入掉速序列前的上一窗口）：掉速按「相对
	// 掉速前」比较，而不是对着已经掉下来的窗口反复比较——否则一次阶梯式掉速永远凑不满
	// 两个窗口（4MB→1MB→1MB 的第二窗口比率是 1.0，会被误判为「没掉速」）。
	degradeRefBps float64
	// frozen 是否已冻结加路（本次下载不再加路）。
	frozen bool
	// windows 已结算窗口数（日志/调试用）。
	windows int
}

// newChunkAdaptive 创建自适应控制器：lanes 为初始路数，maxLanes 为上限（配置层面已钳制；
// multi 模式还会被「可用源数 × 单源上限」收窄，容量只有 1 时下水道为 1 且不启用自适应）。
func newChunkAdaptive(lanes, maxLanes int, window time.Duration) *chunkAdaptive {
	minLanes := chunkAdaptiveMinLanes
	if lanes < minLanes {
		minLanes = lanes
	}
	if minLanes < 1 {
		minLanes = 1
	}
	if lanes < minLanes {
		lanes = minLanes
	}
	if maxLanes < lanes {
		maxLanes = lanes
	}
	return &chunkAdaptive{window: window, minLanes: minLanes, maxLanes: maxLanes, lanes: lanes}
}

// degradeRefLocked 掉速比较的参考速率：掉速序列已开始则用「进入序列前的上一窗口」，
// 否则用上一窗口（进入判定时尚未记录参考值，等价于 prevBps）。
func (a *chunkAdaptive) degradeRefLocked() float64 {
	if a.degradeStreak > 0 && a.degradeRefBps > 0 {
		return a.degradeRefBps
	}
	return a.prevBps
}

// observe 结算一个窗口并返回决策（调用方随后把 `lanes` 应用到实际 lane 数量）。
//
// recvBytes 为本窗口从上游接收的字节数（P0-1 口径），elapsed 为窗口时长，failures 为
// 本窗口内的分片尝试失败次数（含可重试失败——失败本身就是要回退一路的信号）。
func (a *chunkAdaptive) observe(recvBytes int64, elapsed time.Duration, failures int) chunkAdaptiveDecision {
	dec := chunkAdaptiveDecision{}
	if elapsed <= 0 || a.window <= 0 {
		dec.reason = "window_baseline"
		return dec
	}
	bps := float64(recvBytes) / elapsed.Seconds()
	a.windows++
	switch {
	case failures > 0:
		// 出现失败/TLS 错误：回退一路（有下限），并进入冷却（迟滞：减完别马上又加）
		a.addPending = false
		a.noGainStreak = 0
		a.degradeStreak = 0
		a.degradeRefBps = 0
		a.cooldown = chunkAdaptiveCooldownWindows
		if a.lanes > a.minLanes {
			a.lanes--
			dec.reason = "failure_backoff"
		} else {
			dec.reason = "failure_backoff_floor"
		}
	case a.cooldown == 0 && a.prevBps > 0 && bps < chunkAdaptiveDegradeRatio*a.degradeRefLocked():
		// P0-2 掉速回退：**没失败但明显变慢**（低于参考窗口 70%）是既有状态机的盲区——
		// 以前只有失败才减路，「没失败但慢」会一直开着无效并发。连续两个窗口命中才减
		// 一路，避免单窗口抖动；减完进入与加路增益共用的 cooldown（迟滞，防震荡）。
		if a.degradeStreak == 0 {
			// 进入掉速序列：钉住掉速前的窗口速率作为参考（阶梯式掉速也能凑满两个窗口）
			a.degradeRefBps = a.prevBps
		}
		a.addPending = false
		a.noGainStreak = 0
		a.degradeStreak++
		if a.degradeStreak >= chunkAdaptiveDegradeWindows {
			a.degradeStreak = 0
			a.degradeRefBps = 0
			a.cooldown = chunkAdaptiveCooldownWindows
			if a.lanes > a.minLanes {
				a.lanes--
				dec.reason = "degrade_backoff"
			} else {
				dec.reason = "degrade_floor"
			}
		} else {
			dec.reason = "degrade_pending"
		}
	case a.degradeStreak > 0:
		// 已进入掉速序列但本窗口没有「更低」：保持路数不动（不加路），继续观察一个窗口，
		// 避免「掉速刚出现就加路」的震荡。速率恢复（高于参考 70%）则清零序列。
		a.degradeStreak = 0
		a.degradeRefBps = 0
		a.addPending = false
		dec.reason = "degrade_recovered"
	case a.addPending:
		// 上一窗口刚加过一路：本窗口就是「加路增益」的消费窗口
		a.addPending = false
		a.degradeStreak = 0
		a.degradeRefBps = 0
		if a.prevBps > 0 {
			dec.gain = (bps - a.prevBps) / a.prevBps
		}
		if dec.gain < chunkAdaptiveGainThreshold {
			a.noGainStreak++
			dec.reason = "gain_below_threshold"
			if a.noGainStreak >= chunkAdaptiveNoGainLimit {
				a.frozen = true
				dec.reason = "gain_frozen"
			}
		} else {
			a.noGainStreak = 0
			dec.reason = "gain_ok"
		}
	case a.cooldown > 0:
		a.degradeStreak = 0
		a.degradeRefBps = 0
		a.cooldown--
		dec.reason = "cooldown"
	case a.frozen:
		a.degradeStreak = 0
		a.degradeRefBps = 0
		dec.reason = "frozen"
	case a.prevBps <= 0:
		// 第一个窗口：只有基线，没有可比较的增益
		dec.reason = "window_baseline"
	case a.lanes >= a.maxLanes:
		a.degradeStreak = 0
		a.degradeRefBps = 0
		dec.reason = "lanes_at_max"
	default:
		a.lanes++
		a.addPending = true
		dec.reason = "add_lane"
	}
	a.prevBps = bps
	return dec
}

// //////////////////  分片请求（复用 startUpstream 公共底层）  //////////////////////////////////

// winnerCandidate 从展开后的候选列表里找回胜者的候选对象：分片请求必须复用胜者候选的
// 候选级连接配置（http-proxy / connect-timeout / insecure / auth / 超时），绝不能拿一个
// 只有 URL 的空候选去回源（那会丢掉代理与 token 配置）。
//
// 正常必然命中（res.url 就是某个候选展开后的 URL）；未命中时回落首个候选的连接配置、
// URL 仍用胜者 URL，并 Warn 留痕（便于发现模板展开与胜者 URL 对不上的异常）。
func (s *Server) winnerCandidate(candidates []candidate, winnerURL string) candidate {
	for _, c := range candidates {
		if c.url == winnerURL {
			return c
		}
	}
	if len(candidates) > 0 {
		s.log.Warn("真分片下载未在候选列表中找到胜者对象，回落首个候选的连接配置",
			"candidate", truncate(winnerURL, 300), "candidates", len(candidates))
		c := candidates[0]
		c.url = winnerURL
		return c
	}
	return candidate{url: winnerURL}
}

// openTaskStream 为一片分片开一条上游流：
//   - 0 号片的**首次**尝试直接接管胜者既有连接（它已经在指定偏移上顺序出数）——这是
//     「第 0 段立刻出数、绝不等 K 路都连上」的性能红线，也省掉一次 TLS 建连；
//   - 其余情况（后续片 / 胜者连接已用掉 / 已不在）发 `Range: bytes={offset}-{task.end}`，
//     复用 startUpstream 的请求头白名单、该源自己的候选级代理/TLS/auth、docker token
//     dance 与 read/http-timeout 看门狗——**禁止第二套回源逻辑**，也禁止把源 A 的连接
//     配置套到源 B 上（不同镜像站的 http-proxy/insecure/auth 可以完全不同）。
//
// 返回的 chunkStream 已把 body/wd/first 快照好：登记连接之后 probeResult.Close 可能并发
// 发生，快照之后本流程绝不再读 res.body（防数据竞争，与 slowdownload.go 同一做法）。
func (run *chunkDownloadRun) openTaskStream(task *chunkTask, offset int64, src *chunkSource, allowWinner bool) (*chunkStream, bool, error) {
	return run.openTaskStreamContext(run.runContext(), task, offset, src, allowWinner)
}

// openTaskStreamContext 同 openTaskStream，但 Range 请求使用调用方 ctx（竞速主路传 raceCtx，
// 取消时能立即中断阻塞在响应头/首块读取的请求，并让上游连接随之关闭）。
func (run *chunkDownloadRun) openTaskStreamContext(ctx context.Context, task *chunkTask, offset int64, src *chunkSource, allowWinner bool) (*chunkStream, bool, error) {
	if ctx == nil {
		ctx = run.runContext()
	}
	if allowWinner {
		if st := run.takeWinnerStream(task); st != nil {
			return st, true, nil
		}
	}
	cand := run.cand
	if src != nil {
		cand = src.cand
	}
	rangeHeader := fmt.Sprintf("bytes=%d-%d", offset, task.end)
	// run.runContext 从 WithoutCancel 派生但可被 abort/pause/preempt 取消：客户端断开由
	// merge 的 abortAll 统一终止上游，绝不在断开后继续读上游填缓存。
	res, err := run.s.startUpstream(ctx, run.r, cand, run.eff, rangeHeader, nil, nil)
	if err != nil {
		if run.isPausedB() {
			return nil, false, errChunkPaused
		}
		if run.isAborted() {
			return nil, false, errChunkAborted
		}
		if ctx.Err() != nil && (errors.Is(ctx.Err(), context.Canceled) || errors.Is(ctx.Err(), context.DeadlineExceeded)) {
			return nil, false, fmt.Errorf("%w: %w", errChunkAborted, err)
		}
		return nil, false, err
	}
	run.mu.Lock()
	if run.aborted || task.abandoned {
		run.mu.Unlock()
		res.Close()
		return nil, false, errChunkAborted
	}
	// 登记连接（终止路径可关它）+ 同一临界区内快照数据通道：登记之后再读 res.body 就与
	// Close 的写构成竞争
	task.res = res
	st := &chunkStream{res: res, body: res.body, wd: res.wd, first: res.first, eof: res.eof}
	run.mu.Unlock()
	return st, false, nil
}

// takeWinnerStream 接管胜者既有连接（只允许一次）：
// 返回 nil = 胜者连接不可用（已被接管 / 已终止 / 该片已用过度胜者连接）。
//
// 胜者连接的 res.first 已经由 stream.go 的 writeFirst 写给客户端了，因此这里不再返回
// first——它的 body 当前位置恰好就是该片的起始偏移。
func (run *chunkDownloadRun) takeWinnerStream(task *chunkTask) *chunkStream {
	run.mu.Lock()
	defer run.mu.Unlock()
	if run.winner == nil || run.aborted || task.usedWinner {
		return nil
	}
	winner := run.winner
	run.winner = nil // 只接管一次：其余 lane 只能自己发 Range
	task.usedWinner = true
	task.res = winner
	return &chunkStream{res: winner, body: winner.body, wd: winner.wd, eof: winner.eof}
}

// //////////////////  分片读取（背压 + 重试 + 失败语义）  ////////////////////////////////////////

// lane 一个分片工作协程：绑定一个源，拉完分配的片后从任务队列领取下一片。
//
// 片是顺序分配的（assign 单调递增 + requeued 优先），因此自适应加路 = 多一个协程领后面的
// 片；回退一路 = 某个协程拉完当前片后不再领新片（不在片中途硬砍，避免丢弃已收字节与浪费
// 连接）。源被剔除时本协程立即退出，其未完成的片由 requeueTask 交给其它源的 lane。
// 绝不出现「计划里还有字节但没人拉」：合并循环发现游标所在片是 pending 时会补一路。
//
// 续领（P0-4 阻塞修复）：慢层 lane 绝不能直接 popTaskLocked——慢层准入只在 spawn 时判，
// 续领会绕过公式拿到 0 号片/游标片，fastSaturated/slowOK 也不再复检。因此续领统一走
// continuationTaskLocked：慢源每片都按同一个 slowAdmitLocked 复检，拒绝即退出，由
// laneExit 重新按公式派路。
func (run *chunkDownloadRun) lane(task *chunkTask, src *chunkSource, useWinner bool, workerID int) {
	for {
		run.fetchTask(task, src, useWinner)
		useWinner = false
		run.mu.Lock()
		if run.wsMode && workerID > 0 {
			run.ws.markSlow(workerID, false)
		}
		if run.aborted || run.completedLocked() || src == nil || src.removed || run.abIsPausedLocked() {
			run.mu.Unlock()
			return
		}
		// 本源刚被判慢（chunkslow.go 的慢源冷却）：本 lane 立即让位退出，让 laneExit 补出的
		// 新 lane 按轮询挑别的源接管——绝不能同一条 lane 立刻把同一片领回来继续被同一个
		// 慢源钉住（这是「换源」真正生效的关键一环）。
		if run.sourceSlowCoolingLocked(src, time.Now()) {
			run.mu.Unlock()
			return
		}
		// 已被要求减少路数（active > desired）：本协程退出，让多余并发收敛
		if run.active > run.desired || !run.hasTaskLocked() {
			run.mu.Unlock()
			return
		}
		next := run.continuationTaskForWorkerLocked(src, workerID)
		if next == nil {
			run.mu.Unlock()
			return
		}
		task = next
		task.source = src
		task.state = chunkTaskRunning
		run.mu.Unlock()
	}
}

// continuationTaskForWorkerLocked 续领（run.mu 下调用）：非 work-stealing 走既有
// continuationTaskLocked；work-stealing 走带 worker 本地窗口/窃取的领取路径。
func (run *chunkDownloadRun) continuationTaskForWorkerLocked(src *chunkSource, workerID int) *chunkTask {
	if !run.wsMode || run.ws == nil {
		return run.continuationTaskLocked(src)
	}
	// work-stealing 续领统一走 wsClaimTaskLocked：本地窗口/窃取/全局队列的最终实际任务
	// 在同一把 run.mu 锁内确定，并对其执行慢层准入（不再对 preview 任务判定后再领取/
	// 窃取另一个任务；慢源绝不拿未准入的首块/游标块）。
	return run.wsClaimTaskLocked(workerID, src)
}

// continuationTaskLocked lane 领完一片后的**续领**（run.mu 下调用）：快层 lane 按队列顺序
// 直接领取；慢层 lane 必须先用同一个 slowAdmitLocked 复检下一个片（P0-4 阻塞修复）——
// 准入只看 spawn 路径时，慢 lane 续领会把 index==0 的片或 run.next 所在片领走，破坏
// 「慢源绝不供首片/游标片」，也会绕过 fastSaturated / weightsOK 的逐片复检。
//
// 拒绝时返回 nil（原因记 Debug 日志），调用方退出 lane；laneExit → ensureLanesLocked
// 会按当前池状态重新派路，因此慢层仍能继续供「客户端还轮不到要」的片，只是每片都复检。
func (run *chunkDownloadRun) continuationTaskLocked(src *chunkSource) *chunkTask {
	task := run.nextTaskLocked()
	if task == nil {
		return nil
	}
	// 只有慢层源需要复检（快源不受准入公式约束）。注意这里不看 slowTierEnabled：
	// 慢层中途被关闭（或该源被降层）时 slowAdmitLocked 返回 slow_tier_disabled，
	// 慢 lane 必须退出，绝不能继续给慢源派片。
	if src != nil && src.tier == chunkSourceTierSlow {
		if admit, reason := run.slowAdmitLocked(task); !admit {
			run.logSlowRejectLocked(task, reason)
			return nil
		}
	}
	return run.popTaskLocked()
}

// fetchTask 把一片分片从「start+received」拉到 end：
//   - 每次尝试都从当前 received 续拉：已收字节绝不重放（不回退、不重复）；
//   - 非胜者源的该片首字节先过 guard 对账（跨源内容一致性红线），不一致立即判该源坏、
//     该片作废并换源；
//   - 单源失败（200 / 非法 Content-Range / HTML / guard 不一致 / 连续读失败）只剔除该源
//     并把本片重新排队，不因一个源坏就整体回退；可用源全部剔除才回退胜者单流。
func (run *chunkDownloadRun) fetchTask(task *chunkTask, src *chunkSource, useWinner bool) {
	for attempt := 0; ; attempt++ {
		if run.isAborted() {
			return
		}
		// B 级被 A 抢占暂停：保留已收前缀、任务重新排队（不标坏源、不计失败），
		// lane 随后退出并归还票；门禁/额度恢复后由 maybeResumeB 续拉。
		if run.isPausedB() {
			run.requeueTask(task)
			return
		}
		// 该片绑定的源已在「预探测按实测吞吐收敛」中被剔除：立刻把片（从 received 续拉）
		// 交还队列给快源，绝不在被判慢的源上继续占带宽（也不发新的 Range 请求）。
		if run.taskSourcePruned(task) {
			run.requeueTask(task)
			return
		}
		// work-stealing 全局缓冲槽：读块前 acquire（校验中/待交付期间一直占槽；游标块保留
		// 一个槽位避免慢游标死锁）；重排/校验失败/终止/按序消费完才 release。
		if run.wsMode {
			if !run.acquireWSBufferSlot(task) {
				return
			}
		}
		// 尾部竞速（chunked-download-tail-race-enabled，仅 work-stealing 模式）：末尾少量
		// 未完成块由多源并发竞速，先通过校验者胜出，落败路立即取消且不写缓存。
		// 瞬态条件（预探测占用解除 / 未领取 pending 清空 / 源槽位释放 / 游标让路解除）未就绪
		// 时短暂等待后再竞速，避免尾块在进入 fetchTask 的一瞬间错过竞速后直接走普通拉取。
		if attempt == 0 && run.wsMode && run.waitTailRaceReady(task) {
			if run.tailRaceTask(task, src) {
				return
			}
		}
		// 竞速策略A（总开关开启时）：所有分片（A/B）首块按 5% 门槛先到者保留、落败路
		// 立即取消并只计 netRecv；总开关关闭时保持旧首片竞速 raceFirstTask 原样。
		if attempt == 0 && run.ab != nil {
			if run.isPausedB() {
				run.requeueTask(task)
				return
			}
			if run.raceShardTask(task, src, useWinner) {
				return
			}
		} else if attempt == 0 && useWinner && run.shardRace {
			// 首分片竞速（chunked-download-shard-race）：先由 chunkrace.go 决定保留哪一路；
			// handled=true 表示本任务已被竞速流程处理（完成/失败/重新排队）。
			if handled := run.raceFirstTask(task, src); handled {
				return
			}
		}
		// 后片让路：合并游标所在的片还没人拉时，先把这个更靠后的片放回队列，让新 lane
		// 优先领游标片（否则后片把 1MB 缓冲填满后会把前片饿死）。
		if run.shouldYieldForCursor(task) {
			run.requeueTask(task)
			return
		}
		start, end, received := run.taskSnapshot(task)
		offset := start + received
		if offset > end {
			run.finishTask(task, src)
			return
		}
		stream, usedWinner, err := run.openTaskStream(task, offset, src, useWinner)
		if err != nil {
			if errors.Is(err, errChunkAborted) {
				return
			}
			if run.isPausedB() {
				// 暂停导致的取消/关闭连接不是源失败
				run.requeueTask(task)
				return
			}
			// 建连/取响应头阶段失败（DNS / 连接 / TLS / 代理）：该源不能承担分片，
			// 但**不是**当前网络退化的证据，绝不计入自适应窗口失败
			if run.handleSourceTaskFailure(task, src, err, chunkFailureConnect) {
				return
			}
			if !run.backoff(attempt) {
				return
			}
			useWinner = false
			continue
		}
		useWinner = false
		if !usedWinner {
			// HTML 反爬/错误页：该源不可用于分片（与候选探测的 html-error-page 同款判据）
			if htmlPageContentType(stream.res.header.Get("Content-Type")) {
				run.detachTaskRes(task, stream.res)
				stream.res.Close()
				run.handleSourceTaskFailure(task, src,
					fmt.Errorf("分片源返回 HTML 页（content-type=%s）", stream.res.header.Get("Content-Type")),
					chunkFailureHTML)
				return
			}
			// 归一化合并 MVP：声明非 identity 传输编码的源不参与分片（Range 语义作用在
			// 编码域、中段分片无法独立解码，与 identity 偏移拼接必然错位）。公理下源是
			// 正确的、只是表示不同：立即剔除本源（不熔断），reason 单独标注。
			if repr := identifyTransportRepr(stream.res.header.Get("Content-Encoding"), nil); repr != reprIdentity {
				run.detachTaskRes(task, stream.res)
				stream.res.Close()
				run.handleSourceTaskFailure(task, src,
					fmt.Errorf("分片源为传输编码表示（%s）：不入分片 lane，仅整流备用（不熔断）", repr.String()),
					chunkFailureNonIdentityEncoding)
				return
			}
			// 区间完整性校验：必须 206，且 Content-Range 起点/终点/总长与请求完全一致。
			// 胜者既有连接是**不带 Range 的完整 200 流**（已由探测管线/commit 校验过），
			// 不适用分片响应校验——绝不能把它的 200 误判成「上游忽略 Range」而白白回退。
			if verr := validateChunkRange(stream.res.status, stream.res.header, offset, end, run.total); verr != nil {
				status := stream.res.status
				run.detachTaskRes(task, stream.res)
				stream.res.Close()
				if status == http.StatusOK {
					// 该源忽略 Range：只剔除该源（换源续拉）；无源可用时合并循环回退单流
					run.handleRangeIgnored(task, src, verr)
					return
				}
				// 401/403/525 / 非法 Content-Range：源能力问题，立即剔除但不降并发
				run.handleSourceTaskFailure(task, src, verr, chunkFailureBadRange)
				return
			}
			// 跨源内容对账（内容一致性红线）：非胜者源从**任何偏移**续拉时，接下来这段
			// 64KB 都必须与「胜者源同偏移」字节逐字节一致。
			//   - received==0：offset = 片起点，guard 取 [start, start+64KB)；
			//   - received>0（源被剔除/失败后换源续拉）：offset = start+received，guard 必须
			//     按这个偏移取——绝不能拿片起点 guard 去比片中部字节（错位 1 字节就误判）。
			if !src.isWinner {
				guard, guardOK := run.taskGuardAt(task, offset)
				if !guardOK || len(guard) == 0 {
					if run.ab != nil {
						// 总开关开启（严格红线）：非胜者源拿不到跨源 guard 时绝不默认信任其
						// 字节；但 guard 不可得根因常在胜者源/限速取消/任务作废，不是该源
						// 内容坏——按「该路不可用/非源坏」处理：不标坏源、不计窗口失败，
						// 失效该偏移 guard 缓存后退避重试/换源；多次仍不可得则走胜者单流兜底。
						run.detachTaskRes(task, stream.res)
						stream.res.Close()
						if run.isPausedB() || run.isAborted() {
							run.requeueTask(task)
							return
						}
						if run.runContext().Err() != nil {
							run.requeueTask(task)
							return
						}
						run.invalidateGuardAt(task, offset)
						if run.s != nil && run.s.log != nil {
							run.s.log.Warn("跨源 guard 不可用，拒绝未对账的非胜者源分片（非源坏：退避重试/换源，多次不可得走胜者单流兜底）",
								run.labels.attrs(run.logSource, "rule", run.eff.Rule,
									"candidate", truncate(src.cand.url, 300),
									"shard", task.index, "range_start", offset,
									"reason", "guard_unavailable")...)
						}
						run.mu.Lock()
						task.attempts++
						attempts := task.attempts
						run.mu.Unlock()
						if !run.backoff(attempt) {
							return
						}
						if attempts >= chunkMaxAttempts {
							run.requeueTask(task)
							run.activateFallback("guard_unavailable")
							return
						}
						run.requeueTask(task)
						return
					}
					// 旧路径（总开关关闭）保持既有降级语义：Warn 一次后跳过对账
				} else {
					if gerr := run.feedGuardPrefix(task, stream, offset, guard); gerr != nil {
						run.detachTaskRes(task, stream.res)
						stream.res.Close()
						kind, sourceFault := guardErrorVerdict(gerr)
						if !sourceFault {
							// 任务被并发作废 / 本流已终止 / 限速取消：与源无关，只能换源重拉或退出，
							// **绝不能**判源坏（实测误判：err=分片已作废 却按 guard_mismatch
							// 剔除 kspeeder，而它与胜者同偏移 64KB 的 sha256 完全一致）
							run.requeueTask(task)
							return
						}
						if errors.Is(gerr, errChunkGuardMismatch) {
							run.s.log.Warn("多源分片跨源对账不一致，判该源坏并换源重拉该片",
								run.labels.attrs(run.logSource, "rule", run.eff.Rule,
									"candidate", truncate(src.cand.url, 300),
									"shard", task.index, "range_start", offset,
									"guard_bytes", len(guard), "guard", "mismatch",
									"reason", chunkSourceReasonGuardMismatch, "err", gerr)...)
						}
						if run.handleSourceTaskFailure(task, src, gerr, kind) {
							return
						}
						if !run.backoff(attempt) {
							return
						}
						continue
					}
					if run.taskReceived(task) >= run.taskLength(task) {
						run.detachTaskRes(task, stream.res)
						stream.res.Close()
						run.finishTask(task, src)
						return
					}
				}
			}
		}
		if !usedWinner && stream.eof && len(stream.first) == 0 {
			// 探测阶段就把响应体读完了：要么恰好拉满，要么上游提前 EOF
			run.detachTaskRes(task, stream.res)
			stream.res.Close()
			if run.taskReceived(task) >= run.taskLength(task) {
				run.finishTask(task, src)
				return
			}
			// 已开始收数后提前 EOF：属数据通路故障，计入窗口失败
			if run.handleSourceTaskFailure(task, src, fmt.Errorf("分片 [%d-%d] 响应体提前结束（已收 %d/%d 字节）",
				start, end, run.taskReceived(task), run.taskLength(task)), chunkFailureRead) {
				return
			}
			if !run.backoff(attempt) {
				return
			}
			continue
		}
		readErr := run.readTask(task, src, stream)
		run.detachTaskRes(task, stream.res)
		stream.res.Close()
		if readErr == nil {
			if run.taskReceived(task) >= run.taskLength(task) {
				run.finishTask(task, src)
				return
			}
			readErr = fmt.Errorf("分片 [%d-%d] 读取结束但未拉满（已收 %d/%d 字节）",
				run.taskStart(task), run.taskEnd(task), run.taskReceived(task), run.taskLength(task))
		}
		if errors.Is(readErr, errChunkAborted) || errors.Is(readErr, errChunkAbandoned) {
			return
		}
		if errors.Is(readErr, errChunkPaused) {
			// B 被 A 抢占暂停：保留已收前缀重新排队，不标坏源/不计失败
			run.requeueTask(task)
			return
		}
		if errors.Is(readErr, errChunkYield) || errors.Is(readErr, errChunkSourcePruned) {
			run.requeueTask(task)
			return
		}
		// 慢分片看门狗：上游中途变慢 → 关闭该连接、该源记一次 slowHits、该片从
		// start+received 换源续拉（绝不重放已收字节）。达到阈值（2 次）的源被剔除
		// （reason=slow_source，不计窗口失败），其未收满分片全部重新排队。
		if errors.Is(readErr, errChunkSlowShard) {
			var slowErr *chunkSlowShardError
			var obs *chunkSlowObservation
			if errors.As(readErr, &slowErr) && slowErr != nil {
				obs = &slowErr.obs
			}
			if run.wsMode && run.ws != nil {
				run.mu.Lock()
				wid := 0
				if task != nil {
					wid = task.wsWorker
				}
				run.mu.Unlock()
				if wid > 0 {
					run.ws.markSlow(wid, true)
				}
			}
			run.handleSlowShard(task, src, obs)
			return
		}
		if run.handleSourceTaskFailure(task, src, readErr, chunkFailureRead) {
			return
		}
		if !run.backoff(attempt) {
			return
		}
	}
}

// finishTask 该片已完整读入缓冲：
//   - 既有分片模式：标记完成并把该源连续失败计数清零；
//   - work-stealing + 后台校验：提交校验线程池（校验通过才解锁交付，失败整块重下且
//     不在此处清零源失败计数）；
//   - work-stealing 无后台校验：直接标记完成并记录稀疏块位图（最终仍走整文件 sha256）。
func (run *chunkDownloadRun) finishTask(task *chunkTask, src *chunkSource) {
	if run.wsMode {
		if run.wsVerify {
			handled, fallback := run.submitWSTaskVerify(task, src)
			if handled || !fallback {
				return
			}
			// fallback=true：回退胜者单流（整段剩余内容按既有单流语义读一块交付一块），
			// 不攒整块做后台校验，最终仍由整文件 sha256+长度强校验兜底。
		}
		done := run.markTaskDone(task)
		if !done {
			return
		}
		run.mu.Lock()
		run.noteSourceDeliveredLocked(src)
		if run.wsSparse != nil && !task.fallbackStream {
			var digest BlockDigest
			run.wsSparse.markDone(task.index, digest)
		}
		run.mu.Unlock()
		return
	}
	done := run.markTaskDone(task)
	if !done {
		return
	}
	run.mu.Lock()
	run.noteSourceDeliveredLocked(src)
	run.mu.Unlock()
}

// handleSourceTaskFailure 记录一次分片失败并决定「换源还是重试」，失败性质由 kind 区分
// （见 chunkSourceFailure）：
//   - kind.immediate=true（200 / 非法 Content-Range / HTML / 确认的 guard 不一致）：立即
//     剔除该源、本片重新排队给其它源；
//   - kind.immediate=false（建连失败 / 读失败 / 超时 / 提前 EOF）：累计该源连续失败，
//     达到阈值才剔除；未达阈值返回 false 让调用方退避后原源重试；
//   - kind.window 决定是否计入自适应窗口失败——**只有数据通路退化**（读中途失败 / 超时 /
//     EOF / 确认的内容不一致）才计数，源能力问题（401/403/525/HTML/DNS）绝不回退并发。
//
// 返回 true = 该源已被剔除且本片已重新排队（调用方必须立即 return，不再重试该源）。
func (run *chunkDownloadRun) handleSourceTaskFailure(task *chunkTask, src *chunkSource, err error, kind chunkSourceFailure) bool {
	// 已回退胜者单流后，唯一还活着的分片就是「胜者单流 / 追加的尾片」——它再失败就没有
	// 任何源能续上（已发字节不回退），只能按「commit 后失败」终止本流。
	run.mu.Lock()
	fallbackActive := run.fallbackActive
	survivor := task != nil && (task.fallbackTail || task == run.winnerTask)
	run.mu.Unlock()
	if fallbackActive && survivor {
		run.fail(err)
		return true
	}
	if kind.immediate {
		run.markSourceBad(src, kind, err)
		run.requeueTask(task)
		return true
	}
	if run.failSourceSoft(src, kind, err) {
		run.requeueTask(task)
		return true
	}
	// 未达阈值：记一次任务级失败（只有数据通路失败才计入窗口，供自适应回退一路），
	// 原源退避重试
	run.mu.Lock()
	if kind.window {
		run.windowFailures++
	}
	task.attempts++
	run.cond.Broadcast()
	run.mu.Unlock()
	return false
}

// guardErrorVerdict 把 feedGuardPrefix 的返回错误分类：
//   - sourceFault=false：与源无关（该片已被并发作废 / 本流已终止 / 客户端断开），调用方
//     只能 requeue 或退出，**绝不允许**剔除源——这正是实测暴露的 guard 误判（作废任务被
//     当成内容不一致，把内容完全正确的 kspeeder 源剔除）；
//   - sourceFault=true：确实是该源的问题（确认的内容不一致 / 对账前缀读取失败）。
func guardErrorVerdict(err error) (kind chunkSourceFailure, sourceFault bool) {
	switch {
	case err == nil:
		return chunkSourceFailure{}, false
	case errors.Is(err, errChunkGuardMismatch):
		return chunkFailureContent, true
	case errors.Is(err, errChunkAbandoned), errors.Is(err, errChunkAborted),
		errors.Is(err, errChunkPaused), errors.Is(err, errRateLimitCanceled),
		errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return chunkSourceFailure{}, false
	default:
		return chunkFailureRead, true
	}
}

// guardScopeError 对账前的范围检查（决定「能不能拿这段字节去比」）：
//   - 本流已终止 → errChunkAborted；
//   - 该片已被并发作废 → errChunkAbandoned；
//   - nil = 可以继续对账。
//
// 必须先检查再读、读完再检查一次：长读期间回退单流会把其余片全部作废，此时读到的字节
// 既不该拿来比、更不该据此判源坏。
func (run *chunkDownloadRun) guardScopeError(task *chunkTask) error {
	run.mu.Lock()
	defer run.mu.Unlock()
	if run.aborted {
		return errChunkAborted
	}
	if task == nil || task.abandoned {
		return errChunkAbandoned
	}
	return nil
}

// feedGuardPrefix 从该源流里读出「offset 起的这段 guard 字节」并与胜者同偏移字节逐字节比较：
// 一致才把这段字节写入分片缓冲；不一致返回 errChunkGuardMismatch（调用方判源坏、换源）。
// 读出的前缀若超过 guard 长度（探测首块较大），剩余部分保留在 stream.first 供 readTask 续读。
//
// 对齐前提（调用方保证）：本次 Range 请求的起点 = offset（fetchTask 里 offset = start +
// received），因此本函数读到的正是 [offset, offset+len(guard)) —— 与 taskGuardAt 按同一
// offset 取的胜者字节逐字节同源。received>0（换源续拉）同样成立，且**必须**按 offset 取
// guard：拿片起点 guard 去比片中部字节，错位 1 字节就会误判该源内容不一致。
func (run *chunkDownloadRun) feedGuardPrefix(task *chunkTask, stream *chunkStream, offset int64, guard []byte) error {
	need := len(guard)
	if need == 0 {
		return nil
	}
	if err := run.guardScopeError(task); err != nil {
		return err
	}
	prefix := make([]byte, 0, need)
	if len(stream.first) > 0 {
		take := need
		if len(stream.first) < take {
			take = len(stream.first)
		}
		prefix = append(prefix, stream.first[:take]...)
		stream.first = stream.first[take:]
		// 首块已在 readProbeFirst 计 netRecv+限速（唯一 socket 读点），这里只更新本层/
		// 窗口统计，绝不重复计进程 netRecv 或重复限速。
		run.noteRunRecvPrecounted(int64(take))
	}
	if len(prefix) < need && stream.body != nil {
		pr := &progressReader{r: stream.body, wd: stream.wd}
		for len(prefix) < need {
			readSize := need - len(prefix)
			if readSize > chunkReadBufSize {
				readSize = chunkReadBufSize
			}
			tmp := make([]byte, readSize)
			n, rerr := pr.Read(tmp)
			if n > 0 {
				prefix = append(prefix, tmp[:n]...)
				// guard 前缀 body 读取统一计量+限速；取消错误必须中止（不能继续读上游）
				if terr := run.noteRecv(int64(n)); terr != nil {
					if err := run.guardScopeError(task); err != nil {
						return err
					}
					return run.mapRunRecvErr(terr)
				}
			}
			if rerr != nil {
				if len(prefix) >= need {
					break
				}
				// 读取失败先分辨「是不是我们自己中止/作废」：那与源无关
				if err := run.guardScopeError(task); err != nil {
					return err
				}
				return fmt.Errorf("分片 [%d-%d] 偏移 %d 对账前缀读取失败（已收 %d/%d 字节）: %w",
					task.start, task.end, offset, len(prefix), need, rerr)
			}
		}
	}
	if len(prefix) < need {
		if err := run.guardScopeError(task); err != nil {
			return err
		}
		return fmt.Errorf("分片 [%d-%d] 偏移 %d 对账前缀不足（已收 %d/%d 字节）",
			task.start, task.end, offset, len(prefix), need)
	}
	// 比较之前再确认一次范围：读满 64KB 期间可能已经被并发作废
	if err := run.guardScopeError(task); err != nil {
		return err
	}
	if !guardMatchesBytes(guard, prefix) {
		return fmt.Errorf("%w: 分片 [%d-%d] 偏移 %d 起 %d 字节与胜者源不一致",
			errChunkGuardMismatch, task.start, task.end, offset, need)
	}
	if err := run.appendBlock(task, prefix); err != nil {
		// 写入缓冲被拒绝（本流已终止 / 该片已作废）：同属「与源无关」，绝不判源坏
		return err
	}
	return nil
}

// readTask 把一条分片上游流按顺序读进该片缓冲（背压上限 chunkBufferLimit），直到该片读完
// 或出错。返回 error = 本次尝试失败（已收字节保留在缓冲里，重试从 received 续拉）。
//
// 背压暂停期间会周期性重置该连接的 read-timeout 看门狗：这是「我们主动不收」而不是
// 「上游静默」，绝不能让看门狗把活着的连接砍掉（真断流会在下一次 Read 暴露）。
//
// 同时在这里跑**慢分片看门狗**（chunkslow.go）：按 2s 窗口统计本片从上游收到的字节数，
// 上游中途变慢时返回 errChunkSlowShard，由 fetchTask 关闭连接、按 start+received 换源续拉。
func (run *chunkDownloadRun) readTask(task *chunkTask, src *chunkSource, stream *chunkStream) error {
	// 探测阶段已读到的首块：先入缓冲（新发起的 Range 请求才有；胜者连接无）
	probeBytes := int64(len(stream.first))
	if len(stream.first) > 0 {
		// 首块已在 readProbeFirst 完成 netRecv 计量+限速（唯一 socket 读点），这里只更新
		// 本 run 层/窗口统计，绝不重复计进程 netRecv 或重复消费限速令牌。
		run.noteRunRecvPrecounted(probeBytes)
		if err := run.appendBlock(task, stream.first); err != nil {
			return err
		}
	}
	if stream.body == nil {
		return nil
	}
	pr := &progressReader{r: stream.body, wd: stream.wd}
	buf := make([]byte, chunkReadBufSize)
	// 慢分片看门狗状态：只统计**本次尝试**（重试/换源后重新开一个窗口）
	watch := newChunkSlowWatch(time.Now(), probeBytes)
	for {
		// 该片已作废（回退胜者单流后其余片全部作废）：立即收手，绝不再读
		if run.taskAbandoned(task) {
			return errChunkAbandoned
		}
		// B 级暂停：在块边界/读前收手（保留已收前缀，不在中途丢弃缓冲）
		if run.isPausedB() {
			return errChunkPaused
		}
		// 该片绑定的源已被预探测收敛剔除（实测太慢）：立即收手，把片从 received 交还队列，
		// 由快源接着拉——绝不在被判慢的源上继续读。
		if run.taskSourcePruned(task) {
			return errChunkSourcePruned
		}
		// 后片让路（见 errChunkYield）：游标片没人拉时不能死等缓冲空间
		if run.shouldYieldForCursor(task) {
			return errChunkYield
		}
		// 背压：缓冲满就暂停读该路（内存上界 = 路数×1MB）。
		// 等待时长必须从慢分片看门狗的窗口里剔除：这段是「我们主动不收」（游标被别的片
		// 钉住），不是「上游变慢」——不剔除会把健康的快源误判成慢源并剔除。
		if ok, waited := run.waitBufferSpace(task, stream); !ok {
			if run.taskAbandoned(task) {
				return errChunkAbandoned
			}
			if run.isAborted() {
				return errChunkAborted
			}
			if run.isPausedB() {
				return errChunkPaused
			}
			return errChunkYield
		} else if waited > 0 {
			watch.skip(waited)
		}
		received, length := run.taskProgress(task)
		if received >= length {
			return nil
		}
		// 读长度按「该片剩余字节」收窄：绝不多读越过片边界。胜者既有连接是顺序流，
		// 多读的字节属于下一片——丢弃会破坏「回退单流时把胜者终点延到对象末尾」的
		// 连续性（那部分字节已被上游送出、无法再要回来），所以必须按需读、不多读。
		readSize := int64(len(buf))
		if length-received < readSize {
			readSize = length - received
		}
		n, rerr := pr.Read(buf[:readSize])
		if n > 0 {
			// 多给字节（超出该片区间）= 上游声明不可信：直接判失败，绝不把越界字节拼进流
			if err := run.appendBlock(task, buf[:n]); err != nil {
				return err
			}
			// 唯一读点计量+限速：从上游 socket 实际读到的字节计 netRecv 并消费限速；
			// 取消（断开/暂停/限速等待取消）必须中止读循环并映射为对应语义。
			if terr := run.noteRecv(int64(n)); terr != nil {
				return run.mapRunRecvErr(terr)
			}
			watch.note(int64(n))
		}
		if rerr != nil {
			if run.isPausedB() {
				return errChunkPaused
			}
			// 任务被 reslice/回退单流作废（或本流终止）：并发关闭连接会让在途 Read 返回
			// context canceled/EOF，与源故障无关，按作废收场（绝不判源坏/计入窗口失败）。
			if run.taskAbandoned(task) {
				return errChunkAbandoned
			}
			if errors.Is(rerr, io.EOF) {
				if run.taskReceived(task) >= run.taskLength(task) {
					return nil
				}
				return fmt.Errorf("分片 [%d-%d] 上游提前 EOF（已收 %d/%d 字节）",
					run.taskStart(task), run.taskEnd(task), run.taskReceived(task), run.taskLength(task))
			}
			if run.isAborted() {
				return errChunkAborted
			}
			return fmt.Errorf("分片读取失败（偏移 %d）: %w", run.taskStart(task)+run.taskReceived(task), rerr)
		}
		// 慢分片看门狗（2s 窗口）：上游中途变慢 → 返回 errChunkSlowShard，fetchTask 关闭
		// 这条连接并把该片从 start+received 换源续拉（已收字节绝不重放）
		if slowErr := run.slowShardCheck(task, src, watch, time.Now()); slowErr != nil {
			return slowErr
		}
	}
}

// appendBlock 把一块字节追加进该片缓冲（加锁）并广播唤醒合并循环；收满即置 Done。
// 终止后拒绝追加（返回 errChunkAborted）。
func (run *chunkDownloadRun) appendBlock(task *chunkTask, p []byte) error {
	run.mu.Lock()
	if run.aborted || task.abandoned {
		run.mu.Unlock()
		return errChunkAbandoned
	}
	origLen := int64(len(p))
	appendedLen := int64(0)
	var err error
	if task.received+origLen > task.length() {
		err = fmt.Errorf("上游多给了字节：片 [%d-%d] 已收 %d 字节，本次又 %d 字节",
			task.start, task.end, task.received, origLen)
	} else {
		// reslice 重叠区去重：新网格任务可能已读到游标之后，而游标随后才从跨 R0 旧任务
		// 越过 R0；任何绝对偏移 < run.next 的到达字节都是已交付重复字节，必须在入缓冲
		// 前直接丢弃并推进 received（保持上游续拉偏移连续），否则缓冲为空时后续读到的
		// 仍是重复偏移，会从游标处写出错位内容。丢弃计入 droppedBytes（冗余）。
		if run.ab != nil {
			actualStart := task.start + task.received - int64(task.bufBytes)
			if actualStart < run.next {
				drop := run.next - actualStart
				if drop > origLen {
					drop = origLen
				}
				if drop > 0 {
					task.received += drop
					if run.ab != nil {
						run.ab.droppedBytes += drop
					}
					p = p[drop:]
				}
			}
		}
		if len(p) > 0 {
			err = task.appendLocked(p)
		}
		appendedLen = int64(len(p))
	}
	progressedChanged := false
	gateJustOpened := false
	notifyAStats := false
	if err == nil {
		// 源级真实接收统计：源池收敛时用于实测胜者吞吐（零额外探测流量），慢备源与
		// 快胜者按同一口径比较（不再只看非胜者彼此 fastest）。
		now := time.Now()
		if task.source != nil {
			task.source.recvBytes += origLen
			if task.source.recvStart.IsZero() {
				task.source.recvStart = now
			}
			task.source.recvEnd = now
		}
		// 全局聚合速率的采样源（慢分片看门狗）：这里累加的是「真的从上游收到的字节」，
		// 与「写给客户端的字节」（自适应窗口口径）是两个维度，不能混用。
		run.recvTotal += origLen
		if run.ab != nil && task.shardIndex >= 0 && task.shardIndex < len(run.ab.shards) {
			sh := run.ab.shards[task.shardIndex]
			if sh != nil && appendedLen > 0 {
				sh.received += appendedLen
				// 面板观测：首字节时刻 / 主源与最终源 / 收满时刻（panel_chunk.go 快照的
				// 速率分母与「主源(轨迹)」出处；全部真实事件时刻，无模拟值）。
				if sh.firstRecvAt.IsZero() {
					sh.firstRecvAt = now
				}
				if task.source != nil {
					h := hostOf(task.source.cand.url)
					if sh.mainHost == "" {
						sh.mainHost = h
					}
					sh.curHost = h
				}
				if sh.doneAt.IsZero() && sh.length() > 0 && sh.received >= sh.length() {
					sh.doneAt = now
				}
				if !sh.progressed {
					sh.progressed = true
					progressedChanged = true
				}
				if task.shardIndex == 0 && run.ab.firstGateActive && !run.ab.firstGateOpen {
					wasOpen := run.ab.firstGateOpen
					if run.ab.firstGateBytes <= 0 || sh.received >= run.ab.firstGateBytes {
						run.openFirstGateLocked(time.Now(), "threshold")
					}
					if !wasOpen && run.ab.firstGateOpen {
						gateJustOpened = true
					}
				}
			}
		}
		if task.received >= task.length() && (!(run.wsMode && run.wsVerify) || task.fallbackStream) {
			// work-stealing 开启后台校验时：读满只代表「下载完成」，必须等后台校验通过
			// 置 verified 后才由 finishTask/handleWSVerifyResult 标记 Done。
			task.state = chunkTaskDone
		}
		if run.ws != nil && task.wsWorker > 0 {
			run.ws.noteProgress(task.wsWorker, origLen)
		}
		notifyAStats = progressedChanged && run.ab != nil && run.ab.level == levelA
	}
	run.mu.Unlock()
	if notifyAStats {
		// 首次出现进度的分片数变化 → 更新 B 门禁统计（锁外调用 levelManager）
		run.notifyALevelStats()
	}
	if gateJustOpened {
		go run.ensureLanes()
	}
	run.broadcast()
	return err
}

// waitBufferSpace 背压等待：该片缓冲达到 chunkBufferLimit 时阻塞，直到合并循环消费释放
// 空间或本流被终止。暂停期间按 chunkWatchdogTouch 节拍重置看门狗（见 readTask 注释）。
//
// 返回值 (false, waited) = 本流已终止/需要让路，调用方必须立即收手；waited 为本次在背压上
// 花掉的时长——readTask 会把它从慢分片看门狗的窗口里剔除（「我们主动不收」不等于「上游慢」）。
func (run *chunkDownloadRun) waitBufferSpace(task *chunkTask, stream *chunkStream) (bool, time.Duration) {
	begin := time.Now()
	run.mu.Lock()
	defer run.mu.Unlock()
	lastTouch := time.Now()
	// 背压上限：默认 chunkBufferLimit（1MB）；work-stealing 开启后台校验时，整块必须收满
	// 才能校验（校验前合并游标不能消费），因此块大于 1MB 时上限放宽到该块长度。
	// 内存上界由本 run 的全局缓冲槽上限（默认 maxLanes+2、封顶 64，游标块保留槽位）兜底：
	// 完成/校验中/待交付块都占槽，慢游标时不会把整个对象驻留内存（与对象体积无关）。
	limit := int64(chunkBufferLimit)
	if run.wsMode && !task.fallbackStream {
		if l := task.length(); l > limit {
			limit = l
		}
	}
	for !run.aborted && !task.abandoned && !run.abIsPausedLocked() && !run.taskSourcePrunedLocked(task) &&
		task.bufBytes >= int(limit) && task.received < task.length() {
		// 缓冲满且游标所在的片没人拉：立刻让路（否则后片占着 lane 与前片缓冲互相等死）
		if task.start > run.next && run.cursorNeedsLaneLocked() {
			return false, time.Since(begin)
		}
		run.cond.Wait()
		if time.Since(lastTouch) >= chunkWatchdogTouch {
			if stream.wd != nil {
				stream.wd.reset()
			}
			lastTouch = time.Now()
		}
	}
	return !run.aborted, time.Since(begin)
}

// markTaskDone 把该片标记为「已读完」（只有 received 已覆盖整片才成立）。
// 返回 false = 尚未拉满（调用方按失败处理，绝不能让游标等着一个永远不会到的终点）。
func (run *chunkDownloadRun) markTaskDone(task *chunkTask) bool {
	run.mu.Lock()
	done := task.received >= task.length()
	if done {
		task.state = chunkTaskDone
	}
	run.cond.Broadcast()
	run.mu.Unlock()
	return done
}

// taskSnapshot 读取该片的 [start,end] 与已收字节数（加锁：回退单流时 end 会被延长）。
func (run *chunkDownloadRun) taskSnapshot(task *chunkTask) (start, end, received int64) {
	run.mu.Lock()
	defer run.mu.Unlock()
	return task.start, task.end, task.received
}

// taskProgress 一次取该片的「已收字节数 / 该片长度」（同一把锁，避免两次取数之间片终点
// 被回退单流延长导致判断错位）。
func (run *chunkDownloadRun) taskProgress(task *chunkTask) (received, length int64) {
	run.mu.Lock()
	defer run.mu.Unlock()
	return task.received, task.length()
}

// taskReceived 该片已从上游读入缓冲的字节数。
func (run *chunkDownloadRun) taskReceived(task *chunkTask) int64 {
	run.mu.Lock()
	defer run.mu.Unlock()
	return task.received
}

// taskLength 该片的字节数。
func (run *chunkDownloadRun) taskLength(task *chunkTask) int64 {
	run.mu.Lock()
	defer run.mu.Unlock()
	return task.length()
}

// taskStart / taskEnd 该片的起止偏移（日志与错误信息用）。
func (run *chunkDownloadRun) taskStart(task *chunkTask) int64 {
	run.mu.Lock()
	defer run.mu.Unlock()
	return task.start
}

func (run *chunkDownloadRun) taskEnd(task *chunkTask) int64 {
	run.mu.Lock()
	defer run.mu.Unlock()
	return task.end
}

// detachTaskRes 把该片上的连接引用摘掉（避免 abortAll 重复关闭同一连接；Close 本身幂等，
// 这里只是让状态更干净）。
func (run *chunkDownloadRun) detachTaskRes(task *chunkTask, res *probeResult) {
	run.mu.Lock()
	if task.res == res {
		task.res = nil
	}
	run.mu.Unlock()
}

// taskAbandoned 该片是否已作废（回退胜者单流后其余片全部作废）。
func (run *chunkDownloadRun) taskAbandoned(task *chunkTask) bool {
	run.mu.Lock()
	defer run.mu.Unlock()
	return task == nil || task.abandoned || run.aborted
}

// isAborted 本流是否已终止（客户端断开 / 失败 / 放弃）。
func (run *chunkDownloadRun) isAborted() bool {
	run.mu.Lock()
	defer run.mu.Unlock()
	return run.aborted || run.fatalErr != nil
}

// //////////////////  失败处理  ///////////////////////////////////////////////////////////////

// backoff 分片重试退避（线性递增，封顶 chunkRetryBackoffMax）：等待期间仍响应终止
// （客户端断开 / 失败不会等满退避才收手）。返回 false = 已终止。
func (run *chunkDownloadRun) backoff(attempt int) bool {
	d := chunkRetryBackoffBase * time.Duration(attempt+1)
	if d > chunkRetryBackoffMax {
		d = chunkRetryBackoffMax
	}
	if d <= 0 {
		return !run.isAborted()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-timer.C:
			return !run.isAborted()
		case <-tick.C:
			if run.isAborted() {
				return false
			}
		}
	}
}

// //////////////////  Range 被忽略的回退  //////////////////////////////////////////////////////

// handleRangeIgnored 某分片源收到 200（上游忽略 Range）时调用（多源分片语义）：
//   - 只把**该源**标记为不支持 Range，并把本片重新排队给其它源——绝不因一个源坏整体回退；
//   - 可用源全部被剔除后由 markSourceBad 置 needFallback，合并循环再回退胜者单流；
//   - 已回退胜者单流后追加的单流尾片仍拿 200，说明上游彻底不支持 Range，只能终止本流
//     （已发字节不回退、不重放，半截由上层保留）。
func (run *chunkDownloadRun) handleRangeIgnored(task *chunkTask, src *chunkSource, cause error) {
	run.mu.Lock()
	fallback := run.fallbackActive
	tail := task.fallbackTail
	start := task.start
	firstIgnored := !run.rangeIgnored
	if firstIgnored {
		run.rangeIgnored = true
		run.rangeIgnoredBy = task.index
	}
	run.mu.Unlock()
	if fallback {
		// 普通分片此时都已作废（它们的 200 只是并发在途的迟到响应），只有尾片仍 200 才是
		// 「上游彻底不支持 Range」的证据。
		if tail {
			run.fail(fmt.Errorf("上游忽略 Range（回退胜者单流后仍返回 200），无法在偏移 %d 处继续", start))
		}
		return
	}
	candURL := run.cand.url
	if src != nil {
		candURL = src.cand.url
	}
	if firstIgnored {
		run.s.log.Info("分片请求未按 Range 返回（上游忽略 Range），只剔除该源并改由其它源续拉",
			run.labels.attrs(run.logSource, "rule", run.eff.Rule,
				"candidate", truncate(candURL, 300),
				"index", task.index, "range_start", task.start, "range_end", task.end,
				"total", run.total, "reason", chunkSourceReasonRangeUnsupported)...)
	}
	run.markSourceBad(src, chunkFailureRangeUnsupported, cause)
	run.requeueTask(task)
}

// activateFallback 放弃分片模式、回退「胜者单流」把剩余字节续完：
//   - 胜者既有连接仍活体（0 号片正在读）→ 把它的终点直接延到对象末尾（planEnd），
//     后续完全由这一条顺序流交付：零新连接、零重放、已发字节不回退；
//   - 胜者连接已不在 → 追加一条「单流尾片」[游标, planEnd]，用胜者候选 URL 发一条 Range
//     请求接着读（这就是「回退到胜者单流继续」）；
//   - 其余分片一律作废（关连接、标记 abandoned，绝不再被游标选中）。
//
// 幂等：已回退时直接返回。reason 为回退原因枚举（range_ignored / no_usable_source）。
func (run *chunkDownloadRun) activateFallback(reason string) {
	run.mu.Lock()
	if run.fallbackActive {
		run.mu.Unlock()
		return
	}
	run.fallbackActive = true
	run.needFallback = false
	run.tailRaceStopped = true
	// 回退单流的专用源：即使源池已被全部剔除，胜者单流/追加尾片仍要有 lane 去拉。
	run.fallbackSrc = &chunkSource{cand: run.cand, isWinner: true}
	winner := run.winnerTask
	winnerAlive := winner != nil && !winner.abandoned && winner.res != nil
	var closes []*probeResult
	var raceCancels []func()
	for k, cancel := range run.tailRaceCancels {
		if cancel != nil {
			raceCancels = append(raceCancels, cancel)
		}
		delete(run.tailRaceCancels, k)
	}
	for _, t := range run.tasks {
		if t == winner && winnerAlive {
			continue
		}
		t.abandoned = true
		t.owned = false
		t.tailRacing = false
		t.verifying = false
		// 作废任务释放全局缓冲槽并清空缓冲（防止慢游标/回退后整块驻留内存）
		run.releaseWSBufferSlotLocked(t)
		t.buf = nil
		t.bufBytes = 0
		if t.state == chunkTaskPending || t.state == chunkTaskRunning || t.state == chunkTaskVerifying {
			t.state = chunkTaskFailed
			if t.err == nil {
				t.err = errChunkAbandoned
			}
		}
		if t.res != nil {
			closes = append(closes, t.res)
			t.res = nil
		}
	}
	cursor := run.next
	if winnerAlive {
		// 胜者的 body 是顺序流（200 从对象起点 / 206 从胜者起点）：把片终点延到对象末尾，
		// 它读一块、合并循环写一块，语义与单源读循环完全一致
		winner.end = run.planEnd
		winner.state = chunkTaskRunning
		winner.fallbackStream = true
	} else {
		tail := &chunkTask{index: len(run.tasks), start: cursor, end: run.planEnd, state: chunkTaskPending, fallbackTail: true, fallbackStream: true}
		run.tasks = append(run.tasks, tail)
		if run.assign < tail.index {
			run.assign = tail.index
		}
	}
	run.cond.Broadcast()
	run.mu.Unlock()
	// 回退后不再需要后台块校验：立即通知校验线程池停止并取消尾部竞速上下文。
	run.signalStopWSVerifyPool()
	for _, cancel := range raceCancels {
		cancel()
	}
	for _, res := range closes {
		res.Close() // 作废片的上游连接立即关闭，绝不再读
	}
	run.s.log.Info("分片模式已回退胜者单流（已发字节不回退、不重复）",
		run.labels.attrs(run.logSource, "rule", run.eff.Rule,
			"candidate", truncate(run.cand.url, 300),
			"offset", cursor, "total", run.total,
			"winner_stream", winnerAlive, "reason", reason)...)
	run.ensureLanes()
}
