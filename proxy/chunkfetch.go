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
	// chunkReasonNoWinnerCandidate 没有胜出候选 URL（防御分支）。
	chunkReasonNoWinnerCandidate = "no_winner_candidate"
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
	// 胜者必须是「从对象起点开始的完整 200 流」：分片计划从 winnerStart 铺到末尾，
	// 若胜者是 206（客户端 Range 语义）则分片会越过请求区间，语义不成立
	if res == nil || res.status != http.StatusOK || winnerStart != 0 {
		return chunkedGate{reason: chunkReasonNoWinnerCandidate, total: knownTotal}
	}
	if !responseRangeCapable(res.status, res.header) {
		return chunkedGate{reason: blobAddReasonNoRange, total: knownTotal}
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
	return chunkedGate{enabled: true, total: knownTotal}
}

// //////////////////  自适应并发控制器（纯逻辑，可单测）  //////////////////////////////////////

// chunkAdaptiveDecision 一次窗口结算的决策结果（供日志与调用方应用）。
type chunkAdaptiveDecision struct {
	// reason 决策原因枚举（window_baseline / add_lane / gain_ok / gain_below_threshold /
	// gain_frozen / failure_backoff / cooldown / frozen / lanes_at_max）。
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
	// cooldown 剩余冷却窗口数（回退后不计加路）。
	cooldown int
	// frozen 是否已冻结加路（本次下载不再加路）。
	frozen bool
	// windows 已结算窗口数（日志/调试用）。
	windows int
}

// newChunkAdaptive 创建自适应控制器：lanes 为初始路数，maxLanes 为上限（均已钳制到 [2,8]）。
func newChunkAdaptive(lanes, maxLanes int, window time.Duration) *chunkAdaptive {
	if lanes < chunkAdaptiveMinLanes {
		lanes = chunkAdaptiveMinLanes
	}
	if maxLanes < lanes {
		maxLanes = lanes
	}
	return &chunkAdaptive{window: window, minLanes: chunkAdaptiveMinLanes, maxLanes: maxLanes, lanes: lanes}
}

// observe 结算一个窗口并返回决策（调用方随后把 `lanes` 应用到实际 lane 数量）。
//
// bytes 为本窗口按序写给客户端的字节数，elapsed 为窗口时长，failures 为本窗口内的分片
// 尝试失败次数（含可重试失败——失败本身就是要回退一路的信号）。
func (a *chunkAdaptive) observe(bytes int64, elapsed time.Duration, failures int) chunkAdaptiveDecision {
	dec := chunkAdaptiveDecision{}
	if elapsed <= 0 || a.window <= 0 {
		dec.reason = "window_baseline"
		return dec
	}
	bps := float64(bytes) / elapsed.Seconds()
	a.windows++
	switch {
	case failures > 0:
		// 出现失败/TLS 错误：回退一路（有下限），并进入冷却（迟滞：减完别马上又加）
		a.addPending = false
		a.noGainStreak = 0
		a.cooldown = chunkAdaptiveCooldownWindows
		if a.lanes > a.minLanes {
			a.lanes--
			dec.reason = "failure_backoff"
		} else {
			dec.reason = "failure_backoff_floor"
		}
	case a.addPending:
		// 上一窗口刚加过一路：本窗口就是「加路增益」的消费窗口
		a.addPending = false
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
		a.cooldown--
		dec.reason = "cooldown"
	case a.frozen:
		dec.reason = "frozen"
	case a.prevBps <= 0:
		// 第一个窗口：只有基线，没有可比较的增益
		dec.reason = "window_baseline"
	case a.lanes >= a.maxLanes:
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
//     复用 startUpstream 的请求头白名单、候选级代理/TLS、docker token dance 与
//     read/http-timeout 看门狗——禁止第二套回源逻辑。
//
// 返回的 chunkStream 已把 body/wd/first 快照好：登记连接之后 probeResult.Close 可能并发
// 发生，快照之后本流程绝不再读 res.body（防数据竞争，与 slowdownload.go 同一做法）。
func (run *chunkDownloadRun) openTaskStream(task *chunkTask, offset int64, allowWinner bool) (*chunkStream, bool, error) {
	if allowWinner {
		if st := run.takeWinnerStream(task); st != nil {
			return st, true, nil
		}
	}
	rangeHeader := fmt.Sprintf("bytes=%d-%d", offset, task.end)
	// 与客户端断开解耦（WithoutCancel）：客户端断开由合并循环的 abortAll 统一终止上游，
	// 与多源续传同一语义（绝不在断开后继续读上游填缓存）
	res, err := run.s.startUpstream(context.WithoutCancel(run.r.Context()), run.r, run.cand, run.eff, rangeHeader, nil, nil)
	if err != nil {
		return nil, false, err
	}
	run.mu.Lock()
	if run.aborted {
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

// lane 一个分片工作协程：拉完分配的片后，按「期望路数」决定继续领下一片还是退出。
//
// 片是顺序分配的（assign 单调递增），因此自适应加路 = 多一个协程领后面的片；回退一路 =
// 某个协程拉完当前片后不再领新片（不在片中途硬砍，避免丢弃已收字节与浪费连接）。
// 绝不出现「计划里还有字节但没人拉」：合并循环发现游标所在片是 pending 时会补一路。
func (run *chunkDownloadRun) lane(task *chunkTask, useWinner bool) {
	for {
		run.fetchTask(task, useWinner)
		useWinner = false
		run.mu.Lock()
		if run.aborted || run.completedLocked() {
			run.mu.Unlock()
			return
		}
		// 已被要求减少路数（active > desired）：本协程退出，让多余并发收敛
		if run.active > run.desired || run.assign >= len(run.tasks) {
			run.mu.Unlock()
			return
		}
		idx := run.assign
		run.assign++
		task = run.tasks[idx]
		task.state = chunkTaskRunning
		run.mu.Unlock()
	}
}

// fetchTask 把一片分片从「start+received」拉到 end（失败按上限重试、退避、终态失败）。
//
// 每次尝试都从当前 received 续拉：已收字节绝不重放（不回退、不重复），即使上一次尝试在
// 中途失败——缓冲区里的字节仍然是该片区间内的正确字节，合并游标会照常消费它们。
func (run *chunkDownloadRun) fetchTask(task *chunkTask, useWinner bool) {
	for attempt := 0; ; attempt++ {
		if run.isAborted() {
			return
		}
		start, end, received := run.taskSnapshot(task)
		offset := start + received
		if offset > end {
			run.markTaskDone(task)
			return
		}
		stream, usedWinner, err := run.openTaskStream(task, offset, useWinner)
		if err != nil {
			if errors.Is(err, errChunkAborted) {
				return
			}
			if run.noteAttemptFailure(task, err) {
				return
			}
			if !run.backoff(attempt) {
				return
			}
			useWinner = false
			continue
		}
		useWinner = false
		// 区间完整性校验：必须 206，且 Content-Range 起点/终点/总长与请求完全一致。
		// 胜者既有连接是**不带 Range 的完整 200 流**（已由探测管线/commit 校验过），
		// 不适用分片响应校验——绝不能把它的 200 误判成「上游忽略 Range」而白白回退。
		if !usedWinner {
			if verr := validateChunkRange(stream.res.status, stream.res.header, offset, end, run.total); verr != nil {
				status := stream.res.status
				run.detachTaskRes(task, stream.res)
				stream.res.Close()
				if status == http.StatusOK {
					// 上游忽略 Range：立即放弃分片模式（不重试、不等待），回退胜者单流
					run.signalRangeIgnored(task)
					return
				}
				if run.noteAttemptFailure(task, verr) {
					return
				}
				if !run.backoff(attempt) {
					return
				}
				continue
			}
		}
		if !usedWinner && stream.eof && len(stream.first) == 0 {
			// 探测阶段就把响应体读完了：要么恰好拉满，要么上游提前 EOF
			run.detachTaskRes(task, stream.res)
			stream.res.Close()
			if run.taskReceived(task) >= run.taskLength(task) {
				run.markTaskDone(task)
				return
			}
			if run.noteAttemptFailure(task, fmt.Errorf("分片 [%d-%d] 响应体提前结束（已收 %d/%d 字节）",
				start, end, run.taskReceived(task), run.taskLength(task))) {
				return
			}
			if !run.backoff(attempt) {
				return
			}
			continue
		}
		readErr := run.readTask(task, stream)
		run.detachTaskRes(task, stream.res)
		stream.res.Close()
		if readErr == nil {
			if run.markTaskDone(task) {
				return
			}
			readErr = fmt.Errorf("分片 [%d-%d] 读取结束但未拉满（已收 %d/%d 字节）",
				run.taskStart(task), run.taskEnd(task), run.taskReceived(task), run.taskLength(task))
		}
		if errors.Is(readErr, errChunkAborted) {
			return
		}
		if run.noteAttemptFailure(task, readErr) {
			return
		}
		if !run.backoff(attempt) {
			return
		}
	}
}

// readTask 把一条分片上游流按顺序读进该片缓冲（背压上限 chunkBufferLimit），直到该片读完
// 或出错。返回 error = 本次尝试失败（已收字节保留在缓冲里，重试从 received 续拉）。
//
// 背压暂停期间会周期性重置该连接的 read-timeout 看门狗：这是「我们主动不收」而不是
// 「上游静默」，绝不能让看门狗把活着的连接砍掉（真断流会在下一次 Read 暴露）。
func (run *chunkDownloadRun) readTask(task *chunkTask, stream *chunkStream) error {
	// 探测阶段已读到的首块：先入缓冲（新发起的 Range 请求才有；胜者连接无）
	if len(stream.first) > 0 {
		if err := run.appendBlock(task, stream.first); err != nil {
			return err
		}
	}
	if stream.body == nil {
		return nil
	}
	pr := &progressReader{r: stream.body, wd: stream.wd}
	buf := make([]byte, chunkReadBufSize)
	for {
		// 背压：缓冲满就暂停读该路（内存上界 = 路数×1MB）
		if !run.waitBufferSpace(task, stream) {
			return errChunkAborted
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
		}
		if rerr != nil {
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
	}
}

// appendBlock 把一块字节追加进该片缓冲（加锁）并广播唤醒合并循环；收满即置 Done。
// 终止后拒绝追加（返回 errChunkAborted）。
func (run *chunkDownloadRun) appendBlock(task *chunkTask, p []byte) error {
	run.mu.Lock()
	if run.aborted {
		run.mu.Unlock()
		return errChunkAborted
	}
	err := task.appendLocked(p)
	if err == nil && task.received >= task.length() {
		task.state = chunkTaskDone
	}
	run.mu.Unlock()
	run.broadcast()
	return err
}

// waitBufferSpace 背压等待：该片缓冲达到 chunkBufferLimit 时阻塞，直到合并循环消费释放
// 空间或本流被终止。暂停期间按 chunkWatchdogTouch 节拍重置看门狗（见 readTask 注释）。
// 返回值 false = 本流已终止，调用方必须立即收手。
func (run *chunkDownloadRun) waitBufferSpace(task *chunkTask, stream *chunkStream) bool {
	run.mu.Lock()
	defer run.mu.Unlock()
	lastTouch := time.Now()
	for !run.aborted && task.bufBytes >= chunkBufferLimit {
		run.cond.Wait()
		if time.Since(lastTouch) >= chunkWatchdogTouch {
			if stream.wd != nil {
				stream.wd.reset()
			}
			lastTouch = time.Now()
		}
	}
	return !run.aborted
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

// isAborted 本流是否已终止（客户端断开 / 失败 / 放弃）。
func (run *chunkDownloadRun) isAborted() bool {
	run.mu.Lock()
	defer run.mu.Unlock()
	return run.aborted || run.fatalErr != nil
}

// //////////////////  失败处理  ///////////////////////////////////////////////////////////////

// noteAttemptFailure 记录一次分片尝试失败：
//   - 窗口失败计数 +1（自适应下一窗口回退一路，见 chunkAdaptive）；
//   - 该片尝试次数 +1，达到 chunkMaxAttempts 时标记终态失败并置 fatalErr（构成空洞，
//     无法安全补完，按「commit 后失败」语义终止本流）。
//
// 返回 true = 已终态失败（调用方必须立即 return）。
func (run *chunkDownloadRun) noteAttemptFailure(task *chunkTask, err error) bool {
	run.mu.Lock()
	run.windowFailures++
	task.attempts++
	fatal := task.attempts >= chunkMaxAttempts
	if fatal {
		task.state = chunkTaskFailed
		task.err = err
		if run.fatalErr == nil {
			run.fatalErr = fmt.Errorf("分片 [%d-%d] 重试 %d 次仍失败: %w", task.start, task.end, task.attempts, err)
		}
	}
	attempts := task.attempts
	fatalErr := run.fatalErr
	run.cond.Broadcast()
	run.mu.Unlock()
	if fatal {
		run.s.log.Error("真分片下载分片重试耗尽，终止本流（已发字节不回退，半截保留交给上层）",
			run.labels.attrs(run.logSource, "rule", run.eff.Rule,
				"candidate", truncate(run.cand.url, 300), "index", task.index,
				"range_start", task.start, "range_end", task.end,
				"attempts", attempts, "err", err)...)
		if fatalErr != nil {
			run.fail(fatalErr)
		} else {
			run.fail(err)
		}
		return true
	}
	run.s.log.Debug("真分片下载分片尝试失败，按退避重试",
		run.labels.attrs(run.logSource, "rule", run.eff.Rule,
			"candidate", truncate(run.cand.url, 300), "index", task.index,
			"attempts", attempts, "err", err)...)
	return false
}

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

// signalRangeIgnored 某片收到 200（上游忽略 Range）时调用：置标记唤醒合并循环，立即放弃
// 分片模式。若已经回退过（fallbackActive）仍被忽略，说明该上游彻底不支持 Range，只能
// 终止本流（已发字节不回退、不重放，半截由上层保留）。
func (run *chunkDownloadRun) signalRangeIgnored(task *chunkTask) {
	run.mu.Lock()
	if run.fallbackActive {
		// 已回退：普通分片此时都已被作废（它们的 200 不再有意义，只是并发在途的迟到响应），
		// 只有「回退后追加的单流尾片」仍拿 200 才证明上游彻底不支持 Range——那种情况下
		// 无法在指定偏移处继续，只能终止（已发字节不回退、不重放）。
		tail := task.fallbackTail
		start := task.start
		run.mu.Unlock()
		if tail {
			run.fail(fmt.Errorf("上游忽略 Range（回退胜者单流后仍返回 200），无法在偏移 %d 处继续", start))
		}
		return
	}
	first := !run.rangeIgnored
	if first {
		run.rangeIgnored = true
		run.rangeIgnoredBy = task.index
	}
	run.mu.Unlock()
	if first {
		run.s.log.Info("分片请求未按 Range 返回（上游忽略 Range），放弃分片模式并回退胜者单流",
			run.labels.attrs(run.logSource, "rule", run.eff.Rule,
				"candidate", truncate(run.cand.url, 300),
				"index", task.index, "range_start", task.start, "range_end", task.end,
				"total", run.total, "reason", "range_ignored")...)
	}
	run.broadcast()
}

// activateFallback 放弃分片模式、回退「胜者单流」把剩余字节续完：
//   - 胜者既有连接仍活体（0 号片正在读）→ 把它的终点直接延到对象末尾（planEnd），
//     后续完全由这一条顺序流交付：零新连接、零重放、已发字节不回退；
//   - 胜者连接已不在 → 追加一条「单流尾片」[游标, planEnd]，用胜者候选 URL 发一条 Range
//     请求接着读（这就是「回退到胜者单流继续」）；
//   - 其余分片一律作废（关连接、标记 abandoned，绝不再被游标选中）。
//
// 幂等：已回退时直接返回。
func (run *chunkDownloadRun) activateFallback() {
	run.mu.Lock()
	if run.fallbackActive {
		run.mu.Unlock()
		return
	}
	run.fallbackActive = true
	winner := run.winnerTask
	winnerAlive := winner != nil && !winner.abandoned && winner.res != nil
	var closes []*probeResult
	for _, t := range run.tasks {
		if t == winner && winnerAlive {
			continue
		}
		t.abandoned = true
		if t.state == chunkTaskPending || t.state == chunkTaskRunning {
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
	} else {
		tail := &chunkTask{index: len(run.tasks), start: cursor, end: run.planEnd, state: chunkTaskPending, fallbackTail: true}
		run.tasks = append(run.tasks, tail)
		if run.assign < tail.index {
			run.assign = tail.index
		}
	}
	run.cond.Broadcast()
	run.mu.Unlock()
	for _, res := range closes {
		res.Close() // 作废片的上游连接立即关闭，绝不再读
	}
	run.s.log.Info("分片模式已回退胜者单流（已发字节不回退、不重复）",
		run.labels.attrs(run.logSource, "rule", run.eff.Rule,
			"candidate", truncate(run.cand.url, 300),
			"offset", cursor, "total", run.total,
			"winner_stream", winnerAlive, "reason", "range_ignored")...)
	run.ensureLanes()
}
