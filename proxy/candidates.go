// candidates.go —— url-redirect 候选探测提速管线（流式 GET 与 HEAD 共用）：
//   - probe-timeout：单次候选尝试从发出请求到「响应头可用（含 token dance 的第二次
//     响应）且判据可判定」的探测预算，到期硬失败快切下一候选（见 probe.go）；
//   - 硬失败快切：上游 403 / token dance 后仍 401 / 探测预算耗尽，跳过
//     url-redirect-item-error-retry 原地重试直接切下一候选（原地重试无意义却各烧数秒）；
//   - 阶梯并发竞速（hedge）：候选按 round-robin 顺序起步，首个候选立即发出，之后每隔
//     url-redirect-hedge-delay 放行下一个候选并发探测（前一个不取消）；某候选先失败时
//     立即放行下一候选（不等间隔）；第一个通过成功判据的候选胜出，其余全部取消
//    （context 取消，连接及时释放）。hedge-delay=0 纯串行禁用竞速；
//   - 连续性保证：胜出结果返回前绝不向客户端写出任何字节，所有候选切换/重试/竞速
//     都发生在 commit 之前（commit 由流式调用方在拿到胜出结果后执行）；
//   - url-redirect-all-error-retry 整轮重试语义保持（同一 start 下标）；整轮全败的
//     判定不变：一轮 = 所有候选（含各自 item 重试）都出结果且无胜出；
//   - 扫描总预算：从首个候选发出到全部候选出结果的整体上限（candidateScanBudget），
//     到期取消全部在途尝试并按失败返回，调用方尽早 502（docker 客户端会自行重试该层）；
//     docker blob 目标用放大的预算（candidateScanBudgetFor：60s 起，按候选数×hedge 与
//     探测预算动态放大），保证 blob 的 30s 探测预算不被总预算腰斩，manifest 等小目标
//     维持 20s 快速失败节奏；
//   - 上游明确 4xx 载荷（见 upstream_status.go）：候选判据不过且状态码为 4xx（401 除外）
//     时把「状态码+响应头+body（探测量级）」装进该候选失败错误；全部候选失败后随最终
//     错误上浮，由客户端出口透传给 docker（网络/超时类失败与扫描预算耗尽不带载荷，仍 502）。
//   - 面板轮询留痕（LOG_TYPE=line|json，见 log_panel.go）：每个候选的每次尝试都在面板
//     「轮询」段留一条且必须带 reason——成功=选中；失败=超时 / EOF / 状态码未过
//     success-check / hard_fail=…；已取消=其他候选胜出（#N host）/ 扫描总预算 Ns 到期 /
//     客户端断开或请求结束；未轮到的候选补一条「未放行」。旧版把它们合并成一句无法分辨
//     的 Debug（「其他候选胜出或扫描预算到期」），面板上只剩「已取消」三个字。

package proxy

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"proxy-cache/config"
	"proxy-cache/logging"
)

// candidateScanBudget 候选扫描总预算（非 blob 目标）：selectCandidate 从首个候选发出到
// 全部候选出结果的整体上限，到期取消全部在途尝试并按失败返回（调用方 502，docker 自行
// 重试该层）。取值依据：docker 客户端等响应头约 30s 就超时断开，留出 commit 与首块写出
// 的余量后取 20s。默认参数（probe 5s / hedge 2s / item 0 / round 0，5 候选）下单轮最坏 ≈
// (5-1)*2s + 5s = 13s，不会被它触发；只有 item/round 重试叠加的极坏情况（理论串行
// 36s+）才会触顶提前失败。
// docker blob 目标不用本值（见 candidateScanBudgetFor / candidateScanBudgetBlob）：
// blob 的探测预算缺省是 30s，20s 总预算会先把扫描掐死，等于 blob 探测预算白加。
const candidateScanBudget = 20 * time.Second

// candidateScanBudgetBlob docker blob 目标的候选扫描总预算下限：60s。
// 为什么不沿用 20s：blob 的候选探测预算缺省是 30s（config.DefaultBlobURLRedirectProbeTimeout），
// 而 20s 的总预算会在探测预算用完之前就把整轮扫描掐死——现场日志正是「1ms.run 已经拿到
// 206（token dance 花 2.9s），随后仍在 probe-timeout 处被判硬失败」+「候选扫描总预算
// 耗尽 budget=20s → 502」，配了 url-redirect-all-error-retry: 1 也因预算耗尽形同虚设。
// 单轮最坏 ≈ (候选数-1)×hedge 放行间隔 + 单个候选探测预算（默认 7 候选 × 2s + 30s = 42s），
// 再留整轮重试与收尾余量，故取 60s 下限；候选更多 / 候选级探测预算更大时按
// blobCandidateScanBudget 动态放大。
//
// 与「commit 早于 docker 约 30s 响应头超时」的关系（别误读）：扫描总预算只是**放弃阈值**，
// 不参与 commit 时机——hedge 竞速下「首个通过判据的候选」立即胜出并 commit，commit 时刻
// 与预算大小无关；放大预算只影响「全都慢时多久放弃」，绝不会把已经就绪的候选拖在预算里。
const candidateScanBudgetBlob = 60 * time.Second

// blobScanSlack blob 扫描总预算里给「整轮重试 + 收尾」留的余量：单轮最坏之外再给 20s，
// 让 url-redirect-all-error-retry 在预算内还有机会真正跑一轮（现场配了 1 轮却因 20s
// 总预算耗尽而形同虚设），同时不至于让失败收场拖得过久。
const blobScanSlack = 20 * time.Second

// candidateScanBudgetFor 返回本次候选扫描的总预算（见 selectCandidate 的 scanTimer）：
//   - 非 blob 目标：沿用 candidateScanBudget（20s），manifest / web 等小响应保持既有快速
//     失败节奏（行为与旧版完全一致）；
//   - docker blob 目标：max(candidateScanBudgetBlob, 单轮最坏 + blobScanSlack)，其中
//     「单轮最坏 = (候选数-1)×hedge 放行间隔 + 候选级探测预算的最大值」——保证 blob 的
//     30s（或候选级显式配置的更大值）探测预算真的能在一次扫描里用完，而不是被总预算腰斩。
//
// target 为 ExtractTarget 的目标原文（blob 判定复用 parseDockerBlobTarget）；eff 提供
// 候选级/规则级/全局解析后的探测预算与 hedge 间隔（与真实扫描用同一套取值）。
func candidateScanBudgetFor(target string, n int, eff config.Options) time.Duration {
	if _, ok := parseDockerBlobTarget(target); !ok {
		return candidateScanBudget
	}
	return blobCandidateScanBudget(n, eff)
}

// maxCandidateProbeTimeout 估算候选级探测预算最大值（显式 0=不限制按 blob 缺省估算，
// 避免预算被算成无穷大；候选列表为空按 blob 缺省）。供 blob 扫描预算与续传探测额度复用。
func maxCandidateProbeTimeout(eff config.Options) time.Duration {
	maxProbe := time.Duration(0)
	for _, item := range eff.URLRedirect {
		d := eff.CandidateProbeTimeoutFor(item, true)
		if d <= 0 {
			// 显式 0 = 不限制：估算时按 blob 缺省代替，否则预算会被算成无穷大（永不放弃）
			d = config.DefaultBlobURLRedirectProbeTimeout
		}
		if d > maxProbe {
			maxProbe = d
		}
	}
	if maxProbe <= 0 {
		// 防御：候选列表为空（理论上不会走到扫描）时按 blob 缺省估算
		maxProbe = config.DefaultBlobURLRedirectProbeTimeout
	}
	return maxProbe
}

// blobCandidateScanBudget docker blob 目标的扫描总预算（candidateScanBudgetFor 的 blob
// 分支；续传扫描 scanResumeCandidate 只服务 blob，同样复用本函数，并在
// resumeScanBudgetFor 里叠加逐候选前缀抽样探测的额度——每候选最多 partProbeMaxSamples
// 个串行探测请求，探测阶段另受 partProbePhaseTimeout 约束，避免慢多候选的探测把预算耗尽）。
func blobCandidateScanBudget(n int, eff config.Options) time.Duration {
	maxProbe := maxCandidateProbeTimeout(eff)
	worstRound := time.Duration(max0(n-1))*eff.URLRedirectHedgeDelay + maxProbe + blobScanSlack
	if worstRound < candidateScanBudgetBlob {
		return candidateScanBudgetBlob
	}
	return worstRound
}

// candidateOutcome 是一个候选（含其全部 item 尝试）的最终结果。
type candidateOutcome struct {
	// res 胜出的探测结果（won=true 时非 nil，资源所有权移交调用方）。
	res *probeResult
	// err 失败原因（won=false 时为该候选的最后一个错误；可被整体取消置 nil）。
	err error
	// won 是否胜出（首个通过成功判据）。
	won bool
	// slot 该候选在本轮内的放行序号（用于胜出时豁免其自身的取消）。
	slot int
	// pollN 该候选在面板轮询段的序号（胜出时回填：#N，供其他候选的「已取消」原因引用）。
	pollN int
}

// //////////////////  取消原因（面板轮询段 reason 的数据源）  start  //////////////////////////

// scanCancelCause 记录本轮候选扫描的取消来源，供被取消的候选在面板上写清原因：
//   - 其他候选胜出（写明胜出候选的面板序号 #N 与 host）；
//   - 候选扫描总预算到期（写明预算大小）；
//   - 客户端断开或请求结束（没有显式取消来源时的兜底）——注意当前实现里扫描 ctx 用
//     WithoutCancel 与客户端断开解耦，这条分支平时不会命中，保留给「取消来源未登记的
//     新增路径」，避免将来又退回到无法分辨的「已取消」。
//
// 写入顺序：胜出分支与预算定时器都在**真正调用 cancel 之前**写 cause，被取消的候选在
// 观察到 ctx 已取消之后读取——先后顺序由 cancel/Done 的通道同步保证，因此读不到空原因。
// 旧版把这两种情况合并成一句 Debug「其他候选胜出或扫描预算到期」，面板上只剩「已取消」
// 三个字，用户无法判断是别人赢了还是预算掐的（正是要修的诊断断点）。
type scanCancelCause struct {
	mu sync.Mutex
	// kind 取消来源：cancelCauseWinner / cancelCauseBudget / 空（未知，按客户端断开兜底）。
	kind string
	// winnerN 胜出候选在面板轮询段的序号（面板行 #N）。
	winnerN int
	// winnerHost 胜出候选的远端 host（面板行展示用）。
	winnerHost string
	// budget 候选扫描总预算（kind=cancelCauseBudget 时写进原因）。
	budget time.Duration
}

// 取消来源枚举（scanCancelCause.kind）。
const (
	// cancelCauseWinner 其他候选胜出导致取消。
	cancelCauseWinner = "winner"
	// cancelCauseBudget 候选扫描总预算到期导致取消。
	cancelCauseBudget = "budget"
)

// setWinner 记录「其他候选胜出」（胜出分支取消其余候选**之前**调用）。
func (c *scanCancelCause) setWinner(n int, host string) {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.kind, c.winnerN, c.winnerHost = cancelCauseWinner, n, host
	c.mu.Unlock()
}

// setBudget 记录「候选扫描总预算到期」（预算定时器触发时、cancel 之前调用）。
func (c *scanCancelCause) setBudget(d time.Duration) {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.kind, c.budget = cancelCauseBudget, d
	c.mu.Unlock()
}

// text 返回面向人的取消原因（面板 reason=… 直接用，要求能一眼分辨三种来源）。
func (c *scanCancelCause) text() string {
	if c == nil {
		return "客户端断开或请求结束"
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	switch c.kind {
	case cancelCauseWinner:
		return fmt.Sprintf("其他候选胜出（#%d %s 已命中）", c.winnerN, c.winnerHost)
	case cancelCauseBudget:
		return fmt.Sprintf("候选扫描总预算 %s（%d 秒）到期", c.budget, int(c.budget.Seconds()))
	default:
		return "客户端断开或请求结束"
	}
}

// //////////////////  取消原因  end  ////////////////////////////////////////////////////////

// candidateFailureReason 把一次候选尝试的失败错误翻成面板可读原因：规范要求写清要点
// （超时 / EOF / 状态码未过 success-check / hard_fail=<reason>），不能只留一个「失败」。
func candidateFailureReason(err error, hardFail string) string {
	if err == nil {
		return "失败（无错误信息）"
	}
	if hardFail != "" {
		return "hard_fail=" + hardFail + "：" + truncate(err.Error(), 140)
	}
	msg := err.Error()
	lower := strings.ToLower(msg)
	switch {
	case errors.Is(err, context.DeadlineExceeded) || strings.Contains(lower, "probe-timeout") ||
		strings.Contains(lower, "timeout") || strings.Contains(lower, "deadline exceeded"):
		return "超时：" + truncate(msg, 160)
	case errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF) || strings.Contains(lower, "eof"):
		return "EOF（上游提前断流）：" + truncate(msg, 160)
	}
	return truncate(msg, 200)
}

// candidateTemplateAt 返回原始下标 idx 对应的候选模板原文（越界时返回空串）：
// 候选列表与 eff.URLRedirect 理论上 1:1（ExpandCandidates 逐项展开），这里只做防御——
// 异常构造（测试直驱 / 未来新增调用方）下绝不 panic。
func candidateTemplateAt(eff config.Options, idx int) string {
	if idx < 0 || idx >= len(eff.URLRedirect) {
		return ""
	}
	return eff.URLRedirect[idx].Template
}

// recordUnreleasedPolls 给「本轮从未放行」的候选补记「未放行」条目：扫描在胜出 / 预算
// 到期时结束，排在后面的候选一次都没打过上游，本来不会产生任何尝试记录——不补记的话
// 面板上的条目数会少于配置的候选数，看起来像候选凭空消失（用户要求：每个候选都要列出来，
// 未轮到的也要写清为什么没轮到）。
//
// released 为最后一轮已放行的 slot 数（调用方在 schedMu 下读取后传入），start 为
// 「候选视图」的轮换起点（selectCandidate 传入已按放行顺序重排的视图，故恒为 0；
// 保留该参数是为了让本函数与视图无关，单测可直接按 (start+slot)%n 校验映射）。
func recordUnreleasedPolls(ctx context.Context, candidates []candidate, start, released int, cause *scanCancelCause) {
	n := len(candidates)
	why := cause.text()
	for slot := released; slot < n; slot++ {
		cand := candidates[(start+slot)%n]
		recordPanelPoll(ctx, logging.PollEntry{
			Host:   hostOf(cand.url),
			Result: logging.PollResultSkipped,
			Reason: "扫描在轮到本候选前结束：" + why,
		})
	}
}

// selectCandidate 在候选列表上执行「探测提速管线」，返回首个通过成功判据的候选探测
// 结果（活体 body 由调用方负责 Close）。候选全败返回最后一个错误（供调用方拼装
// fallback-direct / 路径目标无直连回退的既有错误语义）。
//
// 放行顺序 = 全局 rr 计数器的轮换起点 叠加「候选实测速度评分 + 熔断状态」（见
// candidatespeed.go 的 speedOrder）：有评分的健康候选按实测速率从高到低；无评分
// （冷启动 / 样本不足 / 过 TTL）的候选按「乐观先验」与当前最高分同档、靠轮换位置
// 轮流优先，保证它们能被放行并攒够样本（否则先凑够样本的源会永久霸占第一位）；
// 同分按 round-robin 轮换；熔断冷却中的排最后。
// url-redirect-speed-aware=false 时退化为纯 round-robin（与旧版逐字节一致）。
// 请求方法沿用入站方法（GET/HEAD），Range 透传与否由成功判据（probePassed）处理。
//
// target 为本次回源的目标原文：只用于按目标类型取候选扫描总预算（docker blob 放大，
// 见 candidateScanBudgetFor）；非 blob 目标的总预算与旧版完全一致。
func (s *Server) selectCandidate(r *http.Request, candidates []candidate, eff config.Options, target string) (*probeResult, error) {
	n := len(candidates)
	// //////////////////  放行顺序：round-robin 起点 + 实测速度排序  start  ////////////////////////
	// startIdx 仍是全局 rr 计数器的轮换起点（第 1 次请求从 0 开始，之后逐次 +1）；
	// speedOrder 把它与「候选速度评分 + 熔断状态」合成最终放行顺序（见 candidatespeed.go）：
	//   - 有评分的健康候选按实测速率从高到低，评分相同再按本轮的 round-robin 位置轮换；
	//   - 无评分（冷启动 / 样本不足 / 过 TTL）的候选保持 round-robin 顺序；
	//   - 熔断冷却中的候选排最后（仍会放行尝试——路径目标无直连回退，不能直接删候选）。
	// 关闭 url-redirect-speed-aware 时 speedOrder 返回的正是旧版 round-robin 顺序，
	// 行为与旧版逐字节一致。
	startIdx := int(s.rr.Add(1)-1) % n
	order, orderDesc := s.speedOrder(candidates, eff, startIdx)
	// 按 order 重排候选视图：视图内「槽位 slot == candidates[slot]」，放行从 0 递增，
	// 原始下标统一用 order[slot] 回填（日志里的「模板下标」仍是配置里的原始下标）。
	// eff.URLRedirect 保持原顺序，模板原文一律用 eff.URLRedirect[order[slot]] 取。
	ordered := make([]candidate, n)
	for slot, idx := range order {
		ordered[slot] = candidates[idx]
	}
	candidates = ordered
	start := 0
	// //////////////////  放行顺序：round-robin 起点 + 实测速度排序  end  //////////////////////////

	hasRange := r.Header.Get("Range") != ""
	// 路径目标（registry API 语义）标志：探测判据与硬失败判定用——路径目标下上游回
	// text/html 必为反爬/错误页，直接判失败并硬失败切下一候选（见 probePassed /
	// probeHardFailReason / htmlPageContentType 的现场动机注释）
	pathTarget := isPathTarget(target)

	// //////////////////  轮询展开明细日志  start  ////////////////////////////////////////////////
	// 与旧版一致：按「本轮实际尝试顺序」输出每个候选的模板与展开后 URL。
	// start_index 是**全局 round-robin 轮换起点**（0 基，指向候选对象列表下标），不是本轮
	// 实际第一个放行的候选：开启速度感知时放行顺序由 speedOrder 重排（见下方「候选选源
	// 顺序」日志 / candidates 列表的第一项才是本轮首个放行的候选），关闭时两者相同。
	details := make([]string, 0, n)
	for slot := range candidates {
		idx := order[slot] // 该候选在候选对象列表中的原始下标
		details = append(details, fmt.Sprintf("模板[%d] %s -> %s", idx, candidateTemplateAt(eff, idx), candidates[slot].url))
	}
	s.log.Info("url-redirect 轮询展开", "start_index", startIdx,
		"count", n, "candidates", details)
	// 多源选源顺序的可观测性（速度感知开启时才有内容）：一眼看出本轮按什么顺序放行、
	// 每个候选当前评分/样本数/熔断状态，用来验证「评分是否真的选中了快源」。
	if orderDesc != "" {
		s.log.Info("url-redirect 候选选源顺序（速度评分从高到低；评分相同按轮询轮换；熔断排最后）",
			"start_index", startIdx, "count", n, "order", orderDesc,
			"min_samples", eff.URLRedirectSpeedMinSamples, "ttl", eff.URLRedirectSpeedTTL.String())
	}
	// //////////////////  轮询展开明细日志  end  ////////////////////////////////////////////////

	itemTotalAttempts := 1 + max0(eff.URLRedirectItemErrorRetry)
	totalRounds := 1 + max0(eff.URLRedirectAllErrorRetry)

	// 基础 ctx：与客户端断开解耦（WithoutCancel）——客户端断开不中断候选扫描，
	// 保证「缓存填充完成」语义与旧版一致。cancelBase 仅由扫描总预算定时器触发；
	// 胜出即停表，并把 cancelBase 挂到胜出结果的资源链上（流结束后统一释放）。
	// 总预算按目标类型取：非 blob 20s（旧版一致）、docker blob 放大（见 candidateScanBudgetFor）
	scanBudget := candidateScanBudgetFor(target, n, eff)
	// 预取链路的 detached 请求保持与 manifest 请求断开解耦；客户端请求则尊重客户端 ctx
	// 取消（限速等待/上游读取在客户端断开后必须立即停止，不得悬挂）。
	scanParent := r.Context()
	if isPrefetchDetachedRequest(r) {
		scanParent = context.WithoutCancel(r.Context())
	}
	base, cancelBase := context.WithCancel(scanParent)
	// cause 记录「谁取消了这次扫描」：面板上每个「已取消」候选都要写明是「其他候选胜出
	//（#N host）」还是「扫描总预算 Ns 到期」，不再合并成一句无法分辨的 Debug
	cause := &scanCancelCause{}
	scanTimer := time.AfterFunc(scanBudget, func() {
		cause.setBudget(scanBudget) // 先记原因再 cancel：被取消者一定读得到
		cancelBase()
	})

	var (
		schedMu       sync.Mutex
		round         int         // 当前轮次（1 基；轮边界在 schedMu 下自增）
		released      int         // 本轮已放行候选数（schedMu 下读写）
		hedgeTimer    *time.Timer // 已武装的 hedge 放行定时器（nil = 未武装；schedMu 下读写）
		cancels       = make([]context.CancelFunc, n)
		lastErr       error // 最近一次候选失败（全败后作为最终错误返回，后写覆盖前写）
		lastStatusErr error // 最近一次「上游明确 4xx」候选失败（全败出口的网络类最终失败兜底，见下方出口注释）
	)
	done := make(chan candidateOutcome, n)

	// runCandidate 运行一个候选的全部 item 尝试（硬失败提前收手），最终结果投递到 done。
	// ctx/cancel 由放行点（releaseNext）同步创建并注册，胜出分支因此必定能取消任何
	// 已放行的候选（包括 goroutine 尚未起跑的）；胜出时该候选 ctx 的取消权移交给
	// 探测结果（流结束后释放），失败/被取消时自行回收。
	// roundNo 为轮次（1 基，值传递避免与主循环共享变量产生数据竞争）。
	runCandidate := func(slot, roundNo int, ctx context.Context, cancel context.CancelFunc) {
		idx := order[slot]       // 该候选在候选对象列表中的原始下标（日志与模板取用）
		cand := candidates[slot] // 视图内 slot 即候选（顺序已按速度评分重排）
		tpl := candidateTemplateAt(eff, idx)
		handOff := false // 胜出后取消权已移交给 probeResult
		defer func() {
			if !handOff {
				cancel()
			}
		}()
		// goroutine 边界无法把 panic 交还上层单飞的 recover（不处理会让整个进程崩溃、
		// 所有在途请求陪葬）：这里按该候选失败收场并留 Error 日志，把影响隔离到单个请求
		defer func() {
			if rec := recover(); rec != nil && !handOff {
				s.log.Error("url-redirect 候选尝试 panic，已按该候选失败处理",
					"round", roundNo, "round_total", totalRounds,
					"index", idx, "template", tpl, "candidate", cand.url, "panic", rec)
				done <- candidateOutcome{err: fmt.Errorf("候选尝试 panic: %v", rec), slot: slot}
			}
		}()
		candLast := error(nil)
		// recorded 本候选是否已写过面板轮询条目：用于兜底——已放行但一次尝试都没发出就被
		// 取消时，也要留一条「已取消」，否则面板上该候选会凭空消失
		recorded := false
		// record 写一条面板轮询条目（返回面板序号，胜出时回填给其他候选的取消原因用）
		record := func(p logging.PollEntry) int {
			recorded = true
			return recordPanelPoll(ctx, p)
		}
		if cand.selfRef {
			// 自引用候选（路径目标下展开结果指向本次请求自身，如 docker 规则的
			// template: $1——入站 Host 就是本代理）：回源等于请求本代理自己、必然递归
			// 成环，绝不发上游请求；本候选一次跳过（不按 url-redirect-item-error-retry
			// 原地重试——跳过是确定性的，重试只会空转烧日志）。Debug 留痕即可：候选配置
			// 有误属噪音候选，Warn 会在每一轮都刷屏。
			candLast = errors.New("自引用候选（展开后指向本次请求自身），跳过")
			s.log.Debug("url-redirect 自引用候选跳过（展开后指向本次请求自身，回源会递归请求本代理）",
				"round", roundNo, "round_total", totalRounds,
				"index", idx, "template", tpl, "candidate", cand.url)
			record(logging.PollEntry{Host: hostOf(cand.url), Result: logging.PollResultFailed,
				Reason: "自引用候选（展开后指向本次请求自身，回源会递归请求本代理），已跳过本节候选"})
			// 自引用是配置错误（不是上游失败），不计入熔断统计——否则配错一条模板就会
			// 让一个真实可用的镜像站被误熔断
			done <- candidateOutcome{err: candLast, slot: slot}
			return
		}
		for attempt := 1; attempt <= itemTotalAttempts; attempt++ {
			if ctx.Err() != nil {
				break // 已被胜者/扫描总预算取消：本候选提前收场
			}
			s.log.Debug("尝试 url-redirect 候选",
				"round", roundNo, "round_total", totalRounds,
				"attempt", attempt, "attempt_total", itemTotalAttempts,
				"index", idx, "template", tpl, "candidate", cand.url)
			candStart := time.Now()
			res, err, hard, hardReason := s.probeCandidateAttempt(ctx, r, cand, eff)
			cost := time.Since(candStart).Round(time.Millisecond)
			if err != nil {
				if ctx.Err() != nil {
					// 被取消导致的失败：原因由 scanCancelCause 给出——面板上必须能分辨
					// 「其他候选胜出（谁、#几）」/「扫描总预算 Ns 到期」/「请求结束」，
					// 旧版只留一句合并的 Debug（面板上只有「已取消」三个字）
					reason := cause.text()
					s.log.Debug("url-redirect 候选已取消",
						"index", idx, "template", tpl, "candidate", cand.url, "reason", reason)
					record(logging.PollEntry{Host: hostOf(cand.url), Cost: cost.String(),
						Result: logging.PollResultCanceled, Reason: reason})
					break
				}
				candLast = err
				pe := logging.PollEntry{Host: hostOf(cand.url), Cost: cost.String(),
					Result: logging.PollResultFailed}
				if hard {
					pe.HardFail = hardReason
				}
				pe.Reason = candidateFailureReason(err, pe.HardFail)
				record(pe)
				s.log.Warn("url-redirect 候选请求失败",
					"round", roundNo, "round_total", totalRounds,
					"attempt", attempt, "attempt_total", itemTotalAttempts,
					"index", idx, "template", tpl, "candidate", cand.url,
					"cost", cost.String(), "err", err)
				// 熔断状态机：真实失败累加连续失败计数（被取消的尝试已在上面 break，
				// 不会走到这里——那不是源的错，不能计入熔断）
				s.noteCandidateFailure(cand.url, eff)
				if hard {
					s.log.Warn("url-redirect 候选硬失败，跳过原地重试直接下一候选",
						"round", roundNo, "round_total", totalRounds,
						"attempt", attempt, "attempt_total", itemTotalAttempts,
						"index", idx, "template", tpl, "candidate", cand.url,
						"hard_fail", hardReason)
					break
				}
				continue // 软失败：按 url-redirect-item-error-retry 原地立即重试
			}
			if !probePassed(res, eff, r.Method, hasRange, pathTarget) {
				if hr := probeHardFailReason(res, pathTarget); hr != "" {
					hard, hardReason = true, hr
				}
				candLast = fmt.Errorf("候选 %s 未通过 success-check=%s（状态码 %d，body %d 字节）",
					cand.url, eff.SuccessCheck, res.status, len(res.first))
				if hard {
					candLast = fmt.Errorf("%w（hard-fail: %s）", candLast, hardReason)
				}
				// 上游明确 4xx（401 除外——由既有匿名 token dance 语义处理）：把「状态码 +
				// 可透传响应头 + body（探测量级）」装进 candLast（upstreamStatusError 包住
				// 原始失败描述，Error() 文案与日志格式不变）。候选全败后它随最终错误上浮，
				// 由客户端出口判定透传（如镜像站对 referrers 端点回 404：docker 客户端对该
				// 语义自带 fallback，透传 404 即可正常完成 pull）；网络/超时类失败不产生
				// 载荷，维持既有 502。换下一候选重试的既有语义不变（载荷只在全败后上浮）。
				if use := newUpstreamStatusError(res, cand.url, candLast); use != nil {
					candLast = use
				}
				s.log.Warn("url-redirect 候选未通过成功判据",
					"round", roundNo, "round_total", totalRounds,
					"attempt", attempt, "attempt_total", itemTotalAttempts,
					"index", idx, "template", tpl, "candidate", cand.url,
					"check", eff.SuccessCheck, "status", res.status, "body_bytes", len(res.first))
				// 判据不过同样是该源的真实失败（软 404 / 反爬页 / 空 body），计入熔断计数
				s.noteCandidateFailure(cand.url, eff)
				pe := logging.PollEntry{Host: hostOf(cand.url), Status: strconv.Itoa(res.status),
					Cost: cost.String(), Result: logging.PollResultFailed}
				if hard {
					pe.HardFail = hardReason
					pe.Reason = fmt.Sprintf("hard_fail=%s：状态码 %d 未过 success-check=%s（body %d 字节）",
						hardReason, res.status, eff.SuccessCheck, len(res.first))
				} else {
					pe.Reason = fmt.Sprintf("状态码 %d 未过 success-check=%s（body %d 字节）",
						res.status, eff.SuccessCheck, len(res.first))
				}
				record(pe)
				res.Close()
				if hard {
					s.log.Warn("url-redirect 候选硬失败，跳过原地重试直接下一候选",
						"round", roundNo, "round_total", totalRounds,
						"attempt", attempt, "attempt_total", itemTotalAttempts,
						"index", idx, "template", tpl, "candidate", cand.url,
						"hard_fail", hardReason)
					break
				}
				continue
			}
			// 胜出：首个通过成功判据的候选，结果移交调用方（commit 前未向客户端写任何字节）
			s.log.Info("url-redirect 候选命中并作为最终返回",
				"round", roundNo, "round_total", totalRounds,
				"attempt", attempt, "attempt_total", itemTotalAttempts,
				"index", idx, "template", tpl, "candidate", cand.url, "status", res.status,
				"bytes", len(res.first), "cost", cost.String())
			// 熔断状态机：探测通过**不再当场记成功**——「头快身断」的源（TTFB 快、下
			// 几十 KB 就断）旧版每次都被记成功并把连续失败计数清零，永远降不了级
			//（审查问题 4）。成功要等内容真的交付完（见 probeNeedsDeliveryConfirm）：
			//   - 有活体 body：由调用方在排干完成（缓冲路径）或流式干净 EOF 时经
			//     res.settleDelivered 结算，commit 后上游读失败经 res.settleFailed 结算；
			//   - HEAD / 304 / 探测期已到 EOF（无 body 可读）：探测通过即成功，当场结算。
			if probeNeedsDeliveryConfirm(r.Method, res) {
				res.pendingSuccess, res.pendingSrv, res.pendingEff = true, s, eff
			} else {
				s.noteCandidateSuccess(cand.url, eff)
			}
			pollN := record(logging.PollEntry{OK: true, Host: hostOf(cand.url),
				Status: strconv.Itoa(res.status), Cost: cost.String(),
				Result: logging.PollResultSelected,
				Reason: fmt.Sprintf("第一个通过 success-check=%s 的候选（状态码 %d）",
					eff.SuccessCheck, res.status)})
			res.onClose(cancel) // 该候选 ctx 的回收随流结束/放弃执行
			handOff = true
			done <- candidateOutcome{res: res, won: true, slot: slot, pollN: pollN}
			return
		}
		// 兜底：已放行但一次尝试都没有发出（放行瞬间就被取消）——仍要留一条「已取消」
		// 并写清原因，否则面板上该候选凭空消失
		if !recorded {
			record(logging.PollEntry{Host: hostOf(cand.url), Result: logging.PollResultCanceled,
				Reason: cause.text()})
		}
		done <- candidateOutcome{err: candLast, slot: slot}
	}

	// releaseNext 放行本轮下一个候选（失败快切与 hedge 定时器共用入口，
	// 以 released 计数保证幂等）；放行后按 hedge-delay 重新武装下一个的定时器。
	//（先声明再赋值：hedge 定时器回调需要引用 releaseNext 自身；round/released/hedgeTimer
	// 均在 schedMu 下读写，定时器回调与接收循环并发安全）
	var releaseNext func()
	releaseNext = func() {
		schedMu.Lock()
		if released >= n {
			schedMu.Unlock()
			return
		}
		slot := released
		released++
		roundNo := round
		// ctx 在放行点同步创建并注册（而非在 goroutine 内）：保证胜出分支取消其余
		// 候选时，任何已放行候选（含 goroutine 尚未起跑的）都有 cancel 可取消
		ctx, cancel := context.WithCancel(base)
		cancels[slot] = cancel
		schedMu.Unlock()
		s.log.Debug("url-redirect 候选竞速放行", "round", roundNo,
			"slot", slot+1, "slot_total", n,
			"hedge_delay", eff.URLRedirectHedgeDelay.String())
		go runCandidate(slot, roundNo, ctx, cancel)
		schedMu.Lock()
		if eff.URLRedirectHedgeDelay > 0 && released < n {
			if hedgeTimer != nil {
				hedgeTimer.Stop()
			}
			hedgeTimer = time.AfterFunc(eff.URLRedirectHedgeDelay, releaseNext)
		}
		schedMu.Unlock()
	}

	// //////////////////  逐轮竞速（含整轮重试）  start  ////////////////////////////////////////
	// round 为当前轮次（1 基）；轮边界处没有在途放行（上一轮全部候选已出结果），
	// round 的自增在 schedMu 下进行，与定时器回调互斥。
	var winner *candidateOutcome
	received := 0 // 本轮已消费的结果数（胜出分支据此排干剩余结果）
	for winner == nil {
		schedMu.Lock()
		if round >= totalRounds {
			schedMu.Unlock()
			break
		}
		round++
		released = 0
		received = 0
		if hedgeTimer != nil {
			hedgeTimer.Stop()
			hedgeTimer = nil
		}
		schedMu.Unlock()

		releaseNext() // 本轮首个候选立即发出

		for received < n && winner == nil {
			oc := <-done
			received++
			if oc.won {
				w := oc
				winner = &w
				break
			}
			if oc.err != nil {
				lastErr = oc.err
				// 记下扫描期间出现过的「上游明确 4xx」载荷失败（404/403/429 等，401 被
				// newUpstreamStatusError 排除不会到这里）：全败出口在最终失败为网络/超时类
				// 时用它兜底透传。现场动机（2026-11-07 opencode-to-openai 拉取失败）：referrers
				// 目标下 1panel.live 明确回了 404（docker 客户端本可容忍自行 fallback），但其余
				// 候选全是 DNS 失败 / dance 后 401 / probe-timeout，最终 lastErr 落在网络类的
				// probe-timeout 上，404 载荷被丢弃 → docker 收 502 判整次 pull 失败（层其实
				// 已全部拉完），必须整次重试。
				if _, ok := asUpstreamStatusError(oc.err); ok {
					lastStatusErr = oc.err
				}
			}
			// 失败快切：下一候选尚未被 hedge 定时器放行时立即放行（不等间隔）
			schedMu.Lock()
			pending := released < n
			var t *time.Timer
			if pending {
				t = hedgeTimer
				hedgeTimer = nil
			}
			schedMu.Unlock()
			if pending {
				if t != nil {
					t.Stop()
				}
				releaseNext()
			}
		}
		if winner == nil && round < totalRounds {
			// 整轮全败且还有重试轮：留痕后整体重来（沿用同一候选顺序/同一 start 下标）
			s.log.Warn("url-redirect 整轮候选全部失败，按 url-redirect-all-error-retry 重试下一轮",
				"round", round, "round_total", totalRounds, "last_error", lastErr)
		}
	}
	// //////////////////  逐轮竞速（含整轮重试）  end  //////////////////////////////////////////

	if winner != nil {
		// 胜出：先停扫描预算与 hedge 定时器（预算到期取消会连坐胜者在途 body 读取，
		// hedge 定时器再放行只会白打上游），再取消其余在途尝试（context 取消，连接及时
		// 释放）；胜者自身的取消权已随结果移交（slot 豁免），流结束后统一回收。
		scanTimer.Stop()
		schedMu.Lock()
		if hedgeTimer != nil {
			hedgeTimer.Stop()
			hedgeTimer = nil
		}
		// 先记「谁胜出」再取消其余候选：被取消者的面板原因要写清 #N 与胜出 host
		// 视图内 slot 即候选（start 恒 0），胜出 host 直接按下标取
		cause.setWinner(winner.pollN, hostOf(candidates[winner.slot].url))
		for slot, c := range cancels {
			if c != nil && slot != winner.slot {
				c()
			}
		}
		// 排干剩余结果：每个已放行候选恰好发送一次结果；其余已取消的候选会很快失败上报，
		// 其中「竞速并列同时胜出」的极端并发下落在本通道里的胜出探测结果（活体 body +
		// 看门狗/超时预算）必须在这里统一释放，否则连接与计时器泄漏
		remain := released - received
		releasedFinal := released
		schedMu.Unlock()
		for i := 0; i < remain; i++ {
			oc := <-done
			if oc.won && oc.res != nil {
				oc.res.Close()
			}
		}
		// 未放行补记：胜出时排在后面的候选一次都没轮到，也要在面板上出现并写清原因
		recordUnreleasedPolls(r.Context(), candidates, start, releasedFinal, cause)
		winner.res.onClose(cancelBase)
		return winner.res, nil
	}

	// //////////////////  全部轮次失败：回收并返回最后一个错误  start  //////////////////////////
	budgetExhausted := base.Err() != nil // 仅扫描总预算定时器会取消 base
	scanTimer.Stop()
	schedMu.Lock()
	if hedgeTimer != nil {
		hedgeTimer.Stop()
		hedgeTimer = nil
	}
	releasedFinal := released
	schedMu.Unlock()
	cancelBase()
	// 未放行补记：预算到期时没轮到 / 没跑完的候选同样要在面板上出现（自然全败时 released==n，
	// 本调用不产生任何条目）
	recordUnreleasedPolls(r.Context(), candidates, start, releasedFinal, cause)
	if budgetExhausted {
		// 扫描总预算耗尽按超时语义：剥离可能存在的 4xx 透传载荷（载荷只允许在
		// 「拿到了明确上游响应」的失败上浮；预算到期属超时类失败，维持 502）
		lastErr = stripUpstreamStatus(lastErr)
		s.log.Error("url-redirect 候选扫描总预算耗尽，提前终止候选扫描",
			"budget", scanBudget.String(), "round", round,
			"round_total", totalRounds, "last_error", lastErr)
		return nil, fmt.Errorf("候选扫描总预算（%s）耗尽: %w", scanBudget, lastErr)
	}
	if lastErr == nil {
		lastErr = errors.New("全部 url-redirect 候选尝试均未产生结果")
	}
	// 自然跑完全部轮次后的兜底透传：最终失败为网络/超时类（无 4xx 载荷）而扫描期间出现过
	// 「上游明确 4xx」时，改用最近一次明确 4xx 载荷上浮。它是对该目标的真实上游响应，docker
	// 对 referrers 404 / 限流 429 等语义自带容错，透传后 pull 可正常完成；返回裸 502 则
	// docker 判整次 pull 失败（现场动机见上方 lastStatusErr 记录处注释）。仅本出口兜底：
	// 预算耗尽出口维持 502 语义不变——对 blob 而言把「上游还没同步 / 还在赶路」透传成
	// 4xx 有把可重试失败误判成「对象不存在」的风险（见 stripUpstreamStatus 注释）。
	if _, ok := asUpstreamStatusError(lastErr); !ok {
		if fallback, ok2 := asUpstreamStatusError(lastStatusErr); ok2 && fallback != nil {
			s.log.Warn("url-redirect 全部候选失败：最终失败为网络/超时类，改用扫描期间最近的上游明确 4xx 响应透传",
				"last_error", lastErr.Error(),
				"status", fallback.status,
				"candidate", fallback.url)
			return nil, lastStatusErr
		}
	}
	return nil, lastErr
	// //////////////////  全部轮次失败：回收并返回最后一个错误  end  ////////////////////////////
}
