// chunksource.go —— 多源分片的「源池、分片大小与跨源内容对账（guard）」：
//
//   - 源池：从展开后的候选里挑出可以承担 Range 分片的源（排除 selfRef、熔断冷却中、
//     运行期已判不支持 Range / 对账不一致的源），按候选速度评分从高到低排序（无样本时
//     保持轮询公平）；胜者源永远排第一，0 号片优先接管它的既有连接。
//   - 源选择：round-robin + 单源在飞上限（per-source）。实测把多路压在同一镜像源上会
//     互相拖慢（daocloud 8 路同源只有约 86KB/s），因此默认单源 1 路、最多 4 路。
//   - guard 对账（内容一致性红线）：一片从**非胜者源**拉取时，该片区间的前 64KB
//     （不足取整片）必须先与「胜者源同偏移的 64KB」逐字节比较，一致才允许写入分片缓冲；
//     不一致立即判该源坏、该片作废并换源。胜者同偏移字节用一条独立 64KB Range 请求
//     取得并缓存（每个分片边界一次）；胜者本身不可用/不支持 Range 时跳过对账但 Warn。
//
// 这里只做纯逻辑与网络取 guard，不参与「有序合并」与「自适应」——那些在 chunkmerge.go
// / chunkfetch.go。

package proxy

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"time"

	"proxy-cache/config"
)

// 多源分片内部常量。
const (
	// chunkGuardBytes 跨源对账的 guard 长度：64KB（手工记录要求的最低红线）。
	chunkGuardBytes = 64 << 10
	// chunkSourceFailureLimit 单个源连续失败多少次从可用源池剔除（guard 不一致 / 200
	// 忽略 Range / 非 206 属于「立即剔除」，不走本阈值；本阈值只兜底网络类软失败）。
	chunkSourceFailureLimit = 2
)

// 源剔除原因枚举（日志 reason 字段；新增值已写进 README）。
const (
	// chunkSourceReasonRangeUnsupported 该源对 Range 请求返回 200（忽略 Range）。
	chunkSourceReasonRangeUnsupported = "range_unsupported"
	// chunkSourceReasonGuardMismatch 跨源 guard 对账不一致（该源内容与胜者不同）。
	chunkSourceReasonGuardMismatch = "guard_mismatch"
	// chunkSourceReasonBadRange Content-Range 不合法 / 终点与总长不符 / 206 声明不可信。
	chunkSourceReasonBadRange = "bad_content_range"
	// chunkSourceReasonNonIdentityEncoding 该源声明非 identity 传输编码（gzip/zstd 等）：
	// Range(区间请求) 语义作用在编码域、中段分片无法独立解码，按归一化合并 A 规则不入
	// 分片 lane（仅整流备用）。公理下源是正确的、只是表示不同：不熔断，仅本次合并剔除。
	chunkSourceReasonNonIdentityEncoding = "non_identity_encoding"
	// chunkSourceReasonProbeTierLow 预探测拿到 16B~4KB：表示已识别但样本不足入池档位
	//（本层不入分片池，表示档案随结构化日志保留）。
	chunkSourceReasonProbeTierLow = "probe_tier_low"
	// chunkSourceReasonHTMLPage 返回 text/html 反爬/错误页。
	chunkSourceReasonHTMLPage = "html_page"
	// chunkSourceReasonReadFailure 连续读失败 / 中途 EOF / 超时（软失败累计达阈值）。
	chunkSourceReasonReadFailure = "read_failure"
	// chunkSourceReasonConnectFailure 建连/取响应头阶段失败（DNS 解析失败 / 连接被拒 /
	// TLS 握手失败 / 代理不可达 / 预探测超时）：该源在当前网络下根本连不上，属于「该源
	// 不能承担分片」，不是「当前网络整体退化」，不计入自适应窗口失败。
	chunkSourceReasonConnectFailure = "connect_failure"
	// chunkSourceReasonBreaker 候选速度熔断冷却中（构建源池时排除）。
	chunkSourceReasonBreaker = "breaker_cooldown"
	// chunkSourceReasonSlowProbe 预探测实测吞吐低于「最快源 50%」或排名在前 N 之外：该源
	// 能承担分片但太慢，会被有序输出的头阻塞放大（实测 11 源混跑吞吐在 105KB/s~1.37MB/s
	// 之间乱跳），因此从源池剔除、只保留实测最快的 N 个。
	chunkSourceReasonSlowProbe = "slow_probe"
	// chunkSourceReasonSlowSource 下载**中途**被慢分片看门狗判定为慢源（同一源累计被判慢
	// chunkSlowSourceLimit 次）：该源已派出的分片一律从 received 续拉给其它源。它不计自适应
	// 窗口失败（慢 ≠ 网络退化），也绝不触发并发回退。
	chunkSourceReasonSlowSource = "slow_source"
	// chunkSourceReasonVerifyFailed work-stealing 后台校验（或尾部竞速副本校验）失败：
	// 该源数据块未通过校验，立即判坏源；仅把该块整块重新排队给备用源（绝不重下整文件）。
	chunkSourceReasonVerifyFailed = "verify_failed"
)

// chunkSourceFailure 一次源失败对「源池」与「自适应窗口」的影响分类。
//
// 这是实测暴露的核心区分：源的能力问题（忽略 Range / 401 / 403 / 525 / HTML 反爬 /
// DNS 或建连失败）只说明「该源不能承担分片」，**不是**「当前网络退化」——绝不能让它们
// 触发自适应并发回退（实测：开头连剔 7 个坏源把 8 路一路砸到 2 路，而当时真实可用容量
// 是 3 路）。只有真正的数据通路故障（读中途失败 / 超时 / 提前 EOF）与**确认的**跨源
// 内容不一致才计入窗口失败。
type chunkSourceFailure struct {
	// reason 剔除该源时写进日志的 reason 枚举（chunkSourceReason*）。
	reason string
	// immediate true = 立即剔除该源（能力问题 / 内容不一致）；false = 连续软失败累计到
	// chunkSourceFailureLimit 才剔除。
	immediate bool
	// window true = 计入自适应窗口失败（只有数据通路退化才允许置 true）。
	window bool
}

// 预置的失败分类：调用点按语义挑一个，不要手写字段——避免把「源能力问题」误记成
// 「窗口失败」而回退并发（这是本次修复的核心不变量）。
var (
	// chunkFailureRangeUnsupported 该源忽略 Range（对 Range 请求回 200）：立即剔除，不计窗口。
	chunkFailureRangeUnsupported = chunkSourceFailure{reason: chunkSourceReasonRangeUnsupported, immediate: true}
	// chunkFailureBadRange 非 206 / 401 / 403 / 525 / Content-Range 不合法：立即剔除，不计窗口。
	chunkFailureBadRange = chunkSourceFailure{reason: chunkSourceReasonBadRange, immediate: true}
	// chunkFailureNonIdentityEncoding 非身份表示源进入分片 lane 的防御剔除（立即剔除、
	// 不计窗口失败；不触发熔断——公理下源是正确的，只是表示不同）。
	chunkFailureNonIdentityEncoding = chunkSourceFailure{reason: chunkSourceReasonNonIdentityEncoding, immediate: true}
	// chunkFailureHTML 返回 text/html 反爬/错误页：立即剔除，不计窗口。
	chunkFailureHTML = chunkSourceFailure{reason: chunkSourceReasonHTMLPage, immediate: true}
	// chunkFailureConnect 建连 / 取响应头阶段失败（DNS / 连接 / TLS / 代理）：软失败，
	// 不计窗口（实测 dockerpull.cn DNS 失败、docker.m.daocloud.io 403 都是「源不可用」）。
	chunkFailureConnect = chunkSourceFailure{reason: chunkSourceReasonConnectFailure}
	// chunkFailureContent 确认的跨源内容不一致：立即剔除并计入窗口（数据面异常值得降一路，
	// 但只有 errors.Is(gerr, errChunkGuardMismatch) 才允许用本分类）。
	chunkFailureContent = chunkSourceFailure{reason: chunkSourceReasonGuardMismatch, immediate: true, window: true}
	// chunkFailureRead 已开始收数后的读中途失败 / 超时 / 提前 EOF：软失败 + 计窗口。
	chunkFailureRead = chunkSourceFailure{reason: chunkSourceReasonReadFailure, window: true}
	// chunkFailureVerify 块校验失败（VerifyFunc/可信块摘要/副本一致性）：立即剔除该源 +
	// 计窗口失败（数据面确已损坏，只重下该块，不重下整文件）。
	chunkFailureVerify = chunkSourceFailure{reason: chunkSourceReasonVerifyFailed, immediate: true, window: true}
)

// chunkSourceTier 源的层级（P0-4 快/慢源分层）：
//   - fast（零值）：预探测排名靠前且吞吐达标——分片**只从快层派发**；
//   - slow：能力通过但太慢（低于最快源 50% 或排名在前 N 之外）——保留连接元数据，
//     只在「快层饱和 + 账本有余票 + 非首片 + 非游标片 + 慢源自身够快」时才允许供数；
//   - banned：能力问题（忽略 Range / HTML / 建连失败 / guard 不一致 / 运行期判慢剔除），
//     语义与旧的 removed 完全一致（`removed` 仍是权威判据，tier 只是分类视图）。
//
// 注意零值必须是 fast：直接构造的 chunkSource（大量单测 / 回退专用源）不能被误判成慢源。
type chunkSourceTier int

const (
	// chunkSourceTierFast 快层（零值）。
	chunkSourceTierFast chunkSourceTier = iota
	// chunkSourceTierSlow 慢层（保留但默认不派片，慢层开关打开后才按准入公式放行）。
	chunkSourceTierSlow
	// chunkSourceTierBanned 已封禁（能力问题 / 运行期判慢剔除）。
	chunkSourceTierBanned
)

// String 层级的人类可读值（日志/面板）。
func (t chunkSourceTier) String() string {
	switch t {
	case chunkSourceTierSlow:
		return "slow"
	case chunkSourceTierBanned:
		return "banned"
	default:
		return "fast"
	}
}

// chunkSlowTierMinBps 慢层源自身的吞吐下限（P0-4 准入公式的 weightsOK）：低于它说明
// 连「每个窗口至少交付 64KB」都做不到，放进来只会拖住有序游标。
const chunkSlowTierMinBps = float64(64 << 10)

// chunkSource 一个可承担分片的源（multi 模式下是某个候选；winner 模式下只有胜者源）。
type chunkSource struct {
	// cand 该源的候选对象（携带它自己的 http-proxy / insecure / auth / 超时配置，
	// 分片请求必须用这份配置回源，禁止自造第二套回源逻辑）。
	cand candidate
	// isWinner 是否是胜者源（0 号片优先接管它的既有连接）。
	isWinner bool
	// active 当前绑定在该源上的在飞 lane 数（run.mu 保护；单源上限的判据）。
	active int
	// failures 连续软失败次数（读失败/超时；成功交付一片即清零）。
	failures int
	// removed 是否已从可用源池剔除。
	removed bool
	// removeReason 剔除原因（枚举见 chunkSourceReason*）。
	removeReason string
	// removedAt 首次剔除时刻（面板源池行「慢层→HH:MM:SS 剔除 …」的时间出处；run.mu 保护）。
	removedAt time.Time
	// rangeUnsupported 该源已被证实不支持 Range（200）；winner 源的既有连接仍可用于
	// 回退单流，但不能再承担 Range 分片。
	rangeUnsupported bool
	// probing 该源正在被源池预探测（chunkprobe.go）：占用期内不分配给分片 lane，
	// 避免 64KB 探测与分片请求同时压在同一个镜像源上（run.mu 保护）。
	probing bool
	// probeBps 预探测实测吞吐（B/s）：从发起请求（含建连/TLS）到读满 64KB 的 wall time
	// 换算而来，反映真实首包成本。0 = 未探测（胜者源不探测，它的既有连接正在出首片）。
	probeBps float64
	// probed 预探测已给出吞吐结论（无论该源随后是否被保留/剔除）；false = 没有样本。
	probed bool
	// slowHits 该源被慢分片看门狗判定为「中途变慢」的累计次数（chunkslow.go）：同一源
	// 累计达到 chunkSlowSourceLimit（2）次即从可用源池剔除（reason=slow_source）。成功交付
	// 一片**不**清零——「两次变慢的源」正是实测里吞吐波动 7 倍的元凶，必须换掉。
	slowHits int
	// slowUntil 慢源冷却截止时刻：刚被判慢的源在这之前排到队尾，它的 lane 主动让位，
	// 避免同一条 lane 立刻把同一片领回来继续被同一个慢源钉住（run.mu 保护）。
	slowUntil time.Time
	// tier 该源当前层级（fast/slow/banned；P0-4）。零值 = fast。
	tier chunkSourceTier
	// probeRank 预探测的吞吐排名（1 起；0 = 未参与排名/无样本），供日志与面板展示。
	probeRank int
	// recvBytes / recvStart / recvEnd 本 run 内该源真实接收字节统计（run.mu 保护）：
	// 源池收敛时用胜者实测吞吐作为比例参考（复用真实传输，不额外探测流量）。
	recvBytes int64
	recvStart time.Time
	recvEnd   time.Time
}

// chunkSourcePool 多源分片的源选择器（run.mu 保护：与 lane 计数同锁）。
type chunkSourcePool struct {
	// sources 源列表（胜者源在 [0]；multi 模式其余按速度评分排序）。
	sources []*chunkSource
	// rr round-robin 游标（无 probe 样本时的公平兜底，以及同分时的稳定顺序）。
	rr int
	// perSource 慢层（旧语义）单源在飞上限：chunked-download-per-source（默认 1，[1,4]）。
	// winnerOnly 时忽略。
	perSource int
	// fastPerSource 快层单源在飞上限：chunked-download-fast-per-source（默认 4）。
	// 这是修 multi 模式「3 源 × 1 = 只有 3 路、打不过 winner 8 路」天花板的关键项；
	// winnerOnly 时忽略。
	fastPerSource int
	// slowTierEnabled 慢层总开关（chunked-download-slow-tier-enabled，默认 false）：
	// false 时慢层源保留在池里但不派片（容量也不计），行为等价于旧的「剔除慢源」。
	slowTierEnabled bool
	// slowMaxLanes 慢层总在飞上限（chunked-download-slow-tier-max-lanes，默认 2；
	// 0 = 沿用默认 2——run 构造时已把 0 回落为默认值，池内 0 只表示没有慢层容量；
	// 关闭慢层请用 chunked-download-slow-tier-enabled: false）。
	slowMaxLanes int
	// winnerOnly winner 模式：只使用胜者源，且不限制同一源的并发（保持现有行为）。
	winnerOnly bool
	// singleFastSourceFullLanes 仅 AB 总开关开启时置 true：快层只剩 1 个可用源（典型是
	// 源池收敛后只剩胜者）时，该源容量允许到 maxConcurrencyCap（不再被 fastPerSource=4
	// 硬卡到 4，与 winner 模式 8 路一致）；多快源时仍按 源数×fastPerSource 且不超过上限。
	singleFastSourceFullLanes bool
	// maxConcurrencyCap AB 新引擎的配置并发上限（max-concurrency）；0 = 旧路径不做上限。
	maxConcurrencyCap int
	// probeUntil 预探测占用期的截止时刻（零值 = 没有探测占用）：在此之前的探测中源不
	// 分配给分片 lane；到点后即使探测还没结束也恢复可分配——绝不让一个卡住的探测把
	// 并发爬坡拖住（见 chunkprobe.go）。
	probeUntil time.Time
	// 说明：所有方法都以 “Locked” 结尾，调用方必须持有 run.mu。
}

// newChunkSourcePool 创建源选择器（P0-4：快层与慢层各自的上限分开传）。
func newChunkSourcePool(sources []*chunkSource, fastPerSource, slowPerSource int, slowTierEnabled bool,
	slowMaxLanes int, winnerOnly bool) *chunkSourcePool {
	if fastPerSource < 1 {
		fastPerSource = 1
	}
	if slowPerSource < 1 {
		slowPerSource = 1
	}
	if slowMaxLanes < 0 {
		slowMaxLanes = 0
	}
	return &chunkSourcePool{
		sources:         sources,
		fastPerSource:   fastPerSource,
		perSource:       slowPerSource,
		slowTierEnabled: slowTierEnabled,
		slowMaxLanes:    slowMaxLanes,
		winnerOnly:      winnerOnly,
	}
}

// fastUsableLocked 快层可派源的个数（未剔除 + tier=fast；winnerOnly 模式下最多 1）。
func (p *chunkSourcePool) fastUsableLocked() int {
	if p == nil {
		return 0
	}
	n := 0
	for _, s := range p.sources {
		if s.removed || s.tier != chunkSourceTierFast {
			continue
		}
		if p.winnerOnly && !s.isWinner {
			continue
		}
		n++
	}
	return n
}

// slowUsableLocked 慢层可派源的个数（未剔除 + tier=slow）。
func (p *chunkSourcePool) slowUsableLocked() int {
	if p == nil {
		return 0
	}
	n := 0
	for _, s := range p.sources {
		if s.removed || s.tier != chunkSourceTierSlow {
			continue
		}
		n++
	}
	return n
}

// slowActiveLocked 慢层当前在飞 lane 数（慢层总上限的判据）。
func (p *chunkSourcePool) slowActiveLocked() int {
	if p == nil {
		return 0
	}
	n := 0
	for _, s := range p.sources {
		if s.tier == chunkSourceTierSlow {
			n += s.active
		}
	}
	return n
}

// usableLocked 当前可派片的源数：快层 + （慢层开关打开时的）慢层。
// 慢层关闭时慢源不计入——与旧的「慢源被剔除、容量收缩」口径一致。
func (p *chunkSourcePool) usableLocked() int {
	n := p.fastUsableLocked()
	if p.slowTierEnabled && p.slowMaxLanes > 0 {
		n += p.slowUsableLocked()
	}
	return n
}

// fastPerSourceLimitLocked 快层单源在飞上限：默认 fastPerSource；AB 总开关开启且
// 快层只剩 1 个可用源时允许到 maxConcurrencyCap（单源容量 = max-concurrency，与 winner
// 模式 8 路一致，不再被 fastPerSource=4 硬卡）。run.mu 下调用。
func (p *chunkSourcePool) fastPerSourceLimitLocked() int {
	if p == nil {
		return 1
	}
	limit := p.fastPerSource
	if limit < 1 {
		limit = 1
	}
	if p.singleFastSourceFullLanes && p.maxConcurrencyCap > 0 && p.fastUsableLocked() == 1 {
		limit = p.maxConcurrencyCap
	}
	return limit
}

// fastCapacityLocked 快层容量：多快源 = 源数 × fastPerSource；AB 单快源 = max-concurrency；
// AB 下整体不超过 maxConcurrencyCap。旧路径（singleFastSourceFullLanes=false）保持原口径。
func (p *chunkSourcePool) fastCapacityLocked() int {
	if p == nil {
		return 0
	}
	n := p.fastUsableLocked()
	if n <= 0 {
		return 0
	}
	capacity := n * p.fastPerSource
	if p.singleFastSourceFullLanes && p.maxConcurrencyCap > 0 {
		if n == 1 {
			capacity = p.maxConcurrencyCap
		}
		if capacity > p.maxConcurrencyCap {
			capacity = p.maxConcurrencyCap
		}
	}
	return capacity
}

// capacityLocked 当前真实 lane 容量：multi = 快层容量 +
// min(慢层总上限, 慢层源数 × 慢层单源上限)；winnerOnly = 0（调用方对 winnerOnly 不应用
// 容量收窄，保持现有「同一源内 K 路分片」行为）。
func (p *chunkSourcePool) capacityLocked() int {
	if p == nil || p.winnerOnly {
		return 0
	}
	capacity := p.fastCapacityLocked()
	if p.slowTierEnabled && p.slowMaxLanes > 0 {
		slow := p.slowUsableLocked() * p.perSource
		if slow > p.slowMaxLanes {
			slow = p.slowMaxLanes
		}
		capacity += slow
		if p.singleFastSourceFullLanes && p.maxConcurrencyCap > 0 && capacity > p.maxConcurrencyCap {
			capacity = p.maxConcurrencyCap
		}
	}
	return capacity
}

// fastSaturatedLocked 快层是否已全部达到快层单源上限（P0-4 慢层准入的第一个条件）：
// 只有「所有快源都拉满了」才值得让慢源分走带宽；冷却/探测中的快源不计入分母。
func (p *chunkSourcePool) fastSaturatedLocked() bool {
	if p == nil {
		return false
	}
	now := time.Now()
	usable := 0
	for _, s := range p.sources {
		if s.removed || s.tier != chunkSourceTierFast {
			continue
		}
		if s.probing && now.Before(p.probeUntil) {
			continue
		}
		if !s.slowUntil.IsZero() && now.Before(s.slowUntil) {
			continue
		}
		usable++
		if s.active < p.fastPerSourceLimitLocked() {
			return false
		}
	}
	return usable > 0
}

// probeHeldLocked 该源是否处于预探测占用期（probeUntil 之前暂不分配/不竞速）。
func (p *chunkSourcePool) probeHeldLocked(s *chunkSource, now time.Time) bool {
	return p != nil && s != nil && s.probing && now.Before(p.probeUntil)
}

// fastEligibleLocked 快层源此刻是否可派片（未剔除、快层、不在探测占用/慢源冷却期、
// 未达快层单源上限）。
func (p *chunkSourcePool) fastEligibleLocked(s *chunkSource, now time.Time) bool {
	if s == nil || s.removed || s.tier != chunkSourceTierFast {
		return false
	}
	// 预探测占用期内的源暂不分配（到点即恢复，绝不无限期阻塞分片 lane）
	if p.probeHeldLocked(s, now) {
		return false
	}
	// 慢源冷却期内的源不分配（见 pickLocked 头注释）
	if !s.slowUntil.IsZero() && now.Before(s.slowUntil) {
		return false
	}
	return s.active < p.fastPerSourceLimitLocked()
}

// pickLocked 快层选源（P0-5）：先按 `score=(active+1)/weight` 取最小，weight =
// max(0.5, probeBps/最快源 probeBps)（借 net-merge 的「加权 + 忙度」调度）；没有任何
// probe 样本时退化为既有 round-robin（冷启动保持公平，绝不因为一次探测抖动永久惩罚源）。
//
// winnerOnly 模式只返回胜者源（且不检查 active 上限）。
//
// 慢层源一律不由本函数返回：慢源准入是 pickSlowLocked + chunkmerge 的准入公式，
// 绝不因为「快层都忙」就悄悄把慢源混进常规派片（实测混慢源会被头阻塞放大）。
func (p *chunkSourcePool) pickLocked() *chunkSource {
	if p == nil || len(p.sources) == 0 {
		return nil
	}
	n := len(p.sources)
	now := time.Now()
	if p.winnerOnly {
		for i := 0; i < n; i++ {
			idx := (p.rr + i) % n
			s := p.sources[idx]
			if s.removed || !s.isWinner {
				continue
			}
			p.rr = (idx + 1) % n
			return s
		}
		return nil
	}
	// 采样快层最快速率：没有样本（全部未探测/探测失败）时走 round-robin 兜底。
	best := 0.0
	for _, s := range p.sources {
		if !p.fastEligibleLocked(s, now) {
			continue
		}
		if s.probeBps > best {
			best = s.probeBps
		}
	}
	if best <= 0 {
		for i := 0; i < n; i++ {
			idx := (p.rr + i) % n
			s := p.sources[idx]
			if !p.fastEligibleLocked(s, now) {
				continue
			}
			p.rr = (idx + 1) % n
			return s
		}
		return nil
	}
	bestIdx := -1
	bestScore := 0.0
	for i := 0; i < n; i++ {
		idx := (p.rr + i) % n
		s := p.sources[idx]
		if !p.fastEligibleLocked(s, now) {
			continue
		}
		w := 1.0
		if s.probeBps > 0 {
			w = s.probeBps / best
			if w < 0.5 {
				w = 0.5 // 权重下限 0.5（net-merge 同款）：慢链路仍能拿约 1/3 新片
			}
			if w > 1 {
				w = 1
			}
		}
		score := float64(s.active+1) / w
		if bestIdx < 0 || score < bestScore {
			bestIdx = idx
			bestScore = score
		}
	}
	if bestIdx < 0 {
		return nil
	}
	p.rr = (bestIdx + 1) % n
	return p.sources[bestIdx]
}

// pickSlowLocked 慢层选源：只挑 tier=slow、未剔除、不在冷却/探测占用、未达慢层单源上限、
// 且自身 probeBps 不低于慢层下限（weightsOK）的源；同条件下优先当前在飞最少、吞吐最高的。
// 慢层总在飞上限由调用方（chunkmerge 的慢层准入）先判定，这里只做单源约束。
func (p *chunkSourcePool) pickSlowLocked(now time.Time) *chunkSource {
	if p == nil || !p.slowTierEnabled || p.slowMaxLanes <= 0 {
		return nil
	}
	var chosen *chunkSource
	for _, s := range p.sources {
		if s.removed || s.tier != chunkSourceTierSlow {
			continue
		}
		if s.probing && now.Before(p.probeUntil) {
			continue
		}
		if !s.slowUntil.IsZero() && now.Before(s.slowUntil) {
			continue
		}
		if s.active >= p.perSource {
			continue
		}
		if s.probeBps < chunkSlowTierMinBps {
			continue
		}
		if chosen == nil || s.active < chosen.active ||
			(s.active == chosen.active && s.probeBps > chosen.probeBps) {
			chosen = s
		}
	}
	return chosen
}

// fastStatsLocked 快层当前在飞总数与容量（慢层准入判定与日志用）。
func (p *chunkSourcePool) fastStatsLocked() (active, capacity int) {
	if p == nil {
		return 0, 0
	}
	for _, s := range p.sources {
		if s.removed || s.tier != chunkSourceTierFast {
			continue
		}
		active += s.active
	}
	return active, p.fastCapacityLocked()
}

// tierSummaryLocked 源层级摘要（日志/面板）：形如 "fast=2 slow=1 banned=0"。
func (p *chunkSourcePool) tierSummaryLocked() string {
	if p == nil {
		return "fast=0 slow=0 banned=0"
	}
	var fast, slow, banned int
	for _, s := range p.sources {
		switch {
		case s.removed || s.tier == chunkSourceTierBanned:
			banned++
		case s.tier == chunkSourceTierSlow:
			slow++
		default:
			fast++
		}
	}
	return fmt.Sprintf("fast=%d,slow=%d,banned=%d", fast, slow, banned)
}

// buildChunkSources 从展开后的候选构建源池：
//  1. 胜者源永远第一（0 号片优先接管胜者既有连接）；
//  2. winner 模式只保留胜者源（现有行为：全部分片打同一个胜出 URL）；
//  3. multi 模式追加其余候选：排除 selfRef、空 URL、熔断冷却中、URL 重复的候选；
//     顺序取 candidatespeed 的评分排序（无样本时按 round-robin 公平，不永久惩罚冷源）。
func buildChunkSources(s *Server, candidates []candidate, winner candidate, eff config.Options) []*chunkSource {
	out := make([]*chunkSource, 0, len(candidates))
	seen := make(map[string]struct{}, len(candidates)+1)
	add := func(c candidate, isWinner bool) bool {
		if c.url == "" || c.selfRef {
			return false
		}
		if _, ok := seen[c.url]; ok {
			return false
		}
		seen[c.url] = struct{}{}
		out = append(out, &chunkSource{cand: c, isWinner: isWinner})
		return true
	}
	if !add(winner, true) && winner.url != "" {
		// 极端情况：胜者 URL 在候选列表里找不到（理论上不会），仍然要以它为唯一源，
		// 否则分片模式会没有源可用。
		out = append(out, &chunkSource{cand: winner, isWinner: true})
	}
	if !eff.ChunkedSourcesMulti() {
		return out
	}
	order, _ := s.speedOrder(candidates, eff, 0)
	now := s.speed.nowTime()
	skippedBreaker := 0
	for _, idx := range order {
		c := candidates[idx]
		if c.selfRef || c.url == "" {
			continue
		}
		if _, ok := seen[c.url]; ok {
			continue
		}
		if eff.URLRedirectSpeedAware {
			st := s.speed.stateAt(candidateSpeedKey(c.url), now, eff)
			if st.breaker {
				skippedBreaker++
				s.log.Debug("多源分片跳过熔断冷却中的候选源",
					"candidate", truncate(c.url, 300),
					"reason", chunkSourceReasonBreaker,
					"cooldown", st.breakerUntil.Sub(now).Round(time.Second).String())
				continue
			}
		}
		add(c, false)
	}
	if len(out) > 1 {
		s.log.Info("多源分片源池已构建（按候选速度评分排序，单源在飞受限）",
			"sources", len(out), "candidates", len(candidates),
			"skipped_breaker", skippedBreaker,
			"per_source", eff.ChunkedDownloadPerSource,
			"per_source_fast", eff.ChunkedDownloadFastPerSource,
			"slow_tier", eff.ChunkedDownloadSlowTierEnabled,
			"rule", eff.Rule)
	}
	return out
}

// markSourceBadLocked 把源标记为不可用（run.mu 下调用）。
//
// window=true 才累计一次自适应窗口失败——**只有数据通路退化**（读中途失败/超时/EOF、
// 确认的跨源内容不一致）才允许置 true；源能力问题（忽略 Range / 401 / 403 / 525 / HTML /
// DNS 或建连失败）绝不累计（实测：开头连剔 7 个坏源把并发从 8 砸到 2，而真实可用容量是 3）。
//
// 源被剔除后立即把期望路数收窄到新的「可用源数 × 单源上限」（clampLanesLocked），
// 不等下一次窗口结算——任何时刻都不允许出现 lanes=6 而可用容量只有 2 的状态。
//
// 返回 true = 本次是首次剔除（调用方据此决定是否输出日志）。
func (run *chunkDownloadRun) markSourceBadLocked(src *chunkSource, reason string, window bool) bool {
	if src == nil || src.removed {
		return false
	}
	src.removed = true
	src.probing = false
	src.removeReason = reason
	src.removedAt = time.Now()
	src.tier = chunkSourceTierBanned
	if reason == chunkSourceReasonRangeUnsupported {
		src.rangeUnsupported = true
	}
	if window {
		run.windowFailures++
	}
	// 容量收缩立即生效（desired / 自适应路数一起钳制）
	run.clampLanesLocked()
	// 快层源全部被剔除：置回退标记，由合并循环立即回退胜者单流（已发字节不回退）。
	// 这里必须看「快层可用源数」而不是 usableLocked：慢层源（慢层开启时计入 usable）
	// 永远不能供首片/游标片，快层为空时它们救不了场——不看快层就会死等（游标片没人拉）。
	if run.pool != nil && run.pool.fastUsableLocked() == 0 && !run.fallbackActive {
		run.needFallback = true
	}
	run.cond.Broadcast()
	return true
}

// markSourceBad 加锁版 markSourceBad + 日志（reason 枚举、候选、剩余可用源数、
// 是否计入窗口失败）。
func (run *chunkDownloadRun) markSourceBad(src *chunkSource, kind chunkSourceFailure, cause error) {
	if src == nil {
		return
	}
	run.mu.Lock()
	first := run.markSourceBadLocked(src, kind.reason, kind.window)
	usable, desired := 0, 0
	if run.pool != nil {
		usable = run.pool.usableLocked()
	}
	desired = run.desired
	run.mu.Unlock()
	if !first {
		return
	}
	args := run.labels.attrs(run.logSource, "rule", run.eff.Rule,
		"candidate", truncate(src.cand.url, 300), "reason", kind.reason,
		"usable_sources", usable, "per_source", run.perSource,
		"per_source_fast", run.fastPerSource, "tier", src.tier.String(),
		"lanes", desired, "window_failure", kind.window,
		"mode", run.sourcesMode)
	if cause != nil {
		args = append(args, "err", cause)
	}
	run.s.log.Warn("多源分片剔除一个源（其余分片改由其它源续拉，绝不因单源坏而整体回退）", args...)
	run.broadcast()
}

// markSourceBadPreprobe 预探测判定该源不可用时的剔除 + 日志（chunkprobe.go）：
// 与运行期剔除同一套语义（立即收缩容量、绝不整体回退），但预探测永远不计窗口失败
// （它本来就是「筛掉不能承担分片的源」，不是网络退化的证据）。
func (run *chunkDownloadRun) markSourceBadPreprobe(src *chunkSource, reason string, cause error) {
	if src == nil {
		return
	}
	run.mu.Lock()
	first := run.markSourceBadLocked(src, reason, false)
	usable, desired := 0, 0
	if run.pool != nil {
		usable = run.pool.usableLocked()
	}
	desired = run.desired
	run.mu.Unlock()
	if !first {
		return
	}
	args := run.labels.attrs(run.logSource, "rule", run.eff.Rule,
		"candidate", truncate(src.cand.url, 300), "reason", reason,
		"usable_sources", usable, "per_source", run.perSource,
		"per_source_fast", run.fastPerSource, "tier", src.tier.String(),
		"lanes", desired, "window_failure", false,
		"mode", run.sourcesMode)
	if cause != nil {
		args = append(args, "err", cause)
	}
	run.s.log.Warn("多源分片预探测剔除不可用源（不进入源池，不计入自适应窗口失败）", args...)
	run.broadcast()
}

// noteSourceDelivered 某源成功交付一片：清零连续软失败计数（run.mu 下调用）。
func (run *chunkDownloadRun) noteSourceDeliveredLocked(src *chunkSource) {
	if src != nil {
		src.failures = 0
	}
}

// failSourceSoft 记录一次软失败（读失败/超时/中途 EOF/建连失败）：达到阈值即剔除该源，
// 剔除原因与「是否计入窗口失败」由 kind 决定（见 chunkSourceFailure）。
// 返回 true = 已剔除。
func (run *chunkDownloadRun) failSourceSoft(src *chunkSource, kind chunkSourceFailure, cause error) bool {
	if src == nil {
		return false
	}
	run.mu.Lock()
	if src.removed {
		run.mu.Unlock()
		return true
	}
	src.failures++
	reached := src.failures >= chunkSourceFailureLimit
	run.mu.Unlock()
	if reached {
		run.markSourceBad(src, kind, cause)
	}
	return reached
}

// requeueTask 把未拉完的片重新排队（换源续拉）：保留已收到的字节，绝不回退/重复。
// 任务已被作废/完成时忽略。
func (run *chunkDownloadRun) requeueTask(task *chunkTask) {
	if task == nil {
		return
	}
	run.mu.Lock()
	run.requeueTaskLocked(task)
	run.mu.Unlock()
}

// requeueTaskLocked requeueTask 的持锁版（run.mu 下调用；源剔除 / 预探测收敛路径用）。
func (run *chunkDownloadRun) requeueTaskLocked(task *chunkTask) {
	if run.aborted || task == nil || task.abandoned || task.state == chunkTaskDone {
		return
	}
	// work-stealing：若该块正躺在某个 worker 的本地预取窗口里（尚未领取），先从本地队列
	// 移除，避免「本地 + 全局」两份条目造成重复领取（锁序 run.mu -> ws.mu）。
	if run.ws != nil {
		run.ws.removeLocal(task)
	}
	// 已经在该队列里就不重复入队（源剔除与重试路径可能重复调用）
	for _, t := range run.requeued {
		if t == task {
			run.releaseWSBufferSlotLocked(task)
			return
		}
	}
	// 重新排队释放本 run 的全局缓冲槽（下一次真正读块前再 acquire；块已收部分字节保留，
	// 仍按 start+received 续拉；与既有分片模式语义一致，最终由按偏移 guard + 整文件 sha256 把关）。
	run.releaseWSBufferSlotLocked(task)
	task.state = chunkTaskPending
	task.source = nil
	task.owned = false
	run.requeued = append(run.requeued, task)
	run.cond.Broadcast()
}

// requeueTasksOnRemovedSourcesLocked 把「已派给不可再派片源（被剔除 / 被降为慢层且慢层
// 关闭）、尚未收满」的分片放回队列（run.mu 下调用）：下一次领取从 task.received 续拉
// （Range 起点 = start+received），已收字节绝不重放。
//
// 正在被某条 lane 读取/持有的片（owned / res != nil）不在这里动：那条 lane 的读循环会
// 发现源已不可派后自己 requeue（见 chunkfetch.go 的 errChunkSourcePruned）——否则两条
// lane 会同时往同一片缓冲追加字节（重复字节 = 内容错位）。
//
// 只处理「预探测收敛降层/剔除」与「运行期判慢剔除」两类源（见 taskSourcePrunedLocked）：
// 其它剔除（忽略 Range / 内容不一致 / 读失败）由撞上的那条 lane 自己 requeue，不能在这里抢
// ——尤其回退胜者单流场景下胜者源会被标记剔除，但它的单流尾片必须继续按序交付。
//
// 返回本次真正入队的分片数（日志/测试用）。
func (run *chunkDownloadRun) requeueTasksOnRemovedSourcesLocked() int {
	n := 0
	for _, t := range run.tasks {
		if t == nil || t.abandoned || t.state == chunkTaskDone || t.state == chunkTaskFailed {
			continue
		}
		if !run.taskSourcePrunedLocked(t) {
			continue
		}
		if t.owned || t.res != nil {
			continue
		}
		before := len(run.requeued)
		run.requeueTaskLocked(t)
		if len(run.requeued) != before {
			n++
		}
	}
	return n
}

// sourceRemovedLocked 该源是否已被剔除（run.mu 下）。
func (run *chunkDownloadRun) sourceRemovedLocked(src *chunkSource) bool {
	return src != nil && src.removed
}

// taskSourcePruned 该片当前绑定的源是否已在「预探测按实测吞吐收敛」中被剔除（读循环据此
// 收手并交还队列）。
//
// 只认 reason=slow_probe：其它剔除（忽略 Range / 内容不一致 / 读失败）由撞上的那条 lane
// 自己处理；尤其回退胜者单流后胜者源也会被标记剔除，但它的单流尾片必须继续交付——绝不能
// 因为源被剔除就把胜者单流也交还队列（队列里已无源可派，会死等）。
func (run *chunkDownloadRun) taskSourcePruned(task *chunkTask) bool {
	if task == nil {
		return false
	}
	run.mu.Lock()
	defer run.mu.Unlock()
	return run.taskSourcePrunedLocked(task)
}

// taskSourcePrunedLocked 持锁版（run.mu 下调用；语义见 taskSourcePruned）。
//
// 认三种「这个源不该再承担分片」的情形：
//   - slow_source：慢分片看门狗在运行期判定的慢源剔除（下载中途变慢，已 removed）；
//   - tier=slow 且慢层关闭：预探测把它降为慢层（不剔除、行为等价于旧的 slow_probe 剔除），
//     已派给它的分片必须立刻交还队列，由快源续拉；
//   - tier=banned 且 removeReason 是 slow_probe（防御：旧路径/测试直接置的旧标记）。
//
// 都要求 lane 立刻收手把片交还队列——否则被判慢的源会继续占着游标所在的片，白等几十秒
// （正是本次要修的问题）。慢层**打开**时慢源被允许供数，因此不在此收手（由准入公式控制新增）。
func (run *chunkDownloadRun) taskSourcePrunedLocked(task *chunkTask) bool {
	if task == nil || task.source == nil {
		return false
	}
	src := task.source
	if src.removed {
		return src.removeReason == chunkSourceReasonSlowSource ||
			src.removeReason == chunkSourceReasonSlowProbe
	}
	return src.tier == chunkSourceTierSlow && !run.slowTierEnabled
}

// chunkGuardCacheSlots 每片最多缓存的 guard 偏移数：换源续拉时最多记住 2 个偏移的胜者
// 字节（每片 2×64KB 上界，几十片也就几 MB）。超过上限时新偏移覆盖最早缓存项——对账永不
// 跳过（只是可能多取一次网络）。
const chunkGuardCacheSlots = 2

// chunkGuardEntry 某片在某个绝对偏移上的胜者源 guard 缓存项。
type chunkGuardEntry struct {
	// offset 该 guard 对应的绝对偏移（分片请求的 Range 起点 / 续拉偏移）。
	offset int64
	// data 胜者源在 [offset, offset+len(data)) 的字节（guard 校验用）。
	data []byte
	// unavailable 该偏移的 guard 取不到（胜者不支持 Range / 请求失败）：跳过对账并放行。
	unavailable bool
}

// taskGuardAt 取该片在绝对偏移 offset 处的「胜者源同偏移」guard 字节（按偏移缓存）：
//   - 同一偏移只取一次（成功后缓存）；换源续拉时 offset = start+received，因此必须按偏移
//     取，绝不拿片起点 guard 去比片中部字节（错位一个字节就会误判该源内容不一致）；
//   - 每片最多缓存 chunkGuardCacheSlots 个偏移，新偏移覆盖最早的缓存项；
//   - 取不到时 Warn 一次（每流一次）并返回 ok=false：跳过对账、不阻断下载（胜者本身不支持
//     Range 时仍要能靠其它源完成），内容一致性最终仍由 sha256/长度强校验兜底。
//
// 返回值 data 只读共享，调用方不得修改。
func (run *chunkDownloadRun) taskGuardAt(task *chunkTask, offset int64) ([]byte, bool) {
	return run.taskGuardAtContext(run.runContext(), task, offset)
}

// taskGuardAtContext 与 taskGuardAt 相同，但 guard Range 请求受传入 ctx 取消（尾部竞速
// 传 raceCtx：客户端断开/胜出 cancel 时 guard 请求必须立刻收手，不能继续挂在 run.r 上）。
func (run *chunkDownloadRun) taskGuardAtContext(ctx context.Context, task *chunkTask, offset int64) ([]byte, bool) {
	if task == nil {
		return nil, false
	}
	if ctx == nil {
		ctx = run.runContext()
	}
	task.guardMu.Lock()
	for _, e := range task.guardCache {
		if e.offset == offset {
			data, ok := e.data, !e.unavailable
			task.guardMu.Unlock()
			return data, ok
		}
	}
	task.guardMu.Unlock()
	if ctx.Err() != nil {
		return nil, false
	}
	data, ok := run.fetchGuardAtContext(ctx, task, offset)
	if ctx.Err() != nil {
		// 取消导致的 guard 不可用不写入缓存（避免把「取消」当成源不支持 Range 的结论）
		return nil, false
	}
	task.guardMu.Lock()
	// 换源并发时可能已有别的 lane 缓存了同一偏移：直接采用缓存，避免重复项占满槽位
	for _, e := range task.guardCache {
		if e.offset == offset {
			data, ok = e.data, !e.unavailable
			task.guardMu.Unlock()
			return data, ok
		}
	}
	if len(task.guardCache) >= chunkGuardCacheSlots {
		// 覆盖最早的缓存项（FIFO）：槽位固定，内存上界与换源次数无关
		task.guardCache = task.guardCache[1:]
	}
	task.guardCache = append(task.guardCache, chunkGuardEntry{offset: offset, data: data, unavailable: !ok})
	task.guardMu.Unlock()
	return data, ok
}

// invalidateGuardAt 失效该片在绝对偏移 offset 的 guard 缓存（尤其 unavailable=true 记录），
// 使后续重试重新向胜者源取 guard 对账；其它偏移缓存不受影响。guard 不可得不是源坏，
// 绝不能因为一次取消/胜者源临时失败把「不可用」永久缓存成源内容问题。
func (run *chunkDownloadRun) invalidateGuardAt(task *chunkTask, offset int64) {
	if task == nil {
		return
	}
	task.guardMu.Lock()
	kept := task.guardCache[:0]
	for _, e := range task.guardCache {
		if e.offset == offset {
			continue
		}
		kept = append(kept, e)
	}
	task.guardCache = kept
	task.guardMu.Unlock()
}

// fetchGuardAt 向胜者候选发一条 Range 取 offset 处的 guard 字节（不缓存、不持锁）：
//   - 长度 = min(64KB, 该片剩余字节)：片尾不足 64KB 时只取剩余部分；
//   - 复用胜者候选的连接配置（http-proxy/insecure/auth/超时），绝不另造回源逻辑；
//   - 必须 206 + 合法 Content-Range + 完整字节才可用，否则 Warn 并返回 ok=false。
func (run *chunkDownloadRun) fetchGuardAt(task *chunkTask, offset int64) ([]byte, bool) {
	return run.fetchGuardAtContext(run.runContext(), task, offset)
}

// fetchGuardAtContext 带取消上下文的 guard 获取（尾部竞速使用 raceCtx；普通分片路径
// 通过 fetchGuardAt 传 run.r.Context()）。
func (run *chunkDownloadRun) fetchGuardAtContext(ctx context.Context, task *chunkTask, offset int64) ([]byte, bool) {
	if ctx == nil {
		ctx = run.runContext()
	}
	if ctx.Err() != nil {
		return nil, false
	}
	run.mu.Lock()
	start, end := task.start, task.end
	run.mu.Unlock()
	if offset < start || offset > end {
		return nil, false
	}
	n := end - offset + 1
	if n > chunkGuardBytes {
		n = chunkGuardBytes
	}
	guardEnd := offset + n - 1
	res, err := run.s.startUpstream(ctx, run.r, run.cand, run.eff,
		fmt.Sprintf("bytes=%d-%d", offset, guardEnd), nil, nil)
	if err != nil {
		if ctx.Err() != nil {
			return nil, false
		}
		run.warnGuardUnavailable(task, offset, guardEnd, n, err)
		return nil, false
	}
	defer res.Close()
	if ctx.Err() != nil {
		return nil, false
	}
	if verr := validateChunkRange(res.status, res.header, offset, guardEnd, run.total); verr != nil {
		run.warnGuardUnavailable(task, offset, guardEnd, n, verr)
		return nil, false
	}
	buf := make([]byte, 0, n)
	if len(res.first) > 0 {
		take := len(res.first)
		if int64(take) > n {
			take = int(n)
		}
		buf = append(buf, res.first[:take]...)
	}
	for int64(len(buf)) < n && res.body != nil {
		if ctx.Err() != nil {
			return nil, false
		}
		need := n - int64(len(buf))
		if need > chunkReadBufSize {
			need = chunkReadBufSize
		}
		tmp := make([]byte, int(need))
		m, rerr := io.ReadFull(res.body, tmp)
		if m > 0 {
			// res.first 已在 readProbeFirst 计 netRecv+限速；这里只对 body 后续读取统一计量
			// 并消费限速，取消错误必须立即中止（返回 false，不把未对账内容当成功）。
			if terr := chunkNetRecvThrottle(ctx, int64(m)); terr != nil {
				return nil, false
			}
			buf = append(buf, tmp[:m]...)
		}
		if rerr != nil {
			if ctx.Err() != nil {
				return nil, false
			}
			break
		}
	}
	if ctx.Err() != nil {
		return nil, false
	}
	if int64(len(buf)) < n {
		run.warnGuardUnavailable(task, offset, guardEnd, n,
			fmt.Errorf("guard 字节不足（已收 %d/%d）", len(buf), n))
		return nil, false
	}
	return buf, true
}

// warnGuardUnavailable guard 不可用时只输出一次 Warn（每次下载一次）：胜者不支持 Range
// 时每个分片边界都会触发，逐片输出会把日志刷爆；但必须让运维知道「本流只做了
// Content-Range 校验、没有跨源内容对账」。
func (run *chunkDownloadRun) warnGuardUnavailable(task *chunkTask, offset, end, n int64, cause error) {
	run.mu.Lock()
	first := !run.guardWarned
	run.guardWarned = true
	run.mu.Unlock()
	if !first {
		return
	}
	shard := 0
	if task != nil {
		shard = task.index
	}
	run.s.log.Warn("多源分片取胜者同偏移 guard 失败，跳过跨源对账（只保留 Content-Range + 最终 sha256 校验）",
		run.labels.attrs(run.logSource, "rule", run.eff.Rule,
			"candidate", truncate(run.cand.url, 300),
			"shard", shard, "range_start", offset, "range_end", end,
			"guard_bytes", n, "guard", "unavailable", "err", cause)...)
}

// guardMatchesBytes 把某源读到的片首字节与胜者 guard 逐字节比较（纯函数，可单测）：
// guard 为空（不可用）时返回 true —— 跳过对账，Warn 已在 taskGuardAt 里输出。
// 前缀不足 guard 长度一律判不一致（短读不能当成「内容相同」）。
func guardMatchesBytes(guard, prefix []byte) bool {
	if len(guard) == 0 {
		return true
	}
	if len(prefix) < len(guard) {
		return false
	}
	return bytes.Equal(prefix[:len(guard)], guard)
}

// guardMatchesAt 按绝对偏移取胜者 guard 并比较（竞速路径用；guard 不可用时返回 true）。
func (run *chunkDownloadRun) guardMatchesAt(task *chunkTask, offset int64, prefix []byte) bool {
	data, ok := run.taskGuardAt(task, offset)
	if !ok || len(data) == 0 {
		return true
	}
	return guardMatchesBytes(data, prefix)
}

// sourceStatsLocked 统计当前源池状态（日志/测试用）：可用源数、已剔除源数。
func (run *chunkDownloadRun) sourceStatsLocked() (usable, removed int) {
	if run.pool == nil {
		return 0, 0
	}
	for _, s := range run.pool.sources {
		if s.removed {
			removed++
		} else {
			usable++
		}
	}
	return usable, removed
}
