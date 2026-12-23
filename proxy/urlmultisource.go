// urlmultisource.go —— 多源加速的「来源类型 + 启用门槛」判定（P1-2 的入口）：
//
// 现有「慢速升级多源续传 + 时间驱动多源补充」原本只对 type=docker 的**路径目标**（单层
// blob）生效，因为那条路径才走流式透传。完整 URL 目标（GitHub release 资产是典型）也是
// 「单连接 + 上游限速」的重灾区，且镜像站之间吞吐差到 14 倍——本文件把同一套能力扩展到
// 大体积完整 URL 目标，并集中给出：
//   - 两条通道的来源类型（日志 source_type=docker|url）；
//   - 完整 URL 通道的启用门槛（尺寸 + Range 能力）与全部 reason 枚举；
//   - 完整 URL 续传响应的加严校验（validateURLResumeRange）；
//   - 完整 URL 通道的判定辅助（responseRangeCapable 等）。
// 合并器、加源逻辑、剪枝、内容对账全部复用 slowdownload.go 的既有实现（禁止第二套）。
//
// 为什么完整 URL 目标要比 docker blob 多两道门槛（尺寸 / Range）：
//   - 尺寸：多开一路源要付一次 TLS 建连（现场实测约 3.5s）与一次 Range 探测，几十 KB
//     的小文件拼接收益为负；
//   - Range：docker blob 按 digest 寻址、内容不可变，任意候选同 digest 内容一致；完整
//     URL 目标没有内容地址校验（⚠ 写缓存前的 sha256 强校验只对 docker blob 生效，
//     完整 URL 通道没有 sha256 兜底），只能靠「同一目标 URL 的镜像候选 + 206 与
//     Content-Range 起点/终点/总长严格一致 + 有序拼接 + 有序游标推进到 knownTotal」保证
//     同一次请求内的内容一致。上游不声明支持 Range 时补源只会拿到 200 全量响应（拼接
//     必然错位），因此直接不启用。
//
// 安全边界（实现见 slowdownload.go 的 settleSlowResume / validateURLResumeRange）：
//   - 只对「本次请求展开出的镜像候选」补源——它们都是同一目标 URL 的镜像形式；
//   - 每个续传响应必须 206，且 Content-Range 的起点等于请求偏移、终点不超出请求区间、
//     对象总长等于本次已知总长（声明总长不同 = 镜像内容不一致，立即剪枝该源）；
//   - 不一致即剪枝该源，绝不回退已发给客户端的字节（合并游标只前进）；
//   - 跨镜像**没有**摘要兜底：同一目标 URL 的不同镜像若内容版本不同但总长恰好相同，
//     本通道拦不住（详见 README 的「内容一致性保证」说明；如需强保证应改用按 digest
//     寻址的 docker blob 通道）。

package proxy

import (
	"fmt"
	"net/http"
	"strconv"
	"strings"

	"proxy-cache/config"
)

// 多源加速的来源类型（日志 source_type 字段的取值）。
const (
	// multiSourceDocker type=docker 规则的路径目标（单层 blob）：既有通道，语义不变。
	multiSourceDocker = "docker"
	// multiSourceURL 大体积完整 URL 目标（GitHub release 资产等）：本文件新增的通道。
	multiSourceURL = "url"
)

// 多源加速「进入 / 不进入」的原因枚举（日志 reason 字段；与 slowdownload.go 既有的
// blobAddReason* 同一风格，新增值已写进 README 的枚举说明）。
const (
	// multiSourceReasonSlowWindow 进入原因：判速窗口到期且窗口平均速率低于阈值
	//（slow-download-speed），即「下载过慢」触发。
	multiSourceReasonSlowWindow = "slow_window"
	// multiSourceReasonInterval 进入原因：时间驱动补充间隔
	//（blob-concurrency-interval）到期，不看速率直接补源。
	multiSourceReasonInterval = "supplement_interval"
	// multiSourceReasonURLDisabled 完整 URL 通道关闭：slow-download-url-targets=false。
	multiSourceReasonURLDisabled = "url_target_disabled"
	// multiSourceReasonURLTooSmall 完整 URL 通道未启用：对象体积小于
	// slow-download-url-min-size（小文件多源拼接收益为负）。
	multiSourceReasonURLTooSmall = "url_target_too_small"
	// multiSourceReasonURLNoRange 完整 URL 通道未启用：上游未声明支持 Range
	//（既非 206，也没有 `Accept-Ranges: bytes`），补源必然拿到 200 全量。
	multiSourceReasonURLNoRange = "url_no_range_support"
	// multiSourceReasonNotFullURL 完整 URL 通道未启用：目标是路径目标且规则不是 docker
	//（此类目标本来也不走流式管线，防御性留痕）。
	multiSourceReasonNotFullURL = "not_full_url"
	// multiSourceReasonNotGet 完整 URL 通道未启用：非 GET 请求（HEAD 无 body，补源无意义）。
	multiSourceReasonNotGet = "not_get"
	// multiSourceReasonNonIdentityEncoding 归一化直供（胜者为传输编码表示）禁用多源升级：
	// 补源按 identity 偏移拼字节，与编码胜者的压缩域字节混流必然损坏（A 规则：编码源仅
	// 整流参与单流路径）。
	multiSourceReasonNonIdentityEncoding = "non_identity_encoding"
)

// multiSourcePlan 一次流式回源的「多源加速计划」（判定结果 + 日志字段来源）。
type multiSourcePlan struct {
	// enabled 本次流是否允许启用多源加速（判速升级与时间驱动补充共用此开关）。
	enabled bool
	// sourceType 来源类型（multiSourceDocker / multiSourceURL，日志 source_type）。
	sourceType string
	// reason 未启用原因（enabled=true 时为空；枚举见上方 multiSourceReason*）。
	reason string
}

// resolveMultiSource 判定本次流式回源能否启用多源加速（判定顺序 = 先通道、再安全门槛）：
//
//	docker 通道（旧语义，完全不变）：命中规则 type=docker 即启用——单层 blob 的
//	内容不可变性由 digest 寻址保证，尺寸/Range 门槛由既有判速与 manifest 兜底逻辑处理；
//	完整 URL 通道（新增）：GET + 完整 URL 目标 + 非 docker 规则 + slow-download-url-targets
//	开启 + 上游声明的对象体积 ≥ slow-download-url-min-size + 候选数 ≥ 2 + 上游声明支持
//	Range，六项全部满足才启用。
//
// res 为竞速胜出的探测结果（用它读上游声明的 Content-Length / Content-Range 与
// Accept-Ranges；**绝不为判定额外发请求或预读 body**）。
func resolveMultiSource(r *http.Request, target string, res *probeResult, eff config.Options, candidateCount int) multiSourcePlan {
	// docker 通道：与旧版门控完全一致（旧版的 RuleType 判断原样保留，行为零变化）
	if eff.RuleType == config.RuleTypeDocker {
		return multiSourcePlan{enabled: true, sourceType: multiSourceDocker}
	}
	// //////////////////  完整 URL 通道的门槛  start  ////////////////////////////////////////
	if !eff.SlowDownloadURLTargets {
		return multiSourcePlan{sourceType: multiSourceURL, reason: multiSourceReasonURLDisabled}
	}
	if r.Method != http.MethodGet {
		return multiSourcePlan{sourceType: multiSourceURL, reason: multiSourceReasonNotGet}
	}
	if isPathTarget(target) {
		// 防御分支：非 docker 规则的路径目标不走流式管线（handleGet 的 streaming 判定），
		// 正常到不了这里；留痕避免将来改动后静默失效。
		return multiSourcePlan{sourceType: multiSourceURL, reason: multiSourceReasonNotFullURL}
	}
	if candidateCount < 2 {
		return multiSourcePlan{sourceType: multiSourceURL, reason: blobAddReasonCandidatesLT2}
	}
	total, totalOK := multiSourceObjectTotal(res)
	if !totalOK || total <= 0 {
		// 总长不可知：既无法判尺寸门槛，也无法算剩余量（与 docker 通道的
		// content_length_unknown 同一语义，复用既有枚举）
		return multiSourcePlan{sourceType: multiSourceURL, reason: blobAddReasonTotalUnknown}
	}
	if eff.SlowDownloadURLMinSize > 0 && total < eff.SlowDownloadURLMinSize {
		return multiSourcePlan{sourceType: multiSourceURL, reason: multiSourceReasonURLTooSmall}
	}
	if !responseRangeCapable(res.status, res.header) {
		return multiSourcePlan{sourceType: multiSourceURL, reason: multiSourceReasonURLNoRange}
	}
	return multiSourcePlan{enabled: true, sourceType: multiSourceURL}
	// //////////////////  完整 URL 通道的门槛  end  //////////////////////////////////////////
}

// multiSourceObjectTotal 读取上游声明的对象总长（200 = Content-Length；206 = Content-Range
// 的总长段）。拿不到（缺头 / 解析失败 / 总长为 "*"）返回 ok=false——完整 URL 通道要求
// 总长已知，才能同时判「尺寸门槛」与「剩余量门槛」。
func multiSourceObjectTotal(res *probeResult) (int64, bool) {
	if res == nil {
		return 0, false
	}
	_, knownTotal, _, ok := slowEscalationTarget(res.status, res.header)
	if !ok || knownTotal <= 0 {
		return 0, false
	}
	return knownTotal, true
}

// responseRangeCapable 判定上游响应是否声明支持 Range 续传（完整 URL 通道的硬门槛）：
//   - 206 响应本身就是「按 Range 返回」的证明；
//   - 200 响应须带 `Accept-Ranges: bytes`（大小写/空白容忍）。
//
// 只用响应头判定，绝不为了探测 Range 而额外发一次请求——额外请求要再付一次 TLS 建连
// （现场实测约 3.5s），而且真实续传时 settleSlowResume 仍会做 206 + Content-Range 的
// 严格校验（声明不支持却仍可用的上游会退化为「不补源」，属安全侧退化）。
func responseRangeCapable(status int, header http.Header) bool {
	if status == http.StatusPartialContent {
		return true
	}
	for _, v := range header.Values("Accept-Ranges") {
		for _, part := range strings.Split(v, ",") {
			if strings.EqualFold(strings.TrimSpace(part), "bytes") {
				return true
			}
		}
	}
	return false
}

// validateURLResumeRange 完整 URL 目标的续传响应校验（在 validateResumeResponse 之上加严）：
//  1. 复用既有校验：必须 206、Content-Range 可解析、起点等于请求偏移、Content-Length
//     与区间长度一致；
//  2. 复用两条通道共用的「声明终点不得超出请求终点」校验（validateResumeRangeEnd，
//     wantEnd >= 0 时）——闭区间续传的上游若擅自拉长，其区间语义不可信；
//  3. 新增：声明对象总长必须等于本次已知总长（wantTotal > 0 时）——完整 URL 目标不具备
//     blob 那样的内容地址，各镜像站可能同步到不同版本；总长不同即内容不同，拼进来必然
//     是坏数据，立即剪枝该源。
//
// wantEnd < 0 表示开区间（bytes=N-），不校验终点；wantTotal <= 0 表示总长不可知，不校验。
func validateURLResumeRange(status int, header http.Header, offset, wantEnd, wantTotal int64) error {
	if err := validateResumeResponse(status, header, offset); err != nil {
		return err
	}
	if err := validateResumeRangeEnd(header, wantEnd); err != nil {
		return err
	}
	start, _, total, ok := parseContentRange(header.Get("Content-Range"))
	if !ok {
		// validateResumeResponse 已保证可解析，这里只是防御（等价于「声明不可信」）
		return fmt.Errorf("续传响应缺少可解析的 Content-Range 头")
	}
	if wantTotal > 0 && total != wantTotal {
		return fmt.Errorf("续传响应 Content-Range 总长 %d ≠ 本次目标总长 %d（镜像内容不一致，拒绝拼接）", total, wantTotal)
	}
	if start != offset {
		return fmt.Errorf("续传响应 Content-Range 起始 %d ≠ 请求偏移 %d", start, offset)
	}
	// Content-Length 与区间长度的一致性已由 validateResumeResponse 校验；这里再兜一次
	// 「声明长度非 0 时不得为负」的解析防御（异常上游可能回 Content-Length: -1）
	if cl := strings.TrimSpace(header.Get("Content-Length")); cl != "" {
		if v, err := strconv.ParseInt(cl, 10, 64); err == nil && v < 0 {
			return fmt.Errorf("续传响应 Content-Length 为负数（%d），声明不可信", v)
		}
	}
	return nil
}
