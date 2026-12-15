// probe.go —— url-redirect 候选管线的「探测式」单次上游尝试：
// 响应头可用（含 401 token dance 的第二次响应）且成功判据可判定（首块读出或 EOF）
// 即返回，body 保持活体，由调用方决定流式透传（GET 路径目标缓存 MISS）还是
// 排干成完整 Entry（HEAD / 完整 URL 缓冲回放）。
//
// 探测预算（probe-timeout）只覆盖「发出请求 → **最终响应头到达**」的探测阶段（含 token
// dance 全程）——响应头到手即算探测成功（onHeaders 回调即停表），**不把「首块 body 到达」
// 算进预算**（现场：1ms.run 已回 206，仍因等首块被 5s 预算判硬失败丢弃）；到期取消该次
// 尝试并按硬失败快切下一候选。探测通过后预算即解除，后续读 body 不受它约束（仍受
// http-timeout / read-timeout 约束，建连本身由 connect-timeout 负责，见 probeCandidateAttempt）。

package proxy

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"proxy-cache/cache"
	"proxy-cache/config"
)

// probeFirstChunkLimit 探测阶段首块读取上限：success-check=content 只需判定
// 「body 非空」，读到首块即停，剩余 body 留给 commit 后的流式透传/缓冲排干阶段。
const probeFirstChunkLimit = 64 << 10

// probeResult 是一次上游尝试探测阶段的结果（资源所有权随返回值移交调用方：
// 活体 body、read-timeout 看门狗、http-timeout/探测预算的 ctx 取消链都挂在
// onClose 链上，由 Close 在流结束/放弃时统一释放）。
type probeResult struct {
	// status 上游响应状态码。
	status int
	// header 深拷贝后的上游响应头（透传给客户端 / 写入缓存条目）。
	header http.Header
	// first 探测阶段读到的首块（≤probeFirstChunkLimit；HEAD/304 等无 body 时为空）。
	first []byte
	// body 活体响应体（首块之后的部分）；nil = 已无数据（HEAD / 304 / 探测期已到 EOF）。
	body io.ReadCloser
	// eof 探测阶段是否已读到 EOF。
	eof bool
	// url 本次尝试的候选 URL（观测与日志）。
	url string
	// danced 是否完成过 401 匿名 token dance（dance 后仍 401 → 硬失败依据）。
	danced bool
	// wd 本次尝试的 read-timeout 看门狗（活体 body 读取仍需经它记进度）。
	wd *progressWatchdog

	// //////////////////  候选成败结算（熔断/速度状态机的唯一入口）  start  ////////////////
	// outcomeSettle 保证一次胜出结果的成功/失败只结算一次：流式路径有多个出口
	//（干净 EOF / 读上游失败 / 客户端断开），任何两个出口都不会重复计数。
	outcomeSettle sync.Once
	// pendingSuccess 探测通过但成功尚待「body 完整交付」确认（见 probeNeedsDeliveryConfirm）：
	// 为真时成功由调用方在排干完成 / 干净 EOF 时经 settleDelivered 记入；否则探测通过即
	// 已在 candidates.go 当场结算（HEAD / 304 / 探测期已到 EOF 等无 body 语义的尝试）。
	pendingSuccess bool
	// pendingSrv 结算成功/失败时要写入的 Server（速度记忆与熔断状态机所有者）。
	pendingSrv *Server
	// pendingEff 结算时使用的生效配置（评分 TTL / 熔断阈值等取本次请求的生效值）。
	pendingEff config.Options
	// //////////////////  候选成败结算（熔断/速度状态机的唯一入口）  end  //////////////////

	onCloseFns []func()
	closeOnce  sync.Once
}

// probeNeedsDeliveryConfirm 探测通过后是否还需要「body 完整交付」才能把该候选记成功：
//   - HEAD 请求 / 304 无实体：没有任何 body 可读，探测通过即成功；
//   - 探测期已到 EOF（res.body == nil）：内容已完整读到（小响应）；
//   - 其余（有活体 body）：必须等排干完成（缓冲路径）或干净 EOF（流式路径）。
//
// 现场动机（审查问题 4）：TTFB 快、下几十 KB 就断的源，旧版在探测通过时就
// noteCandidateSuccess——每次都被记成功并把连续失败计数清零，永不进入熔断降级；
// 只有「内容真的交付完」才算成功，才能让「头快身断」的源按失败累计。
func probeNeedsDeliveryConfirm(method string, res *probeResult) bool {
	if res == nil {
		return false
	}
	if method == http.MethodHead || res.status == http.StatusNotModified {
		return false
	}
	return res.body != nil
}

// settleDelivered body 已完整交付（缓冲路径排干完成 / 流式干净 EOF）→ 记候选成功
// （连续失败清零、立即解除熔断）。非 pending 结果（HEAD/304 等）空转。
func (p *probeResult) settleDelivered() {
	if p == nil {
		return
	}
	p.outcomeSettle.Do(func() {
		srv, eff, pending := p.pendingSrv, p.pendingEff, p.pendingSuccess
		p.pendingSuccess = false
		if pending && srv != nil {
			srv.noteCandidateSuccess(p.url, eff)
		}
	})
}

// settleFailed 交付失败（commit 后上游读失败 / 排干失败）→ 记候选失败（连续失败达到
// 阈值即打开熔断）。客户端主动断开与被取消（其他候选胜出 / 扫描预算到期）绝不走本出口
// （那不是源的错，见 settleAbandoned）。
func (p *probeResult) settleFailed() {
	if p == nil {
		return
	}
	p.outcomeSettle.Do(func() {
		srv, eff, pending := p.pendingSrv, p.pendingEff, p.pendingSuccess
		p.pendingSuccess = false
		if pending && srv != nil {
			srv.noteCandidateFailure(p.url, eff)
		}
	})
}

// settleAbandoned 未交付就放弃（客户端断开 / 本次流被取消）：既不计成功也不计失败，
// 只把 pending 标记消化掉（保持「被取消不计失败」的既有口径）。
func (p *probeResult) settleAbandoned() {
	if p == nil {
		return
	}
	p.outcomeSettle.Do(func() { p.pendingSuccess = false })
}

// onClose 追加资源释放回调（Close 时按注册的逆序执行，幂等）。
func (p *probeResult) onClose(fn func()) { p.onCloseFns = append(p.onCloseFns, fn) }

// Close 释放探测结果的全部资源：关闭活体 body、停看门狗、取消 ctx 预算链（幂等）。
func (p *probeResult) Close() {
	p.closeOnce.Do(func() {
		if p.body != nil {
			_ = p.body.Close()
			p.body = nil
		}
		for i := len(p.onCloseFns) - 1; i >= 0; i-- {
			p.onCloseFns[i]()
		}
	})
}

// safeResponseBody 给上游响应体套一层「Read 与 Close 串行化」保护：
// net/http 的 Response.Body（bodyEOFSignal）在 Read 阻塞期间被并发 Close 会让
// 读侧与关闭侧同时等待内部 eofc 握手而死锁（分片作废/终止/抢占需要关闭在途连接时，
// 旧任务 lane 正阻塞在 Read 上就会命中）。Close 若检测到有读正在进行，先 cancel
// 本次尝试 ctx 唤醒 Read（传输层随请求 ctx 取消而结束读取），再串行关闭底层 body，
// 既保证及时中断慢连接，也绝不并发调用底层 Read/Close。
type safeResponseBody struct {
	// rc 底层响应体。
	rc io.ReadCloser
	// cancel 本次尝试的取消函数（取消后传输层中止读取，唤醒阻塞中的 Read）。
	cancel context.CancelFunc
	// mu 保护 closed / reading 标记。
	mu sync.Mutex
	// rm 串行化 Read 与 Close（Close 等待阻塞 Read 退出后再关闭底层 body）。
	rm sync.Mutex
	// closed 是否已关闭（幂等）。
	closed bool
	// reading 当前是否有 Read 正在底层读取。
	reading bool
}

// newSafeResponseBody 包装响应体（cancel 可为 nil）。
func newSafeResponseBody(rc io.ReadCloser, cancel context.CancelFunc) io.ReadCloser {
	if rc == nil {
		return nil
	}
	return &safeResponseBody{rc: rc, cancel: cancel}
}

// Read 串行读取底层响应体；已关闭时返回 http.ErrBodyReadAfterClose。
func (b *safeResponseBody) Read(p []byte) (int, error) {
	if b == nil || b.rc == nil {
		return 0, io.EOF
	}
	b.rm.Lock()
	defer b.rm.Unlock()
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return 0, http.ErrBodyReadAfterClose
	}
	b.reading = true
	b.mu.Unlock()
	n, err := b.rc.Read(p)
	b.mu.Lock()
	b.reading = false
	b.mu.Unlock()
	return n, err
}

// Close 幂等关闭底层响应体：有读在进行时先取消尝试 ctx 唤醒读，再串行关闭。
func (b *safeResponseBody) Close() error {
	if b == nil {
		return nil
	}
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil
	}
	b.closed = true
	reading := b.reading
	b.mu.Unlock()
	if reading && b.cancel != nil {
		b.cancel()
	}
	b.rm.Lock()
	defer b.rm.Unlock()
	if b.rc == nil {
		return nil
	}
	return b.rc.Close()
}

// newProbeResultFromResponse 从已收到响应头的 http.Response 构建探测结果：
// 304 / 204 等无实体语义的状态排干并关闭 body（保证连接可复用），其余保持活体。
func newProbeResultFromResponse(resp *http.Response, wd *progressWatchdog, urlStr string) *probeResult {
	p := &probeResult{status: resp.StatusCode, url: urlStr, wd: wd}
	p.header = make(http.Header, len(resp.Header))
	for k, vv := range resp.Header {
		p.header[k] = append([]string(nil), vv...)
	}
	var cancel context.CancelFunc
	if wd != nil {
		cancel = wd.cancel
	}
	p.body = newSafeResponseBody(resp.Body, cancel)
	switch resp.StatusCode {
	case http.StatusNoContent, http.StatusNotModified:
		if p.body != nil {
			_, _ = io.Copy(io.Discard, p.body) // 无实体：排干（通常 0 字节）后关闭
			_ = p.body.Close()
		}
		p.body = nil
		p.eof = true
	}
	return p
}

// readProbeFirst 读取探测首块（有限缓冲 probeFirstChunkLimit）：
// 循环读至拿到非空数据、EOF 或错误（0,nil 的空读继续等）；返回 (首块, 是否EOF, 错误)。
// 每次读到数据都经 progressReader 记入看门狗（read-timeout 进度）。
func readProbeFirst(ctx context.Context, body io.Reader, wd *progressWatchdog) ([]byte, bool, error) {
	if body == nil {
		return nil, true, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	pr := &progressReader{r: body, wd: wd}
	buf := make([]byte, probeFirstChunkLimit)
	total := 0
	for {
		n, err := pr.Read(buf[total:])
		if n > 0 {
			// 唯一计量+限速点：候选探测首块是上游 socket 真实读入，这里计一次 netRecv 并
			// 消费全局限速令牌；调用方消费 res.first 时绝不再重复计 netRecv/消费限速。
			if terr := chunkNetRecvThrottle(ctx, int64(n)); terr != nil {
				return buf[:total], false, terr
			}
		}
		total += n
		if err != nil {
			if errors.Is(err, io.EOF) {
				return buf[:total], true, nil
			}
			return buf[:total], false, err
		}
		if total > 0 {
			return buf[:total], false, nil
		}
	}
}

// probePassed 判定探测结果是否已满足成功判据（可选定该候选并立即 commit）：
//   - HTML 页面防误判（pathTarget 且 200/206，见 htmlPageContentType）：现场动机
//     2026-11-07 deepseek-harness:my 拉取失败——dockerpull.cn 对 registry API 路径一律
//     回 200 + text/html 中文反爬页，content 判据只看状态码与非空首块被判成功并写入缓存
//     → docker 把 text/html 当 manifest →「unexpected media type text/html」整次拉取
//     失败，且毒缓存 TTL 内所有重试全部命中。registry 路径目标下合法 200/206 载荷只会是
//     manifest JSON / blob 二进制，绝不可能是 HTML；完整 URL 目标（web / github raw）下
//     HTML 是合法载荷，不受本判据影响（pathTarget=false）；
//   - 请求带 Range 且上游回 206：视为成功（docker 断点续传必需；旧判据会把 206
//     全部拒掉导致 Range 拉取全挂。缓存写入条件不变——206 仍不写缓存）；
//   - 其余沿用 checkSuccess 既有语义：304 视为成功；content 判据对已缓冲首块判非空
//     （首块为空必然伴随 EOF/错误，等价于旧版「完整 body 为空」的失败判定）；
//     HEAD 响应无 body，自动按 status 语义。
func probePassed(res *probeResult, eff config.Options, method string, hasRange bool, pathTarget bool) bool {
	if pathTarget && (res.status == http.StatusOK || res.status == http.StatusPartialContent) &&
		htmlPageContentType(res.header.Get("Content-Type")) {
		return false
	}
	if hasRange && res.status == http.StatusPartialContent {
		return true
	}
	return checkSuccess(&cache.Entry{Status: res.status, Body: res.first}, eff.SuccessCheck, method)
}

// isPathTarget 判断目标是否为路径目标（registry API 的 /v2/... 形态）：
// 完整 URL 目标带 scheme（含 ://），路径目标不带（ExtractTarget 的输出形态）。
// 供探测判据区分「registry 语义」（路径目标，HTML 必为反爬页）与「web 语义」
// （完整 URL 目标，HTML 可以是合法载荷）。
func isPathTarget(target string) bool {
	return !strings.Contains(target, "://")
}

// htmlPageContentType 判断响应 Content-Type 是否为 HTML 页面（容忍 charset / 前导空白 /
// 大小写差异）：registry 路径目标下出现即反爬/错误页（如 dockerpull.cn 的 text/html
// 中文页），绝不能判成功、透传或写缓存。用 Content-Type 而非 body 嗅探：上游可能带
// Content-Encoding: gzip，body 嗅探会失配，Content-Type 不受压缩影响。
func htmlPageContentType(ct string) bool {
	ct = strings.ToLower(strings.TrimSpace(ct))
	return strings.HasPrefix(ct, "text/html") || strings.HasPrefix(ct, "application/xhtml+xml")
}

// probeHardFailReason 返回探测结果的硬失败原因（空串 = 非硬失败）：
//   - registry 路径目标上游回 HTML 页：该镜像站对本代理不可用（反爬页，原地重试只会
//     再次命中同一页面），直接切下一候选；
//   - 上游 403：镜像站限流/拒绝，原地重试同样 403；
//   - token dance 后仍 401：该镜像站对本代理不可用，dance 已带对 token 仍被拒，
//     原地重试无意义却各烧数秒。
//
// 硬失败候选跳过 url-redirect-item-error-retry 原地重试，直接切换下一候选。
func probeHardFailReason(res *probeResult, pathTarget bool) string {
	switch {
	case pathTarget && (res.status == http.StatusOK || res.status == http.StatusPartialContent) &&
		htmlPageContentType(res.header.Get("Content-Type")):
		return "html-error-page"
	case res.status == http.StatusForbidden:
		return "upstream-403"
	case res.status == http.StatusUnauthorized && res.danced:
		return "dance-still-401"
	}
	return ""
}

// startUpstream 单次上游尝试的公共底层（候选探测管线与慢速升级多源并发续传共用）：
// 覆盖「建请求头（白名单透传 + 可选 Range 覆盖）→ per-candidate 客户端 →
// 响应头 → 探测首块 → 401 匿名 token dance」整段，探测预算（probe-timeout）不在其中
// （仅探测管线需要，probeCandidateAttempt 在外层经 onWatchdog 联动自行包装）。
//
// 尝试级超时与客户端均取候选级生效值（cand 内字段，ExpandCandidates 已按
// 「候选显式 ?? 规则 ?? 全局」逐候选解析）：http-timeout 整次尝试总预算、
// read-timeout 无新增数据看门狗、(httpProxy, connectTimeout, insecureSkipVerify)
// 决定复用的上游 Client；单个候选可单独走指定代理/放宽预算，互不影响其他候选。
//
// 资源与超时所有权：
//   - parent 为尝试父 ctx（调用方负责与客户端断开解耦，WithoutCancel）；
//   - http-timeout（整次尝试总超时，0 = 不限制）在本函数内从 parent 派生；
//   - read-timeout 看门狗（progressWatchdog）在本函数内创建，onWatchdog 非 nil 时在
//     「请求发出前」回调（探测管线借此把预算定时器联动到 wd.cancel——到期取消在途请求，
//     且不连坐 http-timeout 分支，成功路径拆除联动后活体 body 不受影响）；
//   - onHeaders 非 nil 时在「最终响应头到达」（含 401 token dance 的第二次响应，尚未读
//     首块）回调一次：探测管线借此把 probe-timeout 计时器停在「响应头到达」这一刻——探测
//     预算的本意是「别让 docker 等不到响应头」，响应头到手即已达成目的；现场证据：1ms.run
//     已在 5s 内回 206（token dance 花 2.9s），却因为还在等首块被 probe-timeout 判硬失败
//     丢弃。其余调用方传 nil（行为不变）；
//   - 成功时 cancelTimeout 与 wd.Stop 注册进返回结果的 onClose 链（流结束/放弃时统一
//     释放）；失败时立即回收，防计时器泄漏。
//
// 返回 (结果, 错误)：res 非 nil 时资源所有权移交调用方。eff 为该请求「规则 ?? 全局」
// 合并生效配置，保留在签名中维持调用方语义（尝试级取值已全部随 cand 传入）。
func (s *Server) startUpstream(parent context.Context, r *http.Request, cand candidate, eff config.Options, rangeHeader string, onWatchdog func(*progressWatchdog), onHeaders func(), extraHeaders ...map[string]string) (res *probeResult, err error) {
	if cand.selfRef {
		// 自引用候选（展开结果指向本次请求自身，如 docker 规则的 template: $1——入站
		// Host 就是本代理）：回源等于请求本代理自己、必然递归成环，绝不发起上游请求。
		// 立即失败交由调用方按既有候选失败路径换下一候选（候选竞速对它不原地重试，
		// 见 selectCandidate 的 runCandidate）
		return nil, errors.New("自引用候选（展开后指向本次请求自身），跳过上游请求")
	}
	urlStr := cand.url // 候选最终 URL（占位符展开后）
	// //////////////////  http-timeout（整次尝试总预算）  start  //////////////////////////////
	// 与客户端连接解耦由上层 ctx（WithoutCancel）保证；这里的总预算不能 defer cancel——
	// 活体 body 在本函数返回后仍需存活，预算取消链注册进 probeResult 由 Close 统一触发。
	// 预算取候选级生效值 cand.httpTimeout（候选显式 ?? 规则 ?? 全局，ExpandCandidates
	// 解析），单个候选可放宽/收紧总预算而不影响其他候选。
	attemptParent := parent
	var cancelTimeout context.CancelFunc
	if cand.httpTimeout > 0 {
		attemptParent, cancelTimeout = context.WithTimeout(parent, cand.httpTimeout)
	}
	wd := newProgressWatchdog(attemptParent, cand.readTimeout)
	if onWatchdog != nil {
		onWatchdog(wd)
	}
	defer func() {
		if res != nil {
			// 尝试成功：资源所有权移交 probeResult（流结束/放弃时释放）
			if cancelTimeout != nil {
				res.onClose(cancelTimeout)
			}
			res.onClose(wd.Stop)
		} else {
			// 尝试失败：立即释放，防计时器泄漏
			if cancelTimeout != nil {
				cancelTimeout()
			}
			wd.Stop()
		}
	}()
	// //////////////////  http-timeout（整次尝试总预算）  end  //////////////////////////////////

	// //////////////////  构造并发起上游请求  start  ////////////////////////////////////////////
	req, err := http.NewRequestWithContext(wd.ctx, r.Method, urlStr, nil)
	if err != nil {
		return nil, fmt.Errorf("构造上游请求失败（%s）: %w", urlStr, err)
	}
	applyForwardRequestHeaders(req, r)
	// rangeHeader 非空时覆盖客户端透传的 Range（慢速升级续传按当前进度精确请求剩余区间）
	if rangeHeader != "" {
		req.Header.Set("Range", rangeHeader)
	}
	// 可选附加请求头（仅测试经 Server.SetPartProbeHeadersForTest 注入识别标记；生产恒无附加头，
	// 绝不把内部探测标记暴露给外部上游——避免 WAF/镜像站按特征拒绝）。
	for _, hs := range extraHeaders {
		for k, v := range hs {
			req.Header.Set(k, v)
		}
	}

	// 按该候选生效的 (代理, connect-timeout, insecure) 三元组选择客户端：
	// 三维均为候选级生效值（候选显式 ?? 规则 ?? 全局，ExpandCandidates 解析）——
	// 候选显式 http-proxy（含显式空串 = 强制直连）与 connect-timeout 使单个候选可走
	// 指定代理并单独放宽建连预算；true 的 insecure = 跳过上游证书校验。
	// 同一 (代理, connect-timeout, insecure) 组合复用同一 Client，连接复用不受影响；
	// 30x 重定向跟随与 token dance 的第二次请求沿用本 cl，天然继承候选级三维配置
	//（fetchViaCandidates 的直连/fallback 路径不受影响，仍按 eff 走全局/规则值）
	cl := s.client(cand.httpProxy, cand.connectTimeout, cand.insecureSkipVerify)
	resp, err := cl.Do(req)
	if err != nil {
		return nil, fmt.Errorf("请求上游失败（%s）: %w", urlStr, wd.wrapErr(err))
	}
	wd.reset() // 响应头到达 = 一次进度（read-timeout 计时器重置）
	// //////////////////  构造并发起上游请求  end  //////////////////////////////////////////////

	// //////////////////  探测首块（判据可判定即返回）  start  ////////////////////////////////////
	res = newProbeResultFromResponse(resp, wd, urlStr)
	// 「响应头到达」回调：401 会走 token dance，此时探测成功的响应头应是 dance 后的第二次
	// 响应（见下方 dance 分支）；其余情况首个响应头即最终响应头——立刻通知探测管线停表
	// （probe-timeout 只覆盖到响应头，不把首块 body 到达算进探测预算）
	if onHeaders != nil && (res.status != http.StatusUnauthorized ||
		(r.Method != http.MethodGet && r.Method != http.MethodHead)) {
		onHeaders()
	}
	if res.body != nil {
		first, eof, ferr := readProbeFirst(attemptParent, res.body, wd)
		if ferr != nil {
			res.Close()
			res = nil // 已放弃该结果：置 nil 让出口的释放链立即回收看门狗/超时预算
			return nil, fmt.Errorf("读取上游响应失败（%s）: %w", urlStr, wd.wrapErr(ferr))
		}
		res.first, res.eof = first, eof
		if eof { // 探测期已到 EOF：body 无剩余数据，立即关闭释放连接
			_ = res.body.Close()
			res.body = nil
		}
	}
	// //////////////////  探测首块（判据可判定即返回）  end  //////////////////////////////////////

	// //////////////////  401 匿名 token dance（探测式）  start  /////////////////////////////////
	if res.status == http.StatusUnauthorized && (r.Method == http.MethodGet || r.Method == http.MethodHead) {
		// 候选带上游凭据（auth != nil，候选显式 ?? 规则级）时 dance 用 Basic 换 Bearer
		// token（拉私有仓库 / 登录账号提速；匿名候选 auth=nil 维持既有匿名 dance）
		resp2, consumed, ok := s.dockerAuthDanceRetry(wd, cl, req, resp, urlStr, cand.auth)
		if ok {
			res.Close() // 首 401 响应已被 dance 排干并关闭，释放其资源引用后改用重试响应
			res = newProbeResultFromResponse(resp2, wd, urlStr)
			res.danced = true
			// dance 后的第二次响应头到达：这才是「探测成功」的时刻（token dance 全程仍在
			// 探测预算内，dance 完拿到响应头就解除预算，不再等首块）
			if onHeaders != nil {
				onHeaders()
			}
			if res.body != nil {
				first, eof, ferr := readProbeFirst(attemptParent, res.body, wd)
				if ferr != nil {
					res.Close()
					res = nil // 已放弃该结果：置 nil 让出口的释放链立即回收看门狗/超时预算
					return nil, fmt.Errorf("读取上游响应失败（%s）: %w", urlStr, wd.wrapErr(ferr))
				}
				res.first, res.eof = first, eof
				if eof {
					_ = res.body.Close()
					res.body = nil
				}
			}
		} else if consumed {
			// dance 已启动但未拿到重试响应（取 token 失败/重试请求失败）：
			// 首 401 响应已被排干关闭，按原始 401 探测结果继续（判据必拒、软失败）
			res.body = nil
			res.eof = true
		}
		// consumed=false：401 无可解析 Bearer 挑战，未 dance，探测结果原样保留
	}
	// //////////////////  401 匿名 token dance（探测式）  end  ///////////////////////////////////
	return res, nil
}

// probeCandidateAttempt 向 urlStr 发起一次探测式上游尝试（候选管线共用，方法沿用入站
// GET/HEAD）。返回 (结果, 错误, 是否硬失败, 硬失败原因)。硬失败（hard=true）：
// probe-timeout 探测预算耗尽 / 上游 403 / token dance 后仍 401——候选层应跳过
// url-redirect-item-error-retry 原地重试直接切换下一候选；其余失败（网络错误、
// 超时、判据不过）为软失败，按既有 item 重试语义原地重试。
//
// 尝试本体（请求头/token dance/看门狗/read-timeout/http-timeout/候选级 (代理,
// connect-timeout, insecure) 客户端）全部复用 startUpstream 公共底层；本函数只负责
// 探测预算（probe-timeout）的包装，预算同样取候选级生效值 cand.probeTimeout
// （候选显式 ?? 规则 ?? 全局，ExpandCandidates 解析——走慢代理的候选可单独放宽
// 探测预算，其他候选保持快速失败节奏）：
//   - probe-timeout：从发出请求到「**最终响应头到达**（含 token dance 的第二次响应）」
//     的时限，覆盖建连后的等待与 token dance 全程；到期经 AfterFunc 联动取消看门狗 ctx
//     使在途请求立即失败，硬失败快切下一候选；
//     **口径**：响应头到达即算探测成功——计时器在 onHeaders 回调里就地停表/拆链，之后
//     只等首块不再受它约束（首块由 read-timeout「无新增数据」与 http-timeout「整次尝试」
//     兜底）。现场证据：1ms.run 已在 5s 内回 206（dance 花 2.9s），却因为还在等首块被
//     probe-timeout 判硬失败丢弃；把首块从预算判据里摘掉，同时保留「响应头都等不到」时
//     的快速失败（这才是预算的原始目的：别让 docker 等响应头超过约 30s）；
//     探测结束（成败皆然）也停表——探测通过后预算解除，绝不影响后续 body 读取；
//     0 = 不限制。预算 ctx 与 http-timeout 分支平级（联动只取消看门狗），
//     成功路径拆除联动并回收预算 ctx 后，活体 body 的读取不受任何影响。
func (s *Server) probeCandidateAttempt(parent context.Context, r *http.Request, cand candidate, eff config.Options) (res *probeResult, err error, hard bool, hardReason string) {
	// //////////////////  probe-timeout（探测预算，到期硬失败快切）  start  /////////////////////
	var (
		probeCtx    context.Context
		cancelProbe context.CancelFunc
		probeTimer  *time.Timer
		stopLink    func() bool
		probeFired  atomic.Bool // 定时器是否已触发（区分探测预算到期与 http-timeout 到期）
	)
	if cand.probeTimeout > 0 {
		probeCtx, cancelProbe = context.WithCancel(parent)
		probeTimer = time.AfterFunc(cand.probeTimeout, func() {
			probeFired.Store(true)
			cancelProbe()
		})
		// 探测阶段结束（成败皆然）即拆链停表：成功时不再约束后续 body 读取，
		// 失败时也不留悬挂定时器
		defer func() {
			if probeTimer.Stop() && stopLink != nil {
				stopLink() // 定时器未触发：解除与看门狗的联动后再回收探测 ctx
			}
			cancelProbe()
		}()
	}
	probeExpired := func() bool { return probeFired.Load() }
	// onWatchdog 在 startUpstream 创建看门狗后（请求发出前）被回调：
	// 预算到期 → 取消看门狗 ctx（本次尝试的所有在途读写随之失败）
	onWatchdog := func(wd *progressWatchdog) {
		if cand.probeTimeout > 0 {
			stopLink = context.AfterFunc(probeCtx, wd.cancel)
		}
	}
	// onHeaders 在「最终响应头到达」（含 token dance 的第二次响应、尚未读首块）时回调：
	// 停表并解除与看门狗的联动——响应头到手即已达成探测预算的目的（别让 docker 等不到
	// 响应头），此后只等首块由 read-timeout / http-timeout 兜底，不再按 probe-timeout 硬砍。
	// 竞态说明：若定时器恰好已触发，Stop 返回 false，此时取消已经发生（本次尝试会失败），
	// 不做任何事即可（probeFired 已置位，上层按硬失败处理）。
	onHeaders := func() {
		if probeTimer == nil || probeFired.Load() {
			return
		}
		if probeTimer.Stop() {
			if stopLink != nil {
				stopLink()
			}
			s.log.Debug("候选探测预算已解除（最终响应头已到达，首块读取只受 read-timeout/http-timeout 约束）",
				"candidate", truncate(cand.url, 300), "probe_timeout", cand.probeTimeout.String())
		}
	}
	// //////////////////  probe-timeout（探测预算，到期硬失败快切）  end  ///////////////////////

	res, err = s.startUpstream(parent, r, cand, eff, "", onWatchdog, onHeaders)
	if err != nil {
		if probeExpired() {
			// 探测预算到期：硬失败快切下一候选（跳过 item 原地重试）
			return nil, fmt.Errorf("probe-timeout（候选探测预算 %s 内响应头未就绪）: %w",
				cand.probeTimeout, err), true, "probe-timeout"
		}
		return nil, err, false, ""
	}
	if probeExpired() {
		// 探测预算在探测阶段结束前到期（竞态窗口内触发）：本次尝试按硬失败快切处理，
		// 绝不把「ctx 已被预算取消」的活体 body 交给调用方 commit（否则 commit 后
		// 首次读 body 就会失败，产生半截响应）
		res.Close()
		res = nil // 已放弃该结果：置 nil 让出口的释放链立即回收看门狗/超时预算
		return nil, fmt.Errorf("probe-timeout（候选探测预算 %s 内响应头未就绪）",
			cand.probeTimeout), true, "probe-timeout"
	}
	return res, nil, false, ""
}

// drainProbe 把探测结果排干为完整缓存条目（HEAD / 完整 URL 缓冲回放路径使用；
// 探测阶段前置，随后排干活体 body）。返回前后都会 Close 探测结果（缓冲路径不再需要
// 活体 body）。读 body 阶段触发 read-timeout 时错误经 wd.wrapErr 标注（含 "read-timeout"
// 字样，便于日志辨认）并留 Warn 日志。
//
// 内存安全：body 经 bodyBucket 累积（spoolDir 为落盘目录，传空串回退系统临时目录）——
// 小响应仍驻留内存（与旧版整包缓冲语义完全一致），超过 8MB 整体落盘，内存占用与
// 响应体大小无关（旧版 io.ReadAll 会把完整 URL 目标的大 web 响应整份读进内存）。
func (s *Server) drainProbe(res *probeResult, spoolDir string) (*cache.Entry, error) {
	defer res.Close()
	bucket := newBodyBucket(spoolDir)
	if len(res.first) > 0 {
		if _, werr := bucket.Write(res.first); werr != nil {
			bucket.Close()
			err := fmt.Errorf("读取上游响应失败（%s）: %w", res.url, werr)
			s.log.Warn("选定候选后读取响应体失败", "candidate", truncate(res.url, 300),
				"status", res.status, "err", err)
			return nil, err
		}
	}
	if res.body != nil {
		// 唯一上游读点：body 读取经统一 throttle（计 netRecv + 消费限速）；res.first 已由
		// readProbeFirst 计过，这里不重复计首块。
		ctx := context.Background()
		if res.wd != nil && res.wd.ctx != nil {
			ctx = res.wd.ctx
		}
		tr := &throttleUpstreamReader{r: res.body, wd: res.wd, ctx: ctx}
		if _, err := io.CopyBuffer(bucket, tr, make([]byte, streamChunkSize)); err != nil {
			bucket.Close()
			err = fmt.Errorf("读取上游响应失败（%s）: %w", res.url, res.wd.wrapErr(err))
			s.log.Warn("选定候选后读取响应体失败", "candidate", truncate(res.url, 300),
				"status", res.status, "err", err)
			return nil, err
		}
	}
	entry := &cache.Entry{
		Status:   res.status,
		Header:   res.header,
		StoredAt: time.Now(),
	}
	bucket.Install(entry)
	return entry, nil
}
