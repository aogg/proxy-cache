// stream.go —— GET 路径目标（docker registry 回源）缓存 MISS / BYPASS 的流式透传：
// 候选竞速（selectCandidate）选定候选后立即向客户端 WriteHeader 并透传响应头
//（commit），把已缓冲首块写给客户端，再边读上游边同时写客户端与内存累积缓冲；
// EOF 后按既有条件（仅 200 且过判据）用 cache.Set 原子写缓存，并把完整 Entry
// 返回给单飞等待方。blob 的流式下载中断/失败时把已下载前缀保留为半截文件供下次
// 无感续传（partial_resume.go，仅注入 partial 上下文的缓存可读主路径启用）。
//
// 在途层共享（本客户端成为执行方时的广播职责）：blob 缓存可读主路径（shareHub 置位的
// partial sink，见 handleGet 的 MISS 流式调用点）在进入候选扫描之前就把本路下载登记进
// prefetch_hub（registerClient 原子登记；登记时发现同 key 已有在途条目则本调用立即转
// 搭车 tryServeFromPrefetchHub、不再自建下载），此后逐块「写共享临时文件 → 广播增量给
// 搭车订阅者 → 写累积缓冲与客户端」——同一 blob 的并发客户端请求（flight 等待方超限
// 自救等）全部搭上这一路，上游始终只有一路下载（与预取/续传执行方同一套 hub 机制，
// 见 prefetch_hub.go）。共享链路失败只影响搭车订阅者（failed 广播降级），本路客户端
// 响应与缓存写入完全不受影响。
//
// 客户端断开即停（断开终止）：commit 后写响应体失败（docker 已断开）立即终止上游读取
// 与 slowMerger 多源合并流（逐路关闭全部上游源），blob 缓存可读主路径经 captureStreamPartial
// 保留半截（进度不回退，下次无 Range 完整 GET 从断点无感续传），并返回 errClientDisconnected
// 给调用方——客户端连接已断，绝不再向客户端写任何字节（不 502 不 writeError），仅 Warn/Debug
// 级运维事件留痕。旧版「继续读完上游只填缓存」语义废止：继续读完会长时间占用上游连接与
// 带宽（现场 500MB 层在 19% 断开后仍拖约 1.5h），其缓存价值已被「终止 + 半截保留 + 断点
// 续传」取代。
//
// 慢速升级多源并发续传（slow-download escalation，见 slowdownload.go）：type=docker
// 规则的流式回源在 commit 后的读循环里按 slow-download-window 滑动窗口判速，窗口平均
// 送出速率低于 slow-download-speed 且剩余量足够、候选数>1 时，对其余全部候选并发发起
// Range 续传并与胜者既有连接做有序合并（每流至多一次；升级只增开续传源，绝不动客户端
// 已见字节，连续性保证不变）。
//
// 连续性保证：一旦 commit（写出响应头）就绝不再切换候选或改变状态码——所有候选
// 切换/重试/竞速都发生在 selectCandidate 内部（commit 之前），commit 前的任何失败
// 都不会给客户端输出哪怕一个字节（失败时由调用方 writeError 502；完整 URL 目标在
// fallback-direct 开启时改为直连原始 URL 回放，见下方候选全败分支）。
//
// commit 后失败的可感知性：上游中途断流时，若响应未声明 Content-Length（Go 按 chunked
// 编码回写），handler 正常 return 会让 Go 补终结块，客户端看到「语法完整、长度不对」的
// 响应；因此这类失败返回的错误会带上 errStreamingTruncated 标记，由调用方
// panic(http.ErrAbortHandler) 中止连接（见 proxy.abortCommittedTruncation）。声明了
// Content-Length 的响应由客户端自身按声明长度校验，维持现状断连。
//
// 目的：docker 客户端等响应头约 30s 就超时断开（net/http: timeout awaiting response
// headers）。旧版「整包读进内存构造 Entry 再 WriteHeader」让首字节时间 = 候选轮询
// 全部耗时 + 上游完整下载时间，必然超时；流式透传把首字节时间压缩为「选定候选」耗时。
//
// 日志规范：本文件全部日志（客户端流式主路径）统一 source=client，镜像名统一键 image
//（/v2/ 目标按需解析 image/digest/ref，非 docker 请求不加新键，见 log_attrs.go）。

package proxy

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"proxy-cache/cache"
	"proxy-cache/config"
)

// streamChunkSize 流式透传的读写块大小（同时是客户端写与缓存累积的粒度）。
const streamChunkSize = 32 * 1024

// errStreamingCommitted 流式执行方「commit 后失败」的错误标记（errors.Is 判定）：
// 响应头已写出、状态码已固化，调用方绝不能再 writeError（只会污染响应与日志）；
// 底层失败原因已在流式回源内部留痕（Error 级），调用方看到本标记直接终止即可。
var errStreamingCommitted = errors.New("流式回源失败（响应头已写出，终止本次响应）")

// errStreamingTruncated commit 后上游失败且响应**未声明 Content-Length**（chunked）的
// 附加标记（errors.Is 判定，随 errStreamingCommitted 一起上浮）：
// 此时 handler 正常 return 会让 Go 补一个 chunked 终结块，客户端看到的是「语法完整、
// 长度不对」的响应——完整 URL（web）目标没有 digest 兜底，必须终止连接让客户端以传输
// 错误感知截断（见 proxy.abortCommittedTruncation 的 panic(http.ErrAbortHandler)）。
// 声明了 Content-Length 的响应不需要它：客户端会按声明长度校验到短 body。
var errStreamingTruncated = errors.New("流式回源响应被截断（未声明内容长度，需中止连接）")

// wrapTruncatedCommit 给「commit 后上游失败」的错误加上截断标记（仅未声明 Content-Length
// 时需要中止连接；已声明长度时返回原错误，调用方按现状断连）。
func wrapTruncatedCommit(err error, header http.Header) error {
	if err == nil {
		return nil
	}
	if header.Get("Content-Length") != "" {
		return err
	}
	return fmt.Errorf("%w: %w", errStreamingTruncated, err)
}

// errClientDisconnected 客户端断开（写响应体失败）终止上游读取的标记错误（errors.Is 判定）：
// 客户端连接已断开时不再「继续读完上游只填缓存」，立即终止上游读取与多源合并流，blob
// 缓存可读主路径保留半截（进度不回退）后以本错误收尾。该错误必然发生在 commit 之后
// （响应头已写出，committed=true），调用方绝不能再向客户端写任何字节（连接已断，502
// 或 writeError 只会在对端已关闭的连接上继续报错刷日志），仅按运维事件留痕（Warn/Debug
// 级，非 Error）——客户端将以断点续传（半截已保留时）或缓存重试接续。
var errClientDisconnected = errors.New("客户端已断开，终止上游读取")

// commitStreamingHeader 向客户端写出响应头（commit 点）：
// 沿用 skipResponseHeader 过滤逐跳头与自管头、补 X-Cache / X-Proxy-Upstream 观测头；
// Content-Length 用上游声明值，上游没有就不设（Go 将按 chunked 编码流式传输）。
// 调用后本请求的响应头即固化，绝不允许再切换候选或改变状态码。
func (s *Server) commitStreamingHeader(w http.ResponseWriter, res *probeResult, cacheStatus, source string) {
	h := w.Header()
	for k, vv := range res.header {
		if skipResponseHeader(k) {
			continue
		}
		for _, v := range vv {
			h.Add(k, v)
		}
	}
	h.Set("X-Cache", cacheStatus)
	if source != "" {
		h.Set("X-Proxy-Upstream", source) // 观测本次内容来源（轮询命中的候选 URL）
	}
	if cl := res.header.Get("Content-Length"); cl != "" {
		h.Set("Content-Length", cl)
	}
	w.WriteHeader(res.status)
}

// streamSpoolDir 返回流式回源累积缓冲的落盘目录：优先缓存实例目录（与缓存写入同盘、
// 由同一后台清理兜底 .tmp- 残留），其次生效缓存路径，最后空串（bodyBucket 回退系统
// 临时目录）。
func streamSpoolDir(sink *partialSink, eff config.Options) string {
	if sink != nil && sink.disk != nil {
		return sink.disk.Dir()
	}
	return eff.CachePath
}

// fetchViaCandidatesStreaming GET 路径目标的流式回源：
//  1. selectCandidate 竞速选定候选（commit 前不向客户端写任何字节）；
//  2. commit：立即 WriteHeader + 透传响应头 + 写出已缓冲首块（续命 docker ~30s 响应头超时）；
//  3. 边读上游边写客户端与内存累积缓冲；客户端写失败（docker 已断开）立即终止上游读取
//     （见 6.，blob 缓存可读主路径保留半截、进度不回退）；
//  4. EOF：按 finalize 回调（既有条件：仅 200 且过判据）用 cache.Set 原子写缓存，
//     并把完整 Entry 返回给单飞等待方；
//  5. commit 后上游读取失败：blob 半截保留（仅 blob + 开关开启 + 无 Range 的缓存可读
//     主路径，进度不回退）、记日志、终止本次响应、不写缓存（半截数据绝不入库），
//     返回错误给单飞等待方（502）；
//  6. 客户端断开终止（写响应体失败，断开即停）：立即终止上游读取（多源合并场景同时
//     逐路关闭全部上游源）、按 5 同款条件保留半截、Warn 级运维事件留痕（含已接收字节
//     数与半截保留状态）、返回 errClientDisconnected——调用方绝不再向客户端写任何字节
//     （连接已断，不 502 不 writeError），客户端将以断点续传或缓存重试接续。
//
// cacheStatus 为 commit 时 X-Cache 观测头的取值（MISS / BYPASS）；finalize 为 EOF 后的
// 缓存写入回调（nil = 不写缓存，BYPASS 场景）。返回值 committed=true 表示已向客户端
// 写出响应头——此时调用方不得再 writeError（响应头已固化，写错误头只会污染日志）。
//
// partial 为可选的 blob 半截保留上下文（partial_resume.go，variadic 注入使既有调用方
// 与既有测试的 7 参调用不受影响）：仅「缓存可读的客户端主路径」注入——注入后，blob
// （/v2/<name>/blobs/<digest>）流式下载中断/失败时把已下载前缀保留为半截文件（进度不
// 回退，见 captureStreamPartial）；BYPASS（Range / no-cache / 关缓存）不注入，维持既有
// 「失败即丢弃」行为完全不变。sink.shareHub 置位（仅 handleGet 的 MISS 流式调用点）
// 且为 blob 目标时，本调用还承担「在途层共享执行方」职责：候选扫描前登记 prefetch_hub
//（已有在途条目则本调用转搭车并返回 handled 信号 (nil, true, nil)——committed=true 且
// entry/err 均 nil 表示响应已由搭车路径完整处理，调用方直接返回）、下载期间写共享临时
// 文件并逐块广播增量（见 prefetch_hub.go 与文件头「在途层共享」）；shareHub 未置位
// （BYPASS / 续传内部降级等）行为与旧版完全一致。
func (s *Server) fetchViaCandidatesStreaming(w http.ResponseWriter, r *http.Request, target string, eff config.Options, cacheStatus string, finalize func(*cache.Entry), start time.Time, partial ...partialSink) (entry *cache.Entry, committed bool, err error) {
	// docker 日志统一标签：客户端主路径全部日志统一 source=client，/v2/ 目标按需解析
	// image/digest/ref（纯字符串 split；非 docker 请求 attrs 原样透传既有键，日志零变化）
	labels := parseDockerLogInfo(target)
	sink := partialSinkOf(partial)

	// //////////////////  在途层共享登记（客户端执行方）  start  ///////////////////////////////
	// 仅 blob 缓存可读主路径参与（shareHub 置位 + 有 finalize 写缓存回调 + sink 磁盘可用
	// + blob 目标）：BYPASS / web 完整 URL / 续传内部降级等调用 sink.shareHub 缺省 false，
	// 行为与旧版完全一致。
	// 登记必须在候选扫描之前：搭车窗口要覆盖扫描/竞速期（最长 blobCandidateScanBudget），
	// 否则扫描期间到达的并发请求查 hub 不可见，会退化成 flight 等待 10s 后各自回源。
	// 登记时撞上同 key 已有在途条目（另一客户端/预取/续传那一路）→ 本调用立即转搭车
	//（tryServeFromPrefetchHub 内部订阅、拼接前缀与实时增量、处理各类终止），返回
	// handled 信号 (nil, true, nil)：committed=true 让调用方跳过 502 / 回放等出口
	//（streamingError(nil, true) 与执行方出口对 nil entry 均 no-op），err=nil 不触发
	// 任何错误分支——调用方无需感知「本调用其实是搭车方」。
	hubOn := false
	var hubEnt *prefetchStreamEntry
	if len(partial) > 0 && partial[0].shareHub && finalize != nil &&
		sink != nil && sink.disk != nil && labels.digest != "" {
		ent, handled := s.registerClientStreamingHub(w, r, sink.key, target, labels.digest, eff, sink.disk, start)
		if handled {
			// 已由搭车路径完整处理：committed=true 让调用方跳过 502 / 回放等出口
			//（streamingError(nil, true) 与执行方出口对 nil entry 均 no-op），err=nil
			// 不触发任何错误分支——调用方无需感知「本调用其实是搭车方」
			return nil, true, nil
		}
		hubEnt = ent // nil = 登记重试耗尽放弃共享：走无共享的既有路径（行为与旧版一致）
	}
	if hubEnt != nil {
		// 共享临时文件（与预取同款 .tmp- 前缀，落在缓存目录、残留由 cache.Clean 兜底）：
		// 客户端执行方的 accum 是「先内存后落盘」的累积缓冲，搭车订阅者读不了内存段，
		// 必须另落一份磁盘前缀供订阅者回放（EOF 后既有 finalize 照常从 accum 构造条目
		// 写缓存，本文件只服务搭车回放，创建失败仅放弃共享、不影响本路响应）
		tmp, terr := os.CreateTemp(sink.disk.Dir(), prefetchTmpPattern)
		if terr != nil {
			werr := fmt.Errorf("创建在途共享临时文件失败: %w", terr)
			s.log.Warn("在途层共享临时文件创建失败，放弃共享（本路响应与缓存写入不受影响）",
				labels.attrs(dockerLogSourceClient, "rule", eff.Rule, "key", sink.key, "err", werr)...)
			hubEnt.finishFailed(werr) // 广播 failed（此时应尚无订阅者），条目移除
			hubEnt = nil
		} else {
			hubOn = true
			hubEnt.attachFile(tmp, tmp.Name())
		}
	}
	// hubEmit 在途层广播一块（写共享临时文件 + 广播增量给搭车订阅者）：先于 accum/客户端
	// 写调用，维持 hub 的「先落盘后推进 written」契约（订阅者读前缀时数据一定已完整落盘，
	// 见 prefetch_hub.go 的 writeBroadcast）。写临时文件失败只终止共享链路（搭车订阅者
	// 收到 failed 广播降级），本路响应继续——客户端执行方的响应正确性由 accum/客户端写
	// 路径保证，与预取执行方「写失败 = 整路失败」的语义刻意不同（客户端连接在途，不能
	// 因共享链路的次生故障放弃既定响应）。
	hubEmit := func(p []byte) {
		if !hubOn {
			return
		}
		if err := hubEnt.writeBroadcast(p); err != nil {
			hubOn = false
			hubEnt.finishFailed(err) // 幂等：已终态时无操作
			s.log.Warn("在途层共享写临时文件失败，已广播搭车订阅者降级（本路响应继续，不受影响）",
				labels.attrs(dockerLogSourceClient, "rule", eff.Rule, "key", sink.key, "err", err)...)
		}
	}
	// hubFail 共享链路的失败收场（各失败出口显式调用，cause 精确留痕）；hubFinishDone
	// EOF 成功收场（finalize 写缓存完成后调用，条目 done 后搭车订阅者收完缓冲内增量
	// 即为完整 body，与预取收尾同一语义）。两者幂等（hubOn 单次翻闸）。
	hubFail := func(cause error) {
		if hubOn {
			hubOn = false
			hubEnt.finishFailed(cause)
		}
	}
	hubFinishDone := func() {
		if hubOn {
			hubOn = false
			hubEnt.finishDone()
		}
	}
	// panic 防护与兜底收尾（一个 defer 双职责，仅共享链路存活时注册）：panic 时置
	// failed 后 re-panic（与 prefetchBlobStreaming 同款理由——running 条目滞留 hub 会
	// 泄漏，后续请求会搭上一条永不推进的死流）；正常 return 时若未走显式收尾
	//（hubFinishDone / hubFail）也按失败收场——running 条目绝不滞留 hub。
	if hubOn {
		defer func() {
			if rec := recover(); rec != nil {
				hubOn = false
				hubEnt.finishFailed(fmt.Errorf("客户端流式回源 panic: %v", rec))
				panic(rec)
			}
			if hubOn {
				hubOn = false
				hubEnt.finishFailed(errors.New("客户端流式回源未走显式收尾即退出"))
			}
		}()
	}
	// //////////////////  在途层共享登记（客户端执行方）  end  /////////////////////////////////

	candidates := ExpandCandidates(eff.URLRedirect, NewRequestVars(r, target), eff)
	if len(candidates) == 0 {
		// 防御分支：handleProxy 已拦截「路径目标未配置 url-redirect」，流式路径绝不直连
		return nil, false, errors.New("路径目标请求未配置 url-redirect，无法回源（路径目标必须由命中的域名规则提供 url-redirect）")
	}

	// //////////////////  竞速选定候选（commit 前，可自由切换）  start  /////////////////////////
	// 面板模式：候选尝试记录器经 ctx 传给 selectCandidate（面板「轮询」段的数据源）；
	// text 模式不创建（零开销），createPanelRecorderIfNeeded 返回 nil。
	rec := s.newPanelRecorderIfNeeded()
	if rec != nil {
		r = r.WithContext(context.WithValue(r.Context(), panelRecorderKey{}, rec))
	}
	res, serr := s.selectCandidate(r, candidates, eff, target)
	if serr != nil {
		// //////////////////  候选全败且尚未 commit：失败语义分目标类型  start  ////////////////
		// 完整 URL（web）目标：复用候选缓冲路径的 fallback-direct 直连回退（此时未向客户端
		// 写过任何字节，直连结果可安全整包缓冲回放）。旧版完整 URL 目标从不进流式管线，
		// fallback-direct 只在 candidatesExhaustedFallback 里实现；改走流式后（大文件多源
		// 加速）这里必须补上同一条回退，否则「镜像全败」会直接 502，而配置了
		// fallback-direct 的用户本可以直连成功（审查问题 3）。
		if isFullURLTarget(target) && eff.FallbackDirect {
			s.log.Warn("url-redirect 全部候选失败，回退直连原始 URL（完整 URL 流式路径，commit 前可安全直连回放）",
				append(labels.attrs(dockerLogSourceClient, "target", truncate(target, 300),
					"last_error", serr), "rule", eff.Rule)...)
			ent, derr := s.fetchDirect(r, target, eff)
			if derr != nil {
				return nil, false, fmt.Errorf("全部候选失败且直连失败: %w（最后候选错误: %v）", derr, serr)
			}
			if finalize != nil {
				finalize(ent) // 与缓冲路径一致：直连结果照常写缓存（条件由 finalize 内部判定）
			}
			s.serveEntry(w, r, ent, cacheStatus, eff, start)
			return ent, true, nil
		}
		if isFullURLTarget(target) {
			// 完整 URL 目标没有可用的直连回退：保持候选缓冲路径的既有 502 语义
			//（错误文案与 candidatesExhaustedFallback 的 fallback-direct 关闭分支一致）
			s.log.Warn("url-redirect 全部候选失败（fallback-direct 已关闭，完整 URL 目标无直连回退）",
				append(labels.attrs(dockerLogSourceClient, "target", truncate(target, 300),
					"last_error", serr), "rule", eff.Rule)...)
			return nil, false, fmt.Errorf("全部 url-redirect 候选失败（fallback-direct 已关闭）: %w", serr)
		}
		// 路径目标没有完整原始 URL 可直连：fallback-direct 不适用，候选全败直接报错
		//（错误语义与旧版 fetchViaCandidates 的路径目标分支一致）
		s.log.Warn("url-redirect 全部候选失败，路径目标无直连回退（fallback-direct 不适用）",
			labels.attrs(dockerLogSourceClient, "target", truncate(target, 300), "last_error", serr)...)
		return nil, false, fmt.Errorf("全部 url-redirect 候选失败，路径目标无直连回退（无完整原始 URL 可直连）: %w", serr)
		// //////////////////  候选全败且尚未 commit：失败语义分目标类型  end  //////////////////
	}
	// //////////////////  竞速选定候选（commit 前，可自由切换）  end  ///////////////////////////

	// //////////////////  传输表示识别与归一化直供（归一化合并 MVP）  start  ///////////////////
	// 公理：不假定任何源是坏的，每个源都正确；多源之间的问题只在「合并」——不同源的传输
	// 表示（identity/gzip/zstd）可能不同。判定表主证=响应头 Content-Encoding(内容编码
	// 响应头)，佐证=探测首块魔数（represent.go）。识别为传输编码时解一层直供原样字节：
	// 响应头按 identity 语义重写（剥 Content-Encoding、删压缩域 Content-Length——Go 按
	// chunked 直供），客户端与缓存累积（accum）收到的都是归一化字节，缓存信封按 identity
	// 记录、收尾 sha256 校验对象随之是归一化字节（对正确源与摘要等价）。
	// 不可识别 / 解码器构建失败：按公理保守退化原样透传（旧语义）且放弃写缓存，
	// 不接入熔断（边界 6：识别/归一化异常只做本次合并剔除）。
	winnerRepr := identifyTransportRepr(res.header.Get("Content-Encoding"), res.first)
	s.log.Info("源传输表示识别",
		labels.attrs(dockerLogSourceClient, "rule", eff.Rule, "candidate", truncate(res.url, 300),
			"header", res.header.Get("Content-Encoding"), "magic", reprMagicLabel(res.first),
			"verdict", winnerRepr.String())...)
	normalized := false
	skipCacheWrite := false
	var normReader io.ReadCloser
	switch winnerRepr {
	case reprGzip, reprZstd:
		if res.status == http.StatusOK && (len(res.first) > 0 || res.body != nil) {
			dec, derr := buildNormalizedReader(winnerRepr, res.first, res.body)
			if derr != nil {
				skipCacheWrite = true
				s.log.Warn("传输编码归一化构建失败，本次退回原样透传且不写缓存（不熔断，仅本次剔除）",
					labels.attrs(dockerLogSourceClient, "rule", eff.Rule, "candidate", truncate(res.url, 300),
						"repr", winnerRepr.String(), "err", derr)...)
			} else {
				normalized = true
				normReader = dec
				applyNormalizedEntryHeader(res.header)
				res.onClose(func() { _ = dec.Close() })
				s.log.Info("传输编码归一化直供（解一层传输编码，客户端与缓存均收原样字节）",
					labels.attrs(dockerLogSourceClient, "rule", eff.Rule, "candidate", truncate(res.url, 300),
						"repr", winnerRepr.String())...)
			}
		}
	case reprUnrecognized:
		skipCacheWrite = true
		s.log.Warn("传输表示不可识别（头与魔数矛盾或编码无法交叉验证），本次原样透传且不写缓存（不熔断，仅本次剔除）",
			labels.attrs(dockerLogSourceClient, "rule", eff.Rule, "candidate", truncate(res.url, 300),
				"header", res.header.Get("Content-Encoding"), "magic", reprMagicLabel(res.first),
				"verdict", winnerRepr.String())...)
	}
	// 截断标记的响应头视图：归一化直供已删除 Content-Length（chunked），未声明长度语义
	// 用 nil 视图表达（wrapTruncatedCommit 对 nil 安全，恒追加截断标记）
	truncView := res.header
	if normalized {
		truncView = nil
	}
	// //////////////////  传输表示识别与归一化直供  end  ///////////////////////////////////////

	source := res.url
	// 响应头快照 = 客户端执行方的搭车 commit 点（与预取/续传执行方同款）：搭车订阅者
	// 由此拿到 Content-Length / Content-Type / Docker-Content-Digest 等响应头（res.header
	// 构建后只读，直接共享引用；归一化改写已完成，快照与实际写给客户端的头一致）
	if hubOn {
		hubEnt.setSnapshot(res.status, res.header, source)
	}
	s.commitStreamingHeader(w, res, cacheStatus, source)
	committed = true
	// 进度日志的时间基线自 commit（写出响应头）起算：循环前的 writeFirst 已计入 total，
	// 首条进度日志的速率为自 commit 起的平均速率
	committedAt := time.Now()
	s.log.Info("流式透传开始（已向客户端写出响应头）",
		labels.attrs(dockerLogSourceClient, "rule", eff.Rule, "candidate", truncate(source, 300), "status", res.status,
			"content_length", res.header.Get("Content-Length"), "check", eff.SuccessCheck)...)

	// 流式透传进度日志开关与基线：eff.ProgressLogInterval <= 0 关闭；lastProgressBytes 为
	// 上次进度日志时已传字节数（区间速率的分母基线），初始 0 = 首条按自 commit 起平均速率
	progressInterval := eff.ProgressLogInterval
	lastProgressAt := committedAt
	lastProgressBytes := 0
	// 上游声明的 Content-Length：可解析为正整数时进度日志附带该值与 0-100 百分比，否则不输出
	contentLength := int64(0)
	if v, err := strconv.ParseInt(strings.TrimSpace(res.header.Get("Content-Length")), 10, 64); err == nil && v > 0 {
		contentLength = v
	}

	// 活跃下载进度登记（周期汇总，见 progress_summary.go）：commit（响应头已写出）后
	// 开始写即登记 source=client，defer 注销——任何返回路径（EOF / 断开 / 读上游失败）
	// 都不留幽灵条目；每写一块经 addBytes 累加，total 取上游声明总长
	prog := s.progressRegister(dockerLogSourceClient, labels.image, labels.digest, r.Method, r.URL.Path, 0, contentLength)
	defer prog.unregister()

	// 单层 blob 的 manifest 总长兜底（上游 200 无 Content-Length 时用 manifest 记录的
	// layer size：digest → size 的进程内索引，见 blob_size_index.go）。
	blobManifestTotal := int64(0)
	if labels.digest != "" {
		if v, ok := s.manifestBlobSize(labels.digest); ok {
			blobManifestTotal = v
		}
	}
	// 单源阶段的升级目标区间：胜者响应 + manifest 兜底解析一次即可（响应头不变），
	// 之后每次判定只按「已写字节数」推进 offset。总长不可知（escalatable=false）时
	// knownTotal=0，判定按 reason=content_length_unknown 留痕。多源门控与真分片门控
	// 共用这份解析结果（两者都只读已在手的响应头，绝不额外发请求或预读 body）。
	winnerStartAt, knownTotalAt, rangeEndAt, totalSourceAt, escalatable :=
		slowEscalationTargetWithFallback(res.status, res.header, blobManifestTotal)

	// //////////////////  多源加速门控（docker 通道 + 完整 URL 通道）  start  //////////////////////
	// multi 判定本次流能否补源，以及补源的来源类型（docker / url，日志 source_type）。
	//   - docker 通道（旧语义不变）：命中规则 type=docker 即允许，单层 blob 的不变性由
	//     digest 寻址保证；
	//   - 完整 URL 通道（新增）：GET + 完整 URL 目标 + 非 docker 规则 + 上游声明体积 ≥
	//     slow-download-url-min-size + 候选数 ≥ 2 + 上游声明支持 Range，六项全满足才允许
	//    （判定与理由枚举见 urlmultisource.go 的 resolveMultiSource）。
	// 门槛全部基于「已经在手的响应头」，绝不为判定额外发请求或预读 body。
	multi := resolveMultiSource(r, target, res, eff, len(candidates))

	// //////////////////  真分片下载门控（P2-1，与多源加速互斥）  start  /////////////////////////
	// chunkGate 判定本流能否由「同一胜出候选 URL 内的 Range 分片并发」接管：GET + 客户端
	// 无 Range + 总长已知且 ≥ chunked-download-min-size + 上游声明支持 Range + 已有胜出
	// 候选（门槛与理由枚举见 chunkfetch.go 的 resolveChunkedDownload）。
	// **互斥**：接管时把 multi 强制置为不启用——慢速升级与时间驱动多源补充两套逻辑一律
	// 不跑（后续 slowEnabled / timeSupplementOn 都由 multi.enabled 派生，自然为 false），
	// 绝不允许两套并发同时拉同一段字节；日志 reason=chunked_mode_takeover 说明由分片接管。
	chunkGate := resolveChunkedDownload(r, res, eff, winnerStartAt, knownTotalAt, 0, escalatable)
	if normalized {
		// 归一化直供（编码胜者）按 A 规则只整流参与：补源/分片按 identity 偏移拼字节，
		// 与编码胜者的压缩域字节混流必然损坏——多源升级与真分片接管一律禁用（单独留痕，
		// reason=non_identity_encoding）。
		multi = multiSourcePlan{sourceType: multi.sourceType, reason: multiSourceReasonNonIdentityEncoding}
		chunkGate = chunkedGate{reason: chunkReasonNonIdentityEncoding, total: chunkGate.total}
	}
	if chunkGate.enabled {
		multi = multiSourcePlan{sourceType: multi.sourceType, reason: multiSourceReasonChunkedTakeover}
		takeoverArgs := labels.attrs(dockerLogSourceClient, "rule", eff.Rule, "candidate", truncate(source, 300),
			"reason", multiSourceReasonChunkedTakeover,
			"mode", chunkSourcesModeDesc(eff),
			"total", knownTotalAt, "total_source", totalSourceAt,
			"concurrency", eff.ChunkedDownloadConcurrency,
			"max_concurrency", eff.ChunkedDownloadMaxConcurrency,
			"per_source", eff.ChunkedDownloadPerSource,
			"adaptive", eff.ChunkedDownloadAdaptive,
			"shard_size", eff.ChunkedDownloadShardSize,
			"first_shard", eff.ChunkedDownloadFirstShardSize,
			"race", eff.ChunkedDownloadShardRace,
			"range_probe", chunkGate.rangeProbe,
			"min_size", eff.ChunkedDownloadMinSize,
			"candidates", len(candidates))
		// 默认分片模式不输出误导性的 work-stealing 字段（block_size=0 / tail_race=true）。
		if eff.ChunkedDownloadWorkStealing {
			takeoverArgs = append(takeoverArgs,
				"work_stealing", true,
				"block_size", eff.ChunkedDownloadBlockSize,
				"tail_race", eff.ChunkedDownloadTailRaceEnabled)
		}
		s.log.Info("真分片下载接管本流（慢速升级与时间驱动多源补充一律不启用）", takeoverArgs...)
	} else if chunkGate.reason != chunkReasonDisabled {
		// 开关开着但没接管：Debug 留痕原因（小文件 / 非 Range 是常态，Info 会刷屏）
		s.log.Debug("未启用真分片下载",
			labels.attrs(dockerLogSourceClient, "rule", eff.Rule, "candidate", truncate(source, 300),
				"reason", chunkGate.reason, "total", chunkGate.total,
				"min_size", eff.ChunkedDownloadMinSize, "status", res.status)...)
	}
	// //////////////////  真分片下载门控  end  //////////////////////////////////////////////////
	// 判速触发与时间驱动补充共用 multi.enabled；判速另有三个阈值可显式关闭
	//（speed<=0 / window<=0 / max-behind<=0）。
	// 判速触发是「即时触发」，允许多次补充（后续补充由下方的时间驱动判定或合并阶段判定完成）。
	slowEnabled := multi.enabled &&
		eff.SlowDownloadSpeed > 0 && eff.SlowDownloadWindow > 0 && eff.SlowDownloadMaxBehind > 0
	slowWindowAt := committedAt // 判速滑动窗口起点（自 commit 起算）
	slowWindowBytes := 0        // 窗口起点时已传字节数
	var slowMerger *slowMerger  // 升级后的有序合并器（nil = 仍在单源阶段）
	if multi.sourceType == multiSourceURL && !multi.enabled && !isPathTarget(target) {
		// 完整 URL 目标未启用多源的原因留痕：小文件/非 Range 是常态，用 Debug 级避免
		// 每个 web 请求都刷一条 Info（排障时把日志级别调到 debug 即可看到判定依据）。
		// ⚠ 只在「完整 URL 目标」上输出：非 docker 规则的路径目标会得到
		// reason=not_full_url，那条日志与「大文件多源加速」无关，输出它会变成噪音
		//（审查问题 7）。
		s.log.Debug("未启用大文件（完整 URL 目标）多源加速",
			"rule", eff.Rule, "target", truncate(target, 300), "candidate", truncate(source, 300),
			"reason", multi.reason, "candidates", len(candidates),
			"content_length", contentLength, "min_size", eff.SlowDownloadURLMinSize)
	}
	// //////////////////  多源加速门控  end  ////////////////////////////////////////////////////////

	// 时间驱动的单层 blob 多源并发补充（blob-concurrency-interval，见 slowdownload.go）：
	// 每满间隔且该层尚未完成就「只做加法」地补充尚未加入的候选源（客户端全程无感）。
	// 启用条件：多源通道已启用 + 间隔 > 0 + （docker 通道要求单层 blob 目标——manifest 等
	// 小目标没有「单层」语义；完整 URL 通道由 resolveMultiSource 的尺寸/Range 门槛把关，
	// 不再额外要求 digest）。真分片接管时 multi.enabled=false，本项自然不启用（互斥）。
	timeSupplementOn := multi.enabled && eff.BlobConcurrencyInterval > 0 &&
		(multi.sourceType == multiSourceURL || labels.digest != "")
	blobTrack := newBlobConcurrencyTrack(timeSupplementOn, committedAt, eff.BlobConcurrencyInterval)
	// 面板元信息：通道（规则/候选级代理已合并进 eff.HTTPProxy，空 = 直连）、总长来源、
	// 请求关联 id；候选尝试记录器同步挂上（面板「轮询」段从这里取）。
	if prog != nil {
		src := totalSourceAt
		if contentLength <= 0 && blobManifestTotal <= 0 {
			src = blobTotalSourceUnknown
		}
		prog.setPanelMeta(eff.HTTPProxy, src, newRequestID())
		prog.attachRecorder(rec)
	}
	if labels.digest != "" {
		// 单层下载开始（blob 目标才输出）：total 取上游声明值（206 取 Content-Range 的
		// 对象总长），拿不到用 manifest size 兜底，都没有则 unknown（total 不可知时判速/
		// 时间补充都无法评估剩余量）。
		startTotal, startTotalSource := knownTotalAt, totalSourceAt
		if !escalatable {
			startTotal, startTotalSource = blobManifestTotal, blobTotalSourceManifest
			if blobManifestTotal <= 0 {
				startTotalSource = blobTotalSourceUnknown
			}
		}
		s.log.Info("docker blob 单层下载开始（客户端主路径）",
			labels.attrs(dockerLogSourceClient, "rule", eff.Rule, "candidate", truncate(source, 300),
				"status", res.status, "total", startTotal, "total_source", startTotalSource,
				"candidates", len(candidates), "sources", 1)...)
		if reason := blobConcurrencyOffReason(eff); reason != "" {
			// 时间驱动补充未启用的一次性原因留痕（disabled / not_docker_rule）
			s.log.Info("未补充多源并发",
				labels.attrs(dockerLogSourceClient, "rule", eff.Rule, "candidate", truncate(source, 300),
					"source_type", multi.sourceType, "reason", reason, "candidates", len(candidates))...)
		}
	}
	// blobConc 时间驱动补充判定的输入（单源阶段与合并阶段共用同一份，见 slowdownload.go
	// 的 timeBlobSupplement）：merger 为 in/out，补充后回填合并器。
	var blobConc blobSupplementInput
	if blobTrack != nil {
		blobConc = blobSupplementInput{
			r:           r,
			res:         res,
			labels:      labels,
			logSource:   dockerLogSourceClient,
			eff:         eff,
			candidates:  candidates,
			startedAt:   committedAt,
			knownTotal:  knownTotalAt,
			totalSource: totalSourceAt,
			end:         rangeEndAt,
			sourceType:  multi.sourceType,
			urlTarget:   multi.sourceType == multiSourceURL,
		}
		if !escalatable {
			blobConc.knownTotal, blobConc.totalSource = 0, blobTotalSourceUnknown
		}
	}

	// //////////////////  边读上游边写客户端与累积缓冲  start  ///////////////////////////////////
	clientOK := true    // 客户端写失败（docker 已断开）后置 false：不再写客户端
	var clientErr error // 客户端断开错误（writeOut/writeFirst 检测到写失败时置值，非 nil = 断开即停）
	// accum 是响应体累积缓冲（body_bucket.go）：小响应驻留内存，超过阈值整体落盘，
	// 内存峰值与 blob 大小无关（现场 767MB 层不再在内存里累积整份内容）
	accum := newBodyBucket(streamSpoolDir(sink, eff))
	total := 0
	// 重复区间内容对账（slowMerger.verify，见 slowdownload.go 的 verifyStaleAgainstConfirmed）：
	// 补充源的过期缓冲字节与已确认输出（accum = [0..已写游标) 的权威字节）同偏移逐字节
	// 比对，不符即剪枝该源——上游谎报 206 起点 / 混入非本 blob 内容的错位字节从此进不了
	// 客户端流与缓存。闭包在合并循环 goroutine 内调用（与 writeOut 同 goroutine 串行），
	// 读 accum 无数据竞争。
	staleVerify := func(off int64, stale []byte) bool {
		return verifyStaleAgainstConfirmed(func(off int64, n int) ([]byte, error) {
			return accum.Section(off, int64(n))
		}, off, stale)
	}
	if blobTrack != nil {
		blobConc.verify = staleVerify // 建合并器时挂到 slowMerger.verify（见 timeBlobSupplement）
	}
	// clientGoneAbort 客户端断开（clientErr 非 nil）的统一终止出口：关闭上游、按既有条件
	// 保留半截（仅 blob + 开关开启 + 无 Range 的缓存可读主路径，进度不回退，见
	// captureStreamPartial）、Warn 级运维事件留痕（含 source=client 与 image/digest 统一
	// 标签、已接收字节数与半截保留状态 partial），返回断开错误给调用方——committed=true
	//（响应头已写出），调用方绝不再向客户端写任何字节，客户端将以断点续传或缓存重试接续
	//（半截保留成功时 savePartialPart 已复用既有「blob 半截前缀已保留」日志）。
	clientGoneAbort := func() error {
		res.Close() // 幂等：多源合并场景的源已由 abortAll 逐路关闭，此处兜底胜者自身
		// 候选成败结算：客户端主动断开不算该源的失败（也不是它的成功），保持
		// 「被取消 / 客户端断开不计失败」的既有口径（见 probeResult.settleAbandoned）
		res.settleAbandoned()
		// 在途层共享失败广播：本路执行方断开即停，搭车订阅者据此终止/降级（各自按既有
		// 链路 Range 续传重试或自行回源）；半截保留照旧（下方 captureStreamPartialFrom），
		// 搭车订阅者降级后从半截续传（tryServeBlobResume）或干净回源，不悬挂不死锁
		hubFail(clientErr)
		kept := s.captureStreamPartialFrom(sink, r, target, accum, source)
		if prog != nil {
			prog.finish("客户端断开")
		}
		s.log.Warn("客户端已断开，终止上游读取（不再继续读完填缓存，客户端将以断点续传或缓存重试）",
			labels.attrs(dockerLogSourceClient, "rule", eff.Rule, "candidate", truncate(source, 300),
				"status", res.status, "bytes", total, "client", "disconnected", "partial", kept,
				"err", clientErr)...)
		return clientErr
	}
	// sampler 候选速度采样器（见 candidatespeed.go）：只统计 commit 之后的真实传输速率。
	// 在首块写出之后创建（base = 已写字节数），使探测阶段读入的首块不计入样本——那段
	// 字节的耗时主要花在建连/重定向/token dance 上，混进来会系统性低估真实吞吐。
	// 速度感知关闭 / 评分 TTL<=0 时返回 nil，observe 对 nil 安全（零开销）。
	var sampler *speedSampler
	// chunkRunRef 真分片下载运行态（nil = 未接管 / 已结束）：写响应体失败时据此逐路关闭
	// 全部分片上游连接（断开即停），与多源合并的 slowMerger.abortAll 同一语义。
	var chunkRunRef *chunkDownloadRun
	// chunkDone 真分片下载是否已完整交付：为真时跳过下方的单源读循环与多源合并循环
	// （胜者连接可能只被用掉了第 0 片，其余字节由其它分片交付，绝不能再把胜者的剩余
	// body 重复读一遍）。
	chunkDone := false
	// writeOut 写一块给客户端与累积缓冲（accum 语义不变）：客户端写失败（docker 已断开）
	// 置 clientOK=false 并标记 clientErr——断开即停，读循环检测到 clientErr 立即终止上游
	// 读取（单源循环与多源合并共用；多源场景同时逐路关闭全部上游源，见 abortAll）
	writeOut := func(p []byte) {
		hubEmit(p) // 在途层共享：逐块先落盘广播（含多源合并/真分片路径交付的全部字节）
		total += len(p)
		accum.Write(p)
		prog.addBytes(len(p))         // 活跃下载周期汇总累加（与 total 同源，含客户端已断开后仍在写缓存的块）
		sampler.observe(int64(total)) // 候选速度采样（零成本：复用本就要写给客户端的字节）
		if clientOK {
			if _, werr := w.Write(p); werr != nil {
				clientOK = false
				clientErr = fmt.Errorf("%w: 写响应体失败: %v", errClientDisconnected, werr)
				if slowMerger != nil {
					// 多源合并中的断开：逐路关闭全部上游源（含尚未定局的 pending 续传源），
					// 合并循环随后自然退出，绝不再读上游
					slowMerger.abortAll("客户端已断开，终止全部上游源")
				}
				if chunkRunRef != nil {
					// 真分片下载中的断开：逐路关闭全部分片上游连接（含暂停在背压等待里的
					// 那几路），合并循环随即返回断开错误——绝不再读上游填缓存
					chunkRunRef.abortAll("客户端已断开，终止全部分片请求")
				}
				// 与 serveEntry 既有日志文案同源（broken pipe 可辨认）；断开终止事件由
				// clientGoneAbort 统一留痕（含已接收字节数与半截保留状态）
				s.log.Warn("写响应体失败（客户端已断开，终止上游读取）",
					labels.attrs(dockerLogSourceClient, "target", truncate(r.URL.Path, 200), "err", werr)...)
			}
		}
	}
	writeFirst := func() {
		if normalized {
			// 归一化模式：首块是压缩域字节不能直写——解码器的首次 Read 会消化已缓冲的
			// res.first 并立刻产出归一化字节，交给下方单源读循环统一写出（TTFB 不受影响：
			// 解码输入已在内存）。sampler 以 total=0 为基线照常工作。
			return
		}
		if len(res.first) == 0 {
			return
		}
		hubEmit(res.first) // 在途层共享：首块先落盘广播（先于 accum/客户端，见 hubEmit 契约）
		total += len(res.first)
		accum.Write(res.first)
		prog.addBytes(len(res.first))
		if clientOK {
			if _, werr := w.Write(res.first); werr != nil {
				clientOK = false
				clientErr = fmt.Errorf("%w: 写响应体失败: %v", errClientDisconnected, werr)
				s.log.Warn("写响应体失败（客户端已断开，终止上游读取）", labels.attrs(dockerLogSourceClient, "target", truncate(r.URL.Path, 200), "err", werr)...)
			}
		}
	}
	writeFirst()
	// 采样起点落在首块写出之后：base 之下的字节（探测首块）不参与样本
	sampler = s.newSpeedSampler(res, int64(total), eff)
	if clientErr != nil {
		// 首块写出即失败（客户端在 commit 后、读上游前已断开）：断开即停，终止本次回源
		return nil, true, clientGoneAbort()
	}

	// emitProgress 进度日志（单源读循环与多源合并循环同一节拍共用）：extra 追加到字段尾
	//（升级后由合并循环追加 sources=当前存活源数）
	emitProgress := func(now time.Time, extra ...any) {
		clientState := "ok"
		if !clientOK {
			clientState = "disconnected"
		}
		args := labels.attrs(dockerLogSourceClient,
			"rule", eff.Rule, "candidate", truncate(source, 300), "status", res.status,
			"bytes", total,
		)
		if contentLength > 0 {
			// 百分比取 0-100 整数（上游声明值异常偏小时截到 100，不输出越界值）
			pct := int(float64(total) / float64(contentLength) * 100)
			if pct < 0 {
				pct = 0
			} else if pct > 100 {
				pct = 100
			}
			args = append(args, "content_length", contentLength, "percent", pct)
		}
		args = append(args,
			"speed", humanBytesPerSec(int64(total-lastProgressBytes), now.Sub(lastProgressAt)),
			"elapsed", fmt.Sprintf("%.1fs", now.Sub(committedAt).Seconds()),
			"client", clientState,
		)
		args = append(args, extra...)
		s.log.Info("流式透传进度", args...)
		lastProgressAt = now
		lastProgressBytes = total
	}

	// //////////////////  真分片下载执行（P2-1 + P2-2）  start  //////////////////////////////////
	// 门控已在上面完成（chunkGate）；这里在首块写出之后执行，因此分片计划从
	// 「胜者起点 + 已写字节数」开始，覆盖剩余区间 [start, knownTotal-1]：
	//   - 第 0 片直接接管胜者既有连接（立刻出数，绝不等 K 路都连上）；
	//   - 其余片并发发 Range 请求（复用 startUpstream：请求头白名单/token dance/看门狗）；
	//   - 合并循环按绝对偏移严格有序写给客户端 + accum（chunkmerge.go）。
	if chunkGate.enabled && !chunkDone && clientErr == nil {
		chunkStart := winnerStartAt + int64(total)
		// 防御：首块已覆盖到对象总长（上游把整个 body 塞进探测首块，或声明总长异常）时不进
		// 分片模式，交给下面的单源读循环按旧语义收尾——绝不在这里直接判完成而丢掉尾部字节
		if chunkStart <= knownTotalAt-1 {
			// 候选速度采样器在分片模式下一律不采样：聚合吞吐是 K 条连接之和，喂给
			// 「按单连接速率排序候选」的速度记忆会系统性高估该候选（见 candidatespeed.go）
			sampler = nil
			run := newChunkDownloadRun(s, r, s.winnerCandidate(candidates, res.url), candidates, eff, labels,
				dockerLogSourceClient, target, res, chunkStart, knownTotalAt-1, knownTotalAt,
				eff.ChunkedDownloadConcurrency, eff.ChunkedDownloadMaxConcurrency, eff.ChunkedDownloadAdaptive)
			chunkedRanges := len(run.tasks)
			startArgs := labels.attrs(dockerLogSourceClient, "rule", eff.Rule, "candidate", truncate(source, 300),
				"reason", multiSourceReasonChunkedTakeover,
				"mode", run.sourcesMode,
				"total", knownTotalAt, "offset", chunkStart,
				"chunks", chunkedRanges,
				"concurrency", run.desired,
				"max_concurrency", chunkMaxLanesOf(run),
				"usable_sources", chunkUsableSourcesOf(run),
				"per_source", run.perSource,
				"shard_size", run.shardSize,
				"first_shard", run.firstShardSize,
				"race", run.shardRace,
				"range_probe", run.rangeProbe,
				"adaptive", eff.ChunkedDownloadAdaptive,
				"bytes", total)
			// work-stealing 字段仅在 wsMode 输出（默认分片模式不打印 block_size=0 /
			// verify_threads=0 等无效字段，避免排障误导）。
			if run.wsMode {
				startArgs = append(startArgs,
					"work_stealing", true,
					"block_size", run.wsBlockSize,
					"verify_threads", run.verifyThreads,
					"verify_block_size", run.verifyBlockSize,
					"tail_race", run.tailRace,
					"tail_race_blocks", run.tailRaceBlocks)
			}
			s.log.Info("真分片下载开始（Range 分片并发，按偏移有序合并）", startArgs...)
			chunkRunRef = run
			// 面板：挂上真分片引擎（多源分片 AB 总开关开启时才非 nil；进行中块的
			// 「策略 / 在飞 / 最近事件」与收尾「分片 / 分表明细 / …」段的数据源，
			// panel_chunk.go——总开关关闭时不挂，面板输出与旧版逐字节一致）。
			if prog != nil {
				mode, foldLimit := s.abTableOptions()
				prog.attachChunkRun(run, mode, foldLimit)
			}
			cerr := run.merge(writeOut, func() bool { return clientErr != nil },
				func(now time.Time, live int) {
					// 与单源读循环同一节拍：到 progress-interval 输出一条进度（sources=当前
					// 活跃分片路数，便于判断自适应是否真的加上了）
					if progressInterval > 0 && !s.panelActive() && now.Sub(lastProgressAt) >= progressInterval {
						emitProgress(now, "sources", live)
					}
				})
			chunkRunRef = nil
			switch {
			case cerr == nil:
				// 剩余区间全部按序交付：跳过单源读循环/多源合并循环，直接走既有收尾
				//（accum 已含完整对象，写缓存前的 sha256/长度强校验照常执行）
				chunkDone = true
				s.log.Info("真分片下载完成（已按偏移有序交付全部剩余字节）",
					labels.attrs(dockerLogSourceClient, "rule", eff.Rule, "candidate", truncate(source, 300),
						"total", knownTotalAt, "bytes", total,
						"cost", time.Since(committedAt).Round(time.Millisecond).String())...)
			case errors.Is(cerr, errClientDisconnected):
				// 客户端断开：统一走断开终止出口（半截保留 + Warn 留痕，绝不再写客户端）
				return nil, true, clientGoneAbort()
			default:
				// 分片重试耗尽 / 回退后仍被忽略 Range：按「commit 后失败」既有语义终止
				//（已发字节不回退，blob 半截保留走同一条件，半截数据绝不入库）
				res.Close()
				// 候选成败结算：上游交付失败记该源一次失败（头快身断的源必须能降级）
				res.settleFailed()
				hubFail(cerr) // 在途层共享失败广播（搭车订阅者终止/降级，本路响应照常截断收尾）
				s.captureStreamPartialFrom(sink, r, target, accum, source)
				if prog != nil {
					prog.finish("失败")
				}
				s.log.Error("真分片下载失败，终止本次响应且不写缓存（已发字节不回退，半截数据绝不入库）",
					labels.attrs(dockerLogSourceClient, "rule", eff.Rule, "candidate", truncate(source, 300),
						"status", res.status, "bytes", total, "err", cerr)...)
				// 未声明长度时标记「需中止连接」：调用方据此 panic(http.ErrAbortHandler)
				// 让客户端感知截断（见 errStreamingTruncated 注释）
				return nil, true, wrapTruncatedCommit(fmt.Errorf("真分片下载失败（%s）: %w", source, cerr), res.header)
			}
		}
	}
	// //////////////////  真分片下载执行（P2-1 + P2-2）  end  ////////////////////////////////////

	// 归一化直供时读解码器（探测首块 res.first 已在解码器输入里，绝不重复读）；其余原样
	// 读 res.body。归一化且探测期已到 EOF（res.body == nil，内容全部在首块里）时解码器
	// 非空，同样进入本循环排干解码输出。
	loopSrc := io.Reader(res.body)
	if normalized {
		loopSrc = normReader
	}
	if !chunkDone && loopSrc != nil {
		// 上游读经 progressReader 记入看门狗：read-timeout（无新增数据）语义与旧版一致，
		// 慢速但持续传输的大 blob 不会被误砍；客户端写阻塞（接收慢）时读循环随之放缓，
		// 窗口内只要上游仍有新数据到达就不会触发 read-timeout
		pr := &progressReader{r: loopSrc, wd: res.wd}
		buf := make([]byte, streamChunkSize)
		for {
			n, rerr := pr.Read(buf)
			if n > 0 {
				// 上游 socket 读点统一计入 netRecv 并经过全局限速（单源主路径；分片路径在
				// run.noteRecv 内计量+限速，缓存 HIT/本地回放不经过本循环）；取消错误必须
				// 立即终止读循环，绝不能在客户端断开/ctx 取消后继续读上游。
				if terr := chunkNetRecvThrottle(r.Context(), int64(n)); terr != nil {
					if clientErr != nil || r.Context().Err() != nil {
						return nil, true, clientGoneAbort()
					}
					res.Close()
					res.settleAbandoned()
					return nil, true, wrapTruncatedCommit(fmt.Errorf("全局限速等待取消: %w", terr), truncView)
				}
				writeOut(buf[:n])
			}
			// 断开即停：客户端写失败（clientErr 非 nil）立即终止上游读取——进度日志自然
			// 不再输出，半截保留与运维事件留痕统一走 clientGoneAbort
			if clientErr != nil {
				return nil, true, clientGoneAbort()
			}
			// 流式透传进度日志：按 progress-interval 周期留痕回源进度（类似 docker pull 的
			// xxMB/342.7MB 进度感），间隔内整条流已完成则一条都不出（最终日志已有成败留痕）。
			// 用循环内时间检查而非定时器 goroutine 实现：上游停滞无新数据时读循环阻塞、
			// 自然不输出进度（属预期，间隔内的沉默即「无进度」本身）
			if progressInterval > 0 && !s.panelActive() && time.Since(lastProgressAt) >= progressInterval {
				emitProgress(time.Now())
			}
			// 慢速升级触发判定（与进度日志同一节拍；rerr==nil 才判，EOF 同拍到达时走正常收尾）：
			// 窗口满且窗口平均送出速率 < slow-download-speed 判「过慢」，再校验剩余字节
			//（已知总长 - 当前位置）>= slow-download-min-remaining 与候选数 > 1，全部满足
			// 才升级（客户端已断开时 clientErr 非 nil，已在上方断开出口终止本流，到不了这里）。
			// 判速触发是「即时触发」，与时间驱动补充共用同一套「加入新源」逻辑与同一合并器；
			// 升级后转入合并循环，后续补充由合并循环里的时间判定继续做（允许多次补充）。
			if slowEnabled && slowMerger == nil && rerr == nil && time.Since(slowWindowAt) >= eff.SlowDownloadWindow {
				windowSent := int64(total - slowWindowBytes)
				windowElapsed := time.Since(slowWindowAt)
				slowWindowAt = time.Now() // 窗口滚动（触发与否都重新计窗）
				slowWindowBytes = total
				if slowEscalationDue(windowSent, windowElapsed, eff.SlowDownloadSpeed) {
					remaining := slowEscalationRemaining(knownTotalAt, winnerStartAt, int64(total))
					if escalatable && remaining >= eff.SlowDownloadMinRemaining && len(candidates) > 1 {
						offset := winnerStartAt + int64(total)
						others := escalationCandidates(candidates, res.url)
						s.log.Info("下载过慢，升级多源并发续传",
							labels.attrs(dockerLogSourceClient, "rule", eff.Rule, "candidate", truncate(source, 300),
								"source_type", multi.sourceType,
								"reason", multiSourceReasonSlowWindow,
								"bytes", total, "content_length", knownTotalAt,
								"total_source", totalSourceAt,
								"window", eff.SlowDownloadWindow.String(),
								"window_speed", humanBytesPerSec(windowSent, windowElapsed),
								"sources", len(others)+1)...)
						// 升级动作：胜者既有连接不中断并入合并，其余全部候选并发 Range 续传
						//（每候选一个 goroutine，复用 startUpstream 公共底层）
						slowMerger = s.escalateSlowSources(r, res, offset, others, eff, knownTotalAt, rangeEndAt,
							labels, dockerLogSourceClient, multi.sourceType == multiSourceURL,
							"source_type", multi.sourceType,
							"reason", multiSourceReasonSlowWindow,
							"total_source", totalSourceAt, "elapsed", time.Since(committedAt).Round(time.Millisecond).String())
						if prog != nil {
							prog.attachMerger(slowMerger) // 面板：分块段/代理侧进度取自合并器
						}
						slowMerger.verify = staleVerify // 重复区间对账（时间触发通道同一套）
						// 升级为 K 路并发后，累计字节是聚合吞吐：把本次候选速度采样直接
						// 结算掉，绝不把聚合速率记到胜者名下（见 speedSampler.discard）
						sampler.discard()
						// 回填时间驱动判定的输入（合并阶段：res 连接已移交合并器，只做增量加源）
						blobConc.merger = slowMerger
						blobConc.knownTotal, blobConc.totalSource, blobConc.end = knownTotalAt, totalSourceAt, rangeEndAt
						break // 转入下方有序合并循环（胜者 body 保持活体移交）
					}
					s.log.Debug("流式回源判慢但暂不满足升级条件",
						labels.attrs(dockerLogSourceClient, "rule", eff.Rule, "candidate", truncate(source, 300),
							"source_type", multi.sourceType,
							"window_speed", humanBytesPerSec(windowSent, windowElapsed),
							"speed", humanBytesPerSec(eff.SlowDownloadSpeed, time.Second),
							"known_total", knownTotalAt, "remaining", remaining, "total_source", totalSourceAt,
							"min_remaining", eff.SlowDownloadMinRemaining, "candidates", len(candidates))...)
				}
			}
			// 时间驱动的多源并发补充判定（与进度日志同一节拍；每满 blob-concurrency-interval
			// 一次）：单源阶段首次满足即建合并器接手胜者连接（break 转入下方合并循环），
			// 之后每轮继续判定并把尚未加入的候选源增量补进同一合并器（只做加法，不切源）。
			// 这条通道不依赖速率与 Content-Length（总长可用 manifest size 兜底），专治
			// 「上游 200 无 Content-Length → 判速升级被静默跳过」的现场故障。
			if blobTrack != nil && rerr == nil {
				if round, due := blobTrack.due(time.Now()); due {
					blobConc.round = round
					blobConc.now = time.Now()
					blobConc.bytes = int64(total)
					blobConc.offset = winnerStartAt + int64(total)
					blobConc.clientGone = clientErr != nil
					if s.timeBlobSupplement(&blobConc) {
						slowMerger = blobConc.merger
						if prog != nil {
							prog.attachMerger(slowMerger) // 面板：分块段/代理侧进度取自合并器
						}
						// 同上：进入多源并发阶段后不再采样单源速率
						sampler.discard()
						blobConc.res = nil // 胜者连接已移交合并器：后续判定只做增量加源
						break
					}
				}
			}
			if rerr != nil {
				if errors.Is(rerr, io.EOF) {
					break // 完整读完：半截数据不存在，可以入库
				}
				// commit 后上游读取失败：blob 半截保留（仅 blob + 开关开启 + 无 Range 的
				// 缓存可读主路径；进度不回退，见 partial_resume.go）、终止本次响应、不写缓存
				res.Close()
				// 候选成败结算：这次候选没把 body 交完 = 该源失败（「头快身断」必须降级）
				res.settleFailed()
				hubFail(rerr) // 在途层共享失败广播（搭车订阅者终止/降级，本路响应照常截断收尾）
				s.captureStreamPartialFrom(sink, r, target, accum, source)
				if prog != nil {
					prog.finish("失败")
				}
				s.log.Error("流式回源读上游失败，终止本次响应且不写缓存（半截数据绝不入库）",
					labels.attrs(dockerLogSourceClient, "rule", eff.Rule, "candidate", truncate(source, 300),
						"status", res.status, "bytes", total, "err", rerr)...)
				// 未声明长度时标记「需中止连接」：调用方据此 panic(http.ErrAbortHandler)
				// 让客户端感知截断（见 errStreamingTruncated 注释）
				return nil, true, wrapTruncatedCommit(fmt.Errorf("流式回源读上游失败（%s）: %w", source, rerr), truncView)
			}
		}
	}

	// //////////////////  慢速升级后的有序合并循环  start  ///////////////////////////////////////
	if !chunkDone && slowMerger != nil {
		// 有序合并：胜者（首位，天然从当前 total 继续）+ 全部续传源按绝对偏移严格有序
		// 写给客户端与 accum；落后源按 max-behind 剪枝收敛带宽放大；游标推进到已知总长
		// 走既有 EOF 收尾，全部源耗尽未到总长按「commit 后读上游失败」语义终止。
		// 时间驱动补充在此继续：每满 blob-concurrency-interval 把尚未加入的候选源增量
		// 补进同一合并器（只做加法，绝不切换/中断已在下载的源）。
		if _, merr := slowMerger.run(writeOut, func(now time.Time, live int) {
			// 与单源读循环同一节拍：仅到 progress-interval 间隔才输出；
			// 升级后追加 sources 字段输出当前存活源数
			if progressInterval > 0 && !s.panelActive() && time.Since(lastProgressAt) >= progressInterval {
				emitProgress(now, "sources", live)
			}
			if blobTrack != nil {
				if round, due := blobTrack.due(now); due {
					blobConc.round = round
					blobConc.now = now
					blobConc.bytes = int64(total)
					blobConc.offset = slowMerger.cursor()
					blobConc.merger = slowMerger
					blobConc.clientGone = clientErr != nil
					s.timeBlobSupplement(&blobConc)
				}
			}
		}); clientErr != nil {
			// 断开即停：多源合并中的客户端断开——writeOut 已调 abortAll 逐路关闭全部上游
			// 源（含尚未定局的 pending 续传源，其尝试协程定局时发现剪枝标记自行释放连接），
			// 缓冲内未写数据一并废弃，统一走断开终止出口（半截保留 + Warn 留痕 + 断开错误）。
			// 即便 abort 恰好发生在游标已达总长的临界（run 返回成功），同样按断开终止：
			// 断开后不再有「继续收尾填缓存」，全路径断开语义一致。
			return nil, true, clientGoneAbort()
		} else if merr != nil {
			// 多源合并失败（非断开，既有语义不变）：blob 半截保留（同上——accum 即按序
			// 合并出的已送前缀）、终止本次响应、不写缓存
			// 候选成败结算：胜者候选这一路没把内容交完 = 该源失败（与单源读失败同一口径）
			res.settleFailed()
			hubFail(merr) // 在途层共享失败广播（搭车订阅者终止/降级，本路响应照常截断收尾）
			s.captureStreamPartialFrom(sink, r, target, accum, source)
			if prog != nil {
				prog.finish("失败")
			}
			s.log.Error("流式回源读上游失败，终止本次响应且不写缓存（半截数据绝不入库）",
				labels.attrs(dockerLogSourceClient, "rule", eff.Rule, "candidate", truncate(source, 300),
					"status", res.status, "bytes", total, "err", merr)...)
			// 未声明长度时标记「需中止连接」：调用方据此 panic(http.ErrAbortHandler)
			// 让客户端感知截断（见 errStreamingTruncated 注释）
			return nil, true, wrapTruncatedCommit(fmt.Errorf("流式回源读上游失败（%s）: %w", source, merr), res.header)
		}
	}
	// //////////////////  慢速升级后的有序合并循环  end  /////////////////////////////////////////

	res.Close() // 幂等：升级路径的源（含胜者）已由合并器统一关闭
	// 候选成败结算：body 已按序完整交付（干净 EOF / 游标到已知总长）→ 记该源成功
	//（连续失败清零、立即解除熔断；「头快身断」的源走不到这里，见 settleFailed）
	res.settleDelivered()
	// //////////////////  边读上游边写客户端与累积缓冲  end  /////////////////////////////////////

	entry = &cache.Entry{
		Status:   res.status,
		Header:   res.header,
		StoredAt: time.Now(),
		Source:   source,
		// 仅未发生多源合并/分片多源时才视为单一候选来源（供写缓存摘要不符时的熔断归因）
		SourceExclusive: slowMerger == nil && !chunkDone,
	}
	// 响应体交给条目：小响应走内存，大响应保持落盘（BodyStream），回放与写缓存全程流式
	accum.Install(entry)
	if (finalize == nil || skipCacheWrite) && entry.BodyStream != nil {
		// BYPASS（不写缓存、也不会有单飞等待方回放该条目）与「识别/归一化异常仅本次剔除」
		// 同款处置：落盘临时 body 用完即释放，避免 MB 级临时文件在缓存目录滞留到下次后台清理
		entry.ReleaseBody()
	}
	if finalize != nil && !skipCacheWrite {
		finalize(entry) // 既有条件（仅 200 且过判据）内用 cache.Set 原子写缓存并留痕
	} else if skipCacheWrite {
		// 公理边界（识别/归一化异常只做本次剔除）：不写缓存（半截数据绝不入库）、不接
		// 熔断状态机；字节已按原样透传给客户端，单飞等待方拿不到条目会按既有超时自行回源
		s.log.Info("本次表示识别/归一化异常，仅本次剔除：不写缓存（不熔断）",
			labels.attrs(dockerLogSourceClient, "rule", eff.Rule, "candidate", truncate(source, 300),
				"bytes", total, "status", res.status)...)
	}
	// 在途层共享 EOF 成功收场：缓存写入已完成（搭车条目 done 后滞留一分钟的兜底窗口内，
	// 并发 MISS 经 servePrefetchHubDoneHit 直接走缓存 HIT；缓存意外缺失时兜底出口返回
	// false 让调用方走既有回源）。搭车订阅者收完 channel 缓冲内的最后增量即完整 body，
	// 与执行方写给客户端的内容逐字节一致（同一 writeOut 拆分的两路）。
	hubFinishDone()

	if prog != nil {
		prog.finish("完成") // 面板收尾块/汇总完成计数
	}
	// //////////////////  成功返回日志（字段与 serveEntry 兼容）  start  /////////////////////////
	// 多源并发补充过的流：完成日志补充 sources / alive_sources（源总数与收尾时存活源数），
	// 与剪枝日志同一组字段名，便于聚合「一次下载总共用了几路源、收尾时还剩几路」。
	var concAttrs []any
	if slowMerger != nil {
		concAttrs = []any{"sources", slowMerger.sourceCount(), "alive_sources", slowMerger.finalAlive()}
	}
	// okArgs 组装「成功返回内容」类日志的字段（状态 200/206 共用，extra 追加多源字段）
	okArgs := func(extra ...any) []any {
		fields := []any{"rule", eff.Rule, "upstream", source, "status", res.status,
			"bytes", total, "cache", cacheStatus}
		return labels.attrs(dockerLogSourceClient, append(fields, extra...)...)
	}
	switch {
	case res.status == http.StatusPartialContent:
		s.log.Info("成功返回内容（Range 206 流式透传，不写缓存）", okArgs(concAttrs...)...)
	case res.status == http.StatusNotModified:
		s.log.Info("内容未变更（304），客户端缓存副本有效",
			labels.attrs(dockerLogSourceClient, "rule", eff.Rule, "upstream", source, "cache", cacheStatus)...)
	case res.status == http.StatusOK && total > 0:
		s.log.Info("成功返回内容", okArgs(concAttrs...)...)
	}
	s.log.Info("代理请求完成",
		labels.attrs(dockerLogSourceClient,
			"method", r.Method,
			"target", truncate(r.URL.Path, 300),
			"status", res.status,
			"cache", cacheStatus,
			"upstream", source,
			"rule", eff.Rule,
			"bytes", total,
			"cost", time.Since(start).Round(time.Millisecond).String(),
		)...)
	// //////////////////  成功返回日志（字段与 serveEntry 兼容）  end  ///////////////////////////
	return entry, true, nil
}

// //////////////////  进度日志的人类可读格式化  start  /////////////////////////////////////////

// humanBytes 把字节数格式化为人类可读字符串：不足 1MB 原样输出字节数（如 8192B），
// 1MB 起按 1024 进制换算、最多保留两位小数并去掉尾零：如 8.39MB / 342.7MB / 1.21GB，
// 供进度日志的字节数与速率字段复用。
func humanBytes(n int64) string {
	if n < 1024*1024 {
		return strconv.FormatInt(n, 10) + "B"
	}
	// 档位表从 B 起与 v 的当前单位对齐（v 初始即字节数），逐档 /1024 直到不足 1024 或到顶；
	// 上方已把 <1MB 挡在 B 分支，走到这里至少落在 MB 档
	units := [...]string{"B", "KB", "MB", "GB", "TB", "PB", "EB"}
	v := float64(n)
	i := 0
	for v >= 1024 && i < len(units)-1 {
		v /= 1024
		i++
	}
	// 保留两位小数，再去掉末尾多余的 0 与孤立小数点（342.70 -> 342.7、8.00 -> 8）
	s := strconv.FormatFloat(v, 'f', 2, 64)
	s = strings.TrimRight(strings.TrimRight(s, "0"), ".")
	return s + units[i]
}

// humanBytesPerSec 把「d 时间内传输 bytes」折算为速率字符串（如 "13.2MB/s"），
// 复用 humanBytes 的格式；d <= 0（时钟回拨等异常）时输出 0B/s 兜底。
func humanBytesPerSec(bytes int64, d time.Duration) string {
	if d <= 0 {
		return "0B/s"
	}
	return humanBytes(int64(float64(bytes)/d.Seconds())) + "/s"
}

// //////////////////  进度日志的人类可读格式化  end  ///////////////////////////////////////////
