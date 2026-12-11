// chunkprobe.go —— 多源分片的「源池轻量 Range 预探测」。
//
// 实测动机（2026-12-11，真实 277MB docker layer，11 个镜像候选，multi 模式）：开头 1 秒
// 内连续剔除 7 个坏源（401 / 403 / 525 / DNS 失败 / 忽略 Range），这些源并不是「慢慢变坏」，
// 而是**一开始就没有分片能力**。让分片 lane 逐个去撞它们，代价是：每个坏源都要占一路 lane
// 去做一次注定失败的请求，而好源那几路本来可以立刻跑满。
//
// 本文件做的事：commit 之后、首片已经在出数的前提下，**并行**对源池里每个非胜者源做一次
// 「64KB Range」轻量探测（短超时），只验证三件事：
//  1. 能建连、能拿到响应头（DNS / 连接 / TLS / 代理都通）；
//  2. 响应是 206 且 Content-Range 与请求区间完全一致（不忽略 Range）；
//  3. 这段 64KB 能真的读齐（不是「头快身断」或 HTML 反爬页）。
//
// 探测失败的源直接剔除、不进源池；探测**永远不计入自适应窗口失败**（它是「筛掉没有分片
// 能力的源」，不是「当前网络退化的证据」，见 chunkSourceFailure）。
//
// 绝不阻塞首片出数：
//   - 0 号片照旧接管胜者既有连接，预探测只针对非胜者源；
//   - 探测期间该源暂不分配给分片 lane（避免 64KB 探测与分片同时压同一个镜像源），但这个
//     「占用」有硬上限 chunkSourceProbeHoldMax：到点后无论探测是否结束都恢复可分配，
//     绝不让一个卡住的探测把并发爬坡拖住。
//
// 内容一致性不在预探测里判断：跨源字节仍由 fetchTask 的 64KB guard 逐字节对账 + 写缓存前
// 的 sha256/长度强校验兜底（预探测只做「能力筛查」，不降低红线）。

package proxy

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"time"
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
	chunkSourceProbeHoldMax = time.Second
)

// sourceProbeOutcome 一次源预探测的结果：ok=true 表示该源可承担分片；否则 reason 为剔除
// 原因枚举（chunkSourceReason*），err 为具体错误（日志用）。
type sourceProbeOutcome struct {
	ok     bool
	reason string
	err    error
}

// startSourcePreprobe 启动源池预探测（异步，绝不阻塞首片出数）。返回的 stop 函数会先取消
// 全部探测再等 goroutine 收手——调用方（merge）defer 它，保证不泄漏请求。
//
// 只在 multi 模式 + 有多个源时启用；winner 模式（现有行为）完全不受影响。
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
		// 已经在被 lane 使用的源不重复探测（它的成败由 lane 自己反馈，别重复打同一源）
		if src.active > 0 {
			continue
		}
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
			src.probing = false
			run.mu.Unlock()
			if out.ok || ctx.Err() != nil {
				run.broadcast()
				return
			}
			run.markSourceBadPreprobe(src, out.reason, out.err)
			// 源被剔除后容量收缩（markSourceBadLocked 已钳制路数）：唤醒合并循环补路/收敛
			run.ensureLanes()
		}()
	}
	run.s.log.Debug("多源分片源池预探测已启动（每源 64KB Range + 短超时；失败源直接不进源池）",
		run.labels.attrs(run.logSource, "rule", run.eff.Rule,
			"sources", len(targets), "per_source", run.perSource,
			"mode", run.sourcesMode, "hold_max", chunkSourceProbeHoldMax.String())...)
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	return func() {
		cancel()
		<-done
	}
}

// probeSource 对一个源做一次轻量 Range 预探测（64KB / 短超时）。
//
// 复用 startUpstream（请求头白名单 / 该源自己的代理与 TLS / docker token dance / 看门狗），
// 绝不另造一套回源逻辑；区间起点取分片计划起点，和真正要拉的分片同偏移。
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
			got += int64(n)
			if rerr != nil {
				break
			}
		}
	}
	if got < need {
		if ctx.Err() != nil {
			return sourceProbeOutcome{
				reason: chunkSourceReasonConnectFailure,
				err:    fmt.Errorf("预探测 %s 内未拿到 %d 字节（已收 %d）", chunkSourceProbeTimeout, need, got),
			}
		}
		return sourceProbeOutcome{
			reason: chunkSourceReasonBadRange,
			err:    fmt.Errorf("预探测区间字节不足（已收 %d/%d 字节）", got, need),
		}
	}
	return sourceProbeOutcome{ok: true}
}
