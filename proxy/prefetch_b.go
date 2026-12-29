// prefetch_b.go —— B 级（docker 后台预取）接入统一多源分片引擎。
//
// 仅总开关 chunked-download-multi-source-ab 开启且 b-shard-enabled 开启时生效：
//   - 预取 blob 与客户端 blob 走同一分片引擎（同一本 40 并发账本、同一源池/206 严格
//     校验/跨源 64KB guard/块级校验/尾部竞速/慢源换源/全局限速）；
//   - 等级 = B：受 B 门禁约束（A 级 >50% 分片有进度或没有可下载 A 才启动）、只用账本
//     B 剩余额度（bMax / max-aFloor）、A 到达时可被回收冗余竞速/暂停并可续拉；
//   - 写入目标仍是 hub 临时文件 + writeBroadcast 增量广播：已下载前缀/订阅者搭车语义
//     完全复用，不另造第二套写缓存逻辑；最终 finalizeFetchEntry 整文件 sha256+长度强
//     校验照常执行；
//   - 不叠加 slowdownload 多源合并（避免与分片引擎双写者）。

package proxy

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"proxy-cache/config"
)

// errPrefetchChunkWrite 分片引擎写预取临时文件/广播失败。
var errPrefetchChunkWrite = errors.New("预取分片写入失败")

// runPrefetchBlobChunkEngine 在预取 blob 首次响应已写好、剩余 body 待读时，尝试由
// 统一分片引擎（B 级）接管。返回值 handled=true 表示已由引擎处理（err 为引擎结果）；
// handled=false 表示不满足分片条件，调用方继续旧单流读循环。
// prog 为预取执行方的活跃下载条目（面板挂接用；可为 nil——面板未启用时无条目）。
func (s *Server) runPrefetchBlobChunkEngine(ctx context.Context, req *http.Request, res *probeResult, candidates []candidate,
	key, target, digest string, labels dockerLogInfo, eff config.Options,
	ent *prefetchStreamEntry, write func([]byte) error, bOwner *prefetchBOwner, prog *progressSummaryEntry) (handled bool, err error) {
	if res == nil || req == nil || ent == nil || write == nil {
		return false, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	// 判定已知总长：优先响应头（200 的 Content-Length / Content-Range），缺失回退 manifest
	// blob size 索引（recordManifestBlobSizes 与预取开关无关，已记录）。
	manifestTotal := int64(0)
	if v, ok := s.manifestBlobSize(digest); ok && v > 0 {
		manifestTotal = v
	}
	winnerStartAt, knownTotal, _, _, escalatable := slowEscalationTargetWithFallback(res.status, res.header, manifestTotal)
	if knownTotal <= 0 && manifestTotal > 0 {
		knownTotal = manifestTotal
		escalatable = true
	}
	alreadySent := int64(len(res.first))
	gate := resolveChunkedDownload(req, res, eff, winnerStartAt, knownTotal, alreadySent, escalatable)
	if !gate.enabled {
		return false, nil
	}
	chunkStart := winnerStartAt + alreadySent
	if chunkStart > knownTotal-1 {
		return false, nil
	}
	run := newChunkDownloadRun(s, req, s.winnerCandidate(candidates, res.url), candidates, eff, labels,
		dockerLogSourcePrefetch, target, res, chunkStart, knownTotal-1, knownTotal,
		eff.ChunkedDownloadConcurrency, eff.ChunkedDownloadMaxConcurrency, eff.ChunkedDownloadAdaptive)
	if run.ab == nil {
		// 总开关关闭/未启用新引擎：回落旧路径
		return false, nil
	}
	// 面板：挂上真分片引擎（B 级预取路径；进行中块「策略 / 在飞 / 最近事件」与收尾
	// 「分片 / 分表明细 / …」段的数据源，panel_chunk.go）。prog 可为 nil（无面板条目）。
	if prog != nil {
		mode, foldLimit := s.abTableOptions()
		prog.attachChunkRun(run, mode, foldLimit)
	}
	// 把预取 blob 的独立任务 ctx（含超时/取消）作为 run 父上下文：与 manifest 请求断开
	// 解耦，但超时能取消读/限速等待并释放票与归属。
	run.setRunBaseContext(ctx)
	if bOwner != nil {
		// 校验预占归属仍属于本凭据：owner 缺失或被另一 A 抢走（runID 变化）→ 返回
		// errABOwnerConflict 按正常让路跳过（不登记 activeA、不拉流、不占 A 票、不写缓存）。
		o := chunkLevelMgr.ownerOf(key)
		if o == nil || o.runID != bOwner.runID {
			return true, errABOwnerConflict
		}
		switch o.level {
		case levelA:
			// 预取预占已被客户端搭车提升为 A：直接以 A 身份启动并复用归属/数据面。
			run.setAPreclaim(bOwner)
		case levelB:
			run.setABLevel(levelB, key)
			// 复用预取发包前已完成的门禁/归属预占，引擎内不再等第二次门禁/重复 claim。
			run.setBPreclaim(bOwner)
		default:
			return true, errABOwnerConflict
		}
	} else {
		run.setABLevel(levelB, key)
	}
	// B 的竞速策略A必须同时尊重 multi-source-shard 子开关（关闭多源分片时不启用竞速）。
	run.ab.raceEnabled = eff.ChunkedDownloadRaceStrategyAEnabled && eff.ChunkedDownloadMultiSourceShard
	run.ab.resliceEnabled = false // B 不触发 A 卡顿再分片（只做慢源换源/暂停让路）
	// 预取路径重试/换源同样受该 blob 独立预算约束（不共享整任务 5 分钟 ctx）。
	var writeErr error
	writeFn := func(p []byte) {
		if writeErr != nil || len(p) == 0 {
			return
		}
		if werr := write(p); werr != nil {
			writeErr = werr
		}
	}
	clientGone := func() bool {
		return writeErr != nil
	}
	progress := func(now time.Time, live int) {}
	// 跨 run B 暂停位点：按 key 校验 TTL/总长/来源后复用或安全丢弃重下（绝不静默忽略）。
	s.validateBResumePoint(key, digest, knownTotal, candidates, labels, eff, run)
	merr := run.merge(writeFn, clientGone, progress)
	if run.isStoppedForA() {
		return true, fmt.Errorf("%w: %v", errABOwnerConflict, merr)
	}
	if writeErr != nil {
		return true, fmt.Errorf("%w: %v", errPrefetchChunkWrite, writeErr)
	}
	if merr != nil {
		return true, merr
	}
	return true, nil
}

// validateBResumePoint 校验跨 run 的 B 暂停位点（key/过期/总长/来源）：
//   - 过期/非法/总长变化/来源不在候选列表：丢弃位点并记录原因，整 blob 安全重下；
//   - 合法但本 run 没有可直接复用的半截文件：记录位点信息（含 VerifiedBitmap 块数、
//     GuardAnchorHash 是否存在）后安全丢弃并重下，绝不只 `_ = rp` 静默吞掉。
func (s *Server) validateBResumePoint(key, digest string, knownTotal int64, candidates []candidate,
	labels dockerLogInfo, eff config.Options, run *chunkDownloadRun) {
	rp, expired := chunkLevelMgr.lookupResumePoint(key, time.Now())
	if expired {
		s.log.Info("B 暂停位点已过期，安全丢弃并整 blob 重下",
			dockerLogAttrs(dockerLogSourcePrefetch, labels.image, "rule", eff.Rule,
				"digest", digest, "key", key, "reason", "resume_expired")...)
		return
	}
	if rp == nil {
		return
	}
	discard := func(reason string) {
		chunkLevelMgr.discardResumePoint(key)
		s.log.Info("B 暂停位点校验未通过，安全丢弃并整 blob 重下",
			dockerLogAttrs(dockerLogSourcePrefetch, labels.image, "rule", eff.Rule,
				"digest", digest, "key", key, "reason", reason,
				"rp_offset", rp.Offset, "rp_total", rp.Total, "known_total", knownTotal,
				"rp_source", truncate(rp.SourceURL, 200))...)
	}
	if rp.Key != "" && rp.Key != key {
		discard("key_mismatch")
		return
	}
	if rp.Total > 0 && knownTotal > 0 && rp.Total != knownTotal {
		discard("total_mismatch")
		return
	}
	if rp.Offset < 0 || (knownTotal > 0 && rp.Offset > knownTotal) {
		discard("offset_out_of_range")
		return
	}
	if rp.SourceURL != "" {
		found := false
		for _, c := range candidates {
			if c.url == rp.SourceURL {
				found = true
				break
			}
		}
		if !found {
			discard("source_changed")
			return
		}
	}
	// 校验通过但没有对应的可复用半截文件/临时数据（跨 run 仅内存稀疏位点，不把分片位图
	// 直接续写进 .part 语义）：安全丢弃重下，并记录参与校验的位点字段供观测。
	bits := 0
	for _, w := range rp.VerifiedBitmap {
		for w != 0 {
			w &= w - 1
			bits++
		}
	}
	hasAnchor := rp.GuardAnchorHash != ([32]byte{})
	chunkLevelMgr.discardResumePoint(key)
	s.log.Info("B 暂停位点校验通过但无可用跨 run 半截数据，安全丢弃并整 blob 重下",
		dockerLogAttrs(dockerLogSourcePrefetch, labels.image, "rule", eff.Rule,
			"digest", digest, "key", key, "reason", "resume_discarded_no_partial",
			"rp_offset", rp.Offset, "rp_total", rp.Total, "verified_blocks", bits,
			"guard_anchor", hasAnchor, "rp_source", truncate(rp.SourceURL, 200))...)
	_ = run
}
