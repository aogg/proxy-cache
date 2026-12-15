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
func (s *Server) runPrefetchBlobChunkEngine(req *http.Request, res *probeResult, candidates []candidate,
	key, target, digest string, labels dockerLogInfo, eff config.Options,
	ent *prefetchStreamEntry, write func([]byte) error) (handled bool, err error) {
	if res == nil || req == nil || ent == nil || write == nil {
		return false, nil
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
	run.setABLevel(levelB, key)
	run.ab.raceEnabled = eff.ChunkedDownloadRaceStrategyAEnabled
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
	// 若此前已有保存的 B 暂停位点（同 run 复用场景/跨 run）：过期或来源校验不一致则丢弃
	// 重下（安全优先：分片区间/总长变化时不沿用过旧位点）。
	if rp, expired := chunkLevelMgr.lookupResumePoint(key, time.Now()); expired {
		s.log.Info("B 暂停位点已过期，丢弃并整 blob 重下",
			dockerLogAttrs(dockerLogSourcePrefetch, labels.image, "rule", eff.Rule,
				"digest", digest, "key", key, "reason", "resume_expired")...)
		_ = rp
	}
	merr := run.merge(writeFn, clientGone, progress)
	if writeErr != nil {
		return true, fmt.Errorf("%w: %v", errPrefetchChunkWrite, writeErr)
	}
	if merr != nil {
		return true, merr
	}
	return true, nil
}
