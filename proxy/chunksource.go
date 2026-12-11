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
	// chunkSourceReasonHTMLPage 返回 text/html 反爬/错误页。
	chunkSourceReasonHTMLPage = "html_page"
	// chunkSourceReasonReadFailure 连续读失败 / 中途 EOF / 超时（软失败累计达阈值）。
	chunkSourceReasonReadFailure = "read_failure"
	// chunkSourceReasonBreaker 候选速度熔断冷却中（构建源池时排除）。
	chunkSourceReasonBreaker = "breaker_cooldown"
)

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
	// rangeUnsupported 该源已被证实不支持 Range（200）；winner 源的既有连接仍可用于
	// 回退单流，但不能再承担 Range 分片。
	rangeUnsupported bool
}

// chunkSourcePool 多源分片的源选择器（run.mu 保护：与 lane 计数同锁）。
type chunkSourcePool struct {
	// sources 源列表（胜者源在 [0]；multi 模式其余按速度评分排序）。
	sources []*chunkSource
	// rr round-robin 游标。
	rr int
	// perSource 单源在飞上限（winnerOnly 时忽略）。
	perSource int
	// winnerOnly winner 模式：只使用胜者源，且不限制同一源的并发（保持现有行为）。
	winnerOnly bool
	// 说明：所有方法都以 “Locked” 结尾，调用方必须持有 run.mu。
}

// newChunkSourcePool 创建源选择器。
func newChunkSourcePool(sources []*chunkSource, perSource int, winnerOnly bool) *chunkSourcePool {
	if perSource < 1 {
		perSource = 1
	}
	return &chunkSourcePool{sources: sources, perSource: perSource, winnerOnly: winnerOnly}
}

// usableLocked 当前可用源数（未剔除；winnerOnly 模式下最多 1）。
func (p *chunkSourcePool) usableLocked() int {
	if p == nil {
		return 0
	}
	n := 0
	for _, s := range p.sources {
		if s.removed {
			continue
		}
		if p.winnerOnly && !s.isWinner {
			continue
		}
		n++
	}
	return n
}

// capacityLocked 当前真实 lane 容量：multi = 可用源数 × 单源上限；winnerOnly = 0
// （调用方对 winnerOnly 不应用容量收窄，保持现有「同一源内 K 路分片」行为）。
func (p *chunkSourcePool) capacityLocked() int {
	if p == nil || p.winnerOnly {
		return 0
	}
	return p.usableLocked() * p.perSource
}

// pickLocked round-robin 选一个可用且未达单源上限的源；没有则返回 nil。
// winnerOnly 模式只返回胜者源（且不检查 active 上限）。
func (p *chunkSourcePool) pickLocked() *chunkSource {
	if p == nil || len(p.sources) == 0 {
		return nil
	}
	n := len(p.sources)
	for i := 0; i < n; i++ {
		idx := (p.rr + i) % n
		s := p.sources[idx]
		if s.removed {
			continue
		}
		if p.winnerOnly {
			if !s.isWinner {
				continue
			}
			p.rr = (idx + 1) % n
			return s
		}
		if s.active >= p.perSource {
			continue
		}
		p.rr = (idx + 1) % n
		return s
	}
	return nil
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
			"rule", eff.Rule)
	}
	return out
}

// markSourceBadLocked 把源标记为不可用并累计一次窗口失败（run.mu 下调用）。
// 返回 true = 本次是首次剔除（调用方据此决定是否输出日志）。
func (run *chunkDownloadRun) markSourceBadLocked(src *chunkSource, reason string) bool {
	if src == nil || src.removed {
		return false
	}
	src.removed = true
	src.removeReason = reason
	if reason == chunkSourceReasonRangeUnsupported {
		src.rangeUnsupported = true
	}
	run.windowFailures++
	// 可用源全部剔除：置回退标记，由合并循环立即回退胜者单流（已发字节不回退）
	if run.pool != nil && run.pool.usableLocked() == 0 && !run.fallbackActive {
		run.needFallback = true
	}
	run.cond.Broadcast()
	return true
}

// markSourceBad 加锁版 markSourceBad + 日志（reason 枚举、候选、剩余可用源数）。
func (run *chunkDownloadRun) markSourceBad(src *chunkSource, reason string, cause error) {
	if src == nil {
		return
	}
	run.mu.Lock()
	first := run.markSourceBadLocked(src, reason)
	usable := 0
	if run.pool != nil {
		usable = run.pool.usableLocked()
	}
	run.mu.Unlock()
	if !first {
		return
	}
	args := run.labels.attrs(run.logSource, "rule", run.eff.Rule,
		"candidate", truncate(src.cand.url, 300), "reason", reason,
		"usable_sources", usable, "per_source", run.perSource,
		"mode", run.sourcesMode)
	if cause != nil {
		args = append(args, "err", cause)
	}
	run.s.log.Warn("多源分片剔除一个源（其余分片改由其它源续拉，绝不因单源坏而整体回退）", args...)
	run.broadcast()
}

// noteSourceDelivered 某源成功交付一片：清零连续软失败计数（run.mu 下调用）。
func (run *chunkDownloadRun) noteSourceDeliveredLocked(src *chunkSource) {
	if src != nil {
		src.failures = 0
	}
}

// failSourceSoft 记录一次软失败（读失败/超时/中途 EOF）：达到阈值即剔除该源。
// 返回 true = 已剔除。
func (run *chunkDownloadRun) failSourceSoft(src *chunkSource, cause error) bool {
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
		run.markSourceBad(src, chunkSourceReasonReadFailure, cause)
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
	if run.aborted || task.abandoned || task.state == chunkTaskDone {
		run.mu.Unlock()
		return
	}
	// 已经在该队列里就不重复入队（源剔除与重试路径可能重复调用）
	for _, t := range run.requeued {
		if t == task {
			run.mu.Unlock()
			return
		}
	}
	task.state = chunkTaskPending
	task.source = nil
	task.owned = false
	run.requeued = append(run.requeued, task)
	run.cond.Broadcast()
	run.mu.Unlock()
}

// taskGuard 取该片「胜者源同偏移」的 guard 字节（每个分片边界一次，成功后缓存）：
//   - 只在第一次需要时抓取；失败置 guardUnavailable 并 Warn（跳过对账，不阻断下载——
//     胜者源本身不支持 Range 时仍要能靠其它源完成）；
//   - guard 用胜者候选的连接配置（http-proxy/insecure/auth/超时）发一条 64KB Range 请求，
//     返回 206 + 合法 Content-Range + 完整字节才缓存。
func (run *chunkDownloadRun) taskGuard(task *chunkTask) []byte {
	task.guardOnce.Do(func() {
		n := task.length()
		if n > chunkGuardBytes {
			n = chunkGuardBytes
		}
		if n <= 0 {
			return
		}
		end := task.start + n - 1
		res, err := run.s.startUpstream(run.r.Context(), run.r, run.cand, run.eff,
			fmt.Sprintf("bytes=%d-%d", task.start, end), nil, nil)
		if err != nil {
			task.guardUnavailable = true
			run.warnGuardUnavailable(task, end, n, err)
			return
		}
		defer res.Close()
		if verr := validateChunkRange(res.status, res.header, task.start, end, run.total); verr != nil {
			task.guardUnavailable = true
			run.warnGuardUnavailable(task, end, n, verr)
			return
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
			need := n - int64(len(buf))
			if need > chunkReadBufSize {
				need = chunkReadBufSize
			}
			tmp := make([]byte, int(need))
			m, rerr := io.ReadFull(res.body, tmp)
			if m > 0 {
				buf = append(buf, tmp[:m]...)
			}
			if rerr != nil {
				break
			}
		}
		if int64(len(buf)) < n {
			task.guardUnavailable = true
			run.warnGuardUnavailable(task, end, n,
				fmt.Errorf("guard 字节不足（已收 %d/%d）", len(buf), n))
			return
		}
		task.guard = buf
	})
	return task.guard
}

// warnGuardUnavailable guard 不可用时只输出一次 Warn（每次下载一次）：胜者不支持 Range
// 时每个分片边界都会触发，逐片输出会把日志刷爆；但必须让运维知道「本流只做了
// Content-Range 校验、没有跨源内容对账」。
func (run *chunkDownloadRun) warnGuardUnavailable(task *chunkTask, end int64, n int64, cause error) {
	run.mu.Lock()
	first := !run.guardWarned
	run.guardWarned = true
	run.mu.Unlock()
	if !first {
		return
	}
	run.s.log.Warn("多源分片取不到胜者同偏移 guard，跳过跨源对账（只保留 Content-Range + 最终 sha256 校验）",
		run.labels.attrs(run.logSource, "rule", run.eff.Rule,
			"candidate", truncate(run.cand.url, 300),
			"shard", task.index, "range_start", task.start, "range_end", end,
			"guard_bytes", n, "guard", "unavailable", "err", cause)...)
}

// guardMatches 把某源读到的片首字节与胜者 guard 逐字节比较。
// guard 不可用 / 为空时返回 true（跳过对账，Warn 已在 taskGuard 里输出）。
func guardMatches(task *chunkTask, prefix []byte) bool {
	if task == nil || len(task.guard) == 0 || task.guardUnavailable {
		return true
	}
	n := len(task.guard)
	if len(prefix) < n {
		return false
	}
	return bytes.Equal(prefix[:n], task.guard)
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

// guardCache 说明：guard 缓存挂在 chunkTask 上（每片一个 sync.Once），不额外维护
// map——分片边界几十上百个，每片 64KB 的上界只在真正从非胜者源拉取时才分配。
