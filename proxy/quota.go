// quota.go —— 进程级「在飞分片账本」（P0-3，手工记录「最大并发下载中的分片数 ≤40，
// 支持 env 配置」）。
//
// 语义（照《A/B 计划》8.5，本轮只做 P0 必需部分）：
//   - 票粒 = 1 个在飞 lane（一条真正占着上游 socket 的读循环）；
//   - **竞速备源也占票**（否则账面 40、实际 80——这是设计红线）；
//   - 谁持有：spawn 前 acquire、lane 退出 defer release；run 本身不持有（避免 run 结束
//     但 goroutine 未退时泄漏）；
//   - 归还幂等：原子减并夹到 0，永不为负；
//   - 0 = 只记账不限制（回滚阶梯里的一级：`max-inflight: 0`）；
//   - A（客户端在等）/ B（预取）分级本轮只做**骨架**：B 受 bMax 约束，A 在额度耗尽且
//     确有 B 在飞时记一次 preemption 候选，但不阻塞合并游标（真正的「A 抢占 B」需要
//     B 侧让路信号，预取当前生产是关的，本轮不为此改动预取链路）。
//
// 可观测：snapshot() 返回 used/used_a/used_b/max/peak/preemptions/waiters，日志按行输出。

package proxy

import "sync/atomic"

// quotaKind 账本票的类型：A = 客户端正在等（docker pull 的 blob 流），B = 预取。
type quotaKind int

const (
	// quotaKindA 客户端可见路径（A 级目标）。
	quotaKindA quotaKind = iota
	// quotaKindB 预取路径（B 级目标；本轮只保留骨架，生产预取默认关闭）。
	quotaKindB
)

// 账本缺省值（与手工记录 / 方案 5.4 一致；env PROXY_CACHE_CHUNK_MAX_INFLIGHT 可覆盖）。
const (
	// defaultChunkMaxInflight 进程级在飞上限缺省值：40。
	defaultChunkMaxInflight = 40
	// defaultChunkBMax B 级（预取）可用上限缺省值：24（= 40 - A 保底 16）。
	defaultChunkBMax = 24
	// defaultChunkAFloor A 级保底额度缺省值：16（B 不得占用）。
	defaultChunkAFloor = 16
)

// quotaSnapshot 账本快照（日志/面板用）。
type quotaSnapshot struct {
	// used 当前总在飞票数。
	used int64
	// usedA / usedB 分别按类型统计的在飞票数。
	usedA, usedB int64
	// max 在飞上限（0 = 只记账不限制）。
	max int64
	// bMax B 级可用上限。
	bMax int64
	// aFloor A 级保底额度。
	aFloor int64
	// peak 历史峰值（进程内）。
	peak int64
	// preemptions A 遇到额度耗尽且确有 B 在飞时的「抢占候选」次数（骨架计数）。
	preemptions int64
}

// quotaLedger 进程级在飞账本。所有字段用原子操作，可在 -race 下安全并发。
type quotaLedger struct {
	max         atomic.Int64
	bMax        atomic.Int64
	aFloor      atomic.Int64
	used        atomic.Int64
	usedA       atomic.Int64
	usedB       atomic.Int64
	peak        atomic.Int64
	preemptions atomic.Int64
}

// newQuotaLedger 创建账本（max <= 0 = 只记账不限制）。
func newQuotaLedger(max int) *quotaLedger {
	l := &quotaLedger{}
	l.max.Store(int64(max))
	l.bMax.Store(defaultChunkBMax)
	l.aFloor.Store(defaultChunkAFloor)
	return l
}

// chunkQuota 进程级单例：全部 run / 竞速备源的票都记在这一本账上。
var chunkQuota = newQuotaLedger(defaultChunkMaxInflight)

// ConfigureChunkQuota 设置进程级在飞上限（启动时按生效配置调用一次）：
// 0 = 只记账不限制；负数按 0（不限制）处理（负值已由 config 校验拒绝，这里只做防御）。
func ConfigureChunkQuota(max int) {
	if max < 0 {
		max = 0
	}
	chunkQuota.max.Store(int64(max))
}

// ChunkQuotaSnapshot 返回账本快照（供日志/面板/外部观测）。
func ChunkQuotaSnapshot() quotaSnapshot { return chunkQuota.snapshot() }

// snapshot 账本快照（原子读，不保证跨字段强一致——观测用途足够）。
func (l *quotaLedger) snapshot() quotaSnapshot {
	return quotaSnapshot{
		used:        l.used.Load(),
		usedA:       l.usedA.Load(),
		usedB:       l.usedB.Load(),
		max:         l.max.Load(),
		bMax:        l.bMax.Load(),
		aFloor:      l.aFloor.Load(),
		peak:        l.peak.Load(),
		preemptions: l.preemptions.Load(),
	}
}

// chunkQuotaReset 仅单测用：清零在飞计数与历史峰值（不改变 max）。
// 进程级账本是单例，测试必须能拿到「干净基线」才能断言峰值（否则前一个用例的峰值会串味）。
func chunkQuotaReset() {
	chunkQuota.used.Store(0)
	chunkQuota.usedA.Store(0)
	chunkQuota.usedB.Store(0)
	chunkQuota.peak.Store(0)
	chunkQuota.preemptions.Store(0)
}

// hasRoom 是否还有一张空票（max <= 0 = 不限制，恒为 true）。
func (l *quotaLedger) hasRoom() bool {
	max := l.max.Load()
	if max <= 0 {
		return true
	}
	return l.used.Load() < max
}

// acquireQuota 申请一张票：
//   - max <= 0（不限制）：直接占用并返回 true（只记账）；
//   - A：used < max 即成功；额度耗尽且确有 B 在飞时记一次抢占候选（骨架，不阻塞调用方）；
//   - B：除总上限外还受 bMax 与 aFloor 约束（B 永远不能挤掉 A 的保底额度）。
//
// 返回 false 时调用方必须**不启动**该 lane（少开一路），绝不能阻塞合并游标。
func (l *quotaLedger) acquireQuota(kind quotaKind) bool {
	max := l.max.Load()
	if max <= 0 {
		l.used.Add(1)
		if kind == quotaKindB {
			l.usedB.Add(1)
		} else {
			l.usedA.Add(1)
		}
		l.notePeak()
		return true
	}
	if kind == quotaKindB {
		// B 只能用「非保底剩余」：used_b + 1 <= bMax，且 used + 1 <= max - aFloor。
		if l.usedB.Load()+1 > l.bMax.Load() {
			return false
		}
		if l.used.Load()+1 > max-l.aFloor.Load() {
			return false
		}
	} else if l.used.Load() >= max {
		// A 额度耗尽：若确有 B 在飞，记一次抢占候选（本轮只计数、不真的抢占，避免
		// 没有让路信号时死锁；预取关闭时 usedB 恒为 0，本分支不会触发）。
		if l.usedB.Load() > 0 {
			l.preemptions.Add(1)
		}
		return false
	}
	// CAS 循环保证 used 永不超过 max（并发 acquire 也不会超卖）。
	for {
		cur := l.used.Load()
		if cur+1 > max {
			return false
		}
		if l.used.CompareAndSwap(cur, cur+1) {
			break
		}
	}
	if kind == quotaKindB {
		l.usedB.Add(1)
	} else {
		l.usedA.Add(1)
	}
	l.notePeak()
	return true
}

// notePeak 更新峰值（CAS）。
func (l *quotaLedger) notePeak() {
	cur := l.used.Load()
	for {
		old := l.peak.Load()
		if cur <= old || l.peak.CompareAndSwap(old, cur) {
			return
		}
	}
}

// releaseQuota 归还一张票：幂等（夹到 0，永不为负）。
func (l *quotaLedger) releaseQuota(kind quotaKind) {
	for {
		cur := l.used.Load()
		if cur <= 0 {
			// 已经归零（重复归还）：不再减，绝不让计数变负。
			return
		}
		if l.used.CompareAndSwap(cur, cur-1) {
			break
		}
	}
	counter := &l.usedA
	if kind == quotaKindB {
		counter = &l.usedB
	}
	for {
		cur := counter.Load()
		if cur <= 0 {
			return
		}
		if counter.CompareAndSwap(cur, cur-1) {
			return
		}
	}
}
