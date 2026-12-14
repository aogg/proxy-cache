// netrecv.go —— 进程级「上游接收字节 / 有效交付字节」计量（P0-1）。
//
// 手工记录「注意事项 1」：竞速重复流量必须计入速度限制——一个分片两个来源各下载
// 500KiB、最后只有一个胜出时，有效数据只有 500KiB，但网络实际消耗了 1000KiB。
// 因此限速（若将来接入）只准读 netRecv，绝不能在「写给客户端」侧限速（那会把缓存命中
// 也一起限慢）。
//
// 计量口径（唯一允许的口径，见方案 2.4）：
//   - netRecv = 从上游 socket 读入的全部字节：分片 lane 的每个 Read、guard 前缀、
//     竞速两路的判定前缀（含落败路）、跨源 guard 的 64KB、源池预探测的 64KB；
//   - netEff  = 按序写进客户端流（或写进缓存 tmp）的字节——本包在 chunkmerge 的
//     noteWritten 里累加；
//   - 冗余     = netRecv - netEff（允许短暂为负，展示取 max(0, …)）。
//
// 与 chunkDownloadRun.windowRecv 的关系：窗口计数器是「单个 run 的自适应口径」
// （只统计数据通路读取，不含探测/guard 这类固定开销），本文件是**进程级**总量，
// 用于日志/面板与将来的全局限速。两者都只在真正读 socket 的调用点累加，绝不重复。
//
// 本文件也是**进程级**：并发下载会互相累加，因此完成日志的本层指标必须读
// chunkDownloadRun.netRecvTotal/netEffTotal（见 chunkmerge.go 的 logCompletion），
// 本文件的计数只作 proc_net_* 输出，绝不能当「本条下载」的接收/交付/冗余。

package proxy

import "sync/atomic"

// 进程级计数器（原子；读 socket 的调用点每读一块累加一次，开销可忽略）。
var (
	chunkNetRecvTotal atomic.Int64
	chunkNetEffTotal  atomic.Int64
)

// chunkNetRecvAdd 累加一次「从上游 socket 读入」的字节数（竞速落败路、guard、预探测都算）。
func chunkNetRecvAdd(n int64) {
	if n > 0 {
		chunkNetRecvTotal.Add(n)
	}
}

// chunkNetEffAdd 累加一次「按序交付」的字节数（写客户端 / 写缓存 tmp 的有效数据）。
func chunkNetEffAdd(n int64) {
	if n > 0 {
		chunkNetEffTotal.Add(n)
	}
}

// ChunkNetStats 返回进程级净接收/有效交付字节（面板与日志用；供 main/外部观测）。
func ChunkNetStats() (recv, eff int64) {
	return chunkNetRecvTotal.Load(), chunkNetEffTotal.Load()
}

// chunkNetRedundant 返回冗余字节（允许为负：有效交付可能暂时领先接收窗口；展示取 max(0,…)）。
func chunkNetRedundant() int64 {
	return chunkNetRecvTotal.Load() - chunkNetEffTotal.Load()
}

// chunkNetRedundantClamped 返回进程级非负的冗余字节（展示口径）。
func chunkNetRedundantClamped() int64 {
	return netRedundantClamped(chunkNetRecvTotal.Load(), chunkNetEffTotal.Load())
}

// netRedundantClamped 按任意「接收 / 交付」字节算非负冗余（展示口径）：允许短暂为负
// （缓存前缀回放等会让交付暂时领先接收），展示一律取 max(0, recv-eff)。进程级与本层
// （chunkDownloadRun.netRecvTotal/netEffTotal）共用同一口径，避免两套算法漂移。
func netRedundantClamped(recv, eff int64) int64 {
	if r := recv - eff; r > 0 {
		return r
	}
	return 0
}

// chunkNetReset 清零进程级计数器（仅单测用：避免用例间互相污染）。
func chunkNetReset() {
	chunkNetRecvTotal.Store(0)
	chunkNetEffTotal.Store(0)
}
