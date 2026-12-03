// chunkmerge.go —— 真分片下载（P2-1）的「有序合并与背压」半边。
//
// 分片调度器（chunkfetch.go）把同一候选 URL 的剩余区间切成 K 段、并发拉取；本文件负责
// 把这些**乱序到达**的分片字节按绝对偏移严格有序地交给 stream.go 的 writeOut（写客户端
// + 累积缓冲 + 进度/采样）——无空洞、无重复、游标只前进。
//
// 设计要点：
//   - 每片一个 FIFO 缓冲，上限 chunkBufferLimit（1MB）：分片计划保证各片区间互不重叠、
//     正好铺满剩余区间，所以「持有游标所在偏移的片」读一块写一块即天然有序；乱序到达的
//     片只在自己的缓冲里等，绝不提前写出去（提前写 = 把后面的字节放到错误位置）。
//   - 背压：某片缓冲满 1MB 就暂停读该路上游（TCP 接收窗口随之收敛，上游自动放缓），
//     内存上界 = 分片路数 × 1MB（路数上限 8 → 8MB），与对象体积无关。合并循环每消费一块
//     就 Broadcast 唤醒等空间的读取协程。
//   - 等待与唤醒：生产者（lane）与消费者（merge）共用一个 sync.Cond；另有 200ms 的
//     周期 Broadcast 兜底（跑周期任务：进度日志、自适应结算，也防单 token 漏唤醒）。
//   - 头部阻塞：当前片的上游极慢时，游标停在该片，后面各片最多各存 1MB——这是「有序输出」
//     的固有代价（不是 bug）；收敛手段在分片计划（片大小）与自适应并发（不再盲加路）。
//   - 客户端断开即停：合并循环每次写后检查 clientGone，为真立即 abortAll 关闭全部分片
//     上游连接并返回 errClientDisconnected（复用既有「断开即停」语义，绝不再读上游填缓存）。
//
// 与 slowMerger（slowdownload.go）的关系：两者都做「有序合并 + 背压 + 断开即停」，但数据
// 模型不同——slowMerger 的各源区间**互相重叠**（都从同一偏移赛跑，需要剪枝与逐字节对账），
// 本文件的分片区间**互不重叠且铺满**（不需要剪枝，需要的是「片边界推进 + 片内失败续拉」）。
// 不复用 slowMerger 是为了不把「重叠对账」的复杂度带进分片路径，也不改动已上线稳定的
// 多源合并器。

package proxy

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"

	"proxy-cache/config"
)

// 真分片下载的内部常量（合并与背压侧）。
const (
	// chunkBufferLimit 单片 FIFO 缓冲上限（字节）：缓冲满即暂停读该路上游。内存上界 =
	// 分片路数 × 1MB，与对象体积无关（性能红线：绝不把整段内容读进内存）。
	chunkBufferLimit = 1 << 20
	// chunkReadBufSize 单次从上游读的块大小（64KB）：与 YunX 的读缓冲同量级，
	// 既不让单个缓冲块过大，也不至于产生海量小读。
	chunkReadBufSize = 64 << 10
	// chunkMergeTick 合并循环的周期节拍：跑周期任务（进度日志、自适应结算）并兜底唤醒。
	chunkMergeTick = 200 * time.Millisecond
	// chunkWatchdogTouch 背压暂停期间重置 read-timeout 看门狗的最小间隔：暂停是「我们主动
	// 不收」而不是「上游静默」，绝不能让看门狗把活着的连接砍掉（真断流会在下次 Read 暴露）。
	chunkWatchdogTouch = time.Second
)

// errChunkAborted 本流已被终止（客户端断开 / 分片失败 / Range 被忽略后放弃）。
var errChunkAborted = errors.New("分片下载已终止")

// errChunkAbandoned 该片已作废（回退单流后其余片全部作废，不允许再被合并游标选中）。
var errChunkAbandoned = errors.New("分片已作废")

// errChunkFallbackPending 「Range 被忽略，需要立即回退胜者单流」的内部信号：
// takeBlock 在等待过程中也必须能把这个信号交回合并循环（否则游标会一直等一个永远不会
// 有数据的片）。它不是失败——合并循环据此调用 activateFallback 后继续。
var errChunkFallbackPending = errors.New("需要回退胜者单流")

// chunkTaskState 一片分片的生命周期状态（run.mu 下读写）。
type chunkTaskState int

const (
	// chunkTaskPending 尚未分配给任何 lane（分片计划刚建 / 回退单流时追加的尾片）。
	chunkTaskPending chunkTaskState = iota
	// chunkTaskRunning 有 lane 正在（或曾经）拉取该片。
	chunkTaskRunning
	// chunkTaskDone 该片全部字节已读入缓冲（received == length，缓冲可能尚未被消费完）。
	chunkTaskDone
	// chunkTaskFailed 该片无法交付（重试耗尽 / 被终止 / 已作废），游标走到这里即失败。
	chunkTaskFailed
)

// chunkTask 一片分片：闭区间 [start,end]，与相邻片首尾相接、互不重叠。
type chunkTask struct {
	// index 分片序号（0 起；0 号片由胜者既有连接负责出数）。
	index int
	// start / end 该片的绝对偏移闭区间（含 end）。
	start int64
	end   int64
	// buf 已读入、尚未写给客户端的字节块（按偏移连续；首块偏移 = start+received-bufBytes）。
	buf [][]byte
	// bufBytes buf 内总字节数（背压判据）。
	bufBytes int
	// received 已从上游读入缓冲的字节数（相对 start）：任何重试/续拉都从这里继续，
	// 绝不回退、绝不重复（已发字节不回退的唯一保证）。
	received int64
	// state 生命周期状态。
	state chunkTaskState
	// err 终态错误（state=chunkTaskFailed 时有效）。
	err error
	// attempts 已失败的尝试次数（达 chunkMaxAttempts 即终态失败）。
	attempts int
	// usedWinner 是否已用胜者既有连接拉过该片（只有 0 号片会置 true，保证只接管一次）。
	usedWinner bool
	// res 当前活体上游连接（断开终止 / 回退单流据此关闭；pending 时为 nil）。
	res *probeResult
	// abandoned 已作废（回退单流后其余片全部作废，taskAt 跳过它们）。
	abandoned bool
	// fallbackTail 是否是「回退胜者单流」时追加的单流尾片：它拿到的 200 才是真正
	// 「上游彻底不支持 Range」的证据（普通分片的 200 只在回退前有意义）。
	fallbackTail bool
}

// length 该片的字节数（闭区间）。
func (t *chunkTask) length() int64 { return t.end - t.start + 1 }

// appendLocked 把一块字节追加进该片缓冲并推进 received（run.mu 下调用）。
// 追加量超出该片剩余长度属「上游多给了字节」（声明不可信），返回错误且不追加。
func (t *chunkTask) appendLocked(p []byte) error {
	if len(p) == 0 {
		return nil
	}
	if t.received+int64(len(p)) > t.length() {
		return fmt.Errorf("上游多给了字节：片 [%d-%d] 已收 %d 字节，本次又 %d 字节",
			t.start, t.end, t.received, len(p))
	}
	chunk := make([]byte, len(p))
	copy(chunk, p)
	t.buf = append(t.buf, chunk)
	t.bufBytes += len(chunk)
	t.received += int64(len(chunk))
	return nil
}

// chunkStream 一片分片当前尝试的上游数据通道快照。
//
// 必须在把 res 登记进 run（对 abortAll / 周期任务可见）之前从 probeResult 上一次性取出：
// probeResult.Close 会把 res.body 置 nil，登记之后再读 res.body 就构成数据竞争；快照之后
// 本结构只读自己的字段，与 Close 完全无竞争（与 slowdownload.go 的 slowSource.body 同一做法）。
type chunkStream struct {
	// res 上游探测结果（连接所有权；Close 幂等）。
	res *probeResult
	// body 快照后的活体响应体（nil = 无剩余数据）。
	body io.Reader
	// wd 快照后的 read-timeout 看门狗（背压暂停期间周期性重置）。
	wd *progressWatchdog
	// first 探测阶段已读到的首块（尚未写入客户端；胜者连接为空——其首块已由 writeFirst 写出）。
	first []byte
	// eof 探测阶段是否已到 EOF（first 之后无剩余数据）。
	eof bool
}

// chunkDownloadRun 一次真分片下载的运行态：分片计划 + 有序合并游标 + 自适应控制器。
type chunkDownloadRun struct {
	// ---- 构造后只读（无并发写） ----
	// s Server（日志/回源底层）。
	s *Server
	// r 客户端请求（建分片 Range 请求时复用请求头白名单 / token dance / 候选级超时）。
	r *http.Request
	// cand 胜出候选（分片全部打同一候选 URL —— 同一内容，天然无跨源内容不一致风险）。
	cand candidate
	// eff 本请求生效配置。
	eff config.Options
	// labels docker 日志统一标签（image/digest）。
	labels dockerLogInfo
	// logSource 日志 source 值（client / resume）。
	logSource string
	// target 请求目标（日志）。
	target string
	// planStart 分片计划的绝对起点（= 胜者起点 + 已写给客户端的字节数）。
	planStart int64
	// planEnd 分片计划的绝对终点（含）= 对象总长-1。
	planEnd int64
	// total 对象总长（Content-Range 总长校验用）。
	total int64
	// adaptive 自适应并发控制器（nil = 固定并发，不增不减）。
	adaptive *chunkAdaptive

	// ---- mu 保护的可变状态 ----
	// mu 保护 tasks / 游标 / lane 计数 / 窗口统计（lane 与合并循环并发）。
	mu sync.Mutex
	// cond 生产者/消费者共用条件变量（缓冲满等待 / 新数据唤醒 / 终止唤醒）。
	cond *sync.Cond
	// tasks 全部分片（按 index 升序；回退单流可能追加一条尾片）。
	tasks []*chunkTask
	// next 合并游标：下一个期望写给客户端的绝对偏移。
	next int64
	// assign 下一个待分配给 lane 的片下标。
	assign int
	// active 当前活跃 lane 数。
	active int
	// desired 期望 lane 数（固定并发 = 初始路数；自适应 = 控制器当前路数）。
	desired int
	// aborted 是否已终止（终止后 lane 一律收手、合并循环返回错误）。
	aborted bool
	// abortReason 终止原因（日志）。
	abortReason string
	// fatalErr 终态失败原因（lane 判定失败时置，合并循环优先返回它）。
	fatalErr error
	// winnerTask 0 号片（胜者既有连接负责的片）；无胜者连接时为 nil。
	winnerTask *chunkTask
	// winner 尚未被接管的胜者既有连接（接管后置 nil，绝不复用第二次）。
	winner *probeResult
	// rangeIgnored 某片收到 200（上游忽略 Range），需要放弃分片模式。
	rangeIgnored bool
	// rangeIgnoredBy 触发 rangeIgnored 的片下标（日志）。
	rangeIgnoredBy int
	// fallbackActive 已进入「回退胜者单流」模式（此后再忽略 Range 只能终止）。
	fallbackActive bool
	// windowStart / windowBytes / windowFailures 自适应窗口统计（每个窗口结算后清零）。
	windowStart    time.Time
	windowBytes    int64
	windowFailures int
	// clientGone 客户端断开判定（merge 启动时设置，只有合并循环 goroutine 读它）：
	// 让 takeBlock 在「等待上游数据」期间也能及时停止，而不是等数据到了才发现要写失败。
	clientGone func() bool
}

// newChunkDownloadRun 创建一次分片下载运行态：
//   - planStart/planEnd 为剩余区间（planEnd = total-1，含）；
//   - laneCount 初始路数、maxLanes 自适应上限（都已由配置解析钳制到 [2,8]）；
//   - adaptive=false 时固定 laneCount 路（不增不减），true 时由 chunkAdaptive 按窗口调整。
//
// 分片计划：把 [planStart, planEnd] 均分（末片吸收不整除的尾巴）。自适应开启时按 maxLanes
// 切片（让「加路」真的有活可干，没加的片由先完成的 lane 按顺序接着拉，绝不闲着）；自适应
// 关闭时按固定 laneCount 切片（不产生多余的 Range 请求）。
func newChunkDownloadRun(s *Server, r *http.Request, cand candidate, eff config.Options, labels dockerLogInfo,
	logSource, target string, winner *probeResult, planStart, planEnd, total int64, laneCount, maxLanes int, adaptiveOn bool) *chunkDownloadRun {
	// 分片数：自适应开启时按上限切（给「加路」留出可分配的片，否则加到上限也没有活可干）；
	// 自适应关闭时按固定路数切（不产生多余的 Range 请求）
	chunkCount := maxLanes
	if !adaptiveOn {
		chunkCount = laneCount
	}
	if chunkCount < 1 {
		chunkCount = 1
	}
	ranges := planChunkRanges(planStart, planEnd, chunkCount)
	tasks := make([]*chunkTask, 0, len(ranges))
	for i, rg := range ranges {
		tasks = append(tasks, &chunkTask{index: i, start: rg.start, end: rg.end, state: chunkTaskPending})
	}
	run := &chunkDownloadRun{
		s: s, r: r, cand: cand, eff: eff, labels: labels, logSource: logSource, target: target,
		planStart: planStart, planEnd: planEnd, total: total,
		tasks: tasks, next: planStart, desired: laneCount,
		windowStart: time.Now(), winner: winner,
	}
	run.cond = sync.NewCond(&run.mu)
	if len(tasks) > 0 && winner != nil {
		run.winnerTask = tasks[0]
	}
	if adaptiveOn {
		run.adaptive = newChunkAdaptive(laneCount, maxLanes, chunkAdaptiveWindow)
	}
	return run
}

// completedLocked 游标是否已越过计划终点（m.mu 下调用）：越过即本次分片下载完整交付，
// 未覆盖到 planEnd 绝不会判完成（这是「不写完不写缓存」的前置保证）。
func (run *chunkDownloadRun) completedLocked() bool {
	return run.next > run.planEnd
}

// completed 游标是否已越过计划终点（自行加锁版，供日志与外部判定）。
func (run *chunkDownloadRun) completed() bool {
	run.mu.Lock()
	defer run.mu.Unlock()
	return run.completedLocked()
}

// broadcast 唤醒所有等待方（数据到达 / 缓冲空间释放 / 状态变化 / 终止）。
func (run *chunkDownloadRun) broadcast() {
	run.mu.Lock()
	run.cond.Broadcast()
	run.mu.Unlock()
}

// taskAtLocked 返回覆盖指定绝对偏移的分片（跳过已作废的片；m.mu 下调用）。
//
// 分片区间互不重叠且铺满 [planStart, planEnd]，正常必然命中；回退单流后胜者片（或追加
// 的尾片）的 end 已延到 planEnd，因此游标全程都能命中它。
func (run *chunkDownloadRun) taskAtLocked(offset int64) *chunkTask {
	for _, t := range run.tasks {
		if t.abandoned {
			continue
		}
		if offset >= t.start && offset <= t.end {
			return t
		}
	}
	return nil
}

// takeBlock 取「游标处」的就绪块（等不到就阻塞在 cond 上，由周期节拍/写入方唤醒）。
//
// 返回 (块, 错误)：
//   - 块非空 = 应按序写给客户端（调用方写完再看游标是否已完成）；
//   - (nil, nil) = 游标已越过 planEnd（完成）；
//   - 错误 = 该片终态失败 / 本流被终止。
//
// 若游标所在的片尚未分配给任何 lane（自适应冻结后剩下的尾片），这里顺手补一路去拉——
// 不允许「计划里还有字节但没有任何 lane 负责」的空转。
func (run *chunkDownloadRun) takeBlock() ([]byte, error) {
	run.mu.Lock()
	defer run.mu.Unlock()
	for {
		if run.clientGone != nil && run.clientGone() {
			return nil, fmt.Errorf("%w: 分片等待期间检测到客户端已断开", errClientDisconnected)
		}
		if run.fatalErr != nil {
			return nil, run.fatalErr
		}
		if run.aborted {
			reason := run.abortReason
			if reason == "" {
				reason = "已终止"
			}
			return nil, fmt.Errorf("%w: %s", errChunkAborted, reason)
		}
		if run.completedLocked() {
			return nil, nil
		}
		// Range 被忽略且尚未回退：必须把信号交回合并循环（在等待循环内也检查，否则游标
		// 会一直等一个再也不会有数据的片）
		if run.rangeIgnored && !run.fallbackActive {
			return nil, errChunkFallbackPending
		}
		task := run.taskAtLocked(run.next)
		if task == nil {
			return nil, fmt.Errorf("分片计划未覆盖偏移 %d（内部错误：分片区间应铺满 [%d,%d]）",
				run.next, run.planStart, run.planEnd)
		}
		if task.bufBytes > 0 {
			head := task.buf[0]
			task.buf = task.buf[1:]
			task.bufBytes -= len(head)
			run.next += int64(len(head))
			run.windowBytes += int64(len(head))
			run.cond.Broadcast() // 释放缓冲空间：唤醒等空间的读取协程
			return head, nil
		}
		switch task.state {
		case chunkTaskFailed:
			return nil, fmt.Errorf("分片 [%d-%d] 无法交付（游标 %d）: %v", task.start, task.end, run.next, task.err)
		case chunkTaskDone:
			// 已读完且缓冲已空：游标本应已越过 end（防御分支，正常到不了这里）
			return nil, fmt.Errorf("分片 [%d-%d] 已读完但游标 %d 未越过终点（内部错误）",
				task.start, task.end, run.next)
		case chunkTaskPending:
			// 尚未分配给 lane：立即补一路（绝不让计划里的字节没人拉）
			run.ensureLanesLocked()
		}
		run.cond.Wait()
	}
}

// ensureLanes 在对齐期望路数上补齐 lane（自适应加路 / 尾片补拉）。
func (run *chunkDownloadRun) ensureLanes() {
	run.mu.Lock()
	run.ensureLanesLocked()
	run.mu.Unlock()
}

// ensureLanesLocked 按 desired 补齐 lane（run.mu 下调用；spawn 出的协程会先等锁）。
//
// lane 数量上限 = min(desired, 剩余未分配的片数)；已无未分配片时不补。补齐动作只增加
// 并发，绝不重复分配同一片（assign 单调递增）。
func (run *chunkDownloadRun) ensureLanesLocked() {
	if run.aborted || run.completedLocked() {
		return
	}
	for run.active < run.desired && run.assign < len(run.tasks) {
		run.spawnLaneLocked()
	}
}

// spawnLaneLocked 分配下一片并启动一个 lane 协程（run.mu 下调用）。
func (run *chunkDownloadRun) spawnLaneLocked() {
	idx := run.assign
	run.assign++
	if idx >= len(run.tasks) {
		return
	}
	task := run.tasks[idx]
	task.state = chunkTaskRunning
	// 0 号片的首次尝试接管胜者既有连接（性能红线：第 0 段立刻出数，绝不等 K 路都连上）
	useWinner := idx == 0 && run.winner != nil
	run.active++
	run.s.log.Debug("真分片下载 lane 已启动",
		run.labels.attrs(dockerLogSourceClient, "rule", run.eff.Rule,
			"candidate", truncate(run.cand.url, 300), "index", idx,
			"range_start", task.start, "range_end", task.end,
			"concurrency", run.desired, "active", run.active)...)
	go func() {
		run.lane(task, useWinner)
		run.laneExit()
	}()
}

// laneExit lane 收尾：活跃数减一后按需补路（别的 lane 可能已经退出，尾片需要有人拉）。
func (run *chunkDownloadRun) laneExit() {
	run.mu.Lock()
	run.active--
	run.ensureLanesLocked()
	run.mu.Unlock()
	run.broadcast()
}

// liveLanes 当前活跃 lane 数（进度日志用）。
func (run *chunkDownloadRun) liveLanes() int {
	run.mu.Lock()
	defer run.mu.Unlock()
	return run.active
}

// merge 有序合并主循环（见文件头注释）。返回值：
//   - nil = [planStart, planEnd] 全部字节已按序交给 write（完整交付，调用方可写缓存）；
//   - 错误 = 客户端断开（errClientDisconnected 包装）/ 分片重试耗尽 / Range 被忽略且无法
//     回退；调用方按「commit 后失败」既有语义终止（已发字节不回退，半截保留由调用方负责）。
//
// write 为 stream.go 的 writeOut（写客户端 + 累积缓冲 + 采样）；clientGone 为客户端断开
// 判定（writeOut 内已置位）；progress 为进度日志回调（与单源读循环同一节拍）。
func (run *chunkDownloadRun) merge(write func([]byte), clientGone func() bool, progress func(now time.Time, live int)) error {
	// 客户端断开判定：合并循环（含 takeBlock 的等待）与写失败判定共用同一个来源
	run.clientGone = clientGone
	// 启动初始 lane 集合（lane 0 用胜者既有连接）
	run.ensureLanes()
	ticker := time.NewTicker(chunkMergeTick)
	defer ticker.Stop()
	stopTicker := make(chan struct{})
	defer close(stopTicker)
	go func() {
		// 周期广播：跑周期任务（自适应/进度）并兜底 cond 漏唤醒
		for {
			select {
			case <-ticker.C:
				run.broadcast()
			case <-stopTicker:
				return
			}
		}
	}()

	for {
		if clientGone() {
			run.abortAll("客户端已断开，终止全部分片请求")
			return fmt.Errorf("%w: 分片下载期间客户端断开", errClientDisconnected)
		}
		// 上游忽略 Range（某片回 200）：立即放弃分片模式，按「胜者单流」把剩余字节续完
		if run.rangeIgnoredPending() {
			run.activateFallback()
		}
		block, err := run.takeBlock()
		if errors.Is(err, errChunkFallbackPending) {
			// 上游忽略 Range：立即放弃分片模式，按「胜者单流」把剩余字节续完
			run.activateFallback()
			continue
		}
		if err != nil {
			if errors.Is(err, errChunkAborted) || errors.Is(err, errClientDisconnected) {
				return err
			}
			run.abortAll("分片下载失败：" + err.Error())
			return err
		}
		if block != nil {
			write(block)
			// 数据持续到达时也要按时结算自适应窗口（懒结算会让「加路增益」测不到），
			// 进度日志与单源读循环同节拍（回调内部按 progress-interval 自行节流）
			if run.adaptive != nil {
				run.settleWindow(time.Now(), true)
			}
			progress(time.Now(), run.liveLanes())
			continue
		}
		if run.completed() {
			run.closeAll("completed")
			return nil
		}
		now := time.Now()
		run.periodic(now)
		progress(now, run.liveLanes())
	}
}

// periodic 周期任务（合并循环每次无数据可写时调用一次，约 200ms 一次）：
//   - 自适应窗口结算（满 chunkAdaptiveWindow 结算一次：加路/减路/冻结）；
//   - 补齐 lane（自适应加路后立即拉起来）。
func (run *chunkDownloadRun) periodic(now time.Time) {
	if run.adaptive != nil {
		run.settleWindow(now, true)
	}
	run.ensureLanes()
}

// settleWindow 自适应窗口结算（每轮合并循环都会调用：数据持续到达、takeBlock 一直能取到
// 块时，也必须按时结算窗口，否则「加路增益」永远测不到）。logIt=false 时只更新状态不输出
// 日志（由调用方按节拍输出，避免每块都打一条）。
func (run *chunkDownloadRun) settleWindow(now time.Time, logIt bool) {
	run.mu.Lock()
	elapsed := now.Sub(run.windowStart)
	if elapsed < run.adaptive.window {
		run.mu.Unlock()
		return
	}
	bytes := run.windowBytes
	failures := run.windowFailures
	run.windowBytes = 0
	run.windowFailures = 0
	run.windowStart = now
	before := run.adaptive.lanes
	dec := run.adaptive.observe(bytes, elapsed, failures)
	run.desired = run.adaptive.lanes
	after := run.desired
	run.mu.Unlock()
	if !logIt {
		return
	}
	// 决策日志统一在这里输出（含窗口字节、窗口速率、增益、失败数与路数变化），便于运维
	// 回答「为什么只有 2 路 / 为什么停了」。
	run.s.log.Info("真分片下载自适应并发决策",
		run.labels.attrs(run.logSource, "rule", run.eff.Rule,
			"candidate", truncate(run.cand.url, 300),
			"reason", dec.reason,
			"lanes", after, "concurrency", before,
			"max_concurrency", run.adaptive.maxLanes,
			"window_bytes", bytes,
			"window_speed", humanBytesPerSec(bytes, elapsed),
			"gain", fmt.Sprintf("%.3f", dec.gain),
			"failures", failures,
			"bytes", run.cursorProbe())...)
}

// cursorProbe 当前已按序写出的字节数（日志字段；加锁读取游标）。
func (run *chunkDownloadRun) cursorProbe() int64 {
	run.mu.Lock()
	defer run.mu.Unlock()
	return run.next - run.planStart
}

// rangeIgnoredPending 是否有待处理的「Range 被忽略」标记（已回退时不再重复处理）。
func (run *chunkDownloadRun) rangeIgnoredPending() bool {
	run.mu.Lock()
	defer run.mu.Unlock()
	return run.rangeIgnored && !run.fallbackActive
}

// abortAll 终止本流并关闭全部分片上游连接（客户端断开 / 失败 / 放弃时调用一次）：
// 置终止标记（合并循环与 lane 一律收手）、逐片关闭已建立连接、清空待发缓冲——
// 终止后绝不再读上游（与 slowMerger.abortAll 同一语义）。幂等。
func (run *chunkDownloadRun) abortAll(reason string) {
	run.mu.Lock()
	run.aborted = true
	if run.abortReason == "" {
		run.abortReason = reason
	}
	var closes []*probeResult
	for _, t := range run.tasks {
		if t.res != nil {
			closes = append(closes, t.res)
			t.res = nil
		}
		if t.state == chunkTaskPending || t.state == chunkTaskRunning {
			t.state = chunkTaskFailed
			if t.err == nil {
				t.err = errChunkAborted
			}
		}
	}
	run.cond.Broadcast()
	run.mu.Unlock()
	for _, res := range closes {
		res.Close() // 幂等：关闭上游连接、停看门狗、取消超时预算链
	}
	if len(closes) > 0 {
		run.s.log.Debug("真分片下载已终止，全部分片连接已关闭",
			run.labels.attrs(run.logSource, "rule", run.eff.Rule,
				"reason", reason, "sources", len(closes), "bytes", run.cursorProbe())...)
	}
}

// closeAll 成功收尾：关闭仍活着的分片连接（完成时其余片要么已读完自己关闭，要么被作废）。
func (run *chunkDownloadRun) closeAll(reason string) {
	run.mu.Lock()
	var closes []*probeResult
	for _, t := range run.tasks {
		if t.res != nil {
			closes = append(closes, t.res)
			t.res = nil
		}
	}
	run.mu.Unlock()
	for _, res := range closes {
		res.Close()
	}
	if len(closes) > 0 {
		run.s.log.Debug("真分片下载收尾，剩余分片连接已关闭",
			run.labels.attrs(run.logSource, "rule", run.eff.Rule,
				"reason", reason, "sources", len(closes), "bytes", run.cursorProbe())...)
	}
}

// fail 置终态失败并终止本流（lane 判定该片无法交付时调用）。
func (run *chunkDownloadRun) fail(err error) {
	run.mu.Lock()
	if run.fatalErr == nil {
		run.fatalErr = err
	}
	run.mu.Unlock()
	run.abortAll(err.Error())
}
