// Package config 负责 proxy-cache 配置文件的加载、解析、默认值补全与校验，
// 并提供把「全局默认配置 + 命中的域名规则覆盖项」合并为单次请求最终生效配置（Options）的能力。
package config

import (
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"gopkg.in/yaml.v3"
)

// success-check 的两个合法取值。
const (
	// SuccessCheckStatus 仅要求 HTTP 200 即算回源成功。
	SuccessCheckStatus = "status"
	// SuccessCheckContent 要求 HTTP 200 且 body 非空才算回源成功（默认）。
	SuccessCheckContent = "content"
)

// domain-rules 规则 type 字段的合法取值（请求类型过滤；留空 = 不过滤请求类型）。
const (
	// RuleTypeDocker 仅承接路径目标请求（fullURL=false，如 docker registry 的 /v2/xxx/manifests/latest）。
	RuleTypeDocker = "docker"
	// RuleTypeWeb 仅承接完整 URL 请求（fullURL=true，如 /https://raw.githubusercontent.com/...）。
	RuleTypeWeb = "web"
)

// DefaultCacheTTL 全局 cache.ttl 未配置时的默认缓存时长。
const DefaultCacheTTL = 30 * time.Minute

// DefaultProgressLogInterval 全局 log.progress-interval 未配置时的默认流式透传进度日志间隔。
const DefaultProgressLogInterval = 10 * time.Second

// DefaultProgressSummaryInterval 全局 log.progress-summary-interval 未配置时的默认活跃
// 下载周期进度汇总间隔：每 10 秒把当时全部活跃下载（客户端流式回源 / 搭车订阅 /
// 半截续传 / 后台预取）的进度集中输出一次；无活跃下载时整轮静默。1.6.0 起 text 模式的
// 周期汇总与面板模式（LOG_TYPE=line|json）的「汇总」块共用本间隔（汇总块已与面板循环
// 解耦：面板循环只负责进行中块 / 收尾块 / 游标行，节奏仍由 panel-interval 控制）。
// 可用环境变量 PROXY_CACHE_PROGRESS_SUMMARY_INTERVAL 覆盖（env > yaml，见
// EnvProgressSummaryInterval）。
const DefaultProgressSummaryInterval = 10 * time.Second

// DefaultLogPanelInterval log.panel-interval 未配置时的面板输出间隔：LOG_TYPE=line/json
// 下每 10s 输出一轮「每个活跃下载一块 + 本周期结束的收尾块」（汇总块另走
// progress-summary-interval 的独立节拍）。1.6.0 起默认从 30s 收紧到 10s：与单流
// progress-interval（10s）同拍，面板轮只在指纹有变化时打印（无变化整轮静默），收尾块
// 的最坏输出延迟也随间隔缩短到 10s 内；嫌吵可用 env / yaml 调大。可用环境变量
// PROXY_CACHE_LOG_PANEL_INTERVAL 覆盖（env > yaml，见 EnvLogPanelInterval）。
const DefaultLogPanelInterval = 10 * time.Second

// 日志输出模式（log.type / 环境变量 LOG_TYPE）。
const (
	// LogTypeText 逐条结构化文本（默认，与旧版逐字节一致）。
	LogTypeText = "text"
	// LogTypeLine 多行下载面板（每个活跃 docker 下载一块 + 末尾总总结）。
	LogTypeLine = "line"
	// LogTypeJSON 与 line 相同的数据，改为每块一行 JSON（JSONL）。
	LogTypeJSON = "json"
)

// DefaultDockerPrefetchConcurrency docker 层预取并发数未配置时的缺省值：
// docker daemon 默认 max-concurrent-downloads=3，预取并发略高于它即可在客户端逐层
// 请求前把 layer 备好，同时不与客户端请求争抢过多上游带宽。
const DefaultDockerPrefetchConcurrency = 4

// DefaultDockerResumeClientGoneGrace docker-resume-client-gone-grace 未配置时的缺省值：
// blob 半截续传「客户端断开宽限终止」的宽限时长（实现见 proxy 包 partial_resume.go）。
// 取 2s 的量级依据：覆盖「docker 客户端闪断重连 / 同 blob 并发层请求稍后到达」的搭车
// 上车窗口，又不至于断开后长时间占用上游带宽（现场 261MB blob 断开后按旧语义「继续
// 读完填缓存」又拉了 3m44s 才写完）。显式 <=0 = 关闭宽限终止（完全恢复旧语义）。
const DefaultDockerResumeClientGoneGrace = 2 * time.Second

// 慢速升级多源并发续传（slow-download escalation）的缺省值。
// 作用范围分两条通道，**共用同一组参数**：
//   - docker 通道：仅 type=docker 规则的 GET 路径目标（单层 blob）流式回源生效；
//   - 完整 URL 通道（SlowDownloadURLTargets）：完整 URL 大文件（非 docker 规则）同样读取
//     SlowDownloadSpeed / Window / MinRemaining / MaxBehind 与 BlobConcurrencyInterval——
//     因此 slow-download-speed <= 0 会**连带关闭**完整 URL 通道的判速补源。
//
// 两条通道共用同一套合并器、加源与剪枝逻辑（没有第二套实现）。
const (
	// DefaultSlowDownloadSpeed 判慢阈值缺省值：1MB/s。生效窗口平均送出速率低于它判
	// 「过慢」；显式 <=0（或 0）= 关闭整个特性。
	DefaultSlowDownloadSpeed = 1 << 20
	// DefaultSlowDownloadWindow 判速滑动窗口时长缺省值：10s（Validate 钳制最小 1s）。
	DefaultSlowDownloadWindow = 10 * time.Second
	// DefaultSlowDownloadMinRemaining 触发所需最小剩余字节数缺省值：64MB
	//（已知总长不可知则永不触发；0 = 允许剩余 0 字节时也触发，负数 Validate 拒绝）。
	DefaultSlowDownloadMinRemaining = 64 << 20
	// DefaultSlowDownloadMaxBehind 多源合并的剪枝阈值缺省值：8MB（某源落后领先源超过
	// 该字节数即被剪枝关闭，收敛多源并发带来的带宽放大）。
	DefaultSlowDownloadMaxBehind = 8 << 20
	// DefaultBlobConcurrencyInterval 时间驱动的单层 blob 多源并发补充间隔缺省值：5m。
	// 单层 blob 下载（客户端主路径与半截续传执行方）每满该间隔且该层尚未完成，就向
	// 尚未加入合并的候选源并发发起 Range 续传（只做加法、不切源、客户端无感）。这是
	// 「上游 200 无 Content-Length 导致判速升级被静默跳过」场景的兜底（现场 1.32GiB
	// 单层 53KB/s 只下一路 19 分钟才下 57.6MiB）。显式 0 = 关闭时间驱动补充。
	DefaultBlobConcurrencyInterval = 5 * time.Minute
)

// 候选探测提速（作用于 url-redirect 候选管线：流式 GET 与 HEAD 共用）的缺省值。
const (
	// DefaultURLRedirectProbeTimeout 单次候选尝试的探测预算缺省值：5s。
	// docker 客户端等响应头约 30s 就超时断开，探测预算默认压到 5s 量级，
	// 配合 hedge 放行间隔可把「选定候选」耗时控制在 10s 量级内。
	// 显式配置 0 = 不限制（区分「未配置走缺省」与「显式关闭预算」）。
	DefaultURLRedirectProbeTimeout = 5 * time.Second
	// DefaultBlobURLRedirectProbeTimeout docker blob 目标（/v2/<name>/blobs/<digest>）的
	// 探测预算缺省值：30s。为什么不沿用 5s：大 layer（现场是 302MB 的单层）经镜像站
	// 回源时，上游「响应头可用」经常 5s 内到不了——现场日志里一轮候选全部因此在
	// probe-timeout 5s 处被判硬失败，最后「全部 url-redirect 候选失败」收 502，而镜像站
	// 本身是好的。blob 是 digest 寻址的不可变大对象，重试代价极高（一次重试就是几百 MB），
	// 值得比 manifest 之类的小响应多等：这里按目标类型给更大缺省，manifest / 其它路径目标
	// 仍用 5s 快速失败节奏。
	// 生效优先级不变：候选级 probe-timeout > 规则 url-redirect-probe-timeout > 全局
	// url-redirect-probe-timeout > 本 blob 缺省；任一层显式配置（含显式 0 = 不限制）都优先。
	// 探测预算的计时口径（proxy 包 probe.go）：**最终响应头到达（含 token dance 的第二次
	// 响应）即算探测成功**，不把「首块 body 到达」算进预算——现场 1ms.run 已回 206（dance
	// 花 2.9s），仍在 probe-timeout 5s 处被判硬失败丢弃。响应头到手即停表，后续首块/body
	// 读取由 read-timeout（无新增数据）与 http-timeout（整次尝试）兜底。
	// 命中候选仍立即 commit（commit 时刻 = 首个通过判据的候选，与预算大小无关）；扫描总预算
	// 对 blob 也同步放大（proxy 包 candidateScanBudgetFor：60s 起，动态覆盖「候选数×hedge +
	// 探测预算」的单轮最坏），否则 20s 总预算会在 30s 探测预算用完之前先掐死扫描。
	DefaultBlobURLRedirectProbeTimeout = 30 * time.Second
	// DefaultURLRedirectHedgeDelay 候选阶梯竞速的放行间隔缺省值：2s。
	// 显式配置 0 = 纯串行（禁用竞速：上一候选出结果后才放行下一个）。
	DefaultURLRedirectHedgeDelay = 2 * time.Second
)

// 候选「实测速度记忆 + 连续失败熔断」（作用于 url-redirect 候选放行顺序）的缺省值。
// 背景：竞速只保证「谁先回话」，不保证「谁下得快」——同一资产在不同镜像站之间实测吞吐
// 差 14 倍（929KB/s 对 65KB/s），而 round-robin 会把约 1/N 的请求派给最慢的那个。
const (
	// DefaultURLRedirectSpeedAware 候选速度感知开关缺省值：true（开启）。
	// 显式 false = 完全恢复旧行为（纯 round-robin 顺序、不记录样本、不熔断）。
	DefaultURLRedirectSpeedAware = true
	// DefaultURLRedirectSpeedTTL 速度评分的有效期缺省值：10m。
	// 镜像站速率随时间漂移（限流、晚高峰），过老的样本不该继续决定选源；10 分钟与
	// 「一次 docker pull / 一次大文件下载」的时长量级对齐：够覆盖连续多次请求，又不至于
	// 让一次突发慢速永久拉黑一个本来很快的源。<=0 = 关闭速度记忆（评分不可用）。
	DefaultURLRedirectSpeedTTL = 10 * time.Minute
	// DefaultURLRedirectSpeedMinSamples 参与评分所需的最小样本数缺省值：3。
	// 单个样本受 TCP 慢启动与网络抖动影响很大，样本不足时按「无评分」处理（保持
	// round-robin 冷启动顺序，不猜也不惩罚）。
	DefaultURLRedirectSpeedMinSamples = 3
	// DefaultURLRedirectBreakerFailures 熔断阈值的连续失败次数缺省值：3。
	// 达到即进入冷却期（排到最后但仍可尝试——路径目标没有直连回退，不能直接删候选）。
	// <=0 = 关闭熔断。
	DefaultURLRedirectBreakerFailures = 3
	// DefaultURLRedirectBreakerCooldown 熔断冷却时长缺省值：10m。
	// 冷却期内该候选排在最后；冷却结束自动解除并清零连续失败计数（重新给一轮机会）。
	// <=0 = 关闭熔断。
	DefaultURLRedirectBreakerCooldown = 10 * time.Minute
)

// 完整 URL 目标（GitHub release 资产等大文件）多源加速的缺省值。
// 把原本只对 type=docker 路径目标生效的「慢速升级 + 时间驱动补充」扩展到大体积完整
// URL 目标；但完整 URL 目标的内容不像 blob 那样按 digest 寻址，拼接风险更高，因此额外
// 要求「尺寸门槛 + 上游声明支持 Range」两道安全条件。
const (
	// DefaultSlowDownloadURLTargets 完整 URL 目标多源加速开关缺省值：true（开启）。
	// 显式 false = 完全恢复旧行为（完整 URL 目标仍旧整包缓冲回放、绝不补源）。
	DefaultSlowDownloadURLTargets = true
	// DefaultSlowDownloadURLMinSize 启用多源加速的最小对象体积缺省值：32MB。
	// 小于该体积的文件即使慢也没必要多源拼接：多开一路源要付一次 TLS 建连（现场实测
	// 约 3.5s）与一次 Range 探测，小文件的收益为负。显式 0 = 不设体积门槛。
	DefaultSlowDownloadURLMinSize = 32 << 20
)

// 真分片下载（同一候选 URL 内 Range 分片并发，实现见 proxy 包 chunkfetch.go /
// chunkmerge.go）的缺省值。
//
// 与「多源加速」的区别：多源是「多个候选源从同一偏移赛跑、谁快用谁」（带宽被平分，
// 只增加容错不增加吞吐）；真分片是「同一候选 URL 内把剩余区间切成 K 段、K 条连接
// 各拉一段、按偏移严格有序合并输出」——上游按连接限速时，聚合带宽可以叠加。
const (
	// DefaultChunkedDownloadEnabled 真分片下载开关缺省值：true（默认开启；显式 false 关闭）。
	// 为什么默认开：只有「上游按单连接限速」的环境里才有数倍收益；代价是放大上游请求数
	// 与带宽（K 条连接同时拉同一对象），但启用门槛严格（GET + 无客户端 Range + 总长已知
	// 且 ≥ min-size + 上游声明支持 Range + 已有胜出候选），且自适应在连续两个窗口增益
	// <10% 后即冻结加路，不满足门槛时静默退回旧行为，所以默认开启、需要时显式关闭。
	DefaultChunkedDownloadEnabled = true
	// DefaultChunkedDownloadConcurrency 初始分片并发路数缺省值：4。
	// 依据：本机实测 4 路 1.48 倍、8 路 1.56 倍（边际收益 5%），16 路开始出现 TLS
	// 建连失败（3/16）。Validate 限定取值范围 [2, 40]（真实上限还会被
	// 「可用源数 × 单源在飞上限」收窄）。
	DefaultChunkedDownloadConcurrency = 4
	// DefaultChunkedDownloadMaxConcurrency 自适应并发上限缺省值：16。
	// 这只是配置层面的天花板：多源分片模式下真实上限 = min(本值, 可用源数 ×
	// 单源在飞上限)，默认单源在飞只有 1，因此默认配置绝不会把多路压在同一源上
	//（本机实测单源多路会互相拖慢：daocloud 8 路仅约 86KB/s）。
	DefaultChunkedDownloadMaxConcurrency = 16
	// DefaultChunkedDownloadMinSize 启用分片下载的最小对象体积缺省值：64MB。
	// 分片要额外付 K-1 次 TLS 建连（现场实测约 3.5s/次）与 K-1 次 Range 请求；
	// 小文件切片的收益为负（YunX 也是小于 5MB 不分片，这里按大文件场景取 64MB）。
	DefaultChunkedDownloadMinSize = 64 << 20
	// DefaultChunkedDownloadAdaptive 自适应并发缺省值：true（开启）。
	// 按 2s 滑动窗口比较「加一路后的聚合吞吐增益」与失败率：连续两个窗口增益低于 10%
	// 就不再加路，出现失败/TLS 错误回退一路（下限 2、上限 max-concurrency）。
	DefaultChunkedDownloadAdaptive = true
	// DefaultChunkedDownloadSources 分片来源模式缺省值：multi（多源分片——不同分片可以
	// 来自不同候选镜像源，源池由预探测按实测吞吐收敛）。winner = 旧行为（全部分片打同一
	// 个胜出候选 URL），显式写 winner 仍可回退。
	// 依据 2026-12-11 实测（真实 277MB docker layer、11 个候选源）：3 个可用源 + 4MB 分片
	// 稳定 439~449KB/s；11 个源一起上则吞吐忽高忽低（1.37MB/s 与 105KB/s）。多源分片的
	// 价值在「稳定」——聚合带宽来自多个可用源并行，不押注某一个镜像站。
	DefaultChunkedDownloadSources = ChunkedDownloadSourcesMulti
	// ChunkedDownloadSourcesWinner / ChunkedDownloadSourcesMulti 分片来源模式的两个合法值。
	ChunkedDownloadSourcesWinner = "winner"
	ChunkedDownloadSourcesMulti  = "multi"
	// DefaultChunkedDownloadMaxSources 多源分片源池收敛后的源数上限缺省值：3。
	// 预探测结束后按实测吞吐（probeBps）从高到低只保留前 N 个非胜者源（胜者源始终保留、
	// 不占这 N 个名额），并把吞吐低于「最快源 50%」的源直接剔除。依据同一组实测：
	// 11 个候选源里只有 3 个真正可用，混入慢源会被有序输出的头阻塞放大。
	DefaultChunkedDownloadMaxSources = 3
	// ChunkedDownloadMaxSourcesMin / ChunkedDownloadMaxSourcesMax 源数上限的取值范围 [1, 8]。
	ChunkedDownloadMaxSourcesMin = 1
	ChunkedDownloadMaxSourcesMax = 8
	// ChunkedShardMinSize 分片大小的硬下限：3MB（小于它不分片——多付一次 Range 请求与
	// 建连成本，收益为负；手工记录明确要求「分片大小最少 3m」）。
	ChunkedShardMinSize = 3 << 20
	// ChunkedShardMaxSize 分片大小的硬上限：100MB（手工记录明确要求「可加大到 100m」）。
	ChunkedShardMaxSize = 100 << 20
	// DefaultChunkedDownloadShardSize 常规分片大小缺省值：0 = 自动（按对象总长的档位
	// 见 AutoChunkShardSize）。
	DefaultChunkedDownloadShardSize = int64(0)
	// DefaultChunkedDownloadFirstShardSize 首分片大小缺省值：3MB。
	// 首片仍优先接管胜者既有连接，越小越快出首字节；但小于 3MB 的配置被拒绝/钳制。
	DefaultChunkedDownloadFirstShardSize = int64(ChunkedShardMinSize)
	// DefaultChunkedDownloadPerSource 单源在飞分片上限缺省值：1。
	// 实测把多路压在同一镜像源上会互相拖慢（daocloud 8 路只有约 86KB/s），因此默认
	// 单源只跑 1 片；允许配置到 1-4。
	DefaultChunkedDownloadPerSource = 1
	// DefaultChunkedDownloadShardRace 分片竞速（竞速策略A）缺省值：false（默认关闭）。
	// 开启后首分片会额外起 1 个备源并行拉同一区间（先推进到片内 5% 的保留）。
	DefaultChunkedDownloadShardRace = false
	// DefaultChunkedDownloadRangeProbe Range 探测缺省值：true（开启）。
	// 不再只信 Accept-Ranges：胜出响应未声明 Range 时允许用一条 Range 请求实测，
	// 返回 206 + 合法 Content-Range 才用该源，200 则剔除该源/回退单流。
	DefaultChunkedDownloadRangeProbe = true
	// DefaultChunkedDownloadFastPerSource 快层单源在飞上限缺省值：4。
	// 为什么不再用 per-source=1：winner 模式实测单源能吃 8 路（15.4MB/s），而 multi 模式
	// laneLimit = 源数 × per-source，3 个快源 × 1 = 只有 3 路，天生打不过 winner 的 8 路
	// （实测 multi 112/142s vs winner 18s）。快/慢分层后快层允许放大到 4，慢层仍硬钉
	// chunked-download-per-source（默认 1）。
	DefaultChunkedDownloadFastPerSource = 4
	// ChunkedDownloadFastPerSourceMin / Max 快层单源上限取值范围 [1, 8]。
	ChunkedDownloadFastPerSourceMin = 1
	ChunkedDownloadFastPerSourceMax = 8
	// DefaultChunkedDownloadSlowTierEnabled 慢层总开关缺省值：false（默认关闭）。
	// 慢源只在「快源都吃满 + 账本有余票 + 非首片 + 非游标片」时才值得放行；该结论需
	// 5.6 的四组对照实测证明（W/M1/M2/M3），未通过前默认关闭，代码保留、单测覆盖。
	DefaultChunkedDownloadSlowTierEnabled = false
	// DefaultChunkedDownloadSlowTierMaxLanes 慢层总在飞上限缺省值：2。
	DefaultChunkedDownloadSlowTierMaxLanes = 2
	// ChunkedDownloadSlowTierMaxLanesMin / Max 慢层总在飞上限取值范围 [0, 8]；
	// 0 = 沿用默认 2（关闭慢层请用 chunked-download-slow-tier-enabled: false）。
	ChunkedDownloadSlowTierMaxLanesMin = 0
	ChunkedDownloadSlowTierMaxLanesMax = 8
	// DefaultChunkedDownloadMaxInflight 进程级在飞分片总数上限缺省值：40
	//（手工记录「最大并发下载中的分片数不能高于 40」）。0 = 只记账不限制（回滚阶梯的一级）。
	DefaultChunkedDownloadMaxInflight = 40
)

// 真分片下载 work-stealing 新调度模式（chunked-download-work-stealing-*，实现见 proxy 包
// chunkws.go / chunkverify.go / chunktailrace.go）的缺省值。
//
// 总开关默认关闭：关闭时完全走既有分片调度（与旧行为逐字节一致）；开启后才启用
// work-stealing 块队列、后台校验池、尾部竞速与内存稀疏块位图。可调块大小以适配生产
// 34MB/8 路链路（默认 512KB 参考 down 0.1.4，校验物理块默认 1MiB 参考 down_verify）。
const (
	// DefaultChunkedDownloadWorkStealing work-stealing 调度总开关缺省值：false（默认关闭）。
	DefaultChunkedDownloadWorkStealing = false
	// DefaultChunkedDownloadBlockSize work-stealing 块大小缺省值：512KB（down 0.1.4 同款）。
	DefaultChunkedDownloadBlockSize = int64(512 << 10)
	// ChunkedDownloadBlockSizeMin / Max work-stealing 块大小取值范围 [64KB, 100MB]。
	ChunkedDownloadBlockSizeMin = int64(64 << 10)
	ChunkedDownloadBlockSizeMax = int64(100 << 20)
	// DefaultChunkedDownloadVerifyEnabled work-stealing 后台校验开关缺省值：true（仅在
	// work-stealing 开启时生效；关闭后由整文件 sha256+长度兜底）。
	DefaultChunkedDownloadVerifyEnabled = true
	// DefaultChunkedDownloadVerifyThreads 后台校验线程池缺省线程数：2（范围 [1,4]）。
	DefaultChunkedDownloadVerifyThreads = 2
	// ChunkedDownloadVerifyThreadsMin / Max 后台校验线程数取值范围 [1, 4]。
	ChunkedDownloadVerifyThreadsMin = 1
	ChunkedDownloadVerifyThreadsMax = 4
	// DefaultChunkedDownloadVerifyBlockSize 物理校验块大小缺省值：1MiB（down_verify 同款）。
	DefaultChunkedDownloadVerifyBlockSize = int64(1 << 20)
	// ChunkedDownloadVerifyBlockSizeMin / Max 物理校验块大小取值范围 [64KB, 100MB]。
	ChunkedDownloadVerifyBlockSizeMin = int64(64 << 10)
	ChunkedDownloadVerifyBlockSizeMax = int64(100 << 20)
	// DefaultChunkedDownloadTailRaceEnabled 尾部竞速开关缺省值：true（仅在 work-stealing
	// 开启时生效；关闭可退回普通尾块拉取，不产生重复流量）。
	DefaultChunkedDownloadTailRaceEnabled = true
	// DefaultChunkedDownloadTailRaceBlocks 尾部竞速参与块数（末尾 N 块）缺省值：2。
	DefaultChunkedDownloadTailRaceBlocks = 2
	// ChunkedDownloadTailRaceBlocksMin / Max 尾部竞速块数取值范围 [1, 8]。
	ChunkedDownloadTailRaceBlocksMin = 1
	ChunkedDownloadTailRaceBlocksMax = 8
)

// AutoChunkShardSize 返回旧路径自动档的常规分片大小（显式配置 0 且总开关关闭时使用）：
// 对象 <1GB 用 4MB，<4GB 用 8MB，<16GB 用 16MB，≥16GB 用 32MB；结果始终钳制在
// [ChunkedShardMinSize, ChunkedShardMaxSize] 内（手工记录：最少 3MB、最大 100MB）。
// 总开关 chunked-download-multi-source-ab 关闭时必须保持旧档位（最高 32MB），绝不自动
// 放大到 64/100MB；新档位只在 AutoChunkShardSizeAB 中提供。
//
// 档位下调的依据（2026-12-11 实测，11 个候选源）：4MB 分片 + 3 个可用源的聚合吞吐
// 439~449KB/s 且两次几乎一致；3MB 分片反而更差（379KB/s、207KB/s）——分片太多，预探测 /
// guard 开销与有序输出的头阻塞占比变高。1GB 以下取 4MB，正是「小分片 + 少源」的稳定区。
// ≥16GB 取 32MB（P0-7，推算）：32MB 在 15MB/s 上约 2.1s，仍在「卡顿 5 秒预估」窗口内；
// 100MB 只允许显式配置（100MB 片在 15MB/s 上要 6.7s 才拉完，晚于卡顿判定窗口）。
func AutoChunkShardSize(total int64) int64 {
	size := int64(32 << 20)
	switch {
	case total < 1<<30:
		size = 4 << 20
	case total < 4<<30:
		size = 8 << 20
	case total < 16<<30:
		size = 16 << 20
	default:
		size = 32 << 20
	}
	return ClampChunkShardSize(size)
}

// AutoChunkShardSizeAB 返回总开关开启时的新引擎自动档常规分片大小：
// 在旧档位基础上，≥64GB 用 64MB、≥256GB 用 100MB（手工记录「按包大小可加大到 100m」）；
// 结果始终钳制在 [ChunkedShardMinSize, ChunkedShardMaxSize]。
func AutoChunkShardSizeAB(total int64) int64 {
	size := int64(32 << 20)
	switch {
	case total < 1<<30:
		size = 4 << 20
	case total < 4<<30:
		size = 8 << 20
	case total < 16<<30:
		size = 16 << 20
	case total < 64<<30:
		size = 32 << 20
	case total < 256<<30:
		size = 64 << 20
	default:
		size = 100 << 20
	}
	return ClampChunkShardSize(size)
}

// ClampChunkShardSize 把分片大小钳制到 [3MB, 100MB]（0 或负数返回 0，交由调用方按
// 自动档解析——切换/回退时绝不产生非法分片大小）。
func ClampChunkShardSize(size int64) int64 {
	if size <= 0 {
		return 0
	}
	if size < ChunkedShardMinSize {
		return ChunkedShardMinSize
	}
	if size > ChunkedShardMaxSize {
		return ChunkedShardMaxSize
	}
	return size
}

// url-redirect 模板占位符（变量名，不含 $ / ${} 包裹形式；每个变量均支持 $name 与 ${name} 写法）。
// 占位符名统一定义在本包：模板校验（validateRedirectItems）与 proxy 包的模板展开
// （ExpandCandidates）共用同一套常量，避免两处维护漂移。
const (
	// PlaceholderTarget 目标串（$1 / ${1}，兼容保留）：完整 URL 请求 = 目标 URL 原文；
	// 路径目标请求（如 docker registry 的 /v2/xxx/manifests/latest）= 含入站 Host 的
	// 完整 URL「scheme://<Host>/<路径目标>」（与缓存 key 同构）——裸路径不是合法上游
	// 地址；该展开值等于请求本代理自身时为自引用候选，回源管线会跳过其上游请求。
	PlaceholderTarget = "1"
	// PlaceholderFullURL 本次入站请求的完整 URL（scheme://host/path?query）：
	// scheme 优先取请求头 X-Forwarded-Proto 首个值（小写），否则按 TLS 判定 https/http；host 含端口原样。
	PlaceholderFullURL = "http.server.header.full_url"
	// PlaceholderFullURLNoServer 入站请求 URL 去掉 scheme://host 的部分
	// （/path?query，以 / 开头、含查询串）。
	PlaceholderFullURLNoServer = "http.server.header.full_url_no_server"
)

// RedirectPlaceholders 返回全部已知 url-redirect 占位符名（含 $1），
// 供模板校验与错误提示使用；新增变量时需同步维护本列表与 proxy 包的展开逻辑。
func RedirectPlaceholders() []string {
	return []string{PlaceholderTarget, PlaceholderFullURL, PlaceholderFullURLNoServer}
}

// Duration 是 YAML 配置里的时长类型，解析规则：
//   - Go duration 格式：30s / 30m / 1h30m
//   - 纯数字：按秒解析（1800 => 1800s）
//   - 简单单位 d（天）、w（周）：2d、1w
type Duration time.Duration

// ParseDuration 把时长字符串解析为 time.Duration，无法解析时返回错误。
func ParseDuration(s string) (time.Duration, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, nil
	}
	// 优先按 Go duration 格式解析
	if d, err := time.ParseDuration(s); err == nil {
		return d, nil
	}
	// 纯数字：按秒
	if n, err := strconv.ParseFloat(s, 64); err == nil {
		return time.Duration(n * float64(time.Second)), nil
	}
	// 简单单位 d / w
	var num float64
	var unit string
	if _, err := fmt.Sscanf(s, "%f%s", &num, &unit); err == nil {
		switch strings.ToLower(unit) {
		case "d":
			return time.Duration(num * float64(24*time.Hour)), nil
		case "w":
			return time.Duration(num * float64(7*24*time.Hour)), nil
		}
	}
	return 0, fmt.Errorf("无法解析时长 %q（支持 30m / 1h30m / 1800 / 2d 等格式）", s)
}

// D 返回 time.Duration 表示。
func (d Duration) D() time.Duration { return time.Duration(d) }

// durationPtr 返回 Duration 指针（用于预置默认值）。
func durationPtr(d time.Duration) *Duration {
	v := Duration(d)
	return &v
}

// String 实现 fmt.Stringer，便于日志输出。
func (d Duration) String() string { return d.D().String() }

// Bytes 是 YAML 配置里的字节数类型（底层 int64 字节），解析规则：
//   - 纯整数：按字节解析（1048576 => 1MB）；
//   - 带单位字符串：1024 进制，单位大小写不敏感，支持 B / KB / MB / GB / TB 与小数
//     （"512KB" / "1MB" / "1.5MB" / "64MB" / "2GB"）。
//
// 解析失败启动快速失败；负值由 Validate 拒绝（本类型只负责解析）。
type Bytes int64

// bytesUnitRe 匹配「数值 + 单位」形态的字节串（数值支持小数，单位为字母）。
var bytesUnitRe = regexp.MustCompile(`^([0-9]+(?:\.[0-9]+)?)\s*([A-Za-z]+)$`)

// ParseBytes 把字节串解析为字节数（1024 进制），无法解析时返回错误。
func ParseBytes(s string) (int64, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, nil
	}
	// 纯整数：按字节
	if n, err := strconv.ParseInt(s, 10, 64); err == nil {
		return n, nil
	}
	m := bytesUnitRe.FindStringSubmatch(s)
	if m == nil {
		return 0, fmt.Errorf("无法解析字节数 %q（支持纯整数 1048576 或 512KB / 1MB / 1.5MB / 64MB / 2GB 等写法，1024 进制）", s)
	}
	num, err := strconv.ParseFloat(m[1], 64)
	if err != nil {
		return 0, fmt.Errorf("无法解析字节数 %q: %w", s, err)
	}
	var mult float64
	switch strings.ToLower(m[2]) {
	case "b":
		mult = 1
	case "kb":
		mult = 1 << 10
	case "mb":
		mult = 1 << 20
	case "gb":
		mult = 1 << 30
	case "tb":
		mult = 1 << 40
	default:
		return 0, fmt.Errorf("无法解析字节数 %q：未知单位 %q（支持 B / KB / MB / GB / TB，大小写不敏感）", s, m[2])
	}
	return int64(num * mult), nil
}

// Int64 返回 int64 字节表示。
func (b Bytes) Int64() int64 { return int64(b) }

// String 实现 fmt.Stringer，便于日志输出（复用 proxy 包同款人类可读格式太重，这里按
// MB 起换算输出两位小数，足够配置留痕使用）。
func (b Bytes) String() string {
	if b < 1<<20 {
		return strconv.FormatInt(b.Int64(), 10) + "B"
	}
	units := [...]string{"B", "KB", "MB", "GB", "TB"}
	v := float64(b)
	i := 0
	for v >= 1024 && i < len(units)-1 {
		v /= 1024
		i++
	}
	s := strconv.FormatFloat(v, 'f', 2, 64)
	s = strings.TrimRight(strings.TrimRight(s, "0"), ".")
	return s + units[i]
}

// UnmarshalYAML 实现 yaml.Unmarshaler，让 Bytes 可直接用于 YAML 字段。
func (b *Bytes) UnmarshalYAML(node *yaml.Node) error {
	if node == nil || node.Tag == "!!null" || strings.TrimSpace(node.Value) == "" {
		*b = 0
		return nil
	}
	v, err := ParseBytes(node.Value)
	if err != nil {
		return fmt.Errorf("第 %d 行: %w", node.Line, err)
	}
	*b = Bytes(v)
	return nil
}

// bytesPtr 返回 Bytes 指针（用于预置默认值）。
func bytesPtr(n int64) *Bytes {
	v := Bytes(n)
	return &v
}

// UnmarshalYAML 实现 yaml.Unmarshaler，让 Duration 可直接用于 YAML 字段。
func (d *Duration) UnmarshalYAML(node *yaml.Node) error {
	if node == nil || node.Tag == "!!null" || strings.TrimSpace(node.Value) == "" {
		*d = 0
		return nil
	}
	v, err := ParseDuration(node.Value)
	if err != nil {
		return fmt.Errorf("第 %d 行: %w", node.Line, err)
	}
	*d = Duration(v)
	return nil
}

// RuleCache 域名规则中的缓存覆盖项；指针为 nil 表示该项不覆盖、沿用全局配置。
// 规则可配独立缓存目录（cache.path）与独立清理间隔（cache.clean-interval），
// 支持「全局 cache.enabled: false 关闭缓存、命中规则的流量按规则开启并写入各自目录」。
type RuleCache struct {
	// Enabled 覆盖缓存开关。
	Enabled *bool `yaml:"enabled"`
	// TTL 覆盖该规则的缓存时长：nil（未配置）沿用全局 cache.ttl；
	// 显式 0 表示永不过期；负数为配置错误（Validate 拒绝）。
	TTL *Duration `yaml:"ttl"`
	// Path 覆盖该规则的缓存目录（独立目录，实现按规则分目录缓存）；
	// trim 后为空表示未配置、沿用全局 cache.path。
	Path *string `yaml:"path"`
	// CleanInterval 覆盖该规则缓存目录的后台过期清理扫描间隔；
	// 非 nil 且 <0 视为配置错误（Validate 拒绝），0 表示关闭该目录的后台清理。
	CleanInterval *Duration `yaml:"clean-interval"`
}

// urlRedirectItemReservedFields 候选对象的「预留字段」清单（语义已规划、本期未实现）：
// 配置它们会在解析期报错（绝不静默忽略），错误信息会提示暂未实现。
// 历史预留的 http-proxy 与 probe-timeout 已实现（候选级 http-proxy 与候选级超时覆盖，
// 见 URLRedirectItem 与 Options.CandidateHTTPProxy 等），故从预留清单移除；
// hedge-delay 是候选阶梯竞速的放行间隔（作用于候选序列之间的调度，而非单个候选的
// 独立属性），不适合按候选对象配置，继续保持预留报错。
const urlRedirectItemReservedFields = "enabled / weight / hedge-delay"

// URLRedirectItem 是 url-redirect 候选列表的对象形态（破坏性变更：不再支持旧版纯字符串写法，
// 解析期报错并给出迁移示例，见 UnmarshalYAML）。本期实现的字段：
//   - template（必填非空）：即旧版的模板字符串，占位符语义不变（$1 / ${1} 与
//     $http.server.header.* 变量，见 RedirectPlaceholders）；
//   - insecure-skip-verify（可选）：候选级「忽略 TLS 证书校验」；
//   - http-proxy（可选）：候选级回源代理（显式空串 = 该候选强制直连）；
//   - connect-timeout / http-timeout / read-timeout / probe-timeout（可选）：
//     候选级超时覆盖（probe-timeout 是规则/全局 url-redirect-probe-timeout 的候选级短名）。
//
// 除 template 外的全部字段均为三级优先级（高 → 低）：候选对象显式值 > 规则级 > 全局，
// 生效值经 Options.CandidateHTTPProxy / CandidateConnectTimeout / CandidateHTTPTimeout /
// CandidateReadTimeout / CandidateProbeTimeout / CandidateInsecureSkipVerify 逐候选解析。
//
// 预留字段（本期未实现，配置即报错）：enabled（临时下线候选）、weight（加权轮询）、
// hedge-delay（候选竞速放行间隔，作用于候选序列调度、非单候选属性，见 urlRedirectItemReservedFields）。
//
// CandidateAuth 候选级上游凭据（账号 + 密码）：供 401 token dance 用 Basic 认证换取
// Bearer token（替代匿名 dance）。典型场景：带鉴权的镜像站（如 HLmirror——token 端点
// 强制登录，匿名请求一律 UNAUTHORIZED，私有仓库 / 登录限速账号需要登录态才能拉取）。
// 凭据仅内存持有参与 Basic 头与 token 缓存 key（密码只取短哈希），绝不落盘、不打日志。
// 明文与不明文：username/password 均直接支持明文（配置文件本就是明文形态，建议
// chmod 600）；password 亦可写「${环境变量}」引用——仅显式 ${VAR} 形态做展开
// （expandCandidateAuthEnv，纯文本含 $ 不受影响），令牌经容器环境变量注入不落配置文件。
type CandidateAuth struct {
	// Username 账号（必填，trim 后非空；Validate 拒绝空账号）。
	Username string `yaml:"username"`
	// Password 密码 / 访问令牌（允许空串：个别 registry 支持空密码账号）。
	Password string `yaml:"password"`
}

// URLRedirectItem 的 auth 字段（候选级上游凭据）说明：
//   - auth（可选）：候选级上游凭据（401 token dance 用 Basic 换 Bearer token）；
//     两级优先级：候选对象显式 auth > 规则级 auth（无全局级——凭据按镜像站配置，
//     全局默认凭据容易误泄露到无关上游）。生效值经 Options.CandidateAuth 逐候选解析。
type URLRedirectItem struct {
	// Template 候选模板（必填，trim 后非空；Validate 阶段校验 http(s):// 前缀与占位符）。
	Template string `yaml:"template"`
	// InsecureSkipVerify 候选级「忽略 TLS 证书校验」（可选）：nil = 继承规则级
	// insecure-skip-verify（仍为 nil 再继承全局），生效值经 Options.CandidateInsecureSkipVerify 解析。
	// 显式 true 表示「信任该候选」：该候选路径上的所有上游连接——含 30x 重定向目标
	//（如 1ms.run → cloudfront）与 token dance 的第二次请求——都跳过证书校验。
	// 典型场景：单个镜像站证书链不全（如 docker.actima.top 的
	// `tls: failed to verify certificate: x509: certificate signed by unknown authority`），
	// 推荐在该候选上精确开启，而非打开规则级/全局开关。
	InsecureSkipVerify *bool `yaml:"insecure-skip-verify"`
	// HTTPProxy 候选级回源代理（可选）：三级优先级候选 > 规则 > 全局，生效值经
	// Options.CandidateHTTPProxy 解析。三种取值语义：
	//   - nil（未配置）：继承规则级 http-proxy（仍为 nil 再继承全局）；
	//   - 显式空串（trim 后为空）：该候选**强制直连**——显式覆盖上层已配置的代理
	//    （「个别镜像站走代理、其余直连」或反过来都靠它精确表达）；
	//   - 非空：该候选走指定代理（http/https/socks5 地址，Validate 阶段过 validateProxyAddr）。
	HTTPProxy *string `yaml:"http-proxy"`
	// ConnectTimeout 候选级建连超时（TCP 拨号 + TLS 握手共用；可选）：
	// nil = 继承规则级 connect-timeout（仍为 nil 再继承全局），生效值经
	// Options.CandidateConnectTimeout 解析；显式 0 = 不限制；负数为配置错误（Validate 拒绝）。
	// 典型场景：走慢代理的候选放宽建连预算，不影响其他候选的快速失败节奏。
	ConnectTimeout *Duration `yaml:"connect-timeout"`
	// HTTPTimeout 候选级单次尝试总超时（可选）：覆盖该候选「建连 + 响应头 + 完整读 body +
	// 401 后 token dance 及其带 token 重试」整段，按每次尝试独立计时。nil = 继承规则级
	// http-timeout（仍为 nil 再继承全局），生效值经 Options.CandidateHTTPTimeout 解析；
	// 显式 0 = 不限制；负数为配置错误（Validate 拒绝）。
	HTTPTimeout *Duration `yaml:"http-timeout"`
	// ReadTimeout 候选级「无新增数据超时」（idle，可选）：窗口内有进度就重置计时器，
	// 无任何新数据才触发超时并取消该次尝试——慢速但持续传输的大文件不会被误砍。
	// nil = 继承规则级 read-timeout 的最终回落结果（含旧 timeout 退化别名链，见
	// Options.ReadTimeout），生效值经 Options.CandidateReadTimeout 解析；
	// 显式 0 = 不限制；负数为配置错误（Validate 拒绝）。
	ReadTimeout *Duration `yaml:"read-timeout"`
	// ProbeTimeout 候选级探测预算（可选）：规则/全局 url-redirect-probe-timeout 的候选级短名
	//（沿用原预留字段规划命名）——从发出请求到「响应头可用（含 401 token dance 的第二次响应）
	// 且成功判据可判定」的时限，到期取消该次尝试并硬失败快切下一候选；仅约束探测阶段。
	// nil = 继承规则级 url-redirect-probe-timeout（仍为 nil 再继承全局，全局未配置缺省 5s），
	// 生效值经 Options.CandidateProbeTimeout 解析；显式 0 = 不限制；负数为配置错误（Validate 拒绝）。
	// 典型场景：走慢代理的候选放宽探测预算（代理握手耗时长，全局 5s 会在代理上全部超时）。
	ProbeTimeout *Duration `yaml:"probe-timeout"`
	// Auth 候选级上游凭据（可选）：该候选 401 token dance 用 Basic 认证换 Bearer token
	//（替代匿名 dance），两级优先级候选 > 规则（无全局级），见 CandidateAuth 与
	// Options.CandidateAuth。典型场景：带鉴权的镜像站（HLmirror 等）拉私有仓库 /
	// 用登录账号提速；匿名候选不配 auth 即可，互不影响。
	Auth *CandidateAuth `yaml:"auth"`
}

// UnmarshalYAML 自定义解析（yaml.Node 按 Kind 判别形态）：
//   - 纯字符串（旧格式）→ 报错并给出迁移示例（破坏性变更，不做字符串兼容）；
//   - 键值对象 → 校验字段名：未知字段（含预留未实现字段）报错并列出支持字段，
//     避免配置拼写错误被静默忽略；
//   - 其他形态（列表/别名异常等）→ 报错说明必须是对象。
func (it *URLRedirectItem) UnmarshalYAML(node *yaml.Node) error {
	if node.Kind == yaml.ScalarNode {
		// 旧格式（纯字符串模板）：给出迁移示例，配置错误启动快速失败
		return fmt.Errorf(
			"第 %d 行: url-redirect 候选必须是对象，不再支持纯字符串写法 %q（旧格式已移除），迁移示例:\n"+
				"  url-redirect:\n"+
				"    - template: %s\n"+
				"    - template: %s\n"+
				"      insecure-skip-verify: true   # 可选：仅该候选忽略 TLS 证书校验",
			node.Line, node.Value, node.Value, node.Value)
	}
	if node.Kind != yaml.MappingNode {
		return fmt.Errorf("第 %d 行: url-redirect 候选必须是键值对象（- template: ...），收到非法形态", node.Line)
	}
	// 未知字段检查（键名 trim + 小写归一化后比对，风格与 type / success-check 一致）
	for i := 0; i+1 < len(node.Content); i += 2 {
		key := node.Content[i]
		switch strings.ToLower(strings.TrimSpace(key.Value)) {
		case "template", "insecure-skip-verify", "http-proxy",
			"connect-timeout", "http-timeout", "read-timeout", "probe-timeout", "auth":
			// 本期支持的合法字段（http-proxy 与四个超时为候选级三级覆盖，见 URLRedirectItem 字段注释）
		default:
			return fmt.Errorf(
				"第 %d 行: url-redirect 候选对象不支持字段 %q（支持字段: template / insecure-skip-verify / http-proxy / connect-timeout / http-timeout / read-timeout / probe-timeout / auth；预留字段 %s 本期未实现，暂不可配置）",
				key.Line, key.Value, urlRedirectItemReservedFields)
		}
	}
	// 解码实体：经由别名类型避免递归触发本 UnmarshalYAML
	type plain URLRedirectItem
	var p plain
	if err := node.Decode(&p); err != nil {
		return err
	}
	*it = URLRedirectItem(p)
	return nil
}

// DomainRule 单条域名/URL 规则。match 为正则表达式，对
// 「http://<入站Host>/<目标URL>」整串做非锚定匹配（Host 归一化为小写并去除首尾空白）：
//   - 按入站域名匹配：如 `http://github\.path\..+`（入站 Host 形如 github.path.xxx 时命中）；
//   - 按目标 URL 匹配（旧写法兼容）：因非锚定，`raw\.githubusercontent\.com` 与
//     `.*https://[^.]+\.githubusercontent\.com` 等原写法照常命中。
//
// exclude 为可选的排除正则列表（同样对该整串非锚定匹配），
// match 命中后任一 exclude 命中即视为不匹配、继续向下尝试后续规则；
// 规则自上而下，第一条命中的规则生效。
type DomainRule struct {
	// Name 规则名（可选，仅用于日志与观测）。
	Name string `yaml:"name"`
	// Type 请求类型过滤（可选）：限定本规则只承接哪类请求。取值（Validate 阶段做
	// trim + 小写归一化，"Docker " 视为 "docker"，归一化结果参与匹配与日志；
	// 非法值启动快速失败）：
	//   - ""（留空/未配置，默认）：不过滤请求类型，任何请求都可命中本规则
	//    （完全兼容旧配置，现有行为不变）；
	//   - "docker"（RuleTypeDocker）：仅路径目标请求可命中本规则
	//    （如 docker registry 的 /v2/xxx/manifests/latest）；
	//   - "web"（RuleTypeWeb）：仅完整 URL 请求可命中本规则
	//    （如 /https://raw.githubusercontent.com/...）。
	// 典型用途：同一入站域名/同一段 match 下，把 docker 流量与 web 流量分流到
	// 两条不同规则（各自的 cache / 超时 / url-redirect 候选互不影响）。
	// 注意：规则级 slow-download-speed / -window / -min-remaining / -max-behind 只在
	// type=docker 时生效——留空（默认 any）时这四个参数静默不生效（见 SlowDownloadSpeed）。
	Type string `yaml:"type"`
	// Match 匹配「http://<入站Host>/<目标URL>」整串的正则表达式（必填，非锚定匹配）。
	Match string `yaml:"match"`
	// Exclude 排除正则列表（可选，可配置多个）：match 命中后逐个检查（同样对整串非锚定匹配），
	// 任一命中即排除该规则（视为不匹配，继续向下尝试后续规则）；
	// 全部不命中才应用该规则。
	Exclude []string `yaml:"exclude"`
	// Cache 该规则下的缓存覆盖项（enabled / ttl）。
	Cache RuleCache `yaml:"cache"`
	// HTTPProxy 该规则回源时使用的上游代理（覆盖全局 http-proxy；空串表示直连）。
	HTTPProxy *string `yaml:"http-proxy"`
	// InsecureSkipVerify 规则级「忽略 TLS 证书校验」（可选）：nil = 继承全局
	// insecure-skip-verify；显式 true/false 覆盖全局（url-redirect 候选对象内的显式值
	// 优先级更高，三级优先级见 URLRedirectItem.InsecureSkipVerify 与
	// Options.CandidateInsecureSkipVerify）。
	// 开启后该规则回源路径上的所有上游连接（候选、fallback 直连、30x 重定向目标、
	// token dance 的取 token 与带 token 重试）都跳过 TLS 证书校验：等于关闭该路径的
	// 服务端身份验证与防窃听保护，仅建议在内网自签/镜像站证书链不全时开启；
	// 更推荐用候选级（URLRedirectItem.InsecureSkipVerify）对个别镜像站精确开启。
	InsecureSkipVerify *bool `yaml:"insecure-skip-verify"`
	// Auth 规则级上游凭据（可选）：本规则全部 url-redirect 候选的 token dance 缺省凭据
	//（候选对象显式 auth 优先级更高，两级优先级见 URLRedirectItem.Auth 与
	// Options.CandidateAuth；无全局级——凭据按镜像站配置，全局默认容易误泄露）。
	// 典型场景：整条规则都指向同一个带鉴权的镜像站（如 HLmirror），规则级配一次即可。
	Auth *CandidateAuth `yaml:"auth"`
	// URLRedirect 该规则专用的 url-redirect 候选对象列表（覆盖全局；设为 [] 表示该规则直连回源）。
	URLRedirect *[]URLRedirectItem `yaml:"url-redirect"`
	// SuccessCheck 该规则的成功判据（status / content）。
	SuccessCheck *string `yaml:"success-check"`
	// FallbackDirect 该规则下候选全部失败后是否回退直连。
	FallbackDirect *bool `yaml:"fallback-direct"`
	// Timeout 该规则回源的「无新增数据超时」退化别名（旧字段，语义已变更）：
	// 仅当本规则未配置 read-timeout 时，才作为该规则生效的 read-timeout；
	// 不再是回源总超时（总超时用 http-timeout），也不再有任何默认值兜底。
	// 0 = 不限制；负数为配置错误（Validate 拒绝）。
	Timeout *Duration `yaml:"timeout"`
	// HTTPTimeout 该规则单次上游尝试的总超时：覆盖「建连 + 响应头 + 完整读 body +
	// 401 后 token dance 及其带 token 重试」整个尝试过程，按每次尝试独立计时
	//（候选重试/整轮重试时每次重新计时）。nil（未配置）沿用全局 http-timeout；
	// 0 = 不限制；负数为配置错误（Validate 拒绝）。
	HTTPTimeout *Duration `yaml:"http-timeout"`
	// ReadTimeout 该规则的「无新增数据超时」（idle）：以本次尝试累计收到的字节数为
	// 进度标志（响应头到达也算一次进度），窗口内有进度就重置计时器，窗口内无任何
	// 新数据才触发超时并取消该次尝试——慢速但持续传输的大文件不会被误砍。
	// 生效优先级：本字段 > 本规则 timeout > 全局 read-timeout > 全局 timeout > 0（不限制）；
	// 负数为配置错误（Validate 拒绝）。
	ReadTimeout *Duration `yaml:"read-timeout"`
	// ConnectTimeout 该规则的建连超时（TCP 拨号 + TLS 握手共用）。
	// nil（未配置）沿用全局 connect-timeout；0 = 不限制；负数为配置错误（Validate 拒绝）。
	ConnectTimeout *Duration `yaml:"connect-timeout"`
	// URLRedirectItemErrorRetry 该规则单个候选失败后的原地立即重试次数（无退避）：
	// 某候选一次尝试失败（网络错误/超时/未过 success-check）后原地重试 N 次
	//（总尝试 = 1+N），全部失败才轮到下一候选。
	// nil（未配置）沿用全局；0 = 不重试；负数为配置错误（Validate 拒绝）。
	URLRedirectItemErrorRetry *int `yaml:"url-redirect-item-error-retry"`
	// URLRedirectAllErrorRetry 该规则「整轮候选全部失败」后的重试轮数：
	// 一轮 = 所有候选（含各自 item 重试）都失败；全轮失败后整体重来最多 N 轮
	//（总轮数 = 1+N），重试轮沿用同一候选顺序。
	// nil（未配置）沿用全局；0 = 不重试；负数为配置错误（Validate 拒绝）。
	URLRedirectAllErrorRetry *int `yaml:"url-redirect-all-error-retry"`
	// URLRedirectProbeTimeout 该规则单次候选尝试的探测预算（语义同全局
	// url-redirect-probe-timeout）。nil（未配置）沿用全局；0 = 不限制；
	// 负数为配置错误（Validate 拒绝）。
	URLRedirectProbeTimeout *Duration `yaml:"url-redirect-probe-timeout"`
	// URLRedirectHedgeDelay 该规则候选阶梯竞速的放行间隔（语义同全局
	// url-redirect-hedge-delay）。nil（未配置）沿用全局；0 = 纯串行禁用竞速；
	// 负数为配置错误（Validate 拒绝）。
	URLRedirectHedgeDelay *Duration `yaml:"url-redirect-hedge-delay"`
	// SlowDownloadSpeed 该规则慢速升级多源并发续传的判慢阈值（B/s，语义同全局
	// slow-download-speed）。nil（未配置）沿用全局；<=0 = 关闭整个特性（含该规则下的
	// 完整 URL 通道判速补源）；负数为配置错误（Validate 拒绝）。
	// **docker 通道**：仅 type: docker 规则生效。⚠ 坑：本规则**没写 `type: docker`**
	//（留空 = 不过滤请求类型）时，slow-download-speed / -window / -min-remaining /
	// -max-behind 这四个参数与全局对应项在 docker 通道**静默不生效**（请求照样命中规则、
	// 缓存与候选照常工作，只是 docker 的慢速升级多源并发续传不启用，日志里不会有任何报错
	// ——线上就因此白配了一轮）。原因见 Options.RuleType 与 proxy 包 stream.go 的 slowEnabled
	// 门控。想用这四个参数，务必给规则显式写 `type: docker`。
	// **完整 URL 通道**（SlowDownloadURLTargets）：不要求 type: docker，但这四个参数
	// 同样被读取（见 proxy/urlmultisource.go 的 resolveMultiSource）。
	SlowDownloadSpeed *Bytes `yaml:"slow-download-speed"`
	// SlowDownloadWindow 该规则判速滑动窗口时长（语义同全局 slow-download-window）。
	// nil（未配置）沿用全局；启用时（生效 speed>0）小于 1s 被 Validate 钳制为 1s。
	SlowDownloadWindow *Duration `yaml:"slow-download-window"`
	// SlowDownloadMinRemaining 该规则触发升级所需最小剩余字节数（语义同全局
	// slow-download-min-remaining）。nil（未配置）沿用全局；0 合法（不设剩余量门槛）。
	SlowDownloadMinRemaining *Bytes `yaml:"slow-download-min-remaining"`
	// SlowDownloadMaxBehind 该规则多源合并的剪枝阈值（语义同全局
	// slow-download-max-behind）。nil（未配置）沿用全局；启用时（生效 speed>0）
	// 必须 >0，Validate 拒绝。
	SlowDownloadMaxBehind *Bytes `yaml:"slow-download-max-behind"`
	// BlobConcurrencyInterval 该规则时间驱动的单层 blob 多源并发补充间隔（语义同全局
	// blob-concurrency-interval）。nil（未配置）沿用全局；0 = 关闭该规则的时间驱动补充；
	// 负数为配置错误（Validate 拒绝）。**仅 type: docker 规则生效**（与 slow-download-*
	// 同一门控，缺 type 时静默不生效）。
	BlobConcurrencyInterval *Duration `yaml:"blob-concurrency-interval"`
	// SlowDownloadURLTargets 该规则的大体积完整 URL 目标多源加速开关（语义同全局
	// slow-download-url-targets）。nil（未配置）沿用全局；显式 false = 该规则不补源。
	// 与 slow-download-* 不同：本项**不要求 type: docker**——它服务的是完整 URL 目标
	//（web 规则 / 未写 type 的规则），路径目标（docker）由既有 docker 通道负责。
	SlowDownloadURLTargets *bool `yaml:"slow-download-url-targets"`
	// SlowDownloadURLMinSize 该规则的完整 URL 目标多源加速最小体积（语义同全局
	// slow-download-url-min-size）。nil（未配置）沿用全局；0 合法（不设体积门槛）。
	SlowDownloadURLMinSize *Bytes `yaml:"slow-download-url-min-size"`
	// ChunkedDownloadEnabled 该规则的真分片下载开关（语义同全局 chunked-download-enabled）：
	// nil（未配置）沿用全局；显式 true/false 覆盖。启用后本流由分片调度器接管，
	// 与慢速升级 / 时间驱动多源补充互斥（见 proxy 包 chunkfetch.go 的接管日志）。
	ChunkedDownloadEnabled *bool `yaml:"chunked-download-enabled"`
	// ChunkedDownloadConcurrency 该规则的初始分片并发路数（语义同全局
	// chunked-download-concurrency）。nil（未配置）沿用全局；显式 0 = 沿用全局默认；
	// 取值范围 [2, 40]，越界为配置错误（Validate 拒绝）。
	ChunkedDownloadConcurrency *int `yaml:"chunked-download-concurrency"`
	// ChunkedDownloadMaxConcurrency 该规则的自适应并发上限（语义同全局
	// chunked-download-max-concurrency）。nil（未配置）沿用全局；显式 0 = 沿用全局默认；
	// 取值范围 [2, 40]，且不得小于本规则的 chunked-download-concurrency。
	ChunkedDownloadMaxConcurrency *int `yaml:"chunked-download-max-concurrency"`
	// ChunkedDownloadMinSize 该规则启用分片下载的最小对象体积（语义同全局
	// chunked-download-min-size）。nil（未配置）沿用全局；0 = 不设体积门槛；
	// 负数为配置错误（Validate 拒绝）。
	ChunkedDownloadMinSize *Bytes `yaml:"chunked-download-min-size"`
	// ChunkedDownloadAdaptive 该规则是否启用自适应并发（语义同全局
	// chunked-download-adaptive）。nil（未配置）沿用全局；显式 false = 固定并发路数。
	ChunkedDownloadAdaptive *bool `yaml:"chunked-download-adaptive"`
	// ChunkedDownloadSources 该规则的分片来源模式（语义同全局 chunked-download-sources）：
	// nil（未配置）沿用全局；取值 winner / multi，非法值启动报错。
	ChunkedDownloadSources *string `yaml:"chunked-download-sources"`
	// ChunkedDownloadShardSize 该规则的常规分片大小（语义同全局
	// chunked-download-shard-size）。nil（未配置）沿用全局；0 = 自动档；
	// 显式非 0 时必须落在 [3MB, 100MB]。
	ChunkedDownloadShardSize *Bytes `yaml:"chunked-download-shard-size"`
	// ChunkedDownloadFirstShardSize 该规则的首分片大小（语义同全局
	// chunked-download-first-shard-size）。nil（未配置）沿用全局；0 = 默认 3MB；
	// 显式非 0 时必须落在 [3MB, 100MB]。
	ChunkedDownloadFirstShardSize *Bytes `yaml:"chunked-download-first-shard-size"`
	// ChunkedDownloadPerSource 该规则的单源在飞分片上限（语义同全局
	// chunked-download-per-source）。nil（未配置）沿用全局；取值范围 [1, 4]。
	ChunkedDownloadPerSource *int `yaml:"chunked-download-per-source"`
	// ChunkedDownloadShardRace 该规则是否启用分片竞速（语义同全局
	// chunked-download-shard-race）。nil（未配置）沿用全局。
	ChunkedDownloadShardRace *bool `yaml:"chunked-download-shard-race"`
	// ChunkedDownloadRangeProbe 该规则是否启用 Range 探测（语义同全局
	// chunked-download-range-probe）。nil（未配置）沿用全局。
	ChunkedDownloadRangeProbe *bool `yaml:"chunked-download-range-probe"`
	// ChunkedDownloadMaxSources 该规则多源分片的源数上限（语义同全局
	// chunked-download-max-sources）。nil（未配置）沿用全局；0 = 沿用全局默认 3；
	// 取值范围 [1, 8]（越界为配置错误）。
	ChunkedDownloadMaxSources *int `yaml:"chunked-download-max-sources"`
	// ChunkedDownloadFastPerSource 该规则的快层单源在飞上限（语义同全局
	// chunked-download-fast-per-source）。nil（未配置）沿用全局；取值范围 [1, 8]。
	ChunkedDownloadFastPerSource *int `yaml:"chunked-download-fast-per-source"`
	// ChunkedDownloadSlowTierEnabled 该规则是否启用慢源分层（语义同全局
	// chunked-download-slow-tier-enabled）。nil（未配置）沿用全局（默认 false）。
	ChunkedDownloadSlowTierEnabled *bool `yaml:"chunked-download-slow-tier-enabled"`
	// ChunkedDownloadSlowTierMaxLanes 该规则的慢层总在飞上限（语义同全局
	// chunked-download-slow-tier-max-lanes）。nil / 0（未配置或显式 0）沿用全局默认 2；
	// 非 0 取值范围 [0, 8]。
	ChunkedDownloadSlowTierMaxLanes *int `yaml:"chunked-download-slow-tier-max-lanes"`
	// ChunkedDownloadWorkStealing 该规则是否启用 work-stealing 新调度模式（语义同全局
	// chunked-download-work-stealing）。nil（未配置）沿用全局；全局默认 false。
	ChunkedDownloadWorkStealing *bool `yaml:"chunked-download-work-stealing"`
	// ChunkedDownloadBlockSize 该规则的 work-stealing 块大小（语义同全局
	// chunked-download-block-size）。nil / 0 = 默认 512KB；非 0 必须在 [64KB, 100MB]。
	ChunkedDownloadBlockSize *Bytes `yaml:"chunked-download-block-size"`
	// ChunkedDownloadVerifyEnabled 该规则是否启用后台校验池（语义同全局
	// chunked-download-verify-enabled）。nil（未配置）沿用全局（默认 true，仅在
	// work-stealing 开启时生效）。
	ChunkedDownloadVerifyEnabled *bool `yaml:"chunked-download-verify-enabled"`
	// ChunkedDownloadVerifyThreads 该规则的后台校验线程数（语义同全局
	// chunked-download-verify-threads）：nil（未配置）沿用全局；显式 0 = 回落默认 2
	//（不继承全局）；非 0 范围 [1, 4]。
	ChunkedDownloadVerifyThreads *int `yaml:"chunked-download-verify-threads"`
	// ChunkedDownloadVerifyBlockSize 该规则的物理校验块大小（语义同全局
	// chunked-download-verify-block-size）。nil / 0 = 默认 1MB；非 0 范围 [64KB, 100MB]。
	ChunkedDownloadVerifyBlockSize *Bytes `yaml:"chunked-download-verify-block-size"`
	// ChunkedDownloadTailRaceEnabled 该规则是否启用尾部竞速（语义同全局
	// chunked-download-tail-race-enabled）。nil（未配置）沿用全局（默认 true，仅在
	// work-stealing 开启时生效）。
	ChunkedDownloadTailRaceEnabled *bool `yaml:"chunked-download-tail-race-enabled"`
	// ChunkedDownloadTailRaceBlocks 该规则尾部竞速参与的末尾块数（语义同全局
	// chunked-download-tail-race-blocks）：nil（未配置）沿用全局；显式 0 = 回落默认 2
	//（不继承全局）；非 0 范围 [1, 8]。
	ChunkedDownloadTailRaceBlocks *int `yaml:"chunked-download-tail-race-blocks"`
	// 多源分片 + A/B 分层 + 竞速策略A（总开关默认 false；语义同全局同名键）
	ChunkedDownloadMultiSourceAB        *bool     `yaml:"chunked-download-multi-source-ab"`
	ChunkedDownloadMultiSourceShard     *bool     `yaml:"chunked-download-multi-source-shard"`
	ChunkedDownloadABScheduling         *bool     `yaml:"chunked-download-ab-scheduling"`
	ChunkedDownloadFirstShardFastpath   *bool     `yaml:"chunked-download-first-shard-fastpath"`
	ChunkedDownloadRaceStrategyAEnabled *bool     `yaml:"chunked-download-race-strategy-a-enabled"`
	ChunkedDownloadASlowResliceEnabled  *bool     `yaml:"chunked-download-a-slow-reslice-enabled"`
	ChunkedDownloadBShardEnabled        *bool     `yaml:"chunked-download-b-shard-enabled"`
	ChunkedDownloadFirstRaceGateBytes   *Bytes    `yaml:"chunked-download-first-race-gate-bytes"`
	ChunkedDownloadFirstRaceGateTimeout *Duration `yaml:"chunked-download-first-race-gate-timeout"`
	ChunkedDownloadRaceStrategyARatio   *float64  `yaml:"chunked-download-race-strategy-a-ratio"`
	ChunkedDownloadRaceSources          *int      `yaml:"chunked-download-race-sources"`
	ChunkedDownloadASlowRatio           *float64  `yaml:"chunked-download-a-slow-ratio"`
	ChunkedDownloadASevereRatio         *float64  `yaml:"chunked-download-a-severe-ratio"`
	ChunkedDownloadASlowShareNormalize  *bool     `yaml:"chunked-download-a-slow-share-normalize"`
	ChunkedDownloadAvgSamples           *int      `yaml:"chunked-download-avg-samples"`
	ChunkedDownloadAvgWindow            *Duration `yaml:"chunked-download-avg-window"`
	ChunkedDownloadSlowForecast         *Duration `yaml:"chunked-download-slow-forecast"`
	ChunkedDownloadMaxReslice           *int      `yaml:"chunked-download-max-reslice"`
	ChunkedDownloadResliceMinInterval   *Duration `yaml:"chunked-download-reslice-min-interval"`
	ChunkedDownloadBGateRatio           *float64  `yaml:"chunked-download-b-gate-ratio"`
	ChunkedDownloadBGateHysteresis      *Duration `yaml:"chunked-download-b-gate-hysteresis"`
	ChunkedDownloadBResumeTTL           *Duration `yaml:"chunked-download-b-resume-ttl"`
	// URLRedirectSpeedAware 该规则是否启用候选速度感知（语义同全局
	// url-redirect-speed-aware）。nil（未配置）沿用全局。
	URLRedirectSpeedAware *bool `yaml:"url-redirect-speed-aware"`
	// URLRedirectSpeedTTL 该规则的候选速度评分有效期（语义同全局
	// url-redirect-speed-ttl）。nil（未配置）沿用全局。
	URLRedirectSpeedTTL *Duration `yaml:"url-redirect-speed-ttl"`
	// URLRedirectSpeedMinSamples 该规则的候选评分最小样本数（语义同全局
	// url-redirect-speed-min-samples）。nil（未配置）沿用全局。
	URLRedirectSpeedMinSamples *int `yaml:"url-redirect-speed-min-samples"`
	// URLRedirectBreakerFailures 该规则的熔断连续失败阈值（语义同全局
	// url-redirect-breaker-failures）。nil（未配置）沿用全局。
	URLRedirectBreakerFailures *int `yaml:"url-redirect-breaker-failures"`
	// URLRedirectBreakerCooldown 该规则的熔断冷却时长（语义同全局
	// url-redirect-breaker-cooldown）。nil（未配置）沿用全局。
	URLRedirectBreakerCooldown *Duration `yaml:"url-redirect-breaker-cooldown"`

	// re 是 Match 编译后的正则；excludeRe 是 Exclude 逐项编译后的正则列表
	//（均在 Validate 阶段填充，不参与 YAML 解析）。
	re        *regexp.Regexp
	excludeRe []*regexp.Regexp
}

// Label 返回规则的可读标识（优先 name，否则 match 原文）；
// 供本包日志与 main 启动时的规则摘要日志复用。
func (r *DomainRule) Label() string {
	if r.Name != "" {
		return r.Name
	}
	return r.Match
}

// matchResult 返回该规则对匹配串的匹配明细（match 与 exclude 分别命中与否）：
//   - matched：match 正则是否命中；
//   - excluded：match 命中后是否有任一 exclude 命中（未配置 exclude 恒为 false）。
//
// matched=true 且 excluded=false 才视为该规则命中。
func (r *DomainRule) matchResult(matchStr string) (matched, excluded bool) {
	if r.re == nil || !r.re.MatchString(matchStr) {
		return false, false
	}
	for _, ex := range r.excludeRe {
		if ex.MatchString(matchStr) {
			return true, true // 命中任一 exclude，该规则被排除
		}
	}
	return true, false
}

// LogConfig 日志配置。
type LogConfig struct {
	// Level 日志级别：debug / info / warn / error（大小写不敏感；留空默认 info；
	// 非法值在 Validate 阶段报错，启动快速失败）。
	Level string `yaml:"level"`
	// ProgressInterval 流式透传进度日志的输出间隔（GET 路径目标流式回源期间每隔该
	// 间隔输出一条回源进度日志）：nil（未配置）默认 10s（DefaultProgressLogInterval）；
	// 显式 <=0 关闭进度日志（负数归一化为 0，Validate 不报错，风格同 cache.clean-interval）。
	ProgressInterval *Duration `yaml:"progress-interval"`
	// ProgressSummaryEnabled 活跃下载周期进度汇总开关（每 progress-summary-interval
	// 输出一次全局活跃下载视图，含客户端与异步预取两类下载）：nil（未配置）默认开启；
	// 显式 false 关闭（关闭后不启动汇总 goroutine，不输出任何汇总日志）。
	ProgressSummaryEnabled *bool `yaml:"progress-summary-enabled"`
	// ProgressSummaryInterval 活跃下载周期进度汇总的输出间隔：nil（未配置）默认 10s
	//（DefaultProgressSummaryInterval）；显式 <=0 关闭周期汇总（负数归一化为 0，Validate
	// 不报错，风格同 progress-interval）。与 progress-interval 的分工：前者是单条流的
	// 10s 节拍，本项是全局活跃下载的汇总视图（text 模式周期汇总与面板「汇总」块共用）。
	// 环境变量 PROXY_CACHE_PROGRESS_SUMMARY_INTERVAL 优先于本项（env > yaml，见
	// EnvProgressSummaryInterval 与 ApplyEnvOverrides）。
	ProgressSummaryInterval *Duration `yaml:"progress-summary-interval"`
	// Type 日志输出模式（环境变量 LOG_TYPE 优先于本项）：
	//   - text（默认）：逐条结构化文本，与旧版逐字节一致；
	//   - line：多行下载面板——每个活跃 docker 下载一块（客户端进度 / 代理进度 /
	//     轮询 / 分块远端 / 拼接游标），每轮末尾一个总总结块；
	//   - json：与 line 相同的数据，改为每块一行 JSON（JSONL），供 jq / 日志平台消费。
	Type string `yaml:"type"`
	// PanelInterval 下载面板的输出间隔（仅 type=line|json 生效）：nil（未配置）默认
	// 10s（DefaultLogPanelInterval，1.6.0 起从 30s 收紧）；显式 <=0 关闭面板（负数归一化
	// 为 0，Validate 不报错）。环境变量 PROXY_CACHE_LOG_PANEL_INTERVAL 优先于本项
	//（env > yaml，见 EnvLogPanelInterval 与 ApplyEnvOverrides）。
	PanelInterval *Duration `yaml:"panel-interval"`
}

// CacheConfig 全局缓存配置。
type CacheConfig struct {
	// Enabled 是否启用缓存。
	Enabled bool `yaml:"enabled"`
	// Path 缓存目录（默认 ./cache-data，命名避免与源码 cache/ 包目录混用）。
	Path string `yaml:"path"`
	// TTL 默认缓存时长（可被域名规则覆盖）：nil（未配置）按 30m 处理
	//（Default 预置、Validate 兜底）；显式 0 表示永不过期；负数为配置错误（Validate 拒绝）。
	TTL *Duration `yaml:"ttl"`
	// CleanInterval 后台过期清理扫描间隔，<=0 关闭。
	CleanInterval Duration `yaml:"clean-interval"`
}

// AdminConfig HTTP 管理命令配置（默认关闭；启用时必须配置足够强度的令牌）。
type AdminConfig struct {
	// Enabled 是否启用 HTTP 管理命令（默认 false）：关闭时管理路由一律返回 404，
	// 不暴露存在性，代理功能完全不变。
	Enabled bool `yaml:"enabled"`
	// Token 管理令牌（Authorization: Bearer <token>）；启用时必填且字符数（Unicode 字符，
	// 非字节数）不少于 16。
	// 支持环境变量 PROXY_CACHE_ADMIN_TOKEN 覆盖（环境变量优先于配置文件）。
	Token string `yaml:"token"`
	// AllowedCIDRs 可选来源 IP 白名单（CIDR 字符串数组，如 127.0.0.1/32、172.16.0.0/12）；
	// 为空表示不限制来源 IP（仍需令牌）；非空时只允许 TCP 对端 IP 落在任一 CIDR 内。
	// 不信任 X-Forwarded-For 等可伪造请求头。
	AllowedCIDRs []string `yaml:"allowed-cidrs"`
}

// Config 顶层配置结构，与 config.yaml 字段一一对应。
type Config struct {
	// Listen HTTP 服务监听地址，默认 0.0.0.0:8080。
	Listen string `yaml:"listen"`
	// Timeout 回源「无新增数据超时」的退化别名（旧字段，语义已变更）：
	// 仅当全局未配置 read-timeout 时，才作为全局生效的 read-timeout；
	// 不再是回源总超时（总超时用 http-timeout），也不再有任何默认值兜底（旧版为 60s）。
	// 未配置/0 = 不限制；负数为配置错误（Validate 拒绝）。
	Timeout Duration `yaml:"timeout"`
	// HTTPTimeout 全局单次上游尝试的总超时（语义同 DomainRule.HTTPTimeout）。
	// nil（未配置）= 不限制；负数为配置错误（Validate 拒绝）。
	HTTPTimeout *Duration `yaml:"http-timeout"`
	// ReadTimeout 全局「无新增数据超时」（语义同 DomainRule.ReadTimeout）。
	// nil（未配置）回落到全局 timeout（旧字段退化别名），仍无 = 不限制；
	// 负数为配置错误（Validate 拒绝）。
	ReadTimeout *Duration `yaml:"read-timeout"`
	// ConnectTimeout 全局建连超时（TCP 拨号 + TLS 握手共用）。
	// nil（未配置）= 不限制；负数为配置错误（Validate 拒绝）。
	ConnectTimeout *Duration `yaml:"connect-timeout"`
	// URLRedirectItemErrorRetry 全局单个候选失败后的原地立即重试次数。
	// nil（未配置）= 0（不重试）；负数为配置错误（Validate 拒绝）。
	URLRedirectItemErrorRetry *int `yaml:"url-redirect-item-error-retry"`
	// URLRedirectAllErrorRetry 全局「整轮候选全部失败」后的重试轮数。
	// nil（未配置）= 0（不重试）；负数为配置错误（Validate 拒绝）。
	URLRedirectAllErrorRetry *int `yaml:"url-redirect-all-error-retry"`
	// URLRedirectProbeTimeout 全局单次候选尝试的探测预算：从发出请求到「**最终响应头
	// 到达**（含 401 token dance 的第二次响应）」的时限，覆盖建连后的等待与 token dance
	// 全程；到期取消该次尝试并硬失败快切下一候选。响应头到达即停表——「首块 body 到达」
	// 不算进探测预算（现场 1ms.run 已回 206，却因还在等首块被判 probe-timeout 硬失败丢弃）；
	// 仅约束探测阶段：探测通过后的首块/body 读取（流式透传/缓冲排干）不受它约束，
	// 仍由 http-timeout（尝试总超时）与 read-timeout（无新增数据）负责；
	// 建连本身由 connect-timeout 负责。nil（未配置）= 缺省 5s；显式 0 = 不限制；
	// 负数为配置错误（Validate 拒绝）。注意未显式配置时，docker blob 目标改用更大的
	// 缺省 30s（DefaultBlobURLRedirectProbeTimeout，见 Options.CandidateProbeTimeoutFor）；
	// 本字段一旦显式配置（含显式 0）就对全部目标生效、不再套用 blob 缺省。
	URLRedirectProbeTimeout *Duration `yaml:"url-redirect-probe-timeout"`
	// URLRedirectHedgeDelay 全局候选阶梯竞速（hedge）的放行间隔：候选按 round-robin
	// 顺序起步，首个候选立即发出，之后每隔该间隔放行下一个候选并发探测（前一个不取消）；
	// 第一个通过成功判据的候选胜出，其余全部取消（context 取消，连接及时释放）。
	// 0 = 纯串行禁用竞速（上一候选出结果后才放行下一个）；负数为配置错误（Validate 拒绝）。
	URLRedirectHedgeDelay *Duration `yaml:"url-redirect-hedge-delay"`
	// URLRedirectSpeedAware 候选速度感知开关（实现见 proxy 包 candidatespeed.go）：
	// 开启时 selectCandidate 的放行顺序改为「按实测下载速率从高到低」，慢源自动降级；
	// 无评分候选（冷启动 / 样本不足 / 过 TTL）按「乐观先验」与当前最高分同档、靠
	// round-robin 轮换位置轮流优先——保证它们能被放行并攒够样本，避免「先凑够样本的源
	// 永久霸占第一位」；全部候选都有评分后自然收敛为按实测速率排序；
	// 评分输入只来自真实传输（commit 后主路径流式阶段的首窗口速率），绝不为测速额外预读
	// ——探测阶段多读 256KB 会把首字节推后数秒（65KB/s 的慢源要 4s），比排序收益更贵，
	// 且那段字节对胜者以外的候选只能丢弃。
	// nil（未配置）= 开启（DefaultURLRedirectSpeedAware）；显式 false = 完全恢复旧行为
	//（纯 round-robin、不记录样本、不熔断、不产生任何速度日志）。
	URLRedirectSpeedAware *bool `yaml:"url-redirect-speed-aware"`
	// URLRedirectSpeedTTL 速度评分有效期：样本超过该时长未更新即视为无评分（回到冷启动
	// 轮询顺序）。nil（未配置）= 10m（DefaultURLRedirectSpeedTTL）；<=0 = 关闭速度记忆；
	// 负数为配置错误（Validate 拒绝）。
	URLRedirectSpeedTTL *Duration `yaml:"url-redirect-speed-ttl"`
	// URLRedirectSpeedMinSamples 参与评分排序所需的最小样本数：样本不足按「无评分」处理
	// （保持 round-robin 冷启动顺序，不猜也不惩罚）。nil（未配置）= 3
	//（DefaultURLRedirectSpeedMinSamples）；显式 0/1 = 单个真实样本即可参与评分；
	// 负数为配置错误（Validate 拒绝）。
	URLRedirectSpeedMinSamples *int `yaml:"url-redirect-speed-min-samples"`
	// URLRedirectBreakerFailures 熔断阈值：某候选连续失败达到该次数即进入冷却期
	//（冷却期内排到候选顺序最后，但仍可尝试——路径目标没有直连回退，不能直接删候选）。
	// 任何成功立即清零连续失败计数并解除熔断。
	// nil（未配置）= 3（DefaultURLRedirectBreakerFailures）；<=0 = 关闭熔断；
	// 负数为配置错误（Validate 拒绝）。
	URLRedirectBreakerFailures *int `yaml:"url-redirect-breaker-failures"`
	// URLRedirectBreakerCooldown 熔断冷却时长：冷却结束自动解除并把连续失败计数清零
	// （重新给该源一轮机会，一次失败不会立刻再次熔断）。nil（未配置）= 10m
	//（DefaultURLRedirectBreakerCooldown）；<=0 = 关闭熔断；负数为配置错误。
	URLRedirectBreakerCooldown *Duration `yaml:"url-redirect-breaker-cooldown"`
	// SlowDownloadSpeed 全局慢速升级多源并发续传的判慢阈值（B/s）：流式回源的滑动窗口
	// 平均送出速率低于它判「过慢」，对（候选数>1 的）下载向全部其余候选并发发起 Range
	// 续传并有序合并。默认 1MB/s；显式 <=0 = 关闭整个特性；负数为配置错误（Validate 拒绝）。
	// 作用范围（两条通道共用本参数）：
	//   - docker 通道：**仅 type: docker 规则的流式回源生效**（规则没写 type: docker 时，
	//     规则级/全局的 slow-download-* 都不会启用，详见 DomainRule.SlowDownloadSpeed 的
	//     「⚠ 坑」说明）；
	//   - 完整 URL 通道（SlowDownloadURLTargets）：非 docker 规则的完整 URL 目标同样读取
	//     本参数——因此 <=0 会**连带关闭 web 补源**，只想关 docker 通道请按规则级覆盖。
	SlowDownloadSpeed *Bytes `yaml:"slow-download-speed"`
	// SlowDownloadWindow 全局判速滑动窗口时长：窗口满时按窗口平均送出速率判慢；
	// 默认 10s，启用时（生效 speed>0）小于 1s 被 Validate 钳制为 1s。
	SlowDownloadWindow *Duration `yaml:"slow-download-window"`
	// SlowDownloadMinRemaining 全局触发升级所需最小剩余字节数：剩余字节（已知总长 -
	// 已传）不足该值时不升级（尾巴太小没必要并发拉满）。默认 64MB；0 合法；
	// 负数为配置错误（Validate 拒绝）。
	SlowDownloadMinRemaining *Bytes `yaml:"slow-download-min-remaining"`
	// SlowDownloadMaxBehind 全局多源合并的剪枝阈值：合并中某源落后领先源超过该字节数
	// 即被关闭移除（收敛「每个源都拉满剩余区间自己的流」的带宽放大）。默认 8MB；
	// 启用时（生效 speed>0）必须 >0，Validate 拒绝。
	SlowDownloadMaxBehind *Bytes `yaml:"slow-download-max-behind"`
	// SlowDownloadURLTargets 大体积**完整 URL 目标**（GitHub release 资产等）的多源加速
	// 开关（实现见 proxy 包 urlmultisource.go / stream.go）：把原本只对 type=docker 路径
	// 目标生效的「慢速升级多源续传 + 时间驱动多源补充」扩展到大文件 web 回源。
	// 为什么默认开：GitHub release 资产是「单连接 + 上游限速」的典型，实测镜像站之间的
	// 吞吐差到 14 倍，单连接只能拿到其中一路；本项让慢了就换线/补源。
	// 生效条件（全部满足才补源，缺一即退回单路，行为与旧版一致）：GET + 完整 URL 目标 +
	// 非 docker 规则 + 上游声明的对象体积 ≥ slow-download-url-min-size + 候选数 ≥ 2 +
	// 上游声明支持 Range（`Accept-Ranges: bytes` 或本身就是 206）。
	// 安全性：只对「同一目标 URL 的多镜像候选」拼接，每个续传响应必须 206 且
	// Content-Range 起点/终点/对象总长与请求一致（见 validateURLResumeRange），
	// 不一致立即剪枝该源；写缓存前仍走既有 sha256/长度强校验。
	// nil（未配置）= 开启（DefaultSlowDownloadURLTargets）；显式 false = 完全恢复旧行为。
	SlowDownloadURLTargets *bool `yaml:"slow-download-url-targets"`
	// SlowDownloadURLMinSize 启用完整 URL 目标多源加速的最小对象体积（字节）。
	// 默认 32MB（DefaultSlowDownloadURLMinSize）；0 = 不设体积门槛；负数为配置错误。
	// 依据：多开一路源要付一次 TLS 建连（现场实测约 3.5s）与一次 Range 探测，小文件
	// 拼接的收益为负。体积只取上游响应声明（Content-Length / Content-Range 总长），
	// 声明不可知时不启用（绝不为测体积额外预读，见 proxy 包 candidatespeed.go 取舍说明）。
	SlowDownloadURLMinSize *Bytes `yaml:"slow-download-url-min-size"`
	// BlobConcurrencyInterval 时间驱动的单层 blob 多源并发补充间隔（实现见 proxy 包
	// slowdownload.go 与 stream.go / partial_resume.go）：单层 blob 下载（客户端主路径
	// 与半截续传执行方）每满该间隔且该层尚未下载完成，就向尚未加入合并的候选源并发
	// 发起 Range 续传（复用 slowMerger 有序合并），客户端全程无感、只做加法（不切换/
	// 不中断已在下载的源，下完前一直保持并发）。首次触发 = 该层下载开始后满该间隔仍未
	// 完成；之后每满该间隔再检查一次，全部候选都加入后保持现状直到完成。
	// 动机（线上真实故障）：1.32GiB 单层 blob，上游 200 响应**没有 Content-Length** →
	// slow-download-speed 判速升级被静默跳过（剩余量不可知永不触发），docker 客户端只有
	// 一路连接 ~53KB/s，19 分钟只下了 57.6MiB 后被上游 PROTOCOL_ERROR 掐断；断流后走
	// 半截续传路径，而续传路径当时不叠加多源升级 → 仍然只有单路。
	// 与 slow-download-speed 的关系：判速触发是「即时触发」（窗口平均速率低于阈值即升级），
	// 本项是「时间触发」（不问速率，满间隔就补充）；两者共用同一套「加入新源」逻辑与
	// 同一个慢速合并器，互不排斥（可以只用其一）。
	// 仅 type: docker 规则生效（与 slow-download-* 同一门控；非 docker 规则静默不生效）。
	// nil（未配置）= 5m（DefaultBlobConcurrencyInterval）；显式 0 = 关闭时间驱动补充
	//（此时仅判速触发仍可生效）；负数为配置错误（Validate 拒绝）。
	BlobConcurrencyInterval *Duration `yaml:"blob-concurrency-interval"`
	// ChunkedDownloadEnabled 真分片下载开关（实现见 proxy 包 chunkfetch.go / chunkmerge.go）：
	// 在**同一个胜出候选 URL 内**把剩余区间切成 K 段、K 条 Range 连接并发拉取，服务端按
	// 绝对偏移严格有序合并输出（无空洞、无重复）。适用前提（全部满足才启用）：GET +
	// 总长已知且 ≥ chunked-download-min-size + 上游声明支持 Range（206 或
	// `Accept-Ranges: bytes`）+ 已有胜出候选。启用后本流由分片调度器接管，
	// 与 slow-download-* / blob-concurrency-interval 的两套多源逻辑**互斥**（绝不并发
	// 拉同一段字节，日志 reason=chunked_mode_takeover 说明由分片模式接管）。
	// 默认开启（DefaultChunkedDownloadEnabled）：分片并发会放大上游请求数与带宽，但只有
	// 满足全部门槛时才接管（不满足即静默退回旧行为），且自适应增益不足会冻结加路；
	// 需要恢复旧行为时显式 false（全局或规则级）即可关闭。
	// nil（未配置）= 开启（DefaultChunkedDownloadEnabled）；显式 false = 关闭。
	ChunkedDownloadEnabled *bool `yaml:"chunked-download-enabled"`
	// ChunkedDownloadConcurrency 初始分片并发路数：默认 4（DefaultChunkedDownloadConcurrency），
	// 取值范围 [2, 40]（越界为配置错误，Validate 拒绝）；显式 0 = 沿用默认 4。
	// 多源分片模式下真实初始路数还会被「可用源数 × 单源在飞上限」收窄。
	// 依据本机实测：4 路 1.48 倍、8 路 1.56 倍（边际收益 5%），16 路同源出现 3/16 TLS
	// 建连失败、聚合速率反而下降。
	ChunkedDownloadConcurrency *int `yaml:"chunked-download-concurrency"`
	// ChunkedDownloadMaxConcurrency 自适应并发的上限：默认 16（DefaultChunkedDownloadMaxConcurrency），
	// 取值范围 [2, 40]，且不得小于 chunked-download-concurrency。
	// 多源分片模式下真实上限 = min(本值, 可用源数 × chunked-download-per-source)，
	// 自适应仍从初始路数开始加；单源在飞数绝不能超过 per-source。
	// **winner 模式**（只有胜者源，16 路会全压同一 URL）的实际生效上限仍钳到 8，与旧版
	// 默认 8 的行为一致（见 proxy 包 chunkmerge.go 的 chunkWinnerMaxLanes）。
	ChunkedDownloadMaxConcurrency *int `yaml:"chunked-download-max-concurrency"`
	// ChunkedDownloadMinSize 启用分片下载的最小对象体积（字节）：默认 64MB
	//（DefaultChunkedDownloadMinSize）；显式 0 = 不设体积门槛；负数为配置错误。
	// 依据：分片要额外付 K-1 次 TLS 建连（现场实测约 3.5s/次）与 K-1 次 Range 请求，
	// 小文件切片的收益为负。体积只取上游响应声明（Content-Length / Content-Range 总长
	// 或 manifest layer size 兜底），绝不为判体积额外预读。
	ChunkedDownloadMinSize *Bytes `yaml:"chunked-download-min-size"`
	// ChunkedDownloadAdaptive 自适应并发开关：默认 true（DefaultChunkedDownloadAdaptive）。
	// 算法（见 proxy 包 chunkfetch.go 的 chunkAdaptive）：按 2s 滑动窗口比较「加一路后的
	// 聚合吞吐增益」——连续两个窗口增益低于 10% 则不再加路（冻结）；窗口内出现失败/TLS
	// 错误回退一路并进入冷却（有迟滞防震荡）。下限 2 路、上限 max-concurrency
	//（且不超过「可用源数 × per-source」）。显式 false = 固定初始路数（不增不减）。
	ChunkedDownloadAdaptive *bool `yaml:"chunked-download-adaptive"`
	// ChunkedDownloadSources 分片来源模式：multi（默认——多源分片：预探测按实测吞吐收敛
	// 源池后，分片分配到不同候选源，单源在飞不超过 chunked-download-per-source）/
	// winner（旧行为——全部分片打同一个胜出候选 URL）。nil（未配置）= multi。
	// 实测不同镜像源差异极大（558MB 层：daocloud 8 路同源约 86KB/s、1panel 单路约
	// 250-300KB/s、kspeeder 冷读约 470KB/s），multi 才能叠加吞吐；2026-12-11 进一步实测
	// 「源池里混入慢源会被有序输出的头阻塞放大」，因此 multi 默认还会按预探测吞吐收敛。
	ChunkedDownloadSources *string `yaml:"chunked-download-sources"`
	// ChunkedDownloadMaxSources 多源分片源池按实测吞吐收敛后的源数上限：默认 3
	//（DefaultChunkedDownloadMaxSources），允许 [1, 8]。
	// 预探测全部完成后，按 probeBps 从高到低只保留前 N 个非胜者源（胜者源始终保留、不占
	// 这 N 个名额），并把吞吐低于「最快源 50%」的源直接剔除；被剔除源上尚未收满的分片
	// 从已收字节（received）续拉给快源，绝不重放。11 个候选中通常只留 3 个可用快源。
	ChunkedDownloadMaxSources *int `yaml:"chunked-download-max-sources"`
	// ChunkedDownloadShardSize 常规分片大小（字节）：nil / 0 = 自动档
	//（旧路径 <1GB 用 4MB、<4GB 用 8MB、<16GB 用 16MB、≥16GB 用 32MB；见 AutoChunkShardSize）；
	// 显式值必须落在 [3MB, 100MB]（越界启动报错，避免把对象切得过碎或单片过大）。
	ChunkedDownloadShardSize *Bytes `yaml:"chunked-download-shard-size"`
	// ChunkedDownloadFirstShardSize 首分片大小（字节）：默认 3MB
	//（DefaultChunkedDownloadFirstShardSize）。首片仍优先接管胜者既有连接以最快出首字节；
	// 显式值必须落在 [3MB, 100MB]。
	ChunkedDownloadFirstShardSize *Bytes `yaml:"chunked-download-first-shard-size"`
	// ChunkedDownloadPerSource 单个源最多同时在飞的分片数：默认 1
	//（DefaultChunkedDownloadPerSource），允许 1-4。实测把多路压在同一镜像源上会互相
	// 拖慢，单源默认 1、最多 2 为宜；全局真实并发上限还会被「源数 × 本值」收窄。
	ChunkedDownloadPerSource *int `yaml:"chunked-download-per-source"`
	// ChunkedDownloadShardRace 分片竞速（竞速策略A）开关：默认 false。
	// 开启后首分片在主源之外再起 1 个备源并行拉同一区间，先推进到片内 5% 或先完成的
	// 保留，另一个立即取消（重复流量只计入带宽，不写缓存，只以先到者为准）。
	ChunkedDownloadShardRace *bool `yaml:"chunked-download-shard-race"`
	// ChunkedDownloadRangeProbe Range 探测开关：默认 true。
	// 不再只信 Accept-Ranges：胜出响应未声明 Range 时允许分片调度器用一条
	// `Range: bytes=start-end` 实测——返回 206 + 合法 Content-Range 才用该源，返回 200
	// 则把该源标记为不支持 Range 并换源/退回单流（实测 1panel 不返回 Accept-Ranges
	// 但对 Range 正确回 206，旧门控会把它挡在分片之外）。
	ChunkedDownloadRangeProbe *bool `yaml:"chunked-download-range-probe"`
	// ChunkedDownloadFastPerSource 快层单源在飞分片上限（P0-4）：默认 4
	//（DefaultChunkedDownloadFastPerSource），允许 [1, 8]；显式 0 = 沿用默认 4。
	// 快/慢分层后：快层用它（放大并发，修 multi「3 源 × per-source=1 = 3 路」的天花板），
	// 慢层仍用 chunked-download-per-source（默认 1，硬钉）。
	ChunkedDownloadFastPerSource *int `yaml:"chunked-download-fast-per-source"`
	// ChunkedDownloadSlowTierEnabled 慢层总开关（P0-4）：默认 false。
	// 慢源只在「快层饱和 + 进程账本有余票 + 非首片 + 非游标片 + 慢源自身 ≥64KB/s」时放行；
	// 关闭时慢源保留在池里但不派片（容量不计），行为等价于旧的 slow_probe 剔除。
	ChunkedDownloadSlowTierEnabled *bool `yaml:"chunked-download-slow-tier-enabled"`
	// ChunkedDownloadSlowTierMaxLanes 慢层总在飞上限：默认 2，允许 [0, 8]；0 = 沿用默认 2
	// （关闭慢层请用 chunked-download-slow-tier-enabled: false）。
	ChunkedDownloadSlowTierMaxLanes *int `yaml:"chunked-download-slow-tier-max-lanes"`
	// ChunkedDownloadMaxInflight 进程级在飞分片总数上限（P0-3）：默认 40
	//（DefaultChunkedDownloadMaxInflight，手工记录「最大并发分片数 ≤40」）；0 = 只记账
	// 不限制（回滚阶梯的一级）；负数为配置错误。进程级全局配置，无规则级覆盖；
	// 可用 env PROXY_CACHE_CHUNK_MAX_INFLIGHT 覆盖（env > 本配置 > 默认）。
	ChunkedDownloadMaxInflight *int `yaml:"chunked-download-max-inflight"`
	// ChunkedDownloadWorkStealing work-stealing 新调度模式总开关（实现见 proxy 包
	// chunkws.go / chunkverify.go / chunktailrace.go）：默认 false（关闭，完全保持既有
	// 分片调度行为）。开启后在真分片下载（chunked-download-enabled=true）基础上启用
	// 「块任务队列 + worker 本地窗口 + 空闲 worker 窃取 + 后台校验线程池 + 尾部竞速 +
	// 内存稀疏块位图」；复用既有源池/206 严格校验/跨源 guard/40 在飞账本/慢分片看门狗/
	// 断开即停/整文件 sha256+长度强校验等红线。nil（未配置）= 关闭。
	ChunkedDownloadWorkStealing *bool `yaml:"chunked-download-work-stealing"`
	// ChunkedDownloadBlockSize work-stealing 模式块大小（字节）：默认 512KB
	//（DefaultChunkedDownloadBlockSize，参考 down 0.1.4）；0 = 默认；非 0 必须在
	// [64KB, 100MB]（可调大适配生产 34MB/8 路链路）。仅在 work-stealing 开启时生效。
	ChunkedDownloadBlockSize *Bytes `yaml:"chunked-download-block-size"`
	// ChunkedDownloadVerifyEnabled work-stealing 后台校验线程池开关：默认 true
	//（DefaultChunkedDownloadVerifyEnabled；仅在 work-stealing 开启时生效）。显式 false
	// = 不做后台块级校验，仍由写缓存前整文件 sha256+长度强校验兜底。
	ChunkedDownloadVerifyEnabled *bool `yaml:"chunked-download-verify-enabled"`
	// ChunkedDownloadVerifyThreads 后台校验线程池线程数：默认 2
	//（DefaultChunkedDownloadVerifyThreads），允许 [1, 4]（参考 down_verify 1~4 线程）；
	// 0 = 默认。仅在 work-stealing 开启时生效。
	ChunkedDownloadVerifyThreads *int `yaml:"chunked-download-verify-threads"`
	// ChunkedDownloadVerifyBlockSize 物理校验块大小（字节）：默认 1MB
	//（DefaultChunkedDownloadVerifyBlockSize，参考 down_verify）；0 = 默认；非 0 必须在
	// [64KB, 100MB]。用于把下载块切成不超过该大小的校验单元（结构/偏移/自定义 VerifyFunc
	// /可信块摘要校验均按单元执行）。
	ChunkedDownloadVerifyBlockSize *Bytes `yaml:"chunked-download-verify-block-size"`
	// ChunkedDownloadTailRaceEnabled 尾部竞速开关：默认 true（仅在 work-stealing 开启时
	// 生效）；末尾 N 块由多个源并发拉取，先通过校验者胜出，落败路立即取消且不写缓存，
	// 重复流量计入 netRecv/账本。显式 false = 关闭（回落普通尾块拉取）。
	ChunkedDownloadTailRaceEnabled *bool `yaml:"chunked-download-tail-race-enabled"`
	// ChunkedDownloadTailRaceBlocks 尾部竞速参与的末尾块数：默认 2，允许 [1, 8]；
	// 0 = 默认。仅在 work-stealing 开启时生效。
	ChunkedDownloadTailRaceBlocks *int `yaml:"chunked-download-tail-race-blocks"`
	// 多源分片 + A/B 分层 + 竞速策略A（默认总开关 false：关闭时完全保持旧路径）
	ChunkedDownloadMultiSourceAB        *bool     `yaml:"chunked-download-multi-source-ab"`
	ChunkedDownloadMultiSourceShard     *bool     `yaml:"chunked-download-multi-source-shard"`
	ChunkedDownloadABScheduling         *bool     `yaml:"chunked-download-ab-scheduling"`
	ChunkedDownloadFirstShardFastpath   *bool     `yaml:"chunked-download-first-shard-fastpath"`
	ChunkedDownloadRaceStrategyAEnabled *bool     `yaml:"chunked-download-race-strategy-a-enabled"`
	ChunkedDownloadASlowResliceEnabled  *bool     `yaml:"chunked-download-a-slow-reslice-enabled"`
	ChunkedDownloadBShardEnabled        *bool     `yaml:"chunked-download-b-shard-enabled"`
	ChunkedDownloadFirstRaceGateBytes   *Bytes    `yaml:"chunked-download-first-race-gate-bytes"`
	ChunkedDownloadFirstRaceGateTimeout *Duration `yaml:"chunked-download-first-race-gate-timeout"`
	ChunkedDownloadRaceStrategyARatio   *float64  `yaml:"chunked-download-race-strategy-a-ratio"`
	ChunkedDownloadRaceSources          *int      `yaml:"chunked-download-race-sources"`
	ChunkedDownloadASlowRatio           *float64  `yaml:"chunked-download-a-slow-ratio"`
	ChunkedDownloadASevereRatio         *float64  `yaml:"chunked-download-a-severe-ratio"`
	ChunkedDownloadASlowShareNormalize  *bool     `yaml:"chunked-download-a-slow-share-normalize"`
	ChunkedDownloadAvgSamples           *int      `yaml:"chunked-download-avg-samples"`
	ChunkedDownloadAvgWindow            *Duration `yaml:"chunked-download-avg-window"`
	ChunkedDownloadSlowForecast         *Duration `yaml:"chunked-download-slow-forecast"`
	ChunkedDownloadMaxReslice           *int      `yaml:"chunked-download-max-reslice"`
	ChunkedDownloadResliceMinInterval   *Duration `yaml:"chunked-download-reslice-min-interval"`
	ChunkedDownloadBGateRatio           *float64  `yaml:"chunked-download-b-gate-ratio"`
	ChunkedDownloadBGateHysteresis      *Duration `yaml:"chunked-download-b-gate-hysteresis"`
	ChunkedDownloadBResumeTTL           *Duration `yaml:"chunked-download-b-resume-ttl"`
	// 进程级（无规则级）：A 保底票数、B 上限、全局限速（bytes/s，0 = 不限速）与 burst
	ChunkedDownloadAFloor               *int   `yaml:"chunked-download-a-floor"`
	ChunkedDownloadBMax                 *int   `yaml:"chunked-download-b-max-inflight"`
	ChunkedDownloadGlobalRateLimit      *Bytes `yaml:"chunked-download-global-rate-limit"`
	ChunkedDownloadGlobalRateLimitBurst *Bytes `yaml:"chunked-download-global-rate-limit-burst"`
	// 进程级（无规则级）：收尾块分表明细模式（full/sampled/off，默认 sampled）与折叠
	// 阈值（默认 16，仅 sampled 生效；0 = 不折叠全列）。实现见 proxy/panel_chunk.go
	//（多源分片 AB 层分片策略面板，总开关 chunked-download-multi-source-ab 开启时输出）。
	ChunkedDownloadPanelShardTableMode      *string `yaml:"chunked-download-panel-shard-table-mode"`
	ChunkedDownloadPanelShardTableFoldLimit *int    `yaml:"chunked-download-panel-shard-table-fold-limit"`
	// DockerPrefetchEnabled docker 镜像 layer 异步预取开关（manifest 驱动，实现见 proxy
	// 包 prefetch.go）：识别出「路径目标 GET /v2/<name>/manifests/<ref> 回源成功（HTTP 200
	// 已写入缓存）且响应为单平台 image manifest」后，异步预取该镜像其余 layer blob 写入
	// 缓存——docker daemon 默认 max-concurrent-downloads=3 逐层下载慢，预取后客户端后续
	// blob 请求直接命中。HEAD / 206(Range) / 多平台 manifest list 与 OCI index 不触发；
	// 预取失败只记日志、绝不影响客户端请求。nil（未配置）= 开启（默认开）；显式 false 关闭。
	// 全局配置，无规则级覆盖。
	DockerPrefetchEnabled *bool `yaml:"docker-prefetch-enabled"`
	// DockerPrefetchConcurrency docker 层预取的 Server 级并发数上限（全部预取共享一个
	// 信号量）：nil（未配置）= 4（DefaultDockerPrefetchConcurrency）；显式 <=0 为配置错误
	//（Validate 拒绝——关闭预取请配置 docker-prefetch-enabled: false，两者语义分离）。
	// 全局配置，无规则级覆盖。
	DockerPrefetchConcurrency *int `yaml:"docker-prefetch-concurrency"`
	// DockerPartialResumeEnabled docker blob 半截保留与无感续传开关（实现见 proxy 包
	// partial_resume.go）：blob（/v2/<name>/blobs/<digest>）流式下载（客户端主路径与预取
	// 路径）中断/失败时，把已下载前缀保留为缓存目录内的半截文件（.part-<缓存key>，文件
	// 大小即已下载字节数）；客户端无 Range 完整 GET 撞上「正式缓存 MISS + 半截文件存在」
	// 时，续传执行方按候选轮询向任一候选发 `Range: bytes=<已存字节>-`（blob 按 digest
	// 寻址内容不可变，任意候选同 digest 内容一致，续传可从任意候选续），对客户端回一次
	// 完整 200（本地前缀回放 + 上游剩余实时拼接），docker 客户端无需支持 Range、完全
	// 无感知。manifest 会变不适用（仅 blob 启用）；带 Range 的请求维持既有 206 透传不写
	// 缓存；上游对 Range 不回 206 时安全降级走既有全量回源。nil（未配置）= 开启（默认
	// 开）；显式 false 关闭。全局配置，无规则级覆盖。
	DockerPartialResumeEnabled *bool `yaml:"docker-partial-resume-enabled"`
	// DockerResumeClientGoneGrace docker blob 半截续传「客户端断开宽限终止」的宽限时长
	//（实现见 proxy 包 partial_resume.go）：续传执行方向客户端写响应体失败（docker 已
	// 断开）且在途条目无搭车订阅者时启动本宽限计时——到期仍无订阅者则终止上游读取、
	// 保留半截（进度不回退）、移除在途条目，不再「继续读完只填缓存」长时间占用上游带宽；
	// 宽限期内新订阅者搭车则继续拉（订阅者还要收增量），断开时已有订阅者直接维持现状
	//（不宽限）。语义分工：仅作用于客户端驱动的续传执行方（source=resume）；客户端主
	// 路径是断开即停（b251149，立即终止）；异步预取（source=prefetch）无客户端概念，
	// 保持「继续填缓存」语义不变，绝不受本项影响。nil（未配置）= 缺省 2s
	//（DefaultDockerResumeClientGoneGrace）；显式 <=0 = 关闭宽限终止（完全恢复旧语义）。
	// 全局配置，无规则级覆盖。
	DockerResumeClientGoneGrace *Duration `yaml:"docker-resume-client-gone-grace"`
	// DockerMultiSourceEnabled docker 可变目标（tag manifest / referrers / tags list）
	// 多源并发回源与合并开关（实现见 proxy 包 docker_multisource.go）：可变目标 BYPASS
	// 回源时并发请求全部 url-redirect 候选源（成功判据与顺序管线相同），tags/list 合并
	// 各源 tags（并集去重、字典序排序），referrers/<digest> 合并 descriptors（按
	// mediaType+digest 去重），manifests/<tag> 按各成功源的 Docker-Content-Digest 取多数
	// 共识（平票取最快成功者，HEAD 与 GET 同策略）——解决镜像站之间同步快慢不一导致
	// 先命中源拿到旧数据（漏 tag / 旧 digest）的问题。manifest 摘要共识后无需再做源
	// pin：blob 按 digest 寻址、内容不可变，共识摘要确定后任意源的同 digest 内容一致。
	// 边界：tags/list 带分页参数（?n= / ?last=）不做合并（跨源页码语义不一致）；候选数
	// <2 不启用；其余 BYPASS（request-range / request-no-cache / cache-disabled 等）维持
	// 既有顺序管线；全部源失败退回既有顺序管线（继承其 4xx 透传 / 502 语义）；并发上限
	// 8、每候选超时复用现有候选级配置。nil（未配置）= 开启（默认开）；显式 false 关闭。
	// 全局配置，无规则级覆盖。
	DockerMultiSourceEnabled *bool `yaml:"docker-multi-source-enabled"`
	// HTTPProxy 全局上游代理（http/https/socks5 地址，如 http://127.0.0.1:7890），空串表示直连。
	HTTPProxy string `yaml:"http-proxy"`
	// SuccessCheck url-redirect 候选成功判据：status 或 content（默认 content）。
	SuccessCheck string `yaml:"success-check"`
	// FallbackDirect url-redirect 候选全部失败后是否回退直连原始 URL（默认 true）。
	// 指针用于区分「未配置」与「显式配置 false」。
	FallbackDirect *bool `yaml:"fallback-direct"`
	// InsecureSkipVerify 全局「忽略 TLS 证书校验」（默认 false）：
	// 三级优先级（高 → 低）：url-redirect 候选对象 insecure-skip-verify >
	// 域名规则 insecure-skip-verify > 本全局值（解析链路见 ResolveOptions 与
	// Options.CandidateInsecureSkipVerify）。
	// 生效范围：该路径上的所有上游连接——url-redirect 候选、fallback 直连/直连透传、
	// 30x 重定向目标（如 1ms.run → cloudfront）、token dance 的取 token 与带 token 重试。
	// 安全代价：跳过证书校验等于放弃对上游的服务端身份验证与防中间人/窃听保护
	//（连接仍加密，但无法确认对端身份）；典型场景是内网自签证书或镜像站证书链不全
	//（如候选报 `tls: failed to verify certificate: x509: certificate signed by unknown authority`，
	// 每轮候选探测全部烧在证书错误上）。建议默认关闭，仅对个别候选/规则精确开启。
	InsecureSkipVerify bool `yaml:"insecure-skip-verify"`
	// URLRedirect 全局 url-redirect 候选对象列表（如 {template: https://gh-proxy.com/$1}，
	// 对象字段与三级 insecure 优先级见 URLRedirectItem）。
	URLRedirect []URLRedirectItem `yaml:"url-redirect"`
	// Cache 全局缓存配置。
	Cache CacheConfig `yaml:"cache"`
	// Log 日志配置（level / progress-interval）。
	Log LogConfig `yaml:"log"`
	// Admin HTTP 管理命令配置（默认关闭；启用需要令牌，详见 docs/命令.md）。
	Admin AdminConfig `yaml:"admin"`
	// DomainRules 域名/URL 规则列表（自上而下第一条命中生效）。
	DomainRules []DomainRule `yaml:"domain-rules"`
	// AllowList 允许列表（正则）；非空时为白名单模式，未命中的目标一律拒绝。
	AllowList []string `yaml:"allow-list"`
	// DenyList 拒绝列表（正则）；命中即拒绝。
	DenyList []string `yaml:"deny-list"`

	// logLevel 是 log.level 归一化后的生效级别（Validate 阶段填充，不参与 YAML 解析），
	// 经 LogLevel() 访问器读取。
	logLevel slog.Level
	// allow / deny 是两个列表编译后的正则（Validate 阶段填充）。
	allow []*regexp.Regexp
	deny  []*regexp.Regexp
	// envOverrides 是环境变量覆盖层（Load 阶段解析，ResolveOptions 末尾应用）。
	// 不参与 YAML 解析、不写入配置文件——因此规则级配置无法盖掉 env（env 优先级最高）。
	envOverrides chunkEnvOverrides
	// abEnv 是 A/B 多源分片新配置的环境变量覆盖层（ResolveOptions 末尾应用）。
	abEnv abEnvOverrides
}

// Options 是单次请求最终生效的配置（全局默认叠加命中的域名规则覆盖项）。
type Options struct {
	// Rule 命中的域名规则标识（未命中为空串，仅用于日志/观测）。
	Rule string
	// CacheEnabled 该请求是否启用缓存。
	CacheEnabled bool
	// CacheTTL 该请求的缓存时长（0 = 永不过期；负数已被 Validate 拦截）。
	CacheTTL time.Duration
	// CachePath 该请求读写缓存使用的目录（规则可配独立目录；未配置沿用全局 cache.path）。
	CachePath string
	// CacheCleanInterval 该请求生效的缓存后台清理扫描间隔（<=0 表示关闭后台清理）。
	CacheCleanInterval time.Duration
	// HTTPProxy 该请求回源使用的上游代理（空串表示直连）。
	HTTPProxy string
	// InsecureSkipVerify 该请求生效的「忽略 TLS 证书校验」：规则显式值 ?? 全局值
	//（ResolveOptions 解析）。作用于直连回退 / 完整 URL 直连透传路径；
	// 候选路径按候选对象生效值另行解析（见 CandidateInsecureSkipVerify）。
	InsecureSkipVerify bool
	// Auth 该请求生效的规则级上游凭据（token dance 缺省凭据；nil = 规则未配置）：
	// 仅规则级（无全局级），候选路径按候选对象生效值另行解析（见 CandidateAuth——
	// 候选显式 auth > 本字段）。
	Auth *CandidateAuth
	// URLRedirect 该请求生效的 url-redirect 候选对象列表。
	URLRedirect []URLRedirectItem
	// SuccessCheck 该请求生效的成功判据（status / content）。
	SuccessCheck string
	// FallbackDirect 候选全部失败后是否回退直连。
	FallbackDirect bool
	// HTTPTimeout 单次上游尝试的总超时（0 = 不限制）：覆盖建连 + 响应头 + 完整读
	// body + 401 后 token dance 及其带 token 重试，按每次尝试独立计时。
	HTTPTimeout time.Duration
	// ReadTimeout 该请求生效的「无新增数据超时」（0 = 不限制）：
	// rule.read-timeout > rule.timeout > global.read-timeout > global.timeout 的最终结果。
	ReadTimeout time.Duration
	// ConnectTimeout 该请求的建连超时（TCP 拨号 + TLS 握手共用；0 = 不限制）。
	ConnectTimeout time.Duration
	// URLRedirectItemErrorRetry 单个候选失败后的原地立即重试次数（0 = 不重试，
	// 总尝试 = 1+N）。
	URLRedirectItemErrorRetry int
	// URLRedirectAllErrorRetry 「整轮候选全部失败」后的重试轮数（0 = 不重试，
	// 总轮数 = 1+N；重试轮沿用同一候选顺序）。
	URLRedirectAllErrorRetry int
	// URLRedirectProbeTimeout 单次候选尝试的探测预算（0 = 不限制）：从发出请求到
	//「**最终响应头到达**（含 token dance 的第二次响应）」的时限，到期取消该次尝试并
	// 硬失败快切下一候选。响应头到达即停表——「首块 body 到达」不算进探测预算（现场
	// 1ms.run 已回 206 却因等首块被判 probe-timeout 硬失败丢弃），后续首块/body 读取由
	// read-timeout 与 http-timeout 兜底；仅约束探测阶段。
	URLRedirectProbeTimeout time.Duration
	// URLRedirectProbeTimeoutExplicit 探测预算是否在候选级/规则级/全局被**显式配置**过
	//（ResolveOptions 填充，仅供 proxy 层判定「未配置时可否套用 blob 缺省」）：
	// false 时 docker blob 目标可用更大的 DefaultBlobURLRedirectProbeTimeout，
	// true 时上面 URLRedirectProbeTimeout 的原值（含显式 0 = 不限制）一律优先。
	URLRedirectProbeTimeoutExplicit bool
	// URLRedirectHedgeDelay 候选阶梯竞速的放行间隔（0 = 纯串行禁用竞速）：
	// 首个候选立即发出，之后每隔该间隔放行下一个候选并发探测（前一个不取消），
	// 第一个通过成功判据的候选胜出，其余全部取消。
	URLRedirectHedgeDelay time.Duration
	// ProgressLogInterval 流式透传进度日志的输出间隔（<=0 关闭进度日志；未配置默认 10s）：
	// GET 路径目标流式回源期间每隔该间隔输出一条回源进度日志（已传字节数/百分比/速率等），
	// 便于观测 docker pull 大 blob 这类长耗时流式传输的回源进度。
	ProgressLogInterval time.Duration
	// RuleType 生效规则的 type 归一化值（空串 = 未命中规则或规则未配置 type 过滤）：
	// 供慢速升级多源并发续传做类型门控（仅 RuleTypeDocker 的流式回源启用）。
	RuleType string
	// SlowDownloadSpeed 慢速升级多源并发续传的判慢阈值（B/s）：<=0 = 关闭整个特性；
	// 规则显式 ?? 全局（ResolveOptions 解析）。仅 type=docker 规则生效。
	SlowDownloadSpeed int64
	// SlowDownloadWindow 判速滑动窗口时长（启用时经 Validate 保证 >=1s）。
	SlowDownloadWindow time.Duration
	// SlowDownloadMinRemaining 触发升级所需最小剩余字节数（0 = 不设剩余量门槛）。
	SlowDownloadMinRemaining int64
	// SlowDownloadMaxBehind 多源合并的剪枝阈值（落后超过该字节数的源被剪枝关闭）。
	SlowDownloadMaxBehind int64
	// BlobConcurrencyInterval 时间驱动的单层 blob 多源并发补充间隔（实现见 proxy 包
	// slowdownload.go）：<=0 = 关闭时间驱动补充（判速触发仍独立生效）；0 < 值 < 1s 经
	// Validate 钳制为 1s；规则显式 ?? 全局（ResolveOptions 解析）。
	// 仅 type=docker 规则生效（与 SlowDownloadSpeed 同一门控）。
	BlobConcurrencyInterval time.Duration
	// URLRedirectSpeedAware 该请求是否启用候选速度感知（规则显式 ?? 全局）：
	// false = 候选按纯 round-robin 轮换（旧行为），不记录样本、不熔断。
	URLRedirectSpeedAware bool
	// URLRedirectSpeedTTL 速度评分有效期（<=0 = 评分不可用，见 DefaultURLRedirectSpeedTTL）。
	URLRedirectSpeedTTL time.Duration
	// URLRedirectSpeedMinSamples 参与评分排序所需的最小样本数（<=1 = 单个样本即可）。
	URLRedirectSpeedMinSamples int
	// URLRedirectBreakerFailures 熔断的连续失败阈值（<=0 = 关闭熔断）。
	URLRedirectBreakerFailures int
	// URLRedirectBreakerCooldown 熔断冷却时长（<=0 = 关闭熔断）。
	URLRedirectBreakerCooldown time.Duration
	// SlowDownloadURLTargets 是否对大体积完整 URL 目标启用多源加速（规则显式 ?? 全局）：
	// false = 完整 URL 目标维持旧行为（整包缓冲回放、绝不补源）。
	SlowDownloadURLTargets bool
	// SlowDownloadURLMinSize 完整 URL 目标多源加速的最小对象体积（0 = 不设门槛）。
	SlowDownloadURLMinSize int64
	// ChunkedDownloadEnabled 该请求是否启用真分片下载（规则显式 ?? 全局；缺省开启）：
	// false = 完全维持旧行为（单流，或既有慢速升级/时间驱动多源补充）。
	// 启用后本流由分片调度器接管，两套多源逻辑一律不启用（互斥，见 proxy 包
	// chunkfetch.go 的 resolveChunkedDownload 与 stream.go 的门控）。
	ChunkedDownloadEnabled bool
	// ChunkedDownloadConcurrency 初始分片并发路数（已钳制到 [2, ChunkedDownloadMaxConcurrency]）。
	ChunkedDownloadConcurrency int
	// ChunkedDownloadMaxConcurrency 自适应并发的上限（[2, 40]；>= ChunkedDownloadConcurrency；
	// 多源分片模式下真实上限还会被「可用源数 × 单源在飞上限」收窄）。
	ChunkedDownloadMaxConcurrency int
	// ChunkedDownloadMinSize 启用分片下载的最小对象体积（0 = 不设门槛）。
	ChunkedDownloadMinSize int64
	// ChunkedDownloadAdaptive 是否启用自适应并发（false = 固定 ChunkedDownloadConcurrency 路）。
	ChunkedDownloadAdaptive bool
	// ChunkedDownloadSources 分片来源模式：multi（默认，多源分片）/ winner（旧行为）。
	ChunkedDownloadSources string
	// ChunkedDownloadMaxSources 多源分片源池按实测吞吐收敛后的源数上限（[1, 8]，
	// 默认 3；胜者源始终保留、不占这 N 个名额）。
	ChunkedDownloadMaxSources int
	// ChunkedDownloadShardSize 常规分片大小（0 = 自动档，按对象总长解析；否则已钳制到
	// [3MB, 100MB]）。
	ChunkedDownloadShardSize int64
	// ChunkedDownloadFirstShardSize 首分片大小（默认 3MB，已钳制到 [3MB, 100MB]）。
	ChunkedDownloadFirstShardSize int64
	// ChunkedDownloadPerSource 慢层单源在飞分片上限（[1, 4]，默认 1）。
	ChunkedDownloadPerSource int
	// ChunkedDownloadFastPerSource 快层单源在飞分片上限（[1, 8]，默认 4；P0-4）。
	// multi 模式容量 = 快层源数 × 本值（+ 慢层容量），修「3 源 × 1 = 3 路」的天花板。
	ChunkedDownloadFastPerSource int
	// ChunkedDownloadSlowTierEnabled 慢层总开关（默认 false；P0-4）。
	ChunkedDownloadSlowTierEnabled bool
	// ChunkedDownloadSlowTierMaxLanes 慢层总在飞上限（默认 2；P0-4）。
	ChunkedDownloadSlowTierMaxLanes int
	// ChunkedDownloadMaxInflight 进程级在飞分片上限生效值（默认 40；0 = 只记账不限制）。
	// 进程级配置：真正生效点由 main 在启动时调用 proxy.ConfigureChunkQuota 设置一次。
	ChunkedDownloadMaxInflight int
	// ChunkedDownloadShardRace 是否启用首分片竞速（竞速策略A，默认 false）。
	ChunkedDownloadShardRace bool
	// ChunkedDownloadRangeProbe 是否启用 Range 探测（默认 true）。
	ChunkedDownloadRangeProbe bool
	// ChunkedDownloadWorkStealing 是否启用 work-stealing 新调度模式（默认 false）。
	ChunkedDownloadWorkStealing bool
	// ChunkedDownloadBlockSize work-stealing 块大小（默认 512KB；[64KB,100MB]）。
	ChunkedDownloadBlockSize int64
	// ChunkedDownloadVerifyEnabled work-stealing 后台校验池开关（默认 true）。
	ChunkedDownloadVerifyEnabled bool
	// ChunkedDownloadVerifyThreads 后台校验线程数（默认 2；[1,4]）。
	ChunkedDownloadVerifyThreads int
	// ChunkedDownloadVerifyBlockSize 物理校验块大小（默认 1MB；[64KB,100MB]）。
	ChunkedDownloadVerifyBlockSize int64
	// ChunkedDownloadTailRaceEnabled 尾部竞速开关（默认 true，仅 work-stealing 生效）。
	ChunkedDownloadTailRaceEnabled bool
	// ChunkedDownloadTailRaceBlocks 尾部竞速参与的末尾块数（默认 2；[1,8]）。
	ChunkedDownloadTailRaceBlocks int
	// ---- 多源分片 + A/B 分层 + 竞速策略A（总开关默认 false） ----
	// ChunkedDownloadMultiSourceAB 新功能总开关（默认 false；关闭时走旧路径）。
	ChunkedDownloadMultiSourceAB bool
	// ChunkedDownloadMultiSourceShard 多源分片并发子开关（默认 true，仅总开关开时生效）。
	ChunkedDownloadMultiSourceShard bool
	// ChunkedDownloadABScheduling A/B 分层调度子开关（默认 true）。
	ChunkedDownloadABScheduling bool
	// ChunkedDownloadFirstShardFastpath 首个 A 首片快速路径子开关（默认 true）。
	ChunkedDownloadFirstShardFastpath bool
	// ChunkedDownloadRaceStrategyAEnabled 分片内竞速策略A子开关（默认 true）。
	ChunkedDownloadRaceStrategyAEnabled bool
	// ChunkedDownloadASlowResliceEnabled A 级卡顿再分片子开关（默认 true）。
	ChunkedDownloadASlowResliceEnabled bool
	// ChunkedDownloadBShardEnabled B 级走分片引擎子开关（默认 true）。
	ChunkedDownloadBShardEnabled bool
	// ChunkedDownloadFirstRaceGateBytes 首片放行闸门字节数（默认 256KB）。
	ChunkedDownloadFirstRaceGateBytes int64
	// ChunkedDownloadFirstRaceGateTimeout 首片闸门兜底超时（默认 1500ms）。
	ChunkedDownloadFirstRaceGateTimeout time.Duration
	// ChunkedDownloadRaceStrategyARatio 分片内竞速门槛比例（默认 0.05）。
	ChunkedDownloadRaceStrategyARatio float64
	// ChunkedDownloadRaceSources 分片内竞速路数（默认 2，范围 [2,3]）。
	ChunkedDownloadRaceSources int
	// ChunkedDownloadASlowRatio A 卡顿阈值（默认 0.60）。
	ChunkedDownloadASlowRatio float64
	// ChunkedDownloadASevereRatio 严重慢速阈值（默认 0.30）。
	ChunkedDownloadASevereRatio float64
	// ChunkedDownloadASlowShareNormalize A 卡顿是否按公平份额归一化（默认 true=公平份额；显式 false=字面 0.60×v_avg）。
	ChunkedDownloadASlowShareNormalize bool
	// ChunkedDownloadAvgSamples 平均速度最少样本数（默认 3）。
	ChunkedDownloadAvgSamples int
	// ChunkedDownloadAvgWindow 平均速度采样周期（默认 1s）。
	ChunkedDownloadAvgWindow time.Duration
	// ChunkedDownloadSlowForecast 卡顿预估秒数（默认 5s）。
	ChunkedDownloadSlowForecast time.Duration
	// ChunkedDownloadMaxReslice 每 run 最大再分片次数（默认 2）。
	ChunkedDownloadMaxReslice int
	// ChunkedDownloadResliceMinInterval 两次再分片最小间隔（默认 3s）。
	ChunkedDownloadResliceMinInterval time.Duration
	// ChunkedDownloadBGateRatio B 门禁比例（默认 0.5，严格超过）。
	ChunkedDownloadBGateRatio float64
	// ChunkedDownloadBGateHysteresis B 门禁迟滞（默认 2s）。
	ChunkedDownloadBGateHysteresis time.Duration
	// ChunkedDownloadBResumeTTL B 暂停位点有效期（默认 10m）。
	ChunkedDownloadBResumeTTL time.Duration
	// ChunkedDownloadGlobalRateLimit 全局限速 bytes/s（默认 0 = 不限速）。
	ChunkedDownloadGlobalRateLimit int64
	// ChunkedDownloadGlobalRateLimitBurst 限速 burst（0 = 1s 量级）。
	ChunkedDownloadGlobalRateLimitBurst int64
	// ChunkedDownloadAFloor A 级保底票数（默认 16）。
	ChunkedDownloadAFloor int
	// ChunkedDownloadBMax B 级总票上限（默认 24）。
	ChunkedDownloadBMax int
}

// ChunkedSourcesMulti 本次请求是否启用多源分片（sources=multi）。
func (o Options) ChunkedSourcesMulti() bool {
	return strings.EqualFold(strings.TrimSpace(o.ChunkedDownloadSources), ChunkedDownloadSourcesMulti)
}

// CandidateInsecureSkipVerify 返回候选对象的「忽略 TLS 证书校验」最终生效值——
// 三级优先级的最后一步：候选显式值 ?? o.InsecureSkipVerify（后者已是
// 规则显式 ?? 全局 的合并结果，见 ResolveOptions）。
// 即：候选对象 insecure-skip-verify > 规则 insecure-skip-verify > 全局 insecure-skip-verify。
func (o Options) CandidateInsecureSkipVerify(item URLRedirectItem) bool {
	if item.InsecureSkipVerify != nil {
		return *item.InsecureSkipVerify
	}
	return o.InsecureSkipVerify
}

// candidateDurationOverride 候选级时长三级优先级的公共实现：候选对象显式指针非 nil
// 时取候选值（含显式 0 = 不限制），否则回落 o 内对应字段（已是规则显式 ?? 全局 的
// 合并结果，见 ResolveOptions）。负数已在 Validate 拦截，这里不做重复校验。
func candidateDurationOverride(item *Duration, eff time.Duration) time.Duration {
	if item != nil {
		return item.D()
	}
	return eff
}

// CandidateHTTPProxy 返回候选对象的回源代理最终生效值——三级优先级的最后一步：
// 候选显式值（trim 后原样返回）?? o.HTTPProxy（后者已是规则显式 ?? 全局 的合并结果，
// 见 ResolveOptions）。即：候选对象 http-proxy > 规则 http-proxy > 全局 http-proxy。
// 特别的，候选显式空串（含仅空白）是「该候选强制直连」的显式语义：返回空串覆盖
// 上层已配置的代理，实现「个别候选走代理、其余直连」或其反向的精确表达；
// 非 nil 但含空白时 trim 后返回（与全局/规则级的 trim 语义一致）。
func (o Options) CandidateHTTPProxy(item URLRedirectItem) string {
	if item.HTTPProxy != nil {
		return strings.TrimSpace(*item.HTTPProxy)
	}
	return o.HTTPProxy
}

// CandidateAuth 返回候选对象的上游凭据最终生效值（401 token dance 用）——
// 两级优先级：候选对象显式 auth > 规则级 auth（无全局级：凭据按镜像站配置，
// 全局默认容易误泄露到无关上游）。返回值只读共享，调用方不得修改。
func (o Options) CandidateAuth(item URLRedirectItem) *CandidateAuth {
	if item.Auth != nil {
		return item.Auth
	}
	return o.Auth
}

// CandidateConnectTimeout 返回候选对象的建连超时最终生效值（TCP 拨号 + TLS 握手共用）——
// 候选对象 connect-timeout > 规则 connect-timeout > 全局 connect-timeout；
// 显式 0 = 不限制（覆盖上层已配置的预算），nil = 逐级继承。
func (o Options) CandidateConnectTimeout(item URLRedirectItem) time.Duration {
	return candidateDurationOverride(item.ConnectTimeout, o.ConnectTimeout)
}

// CandidateHTTPTimeout 返回候选对象单次尝试总超时最终生效值（覆盖建连 + 响应头 +
// 完整读 body + token dance 及其带 token 重试，按每次尝试独立计时）——
// 候选对象 http-timeout > 规则 http-timeout > 全局 http-timeout；
// 显式 0 = 不限制，nil = 逐级继承。
func (o Options) CandidateHTTPTimeout(item URLRedirectItem) time.Duration {
	return candidateDurationOverride(item.HTTPTimeout, o.HTTPTimeout)
}

// CandidateReadTimeout 返回候选对象「无新增数据超时」最终生效值——
// 候选对象 read-timeout > o.ReadTimeout（后者已是 rule.read-timeout > rule.timeout >
// global.read-timeout > global.timeout 的最终回落结果，见 ResolveOptions）；
// 显式 0 = 不限制，nil = 逐级继承。
func (o Options) CandidateReadTimeout(item URLRedirectItem) time.Duration {
	return candidateDurationOverride(item.ReadTimeout, o.ReadTimeout)
}

// CandidateProbeTimeout 返回候选对象单次探测预算最终生效值（URLRedirectItem.ProbeTimeout
// 是规则/全局 url-redirect-probe-timeout 的候选级短名）——
// 候选对象 probe-timeout > 规则 url-redirect-probe-timeout > 全局 url-redirect-probe-timeout。
// 注意全局缺省语义：未逐级配置时 o.URLRedirectProbeTimeout 已兜底缺省 5s
// （GlobalURLRedirectProbeTimeout），显式 0 = 不限制，nil = 逐级继承。
func (o Options) CandidateProbeTimeout(item URLRedirectItem) time.Duration {
	return candidateDurationOverride(item.ProbeTimeout, o.URLRedirectProbeTimeout)
}

// CandidateProbeTimeoutFor 按目标类型返回候选单次探测预算最终生效值：
// 非 blob 目标 = CandidateProbeTimeout（行为与旧版完全一致）；
// **docker blob 目标（/v2/<name>/blobs/<digest>）且候选级/规则级/全局都未显式配置**时
// 改用更大的 blob 缺省 DefaultBlobURLRedirectProbeTimeout（30s）——302MB 级 layer 的上游
// 响应头经常 5s 内到不了，5s 预算会把候选全判硬失败直接 502（现场故障的直接原因之一）。
// 显式配置永远优先（含候选级 probe-timeout、规则/全局 url-redirect-probe-timeout，以及
// 显式 0 = 不限制），语义与 CandidateProbeTimeout 完全一致。
// 探测预算的计时口径见 Options.URLRedirectProbeTimeout 与 proxy 包 probe.go：最终响应头
// 到达即算探测成功（不把首块 body 算进预算）。
// blobTarget 由调用方按目标串解析后传入（proxy 包的 parseDockerBlobTarget 判定）。
func (o Options) CandidateProbeTimeoutFor(item URLRedirectItem, blobTarget bool) time.Duration {
	if item.ProbeTimeout != nil || o.URLRedirectProbeTimeoutExplicit {
		return o.CandidateProbeTimeout(item)
	}
	if blobTarget {
		return DefaultBlobURLRedirectProbeTimeout
	}
	return o.CandidateProbeTimeout(item)
}

// Default 返回内置默认配置（配置文件缺失时兜底，也是 Load 时叠加解析的底版：
// YAML 中未出现的字段保持这里的默认值）。
func Default() *Config {
	yes := true
	return &Config{
		Listen:         "0.0.0.0:8080",
		SuccessCheck:   SuccessCheckContent,
		FallbackDirect: &yes,
		Cache: CacheConfig{
			Enabled:       true,
			Path:          "./cache-data",
			TTL:           durationPtr(DefaultCacheTTL),
			CleanInterval: Duration(10 * time.Minute),
		},
		Admin: AdminConfig{
			Enabled: false,
		},
	}
}

// Load 读取并解析配置文件，随后做默认值补全与合法性校验。
// 文件不存在时返回包装了 fs.ErrNotExist 的错误，由调用方决定是否回退默认配置。
func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	cfg := Default()
	if err := yaml.Unmarshal(data, cfg); err != nil {
		return nil, fmt.Errorf("解析配置文件 %s 失败: %w", path, err)
	}
	// 环境变量覆盖（LOG_TYPE + 分片相关 8 个 env）在 Validate 之前应用：非法值同样由
	// 这里直接报错（启动快速失败），保证「配了 env 却静默不生效」不会发生
	if err := cfg.ApplyEnvOverrides(); err != nil {
		return nil, fmt.Errorf("配置文件 %s 环境变量覆盖失败: %w", path, err)
	}
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("配置文件 %s 校验失败: %w", path, err)
	}
	return cfg, nil
}

// Validate 补全默认值并校验配置合法性（正则编译、取值范围、模板格式等）。
// 校验通过的配置即视为运行期只读安全。
func (c *Config) Validate() error {
	// //////////////////  默认值补全  start  ////////////////////////////////////////////////
	if strings.TrimSpace(c.Listen) == "" {
		c.Listen = "0.0.0.0:8080"
	}
	// 旧 timeout 字段不再做任何默认值兜底（旧版此处会兜底 60s，属有意的行为变更）：
	// 未配置/0 = read-timeout 不限制，负数在下方取值校验阶段报错
	if strings.TrimSpace(c.Cache.Path) == "" {
		c.Cache.Path = "./cache-data"
	}
	// cache.ttl 为指针：nil（未配置/显式置空）兜底默认 30m；显式 0（永不过期）与负数
	// 保持原值，负数在下方「全局取值校验」阶段报错
	if c.Cache.TTL == nil {
		c.Cache.TTL = durationPtr(DefaultCacheTTL)
	}
	if c.Cache.CleanInterval < 0 {
		c.Cache.CleanInterval = 0
	}
	c.SuccessCheck = strings.ToLower(strings.TrimSpace(c.SuccessCheck))
	if c.SuccessCheck == "" {
		c.SuccessCheck = SuccessCheckContent
	}
	// log.level 归一化：trim + 小写；空串默认 info（生效级别映射在下方取值校验阶段填充）
	c.Log.Level = strings.ToLower(strings.TrimSpace(c.Log.Level))
	if c.Log.Level == "" {
		c.Log.Level = "info"
	}
	// log.progress-interval：nil（未配置）默认 10s（生效值经 ProgressLogInterval() 读取）；
	// 显式负数归一化为 0（关闭进度日志，与 cache.clean-interval 同风格，Validate 不报错）
	if c.Log.ProgressInterval != nil && c.Log.ProgressInterval.D() < 0 {
		v := Duration(0)
		c.Log.ProgressInterval = &v
	}
	// log.progress-summary-interval：nil（未配置）默认 10s（生效值经
	// ProgressSummaryInterval() 读取）；显式负数归一化为 0（关闭周期进度汇总，与
	// log.progress-interval 同风格，Validate 不报错）。环境变量
	// PROXY_CACHE_PROGRESS_SUMMARY_INTERVAL 已在 ApplyEnvOverrides（Validate 之前）
	// 写回本字段，因此负数归一化同样作用于 env 值。
	if c.Log.ProgressSummaryInterval != nil && c.Log.ProgressSummaryInterval.D() < 0 {
		v := Duration(0)
		c.Log.ProgressSummaryInterval = &v
	}
	// log.type 归一化：trim + 小写；空串默认 text（逐条文本，完全兼容旧行为）
	c.Log.Type = strings.ToLower(strings.TrimSpace(c.Log.Type))
	if c.Log.Type == "" {
		c.Log.Type = LogTypeText
	}
	// log.panel-interval：nil（未配置）默认 10s（生效值经 LogPanelInterval() 读取）；
	// 显式负数归一化为 0（关闭面板，风格同 log.progress-interval，Validate 不报错）。
	// 环境变量 PROXY_CACHE_LOG_PANEL_INTERVAL 已在 ApplyEnvOverrides（Validate 之前）
	// 写回本字段，因此负数归一化同样作用于 env 值。
	if c.Log.PanelInterval != nil && c.Log.PanelInterval.D() < 0 {
		v := Duration(0)
		c.Log.PanelInterval = &v
	}
	// //////////////////  默认值补全  end  ////////////////////////////////////////////////

	// //////////////////  全局取值校验  start  ////////////////////////////////////////////////
	if c.SuccessCheck != SuccessCheckStatus && c.SuccessCheck != SuccessCheckContent {
		return fmt.Errorf("success-check 仅支持 status 或 content，当前为 %q", c.SuccessCheck)
	}
	// 全局超时/重试参数：负数为配置错误；0/缺省 = 该项不限制或不重试
	//（旧 timeout 已是 read-timeout 的退化别名，同样无默认值兜底）
	if c.Timeout < 0 {
		return fmt.Errorf("timeout 不能为负数（未配置或 0 = read-timeout 不限制，已无默认 60s 兜底），当前为 %s", c.Timeout)
	}
	if err := validateNonNegativeDuration(c.HTTPTimeout, "http-timeout"); err != nil {
		return err
	}
	if err := validateNonNegativeDuration(c.ReadTimeout, "read-timeout"); err != nil {
		return err
	}
	if err := validateNonNegativeDuration(c.ConnectTimeout, "connect-timeout"); err != nil {
		return err
	}
	if err := validateNonNegativeInt(c.URLRedirectItemErrorRetry, "url-redirect-item-error-retry"); err != nil {
		return err
	}
	if err := validateNonNegativeInt(c.URLRedirectAllErrorRetry, "url-redirect-all-error-retry"); err != nil {
		return err
	}
	if err := validateNonNegativeDuration(c.URLRedirectProbeTimeout, "url-redirect-probe-timeout"); err != nil {
		return err
	}
	if err := validateNonNegativeDuration(c.URLRedirectHedgeDelay, "url-redirect-hedge-delay"); err != nil {
		return err
	}
	// 慢速升级多源并发续传四键：负数为配置错误；启用（生效 speed>0）时钳制 window>=1s、
	// 要求 max-behind>0（min-remaining 允许 0；speed<=0 = 关闭特性，不做启用性校验）
	if err := validateSlowDownload("", c.SlowDownloadSpeed, c.SlowDownloadWindow, c.SlowDownloadMinRemaining, c.SlowDownloadMaxBehind, c.GlobalSlowDownloadSpeed()); err != nil {
		return err
	}
	// 时间驱动的单层 blob 多源并发补充间隔：负数为配置错误；0 < 值 < 1s 钳制为 1s
	//（间隔过短会把「补充源」变成高频动作，反复发起 Range 请求放大带宽与日志）；
	// 0 = 关闭时间驱动补充（合法，判速触发仍独立生效）
	if err := validateBlobConcurrencyInterval("", c.BlobConcurrencyInterval); err != nil {
		return err
	}
	// 候选速度记忆 + 熔断四键：负数为配置错误；0/1 语义合法（见各字段注释）
	if err := validateNonNegativeDuration(c.URLRedirectSpeedTTL, "url-redirect-speed-ttl"); err != nil {
		return err
	}
	if err := validateNonNegativeInt(c.URLRedirectSpeedMinSamples, "url-redirect-speed-min-samples"); err != nil {
		return err
	}
	if err := validateNonNegativeInt(c.URLRedirectBreakerFailures, "url-redirect-breaker-failures"); err != nil {
		return err
	}
	if err := validateNonNegativeDuration(c.URLRedirectBreakerCooldown, "url-redirect-breaker-cooldown"); err != nil {
		return err
	}
	// 完整 URL 目标多源加速：体积门槛负数为配置错误（0 = 不设门槛，合法）
	if c.SlowDownloadURLMinSize != nil && *c.SlowDownloadURLMinSize < 0 {
		return fmt.Errorf("slow-download-url-min-size 不能为负数（0 = 不设体积门槛），当前为 %s", *c.SlowDownloadURLMinSize)
	}
	// 真分片下载配置：并发路数范围 [2,40]（越界为配置错误而非静默钳制——分片并发直接
	// 决定上游连接数与带宽放大，配错必须让运维立刻看见）；0 = 沿用默认；体积门槛负数为
	// 配置错误（0 = 不设门槛）；并发不得超过并发上限；分片大小/来源模式/单源上限同校验。
	if err := validateChunkedDownload("", c.ChunkedDownloadConcurrency, c.ChunkedDownloadMaxConcurrency,
		c.ChunkedDownloadMinSize, c.ChunkedDownloadShardSize, c.ChunkedDownloadFirstShardSize,
		c.ChunkedDownloadSources, c.ChunkedDownloadPerSource, c.ChunkedDownloadMaxSources); err != nil {
		return err
	}
	// 快/慢分层与进程级账本（P0-3/P0-4）：快层单源上限 [1,8]（0 = 默认 4）、
	// 慢层在飞上限 [0,8]（0 = 默认 2）、进程级在飞上限 >= 0（0 = 只记账不限制）。
	if err := validateChunkedTier("", c.ChunkedDownloadFastPerSource,
		c.ChunkedDownloadSlowTierMaxLanes, c.ChunkedDownloadMaxInflight); err != nil {
		return err
	}
	// work-stealing 新调度模式配置（默认关闭）：块大小/校验块大小/校验线程数/尾部竞速块数校验。
	if err := validateChunkedWorkStealing("", c.ChunkedDownloadBlockSize,
		c.ChunkedDownloadVerifyThreads, c.ChunkedDownloadVerifyBlockSize,
		c.ChunkedDownloadTailRaceBlocks); err != nil {
		return err
	}
	// 多源分片 + A/B 分层 + 竞速策略A 新配置校验（默认关闭，配错快速失败）。
	if err := validateABConfig("", c.ChunkedDownloadFirstRaceGateBytes,
		c.ChunkedDownloadFirstRaceGateTimeout, c.ChunkedDownloadRaceStrategyARatio,
		c.ChunkedDownloadRaceSources, c.ChunkedDownloadASlowRatio, c.ChunkedDownloadASevereRatio,
		c.ChunkedDownloadAvgSamples, c.ChunkedDownloadAvgWindow, c.ChunkedDownloadSlowForecast,
		c.ChunkedDownloadMaxReslice, c.ChunkedDownloadResliceMinInterval,
		c.ChunkedDownloadBGateRatio, c.ChunkedDownloadBGateHysteresis, c.ChunkedDownloadBResumeTTL,
		c.ChunkedDownloadGlobalRateLimit, c.ChunkedDownloadGlobalRateLimitBurst,
		c.ChunkedDownloadAFloor, c.ChunkedDownloadBMax,
		c.ChunkedDownloadPanelShardTableMode, c.ChunkedDownloadPanelShardTableFoldLimit); err != nil {
		return err
	}
	// docker 层预取并发数：必须为正整数（<=0 没有并发可用；关闭预取用
	// docker-prefetch-enabled: false 而非并发数，两者语义分离避免歧义）
	if c.DockerPrefetchConcurrency != nil && *c.DockerPrefetchConcurrency <= 0 {
		return fmt.Errorf("docker-prefetch-concurrency 必须为正整数（关闭预取请配置 docker-prefetch-enabled: false），当前为 %d", *c.DockerPrefetchConcurrency)
	}
	// log.level 仅允许四级，非法值启动快速失败；合法值转成 slog.Level 存私有字段供 LogLevel() 使用
	switch c.Log.Level {
	case "debug":
		c.logLevel = slog.LevelDebug
	case "info":
		c.logLevel = slog.LevelInfo
	case "warn":
		c.logLevel = slog.LevelWarn
	case "error":
		c.logLevel = slog.LevelError
	default:
		return fmt.Errorf("log.level 仅支持 debug/info/warn/error，当前为 %q", c.Log.Level)
	}
	// log.type 仅允许三值（LOG_TYPE 环境变量已在 ApplyEnvOverrides 中归一化，非法值同样
	// 在这里被拦下）：非法值启动快速失败，避免「配了 line 却静默按 text 跑」
	switch c.Log.Type {
	case LogTypeText, LogTypeLine, LogTypeJSON:
	default:
		return fmt.Errorf("log.type 仅支持 text/line/json，当前为 %q（也可用环境变量 LOG_TYPE 指定，环境变量优先）", c.Log.Type)
	}
	// 经上方默认值补全后 TTL 必然非 nil：负数是配置错误（0 = 永不过期，合法）
	if c.Cache.TTL.D() < 0 {
		return fmt.Errorf("cache.ttl 不能为负数（0 表示永不过期，未配置默认 %s），当前为 %s", DefaultCacheTTL, c.Cache.TTL)
	}
	if strings.TrimSpace(c.HTTPProxy) != "" {
		if err := validateProxyAddr(c.HTTPProxy); err != nil {
			return fmt.Errorf("http-proxy 配置无效: %w", err)
		}
	}
	if err := validateRedirectItems(c.URLRedirect, "url-redirect"); err != nil {
		return err
	}
	// HTTP 管理命令配置（admin.*）：CIDR 格式始终校验（即使未启用，防止配置隐患）；
	// 启用时必须配置字符数至少 16 的令牌（按 Unicode 字符计数，避免弱口令），绝不静默放行。
	c.Admin.Token = strings.TrimSpace(c.Admin.Token)
	for i, cidr := range c.Admin.AllowedCIDRs {
		cidr = strings.TrimSpace(cidr)
		if cidr == "" {
			return fmt.Errorf("admin.allowed-cidrs[%d] 不能为空", i)
		}
		if _, _, perr := net.ParseCIDR(cidr); perr != nil {
			return fmt.Errorf("admin.allowed-cidrs[%d] 不是合法的 CIDR（如 127.0.0.1/32）: %q", i, cidr)
		}
		c.Admin.AllowedCIDRs[i] = cidr
	}
	if c.Admin.Enabled {
		if c.Admin.Token == "" {
			return fmt.Errorf("admin.enabled 为 true 时必须配置 admin.token（或环境变量 PROXY_CACHE_ADMIN_TOKEN），令牌不能为空")
		}
		if n := utf8.RuneCountInString(c.Admin.Token); n < 16 {
			return fmt.Errorf("admin.token 长度必须不少于 16 个字符（当前 %d），请配置更安全的令牌（推荐用环境变量 PROXY_CACHE_ADMIN_TOKEN 注入）", n)
		}
	}
	// //////////////////  全局取值校验  end  ////////////////////////////////////////////////

	// //////////////////  域名规则校验  start  ////////////////////////////////////////////////
	for i := range c.DomainRules {
		r := &c.DomainRules[i]
		if strings.TrimSpace(r.Match) == "" {
			return fmt.Errorf("domain-rules[%d] 缺少 match 正则", i)
		}
		re, err := regexp.Compile(r.Match)
		if err != nil {
			return fmt.Errorf("domain-rules[%d] (%s) 的 match 正则无效: %w", i, r.Label(), err)
		}
		r.re = re
		// type 归一化（trim + 小写，"Docker " 视为 "docker"）：归一化结果参与
		// ResolveOptions 的请求类型过滤与「域名规则已加载」启动日志；
		// 仅允许 docker / web，留空 = 不过滤请求类型，其他值启动快速失败
		r.Type = strings.ToLower(strings.TrimSpace(r.Type))
		if r.Type != "" && r.Type != RuleTypeDocker && r.Type != RuleTypeWeb {
			return fmt.Errorf("domain-rules[%d] (%s) 的 type 仅支持 docker / web（留空 = 不过滤请求类型），收到 %q", i, r.Label(), r.Type)
		}
		// exclude 正则逐个编译缓存（与 match 同样对「http://<Host>/<目标URL>」整串非锚定匹配）
		r.excludeRe = make([]*regexp.Regexp, 0, len(r.Exclude))
		for j, pat := range r.Exclude {
			pat = strings.TrimSpace(pat)
			if pat == "" {
				return fmt.Errorf("domain-rules[%d] (%s) 的 exclude 第 %d 项为空", i, r.Label(), j)
			}
			ex, err := regexp.Compile(pat)
			if err != nil {
				return fmt.Errorf("domain-rules[%d] (%s) 的 exclude 第 %d 项正则无效: %w", i, r.Label(), j, err)
			}
			r.excludeRe = append(r.excludeRe, ex)
		}
		// 规则级覆盖项合法性：ttl 负数为配置错误；显式 0 = 永不过期（合法）
		if r.Cache.TTL != nil && r.Cache.TTL.D() < 0 {
			return fmt.Errorf("domain-rules[%d] (%s) 的 cache.ttl 不能为负数（0 表示永不过期，不配置则沿用全局 cache.ttl）", i, r.Label())
		}
		// cache.path 允许为空（trim 后空 = 未配置，沿用全局 cache.path），无需校验
		if r.Cache.CleanInterval != nil && r.Cache.CleanInterval.D() < 0 {
			return fmt.Errorf("domain-rules[%d] (%s) 的 cache.clean-interval 必须大于等于 0", i, r.Label())
		}
		if r.HTTPProxy != nil && strings.TrimSpace(*r.HTTPProxy) != "" {
			if err := validateProxyAddr(*r.HTTPProxy); err != nil {
				return fmt.Errorf("domain-rules[%d] (%s) 的 http-proxy 无效: %w", i, r.Label(), err)
			}
		}
		// 规则级上游凭据：先做 ${VAR} 环境变量引用展开，再校验 username 必填
		//（候选级 auth 缺省来源），password 允许空串
		expandCandidateAuthEnv(r.Auth)
		if err := validateCandidateAuth(r.Auth, fmt.Sprintf("domain-rules[%d] (%s) 的 auth", i, r.Label())); err != nil {
			return err
		}
		if r.URLRedirect != nil {
			if err := validateRedirectItems(*r.URLRedirect, fmt.Sprintf("domain-rules[%d] (%s) 的 url-redirect", i, r.Label())); err != nil {
				return err
			}
		}
		if r.SuccessCheck != nil {
			v := strings.ToLower(strings.TrimSpace(*r.SuccessCheck))
			if v == "" {
				v = c.SuccessCheck // 显式留空 = 沿用全局取值
			}
			if v != SuccessCheckStatus && v != SuccessCheckContent {
				return fmt.Errorf("domain-rules[%d] (%s) 的 success-check 仅支持 status 或 content", i, r.Label())
			}
			r.SuccessCheck = &v
		}
		// 规则级超时/重试参数：负数为配置错误；0/缺省 = 不限制、不重试或按优先级回落
		//（旧 timeout 不再要求 >0：0 = read-timeout 不限制，属有意的行为变更）
		if r.Timeout != nil && r.Timeout.D() < 0 {
			return fmt.Errorf("domain-rules[%d] (%s) 的 timeout 不能为负数（旧字段，现仅作 read-timeout 的退化别名；未配置或 0 = 不限制）", i, r.Label())
		}
		if err := validateNonNegativeDuration(r.HTTPTimeout, "http-timeout"); err != nil {
			return fmt.Errorf("domain-rules[%d] (%s) 的 %w", i, r.Label(), err)
		}
		if err := validateNonNegativeDuration(r.ReadTimeout, "read-timeout"); err != nil {
			return fmt.Errorf("domain-rules[%d] (%s) 的 %w", i, r.Label(), err)
		}
		if err := validateNonNegativeDuration(r.ConnectTimeout, "connect-timeout"); err != nil {
			return fmt.Errorf("domain-rules[%d] (%s) 的 %w", i, r.Label(), err)
		}
		if err := validateNonNegativeInt(r.URLRedirectItemErrorRetry, "url-redirect-item-error-retry"); err != nil {
			return fmt.Errorf("domain-rules[%d] (%s) 的 %w", i, r.Label(), err)
		}
		if err := validateNonNegativeInt(r.URLRedirectAllErrorRetry, "url-redirect-all-error-retry"); err != nil {
			return fmt.Errorf("domain-rules[%d] (%s) 的 %w", i, r.Label(), err)
		}
		if err := validateNonNegativeDuration(r.URLRedirectProbeTimeout, "url-redirect-probe-timeout"); err != nil {
			return fmt.Errorf("domain-rules[%d] (%s) 的 %w", i, r.Label(), err)
		}
		if err := validateNonNegativeDuration(r.URLRedirectHedgeDelay, "url-redirect-hedge-delay"); err != nil {
			return fmt.Errorf("domain-rules[%d] (%s) 的 %w", i, r.Label(), err)
		}
		// 规则级 slow-download-* 四键：生效 speed = 规则显式 ?? 全局（与 ResolveOptions
		// 的解析顺序一致），启用时同样钳制 window / 要求 max-behind>0
		ruleSpeed := c.GlobalSlowDownloadSpeed()
		if r.SlowDownloadSpeed != nil {
			ruleSpeed = r.SlowDownloadSpeed.Int64()
		}
		if err := validateSlowDownload(fmt.Sprintf("domain-rules[%d] (%s) 的", i, r.Label()),
			r.SlowDownloadSpeed, r.SlowDownloadWindow, r.SlowDownloadMinRemaining, r.SlowDownloadMaxBehind, ruleSpeed); err != nil {
			return err
		}
		// 规则级时间驱动补充间隔：与全局同款校验（负数报错、0<值<1s 钳制为 1s、0 = 关闭）
		if err := validateBlobConcurrencyInterval(fmt.Sprintf("domain-rules[%d] (%s) 的", i, r.Label()), r.BlobConcurrencyInterval); err != nil {
			return err
		}
		// 规则级候选速度记忆 + 熔断四键：与全局同款校验（负数报错）
		if err := validateNonNegativeDuration(r.URLRedirectSpeedTTL, "url-redirect-speed-ttl"); err != nil {
			return fmt.Errorf("domain-rules[%d] (%s) 的 %w", i, r.Label(), err)
		}
		if err := validateNonNegativeInt(r.URLRedirectSpeedMinSamples, "url-redirect-speed-min-samples"); err != nil {
			return fmt.Errorf("domain-rules[%d] (%s) 的 %w", i, r.Label(), err)
		}
		if err := validateNonNegativeInt(r.URLRedirectBreakerFailures, "url-redirect-breaker-failures"); err != nil {
			return fmt.Errorf("domain-rules[%d] (%s) 的 %w", i, r.Label(), err)
		}
		if err := validateNonNegativeDuration(r.URLRedirectBreakerCooldown, "url-redirect-breaker-cooldown"); err != nil {
			return fmt.Errorf("domain-rules[%d] (%s) 的 %w", i, r.Label(), err)
		}
		// 规则级完整 URL 目标多源加速最小体积：负数为配置错误（0 = 不设门槛）
		if r.SlowDownloadURLMinSize != nil && *r.SlowDownloadURLMinSize < 0 {
			return fmt.Errorf("domain-rules[%d] (%s) 的 slow-download-url-min-size 不能为负数（0 = 不设体积门槛），当前为 %s",
				i, r.Label(), *r.SlowDownloadURLMinSize)
		}
		// 规则级真分片下载配置：与全局同款校验（并发范围 [2,40]、0 = 沿用默认、
		// 体积门槛负数报错、并发不得超过上限、分片大小/来源模式/单源上限同校验）
		if err := validateChunkedDownload(fmt.Sprintf("domain-rules[%d] (%s) 的", i, r.Label()),
			r.ChunkedDownloadConcurrency, r.ChunkedDownloadMaxConcurrency, r.ChunkedDownloadMinSize,
			r.ChunkedDownloadShardSize, r.ChunkedDownloadFirstShardSize,
			r.ChunkedDownloadSources, r.ChunkedDownloadPerSource, r.ChunkedDownloadMaxSources); err != nil {
			return err
		}
		// 规则级快/慢分层：与全局同款校验（max-inflight 是进程级，规则级不存在）
		if err := validateChunkedTier(fmt.Sprintf("domain-rules[%d] (%s) 的", i, r.Label()),
			r.ChunkedDownloadFastPerSource, r.ChunkedDownloadSlowTierMaxLanes, nil); err != nil {
			return err
		}
		// 规则级 work-stealing 新调度模式配置：与全局同款校验
		if err := validateChunkedWorkStealing(fmt.Sprintf("domain-rules[%d] (%s) 的", i, r.Label()),
			r.ChunkedDownloadBlockSize, r.ChunkedDownloadVerifyThreads,
			r.ChunkedDownloadVerifyBlockSize, r.ChunkedDownloadTailRaceBlocks); err != nil {
			return err
		}
		// 规则级 A/B 多源分片新配置校验（进程级键无规则级：面板分表明细两键传 nil）
		if err := validateABConfig(fmt.Sprintf("domain-rules[%d] (%s) 的", i, r.Label()),
			r.ChunkedDownloadFirstRaceGateBytes, r.ChunkedDownloadFirstRaceGateTimeout,
			r.ChunkedDownloadRaceStrategyARatio, r.ChunkedDownloadRaceSources,
			r.ChunkedDownloadASlowRatio, r.ChunkedDownloadASevereRatio,
			r.ChunkedDownloadAvgSamples, r.ChunkedDownloadAvgWindow, r.ChunkedDownloadSlowForecast,
			r.ChunkedDownloadMaxReslice, r.ChunkedDownloadResliceMinInterval,
			r.ChunkedDownloadBGateRatio, r.ChunkedDownloadBGateHysteresis, r.ChunkedDownloadBResumeTTL,
			nil, nil, nil, nil, nil, nil); err != nil {
			return err
		}
	}
	// //////////////////  域名规则校验  end  ////////////////////////////////////////////////

	// //////////////////  allow/deny 列表编译  start  ////////////////////////////////////////////////
	var err error
	if c.allow, err = compilePatternList(c.AllowList, "allow-list"); err != nil {
		return err
	}
	if c.deny, err = compilePatternList(c.DenyList, "deny-list"); err != nil {
		return err
	}
	// //////////////////  allow/deny 列表编译  end  ////////////////////////////////////////////////
	return nil
}

// fallbackDirect 返回全局 fallback-direct 生效值（未配置时默认 true）。
func (c *Config) fallbackDirect() bool {
	if c.FallbackDirect == nil {
		return true
	}
	return *c.FallbackDirect
}

// validateNonNegativeDuration 校验可选时长字段非负（nil = 未配置，合法）。
func validateNonNegativeDuration(d *Duration, name string) error {
	if d != nil && d.D() < 0 {
		return fmt.Errorf("%s 不能为负数（未配置或 0 = 不限制），当前为 %s", name, d)
	}
	return nil
}

// validateNonNegativeInt 校验可选次数字段非负（nil = 未配置，合法）。
func validateNonNegativeInt(n *int, name string) error {
	if n != nil && *n < 0 {
		return fmt.Errorf("%s 不能为负数（未配置或 0 = 不重试），当前为 %d", name, *n)
	}
	return nil
}

// validateSlowDownload 校验 slow-download-* 四键（全局与规则级共用，where 为空串时
// 按全局键名报错，否则按「<where> <键名>」拼装）：
//   - 任一键负数为配置错误（快速失败）；
//   - 启用（effSpeed>0）时：window 非 nil 且 <1s 就地钳制为 1s（窗口过短会把网络抖动
//     误判为持续过慢）；显式 max-behind <=0 为配置错误（多源合并没有剪枝阈值会放大带宽
//     浪费）；min-remaining 允许 0（不设剩余量门槛）；
//   - 关闭（effSpeed<=0）时只做负数检查（其余键不生效，无启用性要求）。
func validateSlowDownload(where string, speed *Bytes, window *Duration, minRemaining, maxBehind *Bytes, effSpeed int64) error {
	key := func(name string) string {
		if where == "" {
			return name
		}
		return where + " " + name
	}
	if speed != nil && *speed < 0 {
		return fmt.Errorf("%s 不能为负数（<=0 = 关闭慢速升级多源并发续传），当前为 %s", key("slow-download-speed"), *speed)
	}
	if window != nil && window.D() < 0 {
		return fmt.Errorf("%s 不能为负数，当前为 %s", key("slow-download-window"), *window)
	}
	if minRemaining != nil && *minRemaining < 0 {
		return fmt.Errorf("%s 不能为负数（0 = 不设剩余量门槛），当前为 %s", key("slow-download-min-remaining"), *minRemaining)
	}
	if maxBehind != nil && *maxBehind < 0 {
		return fmt.Errorf("%s 不能为负数（启用时必须 >0），当前为 %s", key("slow-download-max-behind"), *maxBehind)
	}
	if effSpeed > 0 {
		if window != nil && window.D() < time.Second {
			*window = Duration(time.Second) // 钳制最小 1s
		}
		if maxBehind != nil && *maxBehind <= 0 {
			return fmt.Errorf("%s 必须大于 0（slow-download-speed 启用时它是多源合并的剪枝阈值）", key("slow-download-max-behind"))
		}
	}
	return nil
}

// validateBlobConcurrencyInterval 校验时间驱动的单层 blob 多源并发补充间隔
// （全局与规则级共用）：
//   - nil = 未配置（沿用全局 / 缺省 5m），合法；
//   - 负数 = 配置错误（启动快速失败）；
//   - 0 = 关闭时间驱动补充（合法，判速触发仍独立生效）；
//   - 0 < 值 < 1s 就地钳制为 1s（间隔过短会把「补充源」变成高频动作，反复发起
//     Range 请求放大带宽与日志；与 slow-download-window 的最小 1s 同款处理）。
func validateBlobConcurrencyInterval(where string, d *Duration) error {
	if d == nil {
		return nil
	}
	key := "blob-concurrency-interval"
	if where != "" {
		key = where + " " + key
	}
	if d.D() < 0 {
		return fmt.Errorf("%s 不能为负数（0 = 关闭时间驱动补充），当前为 %s", key, *d)
	}
	if d.D() > 0 && d.D() < time.Second {
		*d = Duration(time.Second) // 钳制最小 1s
	}
	return nil
}

// validateChunkedDownload 校验真分片下载的配置（全局与规则级共用）：
//   - 并发路数（chunked-download-concurrency）：nil = 未配置（沿用全局/默认）；
//     0 = 沿用默认值（合法，语义见 GlobalChunkedDownloadConcurrency）；非 0 时必须在
//     [2, 40] 区间内——低于 2 的分片没有并发意义（等于单流），高于 40 超出手工记录的
//     「最大并发 40」上限；配错快速失败而不是静默钳制，避免运维以为开了更多路。
//   - 并发上限（chunked-download-max-concurrency）：同款区间校验；显式值不得小于同层级
//     的并发路数（上限比初始路数还小是配置矛盾，直接拒绝）。
//   - 体积门槛（chunked-download-min-size）：负数为配置错误；0 合法（不设门槛）。
//   - 分片大小（chunked-download-shard-size / -first-shard-size）：0 = 自动档/默认 3MB；
//     非 0 必须落在 [3MB, 100MB]（手工记录：分片最少 3MB、最多 100MB）。
//   - 来源模式（chunked-download-sources）：仅 winner / multi（大小写不敏感），空串视为
//     未配置。
//   - 单源在飞上限（chunked-download-per-source）：非 0 必须在 [1, 4]。
//   - 源数上限（chunked-download-max-sources）：0 = 沿用默认 3；非 0 必须在 [1, 8]。
//
// where 非空时（规则级）作为错误前缀，便于定位是第几条 domain-rule。
func validateChunkedDownload(where string, concurrency, maxConcurrency *int, minSize, shardSize,
	firstShardSize *Bytes, sources *string, perSource, maxSources *int) error {
	key := func(k string) string {
		if where != "" {
			return where + " " + k
		}
		return k
	}
	validateLanes := func(k string, v *int) error {
		if v == nil || *v == 0 {
			return nil // nil = 未配置；0 = 沿用默认
		}
		if *v < 2 || *v > 40 {
			return fmt.Errorf("%s 的取值范围是 [2, 40]（低于 2 没有并发意义；高于 40 超出最大并发限制），当前为 %d",
				key(k), *v)
		}
		return nil
	}
	if err := validateLanes("chunked-download-concurrency", concurrency); err != nil {
		return err
	}
	if err := validateLanes("chunked-download-max-concurrency", maxConcurrency); err != nil {
		return err
	}
	if concurrency != nil && maxConcurrency != nil && *concurrency > 0 && *maxConcurrency > 0 &&
		*concurrency > *maxConcurrency {
		return fmt.Errorf("%s 不得大于 %s（初始路数 %d > 上限 %d：上限比初始路数还小是配置矛盾）",
			key("chunked-download-concurrency"), key("chunked-download-max-concurrency"), *concurrency, *maxConcurrency)
	}
	if minSize != nil && *minSize < 0 {
		return fmt.Errorf("%s 不能为负数（0 = 不设体积门槛），当前为 %s", key("chunked-download-min-size"), *minSize)
	}
	validateShard := func(k string, v *Bytes, allowAuto bool) error {
		if v == nil {
			return nil
		}
		n := v.Int64()
		if n < 0 {
			return fmt.Errorf("%s 不能为负数（%s），当前为 %s", key(k),
				autoHint(allowAuto), *v)
		}
		if n == 0 {
			return nil // 0 = 自动档 / 默认值
		}
		if n < ChunkedShardMinSize || n > ChunkedShardMaxSize {
			return fmt.Errorf("%s 的取值范围是 [3MB, 100MB]（手工记录：分片最少 3MB、上限 100MB），当前为 %s",
				key(k), *v)
		}
		return nil
	}
	if err := validateShard("chunked-download-shard-size", shardSize, true); err != nil {
		return err
	}
	if err := validateShard("chunked-download-first-shard-size", firstShardSize, false); err != nil {
		return err
	}
	if sources != nil {
		switch strings.ToLower(strings.TrimSpace(*sources)) {
		case "", ChunkedDownloadSourcesWinner, ChunkedDownloadSourcesMulti:
		default:
			return fmt.Errorf("%s 的取值只能是 %q 或 %q（0/空串 = 沿用默认 %q），当前为 %q",
				key("chunked-download-sources"), ChunkedDownloadSourcesWinner,
				ChunkedDownloadSourcesMulti, DefaultChunkedDownloadSources, *sources)
		}
	}
	if perSource != nil && *perSource != 0 && (*perSource < 1 || *perSource > 4) {
		return fmt.Errorf("%s 的取值范围是 [1, 4]（单源在飞分片数；实测多路压同一源会互相拖慢），当前为 %d",
			key("chunked-download-per-source"), *perSource)
	}
	if maxSources != nil && *maxSources != 0 &&
		(*maxSources < ChunkedDownloadMaxSourcesMin || *maxSources > ChunkedDownloadMaxSourcesMax) {
		return fmt.Errorf("%s 的取值范围是 [%d, %d]（预探测按实测吞吐收敛后的源数上限；0 = 沿用默认 %d），当前为 %d",
			key("chunked-download-max-sources"), ChunkedDownloadMaxSourcesMin,
			ChunkedDownloadMaxSourcesMax, DefaultChunkedDownloadMaxSources, *maxSources)
	}
	return nil
}

// validateChunkedTier 校验快/慢源分层与进程级在飞账本的取值（全局与规则级共用，P0-3/P0-4）：
//   - 快层单源上限（chunked-download-fast-per-source）：0 = 沿用默认 4；非 0 必须在 [1, 8]；
//   - 慢层在飞上限（chunked-download-slow-tier-max-lanes）：0 = 沿用默认 2；非 0 必须在 [1, 8]；
//   - 进程级在飞上限（chunked-download-max-inflight，仅全局）：负数为配置错误；
//     0 = 只记账不限制（回滚阶梯的一级）。
//
// 配错快速失败而不是静默钳制：这三个值直接决定同时压向上游的连接数（手工记录红线 40）。
func validateChunkedTier(where string, fastPerSource, slowTierMaxLanes, maxInflight *int) error {
	key := func(k string) string {
		if where != "" {
			return where + " " + k
		}
		return k
	}
	if fastPerSource != nil && *fastPerSource != 0 &&
		(*fastPerSource < ChunkedDownloadFastPerSourceMin || *fastPerSource > ChunkedDownloadFastPerSourceMax) {
		return fmt.Errorf("%s 的取值范围是 [%d, %d]（快层单源在飞分片数；0 = 沿用默认 %d），当前为 %d",
			key("chunked-download-fast-per-source"), ChunkedDownloadFastPerSourceMin,
			ChunkedDownloadFastPerSourceMax, DefaultChunkedDownloadFastPerSource, *fastPerSource)
	}
	if slowTierMaxLanes != nil && *slowTierMaxLanes != 0 &&
		(*slowTierMaxLanes < ChunkedDownloadSlowTierMaxLanesMin || *slowTierMaxLanes > ChunkedDownloadSlowTierMaxLanesMax) {
		return fmt.Errorf("%s 的取值范围是 [%d, %d]（慢层总在飞上限；0 = 沿用默认 %d），当前为 %d",
			key("chunked-download-slow-tier-max-lanes"), ChunkedDownloadSlowTierMaxLanesMin,
			ChunkedDownloadSlowTierMaxLanesMax, DefaultChunkedDownloadSlowTierMaxLanes, *slowTierMaxLanes)
	}
	if maxInflight != nil && *maxInflight < 0 {
		return fmt.Errorf("%s 不能为负数（0 = 只记账不限制，默认 %d；进程级全局配置），当前为 %d",
			key("chunked-download-max-inflight"), DefaultChunkedDownloadMaxInflight, *maxInflight)
	}
	return nil
}

// validateChunkedWorkStealing 校验 work-stealing 新调度模式配置（全局与规则级共用）：
//   - 块大小（chunked-download-block-size）：nil / 0 = 默认 512KB；非 0 必须在
//     [64KB, 100MB]；负数非法；
//   - 物理校验块大小（chunked-download-verify-block-size）：nil / 0 = 默认 1MB；
//     非 0 必须在 [64KB, 100MB]；
//   - 校验线程数（chunked-download-verify-threads）：nil / 0 = 默认 2；非 0 必须在 [1, 4]；
//   - 尾部竞速块数（chunked-download-tail-race-blocks）：nil / 0 = 默认 2；非 0 必须在 [1, 8]。
//
// 总开关 chunked-download-work-stealing 为 bool，默认 false，无需取值范围校验。
func validateChunkedWorkStealing(where string, blockSize *Bytes, verifyThreads *int,
	verifyBlockSize *Bytes, tailRaceBlocks *int) error {
	key := func(k string) string {
		if where != "" {
			return where + " " + k
		}
		return k
	}
	validateSize := func(k string, v *Bytes, min, max int64, fallback int64) error {
		if v == nil {
			return nil
		}
		n := v.Int64()
		if n < 0 {
			return fmt.Errorf("%s 不能为负数（0 = 沿用默认 %d），当前为 %s", key(k), fallback, *v)
		}
		if n == 0 {
			return nil
		}
		if n < min || n > max {
			return fmt.Errorf("%s 的取值范围是 [%s, %s]（0 = 沿用默认 %s），当前为 %s",
				key(k), humanBytesCfg(min), humanBytesCfg(max), humanBytesCfg(fallback), *v)
		}
		return nil
	}
	if err := validateSize("chunked-download-block-size", blockSize,
		ChunkedDownloadBlockSizeMin, ChunkedDownloadBlockSizeMax, DefaultChunkedDownloadBlockSize); err != nil {
		return err
	}
	if err := validateSize("chunked-download-verify-block-size", verifyBlockSize,
		ChunkedDownloadVerifyBlockSizeMin, ChunkedDownloadVerifyBlockSizeMax, DefaultChunkedDownloadVerifyBlockSize); err != nil {
		return err
	}
	if verifyThreads != nil && *verifyThreads != 0 &&
		(*verifyThreads < ChunkedDownloadVerifyThreadsMin || *verifyThreads > ChunkedDownloadVerifyThreadsMax) {
		return fmt.Errorf("%s 的取值范围是 [%d, %d]（0 = 沿用默认 %d），当前为 %d",
			key("chunked-download-verify-threads"), ChunkedDownloadVerifyThreadsMin,
			ChunkedDownloadVerifyThreadsMax, DefaultChunkedDownloadVerifyThreads, *verifyThreads)
	}
	if tailRaceBlocks != nil && *tailRaceBlocks != 0 &&
		(*tailRaceBlocks < ChunkedDownloadTailRaceBlocksMin || *tailRaceBlocks > ChunkedDownloadTailRaceBlocksMax) {
		return fmt.Errorf("%s 的取值范围是 [%d, %d]（0 = 沿用默认 %d），当前为 %d",
			key("chunked-download-tail-race-blocks"), ChunkedDownloadTailRaceBlocksMin,
			ChunkedDownloadTailRaceBlocksMax, DefaultChunkedDownloadTailRaceBlocks, *tailRaceBlocks)
	}
	return nil
}

// humanBytesCfg 配置校验错误里的字节数可读格式（避免在 config 包引入 proxy 依赖）。
func humanBytesCfg(n int64) string {
	if n <= 0 {
		return fmt.Sprintf("%d", n)
	}
	const k = int64(1024)
	switch {
	case n >= 1<<20 && n%(1<<20) == 0:
		return fmt.Sprintf("%dMB", n>>20)
	case n >= 1<<10 && n%(1<<10) == 0:
		return fmt.Sprintf("%dKB", n>>10)
	default:
		return fmt.Sprintf("%dB", n)
	}
}

// autoHint 校验错误里的「0 的含义」提示（分片大小 0 = 自动档；首片 0 = 默认 3MB）。
func autoHint(allowAuto bool) string {
	if allowAuto {
		return "0 = 自动档"
	}
	return "0 = 默认 3MB"
}

// GlobalCacheTTL 返回全局 cache.ttl 的生效时长：Validate 之后必然非 nil
// （未配置已兜底 DefaultCacheTTL）；显式 0 = 永不过期，原样返回 0。
// 方法内做 nil 防御，供未经过 Validate 的构造场景兜底，
// 供 ResolveOptions 与 main 启动日志复用。
func (c *Config) GlobalCacheTTL() time.Duration {
	if c.Cache.TTL == nil {
		return DefaultCacheTTL
	}
	return c.Cache.TTL.D()
}

// GlobalReadTimeout 返回全局 read-timeout 生效值（旧 timeout 退化别名的全局半段）：
// 全局 read-timeout 未配置时回落到全局 timeout；两者都未配置 = 0（不限制）。
// 规则级回落见 ResolveOptions（rule.read-timeout > rule.timeout > 本方法）。
func (c *Config) GlobalReadTimeout() time.Duration {
	if c.ReadTimeout != nil {
		return c.ReadTimeout.D()
	}
	return c.Timeout.D()
}

// GlobalHTTPTimeout 返回全局 http-timeout 生效值（nil = 0，不限制）。
func (c *Config) GlobalHTTPTimeout() time.Duration {
	if c.HTTPTimeout == nil {
		return 0
	}
	return c.HTTPTimeout.D()
}

// GlobalConnectTimeout 返回全局 connect-timeout 生效值（nil = 0，不限制）。
func (c *Config) GlobalConnectTimeout() time.Duration {
	if c.ConnectTimeout == nil {
		return 0
	}
	return c.ConnectTimeout.D()
}

// GlobalURLRedirectItemErrorRetry 返回全局单个候选失败后的原地重试次数（nil = 0，不重试）。
func (c *Config) GlobalURLRedirectItemErrorRetry() int {
	if c.URLRedirectItemErrorRetry == nil {
		return 0
	}
	return *c.URLRedirectItemErrorRetry
}

// GlobalURLRedirectAllErrorRetry 返回全局整轮候选全败后的重试轮数（nil = 0，不重试）。
func (c *Config) GlobalURLRedirectAllErrorRetry() int {
	if c.URLRedirectAllErrorRetry == nil {
		return 0
	}
	return *c.URLRedirectAllErrorRetry
}

// GlobalURLRedirectProbeTimeout 返回全局单次候选尝试的探测预算生效值：
// nil（未配置）= 缺省 5s；显式 0 = 不限制。
func (c *Config) GlobalURLRedirectProbeTimeout() time.Duration {
	if c.URLRedirectProbeTimeout == nil {
		return DefaultURLRedirectProbeTimeout
	}
	return c.URLRedirectProbeTimeout.D()
}

// GlobalURLRedirectHedgeDelay 返回全局候选阶梯竞速放行间隔生效值：
// nil（未配置）= 缺省 2s；显式 0 = 纯串行禁用竞速。
func (c *Config) GlobalURLRedirectHedgeDelay() time.Duration {
	if c.URLRedirectHedgeDelay == nil {
		return DefaultURLRedirectHedgeDelay
	}
	return c.URLRedirectHedgeDelay.D()
}

// GlobalURLRedirectSpeedAware 返回全局候选速度感知开关生效值：
// nil（未配置）= 开启（DefaultURLRedirectSpeedAware）；显式 false = 完全恢复旧行为。
func (c *Config) GlobalURLRedirectSpeedAware() bool {
	if c.URLRedirectSpeedAware == nil {
		return DefaultURLRedirectSpeedAware
	}
	return *c.URLRedirectSpeedAware
}

// GlobalURLRedirectSpeedTTL 返回全局候选速度评分有效期生效值：
// nil（未配置）= 缺省 10m；显式 <=0 = 关闭速度记忆（评分不可用，熔断仍可独立生效）。
func (c *Config) GlobalURLRedirectSpeedTTL() time.Duration {
	if c.URLRedirectSpeedTTL == nil {
		return DefaultURLRedirectSpeedTTL
	}
	return c.URLRedirectSpeedTTL.D()
}

// GlobalURLRedirectSpeedMinSamples 返回全局参与评分的最小样本数生效值：
// nil（未配置）= 缺省 3；显式 <=1 = 单个真实样本即可参与评分。
func (c *Config) GlobalURLRedirectSpeedMinSamples() int {
	if c.URLRedirectSpeedMinSamples == nil {
		return DefaultURLRedirectSpeedMinSamples
	}
	return *c.URLRedirectSpeedMinSamples
}

// GlobalURLRedirectBreakerFailures 返回全局熔断的连续失败阈值生效值：
// nil（未配置）= 缺省 3；显式 <=0 = 关闭熔断。
func (c *Config) GlobalURLRedirectBreakerFailures() int {
	if c.URLRedirectBreakerFailures == nil {
		return DefaultURLRedirectBreakerFailures
	}
	return *c.URLRedirectBreakerFailures
}

// GlobalURLRedirectBreakerCooldown 返回全局熔断冷却时长生效值：
// nil（未配置）= 缺省 10m；显式 <=0 = 关闭熔断。
func (c *Config) GlobalURLRedirectBreakerCooldown() time.Duration {
	if c.URLRedirectBreakerCooldown == nil {
		return DefaultURLRedirectBreakerCooldown
	}
	return c.URLRedirectBreakerCooldown.D()
}

// GlobalSlowDownloadURLTargets 返回全局「完整 URL 目标多源加速」开关生效值：
// nil（未配置）= 开启（DefaultSlowDownloadURLTargets）；显式 false = 完全恢复旧行为。
func (c *Config) GlobalSlowDownloadURLTargets() bool {
	if c.SlowDownloadURLTargets == nil {
		return DefaultSlowDownloadURLTargets
	}
	return *c.SlowDownloadURLTargets
}

// GlobalSlowDownloadURLMinSize 返回全局「完整 URL 目标多源加速」最小体积生效值：
// nil（未配置）= 缺省 32MB（DefaultSlowDownloadURLMinSize）；显式 0 = 不设体积门槛。
func (c *Config) GlobalSlowDownloadURLMinSize() int64 {
	if c.SlowDownloadURLMinSize == nil {
		return DefaultSlowDownloadURLMinSize
	}
	return c.SlowDownloadURLMinSize.Int64()
}

// GlobalSlowDownloadSpeed 返回全局判慢阈值生效值（B/s）：
// nil（未配置）= 缺省 1MB/s；显式 <=0 = 关闭慢速升级多源并发续传。
// 方法内做 nil 防御，供未经过 Validate 的构造场景兜底，供 ResolveOptions 复用。
func (c *Config) GlobalSlowDownloadSpeed() int64 {
	if c.SlowDownloadSpeed == nil {
		return DefaultSlowDownloadSpeed
	}
	return c.SlowDownloadSpeed.Int64()
}

// GlobalSlowDownloadWindow 返回全局判速滑动窗口时长生效值：
// nil（未配置）= 缺省 10s（DefaultSlowDownloadWindow）。
func (c *Config) GlobalSlowDownloadWindow() time.Duration {
	if c.SlowDownloadWindow == nil {
		return DefaultSlowDownloadWindow
	}
	return c.SlowDownloadWindow.D()
}

// GlobalSlowDownloadMinRemaining 返回全局触发升级所需最小剩余字节数生效值：
// nil（未配置）= 缺省 64MB（DefaultSlowDownloadMinRemaining）。
func (c *Config) GlobalSlowDownloadMinRemaining() int64 {
	if c.SlowDownloadMinRemaining == nil {
		return DefaultSlowDownloadMinRemaining
	}
	return c.SlowDownloadMinRemaining.Int64()
}

// GlobalSlowDownloadMaxBehind 返回全局多源合并剪枝阈值生效值：
// nil（未配置）= 缺省 8MB（DefaultSlowDownloadMaxBehind）。
func (c *Config) GlobalSlowDownloadMaxBehind() int64 {
	if c.SlowDownloadMaxBehind == nil {
		return DefaultSlowDownloadMaxBehind
	}
	return c.SlowDownloadMaxBehind.Int64()
}

// GlobalBlobConcurrencyInterval 返回全局时间驱动单层 blob 多源并发补充间隔生效值：
// nil（未配置）= 缺省 5m（DefaultBlobConcurrencyInterval）；显式 0 = 关闭时间驱动补充。
func (c *Config) GlobalBlobConcurrencyInterval() time.Duration {
	if c.BlobConcurrencyInterval == nil {
		return DefaultBlobConcurrencyInterval
	}
	return c.BlobConcurrencyInterval.D()
}

// GlobalChunkedDownloadEnabled 返回全局「真分片下载」开关生效值：
// nil（未配置）= 开启（DefaultChunkedDownloadEnabled）；显式 false = 关闭。
// 方法内做 nil 防御，供未经过 Validate 的构造场景兜底。
func (c *Config) GlobalChunkedDownloadEnabled() bool {
	if c.ChunkedDownloadEnabled == nil {
		return DefaultChunkedDownloadEnabled
	}
	return *c.ChunkedDownloadEnabled
}

// resolveChunkedLanes 把「初始分片并发路数 / 自适应并发上限」解析为生效值并做安全钳制：
//   - nil 或 0（未配置 / 沿用默认）= 缺省 4 路 / 上限 16；
//   - 上限先钳制到 [2, 40]（手工记录「最大并发下载中的分片数不能高于 40」）；
//   - 初始路数再钳制到 [2, 上限]（规则级初始路数 8 + 全局上限 4 这类组合必须收敛，
//     否则自适应会从「超过上限」的路数开始，永远无法减到合法区间）。
//
// 注意：这里只是配置层面的上限；多源分片模式真正生效的上限还会被
// 「可用源数 × 单源在飞上限」进一步收窄（见 proxy 包 chunkmerge.go）。
//
// Validate 已把显式越界值判为配置错误；这里的钳制兜底「规则级与全局不一致」「单测直接
// 拼 Options 绕过 Validate」两类场景。
func resolveChunkedLanes(concurrency, maxConcurrency *int) (lanes, maxLanes int) {
	maxLanes = DefaultChunkedDownloadMaxConcurrency
	if maxConcurrency != nil && *maxConcurrency > 0 {
		maxLanes = *maxConcurrency
	}
	if maxLanes < 2 {
		maxLanes = 2
	} else if maxLanes > 40 {
		maxLanes = 40
	}
	lanes = DefaultChunkedDownloadConcurrency
	if concurrency != nil && *concurrency > 0 {
		lanes = *concurrency
	}
	if lanes > maxLanes {
		lanes = maxLanes
	}
	if lanes < 2 {
		lanes = 2
	}
	return lanes, maxLanes
}

// chunkedLaneOverride 单个分片并发数值的三级优先级取值：规则值（非 nil 且 >0）??
// 全局值（非 nil 且 >0）?? nil（交给 resolveChunkedLanes 用缺省值）。
// 显式 0 与 nil 同义（"沿用默认"），与各字段注释一致。
func chunkedLaneOverride(rule, global *int) *int {
	if rule != nil && *rule > 0 {
		return rule
	}
	if global != nil && *global > 0 {
		return global
	}
	return nil
}

// GlobalChunkedDownloadConcurrency 返回全局初始分片并发路数生效值（已钳制到
// [2, GlobalChunkedDownloadMaxConcurrency]）：nil / 0 = 缺省 4。
func (c *Config) GlobalChunkedDownloadConcurrency() int {
	lanes, _ := resolveChunkedLanes(c.ChunkedDownloadConcurrency, c.ChunkedDownloadMaxConcurrency)
	return lanes
}

// GlobalChunkedDownloadMaxConcurrency 返回全局自适应并发上限生效值（已钳制到 [2, 40]）：
// nil / 0 = 缺省 16（DefaultChunkedDownloadMaxConcurrency）；winner 模式的实际上限
// 还会在 proxy 包被钳到 8（只有胜者源，16 路会全压同一 URL）。
func (c *Config) GlobalChunkedDownloadMaxConcurrency() int {
	_, maxLanes := resolveChunkedLanes(c.ChunkedDownloadConcurrency, c.ChunkedDownloadMaxConcurrency)
	return maxLanes
}

// GlobalChunkedDownloadMinSize 返回全局启用分片下载的最小对象体积生效值：
// nil（未配置）= 缺省 64MB（DefaultChunkedDownloadMinSize）；显式 0 = 不设门槛。
func (c *Config) GlobalChunkedDownloadMinSize() int64 {
	if c.ChunkedDownloadMinSize == nil {
		return DefaultChunkedDownloadMinSize
	}
	return c.ChunkedDownloadMinSize.Int64()
}

// GlobalChunkedDownloadAdaptive 返回全局自适应并发开关生效值：
// nil（未配置）= 开启（DefaultChunkedDownloadAdaptive）；显式 false = 固定并发。
func (c *Config) GlobalChunkedDownloadAdaptive() bool {
	if c.ChunkedDownloadAdaptive == nil {
		return DefaultChunkedDownloadAdaptive
	}
	return *c.ChunkedDownloadAdaptive
}

// normalizeChunkedSources 把分片来源模式归一化为两个合法值：空 / 未知回落 winner
// （Validate 已拒绝非法值；这里兜底「单测直接拼 Options」与规则级空串）。
func normalizeChunkedSources(v string) string {
	if strings.EqualFold(strings.TrimSpace(v), ChunkedDownloadSourcesMulti) {
		return ChunkedDownloadSourcesMulti
	}
	return ChunkedDownloadSourcesWinner
}

// GlobalChunkedDownloadSources 返回全局分片来源模式生效值：
// nil / 空 = multi（DefaultChunkedDownloadSources，多源分片为最终默认）。
func (c *Config) GlobalChunkedDownloadSources() string {
	if c.ChunkedDownloadSources == nil {
		return DefaultChunkedDownloadSources
	}
	return normalizeChunkedSources(*c.ChunkedDownloadSources)
}

// GlobalChunkedDownloadShardSize 返回全局常规分片大小生效值：
// nil（未配置）= 0（自动档，按对象总长解析）；显式值已钳制到 [3MB, 100MB]。
func (c *Config) GlobalChunkedDownloadShardSize() int64 {
	if c.ChunkedDownloadShardSize == nil {
		return DefaultChunkedDownloadShardSize
	}
	return ClampChunkShardSize(c.ChunkedDownloadShardSize.Int64())
}

// GlobalChunkedDownloadFirstShardSize 返回全局首分片大小生效值：
// nil / 0 = 3MB（DefaultChunkedDownloadFirstShardSize）；显式值已钳制到 [3MB, 100MB]。
func (c *Config) GlobalChunkedDownloadFirstShardSize() int64 {
	if c.ChunkedDownloadFirstShardSize == nil {
		return DefaultChunkedDownloadFirstShardSize
	}
	if v := ClampChunkShardSize(c.ChunkedDownloadFirstShardSize.Int64()); v > 0 {
		return v
	}
	return DefaultChunkedDownloadFirstShardSize
}

// GlobalChunkedDownloadPerSource 返回全局单源在飞分片上限生效值：
// nil / 0 = 1（DefaultChunkedDownloadPerSource）；显式值钳制到 [1, 4]。
func (c *Config) GlobalChunkedDownloadPerSource() int {
	if c.ChunkedDownloadPerSource == nil || *c.ChunkedDownloadPerSource <= 0 {
		return DefaultChunkedDownloadPerSource
	}
	if *c.ChunkedDownloadPerSource > 4 {
		return 4
	}
	return *c.ChunkedDownloadPerSource
}

// GlobalChunkedDownloadMaxSources 返回全局多源分片源数上限生效值：// nil / 0 = 3（DefaultChunkedDownloadMaxSources）；显式值钳制到 [1, 8]。
func (c *Config) GlobalChunkedDownloadMaxSources() int {
	if c.ChunkedDownloadMaxSources == nil || *c.ChunkedDownloadMaxSources <= 0 {
		return DefaultChunkedDownloadMaxSources
	}
	if *c.ChunkedDownloadMaxSources < ChunkedDownloadMaxSourcesMin {
		return ChunkedDownloadMaxSourcesMin
	}
	if *c.ChunkedDownloadMaxSources > ChunkedDownloadMaxSourcesMax {
		return ChunkedDownloadMaxSourcesMax
	}
	return *c.ChunkedDownloadMaxSources
}

// GlobalChunkedDownloadFastPerSource 返回全局快层单源在飞上限生效值（P0-4）：
// nil / 0 = 4（DefaultChunkedDownloadFastPerSource）；显式值钳制到 [1, 8]。
//
// 注意语义分工：快层用它（放大并发），慢层用 chunked-download-per-source（默认 1）。
// 这是修 multi 模式「3 源 × per-source=1 = 只有 3 路、打不过 winner 8 路」的关键项。
func (c *Config) GlobalChunkedDownloadFastPerSource() int {
	if c.ChunkedDownloadFastPerSource == nil || *c.ChunkedDownloadFastPerSource <= 0 {
		return DefaultChunkedDownloadFastPerSource
	}
	if *c.ChunkedDownloadFastPerSource < ChunkedDownloadFastPerSourceMin {
		return ChunkedDownloadFastPerSourceMin
	}
	if *c.ChunkedDownloadFastPerSource > ChunkedDownloadFastPerSourceMax {
		return ChunkedDownloadFastPerSourceMax
	}
	return *c.ChunkedDownloadFastPerSource
}

// GlobalChunkedDownloadSlowTierEnabled 返回全局慢层开关生效值（P0-4）：
// nil（未配置）= false（DefaultChunkedDownloadSlowTierEnabled）。
func (c *Config) GlobalChunkedDownloadSlowTierEnabled() bool {
	if c.ChunkedDownloadSlowTierEnabled == nil {
		return DefaultChunkedDownloadSlowTierEnabled
	}
	return *c.ChunkedDownloadSlowTierEnabled
}

// GlobalChunkedDownloadSlowTierMaxLanes 返回全局慢层在飞上限生效值（P0-4）：
// nil / 0 = 2（DefaultChunkedDownloadSlowTierMaxLanes）；显式值钳制到 [0, 8]。
// 统一语义：0 表示**沿用默认 2**（不是「不启用」）；要关闭慢层请用
// chunked-download-slow-tier-enabled: false（开关与上限分离）。
func (c *Config) GlobalChunkedDownloadSlowTierMaxLanes() int {
	if c.ChunkedDownloadSlowTierMaxLanes == nil {
		return DefaultChunkedDownloadSlowTierMaxLanes
	}
	v := *c.ChunkedDownloadSlowTierMaxLanes
	if v <= 0 {
		return DefaultChunkedDownloadSlowTierMaxLanes
	}
	if v > ChunkedDownloadSlowTierMaxLanesMax {
		return ChunkedDownloadSlowTierMaxLanesMax
	}
	return v
}

// GlobalChunkedDownloadMaxInflight 返回进程级在飞分片上限生效值（P0-3）：
// nil（未配置）= 40（DefaultChunkedDownloadMaxInflight）；显式 0 = 只记账不限制；
// 负数按 0（不限制）防御处理（Validate 已拒绝负数）。
func (c *Config) GlobalChunkedDownloadMaxInflight() int {
	if c.ChunkedDownloadMaxInflight == nil {
		return DefaultChunkedDownloadMaxInflight
	}
	if *c.ChunkedDownloadMaxInflight < 0 {
		return 0
	}
	return *c.ChunkedDownloadMaxInflight
}

// GlobalChunkedDownloadShardRace 返回全局首分片竞速开关生效值：
// nil（未配置）= 关闭（DefaultChunkedDownloadShardRace）。
func (c *Config) GlobalChunkedDownloadShardRace() bool {
	if c.ChunkedDownloadShardRace == nil {
		return DefaultChunkedDownloadShardRace
	}
	return *c.ChunkedDownloadShardRace
}

// GlobalChunkedDownloadRangeProbe 返回全局 Range 探测开关生效值：
// nil（未配置）= 开启（DefaultChunkedDownloadRangeProbe）。
func (c *Config) GlobalChunkedDownloadRangeProbe() bool {
	if c.ChunkedDownloadRangeProbe == nil {
		return DefaultChunkedDownloadRangeProbe
	}
	return *c.ChunkedDownloadRangeProbe
}

// normalizeChunkWSBlockSize 归一化 work-stealing 块大小/校验块大小：nil/0 = default；
// 越界钳制到 [min, max]（Validate 已在启动时拒绝越界，这里兜底直接构造的测试 Options）。
func normalizeChunkWSBlockSize(v *Bytes, def, min, max int64) int64 {
	if v == nil || v.Int64() == 0 {
		return def
	}
	n := v.Int64()
	if n < min {
		return min
	}
	if n > max {
		return max
	}
	return n
}

// GlobalChunkedDownloadWorkStealing 返回 work-stealing 新调度模式开关生效值：
// nil（未配置）= false（DefaultChunkedDownloadWorkStealing，默认关闭）。
func (c *Config) GlobalChunkedDownloadWorkStealing() bool {
	if c.ChunkedDownloadWorkStealing == nil {
		return DefaultChunkedDownloadWorkStealing
	}
	return *c.ChunkedDownloadWorkStealing
}

// GlobalChunkedDownloadBlockSize 返回 work-stealing 块大小生效值：
// nil / 0 = 512KB（DefaultChunkedDownloadBlockSize）；非 0 钳制到 [64KB, 100MB]。
func (c *Config) GlobalChunkedDownloadBlockSize() int64 {
	return normalizeChunkWSBlockSize(c.ChunkedDownloadBlockSize,
		DefaultChunkedDownloadBlockSize, ChunkedDownloadBlockSizeMin, ChunkedDownloadBlockSizeMax)
}

// GlobalChunkedDownloadVerifyEnabled 返回后台校验池开关生效值：
// nil（未配置）= true（DefaultChunkedDownloadVerifyEnabled；仅在 work-stealing 开启时生效）。
func (c *Config) GlobalChunkedDownloadVerifyEnabled() bool {
	if c.ChunkedDownloadVerifyEnabled == nil {
		return DefaultChunkedDownloadVerifyEnabled
	}
	return *c.ChunkedDownloadVerifyEnabled
}

// GlobalChunkedDownloadVerifyThreads 返回后台校验线程数生效值：
// nil / 0 = 2（DefaultChunkedDownloadVerifyThreads）；非 0 钳制到 [1, 4]。
func (c *Config) GlobalChunkedDownloadVerifyThreads() int {
	if c.ChunkedDownloadVerifyThreads == nil || *c.ChunkedDownloadVerifyThreads <= 0 {
		return DefaultChunkedDownloadVerifyThreads
	}
	v := *c.ChunkedDownloadVerifyThreads
	if v < ChunkedDownloadVerifyThreadsMin {
		return ChunkedDownloadVerifyThreadsMin
	}
	if v > ChunkedDownloadVerifyThreadsMax {
		return ChunkedDownloadVerifyThreadsMax
	}
	return v
}

// GlobalChunkedDownloadVerifyBlockSize 返回物理校验块大小生效值：
// nil / 0 = 1MB（DefaultChunkedDownloadVerifyBlockSize）；非 0 钳制到 [64KB, 100MB]。
func (c *Config) GlobalChunkedDownloadVerifyBlockSize() int64 {
	return normalizeChunkWSBlockSize(c.ChunkedDownloadVerifyBlockSize,
		DefaultChunkedDownloadVerifyBlockSize, ChunkedDownloadVerifyBlockSizeMin, ChunkedDownloadVerifyBlockSizeMax)
}

// GlobalChunkedDownloadTailRaceEnabled 返回尾部竞速开关生效值：
// nil（未配置）= true（DefaultChunkedDownloadTailRaceEnabled；仅在 work-stealing 开启时生效）。
func (c *Config) GlobalChunkedDownloadTailRaceEnabled() bool {
	if c.ChunkedDownloadTailRaceEnabled == nil {
		return DefaultChunkedDownloadTailRaceEnabled
	}
	return *c.ChunkedDownloadTailRaceEnabled
}

// GlobalChunkedDownloadTailRaceBlocks 返回尾部竞速参与块数生效值：
// nil / 0 = 2（DefaultChunkedDownloadTailRaceBlocks）；非 0 钳制到 [1, 8]。
func (c *Config) GlobalChunkedDownloadTailRaceBlocks() int {
	if c.ChunkedDownloadTailRaceBlocks == nil || *c.ChunkedDownloadTailRaceBlocks <= 0 {
		return DefaultChunkedDownloadTailRaceBlocks
	}
	v := *c.ChunkedDownloadTailRaceBlocks
	if v < ChunkedDownloadTailRaceBlocksMin {
		return ChunkedDownloadTailRaceBlocksMin
	}
	if v > ChunkedDownloadTailRaceBlocksMax {
		return ChunkedDownloadTailRaceBlocksMax
	}
	return v
}

// GlobalDockerPrefetchEnabled 返回 docker 镜像 layer 异步预取开关生效值：
// nil（未配置）= 开启（默认开）；显式 false 关闭。
// 方法内做 nil 防御，供未经过 Validate 的构造场景兜底。
func (c *Config) GlobalDockerPrefetchEnabled() bool {
	if c.DockerPrefetchEnabled == nil {
		return true
	}
	return *c.DockerPrefetchEnabled
}

// GlobalDockerPrefetchConcurrency 返回 docker 层预取并发数生效值：
// nil（未配置）= 缺省 4（DefaultDockerPrefetchConcurrency）；
// 显式值已经 Validate 保证 >0。
func (c *Config) GlobalDockerPrefetchConcurrency() int {
	if c.DockerPrefetchConcurrency == nil {
		return DefaultDockerPrefetchConcurrency
	}
	return *c.DockerPrefetchConcurrency
}

// GlobalDockerPartialResumeEnabled 返回 docker blob 半截保留与无感续传开关生效值：
// nil（未配置）= 开启（默认开）；显式 false 关闭。
// 方法内做 nil 防御，供未经过 Validate 的构造场景兜底（布尔键无额外校验约束）。
func (c *Config) GlobalDockerPartialResumeEnabled() bool {
	if c.DockerPartialResumeEnabled == nil {
		return true
	}
	return *c.DockerPartialResumeEnabled
}

// GlobalDockerMultiSourceEnabled 返回 docker 可变目标多源并发回源开关生效值：
// nil（未配置）= 开启（默认开）；显式 false 关闭。
// 方法内做 nil 防御，供未经过 Validate 的构造场景兜底（布尔键无额外校验约束，
// 与 docker-partial-resume-enabled 同款——布尔键只有开/关两态，无取值范围可校验）。
func (c *Config) GlobalDockerMultiSourceEnabled() bool {
	if c.DockerMultiSourceEnabled == nil {
		return true
	}
	return *c.DockerMultiSourceEnabled
}

// GlobalDockerResumeClientGoneGrace 返回 docker blob 半截续传「客户端断开宽限终止」的
// 宽限时长生效值：nil（未配置）= 缺省 2s（DefaultDockerResumeClientGoneGrace）；
// 显式 <=0 = 0（关闭宽限终止，维持旧版「继续读完填缓存」语义——<=0 是合法的关闭写法，
// 负数同样按关闭处理，Validate 不拒绝）。
// 方法内做 nil 防御，供未经过 Validate 的构造场景兜底。
func (c *Config) GlobalDockerResumeClientGoneGrace() time.Duration {
	if c.DockerResumeClientGoneGrace == nil {
		return DefaultDockerResumeClientGoneGrace
	}
	return c.DockerResumeClientGoneGrace.D()
}

// ProgressLogInterval 返回全局流式透传进度日志的输出间隔生效值：
// nil（未配置）= 缺省 10s（DefaultProgressLogInterval）；显式 <=0 = 0（关闭进度日志）。
// 方法内做 nil 防御，供未经过 Validate 的构造场景兜底，供 ResolveOptions 复用。
func (c *Config) ProgressLogInterval() time.Duration {
	if c.Log.ProgressInterval == nil {
		return DefaultProgressLogInterval
	}
	return c.Log.ProgressInterval.D()
}

// ProgressSummaryEnabled 返回活跃下载周期进度汇总开关生效值：nil（未配置）= 开启
// （默认开）；显式 false 关闭（不启动汇总 goroutine，不输出任何汇总日志）。
// 方法内做 nil 防御，供未经过 Validate 的构造场景兜底（布尔键无额外校验约束）。
func (c *Config) ProgressSummaryEnabled() bool {
	if c.Log.ProgressSummaryEnabled == nil {
		return true
	}
	return *c.Log.ProgressSummaryEnabled
}

// ProgressSummaryInterval 返回活跃下载周期进度汇总的输出间隔生效值：
// nil（未配置）= 缺省 10s（DefaultProgressSummaryInterval）；显式 <=0 = 0（关闭周期汇总）。
// 1.6.0 起同时是面板模式（LOG_TYPE=line|json）「汇总」块的独立节拍间隔（与面板循环
// 解耦）。方法内做 nil 防御，供未经过 Validate 的构造场景兜底。
func (c *Config) ProgressSummaryInterval() time.Duration {
	if c.Log.ProgressSummaryInterval == nil {
		return DefaultProgressSummaryInterval
	}
	return c.Log.ProgressSummaryInterval.D()
}

// 通用环境变量覆盖层的环境变量名（分片覆盖层 P0-6 + 管理令牌 + 汇总间隔 + 面板间隔）。
//
// 优先级：**env > 规则级 > 全局 > 默认**。除 PROXY_CACHE_CHUNK_MAX_INFLIGHT（进程级，
// 无规则级，直接写回全局配置）、PROXY_CACHE_ADMIN_TOKEN、
// PROXY_CACHE_PROGRESS_SUMMARY_INTERVAL 与 PROXY_CACHE_LOG_PANEL_INTERVAL（同为
// 进程级/全局级，直接写回对应全局字段）外，
// 其余全部在 ResolveOptions 末尾（规则合并之后）应用，
// 因此规则级配置无法盖掉运维的救火动作。非法值在 Load 阶段直接报错（启动快速失败）。
const (
	// EnvAdminToken 管理命令令牌（覆盖 admin.token；非空才生效，环境变量优先于配置文件）。
	EnvAdminToken = "PROXY_CACHE_ADMIN_TOKEN"
	// EnvChunkMaxInflight 进程级在飞分片上限（0 = 只记账不限制）。
	EnvChunkMaxInflight = "PROXY_CACHE_CHUNK_MAX_INFLIGHT"
	// EnvChunkFastPerSource 快层单源在飞上限。
	EnvChunkFastPerSource = "PROXY_CACHE_CHUNK_FAST_PER_SOURCE"
	// EnvChunkSlowTier 慢层总开关（true/false）。
	EnvChunkSlowTier = "PROXY_CACHE_CHUNK_SLOW_TIER"
	// EnvChunkShardSize 常规分片大小（0 = 自动；或 4MB 这类字节串）。
	EnvChunkShardSize = "PROXY_CACHE_CHUNK_SHARD_SIZE"
	// EnvChunkFirstShardSize 首分片大小。
	EnvChunkFirstShardSize = "PROXY_CACHE_CHUNK_FIRST_SHARD_SIZE"
	// EnvChunkMaxConcurrency 自适应并发上限。
	EnvChunkMaxConcurrency = "PROXY_CACHE_CHUNK_MAX_CONCURRENCY"
	// EnvChunkConcurrency 初始分片并发路数。
	EnvChunkConcurrency = "PROXY_CACHE_CHUNK_CONCURRENCY"
	// EnvChunkSources 分片来源模式（winner / multi）。
	EnvChunkSources = "PROXY_CACHE_CHUNK_SOURCES"
	// EnvProgressSummaryInterval 活跃下载周期进度汇总间隔（覆盖
	// log.progress-summary-interval；1.6.0 起同时控制 text 模式周期汇总与面板模式
	// 「汇总」块的独立节拍）。格式与 Duration 解析一致：10s / 1m / 1800（纯数字按秒）/
	// 2d 均可；**env > yaml**（未设置时用 yaml，yaml 也未配置则默认 10s）；显式 0 或
	// 负数 = 关闭周期汇总；非法字符串启动快速失败（见 ApplyEnvOverrides）。
	EnvProgressSummaryInterval = "PROXY_CACHE_PROGRESS_SUMMARY_INTERVAL"
	// EnvLogPanelInterval 下载面板输出间隔（覆盖 log.panel-interval；仅 LOG_TYPE=line|json
	// 生效）。格式与 Duration 解析一致：10s / 1m / 1800（纯数字按秒）/ 2d 均可；**env >
	// yaml**（未设置时用 yaml，yaml 也未配置则默认 10s）；显式 0 或负数 = 关闭面板；
	// 非法字符串启动快速失败（见 ApplyEnvOverrides）。与
	// PROXY_CACHE_PROGRESS_SUMMARY_INTERVAL 各管各的节拍，互不影响。
	EnvLogPanelInterval = "PROXY_CACHE_LOG_PANEL_INTERVAL"
)

// chunkEnvOverrides 解析后的环境变量覆盖层（nil 字段 = 未设置该 env，不覆盖）。
type chunkEnvOverrides struct {
	fastPerSource  *int
	slowTier       *bool
	shardSize      *int64
	firstShardSize *int64
	maxConcurrency *int
	concurrency    *int
	sources        *string
}

// parseChunkEnvOverrides 解析分片相关的环境变量（getenv 便于单测注入）。
// 任何非法值都返回错误（绝不静默忽略：运维以为设了 env 却没生效是最危险的失效模式）。
func parseChunkEnvOverrides(getenv func(string) string) (chunkEnvOverrides, error) {
	var ov chunkEnvOverrides
	trim := func(name string) string { return strings.TrimSpace(getenv(name)) }
	parseInt := func(name, v, hint string) (int, error) {
		n, err := strconv.Atoi(v)
		if err != nil {
			return 0, fmt.Errorf("环境变量 %s=%q 非法：%s（%s）", name, v, "必须是整数", hint)
		}
		return n, nil
	}
	parseBool := func(name, v string) (bool, error) {
		switch strings.ToLower(v) {
		case "1", "true", "yes", "on":
			return true, nil
		case "0", "false", "no", "off":
			return false, nil
		default:
			return false, fmt.Errorf("环境变量 %s=%q 非法：只支持 true/false（也接受 1/0、yes/no、on/off）", name, v)
		}
	}
	parseSize := func(name, v string) (int64, error) {
		n, err := ParseBytes(v)
		if err != nil {
			return 0, fmt.Errorf("环境变量 %s=%q 非法：%v（0 = 自动档；否则支持 4MB / 32MB 等写法）", name, v, err)
		}
		if n < 0 {
			return 0, fmt.Errorf("环境变量 %s=%q 不能为负数（0 = 自动档）", name, v)
		}
		if n != 0 && (n < ChunkedShardMinSize || n > ChunkedShardMaxSize) {
			return 0, fmt.Errorf("环境变量 %s=%q 超出取值范围 [3MB, 100MB]（0 = 自动档）", name, v)
		}
		return n, nil
	}
	if v := trim(EnvChunkFastPerSource); v != "" {
		n, err := parseInt(EnvChunkFastPerSource, v,
			fmt.Sprintf("取值范围 [%d, %d]（默认 %d）", ChunkedDownloadFastPerSourceMin,
				ChunkedDownloadFastPerSourceMax, DefaultChunkedDownloadFastPerSource))
		if err != nil {
			return ov, err
		}
		if n < ChunkedDownloadFastPerSourceMin || n > ChunkedDownloadFastPerSourceMax {
			return ov, fmt.Errorf("环境变量 %s=%d 超出取值范围 [%d, %d]（默认 %d）",
				EnvChunkFastPerSource, n, ChunkedDownloadFastPerSourceMin,
				ChunkedDownloadFastPerSourceMax, DefaultChunkedDownloadFastPerSource)
		}
		ov.fastPerSource = &n
	}
	if v := trim(EnvChunkSlowTier); v != "" {
		b, err := parseBool(EnvChunkSlowTier, v)
		if err != nil {
			return ov, err
		}
		ov.slowTier = &b
	}
	if v := trim(EnvChunkShardSize); v != "" {
		n, err := parseSize(EnvChunkShardSize, v)
		if err != nil {
			return ov, err
		}
		ov.shardSize = &n
	}
	if v := trim(EnvChunkFirstShardSize); v != "" {
		n, err := parseSize(EnvChunkFirstShardSize, v)
		if err != nil {
			return ov, err
		}
		ov.firstShardSize = &n
	}
	if v := trim(EnvChunkMaxConcurrency); v != "" {
		n, err := parseInt(EnvChunkMaxConcurrency, v, "取值范围 [2, 40]")
		if err != nil {
			return ov, err
		}
		if n < 2 || n > 40 {
			return ov, fmt.Errorf("环境变量 %s=%d 超出取值范围 [2, 40]", EnvChunkMaxConcurrency, n)
		}
		ov.maxConcurrency = &n
	}
	if v := trim(EnvChunkConcurrency); v != "" {
		n, err := parseInt(EnvChunkConcurrency, v, "取值范围 [2, 40]")
		if err != nil {
			return ov, err
		}
		if n < 2 || n > 40 {
			return ov, fmt.Errorf("环境变量 %s=%d 超出取值范围 [2, 40]", EnvChunkConcurrency, n)
		}
		ov.concurrency = &n
	}
	if v := trim(EnvChunkSources); v != "" {
		s := strings.ToLower(v)
		if s != ChunkedDownloadSourcesWinner && s != ChunkedDownloadSourcesMulti {
			return ov, fmt.Errorf("环境变量 %s=%q 非法：只支持 %q 或 %q",
				EnvChunkSources, v, ChunkedDownloadSourcesWinner, ChunkedDownloadSourcesMulti)
		}
		ov.sources = &s
	}
	// 两个并发 env 同时设置时校验大小关系（初始路数不得大于上限），避免 env 自相矛盾。
	if ov.concurrency != nil && ov.maxConcurrency != nil && *ov.concurrency > *ov.maxConcurrency {
		return ov, fmt.Errorf("环境变量 %s=%d 不得大于 %s=%d（初始路数不能超过上限）",
			EnvChunkConcurrency, *ov.concurrency, EnvChunkMaxConcurrency, *ov.maxConcurrency)
	}
	return ov, nil
}

// ApplyEnvOverrides 应用环境变量覆盖层（LOG_TYPE + 管理令牌 + 汇总间隔 + 面板间隔 +
// 分片相关 8 个 env），环境变量优先于配置文件。在 Load 末尾调用一次；未设置时零改动。
// 非法值返回错误（启动快速失败），绝不静默忽略。
//
// 生效层级说明（写清楚避免歧义）：
//   - LOG_TYPE 直接写回 Log.Type；
//   - PROXY_CACHE_ADMIN_TOKEN 直接写回 Admin.Token；
//   - PROXY_CACHE_PROGRESS_SUMMARY_INTERVAL 直接写回 Log.ProgressSummaryInterval
//     （env > yaml；0 或负数 = 关闭周期汇总，负数随后被 Validate 归一化为 0）；
//   - PROXY_CACHE_LOG_PANEL_INTERVAL 直接写回 Log.PanelInterval（env > yaml；0 或
//     负数 = 关闭面板，负数随后被 Validate 归一化为 0）；
//   - PROXY_CACHE_CHUNK_MAX_INFLIGHT 是**进程级**配置、无规则级，直接写回
//     ChunkedDownloadMaxInflight（随后由 main 调用 proxy.ConfigureChunkQuota 生效）；
//   - 其余 6 个 env 存进 envOverrides，由 ResolveOptions 末尾在规则合并**之后**应用，
//     因此 env 永远压过规则级（救火路径不会被规则配置盖掉）。
func (c *Config) ApplyEnvOverrides() error {
	if v := strings.TrimSpace(os.Getenv("LOG_TYPE")); v != "" {
		c.Log.Type = strings.ToLower(v)
	}
	// 管理令牌环境变量覆盖：空值/纯空白按未设置处理（避免容器空环境变量覆盖配置文件令牌）
	if v := strings.TrimSpace(os.Getenv(EnvAdminToken)); v != "" {
		c.Admin.Token = v
	}
	// 活跃下载周期进度汇总间隔覆盖（1.6.0，优先级 **env > yaml**）：这里直接写回
	// Log.ProgressSummaryInterval——ApplyEnvOverrides 在 Load 内先于 Validate 执行，
	// 因此 env 永远盖过 yaml 同名键（未设置时零改动，yaml 配置或默认 10s 生效）；
	// 随后 Validate 的「负数归一化为 0」同样作用于 env 值。非法值在此报错（启动快速
	// 失败），绝不静默忽略。
	if v := strings.TrimSpace(os.Getenv(EnvProgressSummaryInterval)); v != "" {
		d, perr := ParseDuration(v)
		if perr != nil {
			return fmt.Errorf("环境变量 %s=%q 非法：%v（支持 10s / 1m / 1800（纯数字按秒）/ 2d 等写法；0 或负数 = 关闭周期汇总）",
				EnvProgressSummaryInterval, v, perr)
		}
		if d < 0 {
			d = 0 // 与 yaml「显式负数归一化为 0（关闭）」同口径
		}
		iv := Duration(d)
		c.Log.ProgressSummaryInterval = &iv
	}
	// 下载面板输出间隔覆盖（1.6.0，优先级 **env > yaml**）：与上方汇总间隔同款写法，
	// 直接写回 Log.PanelInterval——ApplyEnvOverrides 在 Load 内先于 Validate 执行，
	// 因此 env 永远盖过 yaml 同名键（未设置时零改动，yaml 配置或默认 10s 生效）；
	// 随后 Validate 的「负数归一化为 0（关闭面板）」同样作用于 env 值。非法值在此报错
	//（启动快速失败），绝不静默忽略。
	if v := strings.TrimSpace(os.Getenv(EnvLogPanelInterval)); v != "" {
		d, perr := ParseDuration(v)
		if perr != nil {
			return fmt.Errorf("环境变量 %s=%q 非法：%v（支持 10s / 1m / 1800（纯数字按秒）/ 2d 等写法；0 或负数 = 关闭面板）",
				EnvLogPanelInterval, v, perr)
		}
		if d < 0 {
			d = 0 // 与 yaml「显式负数归一化为 0（关闭）」同口径
		}
		iv := Duration(d)
		c.Log.PanelInterval = &iv
	}
	ov, err := parseChunkEnvOverrides(os.Getenv)
	if err != nil {
		return err
	}
	c.envOverrides = ov
	abOv, abErr := parseABEnvOverrides(os.Getenv)
	if abErr != nil {
		return abErr
	}
	c.abEnv = abOv
	if err := c.parseProcessABEnv(os.Getenv); err != nil {
		return err
	}
	if v := strings.TrimSpace(os.Getenv(EnvChunkMaxInflight)); v != "" {
		n, perr := strconv.Atoi(v)
		if perr != nil || n < 0 {
			return fmt.Errorf("环境变量 %s=%q 非法：必须是非负整数（0 = 只记账不限制，默认 %d）",
				EnvChunkMaxInflight, v, DefaultChunkedDownloadMaxInflight)
		}
		c.ChunkedDownloadMaxInflight = &n
	}
	return nil
}

// applyChunkEnvOverridesToOptions 把已解析的 env 覆盖层应用到单次请求的最终 Options
// （ResolveOptions 末尾调用：此时规则级合并已完成，env 因此拥有最高优先级）。
func (c *Config) applyChunkEnvOverridesToOptions(o *Options) {
	if o == nil {
		return
	}
	ov := c.envOverrides
	if ov.fastPerSource != nil {
		o.ChunkedDownloadFastPerSource = *ov.fastPerSource
	}
	if ov.slowTier != nil {
		o.ChunkedDownloadSlowTierEnabled = *ov.slowTier
	}
	if ov.shardSize != nil {
		o.ChunkedDownloadShardSize = ClampChunkShardSize(*ov.shardSize)
	}
	if ov.firstShardSize != nil {
		if v := ClampChunkShardSize(*ov.firstShardSize); v > 0 {
			o.ChunkedDownloadFirstShardSize = v
		} else {
			o.ChunkedDownloadFirstShardSize = DefaultChunkedDownloadFirstShardSize
		}
	}
	if ov.sources != nil {
		o.ChunkedDownloadSources = normalizeChunkedSources(*ov.sources)
	}
	if ov.concurrency != nil || ov.maxConcurrency != nil {
		lanes := o.ChunkedDownloadConcurrency
		maxLanes := o.ChunkedDownloadMaxConcurrency
		if ov.concurrency != nil {
			lanes = *ov.concurrency
		}
		if ov.maxConcurrency != nil {
			maxLanes = *ov.maxConcurrency
		}
		// 复用全局同一套钳制，保持不变量：上限 [2,40]、初始路数 <= 上限。
		o.ChunkedDownloadConcurrency, o.ChunkedDownloadMaxConcurrency =
			resolveChunkedLanes(&lanes, &maxLanes)
	}
}

// LogType 返回日志输出模式生效值：text（默认）/ line / json。
// 未经过 Validate 的构造场景（测试直接拼 Config）按 text 兜底——text 是零回归路径。
func (c *Config) LogType() string {
	switch strings.ToLower(strings.TrimSpace(c.Log.Type)) {
	case LogTypeLine:
		return LogTypeLine
	case LogTypeJSON:
		return LogTypeJSON
	default:
		return LogTypeText
	}
}

// LogPanelInterval 返回下载面板输出间隔生效值：nil（未配置）= 缺省 10s
// （DefaultLogPanelInterval，1.6.0 起从 30s 收紧）；显式 <=0 = 0（关闭面板）。方法内做
// nil 防御。
func (c *Config) LogPanelInterval() time.Duration {
	if c.Log.PanelInterval == nil {
		return DefaultLogPanelInterval
	}
	return c.Log.PanelInterval.D()
}

// LogPanelEnabled 面板是否启用：仅 type=line|json 且间隔 > 0 时启用（text 模式永不启用，
// 保证默认路径零回归）。
func (c *Config) LogPanelEnabled() bool {
	return c.LogType() != LogTypeText && c.LogPanelInterval() > 0
}

// LogLevel 返回 log.level 对应的 slog.Level。必须在 Validate 之后调用
// （归一化结果存于私有字段 logLevel）；未经过 Validate 的构造场景兜底返回 Info。
func (c *Config) LogLevel() slog.Level {
	if c.logLevel == slog.LevelInfo {
		return slog.LevelInfo
	}
	return c.logLevel
}

// BuildMatchStr 构造域名规则匹配串「http://<入站Host>/<目标>」整串：
// Host 归一化为小写并去除首尾空白；target 可为完整目标 URL，也可为路径目标
// （不带 scheme，如 v2/xxx/manifests/latest）。域名规则的 match/exclude 匹配、
// 路径目标请求的 allow-list / deny-list 匹配与路径目标的缓存 key 输入均使用该整串。
func BuildMatchStr(host, target string) string {
	return "http://" + strings.ToLower(strings.TrimSpace(host)) + "/" + target
}

// targetKindOf 返回请求目标类型标识（日志用，与 proxy 包的 targetKind 同语义）：
// full-url（完整 URL 目标请求，fullURL=true）/ path（路径目标请求，fullURL=false）。
// 供 ResolveOptions 的规则 type 过滤留痕使用。
func targetKindOf(fullURL bool) string {
	if fullURL {
		return "full-url"
	}
	return "path"
}

// ResolveOptions 把全局配置与第一条命中「入站 Host + 目标」且请求类型相符的域名规则
// 覆盖项合并，返回该请求最终生效的配置。必须在 Validate 之后调用。
//
// fullURL 标识请求目标类型（与 proxy.ExtractTarget 的 fullURL 语义一致）：
// true = 完整 URL 请求（如 /https://raw.githubusercontent.com/...），
// false = 路径目标请求（如 docker registry 的 /v2/xxx/manifests/latest）。
// 它仅参与规则的 type 请求类型过滤（type: docker 仅承接路径目标 / type: web 仅承接
// 完整 URL / 留空不过滤），不影响 match/exclude 的匹配串构造。
//
// 域名规则匹配串构造为「http://<入站Host>/<目标>」整串（Host 归一化为小写并去除
// 首尾空白），规则 match 与 exclude 均对该整串做非锚定匹配：既支持按入站域名路由
// （如 match: 'http://github\.path\..+'），也兼容旧的目标 URL 正则写法；
// 路径目标请求（targetURL 不带 scheme，如 docker registry 的 /v2/xxx/manifests/latest）
// 同样按该整串匹配（形如 http://registry-proxy-cache.xxx:5480/v2/xxx/manifests/latest）。
// 注意：完整 URL 请求的缓存 key（目标 URL 的 sha256）与 allow-list / deny-list 匹配
// 仍只对目标 URL 进行，不受入站 Host 影响；路径目标请求则对「http://<入站Host>/<路径目标>」
// 整串做 ACL 匹配与缓存 key 输入（见 proxy 包），把入站 Host 纳入以保持拦截能力并避免跨域名缓存污染。
func (c *Config) ResolveOptions(host, targetURL string, fullURL bool) Options {
	// //////////////////  全局默认值  start  ////////////////////////////////////////////////
	o := Options{
		CacheEnabled:              c.Cache.Enabled,
		CacheTTL:                  c.GlobalCacheTTL(),
		CachePath:                 c.Cache.Path,
		CacheCleanInterval:        c.Cache.CleanInterval.D(),
		HTTPProxy:                 strings.TrimSpace(c.HTTPProxy),
		URLRedirect:               c.URLRedirect,
		InsecureSkipVerify:        c.InsecureSkipVerify,
		SuccessCheck:              c.SuccessCheck,
		FallbackDirect:            c.fallbackDirect(),
		HTTPTimeout:               c.GlobalHTTPTimeout(),
		ReadTimeout:               c.GlobalReadTimeout(),
		ConnectTimeout:            c.GlobalConnectTimeout(),
		URLRedirectItemErrorRetry: c.GlobalURLRedirectItemErrorRetry(),
		URLRedirectAllErrorRetry:  c.GlobalURLRedirectAllErrorRetry(),
		URLRedirectProbeTimeout:   c.GlobalURLRedirectProbeTimeout(),
		URLRedirectHedgeDelay:     c.GlobalURLRedirectHedgeDelay(),
		ProgressLogInterval:       c.ProgressLogInterval(),
		SlowDownloadSpeed:         c.GlobalSlowDownloadSpeed(),
		SlowDownloadWindow:        c.GlobalSlowDownloadWindow(),
		SlowDownloadMinRemaining:  c.GlobalSlowDownloadMinRemaining(),
		SlowDownloadMaxBehind:     c.GlobalSlowDownloadMaxBehind(),
		BlobConcurrencyInterval:   c.GlobalBlobConcurrencyInterval(),

		// 候选速度记忆 + 熔断（放行顺序）与完整 URL 目标多源加速的全局生效值
		URLRedirectSpeedAware:      c.GlobalURLRedirectSpeedAware(),
		URLRedirectSpeedTTL:        c.GlobalURLRedirectSpeedTTL(),
		URLRedirectSpeedMinSamples: c.GlobalURLRedirectSpeedMinSamples(),
		URLRedirectBreakerFailures: c.GlobalURLRedirectBreakerFailures(),
		URLRedirectBreakerCooldown: c.GlobalURLRedirectBreakerCooldown(),
		SlowDownloadURLTargets:     c.GlobalSlowDownloadURLTargets(),
		SlowDownloadURLMinSize:     c.GlobalSlowDownloadURLMinSize(),

		// 真分片下载（Range 分片并发）的全局生效值：并发路数与上限由 resolveChunkedLanes
		// 统一钳制（缺省 4 / 上限 16）；多源分片的其余参数由各自 getter 归一化。
		ChunkedDownloadEnabled:          c.GlobalChunkedDownloadEnabled(),
		ChunkedDownloadConcurrency:      c.GlobalChunkedDownloadConcurrency(),
		ChunkedDownloadMaxConcurrency:   c.GlobalChunkedDownloadMaxConcurrency(),
		ChunkedDownloadMinSize:          c.GlobalChunkedDownloadMinSize(),
		ChunkedDownloadAdaptive:         c.GlobalChunkedDownloadAdaptive(),
		ChunkedDownloadSources:          c.GlobalChunkedDownloadSources(),
		ChunkedDownloadMaxSources:       c.GlobalChunkedDownloadMaxSources(),
		ChunkedDownloadShardSize:        c.GlobalChunkedDownloadShardSize(),
		ChunkedDownloadFirstShardSize:   c.GlobalChunkedDownloadFirstShardSize(),
		ChunkedDownloadPerSource:        c.GlobalChunkedDownloadPerSource(),
		ChunkedDownloadFastPerSource:    c.GlobalChunkedDownloadFastPerSource(),
		ChunkedDownloadSlowTierEnabled:  c.GlobalChunkedDownloadSlowTierEnabled(),
		ChunkedDownloadSlowTierMaxLanes: c.GlobalChunkedDownloadSlowTierMaxLanes(),
		ChunkedDownloadMaxInflight:      c.GlobalChunkedDownloadMaxInflight(),
		ChunkedDownloadShardRace:        c.GlobalChunkedDownloadShardRace(),
		ChunkedDownloadRangeProbe:       c.GlobalChunkedDownloadRangeProbe(),
		// work-stealing 新调度模式（默认关闭；规则级覆盖在下方）
		ChunkedDownloadWorkStealing:    c.GlobalChunkedDownloadWorkStealing(),
		ChunkedDownloadBlockSize:       c.GlobalChunkedDownloadBlockSize(),
		ChunkedDownloadVerifyEnabled:   c.GlobalChunkedDownloadVerifyEnabled(),
		ChunkedDownloadVerifyThreads:   c.GlobalChunkedDownloadVerifyThreads(),
		ChunkedDownloadVerifyBlockSize: c.GlobalChunkedDownloadVerifyBlockSize(),
		ChunkedDownloadTailRaceEnabled: c.GlobalChunkedDownloadTailRaceEnabled(),
		ChunkedDownloadTailRaceBlocks:  c.GlobalChunkedDownloadTailRaceBlocks(),

		// 全局是否显式配置过探测预算：false 时 docker blob 目标可套用更大的 blob 缺省
		//（见 Options.CandidateProbeTimeoutFor）
		URLRedirectProbeTimeoutExplicit: c.URLRedirectProbeTimeout != nil,
	}
	// 新功能配置全局默认值（总开关默认 false；子开关默认值只在总开关开时生效）
	c.applyABGlobalDefaults(&o)
	// //////////////////  全局默认值  end  ////////////////////////////////////////////////

	// //////////////////  构造规则匹配串（入站 Host + 目标）  start  ////////////////////////////////////////////////
	// 形如 http://github.path.proxy-cache.xxx.sslip.io/https://raw.githubusercontent.com/...
	//（路径目标请求同理：http://<入站Host>/v2/xxx/manifests/latest）
	matchStr := BuildMatchStr(host, targetURL)
	// //////////////////  构造规则匹配串（入站 Host + 目标）  end  ////////////////////////////////////////////////

	// //////////////////  应用第一条命中的域名规则覆盖项  start  ////////////////////////////////////////////////
	for i := range c.DomainRules {
		r := &c.DomainRules[i]

		// 请求类型过滤：发生在 match/exclude 匹配之前——规则配置了 type 且与请求类型
		// 不符时直接跳过该规则（不消耗 match/exclude 判定），继续向下尝试后续规则。
		//   - type: docker 仅承接路径目标请求（fullURL=false，target_kind=path）；
		//   - type: web 仅承接完整 URL 请求（fullURL=true，target_kind=full-url）；
		//   - type 为空（未配置）= 不过滤，任何请求类型都可参与本规则匹配（默认，兼容旧配置）。
		if r.Type != "" {
			// 规则期望的请求类型：docker=路径目标 / web=完整 URL
			wantFullURL := r.Type == RuleTypeWeb
			if wantFullURL != fullURL {
				slog.Debug("域名规则请求类型不符，跳过",
					"rule", r.Label(), "rule_type", r.Type, "target_kind", targetKindOf(fullURL))
				continue
			}
		}

		// match 命中且该规则所有 exclude 均不命中才应用；
		// 被 exclude 排除的规则视为不匹配，继续向下尝试后续规则。
		matched, excluded := r.matchResult(matchStr)
		slog.Debug("域名规则匹配", "rule", r.Label(), "matched", matched, "excluded", excluded)
		if !matched || excluded {
			continue
		}
		if r.Cache.Enabled != nil {
			o.CacheEnabled = *r.Cache.Enabled
		}
		if r.Cache.TTL != nil {
			o.CacheTTL = r.Cache.TTL.D()
		}
		// 规则可配独立缓存目录：trim 后非空才覆盖（空 = 未配置，沿用全局 cache.path）
		if r.Cache.Path != nil {
			if p := strings.TrimSpace(*r.Cache.Path); p != "" {
				o.CachePath = p
			}
		}
		if r.Cache.CleanInterval != nil {
			o.CacheCleanInterval = r.Cache.CleanInterval.D()
		}
		if r.HTTPProxy != nil {
			o.HTTPProxy = strings.TrimSpace(*r.HTTPProxy)
		}
		if r.URLRedirect != nil {
			o.URLRedirect = *r.URLRedirect
		}
		// 规则级 insecure-skip-verify 显式覆盖全局（nil = 沿用全局；候选对象的显式值
		// 优先级更高，在 proxy 层经 Options.CandidateInsecureSkipVerify 逐候选解析）
		if r.InsecureSkipVerify != nil {
			o.InsecureSkipVerify = *r.InsecureSkipVerify
		}
		// 规则级上游凭据（token dance 缺省凭据；nil = 未配置，候选路径再按候选对象
		// 显式 auth 覆盖，在 proxy 层经 Options.CandidateAuth 逐候选解析）
		if r.Auth != nil {
			o.Auth = r.Auth
		}
		if r.SuccessCheck != nil {
			o.SuccessCheck = *r.SuccessCheck
		}
		if r.FallbackDirect != nil {
			o.FallbackDirect = *r.FallbackDirect
		}
		// 超时/重试覆盖：规则没配（nil）沿用全局值；read-timeout 特殊——规则未配置
		// read-timeout 时回落到规则的 timeout（旧字段退化别名），仍未配置才是全局值
		if r.HTTPTimeout != nil {
			o.HTTPTimeout = r.HTTPTimeout.D()
		}
		switch {
		case r.ReadTimeout != nil:
			o.ReadTimeout = r.ReadTimeout.D()
		case r.Timeout != nil:
			o.ReadTimeout = r.Timeout.D()
		}
		if r.ConnectTimeout != nil {
			o.ConnectTimeout = r.ConnectTimeout.D()
		}
		if r.URLRedirectItemErrorRetry != nil {
			o.URLRedirectItemErrorRetry = *r.URLRedirectItemErrorRetry
		}
		if r.URLRedirectAllErrorRetry != nil {
			o.URLRedirectAllErrorRetry = *r.URLRedirectAllErrorRetry
		}
		if r.URLRedirectProbeTimeout != nil {
			o.URLRedirectProbeTimeout = r.URLRedirectProbeTimeout.D()
			// 规则级显式配置同样优先于 blob 缺省（见 Options.CandidateProbeTimeoutFor）
			o.URLRedirectProbeTimeoutExplicit = true
		}
		if r.URLRedirectHedgeDelay != nil {
			o.URLRedirectHedgeDelay = r.URLRedirectHedgeDelay.D()
		}
		// 慢速升级多源并发续传覆盖：规则没配（nil）沿用全局值；规则 type 记入 RuleType
		//（归一化生效值），供 proxy 层做「仅 type=docker 生效」的类型门控
		if r.SlowDownloadSpeed != nil {
			o.SlowDownloadSpeed = r.SlowDownloadSpeed.Int64()
		}
		if r.SlowDownloadWindow != nil {
			o.SlowDownloadWindow = r.SlowDownloadWindow.D()
		}
		if r.SlowDownloadMinRemaining != nil {
			o.SlowDownloadMinRemaining = r.SlowDownloadMinRemaining.Int64()
		}
		if r.SlowDownloadMaxBehind != nil {
			o.SlowDownloadMaxBehind = r.SlowDownloadMaxBehind.Int64()
		}
		if r.BlobConcurrencyInterval != nil {
			o.BlobConcurrencyInterval = r.BlobConcurrencyInterval.D()
		}
		// 完整 URL 目标多源加速覆盖（规则没配沿用全局；不要求 type: docker）
		if r.SlowDownloadURLTargets != nil {
			o.SlowDownloadURLTargets = *r.SlowDownloadURLTargets
		}
		if r.SlowDownloadURLMinSize != nil {
			o.SlowDownloadURLMinSize = r.SlowDownloadURLMinSize.Int64()
		}
		// 真分片下载覆盖（规则没配沿用全局；规则级并发数值与全局值一起重新钳制，
		// 避免「规则初始路数 8 + 全局上限 4」这类组合留下越界状态）
		if r.ChunkedDownloadEnabled != nil {
			o.ChunkedDownloadEnabled = *r.ChunkedDownloadEnabled
		}
		if r.ChunkedDownloadMinSize != nil {
			o.ChunkedDownloadMinSize = r.ChunkedDownloadMinSize.Int64()
		}
		if r.ChunkedDownloadAdaptive != nil {
			o.ChunkedDownloadAdaptive = *r.ChunkedDownloadAdaptive
		}
		if r.ChunkedDownloadSources != nil {
			o.ChunkedDownloadSources = normalizeChunkedSources(*r.ChunkedDownloadSources)
		}
		if r.ChunkedDownloadMaxSources != nil && *r.ChunkedDownloadMaxSources > 0 {
			o.ChunkedDownloadMaxSources = *r.ChunkedDownloadMaxSources
			if o.ChunkedDownloadMaxSources < ChunkedDownloadMaxSourcesMin {
				o.ChunkedDownloadMaxSources = ChunkedDownloadMaxSourcesMin
			}
			if o.ChunkedDownloadMaxSources > ChunkedDownloadMaxSourcesMax {
				o.ChunkedDownloadMaxSources = ChunkedDownloadMaxSourcesMax
			}
		}
		if r.ChunkedDownloadShardSize != nil {
			o.ChunkedDownloadShardSize = ClampChunkShardSize(r.ChunkedDownloadShardSize.Int64())
		}
		if r.ChunkedDownloadFirstShardSize != nil {
			if v := ClampChunkShardSize(r.ChunkedDownloadFirstShardSize.Int64()); v > 0 {
				o.ChunkedDownloadFirstShardSize = v
			}
		}
		if r.ChunkedDownloadPerSource != nil && *r.ChunkedDownloadPerSource > 0 {
			o.ChunkedDownloadPerSource = *r.ChunkedDownloadPerSource
			if o.ChunkedDownloadPerSource > 4 {
				o.ChunkedDownloadPerSource = 4
			}
		}
		if r.ChunkedDownloadFastPerSource != nil && *r.ChunkedDownloadFastPerSource > 0 {
			o.ChunkedDownloadFastPerSource = *r.ChunkedDownloadFastPerSource
			if o.ChunkedDownloadFastPerSource < ChunkedDownloadFastPerSourceMin {
				o.ChunkedDownloadFastPerSource = ChunkedDownloadFastPerSourceMin
			}
			if o.ChunkedDownloadFastPerSource > ChunkedDownloadFastPerSourceMax {
				o.ChunkedDownloadFastPerSource = ChunkedDownloadFastPerSourceMax
			}
		}
		if r.ChunkedDownloadSlowTierEnabled != nil {
			o.ChunkedDownloadSlowTierEnabled = *r.ChunkedDownloadSlowTierEnabled
		}
		if r.ChunkedDownloadSlowTierMaxLanes != nil && *r.ChunkedDownloadSlowTierMaxLanes > 0 {
			o.ChunkedDownloadSlowTierMaxLanes = *r.ChunkedDownloadSlowTierMaxLanes
			if o.ChunkedDownloadSlowTierMaxLanes > ChunkedDownloadSlowTierMaxLanesMax {
				o.ChunkedDownloadSlowTierMaxLanes = ChunkedDownloadSlowTierMaxLanesMax
			}
		}
		if r.ChunkedDownloadShardRace != nil {
			o.ChunkedDownloadShardRace = *r.ChunkedDownloadShardRace
		}
		if r.ChunkedDownloadRangeProbe != nil {
			o.ChunkedDownloadRangeProbe = *r.ChunkedDownloadRangeProbe
		}
		if r.ChunkedDownloadWorkStealing != nil {
			o.ChunkedDownloadWorkStealing = *r.ChunkedDownloadWorkStealing
		}
		if r.ChunkedDownloadBlockSize != nil {
			o.ChunkedDownloadBlockSize = normalizeChunkWSBlockSize(r.ChunkedDownloadBlockSize,
				DefaultChunkedDownloadBlockSize, ChunkedDownloadBlockSizeMin, ChunkedDownloadBlockSizeMax)
		}
		if r.ChunkedDownloadVerifyEnabled != nil {
			o.ChunkedDownloadVerifyEnabled = *r.ChunkedDownloadVerifyEnabled
		}
		if r.ChunkedDownloadVerifyThreads != nil {
			// 规则级显式 0 = 回落默认 2（不继承全局；nil 才继承全局）：区分 nil / 0。
			v := *r.ChunkedDownloadVerifyThreads
			if v <= 0 {
				v = DefaultChunkedDownloadVerifyThreads
			}
			if v < ChunkedDownloadVerifyThreadsMin {
				v = ChunkedDownloadVerifyThreadsMin
			}
			if v > ChunkedDownloadVerifyThreadsMax {
				v = ChunkedDownloadVerifyThreadsMax
			}
			o.ChunkedDownloadVerifyThreads = v
		}
		if r.ChunkedDownloadVerifyBlockSize != nil {
			o.ChunkedDownloadVerifyBlockSize = normalizeChunkWSBlockSize(r.ChunkedDownloadVerifyBlockSize,
				DefaultChunkedDownloadVerifyBlockSize, ChunkedDownloadVerifyBlockSizeMin, ChunkedDownloadVerifyBlockSizeMax)
		}
		if r.ChunkedDownloadTailRaceEnabled != nil {
			o.ChunkedDownloadTailRaceEnabled = *r.ChunkedDownloadTailRaceEnabled
		}
		if r.ChunkedDownloadTailRaceBlocks != nil {
			// 规则级显式 0 = 回落默认 2（不继承全局；nil 才继承全局）：区分 nil / 0。
			v := *r.ChunkedDownloadTailRaceBlocks
			if v <= 0 {
				v = DefaultChunkedDownloadTailRaceBlocks
			}
			if v < ChunkedDownloadTailRaceBlocksMin {
				v = ChunkedDownloadTailRaceBlocksMin
			}
			if v > ChunkedDownloadTailRaceBlocksMax {
				v = ChunkedDownloadTailRaceBlocksMax
			}
			o.ChunkedDownloadTailRaceBlocks = v
		}
		// A/B 多源分片新配置规则级覆盖
		applyABRuleOverrides(&o, r)
		o.ChunkedDownloadConcurrency, o.ChunkedDownloadMaxConcurrency = resolveChunkedLanes(
			chunkedLaneOverride(r.ChunkedDownloadConcurrency, c.ChunkedDownloadConcurrency),
			chunkedLaneOverride(r.ChunkedDownloadMaxConcurrency, c.ChunkedDownloadMaxConcurrency))
		// 候选速度记忆 + 熔断覆盖（规则没配沿用全局）
		if r.URLRedirectSpeedAware != nil {
			o.URLRedirectSpeedAware = *r.URLRedirectSpeedAware
		}
		if r.URLRedirectSpeedTTL != nil {
			o.URLRedirectSpeedTTL = r.URLRedirectSpeedTTL.D()
		}
		if r.URLRedirectSpeedMinSamples != nil {
			o.URLRedirectSpeedMinSamples = *r.URLRedirectSpeedMinSamples
		}
		if r.URLRedirectBreakerFailures != nil {
			o.URLRedirectBreakerFailures = *r.URLRedirectBreakerFailures
		}
		if r.URLRedirectBreakerCooldown != nil {
			o.URLRedirectBreakerCooldown = r.URLRedirectBreakerCooldown.D()
		}
		o.RuleType = r.Type
		o.Rule = r.Label()
		break // 自上而下第一条命中即生效
	}
	// //////////////////  应用第一条命中的域名规则覆盖项  end  ////////////////////////////////////////////////

	// //////////////////  应用环境变量覆盖层  start  ////////////////////////////////////////////////
	// 优先级：env > 规则级 > 全局 > 默认。必须放在规则合并**之后**，否则规则级配置会把
	// 运维用 env 做的救火动作盖掉（这正是「优先级搞反会让救火手段失效」的场景）。
	// 解析在 Load 阶段（ApplyEnvOverrides，非法值启动报错），这里只应用。
	c.applyChunkEnvOverridesToOptions(&o)
	c.applyABEnvOverridesToOptions(&o)
	// //////////////////  应用环境变量覆盖层  end  ////////////////////////////////////////////////

	// //////////////////  匹配结果日志  start  ////////////////////////////////////////////////
	// 全部规则未命中时按 debug 留痕，最终生效结果（命中规则名或 global-default）按 info 输出；
	// 同时输出参与匹配的入站 Host，便于核对「match 含 Host 段时是否因 Host 不符而未命中」
	if o.Rule == "" {
		slog.Debug("未命中任何域名规则，使用全局默认配置", "host", strings.ToLower(strings.TrimSpace(host)), "target", targetURL)
	}
	rule := o.Rule
	if rule == "" {
		rule = "global-default"
	}
	slog.Info("规则匹配结果", "rule", rule, "host", strings.ToLower(strings.TrimSpace(host)), "target", targetURL)
	// //////////////////  匹配结果日志  end  ////////////////////////////////////////////////
	return o
}

// ActiveCacheDirs 返回当前配置下可能被写入的缓存目录 -> 生效清理间隔，供启动预热使用
// （启动时按此逐目录创建 Cache 实例并启动各自后台清理）。必须在 Validate 之后调用：
//   - 全局 cache.enabled 为 true 时包含全局 cache.path + 全局 clean-interval；
//   - 逐条规则判定其命中后缓存是否开启（规则 cache.enabled 显式值优先，否则沿用全局值），
//     开启则取其生效 path（未配置沿用全局 path）与生效 clean-interval（未配置沿用全局）；
//   - 同一路径首次出现的清理间隔生效（与 cache.Manager 按目录复用实例的语义一致）。
func (c *Config) ActiveCacheDirs() map[string]time.Duration {
	dirs := make(map[string]time.Duration)
	if c.Cache.Enabled {
		dirs[c.Cache.Path] = c.Cache.CleanInterval.D()
	}
	for i := range c.DomainRules {
		r := &c.DomainRules[i]
		// 规则 cache.enabled 显式值优先，否则沿用全局开关
		enabled := c.Cache.Enabled
		if r.Cache.Enabled != nil {
			enabled = *r.Cache.Enabled
		}
		if !enabled {
			continue
		}
		// 生效 path：规则未配置（trim 后为空）沿用全局目录
		path := c.Cache.Path
		if r.Cache.Path != nil {
			if p := strings.TrimSpace(*r.Cache.Path); p != "" {
				path = p
			}
		}
		// 生效 clean-interval：规则未配置沿用全局值
		clean := c.Cache.CleanInterval.D()
		if r.Cache.CleanInterval != nil {
			clean = r.Cache.CleanInterval.D()
		}
		if _, ok := dirs[path]; !ok { // 同一路径首次出现的清理间隔生效
			dirs[path] = clean
		}
	}
	return dirs
}

// CheckACL 校验目标 URL 是否被 allow-list / deny-list 放行（判定逻辑不变：
// deny-list 命中即拒绝；allow-list 非空时为白名单模式，未命中任何 allow 规则同样拒绝）。
// 额外返回命中的列表项（matched）：deny 命中时为命中的 deny 正则原文，
// allow 命中时为命中的 allow 正则原文；未命中白名单或未配置列表时为空串，
// 供调用方记录拒绝日志。
func (c *Config) CheckACL(targetURL string) (matched string, err error) {
	for _, re := range c.deny {
		if re.MatchString(targetURL) {
			return re.String(), fmt.Errorf("目标 URL 命中 deny-list 规则 %q，已拒绝代理", re.String())
		}
	}
	if len(c.allow) > 0 {
		for _, re := range c.allow {
			if re.MatchString(targetURL) {
				return re.String(), nil
			}
		}
		return "", fmt.Errorf("目标 URL 未命中 allow-list 任何规则，已拒绝代理（allow-list 非空时为白名单模式）")
	}
	return "", nil
}

// expandCandidateAuthEnv 对凭据字段做环境变量引用展开（不明文方案）：仅当字段包含
// 显式引用语法「${VAR}」才做 os.ExpandEnv 替换——纯文本（即使含 $ 不构成 ${..} 形态）
// 原样保留，避免字面量密码被误展开；引用的变量不存在时展开为空串（username 空会被
// 随后的必填校验拦下）。典型用法：password: "${HL_HOULANG_TOKEN}"，令牌经容器环境
// 变量注入（docker run -e），不落在配置文件里。Validate 阶段调用一次，展开后运行期
// 只读共享。
func expandCandidateAuthEnv(a *CandidateAuth) {
	if a == nil {
		return
	}
	if strings.Contains(a.Username, "${") {
		a.Username = os.ExpandEnv(a.Username)
	}
	if strings.Contains(a.Password, "${") {
		a.Password = os.ExpandEnv(a.Password)
	}
}

// validateCandidateAuth 校验候选/规则级上游凭据（token dance 用账号密码）：
// username 必填（trim 后非空）；password 允许空串（个别 registry 支持空密码账号）。
// 错误信息只带定位与字段名，绝不回显凭据内容。
func validateCandidateAuth(auth *CandidateAuth, where string) error {
	if auth == nil {
		return nil
	}
	if strings.TrimSpace(auth.Username) == "" {
		return fmt.Errorf("%s 缺少 username（账号必填；密码可留空）", where)
	}
	return nil
}

// validateProxyAddr 校验上游代理地址格式（支持 http/https/socks5）。
func validateProxyAddr(addr string) error {
	u, err := url.Parse(strings.TrimSpace(addr))
	if err != nil {
		return fmt.Errorf("无法解析 %q: %w", addr, err)
	}
	switch u.Scheme {
	case "http", "https", "socks5":
		if u.Host != "" {
			return nil
		}
	}
	return fmt.Errorf("%q 需为 http(s)/socks5 代理地址，例如 http://127.0.0.1:7890", addr)
}

// validateRedirectItems 校验 url-redirect 候选列表（就地去除模板首尾空白）：
//   - 每个候选的 template 必须非空、以 http(s):// 开头，且至少包含一个已知占位符——
//     $1 / ${1}，或任一已知 $http.server.header.* 变量的 $ / ${} 形式（错误信息列出全部合法写法）；
//   - 例外放行：template trim 后恰为 $1 / ${1} 视为合法「原始 URL 独立候选」，跳过
//     http(s):// 前缀检查（占位符检查天然满足）——原始目标 URL 显式参与候选轮询，
//     配合候选级 http-proxy 可走代理回源。适用范围：仅完整 URL 目标规则；路径目标
//     请求（docker 规则）下 $1 展开为不带 scheme 的路径串，该候选运行期会失败。
//     与 fallback-direct 的关系：原 URL 候选是显式参与轮询的普通候选，fallback-direct
//     是候选全败后的兜底直连；若不想全败后再多一次直连，可配 fallback-direct: false；
//   - 独立写 full_url / full_url_no_server 占位符的模板仍报错（展开分别含入站 Host /
//     仅为 /path?query，都不是合法上游），错误信息说明展开语义并指引改用 $1 表示原始 URL；
//   - 候选级 http-proxy：trim 后非空必须过 validateProxyAddr（nil = 继承上级、
//     显式空串 = 该候选强制直连，两者均合法无需校验）；
//   - 候选级四个超时（connect-timeout / http-timeout / read-timeout / probe-timeout）：
//     负数为配置错误（显式 0 = 不限制，合法）；错误信息带候选序号定位；
//   - 候选的 insecure-skip-verify 为指针 bool 可选项，无需在此校验。
//
// 全局与规则级候选列表共用本函数（where 提供定位前缀，如
// 「domain-rules[0] (r) 的 url-redirect」）。
func validateRedirectItems(list []URLRedirectItem, where string) error {
	for i := range list {
		t := strings.TrimSpace(list[i].Template)
		if t == "" {
			return fmt.Errorf("%s 第 %d 个候选的 template 为空", where, i)
		}
		// 原始 URL 独立候选放行：模板恰为 $1 / ${1}（写法由占位符常量拼接，避免魔法字符串漂移）
		// 视为合法，原始目标 URL 显式参与候选轮询，可配合候选级 http-proxy 走代理回源；
		// 跳过 http(s):// 前缀检查，占位符检查天然满足、无需重复
		if t == "$"+PlaceholderTarget || t == "${"+PlaceholderTarget+"}" {
			list[i].Template = t
			continue
		}
		if !strings.HasPrefix(t, "http://") && !strings.HasPrefix(t, "https://") {
			// 独立 full_url / full_url_no_server 占位符不是合法上游：错误信息说明其展开语义
			// 并指引用 $1 表示原始 URL；其余非 http(s):// 模板补充原始 URL 候选写法指引
			switch t {
			case "$" + PlaceholderFullURL, "${" + PlaceholderFullURL + "}":
				return fmt.Errorf("%s 第 %d 个候选模板 %q 必须以 http:// 或 https:// 开头"+
					"（该占位符独立展开为含入站 Host 的完整 URL，不是合法上游地址；"+
					"表示原始目标 URL 请写 template: $1 或 ${1}）", where, i, t)
			case "$" + PlaceholderFullURLNoServer, "${" + PlaceholderFullURLNoServer + "}":
				return fmt.Errorf("%s 第 %d 个候选模板 %q 必须以 http:// 或 https:// 开头"+
					"（该占位符独立展开仅为 /path?query 路径串，不是合法上游地址；"+
					"表示原始目标 URL 请写 template: $1 或 ${1}）", where, i, t)
			}
			return fmt.Errorf("%s 第 %d 个候选模板 %q 必须以 http:// 或 https:// 开头"+
				"（原始目标 URL 直接参与候选可写 template: $1 或 ${1}）", where, i, t)
		}
		if !hasKnownPlaceholder(t) {
			return fmt.Errorf("%s 第 %d 个候选模板 %q 缺少占位符（合法占位符: %s）",
				where, i, t, placeholderHelp())
		}
		// 候选级 http-proxy：trim 后非空才校验地址格式（与全局/规则级 http-proxy 同一套校验）
		if list[i].HTTPProxy != nil && strings.TrimSpace(*list[i].HTTPProxy) != "" {
			if err := validateProxyAddr(*list[i].HTTPProxy); err != nil {
				return fmt.Errorf("%s 第 %d 个候选的 http-proxy 无效: %w", where, i, err)
			}
		}
		// 候选级上游凭据：先做 ${VAR} 环境变量引用展开（不明文方案），再校验 username
		// 必填（trim 后非空）；password 允许空串（个别 registry 支持空密码账号）。
		// 凭据不打印、不进错误信息，避免泄漏
		expandCandidateAuthEnv(list[i].Auth)
		if err := validateCandidateAuth(list[i].Auth, fmt.Sprintf("%s 第 %d 个候选的 auth", where, i)); err != nil {
			return err
		}
		// 候选级超时四键：负数为配置错误（复用 validateNonNegativeDuration 的错误文案，
		// 外层补候选序号定位；显式 0 = 不限制，合法）
		for _, f := range []struct {
			name string
			d    *Duration
		}{
			{"connect-timeout", list[i].ConnectTimeout},
			{"http-timeout", list[i].HTTPTimeout},
			{"read-timeout", list[i].ReadTimeout},
			{"probe-timeout", list[i].ProbeTimeout},
		} {
			if err := validateNonNegativeDuration(f.d, f.name); err != nil {
				return fmt.Errorf("%s 第 %d 个候选的 %w", where, i, err)
			}
		}
		list[i].Template = t
	}
	return nil
}

// hasKnownPlaceholder 判断模板是否包含任一已知占位符（$name 或 ${name} 形式）。
func hasKnownPlaceholder(t string) bool {
	for _, name := range RedirectPlaceholders() {
		if strings.Contains(t, "$"+name) || strings.Contains(t, "${"+name+"}") {
			return true
		}
	}
	return false
}

// placeholderHelp 生成全部合法占位符写法（每个变量 $name 与 ${name} 两种形式），用于校验错误信息。
func placeholderHelp() string {
	names := RedirectPlaceholders()
	parts := make([]string, 0, 2*len(names))
	for _, name := range names {
		parts = append(parts, "$"+name, "${"+name+"}")
	}
	return strings.Join(parts, " / ")
}

// compilePatternList 把字符串正则列表编译为 []*regexp.Regexp。
func compilePatternList(list []string, where string) ([]*regexp.Regexp, error) {
	if len(list) == 0 {
		return nil, nil
	}
	out := make([]*regexp.Regexp, 0, len(list))
	for i, s := range list {
		s = strings.TrimSpace(s)
		if s == "" {
			return nil, fmt.Errorf("%s 第 %d 项为空", where, i)
		}
		re, err := regexp.Compile(s)
		if err != nil {
			return nil, fmt.Errorf("%s 第 %d 项正则无效: %w", where, i, err)
		}
		out = append(out, re)
	}
	return out, nil
}
