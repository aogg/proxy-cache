// keys.go —— 日志键名的中文含义表（日志规范：字段名称必须「英文 + 中文意义」一起写）：
//
// 输出侧由本文件的 ReplaceAttr 统一改写，调用点仍然只写英文键（source/bytes/...），
// 因此业务代码无需改动、键序与语义完全不变；这里只维护「英文键 -> 中文含义」对照表。
//
// 新增日志键时必须在此登记（logging/bilingual_test.go 会扫描全仓库的 slog 调用点校验，
// 漏登记直接测试失败）——否则该键会以纯英文输出，不符合日志规范。
package logging

import (
	"log/slog"
	"strings"
)

// logKeyZh 日志键名 -> 中文含义。
//
// 取值约定：
//   - 只写简短名词（如「字节数」「缓存键」），不写句子，避免日志行过长；
//   - 同名键在不同链路上含义必须一致才可复用（如 bytes 恒为「字节数」，不区分收/发）。
var logKeyZh = map[string]string{
	// slog 内置字段（TextHandler 固定输出的 time/level/msg，同样按规范双写）
	"time":   "时间",
	"level":  "级别",
	"msg":    "消息",
	"source": "来源",

	// 请求与目标
	"method":          "请求方法",
	"target":          "目标",
	"target_kind":     "目标类型",
	"url":             "地址",
	"host":            "主机",
	"path":            "路径",
	"file":            "文件",
	"dir":             "目录",
	"key":             "缓存键",
	"reason":          "原因",
	"result":          "结果",
	"type":            "类型",
	"version":         "版本",
	"status":          "状态码",
	"upstream":        "上游",
	"remote":          "远端地址",
	"from":            "原路径",
	"to":              "新路径",
	"proxy":           "代理",
	"http_proxy":      "代理地址",
	"listen":          "监听地址",
	"config":          "配置文件",
	"log_level":       "日志级别",
	"insecure":        "跳过校验",
	"connect_timeout": "连接超时",
	"probe_timeout":   "探测超时",
	"wait":            "等待上限",
	"budget":          "预算",

	// 规则与候选
	"rule":          "规则",
	"rule_type":     "规则类型",
	"match":         "匹配表达式",
	"matched":       "是否命中",
	"excluded":      "是否被排除",
	"domain_rules":  "域名规则数",
	"url_redirect":  "重定向模板数",
	"candidate":     "候选源",
	"candidates":    "候选数",
	"template":      "模板",
	"index":         "模板下标",
	"start_index":   "起始下标",
	"round":         "当前轮",
	"round_total":   "总轮数",
	"attempt":       "当前尝试",
	"attempt_total": "尝试总数",
	"slot":          "并发槽位",
	"slot_total":    "槽位总数",
	"hedge_delay":   "竞速延迟",
	"cost":          "耗时",
	"last_error":    "最近错误",
	"hard_fail":     "硬失败原因",
	"check":         "成功判据",

	// 缓存
	"cache":          "缓存状态",
	"cache_enabled":  "缓存开关",
	"cache_path":     "缓存路径",
	"cache_ttl":      "缓存有效期",
	"cache_dirs":     "缓存目录数",
	"clean_interval": "清理间隔",
	"ttl":            "有效期",
	"removed":        "清理数量",
	"expires_in":     "剩余有效期",

	// docker 链路标签
	"image":            "镜像",
	"digest":           "摘要",
	"actual_digest":    "实际摘要",
	"ref":              "引用",
	"blobs":            "层数",
	"token":            "令牌",
	"realm":            "认证域",
	"service":          "服务名",
	"scope":            "权限范围",
	"account":          "账号",
	"www_authenticate": "认证头",

	// 传输与进度
	"bytes":          "字节数",
	"body_bytes":     "响应体字节",
	"content_length": "声明长度",
	"content_type":   "内容类型",
	"total":          "总长",
	"known_total":    "已知总长",
	"remaining":      "剩余字节",
	"min_remaining":  "剩余阈值",
	"percent":        "进度百分比",
	"elapsed":        "已耗时",
	"speed":          "速率",
	"window":         "统计窗口",
	"window_speed":   "窗口速率",
	"sources":        "源数量",
	"live_sources":   "存活源数",
	"success":        "成功源数",
	"merged":         "合并条数",
	"agree":          "共识源数",
	"disagree":       "分歧源数",
	"next":           "下一源下标",
	"idle":           "停滞超时",
	"done":           "已完成",
	"count":          "数量",
	"concurrency":    "并发数",
	"offset":         "偏移",

	// blob 半截与续传
	"part_bytes":      "半截字节",
	"probe_requests":  "探测请求数",
	"verified_bytes":  "已校验半截字节",
	"truncated_bytes": "截断字节",
	"isolated_gap":    "隔离时长",
	"grace":           "宽限时长",
	"subscribers":     "搭车订阅数",
	"prefix_bytes":    "前缀字节",
	"gap_bytes":       "缺口字节",
	"kept":            "保留字节",
	"dropped":         "丢弃字节",
	"invalid":         "非法字节",
	"partial":         "半截保留",
	"sent":            "已发送字节",
	"commit_total":    "commit 总长",
	"has_range":       "带区间请求",
	"snapshot_ready":  "快照就绪",
	"range":           "区间",
	"range_start":     "区间起点",
	"range_end":       "区间终点",
	"range_has_end":   "含终点",
	"range_last":      "末段起点",
	"declared_end":    "声明终点",

	// 活跃下载汇总
	"active":    "活跃下载数",
	"started":   "新登记数",
	"client":    "客户端",
	"ridealong": "搭车数",
	"resume":    "续传数",
	"prefetch":  "预取数",
	"interval":  "汇总间隔",

	// HTTP 管理命令（proxy/admin*.go，默认关闭，详见 docs/命令.md）
	"admin":               "管理命令",
	"admin_enabled":       "管理命令开关",
	"admin_allowed_cidrs": "管理来源白名单数",
	"dry_run":             "预演",
	"images":              "镜像列表",
	"digests":             "摘要列表",
	"host_filter":         "主机过滤",
	"scanned_dirs":        "扫描目录数",
	"scanned_files":       "扫描文件数",
	"matched_entries":     "匹配条目数",
	"matched_parts":       "匹配半截数",
	"matched_partmeta":    "匹配半截元数据数",
	"deleted_entries":     "删除条目数",
	"deleted_parts":       "删除半截数",
	"deleted_partmeta":    "删除半截元数据数",
	"deleted_bytes":       "删除字节数",
	"skipped_legacy":      "跳过旧条目数",
	"error_count":         "失败数",
	"duration_ms":         "耗时毫秒",
	"step":                "处理步骤",

	// 错误
	"err":     "错误",
	"error":   "错误信息",
	"panic":   "异常",
	"ctx_err": "上下文错误",

	// 多源并发补充（时间驱动 blob-concurrency-interval 与判速触发共用）
	"alive_sources":   "存活源数",
	"joined_sources":  "已并入源数",
	"pending_sources": "待并入源数",
	"added":           "本次加入源",
	"rate":            "平均速率",
	"total_source":    "总长来源",
	// 多源加速来源类型与体积门槛（docker 路径目标 / 大体积完整 URL 目标）
	"source_type": "来源类型",
	"min_size":    "体积门槛",

	// 多源分片 + A/B 分层 + 竞速策略A（新引擎）
	"first_a":          "首个A级目标",
	"first_shard_fast": "首片快速路径",
	"gate_bytes":       "首片闸门字节",
	"gate_reason":      "门禁原因",
	"owner_kind":       "归属等级",
	"promoted_from_b":  "由B提升为A",
	"shards":           "分片总数",
	"reclaimed_racy":   "回收冗余竞速数",
	"paused_shards":    "暂停B分片数",
	"resume_offset":    "续拉偏移",
	"tokens":           "归还票数",
	"race_bytes":       "竞速字节",
	"waited_ms":        "等待毫秒",
	"loser_bytes":      "落败字节",
	"dropped_bytes":    "丢弃字节",
	"cursor":           "客户端游标",
	"v_shard":          "分片速率",
	"v_avg":            "平均速率",
	"lanes_eff":        "有效路数",
	"thr_k":            "分片阈值",
	"c5":               "5秒预估进度",
	"r0":               "新片起点",
	"r1":               "第二新片起点",
	"old_end_before":   "原片终点前",
	"old_end_after":    "原片终点后",
	"new_shards":       "新分片数",
	"reslice_seq":      "再分片序号",
	"severe_ratio":     "严重慢速比",
	"stalled_windows":  "停滞窗口数",
	"a_floor":          "A级保底票数",
	"b_max":            "B级票数上限",
	"rate_limit":       "全局限速",
	"rate_limit_burst": "限速突发额度",

	// 候选速度记忆 + 连续失败熔断（url-redirect-speed-* / url-redirect-breaker-*）
	"order":                "选源顺序",
	"score":                "速度评分",
	"samples":              "样本数",
	"min_samples":          "样本数下限",
	"consecutive_failures": "连续失败数",
	"cooldown_until":       "冷却截止时间",
	"cooldown":             "冷却时长",
	"until":                "冷却截止",

	// 真分片下载（chunked-download-*，Range 分片并发 + 自适应并发 + 多源分片）
	"lanes":           "并发路数",
	"max_concurrency": "并发上限",
	"capacity":        "真实容量",
	"adaptive":        "自适应开关",
	"chunks":          "分片数",
	"gain":            "吞吐增益",
	"failures":        "失败次数",
	"attempts":        "尝试次数",
	"window_bytes":    "窗口字节",
	"window_failure":  "是否计入窗口失败",
	"hold_max":        "占用上限",
	"winner_stream":   "胜者单流",
	"mode":            "模式",
	"usable_sources":  "可用源数",
	"per_source":      "单源并发上限",
	"per_source_fast": "快层单源并发上限",
	"per_source_slow": "慢层单源并发上限",
	// P0-1/P0-3/P0-4/P0-8：速率口径、进程级账本、源分层与面板汇总
	"window_sent_bytes": "窗口交付字节",
	"window_recv":       "窗口接收字节",
	"window_sent":       "窗口交付字节",
	// layer_net_* 是「本条下载」口径（run 内累计），proc_net_* 是进程级口径（并发下载
	// 会互相累加，绝不能当本层指标）。
	"layer_net_recv":      "本层接收字节",
	"layer_net_eff":       "本层交付字节",
	"layer_net_redundant": "本层冗余字节",
	"proc_net_recv":       "进程级接收字节",
	"proc_net_eff":        "进程级交付字节",
	"proc_net_redundant":  "进程级冗余字节",
	"quota_used":          "账本在飞",
	"quota_max":           "账本上限",
	"quota_peak":          "账本峰值",
	"preemptions":         "抢占候选数",
	"slow_tier":           "慢层开关",
	"slow_tier_enabled":   "慢层开关",
	"slow_active":         "慢层在飞",
	"slow_max":            "慢层上限",
	"slow_max_lanes":      "慢层上限",
	"slow_sources":        "慢层源数",
	"slow_probe_bps":      "慢源实测吞吐",
	"fast_active":         "快层在飞",
	"fast_capacity":       "快层容量",
	"source_tier":         "源分层",
	"tier":                "源层级",
	"tasks":               "分片任务数",
	"max_inflight":        "在飞上限",
	"unlimited":           "是否不限",
	"shard_size":          "分片大小",
	"first_shard":         "首片大小",
	"race":                "竞速开关",
	"range_probe":         "Range 探测",
	"range_supported":     "支持区间",
	"guard":               "对账结果",
	"guard_bytes":         "对账字节",
	"shard":               "分片序号",
	"shard_recv":          "分片接收字节",
	"winner":              "胜出方",
	"winner_bps":          "胜者实测吞吐",
	"threshold":           "门槛字节",
	"skipped_breaker":     "跳过熔断源数",
	// 源池按实测吞吐收敛（chunkprobe.go）
	"selected":        "保留源数",
	"removed_sources": "剔除源数",
	"max_sources":     "源数上限",
	"probe_bps":       "预探测吞吐",
	"fastest_bps":     "最快源吞吐",
	"threshold_bps":   "吞吐门槛",
	"requeued":        "重新入队分片数",
	// 预探测阈值容错（chunkprobe.go）：最快源 <100KB/s 时跳过 50% 比例剔除
	"threshold_applied": "是否应用比例门槛",
	// 慢分片看门狗（chunkslow.go）：下载中途源变慢 → 按偏移续拉换源
	"window_bps":      "窗口接收速率",
	"agg_bps":         "全局聚合速率",
	"attempt_elapsed": "本次尝试时长",
	"attempt_bytes":   "本次尝试字节",
	"slow_hits":       "判慢次数",
	// work-stealing 新调度模式（chunkws.go / chunkverify.go / chunktailrace.go）
	"work_stealing":     "工作窃取开关",
	"block":             "块序号",
	"block_start":       "块起点",
	"block_end":         "块终点",
	"block_size":        "块大小",
	"worker":            "工作协程",
	"verify_threads":    "校验线程数",
	"verify_block_size": "校验块大小",
	"verify_failed":     "校验失败次数",
	"sparse_blocks":     "稀疏块数",
	"sparse_done":       "稀疏已完成块数",
	"tail_race":         "尾部竞速开关",
	"tail_race_blocks":  "尾部竞速块数",
	"tail_race_sources": "尾部竞速源数",
	"tail_races":        "尾部竞速次数",
	"tail_racing":       "尾部竞速中",
	"ws_steals":         "工作窃取次数",
	"ws_buf_limit":      "缓冲槽上限",
	"ws_buf_used":       "已用缓冲槽",
	"state":             "任务状态",
	"first_ban":         "是否首次封禁",
	"expected":          "期望值",
	"a_run_id":          "A级运行ID",
	"guard_anchor":      "对账锚点摘要",
	"rp_offset":         "暂停位点偏移",
	"rp_source":         "暂停位点来源",
	"rp_total":          "暂停位点总长",
	"verified_blocks":   "已校验块数",
	"was_paused":        "此前是否暂停",

	// 归一化合并（多源传输表示识别与归一化直供，represent.go / chunkprobe.go / stream.go）
	"header":      "响应头",
	"magic":       "魔数",
	"verdict":     "判定",
	"repr":        "表示",
	"probe_bytes": "探测字节",
	"short_read":  "短读",
}

// ReplaceAttr 给 TextHandler 用的键名改写钩子：把英文键名渲染成「英文(中文)」。
//
// 作用范围：每条记录的普通属性、WithAttrs 预置属性、组内嵌套属性，以及 slog 内置的
// time/level/msg 三个固定字段（TextHandler 同样会回调本函数），因此一条日志里不会再
// 出现没有中文注解的键。已经是「英文(中文)」形态的键原样保留（幂等，避免重复括注）。
func ReplaceAttr(_ []string, a slog.Attr) slog.Attr {
	a.Key = localizeKey(a.Key)
	return a
}

// localizeKey 返回「英文(中文)」形态的键名：表里没有的键原样返回（由单元测试拦截），
// 已含括号的键视为已注解、不重复改写。
func localizeKey(key string) string {
	if key == "" || strings.ContainsRune(key, '(') {
		return key
	}
	zh, ok := logKeyZh[key]
	if !ok {
		return key
	}
	return key + "(" + zh + ")"
}
