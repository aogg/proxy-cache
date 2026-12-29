// multi_source_ab.go —— 多源分片 + A/B 分层 + 竞速策略A 配置（默认关闭，总开关
// chunked-download-multi-source-ab 打开后生效）。所有新增键均有默认值；默认配置下
// 行为与旧路径完全一致。
package config

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

// A/B 多源分片新配置缺省值。
const (
	// DefaultChunkedDownloadMultiSourceAB 新功能总开关缺省值：false（关闭）。
	DefaultChunkedDownloadMultiSourceAB = false
	// DefaultChunkedDownloadMultiSourceShard 多源分片并发子开关缺省值：true（仅总开关开时生效）。
	DefaultChunkedDownloadMultiSourceShard = true
	// DefaultChunkedDownloadABScheduling A/B 分层调度子开关缺省值：true（仅总开关开时生效）。
	DefaultChunkedDownloadABScheduling = true
	// DefaultChunkedDownloadFirstShardFastpath 首个 A 首片快速路径子开关缺省值：true。
	DefaultChunkedDownloadFirstShardFastpath = true
	// DefaultChunkedDownloadRaceStrategyAEnabled 分片内竞速策略A子开关缺省值：true。
	DefaultChunkedDownloadRaceStrategyAEnabled = true
	// DefaultChunkedDownloadASlowResliceEnabled A 级卡顿再分片子开关缺省值：true。
	DefaultChunkedDownloadASlowResliceEnabled = true
	// DefaultChunkedDownloadBShardEnabled B 级走分片引擎子开关缺省值：true。
	DefaultChunkedDownloadBShardEnabled = true
	// DefaultChunkedDownloadFirstRaceGateBytes 首片 256KB 放行闸门缺省值：262144。
	DefaultChunkedDownloadFirstRaceGateBytes = int64(256 << 10)
	// DefaultChunkedDownloadFirstRaceGateTimeout 首片闸门兜底超时缺省值：1500ms。
	DefaultChunkedDownloadFirstRaceGateTimeout = 1500 * time.Millisecond
	// DefaultChunkedDownloadRaceStrategyARatio 竞速策略A门槛比例缺省值：0.05（5%）。
	DefaultChunkedDownloadRaceStrategyARatio = 0.05
	// DefaultChunkedDownloadRaceSources 分片内竞速路数缺省值：2（主源 + 1 备源）。
	DefaultChunkedDownloadRaceSources = 2
	// ChunkedDownloadRaceSourcesMin / Max 竞速路数取值范围。
	ChunkedDownloadRaceSourcesMin = 2
	ChunkedDownloadRaceSourcesMax = 3
	// DefaultChunkedDownloadASlowRatio A 卡顿阈值缺省值：0.60（平均速度 60%）。
	DefaultChunkedDownloadASlowRatio = 0.60
	// DefaultChunkedDownloadASevereRatio 严重慢速阈值缺省值：0.30。
	DefaultChunkedDownloadASevereRatio = 0.30
	// DefaultChunkedDownloadASlowShareNormalize A 卡顿 60% 采用公平份额归一化缺省值：true
	// （默认按公平份额 v_k < ratio×v_avg/lanes_eff 判定，多路时每路天然只有总平均的
	// 1/lanes；单路等价字面 0.60×v_avg；显式 false 切回字面口径）。
	DefaultChunkedDownloadASlowShareNormalize = true
	// DefaultChunkedDownloadAvgSamples 平均速度最少样本数缺省值：3。
	DefaultChunkedDownloadAvgSamples = 3
	// DefaultChunkedDownloadAvgWindow 平均速度采样周期缺省值：1s。
	DefaultChunkedDownloadAvgWindow = time.Second
	// DefaultChunkedDownloadSlowForecast 卡顿预估秒数缺省值：5s。
	DefaultChunkedDownloadSlowForecast = 5 * time.Second
	// DefaultChunkedDownloadMaxReslice 每 run 最大再分片次数缺省值：2。
	DefaultChunkedDownloadMaxReslice = 2
	// DefaultChunkedDownloadResliceMinInterval 两次再分片最小间隔缺省值：3s。
	DefaultChunkedDownloadResliceMinInterval = 3 * time.Second
	// DefaultChunkedDownloadBGateRatio B 门禁 A 分片进度比例缺省值：0.5（严格超过）。
	DefaultChunkedDownloadBGateRatio = 0.5
	// DefaultChunkedDownloadBGateHysteresis B 门禁翻转迟滞缺省值：2s。
	DefaultChunkedDownloadBGateHysteresis = 2 * time.Second
	// DefaultChunkedDownloadBResumeTTL B 暂停位点有效期缺省值：10m。
	DefaultChunkedDownloadBResumeTTL = 10 * time.Minute
	// DefaultChunkedDownloadGlobalRateLimit 全局上游接收限速缺省值：0 = 不限速。
	DefaultChunkedDownloadGlobalRateLimit = int64(0)
	// DefaultChunkedDownloadAFloor A 级保底票数缺省值：16（B 不得占用）。
	DefaultChunkedDownloadAFloor = 16
	// DefaultChunkedDownloadBMax B 级总票上限缺省值：24。
	DefaultChunkedDownloadBMax = 24
	// DefaultChunkedDownloadPanelShardTableMode 收尾块分表明细模式缺省值：sampled
	//（片数 ≤ 折叠阈值逐行全列、超过折叠为代表行并提示；full=一律全列；off=不输出
	// 明细表与小计、回退「落点」单行形态）。
	DefaultChunkedDownloadPanelShardTableMode = ShardTableModeSampled
	// DefaultChunkedDownloadPanelShardTableFoldLimit 分表明细折叠阈值缺省值：16。
	// 取 16 的依据：常见层（如 dl#189 的 12 片）全列无折叠；277MB 大层（自动档可达
	// 90+ 片）自动折叠，6 代表行 + 1 提示行 + 1 表头恰在「最多 8 行 + 折叠计数」上限内。
	DefaultChunkedDownloadPanelShardTableFoldLimit = 16
)

// 分表明细模式枚举（chunked-download-panel-shard-table-mode 的合法取值）。
const (
	// ShardTableModeFull 无论片数多少一律逐行全列。
	ShardTableModeFull = "full"
	// ShardTableModeSampled 超过折叠阈值时折叠为代表行 + 提示（默认）。
	ShardTableModeSampled = "sampled"
	// ShardTableModeOff 不输出明细表与小计，回退「落点」单行形态。
	ShardTableModeOff = "off"
)

// IsValidShardTableMode 校验分表明细模式取值。
func IsValidShardTableMode(v string) bool {
	switch v {
	case ShardTableModeFull, ShardTableModeSampled, ShardTableModeOff:
		return true
	}
	return false
}

// 新配置环境变量名（优先级 env > 规则级 > 全局 > 默认）。
const (
	// EnvChunkMultiSourceAB 新功能总开关。
	EnvChunkMultiSourceAB = "PROXY_CACHE_CHUNK_MULTI_SOURCE_AB"
	// EnvChunkMultiSourceShard 多源分片子开关。
	EnvChunkMultiSourceShard = "PROXY_CACHE_CHUNK_MULTI_SOURCE_SHARD"
	// EnvChunkABScheduling A/B 分层子开关。
	EnvChunkABScheduling = "PROXY_CACHE_CHUNK_AB_SCHEDULING"
	// EnvChunkFirstShardFastpath 首片快速路径子开关。
	EnvChunkFirstShardFastpath = "PROXY_CACHE_CHUNK_FIRST_SHARD_FASTPATH"
	// EnvChunkRaceStrategyA 竞速策略A子开关。
	EnvChunkRaceStrategyA = "PROXY_CACHE_CHUNK_RACE_STRATEGY_A"
	// EnvChunkASlowReslice A 级卡顿再分片子开关。
	EnvChunkASlowReslice = "PROXY_CACHE_CHUNK_A_SLOW_RESLICE"
	// EnvChunkBShard B 级分片引擎子开关。
	EnvChunkBShard = "PROXY_CACHE_CHUNK_B_SHARD"
	// EnvChunkFirstRaceGateBytes 首片放行闸门字节数。
	EnvChunkFirstRaceGateBytes = "PROXY_CACHE_CHUNK_FIRST_RACE_GATE_BYTES"
	// EnvChunkRaceARatio 竞速策略A门槛比例。
	EnvChunkRaceARatio = "PROXY_CACHE_CHUNK_RACE_A_RATIO"
	// EnvChunkAFloor 进程级 A 级保底票数。
	EnvChunkAFloor = "PROXY_CACHE_CHUNK_A_FLOOR"
	// EnvChunkBMax 进程级 B 级总票上限。
	EnvChunkBMax = "PROXY_CACHE_CHUNK_B_MAX"
	// EnvChunkGlobalRateLimit 进程级全局限速（bytes/s，0 = 不限速）。
	EnvChunkGlobalRateLimit = "PROXY_CACHE_CHUNK_GLOBAL_RATE_LIMIT"
	// EnvChunkGlobalRateLimitBurst 进程级全局限速 burst 字节数。
	EnvChunkGlobalRateLimitBurst = "PROXY_CACHE_CHUNK_GLOBAL_RATE_LIMIT_BURST"
	// EnvChunkPanelShardTableMode 收尾块分表明细模式（full/sampled/off）。
	EnvChunkPanelShardTableMode = "PROXY_CACHE_CHUNK_PANEL_SHARD_TABLE_MODE"
	// EnvChunkPanelShardTableFoldLimit 分表明细折叠阈值（整数）。
	EnvChunkPanelShardTableFoldLimit = "PROXY_CACHE_CHUNK_PANEL_SHARD_TABLE_FOLD_LIMIT"
)

// abEnvOverrides 新配置环境变量覆盖层（nil = 未设置）。
type abEnvOverrides struct {
	multiSourceAB      *bool
	multiSourceShard   *bool
	abScheduling       *bool
	firstShardFastpath *bool
	raceStrategyA      *bool
	aSlowReslice       *bool
	bShard             *bool
	firstRaceGateBytes *int64
	raceStrategyARatio *float64
}

// parseBoolEnv 解析布尔环境变量（true/false/1/0/yes/no/on/off）。
func parseBoolEnv(name, v string) (bool, error) {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "1", "true", "yes", "on":
		return true, nil
	case "0", "false", "no", "off":
		return false, nil
	default:
		return false, fmt.Errorf("环境变量 %s=%q 非法：只支持 true/false（也接受 1/0、yes/no、on/off）", name, v)
	}
}

// parseABEnvOverrides 解析 A/B 多源分片相关的布尔/数值环境变量（非法值启动快速失败）。
func parseABEnvOverrides(getenv func(string) string) (abEnvOverrides, error) {
	var ov abEnvOverrides
	trim := func(n string) string { return strings.TrimSpace(getenv(n)) }
	parseBool := func(name string, dst **bool) error {
		if v := trim(name); v != "" {
			b, err := parseBoolEnv(name, v)
			if err != nil {
				return err
			}
			*dst = &b
		}
		return nil
	}
	if err := parseBool(EnvChunkMultiSourceAB, &ov.multiSourceAB); err != nil {
		return ov, err
	}
	if err := parseBool(EnvChunkMultiSourceShard, &ov.multiSourceShard); err != nil {
		return ov, err
	}
	if err := parseBool(EnvChunkABScheduling, &ov.abScheduling); err != nil {
		return ov, err
	}
	if err := parseBool(EnvChunkFirstShardFastpath, &ov.firstShardFastpath); err != nil {
		return ov, err
	}
	if err := parseBool(EnvChunkRaceStrategyA, &ov.raceStrategyA); err != nil {
		return ov, err
	}
	if err := parseBool(EnvChunkASlowReslice, &ov.aSlowReslice); err != nil {
		return ov, err
	}
	if err := parseBool(EnvChunkBShard, &ov.bShard); err != nil {
		return ov, err
	}
	if v := trim(EnvChunkFirstRaceGateBytes); v != "" {
		n, err := ParseBytes(v)
		if err != nil || n < 0 {
			return ov, fmt.Errorf("环境变量 %s=%q 非法：必须是非负字节数（0 = 立即放行）", EnvChunkFirstRaceGateBytes, v)
		}
		ov.firstRaceGateBytes = &n
	}
	if v := trim(EnvChunkRaceARatio); v != "" {
		f, err := strconv.ParseFloat(v, 64)
		if err != nil || f <= 0 || f > 1 {
			return ov, fmt.Errorf("环境变量 %s=%q 非法：必须在 (0, 1] 之间（默认 %.2f）",
				EnvChunkRaceARatio, v, DefaultChunkedDownloadRaceStrategyARatio)
		}
		ov.raceStrategyARatio = &f
	}
	return ov, nil
}

// parseProcessABEnv 解析进程级新增数值环境变量，并写回全局配置字段。
func (c *Config) parseProcessABEnv(getenv func(string) string) error {
	trim := func(n string) string { return strings.TrimSpace(getenv(n)) }
	if v := trim(EnvChunkAFloor); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			return fmt.Errorf("环境变量 %s=%q 非法：必须是非负整数（默认 %d）", EnvChunkAFloor, v, DefaultChunkedDownloadAFloor)
		}
		c.ChunkedDownloadAFloor = &n
	}
	if v := trim(EnvChunkBMax); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			return fmt.Errorf("环境变量 %s=%q 非法：必须是非负整数（默认 %d）", EnvChunkBMax, v, DefaultChunkedDownloadBMax)
		}
		c.ChunkedDownloadBMax = &n
	}
	if v := trim(EnvChunkGlobalRateLimit); v != "" {
		n, err := ParseBytes(v)
		if err != nil || n < 0 {
			return fmt.Errorf("环境变量 %s=%q 非法：必须是非负字节数（0 = 不限速）", EnvChunkGlobalRateLimit, v)
		}
		b := Bytes(n)
		c.ChunkedDownloadGlobalRateLimit = &b
	}
	if v := trim(EnvChunkGlobalRateLimitBurst); v != "" {
		n, err := ParseBytes(v)
		if err != nil || n < 0 {
			return fmt.Errorf("环境变量 %s=%q 非法：必须是非负字节数（默认 1s 量级）", EnvChunkGlobalRateLimitBurst, v)
		}
		b := Bytes(n)
		c.ChunkedDownloadGlobalRateLimitBurst = &b
	}
	if v := trim(EnvChunkPanelShardTableMode); v != "" {
		m := strings.ToLower(v)
		if !IsValidShardTableMode(m) {
			return fmt.Errorf("环境变量 %s=%q 非法：只支持 %s/%s/%s（默认 %s）",
				EnvChunkPanelShardTableMode, v,
				ShardTableModeFull, ShardTableModeSampled, ShardTableModeOff,
				DefaultChunkedDownloadPanelShardTableMode)
		}
		c.ChunkedDownloadPanelShardTableMode = &m
	}
	if v := trim(EnvChunkPanelShardTableFoldLimit); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			return fmt.Errorf("环境变量 %s=%q 非法：必须是非负整数（默认 %d；0 = 不折叠全列）",
				EnvChunkPanelShardTableFoldLimit, v, DefaultChunkedDownloadPanelShardTableFoldLimit)
		}
		c.ChunkedDownloadPanelShardTableFoldLimit = &n
	}
	return nil
}

// applyABEnvOverridesToOptions 把新配置 env 覆盖层应用到最终 Options（ResolveOptions 末尾）。
func (c *Config) applyABEnvOverridesToOptions(o *Options) {
	ov := c.abEnv
	if ov.multiSourceAB != nil {
		o.ChunkedDownloadMultiSourceAB = *ov.multiSourceAB
	}
	if ov.multiSourceShard != nil {
		o.ChunkedDownloadMultiSourceShard = *ov.multiSourceShard
	}
	if ov.abScheduling != nil {
		o.ChunkedDownloadABScheduling = *ov.abScheduling
	}
	if ov.firstShardFastpath != nil {
		o.ChunkedDownloadFirstShardFastpath = *ov.firstShardFastpath
	}
	if ov.raceStrategyA != nil {
		o.ChunkedDownloadRaceStrategyAEnabled = *ov.raceStrategyA
	}
	if ov.aSlowReslice != nil {
		o.ChunkedDownloadASlowResliceEnabled = *ov.aSlowReslice
	}
	if ov.bShard != nil {
		o.ChunkedDownloadBShardEnabled = *ov.bShard
	}
	if ov.firstRaceGateBytes != nil {
		o.ChunkedDownloadFirstRaceGateBytes = *ov.firstRaceGateBytes
	}
	if ov.raceStrategyARatio != nil {
		o.ChunkedDownloadRaceStrategyARatio = *ov.raceStrategyARatio
	}
}

// applyABGlobalDefaults 把新配置全局默认值写入 Options（ResolveOptions 全局段调用）。
func (c *Config) applyABGlobalDefaults(o *Options) {
	o.ChunkedDownloadMultiSourceAB = c.GlobalChunkedDownloadMultiSourceAB()
	o.ChunkedDownloadMultiSourceShard = c.GlobalChunkedDownloadMultiSourceShard()
	o.ChunkedDownloadABScheduling = c.GlobalChunkedDownloadABScheduling()
	o.ChunkedDownloadFirstShardFastpath = c.GlobalChunkedDownloadFirstShardFastpath()
	o.ChunkedDownloadRaceStrategyAEnabled = c.GlobalChunkedDownloadRaceStrategyAEnabled()
	o.ChunkedDownloadASlowResliceEnabled = c.GlobalChunkedDownloadASlowResliceEnabled()
	o.ChunkedDownloadBShardEnabled = c.GlobalChunkedDownloadBShardEnabled()
	o.ChunkedDownloadFirstRaceGateBytes = c.GlobalChunkedDownloadFirstRaceGateBytes()
	o.ChunkedDownloadFirstRaceGateTimeout = c.GlobalChunkedDownloadFirstRaceGateTimeout()
	o.ChunkedDownloadRaceStrategyARatio = c.GlobalChunkedDownloadRaceStrategyARatio()
	o.ChunkedDownloadRaceSources = c.GlobalChunkedDownloadRaceSources()
	o.ChunkedDownloadASlowRatio = c.GlobalChunkedDownloadASlowRatio()
	o.ChunkedDownloadASevereRatio = c.GlobalChunkedDownloadASevereRatio()
	o.ChunkedDownloadASlowShareNormalize = c.GlobalChunkedDownloadASlowShareNormalize()
	o.ChunkedDownloadAvgSamples = c.GlobalChunkedDownloadAvgSamples()
	o.ChunkedDownloadAvgWindow = c.GlobalChunkedDownloadAvgWindow()
	o.ChunkedDownloadSlowForecast = c.GlobalChunkedDownloadSlowForecast()
	o.ChunkedDownloadMaxReslice = c.GlobalChunkedDownloadMaxReslice()
	o.ChunkedDownloadResliceMinInterval = c.GlobalChunkedDownloadResliceMinInterval()
	o.ChunkedDownloadBGateRatio = c.GlobalChunkedDownloadBGateRatio()
	o.ChunkedDownloadBGateHysteresis = c.GlobalChunkedDownloadBGateHysteresis()
	o.ChunkedDownloadBResumeTTL = c.GlobalChunkedDownloadBResumeTTL()
	o.ChunkedDownloadGlobalRateLimit = c.GlobalChunkedDownloadGlobalRateLimit()
	o.ChunkedDownloadGlobalRateLimitBurst = c.GlobalChunkedDownloadGlobalRateLimitBurst()
	o.ChunkedDownloadAFloor = c.GlobalChunkedDownloadAFloor()
	o.ChunkedDownloadBMax = c.GlobalChunkedDownloadBMax()
}

// applyABRuleOverrides 把域名规则级的新配置覆盖到 Options（ResolveOptions 规则段调用）。
func applyABRuleOverrides(o *Options, r *DomainRule) {
	if r.ChunkedDownloadMultiSourceAB != nil {
		o.ChunkedDownloadMultiSourceAB = *r.ChunkedDownloadMultiSourceAB
	}
	if r.ChunkedDownloadMultiSourceShard != nil {
		o.ChunkedDownloadMultiSourceShard = *r.ChunkedDownloadMultiSourceShard
	}
	if r.ChunkedDownloadABScheduling != nil {
		o.ChunkedDownloadABScheduling = *r.ChunkedDownloadABScheduling
	}
	if r.ChunkedDownloadFirstShardFastpath != nil {
		o.ChunkedDownloadFirstShardFastpath = *r.ChunkedDownloadFirstShardFastpath
	}
	if r.ChunkedDownloadRaceStrategyAEnabled != nil {
		o.ChunkedDownloadRaceStrategyAEnabled = *r.ChunkedDownloadRaceStrategyAEnabled
	}
	if r.ChunkedDownloadASlowResliceEnabled != nil {
		o.ChunkedDownloadASlowResliceEnabled = *r.ChunkedDownloadASlowResliceEnabled
	}
	if r.ChunkedDownloadBShardEnabled != nil {
		o.ChunkedDownloadBShardEnabled = *r.ChunkedDownloadBShardEnabled
	}
	if r.ChunkedDownloadFirstRaceGateBytes != nil {
		o.ChunkedDownloadFirstRaceGateBytes = r.ChunkedDownloadFirstRaceGateBytes.Int64()
	}
	if r.ChunkedDownloadFirstRaceGateTimeout != nil {
		o.ChunkedDownloadFirstRaceGateTimeout = r.ChunkedDownloadFirstRaceGateTimeout.D()
	}
	if r.ChunkedDownloadRaceStrategyARatio != nil {
		o.ChunkedDownloadRaceStrategyARatio = *r.ChunkedDownloadRaceStrategyARatio
	}
	if r.ChunkedDownloadRaceSources != nil && *r.ChunkedDownloadRaceSources > 0 {
		o.ChunkedDownloadRaceSources = *r.ChunkedDownloadRaceSources
	}
	if r.ChunkedDownloadASlowRatio != nil {
		o.ChunkedDownloadASlowRatio = *r.ChunkedDownloadASlowRatio
	}
	if r.ChunkedDownloadASevereRatio != nil {
		o.ChunkedDownloadASevereRatio = *r.ChunkedDownloadASevereRatio
	}
	if r.ChunkedDownloadASlowShareNormalize != nil {
		o.ChunkedDownloadASlowShareNormalize = *r.ChunkedDownloadASlowShareNormalize
	}
	if r.ChunkedDownloadAvgSamples != nil && *r.ChunkedDownloadAvgSamples > 0 {
		o.ChunkedDownloadAvgSamples = *r.ChunkedDownloadAvgSamples
	}
	if r.ChunkedDownloadAvgWindow != nil {
		o.ChunkedDownloadAvgWindow = r.ChunkedDownloadAvgWindow.D()
	}
	if r.ChunkedDownloadSlowForecast != nil {
		o.ChunkedDownloadSlowForecast = r.ChunkedDownloadSlowForecast.D()
	}
	if r.ChunkedDownloadMaxReslice != nil && *r.ChunkedDownloadMaxReslice >= 0 {
		o.ChunkedDownloadMaxReslice = *r.ChunkedDownloadMaxReslice
	}
	if r.ChunkedDownloadResliceMinInterval != nil {
		o.ChunkedDownloadResliceMinInterval = r.ChunkedDownloadResliceMinInterval.D()
	}
	if r.ChunkedDownloadBGateRatio != nil {
		o.ChunkedDownloadBGateRatio = *r.ChunkedDownloadBGateRatio
	}
	if r.ChunkedDownloadBGateHysteresis != nil {
		o.ChunkedDownloadBGateHysteresis = r.ChunkedDownloadBGateHysteresis.D()
	}
	if r.ChunkedDownloadBResumeTTL != nil {
		o.ChunkedDownloadBResumeTTL = r.ChunkedDownloadBResumeTTL.D()
	}
}

// 全局生效值 getter（nil/0 = 默认；数值在 Validate 已校验范围，这里做防御性归一化）。

// GlobalChunkedDownloadMultiSourceAB 新功能总开关（默认 false）。
func (c *Config) GlobalChunkedDownloadMultiSourceAB() bool {
	if c.ChunkedDownloadMultiSourceAB == nil {
		return DefaultChunkedDownloadMultiSourceAB
	}
	return *c.ChunkedDownloadMultiSourceAB
}

// GlobalChunkedDownloadMultiSourceShard 多源分片子开关（默认 true）。
func (c *Config) GlobalChunkedDownloadMultiSourceShard() bool {
	if c.ChunkedDownloadMultiSourceShard == nil {
		return DefaultChunkedDownloadMultiSourceShard
	}
	return *c.ChunkedDownloadMultiSourceShard
}

// GlobalChunkedDownloadABScheduling A/B 分层子开关（默认 true）。
func (c *Config) GlobalChunkedDownloadABScheduling() bool {
	if c.ChunkedDownloadABScheduling == nil {
		return DefaultChunkedDownloadABScheduling
	}
	return *c.ChunkedDownloadABScheduling
}

// GlobalChunkedDownloadFirstShardFastpath 首片快速路径子开关（默认 true）。
func (c *Config) GlobalChunkedDownloadFirstShardFastpath() bool {
	if c.ChunkedDownloadFirstShardFastpath == nil {
		return DefaultChunkedDownloadFirstShardFastpath
	}
	return *c.ChunkedDownloadFirstShardFastpath
}

// GlobalChunkedDownloadRaceStrategyAEnabled 竞速策略A子开关（默认 true）。
func (c *Config) GlobalChunkedDownloadRaceStrategyAEnabled() bool {
	if c.ChunkedDownloadRaceStrategyAEnabled == nil {
		return DefaultChunkedDownloadRaceStrategyAEnabled
	}
	return *c.ChunkedDownloadRaceStrategyAEnabled
}

// GlobalChunkedDownloadASlowResliceEnabled A 卡顿再分片子开关（默认 true）。
func (c *Config) GlobalChunkedDownloadASlowResliceEnabled() bool {
	if c.ChunkedDownloadASlowResliceEnabled == nil {
		return DefaultChunkedDownloadASlowResliceEnabled
	}
	return *c.ChunkedDownloadASlowResliceEnabled
}

// GlobalChunkedDownloadBShardEnabled B 分片引擎子开关（默认 true）。
func (c *Config) GlobalChunkedDownloadBShardEnabled() bool {
	if c.ChunkedDownloadBShardEnabled == nil {
		return DefaultChunkedDownloadBShardEnabled
	}
	return *c.ChunkedDownloadBShardEnabled
}

// GlobalChunkedDownloadFirstRaceGateBytes 首片放行闸门字节数（默认 256KB）。
func (c *Config) GlobalChunkedDownloadFirstRaceGateBytes() int64 {
	if c.ChunkedDownloadFirstRaceGateBytes == nil {
		return DefaultChunkedDownloadFirstRaceGateBytes
	}
	if v := c.ChunkedDownloadFirstRaceGateBytes.Int64(); v >= 0 {
		return v
	}
	return DefaultChunkedDownloadFirstRaceGateBytes
}

// GlobalChunkedDownloadFirstRaceGateTimeout 首片闸门兜底超时（默认 1500ms）。
func (c *Config) GlobalChunkedDownloadFirstRaceGateTimeout() time.Duration {
	if c.ChunkedDownloadFirstRaceGateTimeout == nil {
		return DefaultChunkedDownloadFirstRaceGateTimeout
	}
	if v := c.ChunkedDownloadFirstRaceGateTimeout.D(); v >= 0 {
		return v
	}
	return DefaultChunkedDownloadFirstRaceGateTimeout
}

// GlobalChunkedDownloadRaceStrategyARatio 竞速策略A门槛比例（默认 0.05）。
func (c *Config) GlobalChunkedDownloadRaceStrategyARatio() float64 {
	if c.ChunkedDownloadRaceStrategyARatio == nil {
		return DefaultChunkedDownloadRaceStrategyARatio
	}
	if v := *c.ChunkedDownloadRaceStrategyARatio; v > 0 && v <= 1 {
		return v
	}
	return DefaultChunkedDownloadRaceStrategyARatio
}

// GlobalChunkedDownloadRaceSources 分片内竞速路数（默认 2，范围 [2,3]）。
func (c *Config) GlobalChunkedDownloadRaceSources() int {
	if c.ChunkedDownloadRaceSources == nil || *c.ChunkedDownloadRaceSources <= 0 {
		return DefaultChunkedDownloadRaceSources
	}
	v := *c.ChunkedDownloadRaceSources
	if v < ChunkedDownloadRaceSourcesMin {
		return ChunkedDownloadRaceSourcesMin
	}
	if v > ChunkedDownloadRaceSourcesMax {
		return ChunkedDownloadRaceSourcesMax
	}
	return v
}

// GlobalChunkedDownloadASlowRatio A 卡顿阈值（默认 0.60）。
func (c *Config) GlobalChunkedDownloadASlowRatio() float64 {
	if c.ChunkedDownloadASlowRatio == nil {
		return DefaultChunkedDownloadASlowRatio
	}
	if v := *c.ChunkedDownloadASlowRatio; v > 0 && v <= 1 {
		return v
	}
	return DefaultChunkedDownloadASlowRatio
}

// GlobalChunkedDownloadASevereRatio 严重慢速阈值（默认 0.30）。
func (c *Config) GlobalChunkedDownloadASevereRatio() float64 {
	if c.ChunkedDownloadASevereRatio == nil {
		return DefaultChunkedDownloadASevereRatio
	}
	if v := *c.ChunkedDownloadASevereRatio; v > 0 && v <= 1 {
		return v
	}
	return DefaultChunkedDownloadASevereRatio
}

// GlobalChunkedDownloadASlowShareNormalize A 卡顿公平份额归一化（默认 true=公平份额；显式 false=字面 0.60×v_avg）。
func (c *Config) GlobalChunkedDownloadASlowShareNormalize() bool {
	if c.ChunkedDownloadASlowShareNormalize == nil {
		return DefaultChunkedDownloadASlowShareNormalize
	}
	return *c.ChunkedDownloadASlowShareNormalize
}

// GlobalChunkedDownloadAvgSamples 平均速度最少样本数（默认 3）。
func (c *Config) GlobalChunkedDownloadAvgSamples() int {
	if c.ChunkedDownloadAvgSamples == nil || *c.ChunkedDownloadAvgSamples <= 0 {
		return DefaultChunkedDownloadAvgSamples
	}
	return *c.ChunkedDownloadAvgSamples
}

// GlobalChunkedDownloadAvgWindow 平均速度采样周期（默认 1s）。
func (c *Config) GlobalChunkedDownloadAvgWindow() time.Duration {
	if c.ChunkedDownloadAvgWindow == nil || c.ChunkedDownloadAvgWindow.D() <= 0 {
		return DefaultChunkedDownloadAvgWindow
	}
	return c.ChunkedDownloadAvgWindow.D()
}

// GlobalChunkedDownloadSlowForecast 卡顿预估时长（默认 5s）。
func (c *Config) GlobalChunkedDownloadSlowForecast() time.Duration {
	if c.ChunkedDownloadSlowForecast == nil || c.ChunkedDownloadSlowForecast.D() <= 0 {
		return DefaultChunkedDownloadSlowForecast
	}
	return c.ChunkedDownloadSlowForecast.D()
}

// GlobalChunkedDownloadMaxReslice 最大再分片次数（默认 2）。
func (c *Config) GlobalChunkedDownloadMaxReslice() int {
	if c.ChunkedDownloadMaxReslice == nil || *c.ChunkedDownloadMaxReslice < 0 {
		return DefaultChunkedDownloadMaxReslice
	}
	return *c.ChunkedDownloadMaxReslice
}

// GlobalChunkedDownloadResliceMinInterval 再分片最小间隔（默认 3s）。
func (c *Config) GlobalChunkedDownloadResliceMinInterval() time.Duration {
	if c.ChunkedDownloadResliceMinInterval == nil || c.ChunkedDownloadResliceMinInterval.D() < 0 {
		return DefaultChunkedDownloadResliceMinInterval
	}
	return c.ChunkedDownloadResliceMinInterval.D()
}

// GlobalChunkedDownloadBGateRatio B 门禁比例（默认 0.5，严格超过）。
func (c *Config) GlobalChunkedDownloadBGateRatio() float64 {
	if c.ChunkedDownloadBGateRatio == nil {
		return DefaultChunkedDownloadBGateRatio
	}
	if v := *c.ChunkedDownloadBGateRatio; v > 0 && v <= 1 {
		return v
	}
	return DefaultChunkedDownloadBGateRatio
}

// GlobalChunkedDownloadBGateHysteresis B 门禁迟滞（默认 2s）。
func (c *Config) GlobalChunkedDownloadBGateHysteresis() time.Duration {
	if c.ChunkedDownloadBGateHysteresis == nil || c.ChunkedDownloadBGateHysteresis.D() < 0 {
		return DefaultChunkedDownloadBGateHysteresis
	}
	return c.ChunkedDownloadBGateHysteresis.D()
}

// GlobalChunkedDownloadBResumeTTL B 暂停位点有效期（默认 10m）。
func (c *Config) GlobalChunkedDownloadBResumeTTL() time.Duration {
	if c.ChunkedDownloadBResumeTTL == nil || c.ChunkedDownloadBResumeTTL.D() < 0 {
		return DefaultChunkedDownloadBResumeTTL
	}
	return c.ChunkedDownloadBResumeTTL.D()
}

// GlobalChunkedDownloadGlobalRateLimit 全局上游接收限速（默认 0 = 不限速）。
func (c *Config) GlobalChunkedDownloadGlobalRateLimit() int64 {
	if c.ChunkedDownloadGlobalRateLimit == nil {
		return DefaultChunkedDownloadGlobalRateLimit
	}
	if v := c.ChunkedDownloadGlobalRateLimit.Int64(); v >= 0 {
		return v
	}
	return DefaultChunkedDownloadGlobalRateLimit
}

// GlobalChunkedDownloadGlobalRateLimitBurst 限速 burst（0 = 1s 量级，即 rate 字节）。
func (c *Config) GlobalChunkedDownloadGlobalRateLimitBurst() int64 {
	if c.ChunkedDownloadGlobalRateLimitBurst == nil {
		return 0
	}
	if v := c.ChunkedDownloadGlobalRateLimitBurst.Int64(); v >= 0 {
		return v
	}
	return 0
}

// GlobalChunkedDownloadAFloor A 级保底票数（默认 16）。
func (c *Config) GlobalChunkedDownloadAFloor() int {
	if c.ChunkedDownloadAFloor == nil || *c.ChunkedDownloadAFloor < 0 {
		return DefaultChunkedDownloadAFloor
	}
	return *c.ChunkedDownloadAFloor
}

// GlobalChunkedDownloadBMax B 级总票上限（默认 24）。
func (c *Config) GlobalChunkedDownloadBMax() int {
	if c.ChunkedDownloadBMax == nil || *c.ChunkedDownloadBMax < 0 {
		return DefaultChunkedDownloadBMax
	}
	return *c.ChunkedDownloadBMax
}

// GlobalChunkedDownloadPanelShardTableMode 收尾块分表明细模式（默认 sampled）。
// 大小写不敏感（yaml 的 FULL/off 等写法归一后生效，与 env 覆盖同口径）；
// 非法值回落默认（防御性兜底——配置加载路径 validateABConfig 已快速失败，走不到这里）。
func (c *Config) GlobalChunkedDownloadPanelShardTableMode() string {
	if c.ChunkedDownloadPanelShardTableMode == nil {
		return DefaultChunkedDownloadPanelShardTableMode
	}
	m := strings.ToLower(strings.TrimSpace(*c.ChunkedDownloadPanelShardTableMode))
	if !IsValidShardTableMode(m) {
		return DefaultChunkedDownloadPanelShardTableMode
	}
	return m
}

// GlobalChunkedDownloadPanelShardTableFoldLimit 分表明细折叠阈值（默认 16；0 = 不折叠全列）。
func (c *Config) GlobalChunkedDownloadPanelShardTableFoldLimit() int {
	if c.ChunkedDownloadPanelShardTableFoldLimit == nil || *c.ChunkedDownloadPanelShardTableFoldLimit < 0 {
		return DefaultChunkedDownloadPanelShardTableFoldLimit
	}
	return *c.ChunkedDownloadPanelShardTableFoldLimit
}

// validateABConfig 校验 A/B 多源分片新配置（全局与规则级共用；where 为错误前缀）。
// panelShardTableMode / panelShardTableFoldLimit 是进程级面板键（无规则级字段）：
// 规则级调用传 nil, nil；校验口径与 env 覆盖层对称（mode 大小写不敏感、空串视为未配置；
// 非法值快速失败，绝不静默回落默认——审查 P2-7）。
func validateABConfig(where string,
	gateBytes *Bytes, gateTimeout *Duration, raceRatio *float64, raceSources *int,
	slowRatio, severeRatio *float64, avgSamples *int, avgWindow *Duration,
	forecast *Duration, maxReslice *int, resliceInterval *Duration,
	bGateRatio *float64, hysteresis *Duration, resumeTTL *Duration,
	rateLimit, rateBurst *Bytes, aFloor, bMax *int,
	panelShardTableMode *string, panelShardTableFoldLimit *int) error {
	key := func(k string) string {
		if where != "" {
			return where + " " + k
		}
		return k
	}
	if gateBytes != nil && gateBytes.Int64() < 0 {
		return fmt.Errorf("%s 不能为负数（0 = 立即放行），当前为 %s", key("chunked-download-first-race-gate-bytes"), *gateBytes)
	}
	if gateTimeout != nil && gateTimeout.D() < 0 {
		return fmt.Errorf("%s 不能为负数，当前为 %s", key("chunked-download-first-race-gate-timeout"), *gateTimeout)
	}
	if raceRatio != nil && (*raceRatio <= 0 || *raceRatio > 1) {
		return fmt.Errorf("%s 必须在 (0, 1] 之间（默认 %.2f），当前为 %v",
			key("chunked-download-race-strategy-a-ratio"), DefaultChunkedDownloadRaceStrategyARatio, *raceRatio)
	}
	if raceSources != nil && *raceSources != 0 &&
		(*raceSources < ChunkedDownloadRaceSourcesMin || *raceSources > ChunkedDownloadRaceSourcesMax) {
		return fmt.Errorf("%s 的取值范围是 [%d, %d]（0 = 默认 %d），当前为 %d",
			key("chunked-download-race-sources"), ChunkedDownloadRaceSourcesMin,
			ChunkedDownloadRaceSourcesMax, DefaultChunkedDownloadRaceSources, *raceSources)
	}
	for _, item := range []struct {
		name string
		v    *float64
		def  float64
	}{
		{"chunked-download-a-slow-ratio", slowRatio, DefaultChunkedDownloadASlowRatio},
		{"chunked-download-a-severe-ratio", severeRatio, DefaultChunkedDownloadASevereRatio},
		{"chunked-download-b-gate-ratio", bGateRatio, DefaultChunkedDownloadBGateRatio},
	} {
		if item.v != nil && (*item.v <= 0 || *item.v > 1) {
			return fmt.Errorf("%s 必须在 (0, 1] 之间（默认 %.2f），当前为 %v", key(item.name), item.def, *item.v)
		}
	}
	if avgSamples != nil && *avgSamples < 0 {
		return fmt.Errorf("%s 不能为负数（0 = 沿用默认 %d），当前为 %d",
			key("chunked-download-avg-samples"), DefaultChunkedDownloadAvgSamples, *avgSamples)
	}
	for _, item := range []struct {
		name string
		v    *Duration
	}{
		{"chunked-download-avg-window", avgWindow},
		{"chunked-download-slow-forecast", forecast},
		{"chunked-download-reslice-min-interval", resliceInterval},
		{"chunked-download-b-gate-hysteresis", hysteresis},
		{"chunked-download-b-resume-ttl", resumeTTL},
	} {
		if item.v != nil && item.v.D() < 0 {
			return fmt.Errorf("%s 不能为负数，当前为 %s", key(item.name), *item.v)
		}
	}
	if maxReslice != nil && *maxReslice < 0 {
		return fmt.Errorf("%s 不能为负数（0 = 关闭再分片），当前为 %d", key("chunked-download-max-reslice"), *maxReslice)
	}
	if rateLimit != nil && rateLimit.Int64() < 0 {
		return fmt.Errorf("%s 不能为负数（0 = 不限速），当前为 %s", key("chunked-download-global-rate-limit"), *rateLimit)
	}
	if rateBurst != nil && rateBurst.Int64() < 0 {
		return fmt.Errorf("%s 不能为负数（0 = 1s 量级），当前为 %s", key("chunked-download-global-rate-limit-burst"), *rateBurst)
	}
	if aFloor != nil && *aFloor < 0 {
		return fmt.Errorf("%s 不能为负数（默认 %d），当前为 %d", key("chunked-download-a-floor"), DefaultChunkedDownloadAFloor, *aFloor)
	}
	if bMax != nil && *bMax < 0 {
		return fmt.Errorf("%s 不能为负数（默认 %d），当前为 %d", key("chunked-download-b-max-inflight"), DefaultChunkedDownloadBMax, *bMax)
	}
	// 收尾块分表明细模式（chunked-download-panel-shard-table-mode）：full/sampled/off，
	// 大小写不敏感、空串视为未配置；非法值启动快速失败（与 env 覆盖同口径，审查 P2-7）。
	if panelShardTableMode != nil {
		switch strings.ToLower(strings.TrimSpace(*panelShardTableMode)) {
		case "", ShardTableModeFull, ShardTableModeSampled, ShardTableModeOff:
		default:
			return fmt.Errorf("%s 只支持 %s/%s/%s（空 = 默认 %s），当前为 %q",
				key("chunked-download-panel-shard-table-mode"),
				ShardTableModeFull, ShardTableModeSampled, ShardTableModeOff,
				DefaultChunkedDownloadPanelShardTableMode, *panelShardTableMode)
		}
	}
	// 折叠阈值（chunked-download-panel-shard-table-fold-limit）：负数为配置错误；
	// 0 = 不折叠全列（合法语义，不得当未配置）。
	if panelShardTableFoldLimit != nil && *panelShardTableFoldLimit < 0 {
		return fmt.Errorf("%s 不能为负数（默认 %d；0 = 不折叠全列），当前为 %d",
			key("chunked-download-panel-shard-table-fold-limit"),
			DefaultChunkedDownloadPanelShardTableFoldLimit, *panelShardTableFoldLimit)
	}
	return nil
}
