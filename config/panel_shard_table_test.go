// panel_shard_table_test.go —— 收尾块分表明细两个新配置键：
//   - chunked-download-panel-shard-table-mode（full|sampled|off，默认 sampled）；
//   - chunked-download-panel-shard-table-fold-limit（整数，默认 16）。
//
// 覆盖：默认值、env 覆盖（含大小写归一）、yaml 配置、非法值快速失败、0/负数防御归一。
package config

import (
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// TestPanelShardTableDefaults 默认值：未配置时 mode=sampled、fold-limit=16。
func TestPanelShardTableDefaults(t *testing.T) {
	var c Config
	if got := c.GlobalChunkedDownloadPanelShardTableMode(); got != DefaultChunkedDownloadPanelShardTableMode {
		t.Fatalf("默认分表明细模式 = %q, want %q", got, DefaultChunkedDownloadPanelShardTableMode)
	}
	if DefaultChunkedDownloadPanelShardTableMode != ShardTableModeSampled {
		t.Fatalf("默认模式必须是 sampled，得到 %q", DefaultChunkedDownloadPanelShardTableMode)
	}
	if got := c.GlobalChunkedDownloadPanelShardTableFoldLimit(); got != DefaultChunkedDownloadPanelShardTableFoldLimit {
		t.Fatalf("默认折叠阈值 = %d, want %d", got, DefaultChunkedDownloadPanelShardTableFoldLimit)
	}
	if DefaultChunkedDownloadPanelShardTableFoldLimit != 16 {
		t.Fatalf("默认折叠阈值必须是 16，得到 %d", DefaultChunkedDownloadPanelShardTableFoldLimit)
	}
}

// TestPanelShardTableYamlAndGetter yaml 配置与 getter 归一化：
//   - 合法 mode 原样生效；
//   - 非法 mode 回落默认（防御性归一化，与既有 getter 约定一致）；
//   - 负数 fold-limit 回落默认；
//   - fold-limit=0 表示「不折叠全列」，必须保留（不能当未配置）。
func TestPanelShardTableYamlAndGetter(t *testing.T) {
	data := `
listen: 127.0.0.1:0
chunked-download-panel-shard-table-mode: full
chunked-download-panel-shard-table-fold-limit: 8
`
	var c Config
	if err := yaml.Unmarshal([]byte(data), &c); err != nil {
		t.Fatalf("YAML 解析失败: %v", err)
	}
	if got := c.GlobalChunkedDownloadPanelShardTableMode(); got != ShardTableModeFull {
		t.Fatalf("yaml 配置 full 应生效，得到 %q", got)
	}
	if got := c.GlobalChunkedDownloadPanelShardTableFoldLimit(); got != 8 {
		t.Fatalf("yaml 配置折叠阈值 8 应生效，得到 %d", got)
	}

	bad := `
listen: 127.0.0.1:0
chunked-download-panel-shard-table-mode: not-a-mode
chunked-download-panel-shard-table-fold-limit: -3
`
	var c2 Config
	if err := yaml.Unmarshal([]byte(bad), &c2); err != nil {
		t.Fatalf("YAML 解析失败: %v", err)
	}
	if got := c2.GlobalChunkedDownloadPanelShardTableMode(); got != DefaultChunkedDownloadPanelShardTableMode {
		t.Fatalf("非法 mode 应回落默认，得到 %q", got)
	}
	if got := c2.GlobalChunkedDownloadPanelShardTableFoldLimit(); got != DefaultChunkedDownloadPanelShardTableFoldLimit {
		t.Fatalf("负数折叠阈值应回落默认，得到 %d", got)
	}

	zero := `
listen: 127.0.0.1:0
chunked-download-panel-shard-table-fold-limit: 0
`
	var c3 Config
	if err := yaml.Unmarshal([]byte(zero), &c3); err != nil {
		t.Fatalf("YAML 解析失败: %v", err)
	}
	if got := c3.GlobalChunkedDownloadPanelShardTableFoldLimit(); got != 0 {
		t.Fatalf("fold-limit=0 语义是「不折叠全列」，必须保留 0，得到 %d", got)
	}
}

// TestPanelShardTableEnvOverride 环境变量覆盖：mode（大小写归一）与阈值都要生效，
// 且 env 优先级高于 yaml 配置。
func TestPanelShardTableEnvOverride(t *testing.T) {
	data := `
listen: 127.0.0.1:0
chunked-download-panel-shard-table-mode: sampled
chunked-download-panel-shard-table-fold-limit: 16
`
	var c Config
	if err := yaml.Unmarshal([]byte(data), &c); err != nil {
		t.Fatalf("YAML 解析失败: %v", err)
	}
	t.Setenv(EnvChunkPanelShardTableMode, "OFF")
	t.Setenv(EnvChunkPanelShardTableFoldLimit, "32")
	if err := c.ApplyEnvOverrides(); err != nil {
		t.Fatalf("ApplyEnvOverrides() 意外报错: %v", err)
	}
	if got := c.GlobalChunkedDownloadPanelShardTableMode(); got != ShardTableModeOff {
		t.Fatalf("env %s=OFF（大小写归一）应覆盖为 off，得到 %q", EnvChunkPanelShardTableMode, got)
	}
	if got := c.GlobalChunkedDownloadPanelShardTableFoldLimit(); got != 32 {
		t.Fatalf("env %s=32 应覆盖为 32，得到 %d", EnvChunkPanelShardTableFoldLimit, got)
	}
}

// TestPanelShardTableEnvInvalid 非法 env 值必须快速失败（绝不静默忽略）。
func TestPanelShardTableEnvInvalid(t *testing.T) {
	t.Setenv(EnvChunkPanelShardTableMode, "always")
	if err := (&Config{}).ApplyEnvOverrides(); err == nil {
		t.Fatalf("非法 mode 环境变量应报错")
	} else if !strings.Contains(err.Error(), EnvChunkPanelShardTableMode) {
		t.Fatalf("错误信息应点名环境变量 %s，得到 %v", EnvChunkPanelShardTableMode, err)
	}
	t.Setenv(EnvChunkPanelShardTableMode, "")
	t.Setenv(EnvChunkPanelShardTableFoldLimit, "-1")
	if err := (&Config{}).ApplyEnvOverrides(); err == nil {
		t.Fatalf("负数折叠阈值环境变量应报错")
	} else if !strings.Contains(err.Error(), EnvChunkPanelShardTableFoldLimit) {
		t.Fatalf("错误信息应点名环境变量 %s，得到 %v", EnvChunkPanelShardTableFoldLimit, err)
	}
}

// TestPanelShardTableValidateFastFail 审查 P2-7：yaml 非法值与 env 非法值口径对称——
// 两个新配置键纳入 validateABConfig 后，yaml 非法值在配置加载（Validate）即快速失败，
// 不再静默回落默认；大小写不敏感（FULL→full）与 fold-limit=0 合法语义保持。
func TestPanelShardTableValidateFastFail(t *testing.T) {
	// 非法 mode：Validate 报错并点名配置键。
	bad := `
listen: 127.0.0.1:0
chunked-download-panel-shard-table-mode: not-a-mode
`
	var c Config
	if err := yaml.Unmarshal([]byte(bad), &c); err != nil {
		t.Fatalf("YAML 解析失败: %v", err)
	}
	if err := c.Validate(); err == nil {
		t.Fatalf("yaml 非法 mode 应在 Validate 快速失败，不再静默回落默认")
	} else if !strings.Contains(err.Error(), "chunked-download-panel-shard-table-mode") {
		t.Fatalf("错误信息应点名配置键，得到 %v", err)
	}
	// 负数折叠阈值：Validate 报错并点名配置键。
	neg := `
listen: 127.0.0.1:0
chunked-download-panel-shard-table-fold-limit: -3
`
	var c2 Config
	if err := yaml.Unmarshal([]byte(neg), &c2); err != nil {
		t.Fatalf("YAML 解析失败: %v", err)
	}
	if err := c2.Validate(); err == nil {
		t.Fatalf("yaml 负数折叠阈值应在 Validate 快速失败")
	} else if !strings.Contains(err.Error(), "chunked-download-panel-shard-table-fold-limit") {
		t.Fatalf("错误信息应点名配置键，得到 %v", err)
	}
	// 大小写不敏感：FULL 合法且 getter 归一为 full（与 env 的 OFF→off 同口径）。
	upper := `
listen: 127.0.0.1:0
chunked-download-panel-shard-table-mode: FULL
chunked-download-panel-shard-table-fold-limit: 0
`
	var c3 Config
	if err := yaml.Unmarshal([]byte(upper), &c3); err != nil {
		t.Fatalf("YAML 解析失败: %v", err)
	}
	if err := c3.Validate(); err != nil {
		t.Fatalf("大写 FULL 应视为合法（大小写不敏感）：%v", err)
	}
	if got := c3.GlobalChunkedDownloadPanelShardTableMode(); got != ShardTableModeFull {
		t.Fatalf("大写 FULL 应归一为 full，得到 %q", got)
	}
	if got := c3.GlobalChunkedDownloadPanelShardTableFoldLimit(); got != 0 {
		t.Fatalf("fold-limit=0 语义是「不折叠全列」，必须保留 0，得到 %d", got)
	}
}
