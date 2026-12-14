// config_chunk_speed_test.go —— P0-3/P0-4/P0-7 的新配置键：缺省值、钳制与校验。
//   - chunked-download-fast-per-source（默认 4，[1,8]）；
//   - chunked-download-slow-tier-enabled（默认 false）；
//   - chunked-download-slow-tier-max-lanes（默认 2，[0,8]）；
//   - chunked-download-max-inflight（默认 40，0 = 只记账不限制，负数报错）；
//   - AutoChunkShardSize 的 ≥16GB → 32MB 档位（P0-7，边界见 config_chunked_test.go）。
package config

import (
	"strings"
	"testing"
)

// TestChunkSpeedDefaults 新键的缺省生效值（默认行为必须安全：慢层关、账本 40）。
func TestChunkSpeedDefaults(t *testing.T) {
	c := Default()
	if got := c.GlobalChunkedDownloadFastPerSource(); got != DefaultChunkedDownloadFastPerSource {
		t.Errorf("chunked-download-fast-per-source 缺省 = %d, want %d", got, DefaultChunkedDownloadFastPerSource)
	}
	if got := c.GlobalChunkedDownloadSlowTierEnabled(); got != DefaultChunkedDownloadSlowTierEnabled {
		t.Errorf("chunked-download-slow-tier-enabled 缺省 = %v, want false（默认关闭）", got)
	}
	if got := c.GlobalChunkedDownloadSlowTierMaxLanes(); got != DefaultChunkedDownloadSlowTierMaxLanes {
		t.Errorf("chunked-download-slow-tier-max-lanes 缺省 = %d, want %d", got, DefaultChunkedDownloadSlowTierMaxLanes)
	}
	if got := c.GlobalChunkedDownloadMaxInflight(); got != DefaultChunkedDownloadMaxInflight {
		t.Errorf("chunked-download-max-inflight 缺省 = %d, want %d（手工记录 40）", got, DefaultChunkedDownloadMaxInflight)
	}
}

// TestChunkSpeedGetterClamp 生效值钳制（单测直接拼 Config 绕过 Validate 时也必须安全）。
func TestChunkSpeedGetterClamp(t *testing.T) {
	cases := []struct {
		name string
		in   *int
		get  func(*Config) int
		want int
	}{
		{"fast=nil", nil, func(c *Config) int { return c.GlobalChunkedDownloadFastPerSource() }, DefaultChunkedDownloadFastPerSource},
		{"fast=0", intPtr(0), func(c *Config) int { return c.GlobalChunkedDownloadFastPerSource() }, DefaultChunkedDownloadFastPerSource},
		{"fast=99", intPtr(99), func(c *Config) int { return c.GlobalChunkedDownloadFastPerSource() }, ChunkedDownloadFastPerSourceMax},
		{"fast=-3", intPtr(-3), func(c *Config) int { return c.GlobalChunkedDownloadFastPerSource() }, DefaultChunkedDownloadFastPerSource},
		{"slowLanes=nil", nil, func(c *Config) int { return c.GlobalChunkedDownloadSlowTierMaxLanes() }, DefaultChunkedDownloadSlowTierMaxLanes},
		{"slowLanes=0", intPtr(0), func(c *Config) int { return c.GlobalChunkedDownloadSlowTierMaxLanes() }, DefaultChunkedDownloadSlowTierMaxLanes},
		{"slowLanes=99", intPtr(99), func(c *Config) int { return c.GlobalChunkedDownloadSlowTierMaxLanes() }, ChunkedDownloadSlowTierMaxLanesMax},
		{"inflight=-5", intPtr(-5), func(c *Config) int { return c.GlobalChunkedDownloadMaxInflight() }, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := Default()
			// 按被测 getter 选择赋值字段
			switch tc.name {
			case "slowLanes=nil", "slowLanes=0", "slowLanes=99":
				c.ChunkedDownloadSlowTierMaxLanes = tc.in
			case "inflight=-5":
				c.ChunkedDownloadMaxInflight = tc.in
			default:
				c.ChunkedDownloadFastPerSource = tc.in
			}
			if got := tc.get(c); got != tc.want {
				t.Fatalf("%s: got %d, want %d", tc.name, got, tc.want)
			}
		})
	}
}

// TestValidateChunkedTier 新键的取值范围校验（全局与规则级）：越界/负数启动报错。
func TestValidateChunkedTier(t *testing.T) {
	cases := []struct {
		name    string
		mutate  func(*Config)
		wantErr bool
	}{
		{"默认合法", func(c *Config) {}, false},
		{"fast=8 合法", func(c *Config) { c.ChunkedDownloadFastPerSource = intPtr(8) }, false},
		{"fast=9 报错", func(c *Config) { c.ChunkedDownloadFastPerSource = intPtr(9) }, true},
		{"fast=0 合法（默认 4）", func(c *Config) { c.ChunkedDownloadFastPerSource = intPtr(0) }, false},
		{"slowLanes=8 合法", func(c *Config) { c.ChunkedDownloadSlowTierMaxLanes = intPtr(8) }, false},
		{"slowLanes=9 报错", func(c *Config) { c.ChunkedDownloadSlowTierMaxLanes = intPtr(9) }, true},
		{"slowLanes=-1 报错", func(c *Config) { c.ChunkedDownloadSlowTierMaxLanes = intPtr(-1) }, true},
		{"inflight=0 合法（只记账）", func(c *Config) { c.ChunkedDownloadMaxInflight = intPtr(0) }, false},
		{"inflight=-1 报错", func(c *Config) { c.ChunkedDownloadMaxInflight = intPtr(-1) }, true},
		{"规则级 fast=9 报错", func(c *Config) {
			c.DomainRules = []DomainRule{{Name: "r", Match: `x\.example\.com`, ChunkedDownloadFastPerSource: intPtr(9)}}
		}, true},
		{"规则级 slowLanes=9 报错", func(c *Config) {
			c.DomainRules = []DomainRule{{Name: "r", Match: `x\.example\.com`, ChunkedDownloadSlowTierMaxLanes: intPtr(9)}}
		}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := Default()
			tc.mutate(c)
			err := c.Validate()
			if tc.wantErr && err == nil {
				t.Fatal("应报错却通过校验")
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("不应报错: %v", err)
			}
			if tc.wantErr {
				key := "chunked-download-fast-per-source"
				if strings.Contains(tc.name, "slowLanes") {
					key = "chunked-download-slow-tier-max-lanes"
				}
				if strings.Contains(tc.name, "inflight") {
					key = "chunked-download-max-inflight"
				}
				if !strings.Contains(err.Error(), key) {
					t.Fatalf("错误信息应包含键名 %q: %v", key, err)
				}
			}
		})
	}
}

// TestChunkSlowTierMaxLanesZeroMeansDefault 统一语义的边界用例：慢层上限 0 = 沿用默认 2
// （**不是**「不启用」；关闭慢层必须由 chunked-download-slow-tier-enabled: false 表达）。
// 文档/注释/生效值/规则级回落四条口径必须一致，防止再回到「文档写 0=不启用、实现回落 2」。
func TestChunkSlowTierMaxLanesZeroMeansDefault(t *testing.T) {
	c := Default()
	c.ChunkedDownloadSlowTierEnabled = boolPtr(true)
	c.ChunkedDownloadSlowTierMaxLanes = intPtr(0)
	if err := c.Validate(); err != nil {
		t.Fatalf("0 必须在合法范围内（0 = 沿用默认）: %v", err)
	}
	if got := c.GlobalChunkedDownloadSlowTierMaxLanes(); got != DefaultChunkedDownloadSlowTierMaxLanes {
		t.Fatalf("0 必须 = 沿用默认 %d（不是 0/不启用），得到 %d",
			DefaultChunkedDownloadSlowTierMaxLanes, got)
	}
	o := c.ResolveOptions("default.example.com", "https://example.com/x", true)
	if !o.ChunkedDownloadSlowTierEnabled {
		t.Fatal("上限 0 不得关闭慢层（开关与上限分离）")
	}
	if o.ChunkedDownloadSlowTierMaxLanes != DefaultChunkedDownloadSlowTierMaxLanes {
		t.Fatalf("Options 慢层上限 = %d, want 默认 %d",
			o.ChunkedDownloadSlowTierMaxLanes, DefaultChunkedDownloadSlowTierMaxLanes)
	}
	// 规则级显式 0 同样沿用全局默认（0 无法表达「不启用」）
	c.DomainRules = []DomainRule{{
		Name: "r", Match: `.*`, ChunkedDownloadSlowTierMaxLanes: intPtr(0),
	}}
	if err := c.Validate(); err != nil {
		t.Fatalf("规则级 0 必须合法: %v", err)
	}
	o2 := c.ResolveOptions("example.com", "https://example.com/x", true)
	if o2.ChunkedDownloadSlowTierMaxLanes != DefaultChunkedDownloadSlowTierMaxLanes {
		t.Fatalf("规则级 0 应沿用默认 %d，得到 %d",
			DefaultChunkedDownloadSlowTierMaxLanes, o2.ChunkedDownloadSlowTierMaxLanes)
	}
	// 唯一正确的关闭方式：开关本身
	c.ChunkedDownloadSlowTierEnabled = boolPtr(false)
	if c.GlobalChunkedDownloadSlowTierEnabled() {
		t.Fatal("chunked-download-slow-tier-enabled: false 必须关闭慢层")
	}
}

// TestResolveOptionsTierDefaults 新键进入单次请求的最终 Options（规则未配置 = 全局默认）。
func TestResolveOptionsTierDefaults(t *testing.T) {
	c := Default()
	if err := c.Validate(); err != nil {
		t.Fatalf("Validate() 意外报错: %v", err)
	}
	o := c.ResolveOptions("default.example.com", "https://example.com/x", true)
	if o.ChunkedDownloadFastPerSource != DefaultChunkedDownloadFastPerSource {
		t.Errorf("Options.ChunkedDownloadFastPerSource = %d, want %d",
			o.ChunkedDownloadFastPerSource, DefaultChunkedDownloadFastPerSource)
	}
	if o.ChunkedDownloadSlowTierEnabled {
		t.Error("Options.ChunkedDownloadSlowTierEnabled 缺省必须为 false（默认安全）")
	}
	if o.ChunkedDownloadSlowTierMaxLanes != DefaultChunkedDownloadSlowTierMaxLanes {
		t.Errorf("Options.ChunkedDownloadSlowTierMaxLanes = %d, want %d",
			o.ChunkedDownloadSlowTierMaxLanes, DefaultChunkedDownloadSlowTierMaxLanes)
	}
	if o.ChunkedDownloadMaxInflight != DefaultChunkedDownloadMaxInflight {
		t.Errorf("Options.ChunkedDownloadMaxInflight = %d, want %d",
			o.ChunkedDownloadMaxInflight, DefaultChunkedDownloadMaxInflight)
	}
}
