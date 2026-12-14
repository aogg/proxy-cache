// env_override_test.go —— P0-6 通用环境变量覆盖层：
//   - 8 个 env 全部生效（0 值/字节串/布尔/枚举都能解析）；
//   - 优先级 **env > 规则级 > 全局 > 默认**（env 在 ResolveOptions 末尾应用）；
//   - 非法值必须报错（绝不静默忽略）。
package config

import (
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// envChunkConfig 构造「全局 + 一条规则」的分片配置，用于验证四层优先级。
func envChunkConfig(t *testing.T) *Config {
	t.Helper()
	data := `
listen: 127.0.0.1:0
chunked-download-shard-size: 8MB
chunked-download-first-shard-size: 3MB
chunked-download-concurrency: 4
chunked-download-max-concurrency: 8
chunked-download-sources: winner
chunked-download-fast-per-source: 2
chunked-download-slow-tier-enabled: false
chunked-download-max-inflight: 40
domain-rules:
  - name: env-rule
    match: 'chunked\.example\.com'
    chunked-download-shard-size: 16MB
    chunked-download-first-shard-size: 4MB
    chunked-download-concurrency: 8
    chunked-download-max-concurrency: 8
    chunked-download-sources: multi
    chunked-download-fast-per-source: 6
    chunked-download-slow-tier-enabled: false
`
	var c Config
	if err := yaml.Unmarshal([]byte(data), &c); err != nil {
		t.Fatalf("YAML 解析失败: %v", err)
	}
	return &c
}

// TestChunkEnvOverridesPriority 四层优先级：env 必须压过规则级（救火路径不能失效），
// 规则级必须压过全局，全局必须压过默认。
func TestChunkEnvOverridesPriority(t *testing.T) {
	t.Setenv(EnvChunkShardSize, "32MB")
	t.Setenv(EnvChunkFirstShardSize, "5MB")
	t.Setenv(EnvChunkConcurrency, "2")
	t.Setenv(EnvChunkMaxConcurrency, "6")
	t.Setenv(EnvChunkSources, "winner")
	t.Setenv(EnvChunkFastPerSource, "3")
	t.Setenv(EnvChunkSlowTier, "true")
	t.Setenv(EnvChunkMaxInflight, "17")

	c := envChunkConfig(t)
	if err := c.ApplyEnvOverrides(); err != nil {
		t.Fatalf("ApplyEnvOverrides() 意外报错: %v", err)
	}
	if err := c.Validate(); err != nil {
		t.Fatalf("Validate() 意外报错: %v", err)
	}
	// 进程级 max-inflight：env 直接写回全局（无规则级）
	if got := c.GlobalChunkedDownloadMaxInflight(); got != 17 {
		t.Fatalf("env %s 应覆盖全局 max-inflight 为 17，得到 %d", EnvChunkMaxInflight, got)
	}
	// 命中规则：env 全部压过规则级
	o := c.ResolveOptions("chunked.example.com", "https://example.com/x", true)
	if o.ChunkedDownloadShardSize != 32<<20 {
		t.Errorf("分片大小 = %d, want 32MB（env > 规则级 16MB）", o.ChunkedDownloadShardSize)
	}
	if o.ChunkedDownloadFirstShardSize != 5<<20 {
		t.Errorf("首片大小 = %d, want 5MB（env > 规则级 4MB）", o.ChunkedDownloadFirstShardSize)
	}
	if o.ChunkedDownloadConcurrency != 2 || o.ChunkedDownloadMaxConcurrency != 6 {
		t.Errorf("并发 = %d/%d, want 2/6（env > 规则级 8/8）",
			o.ChunkedDownloadConcurrency, o.ChunkedDownloadMaxConcurrency)
	}
	if o.ChunkedDownloadSources != ChunkedDownloadSourcesWinner {
		t.Errorf("来源模式 = %q, want winner（env > 规则级 multi）", o.ChunkedDownloadSources)
	}
	if o.ChunkedDownloadFastPerSource != 3 {
		t.Errorf("快层单源 = %d, want 3（env > 规则级 6）", o.ChunkedDownloadFastPerSource)
	}
	if !o.ChunkedDownloadSlowTierEnabled {
		t.Error("慢层开关 = false, want true（env > 规则级 false）")
	}
}

// TestChunkEnvOverridesRuleOverGlobal 未设置 env 时：规则级 > 全局 > 默认。
func TestChunkEnvOverridesRuleOverGlobal(t *testing.T) {
	for _, k := range []string{EnvChunkShardSize, EnvChunkFirstShardSize, EnvChunkConcurrency,
		EnvChunkMaxConcurrency, EnvChunkSources, EnvChunkFastPerSource, EnvChunkSlowTier,
		EnvChunkMaxInflight} {
		t.Setenv(k, "")
	}
	c := envChunkConfig(t)
	if err := c.ApplyEnvOverrides(); err != nil {
		t.Fatalf("ApplyEnvOverrides() 意外报错: %v", err)
	}
	if err := c.Validate(); err != nil {
		t.Fatalf("Validate() 意外报错: %v", err)
	}
	o := c.ResolveOptions("chunked.example.com", "https://example.com/x", true)
	if o.ChunkedDownloadShardSize != 16<<20 || o.ChunkedDownloadFirstShardSize != 4<<20 ||
		o.ChunkedDownloadSources != ChunkedDownloadSourcesMulti || o.ChunkedDownloadFastPerSource != 6 ||
		o.ChunkedDownloadConcurrency != 8 || o.ChunkedDownloadMaxConcurrency != 8 {
		t.Fatalf("规则级应覆盖全局: shard=%d first=%d sources=%s fast=%d lanes=%d/%d",
			o.ChunkedDownloadShardSize, o.ChunkedDownloadFirstShardSize, o.ChunkedDownloadSources,
			o.ChunkedDownloadFastPerSource, o.ChunkedDownloadConcurrency, o.ChunkedDownloadMaxConcurrency)
	}
	// 未命中规则：全局值
	g := c.ResolveOptions("other.example.com", "https://example.com/x", true)
	if g.ChunkedDownloadShardSize != 8<<20 || g.ChunkedDownloadSources != ChunkedDownloadSourcesWinner ||
		g.ChunkedDownloadFastPerSource != 2 || g.ChunkedDownloadConcurrency != 4 ||
		g.ChunkedDownloadMaxConcurrency != 8 {
		t.Fatalf("未命中规则时应使用全局值: shard=%d sources=%s fast=%d lanes=%d/%d",
			g.ChunkedDownloadShardSize, g.ChunkedDownloadSources, g.ChunkedDownloadFastPerSource,
			g.ChunkedDownloadConcurrency, g.ChunkedDownloadMaxConcurrency)
	}
	// 默认（无 yaml、无 env、无规则）
	d := Default()
	if err := d.ApplyEnvOverrides(); err != nil {
		t.Fatalf("ApplyEnvOverrides() 意外报错: %v", err)
	}
	if err := d.Validate(); err != nil {
		t.Fatalf("Validate() 意外报错: %v", err)
	}
	do := d.ResolveOptions("default.example.com", "https://example.com/x", true)
	if do.ChunkedDownloadFastPerSource != DefaultChunkedDownloadFastPerSource ||
		do.ChunkedDownloadSlowTierMaxLanes != DefaultChunkedDownloadSlowTierMaxLanes ||
		do.ChunkedDownloadSlowTierEnabled != DefaultChunkedDownloadSlowTierEnabled ||
		do.ChunkedDownloadMaxInflight != DefaultChunkedDownloadMaxInflight {
		t.Fatalf("默认生效值不符: fast=%d slowLanes=%d slow=%v maxInflight=%d",
			do.ChunkedDownloadFastPerSource, do.ChunkedDownloadSlowTierMaxLanes,
			do.ChunkedDownloadSlowTierEnabled, do.ChunkedDownloadMaxInflight)
	}
}

// TestChunkEnvOverridesInvalid 非法 env 必须报错（启动快速失败），绝不静默忽略。
func TestChunkEnvOverridesInvalid(t *testing.T) {
	cases := []struct {
		key string
		val string
	}{
		{EnvChunkFastPerSource, "9"},
		{EnvChunkFastPerSource, "abc"},
		{EnvChunkSlowTier, "maybe"},
		{EnvChunkShardSize, "2MB"},   // 低于 3MB 下限
		{EnvChunkShardSize, "200MB"}, // 高于 100MB 上限
		{EnvChunkShardSize, "not-a-size"},
		{EnvChunkFirstShardSize, "1MB"},
		{EnvChunkMaxConcurrency, "1"},
		{EnvChunkMaxConcurrency, "41"},
		{EnvChunkConcurrency, "abc"},
		{EnvChunkSources, "both"},
		{EnvChunkMaxInflight, "-1"},
		{EnvChunkMaxInflight, "many"},
	}
	for _, tc := range cases {
		t.Run(tc.key+"="+tc.val, func(t *testing.T) {
			t.Setenv(tc.key, tc.val)
			if err := Default().ApplyEnvOverrides(); err == nil {
				t.Fatalf("%s=%q 应报错，却静默通过", tc.key, tc.val)
			} else if !strings.Contains(err.Error(), tc.key) {
				t.Fatalf("错误信息应包含环境变量名 %s，得到 %v", tc.key, err)
			}
		})
	}
}

// TestChunkEnvOverridesConcurrencyConflict 两个并发 env 自相矛盾时报错（初始路数 > 上限）。
func TestChunkEnvOverridesConcurrencyConflict(t *testing.T) {
	t.Setenv(EnvChunkConcurrency, "40")
	t.Setenv(EnvChunkMaxConcurrency, "4")
	err := Default().ApplyEnvOverrides()
	if err == nil {
		t.Fatal("初始路数 env > 上限 env 应报错")
	}
	if !strings.Contains(err.Error(), EnvChunkConcurrency) {
		t.Fatalf("错误信息应点名 %s: %v", EnvChunkConcurrency, err)
	}
}

// TestChunkEnvOverridesZeroAuto 0 值语义：分片大小 0 = 自动档，可通过 env 救火。
func TestChunkEnvOverridesZeroAuto(t *testing.T) {
	t.Setenv(EnvChunkShardSize, "0")
	c := envChunkConfig(t)
	if err := c.ApplyEnvOverrides(); err != nil {
		t.Fatalf("ApplyEnvOverrides() 意外报错: %v", err)
	}
	if err := c.Validate(); err != nil {
		t.Fatalf("Validate() 意外报错: %v", err)
	}
	o := c.ResolveOptions("chunked.example.com", "https://example.com/x", true)
	if o.ChunkedDownloadShardSize != 0 {
		t.Fatalf("env 分片大小 0 应表示自动档，得到 %d", o.ChunkedDownloadShardSize)
	}
}
