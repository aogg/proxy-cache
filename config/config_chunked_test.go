package config

// config_chunked_test.go —— 真分片下载配置（chunked-download-*）的缺省值、校验与覆盖解析：
//   - 缺省值：开启 / 4 路 / 上限 16 / 64MB / 自适应开 / **multi** / 自动分片大小 / 首片 3MB /
//     单源 1 路 / 竞速关 / Range 探测开 / **源数上限 3**；
//   - 校验：并发路数 [2,40]、上限不小于初始路数、分片大小 [3MB,100MB]、来源模式
//     winner|multi、单源上限 [1,4]、源数上限 [1,8]、体积门槛非负；规则级同款校验；
//   - 解析：全局值进入 Options；规则级覆盖全局；「规则初始路数 8 + 全局上限 4」跨层级
//     组合被钳制；自动分片大小的三档边界（<1GB 4MB / <4GB 8MB / 更大 16MB）与硬上下限。

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// TestChunkedDownloadDefaults 验证新老配置键的缺省生效值。
func TestChunkedDownloadDefaults(t *testing.T) {
	c := Default()
	if !c.GlobalChunkedDownloadEnabled() {
		t.Error("chunked-download-enabled 缺省应为 true（默认开启）")
	}
	disabled := Default()
	disabled.ChunkedDownloadEnabled = boolPtr(false)
	if disabled.GlobalChunkedDownloadEnabled() {
		t.Error("显式 chunked-download-enabled: false 应关闭真分片下载")
	}
	if got := c.GlobalChunkedDownloadConcurrency(); got != DefaultChunkedDownloadConcurrency {
		t.Errorf("chunked-download-concurrency 缺省 = %d, want %d", got, DefaultChunkedDownloadConcurrency)
	}
	if got := c.GlobalChunkedDownloadMaxConcurrency(); got != DefaultChunkedDownloadMaxConcurrency {
		t.Errorf("chunked-download-max-concurrency 缺省 = %d, want %d", got, DefaultChunkedDownloadMaxConcurrency)
	}
	if got := c.GlobalChunkedDownloadMinSize(); got != DefaultChunkedDownloadMinSize {
		t.Errorf("chunked-download-min-size 缺省 = %d, want %d", got, DefaultChunkedDownloadMinSize)
	}
	if !c.GlobalChunkedDownloadAdaptive() {
		t.Error("chunked-download-adaptive 缺省应为 true（自适应开启）")
	}
	if got := c.GlobalChunkedDownloadSources(); got != ChunkedDownloadSourcesMulti {
		t.Errorf("chunked-download-sources 缺省 = %q, want %q（最终默认启用多源分片）", got, ChunkedDownloadSourcesMulti)
	}
	if got := c.GlobalChunkedDownloadMaxSources(); got != DefaultChunkedDownloadMaxSources {
		t.Errorf("chunked-download-max-sources 缺省 = %d, want %d", got, DefaultChunkedDownloadMaxSources)
	}
	if got := c.GlobalChunkedDownloadShardSize(); got != DefaultChunkedDownloadShardSize {
		t.Errorf("chunked-download-shard-size 缺省 = %d, want 0（自动档）", got)
	}
	if got := c.GlobalChunkedDownloadFirstShardSize(); got != DefaultChunkedDownloadFirstShardSize {
		t.Errorf("chunked-download-first-shard-size 缺省 = %d, want %d", got, DefaultChunkedDownloadFirstShardSize)
	}
	if got := c.GlobalChunkedDownloadPerSource(); got != DefaultChunkedDownloadPerSource {
		t.Errorf("chunked-download-per-source 缺省 = %d, want %d", got, DefaultChunkedDownloadPerSource)
	}
	if c.GlobalChunkedDownloadShardRace() {
		t.Error("chunked-download-shard-race 缺省应为 false（竞速默认关闭）")
	}
	if !c.GlobalChunkedDownloadRangeProbe() {
		t.Error("chunked-download-range-probe 缺省应为 true（Range 探测开启）")
	}
	// 缺省值本身要落在合理量级（防止常量被误改而文档失真）
	if DefaultChunkedDownloadConcurrency < 2 || DefaultChunkedDownloadConcurrency > 40 {
		t.Errorf("缺省并发 %d 越界 [2,40]", DefaultChunkedDownloadConcurrency)
	}
	if DefaultChunkedDownloadMaxConcurrency != 16 {
		t.Errorf("缺省上限 = %d, want 16", DefaultChunkedDownloadMaxConcurrency)
	}
	if DefaultChunkedDownloadMinSize != 64<<20 {
		t.Errorf("缺省体积门槛 = %d, want 64MB", DefaultChunkedDownloadMinSize)
	}
	if DefaultChunkedDownloadFirstShardSize != ChunkedShardMinSize {
		t.Errorf("缺省首片 = %d, want 3MB", DefaultChunkedDownloadFirstShardSize)
	}
	if DefaultChunkedDownloadMaxSources != 3 {
		t.Errorf("缺省源数上限 = %d, want 3", DefaultChunkedDownloadMaxSources)
	}
	if DefaultChunkedDownloadSources != ChunkedDownloadSourcesMulti {
		t.Errorf("缺省来源模式 = %q, want multi", DefaultChunkedDownloadSources)
	}
}

// TestAutoChunkShardSize 验证旧路径自动分片大小的档位（总开关关闭时必须完全保持旧行为：
// <1GB 4MB / <4GB 8MB / <16GB 16MB / ≥16GB 32MB，不自动放大到 64/100MB）；
// 新引擎 AB 专用档位（≥64GB 64MB / ≥256GB 100MB）只在 AutoChunkShardSizeAB 提供。
func TestAutoChunkShardSize(t *testing.T) {
	oldCases := []struct {
		total int64
		want  int64
	}{
		{10 << 20, 4 << 20},
		{255 << 20, 4 << 20},
		{1<<30 - 1, 4 << 20},
		{1 << 30, 8 << 20},
		{4<<30 - 1, 8 << 20},
		{4 << 30, 16 << 20},
		{16<<30 - 1, 16 << 20},
		{16 << 30, 32 << 20},
		{64<<30 - 1, 32 << 20},
		{64 << 30, 32 << 20},
		{200 << 30, 32 << 20},
		{256 << 30, 32 << 20},
	}
	for _, tt := range oldCases {
		if got := AutoChunkShardSize(tt.total); got != tt.want {
			t.Errorf("AutoChunkShardSize(%d) = %d, want %d", tt.total, got, tt.want)
		}
	}
	abCases := []struct {
		total int64
		want  int64
	}{
		{10 << 20, 4 << 20},
		{1 << 30, 8 << 20},
		{4 << 30, 16 << 20},
		{16 << 30, 32 << 20},
		{64<<30 - 1, 32 << 20},
		{64 << 30, 64 << 20},
		{256<<30 - 1, 64 << 20},
		{256 << 30, 100 << 20},
		{200 << 30, 64 << 20},
	}
	for _, tt := range abCases {
		if got := AutoChunkShardSizeAB(tt.total); got != tt.want {
			t.Errorf("AutoChunkShardSizeAB(%d) = %d, want %d", tt.total, got, tt.want)
		}
	}
	if got := ClampChunkShardSize(1 << 20); got != ChunkedShardMinSize {
		t.Errorf("小于 3MB 应钳制到 3MB，得到 %d", got)
	}
	if got := ClampChunkShardSize(200 << 20); got != ChunkedShardMaxSize {
		t.Errorf("大于 100MB 应钳制到 100MB，得到 %d", got)
	}
	if got := ClampChunkShardSize(0); got != 0 {
		t.Errorf("0 应原样返回（自动档），得到 %d", got)
	}
}

// TestChunkedDownloadValidate 验证全局与规则级的数值校验（越界/负数/矛盾直接报错）。
func TestChunkedDownloadValidate(t *testing.T) {
	build := func(mutate func(c *Config)) *Config {
		c := Default()
		mutate(c)
		return c
	}
	tests := []struct {
		name    string
		mutate  func(c *Config)
		wantErr string
	}{
		{name: "并发低于 2 报错", mutate: func(c *Config) { c.ChunkedDownloadConcurrency = intPtr(1) },
			wantErr: "chunked-download-concurrency"},
		{name: "并发高于 40 报错", mutate: func(c *Config) { c.ChunkedDownloadConcurrency = intPtr(41) },
			wantErr: "chunked-download-concurrency"},
		{name: "上限高于 40 报错", mutate: func(c *Config) { c.ChunkedDownloadMaxConcurrency = intPtr(41) },
			wantErr: "chunked-download-max-concurrency"},
		{name: "上限小于初始路数报错", mutate: func(c *Config) {
			c.ChunkedDownloadConcurrency = intPtr(8)
			c.ChunkedDownloadMaxConcurrency = intPtr(4)
		}, wantErr: "不得大于"},
		{name: "体积门槛为负报错", mutate: func(c *Config) { c.ChunkedDownloadMinSize = bytesPtr(-1) },
			wantErr: "chunked-download-min-size"},
		{name: "常规分片小于 3MB 报错", mutate: func(c *Config) { c.ChunkedDownloadShardSize = bytesPtr(1 << 20) },
			wantErr: "chunked-download-shard-size"},
		{name: "常规分片大于 100MB 报错", mutate: func(c *Config) { c.ChunkedDownloadShardSize = bytesPtr(101 << 20) },
			wantErr: "chunked-download-shard-size"},
		{name: "首片小于 3MB 报错", mutate: func(c *Config) { c.ChunkedDownloadFirstShardSize = bytesPtr(1 << 20) },
			wantErr: "chunked-download-first-shard-size"},
		{name: "首片为负报错", mutate: func(c *Config) { c.ChunkedDownloadFirstShardSize = bytesPtr(-1) },
			wantErr: "chunked-download-first-shard-size"},
		{name: "来源模式非法报错", mutate: func(c *Config) { c.ChunkedDownloadSources = strPtr("both") },
			wantErr: "chunked-download-sources"},
		{name: "单源上限为 0 报错", mutate: func(c *Config) { c.ChunkedDownloadPerSource = intPtr(-1) },
			wantErr: "chunked-download-per-source"},
		{name: "单源上限高于 4 报错", mutate: func(c *Config) { c.ChunkedDownloadPerSource = intPtr(5) },
			wantErr: "chunked-download-per-source"},
		{name: "源数上限为 0 合法（沿用默认）", mutate: func(c *Config) { c.ChunkedDownloadMaxSources = intPtr(0) }},
		{name: "源数上限低于 1 报错", mutate: func(c *Config) { c.ChunkedDownloadMaxSources = intPtr(-1) },
			wantErr: "chunked-download-max-sources"},
		{name: "源数上限高于 8 报错", mutate: func(c *Config) { c.ChunkedDownloadMaxSources = intPtr(9) },
			wantErr: "chunked-download-max-sources"},
		{name: "合法区间通过", mutate: func(c *Config) {
			c.ChunkedDownloadEnabled = boolPtr(true)
			c.ChunkedDownloadConcurrency = intPtr(2)
			c.ChunkedDownloadMaxConcurrency = intPtr(40)
			c.ChunkedDownloadMinSize = bytesPtr(0)
			c.ChunkedDownloadAdaptive = boolPtr(false)
			c.ChunkedDownloadSources = strPtr("multi")
			c.ChunkedDownloadMaxSources = intPtr(8)
			c.ChunkedDownloadShardSize = bytesPtr(8 << 20)
			c.ChunkedDownloadFirstShardSize = bytesPtr(3 << 20)
			c.ChunkedDownloadPerSource = intPtr(2)
			c.ChunkedDownloadShardRace = boolPtr(true)
			c.ChunkedDownloadRangeProbe = boolPtr(false)
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := build(tt.mutate).Validate()
			if tt.wantErr == "" {
				if err != nil {
					t.Fatalf("Validate() 意外报错: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("Validate() = %v, want 包含 %q", err, tt.wantErr)
			}
		})
	}

	// 规则级同款校验：越界并发与非法分片大小都要能定位到规则
	c := Default()
	c.DomainRules = []DomainRule{{
		Match:                      `example\.com`,
		ChunkedDownloadConcurrency: intPtr(41),
	}}
	if err := c.Validate(); err == nil || !strings.Contains(err.Error(), "domain-rules[0]") {
		t.Fatalf("规则级越界并发应报错并定位到规则，实际: %v", err)
	}
	c2 := Default()
	c2.DomainRules = []DomainRule{{
		Match:                         `example\.com`,
		ChunkedDownloadShardSize:      bytesPtr(1 << 20),
		ChunkedDownloadPerSource:      intPtr(9),
		ChunkedDownloadSources:        strPtr("x"),
		ChunkedDownloadFirstShardSize: bytesPtr(2 << 20),
	}}
	if err := c2.Validate(); err == nil || !strings.Contains(err.Error(), "domain-rules[0]") {
		t.Fatalf("规则级非法分片配置应报错并定位到规则，实际: %v", err)
	}
}

// TestResolveChunkedDownloadOptions 验证全局 → 规则的覆盖解析与跨层级钳制。
func TestResolveChunkedDownloadOptions(t *testing.T) {
	c := Default()
	c.ChunkedDownloadEnabled = boolPtr(true)
	c.ChunkedDownloadConcurrency = intPtr(4)
	c.ChunkedDownloadMaxConcurrency = intPtr(16)
	c.ChunkedDownloadMinSize = bytesPtr(128 << 20)
	c.ChunkedDownloadAdaptive = boolPtr(true)
	c.ChunkedDownloadSources = strPtr("multi")
	c.ChunkedDownloadMaxSources = intPtr(4)
	c.ChunkedDownloadShardSize = bytesPtr(8 << 20)
	c.ChunkedDownloadFirstShardSize = bytesPtr(3 << 20)
	c.ChunkedDownloadPerSource = intPtr(2)
	c.ChunkedDownloadShardRace = boolPtr(true)
	c.ChunkedDownloadRangeProbe = boolPtr(false)
	if err := c.Validate(); err != nil {
		t.Fatalf("Validate() 意外报错: %v", err)
	}
	o := c.ResolveOptions("other.example.com", "https://example.com/x", true)
	if !o.ChunkedDownloadEnabled || o.ChunkedDownloadConcurrency != 4 ||
		o.ChunkedDownloadMaxConcurrency != 16 || o.ChunkedDownloadMinSize != 128<<20 ||
		!o.ChunkedDownloadAdaptive || o.ChunkedDownloadSources != "multi" ||
		o.ChunkedDownloadMaxSources != 4 ||
		o.ChunkedDownloadShardSize != 8<<20 || o.ChunkedDownloadFirstShardSize != 3<<20 ||
		o.ChunkedDownloadPerSource != 2 || !o.ChunkedDownloadShardRace || o.ChunkedDownloadRangeProbe {
		t.Fatalf("全局值未按预期进入 Options: %+v", o)
	}

	// 规则覆盖：关闭、并发 2、上限 2、体积门槛 0、自适应关、winner、首片 4MB、单源 1
	c.DomainRules = []DomainRule{{
		Match:                         `chunked-rule\.example\.com`,
		ChunkedDownloadEnabled:        boolPtr(false),
		ChunkedDownloadConcurrency:    intPtr(2),
		ChunkedDownloadMaxConcurrency: intPtr(2),
		ChunkedDownloadMinSize:        bytesPtr(0),
		ChunkedDownloadAdaptive:       boolPtr(false),
		ChunkedDownloadSources:        strPtr("winner"),
		ChunkedDownloadMaxSources:     intPtr(2),
		ChunkedDownloadShardSize:      bytesPtr(16 << 20),
		ChunkedDownloadFirstShardSize: bytesPtr(4 << 20),
		ChunkedDownloadPerSource:      intPtr(1),
		ChunkedDownloadShardRace:      boolPtr(false),
		ChunkedDownloadRangeProbe:     boolPtr(true),
	}}
	if err := c.Validate(); err != nil {
		t.Fatalf("Validate() 意外报错: %v", err)
	}
	o = c.ResolveOptions("chunked-rule.example.com", "https://example.com/x", true)
	if o.ChunkedDownloadEnabled || o.ChunkedDownloadConcurrency != 2 ||
		o.ChunkedDownloadMaxConcurrency != 2 || o.ChunkedDownloadMinSize != 0 || o.ChunkedDownloadAdaptive ||
		o.ChunkedDownloadSources != "winner" || o.ChunkedDownloadMaxSources != 2 ||
		o.ChunkedDownloadShardSize != 16<<20 ||
		o.ChunkedDownloadFirstShardSize != 4<<20 || o.ChunkedDownloadPerSource != 1 ||
		o.ChunkedDownloadShardRace || !o.ChunkedDownloadRangeProbe {
		t.Fatalf("规则覆盖未生效: %+v", o)
	}

	// 跨层级钳制：规则初始路数 40 + 全局上限 4 → 收敛为 4/4（不留下越界状态）
	c2 := Default()
	c2.ChunkedDownloadMaxConcurrency = intPtr(4)
	c2.DomainRules = []DomainRule{{
		Match:                      `clamp\.example\.com`,
		ChunkedDownloadConcurrency: intPtr(40),
	}}
	if err := c2.Validate(); err != nil {
		t.Fatalf("Validate() 意外报错: %v", err)
	}
	o = c2.ResolveOptions("clamp.example.com", "https://example.com/x", true)
	if o.ChunkedDownloadConcurrency != 4 || o.ChunkedDownloadMaxConcurrency != 4 {
		t.Fatalf("跨层级组合应被钳制到 4/4，实际 %d/%d",
			o.ChunkedDownloadConcurrency, o.ChunkedDownloadMaxConcurrency)
	}
}

// TestChunkedDownloadYAMLTags 验证全部配置键的 YAML 标签解析（文档与实现不漂移）。
func TestChunkedDownloadYAMLTags(t *testing.T) {
	data := `
chunked-download-enabled: true
chunked-download-concurrency: 2
chunked-download-max-concurrency: 6
chunked-download-min-size: 128MB
chunked-download-adaptive: false
chunked-download-sources: multi
chunked-download-max-sources: 5
chunked-download-shard-size: 8MB
chunked-download-first-shard-size: 3MB
chunked-download-per-source: 2
chunked-download-shard-race: true
chunked-download-range-probe: false
domain-rules:
  - name: chunked-rule
    match: 'chunked\.example\.com'
    chunked-download-enabled: true
    chunked-download-concurrency: 8
    chunked-download-max-concurrency: 8
    chunked-download-min-size: 0
    chunked-download-adaptive: true
    chunked-download-sources: winner
    chunked-download-max-sources: 2
    chunked-download-shard-size: 16MB
    chunked-download-first-shard-size: 4MB
    chunked-download-per-source: 1
    chunked-download-shard-race: false
    chunked-download-range-probe: true
`
	var c Config
	if err := yaml.Unmarshal([]byte(data), &c); err != nil {
		t.Fatalf("YAML 解析失败: %v", err)
	}
	if err := c.Validate(); err != nil {
		t.Fatalf("Validate() 意外报错: %v", err)
	}
	if !c.GlobalChunkedDownloadEnabled() || c.GlobalChunkedDownloadConcurrency() != 2 ||
		c.GlobalChunkedDownloadMaxConcurrency() != 6 || c.GlobalChunkedDownloadMinSize() != 128<<20 ||
		c.GlobalChunkedDownloadAdaptive() || c.GlobalChunkedDownloadSources() != "multi" ||
		c.GlobalChunkedDownloadMaxSources() != 5 ||
		c.GlobalChunkedDownloadShardSize() != 8<<20 || c.GlobalChunkedDownloadFirstShardSize() != 3<<20 ||
		c.GlobalChunkedDownloadPerSource() != 2 || !c.GlobalChunkedDownloadShardRace() ||
		c.GlobalChunkedDownloadRangeProbe() {
		t.Fatalf("全局键解析结果不符: enabled=%v lanes=%d max=%d min=%d adaptive=%v sources=%s shard=%d first=%d per=%d race=%v probe=%v",
			c.GlobalChunkedDownloadEnabled(), c.GlobalChunkedDownloadConcurrency(),
			c.GlobalChunkedDownloadMaxConcurrency(), c.GlobalChunkedDownloadMinSize(),
			c.GlobalChunkedDownloadAdaptive(), c.GlobalChunkedDownloadSources(),
			c.GlobalChunkedDownloadShardSize(), c.GlobalChunkedDownloadFirstShardSize(),
			c.GlobalChunkedDownloadPerSource(), c.GlobalChunkedDownloadShardRace(),
			c.GlobalChunkedDownloadRangeProbe())
	}
	if len(c.DomainRules) != 1 {
		t.Fatalf("domain-rules 解析条数 = %d, want 1", len(c.DomainRules))
	}
	r := c.DomainRules[0]
	if r.ChunkedDownloadEnabled == nil || !*r.ChunkedDownloadEnabled ||
		r.ChunkedDownloadConcurrency == nil || *r.ChunkedDownloadConcurrency != 8 ||
		r.ChunkedDownloadMaxConcurrency == nil || *r.ChunkedDownloadMaxConcurrency != 8 ||
		r.ChunkedDownloadMinSize == nil || *r.ChunkedDownloadMinSize != 0 ||
		r.ChunkedDownloadAdaptive == nil || !*r.ChunkedDownloadAdaptive ||
		r.ChunkedDownloadSources == nil || *r.ChunkedDownloadSources != "winner" ||
		r.ChunkedDownloadMaxSources == nil || *r.ChunkedDownloadMaxSources != 2 ||
		r.ChunkedDownloadShardSize == nil || *r.ChunkedDownloadShardSize != 16<<20 ||
		r.ChunkedDownloadFirstShardSize == nil || *r.ChunkedDownloadFirstShardSize != 4<<20 ||
		r.ChunkedDownloadPerSource == nil || *r.ChunkedDownloadPerSource != 1 ||
		r.ChunkedDownloadShardRace == nil || *r.ChunkedDownloadShardRace ||
		r.ChunkedDownloadRangeProbe == nil || !*r.ChunkedDownloadRangeProbe {
		t.Fatalf("规则级键解析结果不符: %+v", r)
	}
}

// TestChunkedDownloadExampleDocumented 验证 config.example.yaml 里承诺的配置键确实存在
// （注释掉的配置不参与解析，但文档承诺的键名必须真实存在于示例文件中，防止文档失真）。
func TestChunkedDownloadExampleDocumented(t *testing.T) {
	path := filepath.Join("..", "config.example.yaml")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("读取 config.example.yaml 失败: %v", err)
	}
	text := string(raw)
	for _, key := range []string{
		"chunked-download-enabled",
		"chunked-download-concurrency",
		"chunked-download-max-concurrency",
		"chunked-download-min-size",
		"chunked-download-adaptive",
		"chunked-download-sources",
		"chunked-download-max-sources",
		"chunked-download-shard-size",
		"chunked-download-first-shard-size",
		"chunked-download-per-source",
		"chunked-download-fast-per-source",
		"chunked-download-slow-tier-enabled",
		"chunked-download-slow-tier-max-lanes",
		"chunked-download-max-inflight",
		"chunked-download-shard-race",
		"chunked-download-range-probe",
	} {
		if !strings.Contains(text, key+":") {
			t.Errorf("config.example.yaml 缺少配置键说明 %q", key)
		}
	}
}
