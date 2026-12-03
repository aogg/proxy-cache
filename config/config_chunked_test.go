package config

// config_chunked_test.go —— 真分片下载配置（chunked-download-*）的缺省值、校验与覆盖解析：
//   - 缺省值：开启（可显式 false 关闭）/ 4 路 / 上限 8 / 64MB / 自适应开；
//   - 校验：并发路数必须落在 [2,8]（越界启动报错而非静默钳制）、上限不得小于初始路数、
//     体积门槛不得为负；规则级同款校验；
//   - 解析：全局值进入 Options；规则级覆盖全局；「规则初始路数 8 + 全局上限 4」这类
//     跨层级组合被钳制到 [2, 上限]（不留下越界状态）。

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// TestChunkedDownloadDefaults 验证五项配置的缺省生效值（未配置时的语义）。
func TestChunkedDownloadDefaults(t *testing.T) {
	c := Default()
	if !c.GlobalChunkedDownloadEnabled() {
		t.Error("chunked-download-enabled 缺省应为 true（默认开启）")
	}
	// 显式 false 必须能关闭（默认开启不改变「可一键关闭」的语义）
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
	// 缺省值本身要落在合理量级（防止常量被误改而文档失真）
	if DefaultChunkedDownloadConcurrency < 2 || DefaultChunkedDownloadConcurrency > 8 {
		t.Errorf("缺省并发 %d 越界 [2,8]", DefaultChunkedDownloadConcurrency)
	}
	if DefaultChunkedDownloadMinSize != 64<<20 {
		t.Errorf("缺省体积门槛 = %d, want 64MB", DefaultChunkedDownloadMinSize)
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
		{name: "并发高于 8 报错", mutate: func(c *Config) { c.ChunkedDownloadConcurrency = intPtr(9) },
			wantErr: "chunked-download-concurrency"},
		{name: "上限高于 8 报错", mutate: func(c *Config) { c.ChunkedDownloadMaxConcurrency = intPtr(16) },
			wantErr: "chunked-download-max-concurrency"},
		{name: "上限小于初始路数报错", mutate: func(c *Config) {
			c.ChunkedDownloadConcurrency = intPtr(8)
			c.ChunkedDownloadMaxConcurrency = intPtr(4)
		}, wantErr: "不得大于"},
		{name: "体积门槛为负报错", mutate: func(c *Config) { c.ChunkedDownloadMinSize = bytesPtr(-1) },
			wantErr: "chunked-download-min-size"},
		{name: "合法区间通过", mutate: func(c *Config) {
			c.ChunkedDownloadEnabled = boolPtr(true)
			c.ChunkedDownloadConcurrency = intPtr(2)
			c.ChunkedDownloadMaxConcurrency = intPtr(8)
			c.ChunkedDownloadMinSize = bytesPtr(0)
			c.ChunkedDownloadAdaptive = boolPtr(false)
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

	// 规则级同款校验：越界并发要让错误的文案能定位到规则
	c := Default()
	c.DomainRules = []DomainRule{{
		Match:                      `example\.com`,
		ChunkedDownloadConcurrency: intPtr(9),
	}}
	if err := c.Validate(); err == nil || !strings.Contains(err.Error(), "domain-rules[0]") {
		t.Fatalf("规则级越界并联数应报错并定位到规则，实际: %v", err)
	}
}

// TestResolveChunkedDownloadOptions 验证全局 → 规则的覆盖解析与跨层级钳制：
// 规则没配沿用全局；规则配了覆盖；规则初始路数大于全局上限时被钳制到上限。
func TestResolveChunkedDownloadOptions(t *testing.T) {
	c := Default()
	c.ChunkedDownloadEnabled = boolPtr(true)
	c.ChunkedDownloadConcurrency = intPtr(4)
	c.ChunkedDownloadMaxConcurrency = intPtr(8)
	c.ChunkedDownloadMinSize = bytesPtr(128 << 20)
	c.ChunkedDownloadAdaptive = boolPtr(true)
	if err := c.Validate(); err != nil {
		t.Fatalf("Validate() 意外报错: %v", err)
	}
	o := c.ResolveOptions("other.example.com", "https://example.com/x", true)
	if !o.ChunkedDownloadEnabled || o.ChunkedDownloadConcurrency != 4 ||
		o.ChunkedDownloadMaxConcurrency != 8 || o.ChunkedDownloadMinSize != 128<<20 || !o.ChunkedDownloadAdaptive {
		t.Fatalf("全局值未按预期进入 Options: %+v", o)
	}

	// 规则覆盖：启用关闭、并发 2、上限 2、体积门槛 0、自适应关
	c.DomainRules = []DomainRule{{
		Match:                         `chunked-rule\.example\.com`,
		ChunkedDownloadEnabled:        boolPtr(false),
		ChunkedDownloadConcurrency:    intPtr(2),
		ChunkedDownloadMaxConcurrency: intPtr(2),
		ChunkedDownloadMinSize:        bytesPtr(0),
		ChunkedDownloadAdaptive:       boolPtr(false),
	}}
	if err := c.Validate(); err != nil {
		t.Fatalf("Validate() 意外报错: %v", err)
	}
	o = c.ResolveOptions("chunked-rule.example.com", "https://example.com/x", true)
	if o.ChunkedDownloadEnabled || o.ChunkedDownloadConcurrency != 2 ||
		o.ChunkedDownloadMaxConcurrency != 2 || o.ChunkedDownloadMinSize != 0 || o.ChunkedDownloadAdaptive {
		t.Fatalf("规则覆盖未生效: %+v", o)
	}

	// 跨层级钳制：规则初始路数 8 + 全局上限 4 → 收敛为 4/4（不留下越界状态）
	c2 := Default()
	c2.ChunkedDownloadMaxConcurrency = intPtr(4)
	c2.DomainRules = []DomainRule{{
		Match:                      `clamp\.example\.com`,
		ChunkedDownloadConcurrency: intPtr(8),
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

// TestChunkedDownloadYAMLTags 验证五个配置键的 YAML 标签解析（文档与实现不漂移）：
// 全局键与规则级同名键都要能被解析到对应字段（含 true/false 与字节单位）。
func TestChunkedDownloadYAMLTags(t *testing.T) {
	data := `
chunked-download-enabled: true
chunked-download-concurrency: 2
chunked-download-max-concurrency: 6
chunked-download-min-size: 128MB
chunked-download-adaptive: false
domain-rules:
  - name: chunked-rule
    match: 'chunked\.example\.com'
    chunked-download-enabled: true
    chunked-download-concurrency: 8
    chunked-download-max-concurrency: 8
    chunked-download-min-size: 0
    chunked-download-adaptive: true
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
		c.GlobalChunkedDownloadAdaptive() {
		t.Fatalf("全局五键解析结果不符: enabled=%v lanes=%d max=%d min=%d adaptive=%v",
			c.GlobalChunkedDownloadEnabled(), c.GlobalChunkedDownloadConcurrency(),
			c.GlobalChunkedDownloadMaxConcurrency(), c.GlobalChunkedDownloadMinSize(),
			c.GlobalChunkedDownloadAdaptive())
	}
	if len(c.DomainRules) != 1 {
		t.Fatalf("domain-rules 解析条数 = %d, want 1", len(c.DomainRules))
	}
	r := c.DomainRules[0]
	if r.ChunkedDownloadEnabled == nil || !*r.ChunkedDownloadEnabled ||
		r.ChunkedDownloadConcurrency == nil || *r.ChunkedDownloadConcurrency != 8 ||
		r.ChunkedDownloadMaxConcurrency == nil || *r.ChunkedDownloadMaxConcurrency != 8 ||
		r.ChunkedDownloadMinSize == nil || *r.ChunkedDownloadMinSize != 0 ||
		r.ChunkedDownloadAdaptive == nil || !*r.ChunkedDownloadAdaptive {
		t.Fatalf("规则级五键解析结果不符: %+v", r)
	}
}

// TestChunkedDownloadExampleDocumented 验证 config.example.yaml 里注释掉的五个键确实存在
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
	} {
		if !strings.Contains(text, key+":") {
			t.Errorf("config.example.yaml 缺少配置键说明 %q", key)
		}
	}
}
