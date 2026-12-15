package config

// config_work_stealing_test.go —— work-stealing 新调度模式配置的缺省值、校验与规则覆盖：
//   - 默认总开关关闭（保持既有行为），子项有安全默认值（512KB 块 / 2 线程 / 1MB 校验块 /
//     尾部竞速 2 块）；
//   - 取值范围校验（块大小与校验块大小 [64KB,100MB]、校验线程 [1,4]、尾部竞速块 [1,8]）；
//   - 全局值进入 Options、规则级覆盖全局；
//   - config.example.yaml 承诺的新键名真实存在（防文档失真）。

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

func TestChunkedWorkStealingDefaults(t *testing.T) {
	c := Default()
	if c.GlobalChunkedDownloadWorkStealing() {
		t.Fatal("chunked-download-work-stealing 缺省应为 false（默认关闭，保持既有行为）")
	}
	if got := c.GlobalChunkedDownloadBlockSize(); got != 512<<10 {
		t.Errorf("chunked-download-block-size 缺省 = %d, want 512KB", got)
	}
	if !c.GlobalChunkedDownloadVerifyEnabled() {
		t.Error("chunked-download-verify-enabled 缺省应为 true（仅在 work-stealing 开启时生效）")
	}
	if got := c.GlobalChunkedDownloadVerifyThreads(); got != 2 {
		t.Errorf("chunked-download-verify-threads 缺省 = %d, want 2", got)
	}
	if got := c.GlobalChunkedDownloadVerifyBlockSize(); got != 1<<20 {
		t.Errorf("chunked-download-verify-block-size 缺省 = %d, want 1MB", got)
	}
	if !c.GlobalChunkedDownloadTailRaceEnabled() {
		t.Error("chunked-download-tail-race-enabled 缺省应为 true（仅在 work-stealing 开启时生效）")
	}
	if got := c.GlobalChunkedDownloadTailRaceBlocks(); got != 2 {
		t.Errorf("chunked-download-tail-race-blocks 缺省 = %d, want 2", got)
	}
	// 显式总开关打开 + 合法性校验通过
	on := Default()
	on.ChunkedDownloadWorkStealing = boolPtr(true)
	on.ChunkedDownloadBlockSize = bytesPtr(8 << 20)
	on.ChunkedDownloadVerifyThreads = intPtr(4)
	on.ChunkedDownloadVerifyBlockSize = bytesPtr(2 << 20)
	on.ChunkedDownloadTailRaceBlocks = intPtr(4)
	if err := on.Validate(); err != nil {
		t.Fatalf("合法 work-stealing 配置不应报错: %v", err)
	}
	if !on.GlobalChunkedDownloadWorkStealing() ||
		on.GlobalChunkedDownloadBlockSize() != 8<<20 ||
		on.GlobalChunkedDownloadVerifyThreads() != 4 ||
		on.GlobalChunkedDownloadVerifyBlockSize() != 2<<20 ||
		on.GlobalChunkedDownloadTailRaceBlocks() != 4 {
		t.Fatal("合法值未按预期生效")
	}
	// 0 一律回落默认
	zero := Default()
	zero.ChunkedDownloadBlockSize = bytesPtr(0)
	zero.ChunkedDownloadVerifyBlockSize = bytesPtr(0)
	zero.ChunkedDownloadVerifyThreads = intPtr(0)
	zero.ChunkedDownloadTailRaceBlocks = intPtr(0)
	if err := zero.Validate(); err != nil {
		t.Fatalf("显式 0 应合法（沿用默认）: %v", err)
	}
	if zero.GlobalChunkedDownloadBlockSize() != 512<<10 ||
		zero.GlobalChunkedDownloadVerifyBlockSize() != 1<<20 ||
		zero.GlobalChunkedDownloadVerifyThreads() != 2 ||
		zero.GlobalChunkedDownloadTailRaceBlocks() != 2 {
		t.Fatal("显式 0 应回落默认值")
	}
}

func TestChunkedWorkStealingValidate(t *testing.T) {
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
		{name: "块大小过小报错", mutate: func(c *Config) { c.ChunkedDownloadBlockSize = bytesPtr(32 << 10) },
			wantErr: "chunked-download-block-size"},
		{name: "块大小过大报错", mutate: func(c *Config) { c.ChunkedDownloadBlockSize = bytesPtr(101 << 20) },
			wantErr: "chunked-download-block-size"},
		{name: "块大小为负报错", mutate: func(c *Config) { c.ChunkedDownloadBlockSize = bytesPtr(-1) },
			wantErr: "chunked-download-block-size"},
		{name: "校验块大小过小报错", mutate: func(c *Config) { c.ChunkedDownloadVerifyBlockSize = bytesPtr(1 << 10) },
			wantErr: "chunked-download-verify-block-size"},
		{name: "校验块大小过大报错", mutate: func(c *Config) { c.ChunkedDownloadVerifyBlockSize = bytesPtr(101 << 20) },
			wantErr: "chunked-download-verify-block-size"},
		{name: "校验线程为 0 合法", mutate: func(c *Config) { c.ChunkedDownloadVerifyThreads = intPtr(0) }},
		{name: "校验线程为负报错", mutate: func(c *Config) { c.ChunkedDownloadVerifyThreads = intPtr(-1) },
			wantErr: "chunked-download-verify-threads"},
		{name: "校验线程超上限报错", mutate: func(c *Config) { c.ChunkedDownloadVerifyThreads = intPtr(5) },
			wantErr: "chunked-download-verify-threads"},
		{name: "尾部竞速块为 0 合法", mutate: func(c *Config) { c.ChunkedDownloadTailRaceBlocks = intPtr(0) }},
		{name: "尾部竞速块过小报错", mutate: func(c *Config) { c.ChunkedDownloadTailRaceBlocks = intPtr(-1) },
			wantErr: "chunked-download-tail-race-blocks"},
		{name: "尾部竞速块过大报错", mutate: func(c *Config) { c.ChunkedDownloadTailRaceBlocks = intPtr(9) },
			wantErr: "chunked-download-tail-race-blocks"},
		{name: "边界合法", mutate: func(c *Config) {
			c.ChunkedDownloadWorkStealing = boolPtr(true)
			c.ChunkedDownloadBlockSize = bytesPtr(64 << 10)
			c.ChunkedDownloadVerifyBlockSize = bytesPtr(100 << 20)
			c.ChunkedDownloadVerifyThreads = intPtr(1)
			c.ChunkedDownloadTailRaceBlocks = intPtr(8)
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
	// 规则级同款校验并定位到规则
	c := Default()
	c.DomainRules = []DomainRule{{
		Match:                          `ws-rule\.example\.com`,
		ChunkedDownloadVerifyThreads:   intPtr(9),
		ChunkedDownloadTailRaceBlocks:  intPtr(9),
		ChunkedDownloadBlockSize:       bytesPtr(1 << 10),
		ChunkedDownloadVerifyBlockSize: bytesPtr(1 << 10),
	}}
	if err := c.Validate(); err == nil || !strings.Contains(err.Error(), "domain-rules[0]") {
		t.Fatalf("规则级非法 work-stealing 配置应报错并定位到规则，实际: %v", err)
	}
}

func TestChunkedWorkStealingResolveAndYAML(t *testing.T) {
	data := `
chunked-download-work-stealing: true
chunked-download-block-size: 8MB
chunked-download-verify-enabled: false
chunked-download-verify-threads: 3
chunked-download-verify-block-size: 2MB
chunked-download-tail-race-enabled: false
chunked-download-tail-race-blocks: 4
domain-rules:
  - name: ws-rule
    match: 'ws-rule\.example\.com'
    chunked-download-work-stealing: false
    chunked-download-block-size: 4MB
    chunked-download-verify-enabled: true
    chunked-download-verify-threads: 1
    chunked-download-verify-block-size: 512KB
    chunked-download-tail-race-enabled: true
    chunked-download-tail-race-blocks: 6
`
	var c Config
	if err := yaml.Unmarshal([]byte(data), &c); err != nil {
		t.Fatalf("YAML 解析失败: %v", err)
	}
	if err := c.Validate(); err != nil {
		t.Fatalf("Validate() 意外报错: %v", err)
	}
	if !c.GlobalChunkedDownloadWorkStealing() || c.GlobalChunkedDownloadBlockSize() != 8<<20 ||
		c.GlobalChunkedDownloadVerifyEnabled() || c.GlobalChunkedDownloadVerifyThreads() != 3 ||
		c.GlobalChunkedDownloadVerifyBlockSize() != 2<<20 ||
		c.GlobalChunkedDownloadTailRaceEnabled() || c.GlobalChunkedDownloadTailRaceBlocks() != 4 {
		t.Fatal("全局 work-stealing 键解析结果不符")
	}
	// 未命中规则的请求拿到全局值
	o := c.ResolveOptions("other.example.com", "https://example.com/x", true)
	if !o.ChunkedDownloadWorkStealing || o.ChunkedDownloadBlockSize != 8<<20 ||
		o.ChunkedDownloadVerifyEnabled || o.ChunkedDownloadVerifyThreads != 3 ||
		o.ChunkedDownloadVerifyBlockSize != 2<<20 ||
		o.ChunkedDownloadTailRaceEnabled || o.ChunkedDownloadTailRaceBlocks != 4 {
		t.Fatalf("全局值进入 Options 不符: %+v", o)
	}
	// 规则级覆盖全局
	o = c.ResolveOptions("ws-rule.example.com", "https://example.com/x", true)
	if o.ChunkedDownloadWorkStealing || o.ChunkedDownloadBlockSize != 4<<20 ||
		!o.ChunkedDownloadVerifyEnabled || o.ChunkedDownloadVerifyThreads != 1 ||
		o.ChunkedDownloadVerifyBlockSize != 512<<10 ||
		!o.ChunkedDownloadTailRaceEnabled || o.ChunkedDownloadTailRaceBlocks != 6 {
		t.Fatalf("规则级 work-stealing 覆盖未生效: %+v", o)
	}
}

func TestChunkedWorkStealingExampleDocumented(t *testing.T) {
	path := filepath.Join("..", "config.example.yaml")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("读取 config.example.yaml 失败: %v", err)
	}
	text := string(raw)
	for _, key := range []string{
		"chunked-download-work-stealing",
		"chunked-download-block-size",
		"chunked-download-verify-enabled",
		"chunked-download-verify-threads",
		"chunked-download-verify-block-size",
		"chunked-download-tail-race-enabled",
		"chunked-download-tail-race-blocks",
	} {
		if !strings.Contains(text, key+":") {
			t.Errorf("config.example.yaml 缺少配置键说明 %q", key)
		}
	}
}

// TestChunkedWorkStealingRuleZeroFallsBackDefault 规则级显式 0 必须回落默认 2（区分 nil/0），
// 不能继承全局值；nil（未配置）才继承全局。
func TestChunkedWorkStealingRuleZeroFallsBackDefault(t *testing.T) {
	data := `
chunked-download-verify-threads: 3
chunked-download-tail-race-blocks: 4
domain-rules:
  - name: rule-zero
    match: 'zero\.example\.com'
    chunked-download-verify-threads: 0
    chunked-download-tail-race-blocks: 0
  - name: rule-inherit
    match: 'inherit\.example\.com'
`
	var c Config
	if err := yaml.Unmarshal([]byte(data), &c); err != nil {
		t.Fatalf("YAML 解析失败: %v", err)
	}
	if err := c.Validate(); err != nil {
		t.Fatalf("Validate() 意外报错: %v", err)
	}
	// 未命中规则 -> 全局值 3 / 4
	o := c.ResolveOptions("other.example.com", "https://example.com/x", true)
	if o.ChunkedDownloadVerifyThreads != 3 || o.ChunkedDownloadTailRaceBlocks != 4 {
		t.Fatalf("未命中规则应取全局值 3/4，实际 %d/%d",
			o.ChunkedDownloadVerifyThreads, o.ChunkedDownloadTailRaceBlocks)
	}
	// 规则显式 0 -> 默认 2 / 2（不继承全局 3/4）
	o = c.ResolveOptions("zero.example.com", "https://example.com/x", true)
	if o.ChunkedDownloadVerifyThreads != DefaultChunkedDownloadVerifyThreads ||
		o.ChunkedDownloadTailRaceBlocks != DefaultChunkedDownloadTailRaceBlocks {
		t.Fatalf("规则级显式 0 应回落默认 2/2（不继承全局），实际 %d/%d",
			o.ChunkedDownloadVerifyThreads, o.ChunkedDownloadTailRaceBlocks)
	}
	// 规则未配置（nil）-> 继承全局 3/4
	o = c.ResolveOptions("inherit.example.com", "https://example.com/x", true)
	if o.ChunkedDownloadVerifyThreads != 3 || o.ChunkedDownloadTailRaceBlocks != 4 {
		t.Fatalf("规则级 nil 应继承全局 3/4，实际 %d/%d",
			o.ChunkedDownloadVerifyThreads, o.ChunkedDownloadTailRaceBlocks)
	}
}
