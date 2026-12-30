package config

// log_panel_env_test.go —— PROXY_CACHE_LOG_PANEL_INTERVAL 环境变量覆盖层
// （1.6.0，下载面板输出间隔；仅 LOG_TYPE=line|json 生效）：
//   - 未配置 = 默认 10s（DefaultLogPanelInterval，行为变更：原 30s）；
//   - 合法值生效（1m / 90（纯数字按秒）/ 1h30m 等，ParseDuration 同族格式）；
//   - 优先级 **env > yaml**（yaml 显式配置也压不过 env）；
//   - 非法值启动快速失败（ApplyEnvOverrides / Load 直接报错，绝不静默忽略）；
//   - 显式 0 或负数 = 关闭面板（负数归一化为 0，与 yaml「≤0 关闭」同口径）；
//   - 与 PROXY_CACHE_PROGRESS_SUMMARY_INTERVAL 各管各的节拍，互不影响。

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestLogPanelIntervalDefaultIsTenSeconds 默认值断言：DefaultLogPanelInterval 必须为
// 10s（1.6.0 行为变更：面板默认从 30s 收紧到 10s，收尾块最坏延迟随之缩短），未配置时
// 指针为 nil（与「显式 0 = 关闭」可区分）。
func TestLogPanelIntervalDefaultIsTenSeconds(t *testing.T) {
	if DefaultLogPanelInterval != 10*time.Second {
		t.Fatalf("默认面板间隔应为 10s, got %s", DefaultLogPanelInterval)
	}
	cfg := Default()
	if got := cfg.LogPanelInterval(); got != 10*time.Second {
		t.Fatalf("未配置时生效值应为 10s, got %s", got)
	}
	if cfg.Log.PanelInterval != nil {
		t.Fatalf("未配置时指针应为 nil（区分显式 0 = 关闭）, got %v", *cfg.Log.PanelInterval)
	}
}

// TestLogPanelIntervalEnvApplies env 合法值生效（Load 全链路：Load 内
// ApplyEnvOverrides 先于 Validate，生效值经 LogPanelInterval() 读取）：
//   - env=45s → 45s；
//   - env=90（纯数字按秒）→ 90s；
//   - env=2m30s（组合写法）→ 150s。
func TestLogPanelIntervalEnvApplies(t *testing.T) {
	tests := []struct {
		name string
		env  string
		want time.Duration
	}{
		{name: "45s", env: "45s", want: 45 * time.Second},
		{name: "纯数字按秒", env: "90", want: 90 * time.Second},
		{name: "组合写法", env: "2m30s", want: 150 * time.Second},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv(EnvLogPanelInterval, tt.env)
			path := filepath.Join(t.TempDir(), "config.yaml")
			if err := os.WriteFile(path, []byte("listen: 127.0.0.1:0\nlog:\n  type: line\n"), 0o644); err != nil {
				t.Fatalf("写临时配置失败: %v", err)
			}
			cfg, err := Load(path)
			if err != nil {
				t.Fatalf("Load() 意外报错: %v", err)
			}
			if got := cfg.LogPanelInterval(); got != tt.want {
				t.Fatalf("env %s=%q 应生效为 %s, got %s", EnvLogPanelInterval, tt.env, tt.want, got)
			}
			if cfg.Log.PanelInterval == nil {
				t.Fatal("env 生效后应写入显式指针（env > 默认）")
			}
			if !cfg.LogPanelEnabled() {
				t.Fatal("line 模式 + 正间隔下面板应启用")
			}
		})
	}
}

// TestLogPanelIntervalEnvOverYaml 优先级 env > yaml：yaml 显式 45s、env=20s → 20s；
// yaml 显式 0（关闭）、env=15s → 15s（env 同样压过 yaml 的关闭写法；想用 env 关闭就配 0）。
func TestLogPanelIntervalEnvOverYaml(t *testing.T) {
	t.Setenv(EnvLogPanelInterval, "20s")
	path := filepath.Join(t.TempDir(), "config.yaml")
	body := "listen: 127.0.0.1:0\nlog:\n  type: line\n  panel-interval: 45s\n"
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatalf("写临时配置失败: %v", err)
	}
	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load() 意外报错: %v", err)
	}
	if got := cfg.LogPanelInterval(); got != 20*time.Second {
		t.Fatalf("env 应压过 yaml 显式 45s, got %s", got)
	}

	// yaml 显式 0（关闭）+ env=15s → 15s
	t.Setenv(EnvLogPanelInterval, "15s")
	path2 := filepath.Join(t.TempDir(), "config.yaml")
	body2 := "listen: 127.0.0.1:0\nlog:\n  type: line\n  panel-interval: 0\n"
	if err := os.WriteFile(path2, []byte(body2), 0o644); err != nil {
		t.Fatalf("写临时配置失败: %v", err)
	}
	cfg2, err := Load(path2)
	if err != nil {
		t.Fatalf("Load() 意外报错: %v", err)
	}
	if got := cfg2.LogPanelInterval(); got != 15*time.Second {
		t.Fatalf("env 应压过 yaml 显式 0（关闭写法）, got %s", got)
	}
}

// TestLogPanelIntervalEnvInvalidFailsFast 非法值启动快速失败：Load / ApplyEnvOverrides
// 直接报错（错误信息带 env 名，绝不静默忽略），未被设置时不受影响。
func TestLogPanelIntervalEnvInvalidFailsFast(t *testing.T) {
	for _, bad := range []string{"abc", "5x", "1m2x"} {
		t.Run(bad, func(t *testing.T) {
			t.Setenv(EnvLogPanelInterval, bad)
			path := filepath.Join(t.TempDir(), "config.yaml")
			if err := os.WriteFile(path, []byte("listen: 127.0.0.1:0\n"), 0o644); err != nil {
				t.Fatalf("写临时配置失败: %v", err)
			}
			if _, err := Load(path); err == nil {
				t.Fatalf("env %s=%q 非法应启动报错，得到 nil", EnvLogPanelInterval, bad)
			} else if !strings.Contains(err.Error(), EnvLogPanelInterval) {
				t.Fatalf("错误信息应带 env 名 %s, got %v", EnvLogPanelInterval, err)
			}
			c := Default()
			if err := c.ApplyEnvOverrides(); err == nil {
				t.Fatalf("ApplyEnvOverrides 对非法值 %q 应报错，得到 nil", bad)
			}
		})
	}
	// 未设置：零改动（指针保持 nil，走 yaml/默认）
	c := Default()
	if err := c.ApplyEnvOverrides(); err != nil {
		t.Fatalf("未设置 env 时 ApplyEnvOverrides 不应报错: %v", err)
	}
	if c.Log.PanelInterval != nil {
		t.Fatalf("未设置 env 时不应写指针, got %v", *c.Log.PanelInterval)
	}
}

// TestLogPanelIntervalEnvZeroOrNegativeDisables 0 或负数 = 关闭面板：
//   - env=0 → 显式 0（关闭；指针保留，与未配置可区分；负数被 Validate 归一化为 0）；
//   - env=-5s → 归一化为 0（与 yaml「负数归一化为 0」同口径，Validate 不报错）。
func TestLogPanelIntervalEnvZeroOrNegativeDisables(t *testing.T) {
	t.Setenv(EnvLogPanelInterval, "0")
	c := Default()
	c.Log.Type = LogTypeLine
	if err := c.ApplyEnvOverrides(); err != nil {
		t.Fatalf("ApplyEnvOverrides() 意外报错: %v", err)
	}
	if err := c.Validate(); err != nil {
		t.Fatalf("Validate() 意外报错: %v", err)
	}
	if got := c.LogPanelInterval(); got != 0 {
		t.Fatalf("env=0 应关闭面板（生效值 0）, got %s", got)
	}
	if c.Log.PanelInterval == nil || c.Log.PanelInterval.D() != 0 {
		t.Fatal("env=0 应保留显式 0 指针（区分未配置的默认 10s）")
	}
	if c.LogPanelEnabled() {
		t.Fatal("panel-interval=0 时面板应关闭（LogPanelEnabled=false）")
	}

	t.Setenv(EnvLogPanelInterval, "-5s")
	c2 := Default()
	c2.Log.Type = LogTypeJSON
	if err := c2.ApplyEnvOverrides(); err != nil {
		t.Fatalf("ApplyEnvOverrides() 意外报错: %v", err)
	}
	if err := c2.Validate(); err != nil {
		t.Fatalf("负数 env 不应报错（归一化为 0），意外报错: %v", err)
	}
	if got := c2.LogPanelInterval(); got != 0 {
		t.Fatalf("env=-5s 应归一化为 0（关闭面板）, got %s", got)
	}
	if c2.LogPanelEnabled() {
		t.Fatal("负数 env 归一化后面板应关闭")
	}
}

// TestLogPanelIntervalEnvIndependentOfSummaryEnv 两个 env 各管各的节拍，互不影响：
//   - 同时设置：面板间隔只吃 LOG_PANEL_INTERVAL，汇总间隔只吃 PROGRESS_SUMMARY_INTERVAL；
//   - 面板间隔置 0（关面板）不影响汇总间隔生效值；汇总间隔置 0（关汇总块）不影响面板启用。
func TestLogPanelIntervalEnvIndependentOfSummaryEnv(t *testing.T) {
	t.Setenv(EnvLogPanelInterval, "15s")
	t.Setenv(EnvProgressSummaryInterval, "45s")
	c := Default()
	c.Log.Type = LogTypeLine
	if err := c.ApplyEnvOverrides(); err != nil {
		t.Fatalf("ApplyEnvOverrides() 意外报错: %v", err)
	}
	if err := c.Validate(); err != nil {
		t.Fatalf("Validate() 意外报错: %v", err)
	}
	if got := c.LogPanelInterval(); got != 15*time.Second {
		t.Fatalf("面板间隔应只吃自己的 env（15s）, got %s", got)
	}
	if got := c.ProgressSummaryInterval(); got != 45*time.Second {
		t.Fatalf("汇总间隔应只吃自己的 env（45s）, got %s", got)
	}

	// 面板关闭（0）不影响汇总生效值；汇总关闭（0）不影响面板启用判定
	c.Log.PanelInterval = durPtr(0)
	c.Log.ProgressSummaryInterval = durPtr(0)
	if err := c.Validate(); err != nil {
		t.Fatalf("Validate() 意外报错: %v", err)
	}
	if c.LogPanelEnabled() {
		t.Fatal("面板间隔 0 时面板应关闭")
	}
	if c.ProgressSummaryInterval() != 0 {
		t.Fatalf("汇总间隔 0 应保持关闭语义, got %s", c.ProgressSummaryInterval())
	}
	if c.LogType() != LogTypeLine {
		t.Fatalf("type 不应被两个间隔影响, got %s", c.LogType())
	}
}
