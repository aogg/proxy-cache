package config

// progress_summary_env_test.go —— PROXY_CACHE_PROGRESS_SUMMARY_INTERVAL 环境变量覆盖层
// （1.6.0，活跃下载周期进度汇总间隔；同时控制 text 模式周期汇总与面板「汇总」块节拍）：
//   - 未配置 = 默认 10s（DefaultProgressSummaryInterval，行为变更：原 3m）；
//   - 合法值生效（1m / 90（纯数字按秒）等，config.ParseDuration 同族格式）；
//   - 优先级 **env > yaml**（yaml 显式配置也压不过 env）；
//   - 非法值启动快速失败（ApplyEnvOverrides / Load 直接报错，绝不静默忽略）；
//   - 显式 0 或负数 = 关闭周期汇总（负数归一化为 0，与 yaml「≤0 关闭」同口径）。

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestProgressSummaryIntervalDefaultIsTenSeconds 默认值断言：DefaultProgressSummaryInterval
// 必须为 10s（1.6.0 行为变更：汇总块改为默认每 10 秒一次，原默认 3m），未配置时指针为
// nil（与「显式 0 = 关闭」可区分）。
func TestProgressSummaryIntervalDefaultIsTenSeconds(t *testing.T) {
	if DefaultProgressSummaryInterval != 10*time.Second {
		t.Fatalf("默认汇总间隔应为 10s, got %s", DefaultProgressSummaryInterval)
	}
	cfg := Default()
	if got := cfg.ProgressSummaryInterval(); got != 10*time.Second {
		t.Fatalf("未配置时生效值应为 10s, got %s", got)
	}
	if cfg.Log.ProgressSummaryInterval != nil {
		t.Fatalf("未配置时指针应为 nil（区分显式 0 = 关闭）, got %v", *cfg.Log.ProgressSummaryInterval)
	}
}

// TestProgressSummaryIntervalEnvApplies env 合法值生效（Load 全链路：Load 内
// ApplyEnvOverrides 先于 Validate，生效值经 ProgressSummaryInterval() 读取）：
//   - env=1m → 1m；
//   - env=90（纯数字按秒）→ 90s；
//   - env=1h30m（组合写法）→ 90m。
func TestProgressSummaryIntervalEnvApplies(t *testing.T) {
	tests := []struct {
		name string
		env  string
		want time.Duration
	}{
		{name: "1m", env: "1m", want: time.Minute},
		{name: "纯数字按秒", env: "90", want: 90 * time.Second},
		{name: "组合写法", env: "1h30m", want: 90 * time.Minute},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv(EnvProgressSummaryInterval, tt.env)
			path := filepath.Join(t.TempDir(), "config.yaml")
			if err := os.WriteFile(path, []byte("listen: 127.0.0.1:0\n"), 0o644); err != nil {
				t.Fatalf("写临时配置失败: %v", err)
			}
			cfg, err := Load(path)
			if err != nil {
				t.Fatalf("Load() 意外报错: %v", err)
			}
			if got := cfg.ProgressSummaryInterval(); got != tt.want {
				t.Fatalf("env %s=%q 应生效为 %s, got %s", EnvProgressSummaryInterval, tt.env, tt.want, got)
			}
			if cfg.Log.ProgressSummaryInterval == nil {
				t.Fatal("env 生效后应写入显式指针（env > 默认）")
			}
		})
	}
}

// TestProgressSummaryIntervalEnvOverYaml 优先级 env > yaml：yaml 显式 45s、env=20s → 20s；
// yaml 显式 0（关闭）、env=15s → 15s（env 同样压过 yaml 的关闭写法；想用 env 关闭就配 0）。
func TestProgressSummaryIntervalEnvOverYaml(t *testing.T) {
	t.Setenv(EnvProgressSummaryInterval, "20s")
	path := filepath.Join(t.TempDir(), "config.yaml")
	body := "listen: 127.0.0.1:0\nlog:\n  progress-summary-interval: 45s\n"
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatalf("写临时配置失败: %v", err)
	}
	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load() 意外报错: %v", err)
	}
	if got := cfg.ProgressSummaryInterval(); got != 20*time.Second {
		t.Fatalf("env 应压过 yaml 显式 45s, got %s", got)
	}

	// yaml 显式 0（关闭）+ env=15s → 15s
	t.Setenv(EnvProgressSummaryInterval, "15s")
	path2 := filepath.Join(t.TempDir(), "config.yaml")
	body2 := "listen: 127.0.0.1:0\nlog:\n  progress-summary-interval: 0\n"
	if err := os.WriteFile(path2, []byte(body2), 0o644); err != nil {
		t.Fatalf("写临时配置失败: %v", err)
	}
	cfg2, err := Load(path2)
	if err != nil {
		t.Fatalf("Load() 意外报错: %v", err)
	}
	if got := cfg2.ProgressSummaryInterval(); got != 15*time.Second {
		t.Fatalf("env 应压过 yaml 显式 0（关闭写法）, got %s", got)
	}
}

// TestProgressSummaryIntervalEnvInvalidFailsFast 非法值启动快速失败：Load / ApplyEnvOverrides
// 直接报错（错误信息带 env 名，绝不静默忽略），未被设置时不受影响。
func TestProgressSummaryIntervalEnvInvalidFailsFast(t *testing.T) {
	for _, bad := range []string{"abc", "5x", "1m2x"} {
		t.Run(bad, func(t *testing.T) {
			t.Setenv(EnvProgressSummaryInterval, bad)
			path := filepath.Join(t.TempDir(), "config.yaml")
			if err := os.WriteFile(path, []byte("listen: 127.0.0.1:0\n"), 0o644); err != nil {
				t.Fatalf("写临时配置失败: %v", err)
			}
			if _, err := Load(path); err == nil {
				t.Fatalf("env %s=%q 非法应启动报错，得到 nil", EnvProgressSummaryInterval, bad)
			} else if !strings.Contains(err.Error(), EnvProgressSummaryInterval) {
				t.Fatalf("错误信息应带 env 名 %s, got %v", EnvProgressSummaryInterval, err)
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
	if c.Log.ProgressSummaryInterval != nil {
		t.Fatalf("未设置 env 时不应写指针, got %v", *c.Log.ProgressSummaryInterval)
	}
}

// TestProgressSummaryIntervalEnvZeroOrNegativeDisables 0 或负数 = 关闭周期汇总：
//   - env=0 → 显式 0（关闭；指针保留，与未配置可区分）；
//   - env=-5s → 归一化为 0（与 yaml「负数归一化为 0」同口径）。
func TestProgressSummaryIntervalEnvZeroOrNegativeDisables(t *testing.T) {
	t.Setenv(EnvProgressSummaryInterval, "0")
	c := Default()
	if err := c.ApplyEnvOverrides(); err != nil {
		t.Fatalf("ApplyEnvOverrides() 意外报错: %v", err)
	}
	if err := c.Validate(); err != nil {
		t.Fatalf("Validate() 意外报错: %v", err)
	}
	if got := c.ProgressSummaryInterval(); got != 0 {
		t.Fatalf("env=0 应关闭（生效值 0）, got %s", got)
	}
	if c.Log.ProgressSummaryInterval == nil || c.Log.ProgressSummaryInterval.D() != 0 {
		t.Fatal("env=0 应保留显式 0 指针（区分未配置的默认 10s）")
	}

	t.Setenv(EnvProgressSummaryInterval, "-5s")
	c2 := Default()
	if err := c2.ApplyEnvOverrides(); err != nil {
		t.Fatalf("ApplyEnvOverrides() 意外报错: %v", err)
	}
	if err := c2.Validate(); err != nil {
		t.Fatalf("负数 env 不应报错（归一化为 0），意外报错: %v", err)
	}
	if got := c2.ProgressSummaryInterval(); got != 0 {
		t.Fatalf("env=-5s 应归一化为 0（关闭）, got %s", got)
	}
}
