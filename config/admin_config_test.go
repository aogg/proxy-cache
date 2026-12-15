package config

// admin_config_test.go —— HTTP 管理命令配置（admin.*）单测：
//   - 默认配置 admin.enabled=false；
//   - enabled=true 时 token 为空/短于 16 校验失败，长度 >=16 通过（含 trim 语义）；
//   - allowed-cidrs 非法/空项校验失败，合法 CIDR 通过并 trim 归一化（即使 enabled=false 也校验）；
//   - 环境变量 PROXY_CACHE_ADMIN_TOKEN 覆盖配置文件 token（空值不覆盖）；
//   - config.example.yaml 可加载且 admin 默认关闭。

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// adminTestToken 满足 >=16 长度要求的管理令牌（测试共用）。
const adminTestToken = "admin-token-0123456789abcdef"

// TestAdminDefaultDisabled 验证默认配置与示例配置中管理命令默认关闭。
func TestAdminDefaultDisabled(t *testing.T) {
	c := Default()
	if c.Admin.Enabled {
		t.Errorf("Default().Admin.Enabled = %v, want false（默认关闭）", c.Admin.Enabled)
	}
	if c.Admin.Token != "" {
		t.Errorf("Default().Admin.Token = %q, want 空串", c.Admin.Token)
	}
	if len(c.Admin.AllowedCIDRs) != 0 {
		t.Errorf("Default().Admin.AllowedCIDRs = %v, want 空", c.Admin.AllowedCIDRs)
	}
	if err := c.Validate(); err != nil {
		t.Fatalf("Default().Validate() 意外报错: %v", err)
	}

	// 示例配置文件加载后 admin 默认关闭（且配置示例中的 admin 段可解析）。
	t.Setenv(EnvAdminToken, "")
	example, err := Load("../config.example.yaml")
	if err != nil {
		t.Fatalf("Load(../config.example.yaml) 意外报错: %v", err)
	}
	if example.Admin.Enabled {
		t.Errorf("config.example.yaml 加载后 Admin.Enabled = %v, want false", example.Admin.Enabled)
	}
}

// TestAdminTokenValidation 表驱动验证 admin 启用时的令牌必填与最小长度校验，
// 以及禁用时允许空/短令牌（不阻断启动）。
func TestAdminTokenValidation(t *testing.T) {
	tests := []struct {
		name    string
		enabled bool
		token   string
		wantErr bool
		substr  string
	}{
		{"启用_空令牌_失败", true, "", true, "admin.token"},
		{"启用_纯空白令牌_trim后为空_失败", true, "      ", true, "admin.token"},
		{"启用_短令牌5字符_失败", true, "short", true, "16"},
		{"启用_短令牌15字符_失败", true, strings.Repeat("x", 15), true, "16"},
		{"启用_15个ASCII字符_失败", true, strings.Repeat("a", 15), true, "当前 15"},
		{"启用_6个汉字18字节仅6字符_失败", true, strings.Repeat("中", 6), true, "当前 6"},
		{"启用_16字符令牌_通过", true, strings.Repeat("x", 16), false, ""},
		{"启用_16个ASCII字符_通过", true, strings.Repeat("a", 16), false, ""},
		{"启用_16个汉字48字节_通过", true, strings.Repeat("汉", 16), false, ""},
		{"启用_正常长度令牌_通过", true, adminTestToken, false, ""},
		{"启用_令牌首尾空白_trim后达到长度_通过", true, "  " + strings.Repeat("y", 16) + "  ", false, ""},
		{"禁用_空令牌_通过", false, "", false, ""},
		{"禁用_短令牌_通过", false, "short", false, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := Default()
			c.Admin.Enabled = tt.enabled
			c.Admin.Token = tt.token
			err := c.Validate()
			if tt.wantErr {
				if err == nil {
					t.Fatalf("Validate() err = nil, want 非 nil（enabled=%v token=%q）", tt.enabled, tt.token)
				}
				if !strings.Contains(err.Error(), tt.substr) {
					t.Errorf("Validate() err = %q, want 包含 %q", err.Error(), tt.substr)
				}
				return
			}
			if err != nil {
				t.Fatalf("Validate() 意外报错: %v（enabled=%v token=%q）", err, tt.enabled, tt.token)
			}
		})
	}

	// Validate 会 trim token 并写回（空白被去掉）。
	c := Default()
	c.Admin.Enabled = true
	c.Admin.Token = "  " + adminTestToken + "  "
	if err := c.Validate(); err != nil {
		t.Fatalf("Validate() 意外报错: %v", err)
	}
	if c.Admin.Token != adminTestToken {
		t.Errorf("Validate 后 Admin.Token = %q, want %q（应 trim）", c.Admin.Token, adminTestToken)
	}
}

// TestAdminCIDRValidation 表驱动验证 admin.allowed-cidrs 合法性校验（无论是否启用都校验），
// 以及合法 CIDR 的 trim 归一化。
func TestAdminCIDRValidation(t *testing.T) {
	tests := []struct {
		name    string
		enabled bool
		cidrs   []string
		wantErr bool
		substr  string
	}{
		{"禁用_非法CIDR_失败", false, []string{"not-a-cidr"}, true, "CIDR"},
		{"禁用_缺少掩码_失败", false, []string{"10.0.0.1"}, true, "CIDR"},
		{"空项_失败", false, []string{""}, true, "不能为空"},
		{"启用_非法CIDR_失败", true, []string{"127.0.0.1/32", "999.0.0.0/8"}, true, "CIDR"},
		{"合法单IP_通过", false, []string{"127.0.0.1/32"}, false, ""},
		{"合法网段多个_通过", true, []string{"127.0.0.1/32", "172.16.0.0/12", "::1/128"}, false, ""},
		{"合法CIDR带空白_trim后通过", false, []string{" 10.0.0.0/8 "}, false, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := Default()
			c.Admin.Enabled = tt.enabled
			c.Admin.Token = adminTestToken
			c.Admin.AllowedCIDRs = append([]string(nil), tt.cidrs...)
			err := c.Validate()
			if tt.wantErr {
				if err == nil {
					t.Fatalf("Validate() err = nil, want 非 nil（cidrs=%v）", tt.cidrs)
				}
				if !strings.Contains(err.Error(), tt.substr) {
					t.Errorf("Validate() err = %q, want 包含 %q", err.Error(), tt.substr)
				}
				return
			}
			if err != nil {
				t.Fatalf("Validate() 意外报错: %v（cidrs=%v）", err, tt.cidrs)
			}
			if len(c.Admin.AllowedCIDRs) != len(tt.cidrs) {
				t.Errorf("Validate 后 AllowedCIDRs 长度 = %d, want %d", len(c.Admin.AllowedCIDRs), len(tt.cidrs))
			}
		})
	}

	c := Default()
	c.Admin.AllowedCIDRs = []string{" 10.0.0.0/8 "}
	if err := c.Validate(); err != nil {
		t.Fatalf("Validate() 意外报错: %v", err)
	}
	if c.Admin.AllowedCIDRs[0] != "10.0.0.0/8" {
		t.Errorf("Validate 后 AllowedCIDRs[0] = %q, want %q（应 trim）", c.Admin.AllowedCIDRs[0], "10.0.0.0/8")
	}
}

// TestAdminTokenEnvOverride 验证 PROXY_CACHE_ADMIN_TOKEN 环境变量覆盖 admin.token：
// 非空覆盖、空白/空值不覆盖，且覆盖后参与 Validate（配置文件短令牌可由 env 救活）。
func TestAdminTokenEnvOverride(t *testing.T) {
	// 非空 env 覆盖配置文件 token，并使原本长度不足的配置通过 Validate。
	c := Default()
	c.Admin.Enabled = true
	c.Admin.Token = "short"
	t.Setenv(EnvAdminToken, "  env-admin-token-1234567890  ")
	if err := c.ApplyEnvOverrides(); err != nil {
		t.Fatalf("ApplyEnvOverrides() 意外报错: %v", err)
	}
	if c.Admin.Token != "env-admin-token-1234567890" {
		t.Errorf("ApplyEnvOverrides 后 Admin.Token = %q, want %q（env 覆盖并 trim）", c.Admin.Token, "env-admin-token-1234567890")
	}
	if err := c.Validate(); err != nil {
		t.Errorf("env 覆盖为合法长令牌后 Validate() 意外报错: %v", err)
	}

	// 空/空白 env 不覆盖配置文件 token。
	c2 := Default()
	c2.Admin.Enabled = true
	c2.Admin.Token = adminTestToken
	t.Setenv(EnvAdminToken, "   ")
	if err := c2.ApplyEnvOverrides(); err != nil {
		t.Fatalf("ApplyEnvOverrides() 意外报错: %v", err)
	}
	if c2.Admin.Token != adminTestToken {
		t.Errorf("空白 env 后 Admin.Token = %q, want %q（不应覆盖）", c2.Admin.Token, adminTestToken)
	}
	if err := c2.Validate(); err != nil {
		t.Errorf("Validate() 意外报错: %v", err)
	}
}

// TestAdminConfigLoadAndEnvOverride 验证通过 YAML 文件 Load 时 admin 字段解析、
// 未覆盖时短令牌导致 Load 失败、设置环境变量后 Load 成功且 token 来自 env。
func TestAdminConfigLoadAndEnvOverride(t *testing.T) {
	dir := t.TempDir()
	yamlPath := filepath.Join(dir, "config.yaml")
	const content = `listen: 127.0.0.1:0
admin:
  enabled: true
  token: "short"
  allowed-cidrs:
    - "127.0.0.1/32"
`
	if err := os.WriteFile(yamlPath, []byte(content), 0o644); err != nil {
		t.Fatalf("写临时配置文件失败: %v", err)
	}

	// 未设置 env：配置文件短令牌校验失败（Load 包装错误返回）。
	t.Setenv(EnvAdminToken, "")
	if _, err := Load(yamlPath); err == nil {
		t.Fatal("Load(短令牌配置) err = nil, want 校验失败")
	} else if !strings.Contains(err.Error(), "admin.token") {
		t.Errorf("Load(短令牌配置) err = %q, want 包含 admin.token", err.Error())
	}

	// 设置 env 合法长令牌：Load 成功，token 取自 env，其他 admin 字段来自 YAML。
	t.Setenv(EnvAdminToken, adminTestToken)
	cfg, err := Load(yamlPath)
	if err != nil {
		t.Fatalf("Load(env 覆盖短令牌) 意外报错: %v", err)
	}
	if !cfg.Admin.Enabled {
		t.Error("Load 后 Admin.Enabled = false, want true")
	}
	if cfg.Admin.Token != adminTestToken {
		t.Errorf("Load 后 Admin.Token = %q, want %q（env 覆盖）", cfg.Admin.Token, adminTestToken)
	}
	if len(cfg.Admin.AllowedCIDRs) != 1 || cfg.Admin.AllowedCIDRs[0] != "127.0.0.1/32" {
		t.Errorf("Load 后 Admin.AllowedCIDRs = %v, want [127.0.0.1/32]", cfg.Admin.AllowedCIDRs)
	}
}
