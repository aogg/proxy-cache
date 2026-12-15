// multi_source_ab_test.go —— 多源分片 + A/B 分层 + 竞速策略A 新配置默认值/环境变量/校验。
package config

import (
	"strings"
	"testing"
	"time"
)

// TestMultiSourceABDefaults 新功能总开关默认 false；子开关默认值仅在总开关开时生效；
// 线上样例配置（winner / 8 路 / 34MB / docker-prefetch=false）关键字段保持不变。
func TestMultiSourceABDefaults(t *testing.T) {
	cfg := Default()
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Default().Validate() 报错: %v", err)
	}
	o := cfg.ResolveOptions("registry.example.com", "v2/x/blobs/sha256:abc", false)
	if o.ChunkedDownloadMultiSourceAB {
		t.Fatal("总开关 chunked-download-multi-source-ab 默认必须为 false")
	}
	if !o.ChunkedDownloadMultiSourceShard || !o.ChunkedDownloadABScheduling ||
		!o.ChunkedDownloadFirstShardFastpath || !o.ChunkedDownloadRaceStrategyAEnabled ||
		!o.ChunkedDownloadASlowResliceEnabled || !o.ChunkedDownloadBShardEnabled {
		t.Fatalf("子开关默认值应为 true: %+v", o)
	}
	if o.ChunkedDownloadFirstRaceGateBytes != 256<<10 {
		t.Errorf("首片闸门默认应为 256KB，得到 %d", o.ChunkedDownloadFirstRaceGateBytes)
	}
	if o.ChunkedDownloadFirstRaceGateTimeout != 1500*time.Millisecond {
		t.Errorf("首片闸门超时默认应为 1500ms，得到 %s", o.ChunkedDownloadFirstRaceGateTimeout)
	}
	if o.ChunkedDownloadRaceStrategyARatio != 0.05 || o.ChunkedDownloadRaceSources != 2 {
		t.Errorf("竞速策略A默认 ratio=0.05/2 路，得到 %v/%d",
			o.ChunkedDownloadRaceStrategyARatio, o.ChunkedDownloadRaceSources)
	}
	if o.ChunkedDownloadASlowRatio != 0.60 || o.ChunkedDownloadASevereRatio != 0.30 ||
		!o.ChunkedDownloadASlowShareNormalize {
		t.Errorf("A 卡顿默认 60%%/30%%/归一化 true，得到 %v/%v/%v",
			o.ChunkedDownloadASlowRatio, o.ChunkedDownloadASevereRatio, o.ChunkedDownloadASlowShareNormalize)
	}
	if o.ChunkedDownloadAvgSamples != 3 || o.ChunkedDownloadAvgWindow != time.Second ||
		o.ChunkedDownloadSlowForecast != 5*time.Second || o.ChunkedDownloadMaxReslice != 2 ||
		o.ChunkedDownloadResliceMinInterval != 3*time.Second {
		t.Errorf("A 卡顿采样/预估/防抖默认值不符: %+v", o)
	}
	if o.ChunkedDownloadBGateRatio != 0.5 || o.ChunkedDownloadBGateHysteresis != 2*time.Second ||
		o.ChunkedDownloadBResumeTTL != 10*time.Minute {
		t.Errorf("B 门禁默认值不符: ratio=%v hys=%s ttl=%s",
			o.ChunkedDownloadBGateRatio, o.ChunkedDownloadBGateHysteresis, o.ChunkedDownloadBResumeTTL)
	}
	if o.ChunkedDownloadGlobalRateLimit != 0 || o.ChunkedDownloadAFloor != 16 || o.ChunkedDownloadBMax != 24 {
		t.Errorf("全局限速/账本默认值不符: rate=%d aFloor=%d bMax=%d",
			o.ChunkedDownloadGlobalRateLimit, o.ChunkedDownloadAFloor, o.ChunkedDownloadBMax)
	}
	// 线上样例配置：winner / 8 路 / 34MB / docker-prefetch=false 关键字段不变
	winner := ChunkedDownloadSourcesWinner
	c44 := int64(34 << 20)
	c8 := 8
	off := false
	cfg2 := Default()
	cfg2.ChunkedDownloadSources = &winner
	cfg2.ChunkedDownloadConcurrency = &c8
	cfg2.ChunkedDownloadMaxConcurrency = &c8
	cfg2.ChunkedDownloadShardSize = (*Bytes)(&c44)
	cfg2.DockerPrefetchEnabled = &off
	if err := cfg2.Validate(); err != nil {
		t.Fatalf("线上样例配置校验失败: %v", err)
	}
	o2 := cfg2.ResolveOptions("registry.example.com", "v2/x/blobs/sha256:abc", false)
	if o2.ChunkedDownloadSources != "winner" || o2.ChunkedDownloadShardSize != 34<<20 ||
		o2.ChunkedDownloadConcurrency != 8 || cfg2.GlobalDockerPrefetchEnabled() {
		t.Fatalf("线上样例配置行为变化: %+v", o2)
	}
	if o2.ChunkedDownloadMultiSourceAB {
		t.Fatal("线上配置总开关应保持 false（默认）")
	}
}

// TestMultiSourceABEnvOverrides 环境变量覆盖（env 优先级最高）与非法值拒绝。
func TestMultiSourceABEnvOverrides(t *testing.T) {
	env := map[string]string{
		EnvChunkMultiSourceAB:      "true",
		EnvChunkMultiSourceShard:   "0",
		EnvChunkFirstRaceGateBytes: "128KB",
		EnvChunkRaceARatio:         "0.1",
	}
	ov, err := parseABEnvOverrides(func(k string) string { return env[k] })
	if err != nil {
		t.Fatalf("合法 env 解析不应报错: %v", err)
	}
	if ov.multiSourceAB == nil || !*ov.multiSourceAB {
		t.Fatal("MULTI_SOURCE_AB=true 应解析为 true")
	}
	if ov.multiSourceShard == nil || *ov.multiSourceShard {
		t.Fatal("MULTI_SOURCE_SHARD=0 应解析为 false")
	}
	if ov.firstRaceGateBytes == nil || *ov.firstRaceGateBytes != 128<<10 {
		t.Fatalf("FIRST_RACE_GATE_BYTES 应解析为 128KB，得到 %v", ov.firstRaceGateBytes)
	}
	if ov.raceStrategyARatio == nil || *ov.raceStrategyARatio != 0.1 {
		t.Fatalf("RACE_A_RATIO 应解析为 0.1，得到 %v", ov.raceStrategyARatio)
	}
	// 非法值必须报错（启动快速失败）
	for k, v := range map[string]string{
		EnvChunkMultiSourceAB:      "maybe",
		EnvChunkFirstRaceGateBytes: "-1",
		EnvChunkRaceARatio:         "1.5",
	} {
		bad := map[string]string{k: v}
		if _, err := parseABEnvOverrides(func(key string) string { return bad[key] }); err == nil {
			t.Errorf("%s=%q 应被拒绝", k, v)
		}
	}
	// 进程级 env
	t.Setenv(EnvChunkGlobalRateLimit, "10MB")
	t.Setenv(EnvChunkAFloor, "4")
	t.Setenv(EnvChunkBMax, "8")
	cfg := Default()
	if err := cfg.ApplyEnvOverrides(); err != nil {
		t.Fatalf("ApplyEnvOverrides 报错: %v", err)
	}
	if cfg.GlobalChunkedDownloadGlobalRateLimit() != 10<<20 ||
		cfg.GlobalChunkedDownloadAFloor() != 4 || cfg.GlobalChunkedDownloadBMax() != 8 {
		t.Fatalf("进程级 env 覆盖未生效: rate=%d aFloor=%d bMax=%d",
			cfg.GlobalChunkedDownloadGlobalRateLimit(), cfg.GlobalChunkedDownloadAFloor(), cfg.GlobalChunkedDownloadBMax())
	}
}

// TestMultiSourceABValidate 新配置非法范围快速失败。
func TestMultiSourceABValidate(t *testing.T) {
	mk := func(mut func(c *Config)) error {
		c := Default()
		mut(c)
		return c.Validate()
	}
	if err := mk(func(c *Config) {
		b := Bytes(-1)
		c.ChunkedDownloadFirstRaceGateBytes = &b
	}); err == nil || !strings.Contains(err.Error(), "chunked-download-first-race-gate-bytes") {
		t.Errorf("负数闸门字节应报错，得到 %v", err)
	}
	if err := mk(func(c *Config) {
		r := 2.0
		c.ChunkedDownloadRaceStrategyARatio = &r
	}); err == nil || !strings.Contains(err.Error(), "race-strategy-a-ratio") {
		t.Errorf("ratio=2 应报错，得到 %v", err)
	}
	if err := mk(func(c *Config) {
		n := 4
		c.ChunkedDownloadRaceSources = &n
	}); err == nil {
		t.Error("竞速路数 4 超出 [2,3] 应报错")
	}
	if err := mk(func(c *Config) {
		r := 0.0
		c.ChunkedDownloadBGateRatio = &r
	}); err == nil {
		t.Error("B 门禁比例 0 应报错")
	}
	if err := mk(func(c *Config) {
		n := -1
		c.ChunkedDownloadMaxReslice = &n
	}); err == nil {
		t.Error("max-reslice 负数应报错")
	}
}
