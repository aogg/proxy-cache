package proxy

// log_panel_summary_test.go —— 汇总块独立节拍器（1.6.0，与面板循环解耦）单测：
//   - 解耦：面板轮（emitLogPanel）只输出进行中块 / 收尾块 / 游标行，绝不含汇总块；
//     汇总块由 emitLogPanelSummary（logPanelSummaryLoop）按 progress-summary-interval
//     输出（line 文本 / json 单行各验一次）；两个消费者在注册表层各取各的计数
//    （panelSnapshot 的 started / finishedBlocks 与 panelSummarySnapshot 的
//     sumStarted / sum* 聚合互不挤占）；
//   - 空闲不空转：没有活跃下载、且自上轮以来没有新登记或收尾统计时，节拍器零输出；
//   - 速率基线独立：汇总快照推进 summaryPrev、不碰面板的 panelPrev（面板轮速率窗口
//     不受汇总节拍影响）；
//   - 启动接线：StartLogPanel 按 ProgressSummaryEnabled / ProgressSummaryInterval 决定
//     是否启动节拍器（enabled=false 或间隔<=0 时面板仍工作但无汇总块）。

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"proxy-cache/config"
)

// summaryTestServer 构造 line/json 模式 Server：面板间隔与汇总间隔显式给定
// （summaryEnabled/summaryInterval 传 nil = 走默认），面板输出注入并发安全缓冲。
func summaryTestServer(t *testing.T, jsonMode bool, panelIv time.Duration,
	summaryEnabled *bool, summaryInterval *config.Duration) (*Server, *syncLogBuffer) {
	t.Helper()
	cfg := config.Default()
	if jsonMode {
		cfg.Log.Type = config.LogTypeJSON
	} else {
		cfg.Log.Type = config.LogTypeLine
	}
	pi := config.Duration(panelIv)
	cfg.Log.PanelInterval = &pi
	cfg.Log.ProgressSummaryEnabled = summaryEnabled
	cfg.Log.ProgressSummaryInterval = summaryInterval
	if err := cfg.Validate(); err != nil {
		t.Fatalf("配置校验失败: %v", err)
	}
	sb := &syncLogBuffer{}
	s, err := New(cfg, nil, nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	s.SetPanelWriter(sb)
	return s, sb
}

// TestPanelSummarySnapshotIndependentOfPanelSnapshot 注册表层解耦：面板轮取走自己的
// started / finishedBlocks 后，汇总快照仍能拿到独立计数的 started=1 与收尾聚合
// （反之亦然）——两个节拍各看各的，互不丢数据。
func TestPanelSummarySnapshotIndependentOfPanelSnapshot(t *testing.T) {
	s := panelTestServer(t)
	reg := s.progressOrInit()
	now := time.Now()

	prog := reg.register(dockerLogSourceClient, "demo/app", "sha256:aaaa", "GET",
		"/v2/demo/app/blobs/sha256:aaaa", 0, 1000, now)
	prog.addBytes(600)
	prog.finish("完成")
	prog.unregister()

	// 面板轮：取走 started=1 与收尾块（面板轮自己的消费）
	entries, started, finished := reg.panelSnapshot(now)
	if started != 1 || len(entries) != 0 || len(finished) != 1 {
		t.Fatalf("面板轮应取走 started=1 与 1 个收尾块, got started=%d entries=%d finished=%d",
			started, len(entries), len(finished))
	}
	// 汇总快照（解耦关键）：面板轮已消费，汇总侧仍应看到 started=1 与完成聚合
	active, sumStarted, done, failed, cacheWritten := reg.panelSummarySnapshot(now.Add(time.Second))
	if sumStarted != 1 {
		t.Fatalf("汇总快照应看到独立计数的 started=1（不被面板轮抢走）, got %d", sumStarted)
	}
	if done != 1 || failed != 0 || cacheWritten != 600 {
		t.Fatalf("汇总收尾聚合不符: done=%d failed=%d cacheWritten=%d, want 1/0/600",
			done, failed, cacheWritten)
	}
	if len(active) != 0 {
		t.Fatalf("已注销的下载不应出现在汇总活跃块中, got %d 条", len(active))
	}
	// 取走即清零：第二次汇总快照全零（空闲静默的判据）
	if _, s2, d2, f2, c2 := reg.panelSummarySnapshot(now.Add(2 * time.Second)); s2 != 0 || d2 != 0 || f2 != 0 || c2 != 0 {
		t.Fatalf("汇总快照应取走即清零, got started=%d done=%d failed=%d cache=%d", s2, d2, f2, c2)
	}
}

// TestPanelSummarySnapshotActiveRows 汇总快照的活跃轻量块：来源/进度/总长正确、按 id
// 升序；merger 代理侧进度走纯读快照（mergerBase + Σgot），速率用汇总自己的基线
// （两次汇总快照之差），且不推进面板 panelPrev。
func TestPanelSummarySnapshotActiveRows(t *testing.T) {
	s := panelTestServer(t)
	reg := s.progressOrInit()
	t0 := time.Now()

	prog := reg.register(dockerLogSourceResume, "demo/app", "sha256:bbbb", "GET",
		"/v2/demo/app/blobs/sha256:bbbb", 1000, 10000, t0)
	m := newSlowMerger([]*slowSource{
		{name: "https://a.example/v2/x/blobs/sha256:bb", start: 0, readPos: 500, end: 500, eof: true},
		{name: "https://b.example/v2/x/blobs/sha256:bb", start: 501, readPos: 1501, end: 5000},
	}, 1000, 10000, 8<<20, nil)
	prog.attachMerger(m)

	// 首轮面板帧：建立面板基线（panelPrev.at = t1）
	t1 := t0.Add(time.Second)
	if _, changed := s.buildDownloadBlock(prog, t1); !changed {
		t.Fatal("首轮面板帧应有变化（changed=true）")
	}
	prevAfterPanel := prog.panelPrev
	if prevAfterPanel.at.IsZero() {
		t.Fatal("面板帧应建立 panelPrev 基线")
	}

	// 首轮汇总快照：活跃 1 条，upstream = mergerBase(1000) + Σgot(500+1000) = 2500
	now2 := t1.Add(time.Second)
	active, _, _, _, _ := reg.panelSummarySnapshot(now2)
	if len(active) != 1 {
		t.Fatalf("汇总快照应返回 1 条活跃块, got %d", len(active))
	}
	b := active[0]
	if b.ID != prog.id || b.Mode != dockerLogSourceResume || b.Total != 10000 {
		t.Fatalf("汇总活跃块标签不符: id=%d mode=%s total=%d", b.ID, b.Mode, b.Total)
	}
	if b.ClientBytes != 1000 || b.UpstreamBytes != 2500 {
		t.Fatalf("汇总活跃块进度不符: client=%d upstream=%d, want 1000/2500", b.ClientBytes, b.UpstreamBytes)
	}
	// 汇总基线已建立、面板基线未被触碰（速率窗口解耦）
	prog.panelMu.Lock()
	sumPrev := prog.summaryPrev
	panelPrev := prog.panelPrev
	prog.panelMu.Unlock()
	if sumPrev.at != now2 || sumPrev.written != 1000 || sumPrev.upstream != 2500 {
		t.Fatalf("汇总基线应推进到本轮快照: %+v", sumPrev)
	}
	if panelPrev.at != prevAfterPanel.at {
		t.Fatalf("汇总快照不应推进面板基线: panelPrev.at=%v, want %v", panelPrev.at, prevAfterPanel.at)
	}

	// 第二轮汇总快照：区间速率 = 两次汇总之差（client +500/2s=250B/s；upstream +1000/2s=500B/s）
	prog.addBytes(500)
	m.mu.Lock()
	m.sources[1].readPos = 2501 // b 源再读 1000
	m.mu.Unlock()
	active, _, _, _, _ = reg.panelSummarySnapshot(now2.Add(2 * time.Second))
	if len(active) != 1 {
		t.Fatalf("第二轮汇总快照应返回 1 条, got %d", len(active))
	}
	if active[0].SpeedBPS != 250 || active[0].UpstreamSpeedBPS != 500 {
		t.Fatalf("汇总区间速率应取两次汇总之差: client=%v upstream=%v, want 250/500",
			active[0].SpeedBPS, active[0].UpstreamSpeedBPS)
	}
	prog.unregister()
}

// TestEmitLogPanelSummaryIdleSilent 空闲不空转：
//   - 没有任何访问时，节拍 tick 零输出；
//   - 新登记被上一轮取走、活跃下载也已注销后，再 tick 零输出；
//   - 有活跃下载、或本轮有新登记 / 收尾统计时才输出。
func TestEmitLogPanelSummaryIdleSilent(t *testing.T) {
	s := panelTestServer(t)
	reg := s.progressOrInit()
	now := time.Now()
	var buf bytes.Buffer
	s.SetPanelWriter(&buf)

	// 空注册表：整轮静默
	s.emitLogPanelSummary(now, false)
	if buf.Len() != 0 {
		t.Fatalf("空闲时汇总 tick 应零输出, got:\n%s", buf.String())
	}

	// 有活跃下载：输出
	prog := reg.register(dockerLogSourceClient, "demo/app", "sha256:cccc", "GET",
		"/v2/demo/app/blobs/sha256:cccc", 0, 500, now)
	prog.addBytes(100)
	buf.Reset()
	s.emitLogPanelSummary(now.Add(time.Second), false)
	if !strings.Contains(buf.String(), "=============== 汇总 ") {
		t.Fatalf("有活跃下载时汇总 tick 应输出:\n%s", buf.String())
	}

	// 活跃已注销 + 新登记已被上轮取走：再次静默
	prog.unregister()
	buf.Reset()
	s.emitLogPanelSummary(now.Add(2*time.Second), false)
	if buf.Len() != 0 {
		t.Fatalf("无活跃、无新登记、无收尾时汇总 tick 应静默, got:\n%s", buf.String())
	}

	// 收尾要报：本轮有完成收尾时仍输出一轮（随后再次静默）
	prog2 := reg.register(dockerLogSourceClient, "demo/app", "sha256:dddd", "GET",
		"/v2/demo/app/blobs/sha256:dddd", 0, 500, now)
	prog2.addBytes(500)
	prog2.finish("完成")
	prog2.unregister()
	buf.Reset()
	s.emitLogPanelSummary(now.Add(3*time.Second), false)
	out := buf.String()
	if !strings.Contains(out, "=============== 汇总 ") || !strings.Contains(out, "完成 1") || !strings.Contains(out, "写缓存 +500B") {
		t.Fatalf("本轮有收尾统计时汇总 tick 应输出（完成 1 · 写缓存 +500B）:\n%s", out)
	}
	buf.Reset()
	s.emitLogPanelSummary(now.Add(4*time.Second), false)
	if buf.Len() != 0 {
		t.Fatalf("收尾统计取走后应恢复静默, got:\n%s", buf.String())
	}
}

// TestEmitLogPanelSummaryJSON json 模式：汇总节拍输出单行合法 summary JSON。
func TestEmitLogPanelSummaryJSON(t *testing.T) {
	s := panelTestServer(t)
	reg := s.progressOrInit()
	now := time.Now()
	prog := reg.register(dockerLogSourcePrefetch, "demo/app", "sha256:eeee", "GET",
		"/v2/demo/app/blobs/sha256:eeee", 0, 2000, now)
	prog.addBytes(800)

	var buf bytes.Buffer
	s.SetPanelWriter(&buf)
	s.emitLogPanelSummary(now.Add(time.Second), true)

	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != 1 {
		t.Fatalf("json 汇总应输出 1 行，实际 %d:\n%s", len(lines), buf.String())
	}
	var m map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &m); err != nil {
		t.Fatalf("汇总行不是合法 JSON: %v\n%s", err, lines[0])
	}
	if m["type"] != "summary" {
		t.Fatalf("type 应为 summary, got %v", m["type"])
	}
	if m["active"] != float64(1) || m["new"] != float64(1) {
		t.Fatalf("summary 计数不符: %v", m)
	}
	bySource, _ := m["by_source"].(map[string]any)
	if bySource == nil || bySource["prefetch"] != float64(1) || bySource["client"] != float64(0) {
		t.Fatalf("by_source 分布不符: %v", m["by_source"])
	}
	prog.unregister()
}

// TestStartLogPanelRunsSummaryTicker 启动接线（真实 goroutine，短间隔）：line 模式下
// StartLogPanel 同时启动面板循环与汇总节拍器——活跃下载期间两类输出都出现（下载块与
// 汇总块）；ctx 取消后汇总停止（不泄漏）。
func TestStartLogPanelRunsSummaryTicker(t *testing.T) {
	s, sb := summaryTestServer(t, false, 20*time.Millisecond, nil, ptrDuration(30*time.Millisecond))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s.StartLogPanel(ctx)

	prog := s.progressRegister(dockerLogSourceClient, "demo/app", "sha256:ffff", "GET",
		"/v2/demo/app/blobs/sha256:ffff", 0, 1000)
	prog.addBytes(100)
	defer prog.unregister()

	waitLogContains(t, sb, 2*time.Second, func(log string) bool {
		return strings.Contains(log, "=============== 下载 dl#") &&
			strings.Contains(log, "=============== 汇总 ")
	}, "面板循环与汇总节拍器应各自输出（下载块 + 汇总块）")

	cancel()
	time.Sleep(100 * time.Millisecond) // 排掉取消瞬间可能已排队的一轮
	marker := sb.Len()
	sentinel := s.progressRegister(dockerLogSourceClient, "after/app", "sha256:0000", "GET",
		"/v2/after/app/blobs/sha256:0000", 0, 10)
	defer sentinel.unregister()
	sentinel.addBytes(5)
	time.Sleep(150 * time.Millisecond)
	if got := sb.String()[marker:]; strings.Contains(got, "=============== 汇总") || strings.Contains(got, "=============== 下载") {
		t.Fatalf("ctx 取消后两个循环都应退出，新增面板输出:\n%s", got)
	}
}

// TestStartLogPanelSummaryDisabled 面板模式下的汇总关闭口径（统一口径，不留两套）：
// enabled=false 或间隔<=0 时不启动汇总节拍器——面板块照常输出、汇总块完全不出现。
func TestStartLogPanelSummaryDisabled(t *testing.T) {
	off := false
	zero := config.Duration(0)
	tests := []struct {
		name     string
		enabled  *bool
		interval *config.Duration
	}{
		{name: "enabled显式false", enabled: &off, interval: nil},
		{name: "interval显式0", enabled: nil, interval: &zero},
		{name: "interval负数", enabled: nil, interval: ptrDuration(-time.Second)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s, sb := summaryTestServer(t, false, 20*time.Millisecond, tt.enabled, tt.interval)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			s.StartLogPanel(ctx)

			prog := s.progressRegister(dockerLogSourceClient, "demo/app", "sha256:1111", "GET",
				"/v2/demo/app/blobs/sha256:1111", 0, 1000)
			prog.addBytes(100)
			defer prog.unregister()

			waitLogContains(t, sb, 2*time.Second, func(log string) bool {
				return strings.Contains(log, "=============== 下载 dl#")
			}, "面板循环应照常输出下载块")
			if strings.Contains(sb.String(), "=============== 汇总") {
				t.Fatalf("汇总关闭口径下面板不应出现汇总块:\n%s", sb.String())
			}
		})
	}
}

// ptrDuration 测试辅助：时长指针。
func ptrDuration(d time.Duration) *config.Duration {
	v := config.Duration(d)
	return &v
}
