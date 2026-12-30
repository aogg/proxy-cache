package proxy

// log_panel_interval_test.go —— 面板间隔默认收紧到 10s（1.6.0）的运行时行为：
//   - 默认间隔（面板间隔指针未配置 → 生效 10s）下面板轮语义不变：首轮输出、状态无变化
//     次轮静默（指纹门控与间隔数值无关）、收尾块仍挂面板循环下一轮输出；
//   - panel-interval=0（yaml 或 env 置 0）关闭面板时，汇总节拍器独立启停互不牵连：
//     StartLogPanel 不启动任何循环（无面板块、无面板汇总块），而 text 模式周期汇总
//     （StartProgressSummary，门控 panelActive=false）照常运行。
// env 三态（合法 / 非法 / 0 或负数关闭）见 ../config/log_panel_env_test.go。

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"proxy-cache/config"
)

// TestPanelDefaultIntervalTenSecondsKeepsSemantics 默认配置（面板间隔不设置 → 10s）下
// 三件事不变：进行中块照常输出；状态无变化整轮静默（指纹门控）；收尾块仍由面板循环
// 下一轮带出（不单独加机制）。间隔生效值红线见 config/log_panel_env_test.go。
func TestPanelDefaultIntervalTenSecondsKeepsSemantics(t *testing.T) {
	cfg := config.Default()
	cfg.Log.Type = config.LogTypeLine
	// 面板间隔不设置：走 DefaultLogPanelInterval（1.6.0 起 = 10s）
	if err := cfg.Validate(); err != nil {
		t.Fatalf("配置校验失败: %v", err)
	}
	if got := cfg.LogPanelInterval(); got != 10*time.Second {
		t.Fatalf("未配置面板间隔应生效 10s（1.6.0 收紧）, got %s", got)
	}
	s, err := New(cfg, nil, nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	s.progressOrInit().panelEnabled.Store(true)
	now := time.Now()

	prog := s.progressRegister(dockerLogSourceClient, "demo/app", "sha256:2222", "GET",
		"/v2/demo/app/blobs/sha256:2222", 0, 1000)
	defer prog.unregister()

	var buf bytes.Buffer
	s.SetPanelWriter(&buf)

	// 首轮：进行中块输出
	s.emitLogPanel(now, false)
	if !strings.Contains(buf.String(), "=============== 下载 dl#") {
		t.Fatalf("10s 默认间隔下面板首轮应输出进行中块:\n%s", buf.String())
	}

	// 状态无变化：整轮静默（指纹门控与间隔数值无关，10s 节拍仍只在有变化时打印）
	buf.Reset()
	s.emitLogPanel(now.Add(10*time.Second), false)
	if buf.Len() != 0 {
		t.Fatalf("10s 默认间隔下无变化轮应静默, got:\n%s", buf.String())
	}

	// 收尾块：仍挂面板循环下一轮输出（下载结束后下一次 tick 带出，不单独加机制）
	prog.addBytes(1000)
	prog.finish("完成")
	prog.unregister()
	buf.Reset()
	s.emitLogPanel(now.Add(20*time.Second), false)
	out := buf.String()
	if !strings.Contains(out, "=============== 下载 dl#") || !strings.Contains(out, "完成") {
		t.Fatalf("收尾块应由面板循环下一轮带出:\n%s", out)
	}
}

// TestPanelIntervalZeroLeavesSummaryTickerIndependent panel-interval=0 关闭面板时汇总
// 节拍器独立启停、互不牵连：
//   - StartLogPanel 不启动面板循环、也不启动面板汇总节拍器（面板模式整体关闭，零输出）；
//   - text 模式周期汇总不受面板间隔影响：StartProgressSummary 的门控 panelActive=false
//     打开，短间隔下照常输出汇总日志（main.go 的两步启动语义与生产一致）。
func TestPanelIntervalZeroLeavesSummaryTickerIndependent(t *testing.T) {
	cfg := config.Default()
	cfg.Cache.Enabled = false
	cfg.Log.Type = config.LogTypeLine
	pi := config.Duration(0) // panel-interval=0：面板整体关闭
	cfg.Log.PanelInterval = &pi
	si := config.Duration(20 * time.Millisecond) // 汇总节拍独立给短间隔
	cfg.Log.ProgressSummaryInterval = &si
	if err := cfg.Validate(); err != nil {
		t.Fatalf("配置校验失败: %v", err)
	}
	if cfg.LogPanelEnabled() {
		t.Fatal("panel-interval=0 时 LogPanelEnabled 应为 false")
	}
	logBuf := &syncLogBuffer{}
	s, err := New(cfg, nil, slog.New(slog.NewTextHandler(logBuf, nil)))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	panelBuf := &syncLogBuffer{}
	s.SetPanelWriter(panelBuf)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// 与 main.go 同序：先 StartProgressSummary（panelActive=false → 正常启动 text 汇总），
	// 再 StartLogPanel（panel-interval=0 → 什么都不启动）
	s.StartProgressSummary(ctx)
	s.StartLogPanel(ctx)

	prog := s.progressRegister(dockerLogSourceClient, "demo/app", "sha256:3333", "GET",
		"/v2/demo/app/blobs/sha256:3333", 0, 1000)
	prog.addBytes(100)
	defer prog.unregister()

	// text 周期汇总照常输出（不受面板间隔被 0 关闭牵连）
	waitLogContains(t, logBuf, 2*time.Second, func(log string) bool {
		return strings.Contains(log, "msg=活跃下载进度汇总")
	}, "panel-interval=0 时 text 模式周期汇总应照常运行")

	// 面板侧零输出：面板循环与面板汇总节拍器都未启动
	time.Sleep(100 * time.Millisecond)
	if got := panelBuf.String(); strings.Contains(got, "=============== 下载") || strings.Contains(got, "=============== 汇总") {
		t.Fatalf("panel-interval=0 时 StartLogPanel 不应启动任何循环, got:\n%s", got)
	}
	if !s.cfg.ProgressSummaryEnabled() || s.cfg.ProgressSummaryInterval() != 20*time.Millisecond {
		t.Fatalf("面板间隔关闭不应影响汇总配置生效值: enabled=%v interval=%s",
			s.cfg.ProgressSummaryEnabled(), s.cfg.ProgressSummaryInterval())
	}
}
