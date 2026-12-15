// ab_review_dataplane_test.go —— 复审修复后的真实数据面覆盖（不依赖纯函数/假状态）：
// 竞速主/备路红线、guard 拒绝、大分片 5% 真实竞速、verify-off 再分片逐字节一致、
// 重分片边界、首片闸门并发推进、B 暂停续拉/抢占回收/连接关闭、B 尾竞速票种等。

package proxy

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"proxy-cache/cache"
	"proxy-cache/config"
)

// abRangeServer 可定制 Range 响应的真实 HTTP 上游：f 返回 true 表示自定义处理完毕。
type abRangeServer struct {
	data []byte

	mu       sync.Mutex
	requests []string
	fn       func(w http.ResponseWriter, r *http.Request, start, end int64) bool
	closed   atomic.Int64
}

func (u *abRangeServer) start(t *testing.T) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rng := r.Header.Get("Range")
		u.mu.Lock()
		u.requests = append(u.requests, rng)
		u.mu.Unlock()
		start, end := int64(0), int64(len(u.data)-1)
		if rng != "" {
			s, e := parseBytesRange(rng, len(u.data))
			if s >= 0 && e >= s {
				start, end = int64(s), int64(e)
			}
		}
		if u.fn != nil && u.fn(w, r, start, end) {
			return
		}
		if rng == "" {
			w.Header().Set("Content-Length", strconv.Itoa(len(u.data)))
			w.Header().Set("Accept-Ranges", "bytes")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(u.data)
			return
		}
		body := u.data[start : end+1]
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(u.data)))
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(body)
	}))
	t.Cleanup(srv.Close)
	return srv
}

func (u *abRangeServer) seenRequests() []string {
	u.mu.Lock()
	defer u.mu.Unlock()
	return append([]string(nil), u.requests...)
}

// abTestRunWithServers 构造直接驱动的新引擎 run（真实 httptest 上游、真实候选展开）。
func abTestRunWithServers(t *testing.T, dataLen int, eff config.Options, servers ...*httptest.Server) (*chunkDownloadRun, *Server, *bytes.Buffer) {
	t.Helper()
	items := make([]config.URLRedirectItem, 0, len(servers))
	for _, srv := range servers {
		items = append(items, config.URLRedirectItem{Template: srv.URL + "/$1"})
	}
	eff.URLRedirect = items
	req := httptest.NewRequest(http.MethodGet, "http://"+slowHost+"/"+slowPath, nil)
	candidates := ExpandCandidates(eff.URLRedirect, NewRequestVars(req, slowPath), eff)
	if len(candidates) == 0 {
		t.Fatal("候选展开为空")
	}
	var logBuf bytes.Buffer
	s := newSlowTestServer(t, &logBuf)
	run := newChunkDownloadRun(s, req, candidates[0], candidates, eff, dockerLogInfo{},
		dockerLogSourceClient, slowPath, nil, 0, int64(dataLen-1), int64(dataLen), 4, 4, false)
	if run.ab == nil {
		t.Fatal("应启用多源分片 AB 新引擎")
	}
	return run, s, &logBuf
}

func abFindSourceByURL(run *chunkDownloadRun, baseURL string) *chunkSource {
	for _, src := range run.pool.sources {
		if src != nil && strings.HasPrefix(src.cand.url, baseURL) {
			return src
		}
	}
	return nil
}

func abTaskBytes(t *testing.T, task *chunkTask) []byte {
	t.Helper()
	var b []byte
	for _, p := range task.buf {
		b = append(b, p...)
	}
	return b
}

// TestABRaceMainPathRejectsBadResponses（问题 1）：主路（非胜者主源）返回 HTML / 200 忽略
// Range / 错误 Content-Range / 跨源 guard 内容不一致时全部被拒绝，坏源判坏，备源胜出后
// 逐字节交付正确内容。
func TestABRaceMainPathRejectsBadResponses(t *testing.T) {
	modes := []struct {
		name string
		kind string
	}{
		{"html", "html"},
		{"status200", "200"},
		{"wrong_range", "wrong_range"},
		{"guard_mismatch", "corrupt"},
	}
	for _, m := range modes {
		t.Run(m.name, func(t *testing.T) {
			abTestReset(t)
			data := blobPattern(4 << 20)
			// 坏源响应写出信号：健康备源的前缀读取必须等坏源响应已被主路处理后才开始，
			// 确保主路坏响应先于备源达到门槛被拒绝并判坏（消除时序依赖导致的 flaky）。
			badServed := make(chan struct{})
			var badServedOnce sync.Once
			markBadServed := func() { badServedOnce.Do(func() { close(badServed) }) }
			goodU := &abRangeServer{data: data}
			goodU.fn = func(w http.ResponseWriter, r *http.Request, start, end int64) bool {
				if end-start+1 <= 64<<10 {
					return false // guard 小请求快速返回，避免拖慢主路对账
				}
				select {
				case <-badServed:
				case <-r.Context().Done():
					return true
				}
				select {
				case <-time.After(100 * time.Millisecond):
				case <-r.Context().Done():
					return true
				}
				return false
			}
			badU := &abRangeServer{data: data}
			badU.fn = func(w http.ResponseWriter, r *http.Request, start, end int64) bool {
				defer markBadServed()
				rng := r.Header.Get("Range")
				if rng == "" {
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write(data)
					return true
				}
				body := data[start : end+1]
				switch m.kind {
				case "html":
					w.Header().Set("Content-Type", "text/html; charset=utf-8")
					w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
					w.Header().Set("Content-Length", strconv.Itoa(len(body)))
					w.WriteHeader(http.StatusPartialContent)
					_, _ = w.Write(body)
				case "200":
					w.Header().Set("Content-Length", strconv.Itoa(len(data)))
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write(data)
				case "wrong_range":
					w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start+1, end+1, len(data)))
					w.Header().Set("Content-Length", strconv.Itoa(len(body)))
					w.WriteHeader(http.StatusPartialContent)
					_, _ = w.Write(body)
				case "corrupt":
					bad := append([]byte(nil), body...)
					for i := 0; i < len(bad) && i < 1024; i++ {
						bad[i] ^= 0xff
					}
					w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
					w.Header().Set("Content-Length", strconv.Itoa(len(bad)))
					w.WriteHeader(http.StatusPartialContent)
					_, _ = w.Write(bad)
				}
				return true
			}
			good := goodU.start(t)
			bad := badU.start(t)
			eff := abTestEff(func(o *config.Options) {
				o.ChunkedDownloadVerifyEnabled = false
				o.ChunkedDownloadASlowResliceEnabled = false
				o.ChunkedDownloadTailRaceEnabled = false
				o.ChunkedDownloadRaceStrategyAEnabled = true
				o.ChunkedDownloadRaceSources = 2
				o.ChunkedDownloadPerSource = 4
				o.ChunkedDownloadFastPerSource = 4
			})
			run, _, logBuf := abTestRunWithServers(t, len(data), eff, good, bad)
			goodSrc := abFindSourceByURL(run, good.URL)
			badSrc := abFindSourceByURL(run, bad.URL)
			if goodSrc == nil || badSrc == nil {
				t.Fatalf("源池缺少源: good=%v bad=%v", goodSrc, badSrc)
			}
			task := run.tasks[0]
			run.mu.Lock()
			task.state = chunkTaskRunning
			task.source = badSrc
			run.next = task.start
			run.mu.Unlock()
			if !run.raceShardTask(task, badSrc, false) {
				t.Fatal("竞速策略A应接管首块任务")
			}
			run.abRaceWG.Wait()
			select {
			case <-badServed:
			default:
				t.Fatal("坏源响应未命中：测试未真实覆盖主路坏响应")
			}
			run.mu.Lock()
			done := task.state == chunkTaskDone
			removed := badSrc.removed
			goodRemoved := goodSrc.removed
			run.mu.Unlock()
			if !done {
				t.Fatalf("备源胜出后任务应完成，state=%v\n日志:\n%s", task.state, logBuf.String())
			}
			if !removed {
				t.Errorf("主路坏响应应拒绝并判该源坏，badSrc.removed=false reason=%q badWinner=%v goodWinner=%v badReq=%v goodReq=%v\n日志:\n%s",
					badSrc.removeReason, badSrc.isWinner, goodSrc.isWinner, badU.seenRequests(), goodU.seenRequests(), logBuf.String())
			}
			if goodRemoved {
				t.Errorf("健康备源不应被误判坏\n日志:\n%s", logBuf.String())
			}
			got := abTaskBytes(t, task)
			want := data[task.start : task.end+1]
			if !bytes.Equal(got, want) {
				t.Fatalf("交付内容与原文不一致: got %d bytes want %d", len(got), len(want))
			}
			if got := ChunkQuotaSnapshot(); got.used != 0 || got.usedA != 0 || got.usedB != 0 {
				t.Fatalf("竞速结束账本应归零: %+v", got)
			}
		})
	}
}

// TestABRaceBackupWinsLargeShard5Percent（问题 8）：34MB 分片首块真实覆盖 5%（约 1.7MB），
// 快备源先达门槛胜出、慢主路连接被取消，内容逐字节正确，重复流量计 netRecv 不计 netEff。
func TestABRaceBackupWinsLargeShard5Percent(t *testing.T) {
	abTestReset(t)
	const shardSize = 34 << 20
	data := blobPattern(shardSize)
	threshold := shardRaceThreshold(shardSize, 0.05)
	if threshold < 1<<20 || threshold > 4<<20 {
		t.Fatalf("34MB×5%% 门槛应在 (1MB,4MB]，得到 %d", threshold)
	}
	var slowCanceled atomic.Int32
	slowU := &abRangeServer{data: data}
	slowU.fn = func(w http.ResponseWriter, r *http.Request, start, end int64) bool {
		length := end - start + 1
		if length <= 64<<10 {
			// guard 64KB / 小探测快速返回，避免拖慢备源对账
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
			w.Header().Set("Content-Length", strconv.Itoa(int(length)))
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(data[start : end+1])
			return true
		}
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
		w.Header().Set("Content-Length", strconv.Itoa(int(length)))
		w.WriteHeader(http.StatusPartialContent)
		fl, _ := w.(http.Flusher)
		for off := int64(0); off < length; off += 64 << 10 {
			if r.Context().Err() != nil {
				slowCanceled.Add(1)
				return true
			}
			chunk := 64 << 10
			if int64(chunk) > length-off {
				chunk = int(length - off)
			}
			if _, err := w.Write(data[start+off : start+off+int64(chunk)]); err != nil {
				slowCanceled.Add(1)
				return true
			}
			if fl != nil {
				fl.Flush()
			}
			time.Sleep(15 * time.Millisecond)
		}
		slowCanceled.Add(1) // 完整写完也算未被取消（不应发生，备份应更快胜出）
		return true
	}
	fastU := &abRangeServer{data: data}
	slow := slowU.start(t)
	fast := fastU.start(t)
	eff := abTestEff(func(o *config.Options) {
		o.ChunkedDownloadShardSize = shardSize
		o.ChunkedDownloadFirstShardSize = shardSize
		o.ChunkedDownloadVerifyEnabled = false
		o.ChunkedDownloadASlowResliceEnabled = false
		o.ChunkedDownloadTailRaceEnabled = false
		o.ChunkedDownloadRaceStrategyAEnabled = true
		o.ChunkedDownloadRaceSources = 2
		o.ChunkedDownloadRaceStrategyARatio = 0.05
		o.ChunkedDownloadPerSource = 2
		o.ChunkedDownloadFastPerSource = 2
		o.ChunkedDownloadConcurrency = 2
		o.ChunkedDownloadMaxConcurrency = 2
	})
	run, _, logBuf := abTestRunWithServers(t, len(data), eff, slow, fast)
	if got := run.tasks[0].length(); got < threshold {
		t.Fatalf("首块长度 %d 必须覆盖分片 5%% 门槛 %d", got, threshold)
	}
	// 让主路优先选慢源（winner 排在第一位），备源选快源
	run.mu.Lock()
	run.pool.sources = []*chunkSource{
		{cand: candidate{url: slow.URL + "/" + slowPath}, isWinner: true},
		{cand: candidate{url: fast.URL + "/" + slowPath}},
	}
	run.mu.Unlock()
	chunkNetReset()
	var outMu sync.Mutex
	var got bytes.Buffer
	err := run.merge(func(p []byte) {
		outMu.Lock()
		got.Write(p)
		outMu.Unlock()
	}, func() bool { return false }, func(time.Time, int) {})
	if err != nil {
		t.Fatalf("下载失败: %v\n日志:\n%s", err, logBuf.String())
	}
	outMu.Lock()
	body := append([]byte(nil), got.Bytes()...)
	outMu.Unlock()
	if len(body) != len(data) || !bytes.Equal(body, data) {
		t.Fatalf("34MB 分片内容不一致: got %d want %d", len(body), len(data))
	}
	logs := logBuf.String()
	if !strings.Contains(logs, "竞速策略A保留先到的一路") || !strings.Contains(logs, "winner=backup_source") {
		t.Errorf("应记录备源胜出与落败取消\n%s", logs)
	}
	if !strings.Contains(logs, fmt.Sprintf("threshold=%d", threshold)) {
		t.Errorf("竞速门槛应为分片 5%%=%d\n%s", threshold, logs)
	}
	if slowCanceled.Load() == 0 {
		t.Error("慢主路的真实上游连接应在备源胜出后被取消")
	}
	procRecv, procEff := ChunkNetStats()
	if procRecv <= procEff {
		t.Fatalf("重复竞速流量必须计入 netRecv（netRecv=%d netEff=%d）", procRecv, procEff)
	}
	if q := ChunkQuotaSnapshot(); q.used != 0 || q.usedA != 0 || q.usedB != 0 {
		t.Fatalf("完成后账本应归零: %+v", q)
	}
}

// TestABVerifyOffResliceByteExact（问题 2）：verify-disabled 下真实下载过程中再分片：
// 旧任务裁剪/作废不再错位、逐字节正确、总长度一致、droppedBytes>0、WS 缓冲槽释放。
func TestABVerifyOffResliceByteExact(t *testing.T) {
	abTestReset(t)
	const total = 12 << 20
	data := blobPattern(total)
	upU := &abRangeServer{data: data}
	upU.fn = func(w http.ResponseWriter, r *http.Request, start, end int64) bool {
		body := data[start : end+1]
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		w.WriteHeader(http.StatusPartialContent)
		fl, _ := w.(http.Flusher)
		for off := 0; off < len(body); off += 64 << 10 {
			if r.Context().Err() != nil {
				return true
			}
			n := 64 << 10
			if n > len(body)-off {
				n = len(body) - off
			}
			if _, err := w.Write(body[off : off+n]); err != nil {
				return true
			}
			if fl != nil {
				fl.Flush()
			}
			time.Sleep(4 * time.Millisecond)
		}
		return true
	}
	up := upU.start(t)
	eff := abTestEff(func(o *config.Options) {
		o.ChunkedDownloadVerifyEnabled = false
		o.ChunkedDownloadTailRaceEnabled = false
		o.ChunkedDownloadRaceStrategyAEnabled = false
		o.ChunkedDownloadASlowResliceEnabled = false
		o.ChunkedDownloadBlockSize = 512 << 10
		o.ChunkedDownloadPerSource = 4
		o.ChunkedDownloadFastPerSource = 4
		o.ChunkedDownloadConcurrency = 4
		o.ChunkedDownloadMaxConcurrency = 4
	})
	run, _, logBuf := abTestRunWithServers(t, total, eff, up)
	var verifyCalls atomic.Int32
	run.s.SetChunkVerifyFunc(func(int, int64, []byte) error {
		verifyCalls.Add(1)
		return nil
	})
	var outMu sync.Mutex
	var got bytes.Buffer
	done := make(chan error, 1)
	go func() {
		done <- run.merge(func(p []byte) {
			outMu.Lock()
			got.Write(p)
			outMu.Unlock()
		}, func() bool { return false }, func(time.Time, int) {})
	}()
	// 等游标推进到 512KB 之后，选择一个跨越 3MB 新网格且旧任务缓冲区已有数据的时刻再分片。
	deadline := time.Now().Add(8 * time.Second)
	applied := false
	for time.Now().Before(deadline) && !applied {
		run.mu.Lock()
		cur := run.next
		if cur >= 512<<10 {
			sh := run.ab.shards[0]
			dec, ok := computeResliceDecision(cur, run.planStart, run.planEnd,
				sh.start, sh.end, run.wsBlockSize, run.shardSize,
				120<<10, 1<<20, 1, time.Second, 0)
			if ok && dec.R0 > cur {
				hasBufferedOld := false
				for _, tk := range run.tasks {
					if tk != nil && tk.resliceGen == 0 && tk.start >= dec.R0 && tk.bufBytes > 0 {
						hasBufferedOld = true
						break
					}
				}
				if hasBufferedOld {
					applied = run.applyResliceLocked(dec, 0, sh, time.Now(), 120<<10, 1<<20, 1, 600<<10)
					if applied {
						run.mu.Unlock()
						run.broadcast()
						run.ensureLanes()
						break
					}
				}
			}
		}
		run.mu.Unlock()
		time.Sleep(2 * time.Millisecond)
	}
	if !applied {
		run.abortAll("test timeout waiting reslice")
		<-done
		t.Fatalf("未能在真实下载过程中触发再分片（checkpoint 未命中）\n日志:\n%s", logBuf.String())
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("verify-off 再分片下载失败: %v\n日志:\n%s", err, logBuf.String())
		}
	case <-time.After(20 * time.Second):
		run.abortAll("test timeout")
		t.Fatal("再分片后下载未在时限内完成")
	}
	outMu.Lock()
	body := append([]byte(nil), got.Bytes()...)
	outMu.Unlock()
	if len(body) != len(data) || !bytes.Equal(body, data) {
		t.Fatalf("再分片后输出长度/内容不一致: got=%d want=%d", len(body), len(data))
	}
	run.mu.Lock()
	dropped := run.ab.droppedBytes
	resliceCount := run.ab.resliceCount
	bufUsed := run.wsBufUsed
	active := run.active
	run.mu.Unlock()
	if dropped <= 0 {
		t.Fatalf("重叠区丢弃字节应计入 droppedBytes>0，得到 %d", dropped)
	}
	if resliceCount != 1 {
		t.Fatalf("应执行一次再分片，count=%d", resliceCount)
	}
	if bufUsed != 0 || active != 0 {
		t.Fatalf("完成后 WS 缓冲槽/活跃 lane 应归零: bufUsed=%d active=%d", bufUsed, active)
	}
	if verifyCalls.Load() != 0 {
		t.Fatalf("verify-disabled 下不应调用可插拔校验钩子，得到 %d 次", verifyCalls.Load())
	}
	if q := ChunkQuotaSnapshot(); q.used != 0 {
		t.Fatalf("完成后账本应归零: %+v", q)
	}
}

// TestABResliceBoundaryAndAutoShardTiers（问题 10/12）：新网格不得产生 <3MB 分片；
// 总开关关闭保持旧自动档位（最高 32MB），开启才启用 64/100MB 新档位。
func TestABResliceBoundaryAndAutoShardTiers(t *testing.T) {
	const mb = int64(1 << 20)
	// 剩余区间不足 3MB：放弃再分片，绝不产生 <3MB 新网格分片
	if dec, ok := computeResliceDecision(1*mb, 0, 4*mb-1, 0, 4*mb-1, 512<<10, 3*mb,
		100<<10, 1<<20, 1, time.Second, 0); ok {
		t.Fatalf("新网格剩余不足 3MB 不应再分片，得到 %+v", dec)
	}
	// 合法再分片：新网格每片 >=3MB 且区间完整覆盖 [R0, planEnd]
	dec, ok := computeResliceDecision(1*mb, 0, 8*mb-1, 0, 8*mb-1, 512<<10, 3*mb,
		100<<10, 1<<20, 1, time.Second, 0)
	if !ok || len(dec.NewShards) == 0 {
		t.Fatal("合法场景应产生新网格")
	}
	if dec.NewShards[0].start != dec.R0 || dec.NewShards[len(dec.NewShards)-1].end != 8*mb-1 {
		t.Fatalf("新网格未覆盖 [R0, planEnd]: %+v", dec.NewShards)
	}
	for _, rg := range dec.NewShards {
		if l := rg.end - rg.start + 1; l < 3*mb {
			t.Fatalf("新网格产生 <3MB 分片: %d (%d-%d)", l, rg.start, rg.end)
		}
	}
	// vk==0（片完全停滞但客户端有进度）也应允许触发
	dec0, ok0 := computeResliceDecision(1*mb, 0, 8*mb-1, 0, 8*mb-1, 512<<10, 3*mb,
		0, 1<<20, 1, time.Second, 0)
	if !ok0 || len(dec0.NewShards) == 0 {
		t.Fatal("vk==0 停滞片在客户端有进度时应可触发再分片")
	}
	// 自动分片档位：总开关关闭保持旧档；新档位仅在 AB 解析函数/总开关开启时生效
	oldEff := config.Options{ChunkedDownloadShardSize: 0, ChunkedDownloadFirstShardSize: 3 * mb}
	newEff := oldEff
	newEff.ChunkedDownloadMultiSourceAB = true
	const huge = int64(300) << 30
	if f, r := resolveChunkShardSizes(oldEff, huge); f != 3*mb || r != 32*mb {
		t.Fatalf("总开关关闭必须保持旧自动档 32MB，得到 first=%d regular=%d", f, r)
	}
	if f, r := resolveChunkShardSizes(newEff, 70<<30); f != 3*mb || r != 64*mb {
		t.Fatalf("总开关开启 70GB 应自动 64MB，得到 first=%d regular=%d", f, r)
	}
	if _, r := resolveChunkShardSizes(newEff, huge); r != 100*mb {
		t.Fatalf("总开关开启 300GB 应自动 100MB，得到 %d", r)
	}
	if _, r := resolveChunkShardSizes(oldEff, huge); r != 32*mb {
		t.Fatalf("总开关关闭 300GB 仍必须 32MB，得到 %d", r)
	}
}

// abTestRunWithServersLS 同 abTestRunWithServers，可指定 logSource（prefetch 时自动 B 级）。
func abTestRunWithServersLS(t *testing.T, dataLen int, eff config.Options, logSource string, servers ...*httptest.Server) (*chunkDownloadRun, *Server, *bytes.Buffer) {
	t.Helper()
	items := make([]config.URLRedirectItem, 0, len(servers))
	for _, srv := range servers {
		items = append(items, config.URLRedirectItem{Template: srv.URL + "/$1"})
	}
	eff.URLRedirect = items
	req := httptest.NewRequest(http.MethodGet, "http://"+slowHost+"/"+slowPath, nil)
	candidates := ExpandCandidates(eff.URLRedirect, NewRequestVars(req, slowPath), eff)
	var logBuf bytes.Buffer
	s := newSlowTestServer(t, &logBuf)
	run := newChunkDownloadRun(s, req, candidates[0], candidates, eff, dockerLogInfo{},
		logSource, slowPath, nil, 0, int64(dataLen-1), int64(dataLen), 4, 4, false)
	if run.ab == nil {
		t.Fatal("应启用多源分片 AB 新引擎")
	}
	return run, s, &logBuf
}

// TestABBPauseResumeRealDataPlane（问题 6）：B 级真实下载中被 A 抢占暂停：
// 暂停不标坏源、票归零、保留已收前缀；恢复后按 start+received 真实 Range 续拉，
// 内容逐字节正确，结束时 preemptor 注销/账本归零/归属释放。
func TestABBPauseResumeRealDataPlane(t *testing.T) {
	abTestReset(t)
	ConfigureChunkQuotaLimits(2, 1, 1) // B 最多 1 票；A 占 1 票后 A 无余票
	const total = 6 << 20
	data := blobPattern(total)
	upU := &abRangeServer{data: data}
	upU.fn = func(w http.ResponseWriter, r *http.Request, start, end int64) bool {
		body := data[start : end+1]
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		w.WriteHeader(http.StatusPartialContent)
		fl, _ := w.(http.Flusher)
		for off := 0; off < len(body); off += 64 << 10 {
			if r.Context().Err() != nil {
				return true
			}
			n := 64 << 10
			if n > len(body)-off {
				n = len(body) - off
			}
			if _, err := w.Write(body[off : off+n]); err != nil {
				return true
			}
			if fl != nil {
				fl.Flush()
			}
			time.Sleep(12 * time.Millisecond)
		}
		return true
	}
	up := upU.start(t)
	eff := abTestEff(func(o *config.Options) {
		o.ChunkedDownloadVerifyEnabled = false
		o.ChunkedDownloadTailRaceEnabled = false
		o.ChunkedDownloadRaceStrategyAEnabled = false
		o.ChunkedDownloadASlowResliceEnabled = false
		o.ChunkedDownloadConcurrency = 1
		o.ChunkedDownloadMaxConcurrency = 1
		o.ChunkedDownloadPerSource = 2
		o.ChunkedDownloadFastPerSource = 2
	})
	run, _, logBuf := abTestRunWithServersLS(t, total, eff, dockerLogSourcePrefetch, up)
	key := run.abKeyOrDefault()
	var outMu sync.Mutex
	var got bytes.Buffer
	done := make(chan error, 1)
	go func() {
		done <- run.merge(func(p []byte) {
			outMu.Lock()
			got.Write(p)
			outMu.Unlock()
		}, func() bool { return false }, func(time.Time, int) {})
	}()
	// 等 B 真实读入至少一块前缀并占住 B 票
	deadline := time.Now().Add(5 * time.Second)
	for {
		if time.Now().After(deadline) {
			run.abortAll("test timeout waiting B progress")
			<-done
			t.Fatalf("等待 B 读取前缀超时\n%s", logBuf.String())
		}
		run.mu.Lock()
		hasProgress := false
		for _, tk := range run.tasks {
			if tk != nil && tk.received > 0 && tk.received < tk.length() {
				hasProgress = true
				break
			}
		}
		run.mu.Unlock()
		if hasProgress && ChunkQuotaSnapshot().usedB > 0 {
			break
		}
		time.Sleep(2 * time.Millisecond)
	}
	// 占满 A 票（A 无余票），触发 A 抢占暂停
	aTicket, ok := chunkQuota.acquireQuotaTicket(quotaKindA)
	if !ok {
		t.Fatalf("A 票应可占用: %+v", ChunkQuotaSnapshot())
	}
	if n := run.preemptForA(); n == 0 {
		t.Fatal("preemptForA 应暂停 B")
	}
	// 等 B 暂停收手 + B 票归零（暂停取消限速上下文/关闭连接）
	deadline = time.Now().Add(3 * time.Second)
	for {
		snap := ChunkQuotaSnapshot()
		if snap.usedB == 0 && snap.usedA == 1 && snap.used == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("B 暂停后票未归还: %+v", snap)
		}
		time.Sleep(2 * time.Millisecond)
	}
	run.mu.Lock()
	paused := run.ab.paused
	var midTask *chunkTask
	for _, tk := range run.tasks {
		if tk != nil && tk.received > 0 && tk.received < tk.length() {
			midTask = tk
			break
		}
	}
	srcBad := false
	for _, src := range run.pool.sources {
		if src != nil && (src.removed || src.failures > 0) {
			srcBad = true
		}
	}
	run.mu.Unlock()
	if !paused {
		t.Fatal("B 应处于暂停状态")
	}
	if srcBad {
		t.Fatalf("暂停/抢占读错误绝不能 markSourceBad 误伤健康源\n%s", logBuf.String())
	}
	if midTask == nil {
		t.Fatal("暂停应保留某个块的已收前缀（received>0 且未满）")
	}
	rp, expired := chunkLevelMgr.lookupResumePoint(key, time.Now())
	if rp == nil || expired || rp.Total != total || rp.SourceURL == "" {
		t.Fatalf("暂停应保存完整 resumePoint：rp=%+v expired=%v", rp, expired)
	}
	snapBeforeResume := midTask.received
	resumeOffset := midTask.start + snapBeforeResume
	// 门禁仍关闭（活跃 A 0 进度 + hysteresis=0）时即使 B 有额度也不得恢复
	chunkLevelMgr.setGateConfig(0.5, 0)
	gateAID, _ := chunkLevelMgr.registerARun("gate-a", 100)
	chunkLevelMgr.updateARun(gateAID, 100, 0, true)
	aTicket.release()
	if run.maybeResumeB() {
		t.Fatal("门禁关闭时 maybeResumeB 不得恢复（恢复前必须重算门禁）")
	}
	if !run.isPausedB() {
		t.Fatal("门禁关闭时 B 应保持暂停")
	}
	// 门禁打开：maybeResumeB 重算门禁后恢复续拉
	chunkLevelMgr.updateARun(gateAID, 100, 100, true)
	if !run.maybeResumeB() {
		t.Fatalf("门禁打开且 B 有额度时 maybeResumeB 应恢复\n%s", logBuf.String())
	}
	chunkLevelMgr.removeARun(gateAID)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("B 恢复续拉后下载失败: %v\n%s", err, logBuf.String())
		}
	case <-time.After(25 * time.Second):
		run.abortAll("test timeout")
		t.Fatal("B 恢复后未完成")
	}
	outMu.Lock()
	body := append([]byte(nil), got.Bytes()...)
	outMu.Unlock()
	if len(body) != len(data) || !bytes.Equal(body, data) {
		t.Fatalf("B 暂停/恢复后内容不一致: got=%d want=%d", len(body), len(data))
	}
	// 恢复必须从收到的前缀真实续拉：应看到 Range 起点 = start+received
	foundResumeRange := false
	for _, rng := range upU.seenRequests() {
		if strings.HasPrefix(rng, fmt.Sprintf("bytes=%d-", resumeOffset)) {
			foundResumeRange = true
			break
		}
	}
	if !foundResumeRange {
		t.Fatalf("恢复续拉应按 start+received=%d 发真实 Range，实际 Range=%v", resumeOffset, upU.seenRequests())
	}
	if q := ChunkQuotaSnapshot(); q.used != 0 || q.usedA != 0 || q.usedB != 0 {
		t.Fatalf("完成后账本应归零: %+v", q)
	}
	if n := chunkQuota.preemptorCount(); n != 0 {
		t.Fatalf("B 结束后抢占回调应注销，剩余 %d", n)
	}
	if chunkLevelMgr.activeBCount() != 0 || chunkLevelMgr.ownerLevel(key) != levelNone {
		t.Fatalf("B 结束后 activeB/归属应清理: activeB=%d owner=%v",
			chunkLevelMgr.activeBCount(), chunkLevelMgr.ownerLevel(key))
	}
}

// TestABAArrivalReclaimsBRaceTickets（问题 6）：A 新任务到达（即使 A 仍有额度）立即回收
// B 冗余竞速请求：真实备源/主路连接被取消、B 未被暂停、健康源不被标坏。
func TestABAArrivalReclaimsBRaceTickets(t *testing.T) {
	abTestReset(t)
	const total = 4 << 20
	data := blobPattern(total)
	var startedMu sync.Mutex
	started := 0
	startedCh := make(chan struct{}, 4)
	canceledMain := make(chan struct{})
	var cancelMainOnce sync.Once
	canceledBackup := make(chan struct{})
	var cancelBackupOnce sync.Once
	mkHandler := func(main bool) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			rng := r.Header.Get("Range")
			// guard 64KB 小 Range 快速返回，主/备大 Range 阻塞在 body 前，模拟竞速在途
			if rng != "" {
				start, end := parseBytesRange(rng, len(data))
				if start >= 0 && end >= start && end-start+1 <= 64<<10 {
					body := data[start : end+1]
					w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
					w.Header().Set("Content-Length", strconv.Itoa(len(body)))
					w.WriteHeader(http.StatusPartialContent)
					_, _ = w.Write(body)
					return
				}
				body := data[start : end+1]
				w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
				w.Header().Set("Content-Length", strconv.Itoa(len(body)))
				w.WriteHeader(http.StatusPartialContent)
				startedMu.Lock()
				started++
				if started <= 2 {
					startedCh <- struct{}{}
				}
				startedMu.Unlock()
				<-r.Context().Done()
				if main {
					cancelMainOnce.Do(func() { close(canceledMain) })
				} else {
					cancelBackupOnce.Do(func() { close(canceledBackup) })
				}
				return
			}
			w.Header().Set("Content-Length", strconv.Itoa(len(data)))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(data)
		}
	}
	mainSrv := httptest.NewServer(mkHandler(true))
	defer mainSrv.Close()
	backupSrv := httptest.NewServer(mkHandler(false))
	defer backupSrv.Close()
	eff := abTestEff(func(o *config.Options) {
		o.ChunkedDownloadVerifyEnabled = false
		o.ChunkedDownloadTailRaceEnabled = false
		o.ChunkedDownloadASlowResliceEnabled = false
		o.ChunkedDownloadRaceStrategyAEnabled = true
		o.ChunkedDownloadRaceSources = 2
		o.ChunkedDownloadConcurrency = 1
		o.ChunkedDownloadMaxConcurrency = 1
		o.ChunkedDownloadPerSource = 2
		o.ChunkedDownloadFastPerSource = 2
		// 单任务（整对象一块）：避免其它 lane 的普通 Range 请求与竞速两路抢「前两条
		// 在途请求」信号，确保 startedCh 两次对应竞速主路 + 备份两路。
		o.ChunkedDownloadShardSize = total
		o.ChunkedDownloadFirstShardSize = total
		o.ChunkedDownloadBlockSize = total
	})
	runB, _, logBuf := abTestRunWithServersLS(t, total, eff, dockerLogSourcePrefetch, mainSrv, backupSrv)
	doneB := make(chan error, 1)
	go func() {
		doneB <- runB.merge(func([]byte) {}, func() bool { return false }, func(time.Time, int) {})
	}()
	// 等待主路 + 备源两条大 Range 竞速请求都在途
	for i := 0; i < 2; i++ {
		select {
		case <-startedCh:
		case <-time.After(3 * time.Second):
			runB.abortAll("test timeout")
			<-doneB
			t.Fatalf("等待 B 竞速请求在途超时\n%s", logBuf.String())
		}
	}
	// A 新任务到达（不同 key，不抢 B 归属；A 仍有额度）
	effA := eff
	effA.URLRedirect = []config.URLRedirectItem{
		{Template: mainSrv.URL + "/$1"}, {Template: backupSrv.URL + "/$1"},
	}
	reqA := httptest.NewRequest(http.MethodGet, "http://"+slowHost+"/"+slowPath+"-a", nil)
	candsA := ExpandCandidates(effA.URLRedirect, NewRequestVars(reqA, slowPath+"-a"), effA)
	srvA := newSlowTestServer(t, &bytes.Buffer{})
	runA := newChunkDownloadRun(srvA, reqA, candsA[0], candsA, effA, dockerLogInfo{},
		dockerLogSourceClient, slowPath+"-a", nil, 0, int64(total-1), total, 1, 1, false)
	cleanupA, err := runA.abBeginMerge(context.Background())
	if err != nil {
		runB.abortAll("test cleanup")
		<-doneB
		t.Fatalf("A abBeginMerge 失败: %v", err)
	}
	defer cleanupA()
	select {
	case <-canceledMain:
	case <-time.After(2 * time.Second):
		runB.abortAll("test cleanup")
		<-doneB
		t.Fatalf("A 到达后 B 主路竞速连接未被取消\n%s", logBuf.String())
	}
	select {
	case <-canceledBackup:
	case <-time.After(2 * time.Second):
		runB.abortAll("test cleanup")
		<-doneB
		t.Fatalf("A 到达后 B 备源竞速连接未被取消\n%s", logBuf.String())
	}
	if runB.isPausedB() {
		t.Fatal("A 仍有额度时只回收冗余竞速，不应暂停 B")
	}
	runB.mu.Lock()
	for _, src := range runB.pool.sources {
		if src != nil && (src.removed || src.failures > 0) {
			runB.mu.Unlock()
			t.Fatalf("取消竞速不能 markSourceBad 误伤健康源\n%s", logBuf.String())
		}
	}
	runB.mu.Unlock()
	runB.abortAll("test cleanup")
	<-doneB
	deadline := time.Now().Add(2 * time.Second)
	for {
		q := ChunkQuotaSnapshot()
		if q.used == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("清理后账本应归零: %+v", q)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// TestABClientDisconnectClosesRaceBackupWinner（问题 7/6）：备源在策略A胜出后，胜出流必须
// 登记 task.res；客户端断开（abortAll）时连接立即关闭、上游请求取消、票/协程不泄漏。
func TestABClientDisconnectClosesRaceBackupWinner(t *testing.T) {
	abTestReset(t)
	const total = 4 << 20
	data := blobPattern(total)
	backupCanceled := make(chan struct{})
	var backupCancelOnce sync.Once
	var backupClosed atomic.Bool
	backupU := &abRangeServer{data: data}
	backupU.fn = func(w http.ResponseWriter, r *http.Request, start, end int64) bool {
		body := data[start : end+1]
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		w.WriteHeader(http.StatusPartialContent)
		fl, _ := w.(http.Flusher)
		// 前 256KB 快速（让备源先达到 5% 门槛），之后慢速，便于在胜出后读块中途断开
		for off := 0; off < len(body); off += 64 << 10 {
			if r.Context().Err() != nil {
				backupClosed.Store(true)
				backupCancelOnce.Do(func() { close(backupCanceled) })
				return true
			}
			n := 64 << 10
			if n > len(body)-off {
				n = len(body) - off
			}
			if _, err := w.Write(body[off : off+n]); err != nil {
				backupClosed.Store(true)
				backupCancelOnce.Do(func() { close(backupCanceled) })
				return true
			}
			if fl != nil {
				fl.Flush()
			}
			if off >= 256<<10 {
				time.Sleep(40 * time.Millisecond)
			}
		}
		return true
	}
	slowMainU := &abRangeServer{data: data}
	slowMainU.fn = func(w http.ResponseWriter, r *http.Request, start, end int64) bool {
		if end-start+1 <= 64<<10 {
			body := data[start : end+1]
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
			w.Header().Set("Content-Length", strconv.Itoa(len(body)))
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(body)
			return true
		}
		// 主路慢：首字节前睡一会，确保备源胜出
		time.Sleep(400 * time.Millisecond)
		body := data[start : end+1]
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(body)
		return true
	}
	mainSrv := slowMainU.start(t)
	backupSrv := backupU.start(t)
	eff := abTestEff(func(o *config.Options) {
		o.ChunkedDownloadVerifyEnabled = false
		o.ChunkedDownloadTailRaceEnabled = false
		o.ChunkedDownloadASlowResliceEnabled = false
		o.ChunkedDownloadRaceStrategyAEnabled = true
		o.ChunkedDownloadRaceSources = 2
		o.ChunkedDownloadBlockSize = total // 首块覆盖整片，胜出后 readTask 继续慢读
		o.ChunkedDownloadShardSize = 3 << 20
		o.ChunkedDownloadFirstShardSize = 3 << 20
		o.ChunkedDownloadConcurrency = 2
		o.ChunkedDownloadMaxConcurrency = 2
		o.ChunkedDownloadPerSource = 2
		o.ChunkedDownloadFastPerSource = 2
	})
	run, _, logBuf := abTestRunWithServers(t, total, eff, mainSrv, backupSrv)
	// 直接测第一块（整片 4MB）：用单 shard 计划需要 firstShard>=total；改 plan 为单任务 4MB
	run.mu.Lock()
	run.tasks = run.tasks[:0]
	run.ab.shards = nil
	sh := &chunkShard{index: 0, start: 0, end: int64(total - 1), originalEnd: int64(total - 1)}
	tk := &chunkTask{index: 0, start: 0, end: int64(total - 1), state: chunkTaskPending}
	sh.blocks = []*chunkTask{tk}
	run.tasks = append(run.tasks, tk)
	run.ab.shards = []*chunkShard{sh}
	run.planEnd = int64(total - 1)
	run.next = 0
	run.assign = 0
	run.mu.Unlock()
	mainSrc := abFindSourceByURL(run, mainSrv.URL)
	backupSrc := abFindSourceByURL(run, backupSrv.URL)
	run.mu.Lock()
	tk.state = chunkTaskRunning
	tk.source = mainSrc
	run.mu.Unlock()
	doneRace := make(chan struct{})
	go func() {
		defer close(doneRace)
		run.raceShardTask(tk, mainSrc, false)
	}()
	// 等备源胜出并把连接登记到 task.res，且已继续读入更多字节
	deadline := time.Now().Add(4 * time.Second)
	regOK := false
	for time.Now().Before(deadline) {
		run.mu.Lock()
		res := tk.res
		recv := tk.received
		run.mu.Unlock()
		if res != nil && backupSrc != nil && recv >= 256<<10 {
			regOK = true
			break
		}
		time.Sleep(2 * time.Millisecond)
	}
	if !regOK {
		run.abortAll("test timeout")
		<-doneRace
		t.Fatalf("备源胜出后未把流登记到 task.res/未继续读入\n%s", logBuf.String())
	}
	// 校验登记的是备源流（通过日志 winner=backup_source）
	if !strings.Contains(logBuf.String(), "winner=backup_source") {
		run.abortAll("test cleanup")
		<-doneRace
		t.Fatalf("本用例应备源胜出\n%s", logBuf.String())
	}
	// 客户端断开：abortAll 必须能关闭备源胜出流
	run.abortAll("客户端断开")
	select {
	case <-doneRace:
	case <-time.After(3 * time.Second):
		t.Fatal("abortAll 后备源胜出流未及时退出（悬挂）")
	}
	run.abRaceWG.Wait()
	select {
	case <-backupCanceled:
	case <-time.After(2 * time.Second):
		if !backupClosed.Load() {
			t.Fatal("备源胜出连接未被关闭（上游请求未取消）")
		}
	}
	if q := ChunkQuotaSnapshot(); q.used != 0 {
		t.Fatalf("断开后账本应归零: %+v", q)
	}
}

// TestABTailRaceBUsesBQuota（问题 5）：B 级尾部竞速备源必须使用 B 票（不占 A 保底、
// 不超过 bMax），结束后票全部归还。
func TestABTailRaceBUsesBQuota(t *testing.T) {
	abTestReset(t)
	ConfigureChunkQuotaLimits(10, 4, 3) // A 保底 4；B 上限 3 且只能在非保底剩余内用 B 票
	defer ConfigureChunkQuotaLimits(defaultChunkMaxInflight, defaultChunkAFloor, defaultChunkBMax)
	const total = 3 << 20
	data := blobPattern(total)
	release := make(chan struct{})
	blockU := func() *httptest.Server {
		u := &abRangeServer{data: data}
		u.fn = func(w http.ResponseWriter, r *http.Request, start, end int64) bool {
			body := data[start : end+1]
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
			w.Header().Set("Content-Length", strconv.Itoa(len(body)))
			w.WriteHeader(http.StatusPartialContent)
			select {
			case <-release:
			case <-r.Context().Done():
				return true
			}
			_, _ = w.Write(body)
			return true
		}
		return u.start(t)
	}
	s1 := blockU()
	s2 := blockU()
	eff := abTestEff(func(o *config.Options) {
		o.ChunkedDownloadVerifyEnabled = false
		o.ChunkedDownloadASlowResliceEnabled = false
		o.ChunkedDownloadRaceStrategyAEnabled = false
		o.ChunkedDownloadTailRaceEnabled = true
		o.ChunkedDownloadTailRaceBlocks = 1
		o.ChunkedDownloadBlockSize = 64 << 10
		o.ChunkedDownloadShardSize = 3 << 20
		o.ChunkedDownloadFirstShardSize = 3 << 20
		o.ChunkedDownloadConcurrency = 1
		o.ChunkedDownloadMaxConcurrency = 1
		o.ChunkedDownloadPerSource = 2
		o.ChunkedDownloadFastPerSource = 2
	})
	run, _, logBuf := abTestRunWithServersLS(t, total, eff, dockerLogSourcePrefetch, s1, s2)
	run.setABLevel(levelB, "tail-b-key")
	// 占住 A 保底 4 票（B 的尾部竞速备源只能拿 B 票，且不得侵占 A 保底）
	var aTickets []*quotaTicket
	for i := 0; i < 4; i++ {
		tk, ok := chunkQuota.acquireQuotaTicket(quotaKindA)
		if !ok {
			t.Fatalf("A 票 %d 应成功: %+v", i, ChunkQuotaSnapshot())
		}
		aTickets = append(aTickets, tk)
	}
	defer func() {
		for _, tk := range aTickets {
			tk.release()
		}
	}()
	// 构造尾块竞速：只保留最后一个任务为待拉取，其余标记完成/已校验
	run.mu.Lock()
	for i, tk := range run.tasks {
		if i < len(run.tasks)-1 {
			tk.state = chunkTaskDone
			tk.verified = true
			tk.abandoned = true
		}
	}
	mainSrc := run.pool.sources[0]
	tailTask := run.tasks[len(run.tasks)-1]
	tailTask.state = chunkTaskRunning
	tailTask.source = mainSrc
	run.next = tailTask.start
	run.assign = len(run.tasks)
	run.tailRace = true
	run.mu.Unlock()
	if !run.shouldTailRace(tailTask) {
		run.mu.Lock()
		st := run.tailRaceStaticLocked(tailTask)
		srcs := run.collectTailRaceSourcesLocked(tailTask)
		pend := run.hasUnclaimedPendingLocked(tailTask)
		run.mu.Unlock()
		t.Fatalf("尾部竞速准入不成立: static=%v sources=%d pending=%v wsMode=%v tailRace=%v len=%d idx=%d",
			st, len(srcs), pend, run.wsMode, run.tailRace, len(run.tasks), tailTask.index)
	}
	done := make(chan bool, 1)
	go func() {
		done <- run.tailRaceTask(tailTask, mainSrc)
	}()
	// 等备源票占住（usedB==1）并保持 A 保底 7 不变
	deadline := time.Now().Add(3 * time.Second)
	var observed quotaSnapshot
	for {
		observed = ChunkQuotaSnapshot()
		if observed.usedB == 1 || time.Now().After(deadline) {
			break
		}
		time.Sleep(time.Millisecond)
	}
	if observed.usedB != 1 {
		close(release)
		run.abortAll("test cleanup")
		<-done
		t.Fatalf("B 尾竞速备源应占 B 票（usedB=1），实际 %+v\n%s", observed, logBuf.String())
	}
	if observed.usedA != 4 || observed.used != 5 || observed.used > 6 {
		close(release)
		run.abortAll("test cleanup")
		<-done
		t.Fatalf("B 尾竞速不得占用/超过 A 保底（A+B 总量应 <= max-aFloor=6）：%+v", observed)
	}
	close(release)
	select {
	case handled := <-done:
		if !handled {
			t.Fatal("tailRaceTask 应接管")
		}
	case <-time.After(5 * time.Second):
		run.abortAll("test cleanup")
		t.Fatal("尾竞速未完成")
	}
	run.tailRaceWG.Wait()
	for _, tk := range aTickets {
		tk.release()
	}
	aTickets = nil
	if q := ChunkQuotaSnapshot(); q.used != 0 || q.usedA != 0 || q.usedB != 0 {
		t.Fatalf("尾竞速/释放后账本应归零: %+v", q)
	}
}

// abPrefetchEnv 多源 B 预取测试环境：真实缓存目录 + 真实 httptest Range 上游 + AB 配置。
type abPrefetchEnv struct {
	s        *Server
	disk     *cache.Cache
	cacheDir string
	logBuf   *bytes.Buffer
	name     string
	digest   string
	target   string
	key      string
}

func newABPrefetchEnv(t *testing.T, servers []*httptest.Server, digest string, mutate func(*config.Config)) *abPrefetchEnv {
	t.Helper()
	cacheDir := t.TempDir()
	cfg := config.Default()
	cfg.Cache.Path = cacheDir
	cfg.DockerPrefetchEnabled = boolPtr(true)
	cfg.ChunkedDownloadMinSize = bytesPtr(1 << 20)
	cfg.ChunkedDownloadSources = strPtr(config.ChunkedDownloadSourcesMulti)
	cfg.ChunkedDownloadMultiSourceAB = boolPtr(true)
	cfg.ChunkedDownloadMultiSourceShard = boolPtr(true)
	cfg.ChunkedDownloadABScheduling = boolPtr(true)
	cfg.ChunkedDownloadFirstShardFastpath = boolPtr(true)
	cfg.ChunkedDownloadRaceStrategyAEnabled = boolPtr(false)
	cfg.ChunkedDownloadASlowResliceEnabled = boolPtr(false)
	cfg.ChunkedDownloadBShardEnabled = boolPtr(true)
	cfg.ChunkedDownloadTailRaceEnabled = boolPtr(false)
	cfg.ChunkedDownloadVerifyEnabled = boolPtr(false)
	cfg.ChunkedDownloadShardSize = bytesPtr(3 << 20)
	cfg.ChunkedDownloadFirstShardSize = bytesPtr(3 << 20)
	cfg.ChunkedDownloadConcurrency = intPtr(4)
	cfg.ChunkedDownloadMaxConcurrency = intPtr(4)
	cfg.ChunkedDownloadPerSource = intPtr(2)
	cfg.ChunkedDownloadFastPerSource = intPtr(4)
	cfg.ChunkedDownloadMaxSources = intPtr(5)
	cfg.ChunkedDownloadBGateHysteresis = durPtr(0)
	cfg.ChunkedDownloadBlockSize = bytesPtr(512 << 10)
	if mutate != nil {
		mutate(cfg)
	}
	items := make([]config.URLRedirectItem, 0, len(servers))
	for _, srv := range servers {
		items = append(items, config.URLRedirectItem{Template: srv.URL + "/$http.server.header.full_url_no_server"})
	}
	cfg.DomainRules = []config.DomainRule{{
		Name:        "ab-prefetch-review",
		Match:       `http://registry-proxy-cache\.linkease\.net:5480/`,
		URLRedirect: &items,
	}}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate 报错: %v", err)
	}
	var logBuf bytes.Buffer
	s, err := New(cfg, cache.NewManager(context.Background()), captureLogger(&logBuf))
	if err != nil {
		t.Fatalf("New 报错: %v", err)
	}
	s.blobDigestVerify = func([]byte, string) (string, bool) { return "", true }
	disk, err := cache.New(cacheDir)
	if err != nil {
		t.Fatalf("cache.New 报错: %v", err)
	}
	name := prefetchName
	target := "v2/" + name + "/blobs/" + digest
	key := cache.Key(config.BuildMatchStr(hostDockerRegistry, target))
	return &abPrefetchEnv{s: s, disk: disk, cacheDir: cacheDir, logBuf: &logBuf,
		name: name, digest: digest, target: target, key: key}
}

func (env *abPrefetchEnv) request() *http.Request {
	r := prefetchBlobTestRequest(env.name, env.digest)
	return r
}

func (env *abPrefetchEnv) eff(r *http.Request) config.Options {
	return env.s.cfg.ResolveOptions(r.Host, env.target, false)
}

// TestABPrefetchBIntentGateAndTimeout（问题 13/14）：门禁关闭不请求/不占票，只保留意图；
// 49/50/51 边界与显式 hysteresis=0 立即生效；门禁打开后意图消费者自动启动预取并清理，
// 5 分钟超时/取消/完成后 bQueue/bIntents 清理。
func TestABPrefetchBIntentGateAndTimeout(t *testing.T) {
	// 5 分钟 TTL 超时与显式清理（本地 manager 注入时钟）
	t.Run("intent_ttl_cleanup", func(t *testing.T) {
		m := newLevelManager()
		now := time.Unix(5000, 0).UTC()
		m.setClock(func() time.Time { return now })
		m.setGateConfig(0.5, 0)
		id, _ := m.registerARun("a", 100)
		m.updateARun(id, 100, 0, true)
		if snap := m.evalBGate(now, 0.5, 0); snap.open {
			t.Fatal("0% 进度 A 存在时门禁应关闭")
		}
		started := 0
		var mu sync.Mutex
		m.recordBIntentStart("k-ttl", 5*time.Minute, func() {
			mu.Lock()
			started++
			mu.Unlock()
		})
		if !m.bIntentPending("k-ttl") || m.bQueueLen() != 1 {
			t.Fatalf("门禁关闭时应保留意图: pending=%v queue=%d", m.bIntentPending("k-ttl"), m.bQueueLen())
		}
		now = now.Add(5*time.Minute + time.Second)
		if n := m.purgeExpiredBIntents(); n != 1 {
			t.Fatalf("5 分钟 TTL 到期应清理 1 条意图，得到 %d", n)
		}
		if m.bIntentPending("k-ttl") || m.bQueueLen() != 0 {
			t.Fatal("超时后 bQueue/bIntents 应清理")
		}
		mu.Lock()
		if started != 0 {
			t.Fatal("过期意图不得再启动")
		}
		mu.Unlock()
		// 取消/完成清理（按自身 token）
		clearTok := m.recordBIntentStart("k-clear", 5*time.Minute, func() {})
		m.clearBIntent("k-clear", clearTok)
		if m.bIntentPending("k-clear") || m.bQueueLen() != 0 {
			t.Fatal("clearBIntent 应清理意图")
		}
	})
	// 显式 hysteresis=0 必须立即翻转；49/50 关、51 开并消费意图
	t.Run("gate_49_50_51_and_dispatch", func(t *testing.T) {
		m := newLevelManager()
		now := time.Unix(6000, 0).UTC()
		m.setClock(func() time.Time { return now })
		m.setGateConfig(0.5, 0)
		id, _ := m.registerARun("a", 100)
		if snap := m.evalBGate(now, 0.5, 0); snap.open {
			t.Fatalf("初始应关闭: %+v", snap)
		}
		started := make(chan struct{}, 1)
		m.updateARun(id, 100, 49, true)
		m.recordBIntentStart("k-4951", 5*time.Minute, func() { started <- struct{}{} })
		if m.bGateOpen() {
			t.Fatal("49% 不应开门")
		}
		m.updateARun(id, 100, 50, true)
		if m.bGateOpen() {
			t.Fatal("恰好 50% 严格不开门")
		}
		select {
		case <-started:
			t.Fatal("门禁关闭时意图不得启动")
		default:
		}
		// 51% + hysteresis=0：无需等待立刻开门并 dispatch
		m.updateARun(id, 100, 51, true)
		if !m.bGateOpen() {
			t.Fatal("51% 且显式 hysteresis=0 应立即开门（不得回落 2s）")
		}
		select {
		case <-started:
		case <-time.After(time.Second):
			t.Fatal("门禁开门后意图消费者应自动启动预取")
		}
		if m.bIntentPending("k-4951") || m.bQueueLen() != 0 {
			t.Fatal("意图启动后应从队列移除")
		}
	})
	// 真实 prefetchImageLayers：门禁关闭零请求零票；开门后自动完成写缓存
	t.Run("prefetch_gate_closed_then_auto_start", func(t *testing.T) {
		abTestReset(t)
		content := blobPattern(2 << 20)
		digest := "sha256:" + strings.Repeat("ab", 32)
		var hits atomic.Int32
		srvU := &abRangeServer{data: content}
		srvU.fn = func(w http.ResponseWriter, r *http.Request, start, end int64) bool {
			hits.Add(1)
			return false
		}
		srv := srvU.start(t)
		env := newABPrefetchEnv(t, []*httptest.Server{srv}, digest, nil)
		chunkLevelMgr.setGateConfig(0.5, 0)
		id, _ := chunkLevelMgr.registerARun("a-run", 100)
		chunkLevelMgr.updateARun(id, 100, 0, true)
		if chunkLevelMgr.bGateOpen() {
			t.Fatal("0% 进度 A 存在时门禁应关闭")
		}
		r := prefetchManifestRequestForTest()
		eff := env.s.cfg.ResolveOptions(r.Host, "v2/"+env.name+"/manifests/latest", false)
		env.s.prefetchImageLayers(r, env.name, "latest", []string{digest}, eff, env.disk)
		if hits.Load() != 0 {
			t.Fatalf("门禁关闭时 B 不得发起网络请求，hits=%d", hits.Load())
		}
		if q := ChunkQuotaSnapshot(); q.used != 0 {
			t.Fatalf("门禁关闭时 B 不得占票: %+v", q)
		}
		if !chunkLevelMgr.bIntentPending(env.key) || chunkLevelMgr.bQueueLen() != 1 {
			t.Fatalf("门禁关闭时应保留意图: pending=%v queue=%d", chunkLevelMgr.bIntentPending(env.key), chunkLevelMgr.bQueueLen())
		}
		// 门禁打开：意图消费者自动启动预取
		chunkLevelMgr.updateARun(id, 100, 100, true)
		deadline := time.Now().Add(5 * time.Second)
		for {
			if _, err := env.disk.Open(env.key); err == nil {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("门禁打开后意图未自动启动预取写缓存\n%s", env.logBuf.String())
			}
			time.Sleep(5 * time.Millisecond)
		}
		if hits.Load() == 0 {
			t.Fatal("门禁打开后应真正发起预取请求")
		}
		if chunkLevelMgr.bIntentPending(env.key) || chunkLevelMgr.bQueueLen() != 0 {
			t.Fatal("预取启动/完成后意图队列应清理")
		}
		deadline = time.Now().Add(3 * time.Second)
		for {
			snap := ChunkQuotaSnapshot()
			if snap.used == 0 && chunkLevelMgr.activeBCount() == 0 && chunkQuota.preemptorCount() == 0 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("B 完成后账本/activeB/preemptor 未清理: %+v activeB=%d preemptors=%d",
					snap, chunkLevelMgr.activeBCount(), chunkQuota.preemptorCount())
			}
			time.Sleep(5 * time.Millisecond)
		}
		e, err := env.disk.Open(env.key)
		if err != nil {
			t.Fatalf("预取应写入缓存: %v", err)
		}
		defer e.Close()
		if e.BodySize() != int64(len(content)) {
			t.Fatalf("缓存长度不符: %d vs %d", e.BodySize(), len(content))
		}
	})
}

func prefetchManifestRequestForTest() *http.Request {
	r := httptest.NewRequest(http.MethodGet,
		"http://"+hostDockerRegistry+"/v2/"+prefetchName+"/manifests/latest", nil)
	return r
}

// TestABPrefetchBPreflightNoNetworkAndOwnerStolen（问题 14/4）：B 预取必须在
// 门禁+归属确认后才发网络请求；候选扫描期间 owner 被 A 抢走/门禁关闭时，已打开 res 立刻
// 关闭按正常让路跳过，不写缓存、不标候选失败、不占票。
func TestABPrefetchBPreflightOwnerStolenAndGateClosed(t *testing.T) {
	abTestReset(t)
	content := blobPattern(2 << 20)
	digest := "sha256:" + strings.Repeat("cd", 32)
	cacheKey := cache.Key(config.BuildMatchStr(hostDockerRegistry, "v2/"+prefetchName+"/blobs/"+digest))
	for _, mode := range []string{"owner_stolen", "gate_closed"} {
		t.Run(mode, func(t *testing.T) {
			abTestReset(t)
			var hits atomic.Int32
			var otherRunID int64
			var otherAID int64
			srvU := &abRangeServer{data: content}
			srvU.fn = func(w http.ResponseWriter, r *http.Request, start, end int64) bool {
				hits.Add(1)
				switch mode {
				case "owner_stolen":
					// 模拟候选扫描期间 A 抢走不可变 owner
					otherRunID = chunkLevelMgr.allocRunID()
					_, _ = chunkLevelMgr.claimOwner(cacheKey, levelA, otherRunID)
				case "gate_closed":
					// 模拟扫描期间门禁关闭（另一个活跃 A 无进度 + hysteresis=0）
					id, _ := chunkLevelMgr.registerARun("other-a", 100)
					otherAID = id
					chunkLevelMgr.setGateConfig(0.5, 0)
					chunkLevelMgr.updateARun(id, 100, 0, true)
					chunkLevelMgr.evalBGate(time.Now(), 0.5, 0)
				}
				return false
			}
			srv := srvU.start(t)
			env := newABPrefetchEnv(t, []*httptest.Server{srv}, digest, nil)
			r := env.request()
			eff := env.eff(r)
			env.s.prefetchOneBlob(context.Background(), r, env.name, digest, eff, env.disk)
			if hits.Load() == 0 {
				t.Fatal("B 在门禁/归属预检通过后应确实发出候选请求（随后被跳过）")
			}
			if _, err := env.disk.Open(env.key); err == nil {
				t.Fatal("owner 被抢/门禁关闭后 B 不得写缓存")
			}
			if q := ChunkQuotaSnapshot(); q.used != 0 {
				t.Fatalf("正常跳过不得占票/泄漏: %+v", q)
			}
			if chunkQuota.preemptorCount() != 0 || chunkLevelMgr.activeBCount() != 0 {
				t.Fatalf("正常跳过应释放 B 归属/回调: preemptors=%d activeB=%d",
					chunkQuota.preemptorCount(), chunkLevelMgr.activeBCount())
			}
			if strings.Contains(env.logBuf.String(), "预取 blob 回源失败") {
				t.Fatalf("owner 冲突/门禁关闭必须按正常让路跳过，不得记为预取失败\n%s", env.logBuf.String())
			}
			// 清理测试中模拟的 A 状态
			if mode == "owner_stolen" && otherRunID != 0 {
				chunkLevelMgr.releaseOwner(env.key, otherRunID)
			}
			if mode == "gate_closed" {
				if otherAID != 0 {
					chunkLevelMgr.removeARun(otherAID)
				}
				if o := chunkLevelMgr.ownerOf(env.key); o != nil {
					chunkLevelMgr.releaseOwner(env.key, o.runID)
				}
			}
		})
	}
}

// TestABPrefetchBGuardDecoupledAndSourceExclusive（问题 3/15）：B 预取跨源 guard 使用
// run 级 WithoutCancel 上下文（manifest 请求 ctx 已取消仍能对账）；坏源被拒并换源；
// 多源分片结果 SourceExclusive=false（摘要不符不误熔断单一健康候选）。
func TestABPrefetchBGuardDecoupledAndSourceExclusive(t *testing.T) {
	t.Run("guard_after_manifest_ctx_canceled", func(t *testing.T) {
		abTestReset(t)
		data := blobPattern(4 << 20)
		goodU := &abRangeServer{data: data}
		corruptU := &abRangeServer{data: data}
		corruptU.fn = func(w http.ResponseWriter, r *http.Request, start, end int64) bool {
			if r.Header.Get("Range") == "" {
				return false
			}
			body := append([]byte(nil), data[start:end+1]...)
			for i := 0; i < len(body) && i < 1024; i++ {
				body[i] ^= 0xff
			}
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
			w.Header().Set("Content-Length", strconv.Itoa(len(body)))
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(body)
			return true
		}
		good := goodU.start(t)
		corrupt := corruptU.start(t)
		digest := "sha256:" + strings.Repeat("ef", 32)
		env := newABPrefetchEnv(t, []*httptest.Server{good, corrupt}, digest, func(c *config.Config) {
			c.ChunkedDownloadFastPerSource = intPtr(1)
			c.ChunkedDownloadConcurrency = intPtr(2)
			c.ChunkedDownloadMaxConcurrency = intPtr(2)
		})
		r := env.request()
		// 模拟 manifest 请求响应返回后其 context 已取消（旧实现 guard 用 run.r.Context 会永远失败）
		rCtx, cancel := context.WithCancel(context.Background())
		r = r.WithContext(rCtx)
		cancel()
		eff := env.eff(r)
		env.s.prefetchOneBlob(context.Background(), r, env.name, digest, eff, env.disk)
		e, err := env.disk.Open(env.key)
		if err != nil {
			t.Fatalf("manifest ctx 取消后 B 仍应完成 guard 对账并写缓存: %v\n%s", err, env.logBuf.String())
		}
		rc, serr := e.Section(0, -1)
		if serr != nil {
			t.Fatalf("读取缓存失败: %v", serr)
		}
		buf := new(bytes.Buffer)
		_, _ = buf.ReadFrom(rc)
		_ = rc.Close()
		got := buf.Bytes()
		_ = e.Close()
		if len(got) != len(data) || !bytes.Equal(got, data) {
			diff := -1
			for i := 0; i < len(got) && i < len(data); i++ {
				if got[i] != data[i] {
					diff = i
					break
				}
			}
			t.Fatalf("guard 对账失败后应换源得到完整正确内容: got=%d want=%d firstDiff=%d\n%s",
				len(got), len(data), diff, env.logBuf.String())
		}
		usedCorrupt := false
		for _, rng := range corruptU.seenRequests() {
			if s, e := parseBytesRange(rng, len(data)); s >= 0 && e-s+1 > 64<<10 {
				usedCorrupt = true
				break
			}
		}
		if !usedCorrupt {
			t.Fatalf("坏源应至少收到一次真实分片 Range 以触发 guard 对账: %v", corruptU.seenRequests())
		}
		if !strings.Contains(env.logBuf.String(), "跨源对账不一致") {
			t.Fatalf("应记录 guard 对账不一致并换源\n%s", env.logBuf.String())
		}
		if strings.Contains(env.logBuf.String(), "跨源 guard 不可用") {
			t.Fatalf("manifest ctx 取消不应导致 guard 不可用\n%s", env.logBuf.String())
		}
	})
	t.Run("source_exclusive_false_on_multi_source_digest_mismatch", func(t *testing.T) {
		abTestReset(t)
		good := blobPattern(4 << 20)
		poison := blobPattern(4 << 20)
		for i := range poison {
			poison[i] ^= 0x5a
		}
		digest := realDigestOf(good) // 目标期望 good，但所有源返回 poison -> 摘要不符
		u1 := &abRangeServer{data: poison}
		u2 := &abRangeServer{data: poison}
		s1 := u1.start(t)
		s2 := u2.start(t)
		env := newABPrefetchEnv(t, []*httptest.Server{s1, s2}, digest, func(c *config.Config) {
			c.ChunkedDownloadMinSize = bytesPtr(1 << 20)
		})
		env.s.blobDigestVerify = nil // 生产默认真实 sha256 强校验
		r := env.request()
		eff := env.eff(r)
		env.s.prefetchOneBlob(context.Background(), r, env.name, digest, eff, env.disk)
		if _, err := env.disk.Open(env.key); err == nil {
			t.Fatal("摘要不符的毒内容绝不能写入缓存")
		}
		log := env.logBuf.String()
		if !strings.Contains(log, "non_exclusive_source") {
			t.Fatalf("多源分片结果 SourceExclusive 必须为 false（摘要不符走 non_exclusive_source，不熔断单一候选）\n%s", log)
		}
		for _, srv := range []string{s1.URL, s2.URL} {
			if env.s.speed.stateAt(candidateSpeedKey(srv+"/"+env.target), time.Now(), eff).breaker {
				t.Errorf("多源分片结果摘要不符不得熔断单一候选 %s", srv)
			}
		}
	})
	t.Run("b_race_respects_multi_source_shard_switch", func(t *testing.T) {
		abTestReset(t)
		data := blobPattern(4 << 20)
		u1 := &abRangeServer{data: data}
		u2 := &abRangeServer{data: data}
		s1 := u1.start(t)
		s2 := u2.start(t)
		digest := "sha256:" + strings.Repeat("12", 32)
		env := newABPrefetchEnv(t, []*httptest.Server{s1, s2}, digest, func(c *config.Config) {
			c.ChunkedDownloadMultiSourceShard = boolPtr(false)
			c.ChunkedDownloadRaceStrategyAEnabled = boolPtr(true)
		})
		r := env.request()
		eff := env.eff(r)
		env.s.prefetchOneBlob(context.Background(), r, env.name, digest, eff, env.disk)
		e, err := env.disk.Open(env.key)
		if err != nil {
			t.Fatalf("B 预取应成功: %v\n%s", err, env.logBuf.String())
		}
		_ = e.Close()
		if strings.Contains(env.logBuf.String(), "竞速策略A") {
			t.Fatalf("multi-source-shard=false 时 B 不得启用竞速策略A\n%s", env.logBuf.String())
		}
	})
}

// TestABHitchhikePromoteBRealDataPlane（问题 4）：B 预取在途时客户端搭车：真实数据面
// 升级为 A（level A/quotaKindA/activeA/B 门禁统计/注销 preemptor），客户端拿到完整内容。
func TestABHitchhikePromoteBRealDataPlane(t *testing.T) {
	abTestReset(t)
	data := blobPattern(6 << 20)
	digest := "sha256:" + strings.Repeat("34", 32)
	srvU := &abRangeServer{data: data}
	srvU.fn = func(w http.ResponseWriter, r *http.Request, start, end int64) bool {
		body := data[start : end+1]
		contentRange := fmt.Sprintf("bytes %d-%d/%d", start, end, len(data))
		status := http.StatusPartialContent
		if r.Header.Get("Range") == "" {
			body = data
			status = http.StatusOK
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Docker-Content-Digest", digest)
		w.Header().Set("Accept-Ranges", "bytes")
		if status == http.StatusPartialContent {
			w.Header().Set("Content-Range", contentRange)
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		w.WriteHeader(status)
		fl, _ := w.(http.Flusher)
		for off := 0; off < len(body); off += 64 << 10 {
			if r.Context().Err() != nil {
				return true
			}
			n := 64 << 10
			if n > len(body)-off {
				n = len(body) - off
			}
			if _, err := w.Write(body[off : off+n]); err != nil {
				return true
			}
			if fl != nil {
				fl.Flush()
			}
			time.Sleep(20 * time.Millisecond)
		}
		return true
	}
	srv := srvU.start(t)
	env := newABPrefetchEnv(t, []*httptest.Server{srv}, digest, nil)
	r := env.request()
	eff := env.eff(r)
	prefetchDone := make(chan struct{})
	go func() {
		defer close(prefetchDone)
		env.s.prefetchOneBlob(context.Background(), r, env.name, digest, eff, env.disk)
	}()
	// 等 B 引擎启动（usedB>0）确保 promote hook 已登记
	deadline := time.Now().Add(5 * time.Second)
	for {
		if ChunkQuotaSnapshot().usedB > 0 && env.s.prefetchHubOrInit().lookup(env.key) != nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("等待 B 引擎启动超时\n%s", env.logBuf.String())
		}
		time.Sleep(2 * time.Millisecond)
	}
	clientReq := prefetchBlobTestRequest(env.name, digest)
	rec := httptest.NewRecorder()
	clientDone := make(chan struct{})
	go func() {
		defer close(clientDone)
		env.s.ServeHTTP(rec, clientReq)
	}()
	// 轮询观察真实升级：activeA 出现、activeB 归零、preemptor 注销
	sawActiveA := false
	sawActiveBZero := false
	sawPreemptorGone := false
	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if chunkLevelMgr.activeACount() > 0 && chunkLevelMgr.ownerLevel(env.key) == levelA {
			sawActiveA = true
		}
		if sawActiveA && chunkLevelMgr.activeBCount() == 0 {
			sawActiveBZero = true
		}
		if sawActiveA && chunkQuota.preemptorCount() == 0 {
			sawPreemptorGone = true
		}
		select {
		case <-clientDone:
			goto clientFinished
		default:
		}
		time.Sleep(2 * time.Millisecond)
	}
clientFinished:
	<-clientDone
	<-prefetchDone
	body := rec.Body.Bytes()
	if len(body) != len(data) || !bytes.Equal(body, data) {
		t.Fatalf("搭车客户端应收到完整内容: got=%d want=%d status=%d", len(body), len(data), rec.Code)
	}
	logs := env.logBuf.String()
	if !strings.Contains(logs, "提升为 A 级") && !strings.Contains(logs, "A级目标已登记") {
		t.Fatalf("应记录真实 B→A 升级\n%s", logs)
	}
	if !sawActiveA || !sawActiveBZero || !sawPreemptorGone {
		t.Fatalf("搭车升级真实数据面状态不完整: activeA=%v activeB0=%v preemptorGone=%v\n%s",
			sawActiveA, sawActiveBZero, sawPreemptorGone, logs)
	}
	if q := ChunkQuotaSnapshot(); q.used != 0 || q.usedA != 0 || q.usedB != 0 {
		t.Fatalf("完成后账本应归零: %+v", q)
	}
	if chunkLevelMgr.activeBCount() != 0 || chunkLevelMgr.activeACount() != 0 || chunkQuota.preemptorCount() != 0 {
		t.Fatalf("完成后状态应清理: activeA=%d activeB=%d preemptors=%d",
			chunkLevelMgr.activeACount(), chunkLevelMgr.activeBCount(), chunkQuota.preemptorCount())
	}
}

// TestABOwnershipATakeoverStopsOldBNoDoubleWrite（问题 4）：A claim 同 key B 属主时旧 B
// 被真实停止（关闭连接、不 finalize/不写缓存），A 接管后正常下载，绝不双写。
func TestABOwnershipATakeoverStopsOldBNoDoubleWrite(t *testing.T) {
	abTestReset(t)
	data := blobPattern(6 << 20)
	digest := "sha256:" + strings.Repeat("56", 32)
	var canceledB atomic.Int32
	srvU := &abRangeServer{data: data}
	srvU.fn = func(w http.ResponseWriter, r *http.Request, start, end int64) bool {
		body := data[start : end+1]
		contentRange := fmt.Sprintf("bytes %d-%d/%d", start, end, len(data))
		status := http.StatusPartialContent
		if r.Header.Get("Range") == "" {
			body = data
			status = http.StatusOK
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Docker-Content-Digest", digest)
		w.Header().Set("Accept-Ranges", "bytes")
		if status == http.StatusPartialContent {
			w.Header().Set("Content-Range", contentRange)
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		w.WriteHeader(status)
		fl, _ := w.(http.Flusher)
		for off := 0; off < len(body); off += 64 << 10 {
			if r.Context().Err() != nil {
				canceledB.Add(1)
				return true
			}
			n := 64 << 10
			if n > len(body)-off {
				n = len(body) - off
			}
			if _, err := w.Write(body[off : off+n]); err != nil {
				canceledB.Add(1)
				return true
			}
			if fl != nil {
				fl.Flush()
			}
			time.Sleep(25 * time.Millisecond)
		}
		return true
	}
	srv := srvU.start(t)
	env := newABPrefetchEnv(t, []*httptest.Server{srv}, digest, nil)
	r := env.request()
	eff := env.eff(r)
	prefetchDone := make(chan struct{})
	go func() {
		defer close(prefetchDone)
		env.s.prefetchOneBlob(context.Background(), r, env.name, digest, eff, env.disk)
	}()
	deadline := time.Now().Add(5 * time.Second)
	for {
		if ChunkQuotaSnapshot().usedB > 0 && chunkLevelMgr.ownerLevel(env.key) == levelB {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("等待 B 引擎启动超时\n%s", env.logBuf.String())
		}
		time.Sleep(2 * time.Millisecond)
	}
	// 构造 A 请求（同 key）直接 merge 接管
	effA := eff
	reqA := httptest.NewRequest(http.MethodGet, "http://"+hostDockerRegistry+"/"+env.target, nil)
	candsA := ExpandCandidates(effA.URLRedirect, NewRequestVars(reqA, env.target), effA)
	runA := newChunkDownloadRun(env.s, reqA, candsA[0], candsA, effA, dockerLogInfo{},
		dockerLogSourceClient, env.target, nil, 0, int64(len(data)-1), int64(len(data)), 4, 4, false)
	if got := runA.abKeyOrDefault(); got != env.key {
		t.Fatalf("A/B 缓存键口径不一致: A=%s B=%s", got, env.key)
	}
	var outMu sync.Mutex
	var gotA bytes.Buffer
	aDone := make(chan error, 1)
	go func() {
		aDone <- runA.merge(func(p []byte) {
			outMu.Lock()
			gotA.Write(p)
			outMu.Unlock()
		}, func() bool { return false }, func(time.Time, int) {})
	}()
	select {
	case <-prefetchDone:
	case <-time.After(5 * time.Second):
		t.Fatal("A 接管后旧 B 未及时停止退出")
	}
	select {
	case err := <-aDone:
		if err != nil {
			t.Fatalf("A 接管后下载失败: %v\n%s", err, env.logBuf.String())
		}
	case <-time.After(20 * time.Second):
		t.Fatal("A 接管后未完成")
	}
	outMu.Lock()
	bodyA := append([]byte(nil), gotA.Bytes()...)
	outMu.Unlock()
	if len(bodyA) != len(data) || !bytes.Equal(bodyA, data) {
		t.Fatalf("A 接管内容不一致: got=%d want=%d", len(bodyA), len(data))
	}
	if _, err := env.disk.Open(env.key); err == nil {
		t.Fatal("旧 B 被 A 接管停止后不得 finalize/写缓存")
	}
	if q := ChunkQuotaSnapshot(); q.used != 0 {
		t.Fatalf("接管完成后账本应归零: %+v", q)
	}
	if chunkLevelMgr.activeBCount() != 0 || chunkQuota.preemptorCount() != 0 || chunkLevelMgr.ownerLevel(env.key) != levelNone {
		t.Fatalf("接管后归属/回调应清理: activeB=%d preemptors=%d owner=%v",
			chunkLevelMgr.activeBCount(), chunkQuota.preemptorCount(), chunkLevelMgr.ownerLevel(env.key))
	}
	if canceledB.Load() == 0 {
		t.Fatalf("旧 B 的真实上游连接应被停止取消\n%s", env.logBuf.String())
	}
	if strings.Contains(env.logBuf.String(), "预取 blob 回源失败") {
		t.Fatalf("旧 B 被 A 接管应按正常让路跳过，不得计预取失败\n%s", env.logBuf.String())
	}
}

// TestABFirstGateProgressDuringRaceAndConcurrentLaterShard（问题 11）：首片 256KB 闸门在
// 竞速读取前缀过程中按已收字节推进，不等竞速读满 5% 门槛；只阻塞后续分片（shardIndex>0），
// 首片自身其余块正常放行；闸门打开后后续分片立即并发启动。
func TestABFirstGateProgressDuringRaceAndConcurrentLaterShard(t *testing.T) {
	abTestReset(t)
	const shardSize = 8 << 20
	const total = 2 * shardSize
	const gateBytes = 256 << 10
	data := blobPattern(total)
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseAll := func() { releaseOnce.Do(func() { close(release) }) }
	defer releaseAll()
	secondShardSeen := make(chan struct{})
	var secondOnce sync.Once
	var u = &abRangeServer{data: data}
	u.fn = func(w http.ResponseWriter, r *http.Request, start, end int64) bool {
		// 仅拦截首片首块（0 起始）的竞速大 Range 请求：先写 320KB（>256KB 闸门、<5% 门槛
		// 419KB）后暂停，验证闸门在竞速前缀推进中放行后续分片。
		body := data[start : end+1]
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		w.WriteHeader(http.StatusPartialContent)
		fl, _ := w.(http.Flusher)
		if start == 0 && end == int64(shardSize-1) {
			pauseAt := int64(320 << 10)
			for off := int64(0); off < pauseAt; off += 64 << 10 {
				if _, err := w.Write(body[off : off+(64<<10)]); err != nil {
					return true
				}
				if fl != nil {
					fl.Flush()
				}
			}
			select {
			case <-release:
			case <-r.Context().Done():
				return true
			}
			if _, err := w.Write(body[pauseAt:]); err != nil {
				return true
			}
			if fl != nil {
				fl.Flush()
			}
			return true
		}
		if start >= int64(shardSize) {
			secondOnce.Do(func() { close(secondShardSeen) })
		}
		for off := int64(0); off < int64(len(body)); off += 64 << 10 {
			if r.Context().Err() != nil {
				return true
			}
			n := int64(64 << 10)
			if off+n > int64(len(body)) {
				n = int64(len(body)) - off
			}
			if _, err := w.Write(body[off : off+n]); err != nil {
				return true
			}
			if fl != nil {
				fl.Flush()
			}
		}
		return true
	}
	srv := u.start(t)
	srv2 := u.start(t)
	eff := abTestEff(func(o *config.Options) {
		o.ChunkedDownloadShardSize = shardSize
		o.ChunkedDownloadFirstShardSize = shardSize
		o.ChunkedDownloadFirstRaceGateBytes = gateBytes
		o.ChunkedDownloadFirstRaceGateTimeout = 10 * time.Second
		o.ChunkedDownloadVerifyEnabled = false
		o.ChunkedDownloadTailRaceEnabled = false
		o.ChunkedDownloadASlowResliceEnabled = false
		o.ChunkedDownloadRaceStrategyAEnabled = true
		o.ChunkedDownloadRaceSources = 2
		o.ChunkedDownloadRaceStrategyARatio = 0.05
		o.ChunkedDownloadBlockSize = shardSize
		o.ChunkedDownloadConcurrency = 2
		o.ChunkedDownloadMaxConcurrency = 2
		o.ChunkedDownloadPerSource = 2
		o.ChunkedDownloadFastPerSource = 2
	})
	run, _, logBuf := abTestRunWithServers(t, total, eff, srv, srv2)
	var outMu sync.Mutex
	var got bytes.Buffer
	done := make(chan error, 1)
	go func() {
		done <- run.merge(func(p []byte) {
			outMu.Lock()
			got.Write(p)
			outMu.Unlock()
		}, func() bool { return false }, func(time.Time, int) {})
	}()
	// 5% 门槛约 419431 字节；首片竞速在 320KB 处被暂停（未达门槛），闸门应在 256KB 打开
	// 并让第二个分片（start>=8MB）立即并发启动。
	select {
	case <-secondShardSeen:
	case <-time.After(4 * time.Second):
		releaseAll()
		run.abortAll("timeout")
		<-done
		t.Fatalf("首片闸门未在竞速前缀过程中按 256KB 放行后续分片\n%s", logBuf.String())
	}
	run.mu.Lock()
	gateOpen := run.ab.firstGateOpen
	gateReason := run.ab.firstGateReason
	gateSeen := run.ab.firstGateSeen
	run.mu.Unlock()
	if !gateOpen || gateReason != "threshold" {
		t.Fatalf("闸门应按 threshold 放行: open=%v reason=%q", gateOpen, gateReason)
	}
	if gateSeen < gateBytes {
		t.Fatalf("闸门进度应 >=256KB，得到 %d", gateSeen)
	}
	releaseAll()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("闸门放行后下载失败: %v\n%s", err, logBuf.String())
		}
	case <-time.After(40 * time.Second):
		run.abortAll("timeout")
		t.Fatal("下载未完成")
	}
	outMu.Lock()
	body := append([]byte(nil), got.Bytes()...)
	outMu.Unlock()
	if len(body) != len(data) || !bytes.Equal(body, data) {
		t.Fatalf("内容不一致: got=%d want=%d", len(body), len(data))
	}
	if !strings.Contains(logBuf.String(), "首片竞速放行") {
		t.Fatalf("应记录首片闸门放行\n%s", logBuf.String())
	}
	if q := ChunkQuotaSnapshot(); q.used != 0 {
		t.Fatalf("完成后账本应归零: %+v", q)
	}
}

// TestABFirstGateMultiBlockShardRealDataplane：首片多块场景下，闸门关闭时首片其余块可继续
// 拉取，但后续分片被阻塞；竞速前缀读到 256KB 后闸门打开，后续分片立即并发启动。
func TestABFirstGateMultiBlockShardRealDataplane(t *testing.T) {
	abTestReset(t)
	const shardSize = 8 << 20
	const total = 2 * shardSize
	const blockSize = 4 << 20
	const gateBytes = 256 << 10
	data := blobPattern(total)
	firstBlockEnd := int64(blockSize - 1)
	step1 := make(chan struct{})
	step2 := make(chan struct{})
	otherRelease := make(chan struct{})
	var step1Once, step2Once, otherOnceRel sync.Once
	releaseStep1 := func() { step1Once.Do(func() { close(step1) }) }
	releaseStep2 := func() { step2Once.Do(func() { close(step2) }) }
	releaseOther := func() { otherOnceRel.Do(func() { close(otherRelease) }) }
	defer releaseStep1()
	defer releaseStep2()
	defer releaseOther()
	firstPaused := make(chan struct{}, 4)
	otherSeen := make(chan struct{})
	var otherOnce sync.Once
	var shard1Req atomic.Int32
	var shard0OtherReq atomic.Int32
	fn := func(w http.ResponseWriter, r *http.Request, start, end int64) bool {
		// 首片首块（竞速大 Range）：先写 128KB（<256KB 闸门、<5% 门槛）后暂停
		if start == 0 && end == firstBlockEnd {
			body := data[start : end+1]
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
			w.Header().Set("Content-Length", strconv.Itoa(len(body)))
			w.WriteHeader(http.StatusPartialContent)
			fl, _ := w.(http.Flusher)
			for off := int64(0); off < 128<<10; off += 64 << 10 {
				if _, err := w.Write(body[off : off+(64<<10)]); err != nil {
					return true
				}
				if fl != nil {
					fl.Flush()
				}
			}
			firstPaused <- struct{}{}
			select {
			case <-step1:
			case <-r.Context().Done():
				return true
			}
			// 再写 192KB 到 320KB：越过 256KB 闸门但仍在 5% 门槛（419431）前暂停
			for off := int64(128 << 10); off < 320<<10; off += 64 << 10 {
				if _, err := w.Write(body[off : off+(64<<10)]); err != nil {
					return true
				}
				if fl != nil {
					fl.Flush()
				}
			}
			select {
			case <-step2:
			case <-r.Context().Done():
				return true
			}
			if _, err := w.Write(body[320<<10:]); err != nil {
				return true
			}
			if fl != nil {
				fl.Flush()
			}
			return true
		}
		// 首片其余块（blockSize..shardSize-1）：先写 64KB（<256KB 闸门）后暂停，
		// 验证闸门关闭时首片其余块可继续拉取，但不会因它写满 256KB 提前放行后续分片。
		if start == blockSize && end == int64(shardSize-1) {
			body := data[start : end+1]
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
			w.Header().Set("Content-Length", strconv.Itoa(len(body)))
			w.WriteHeader(http.StatusPartialContent)
			fl, _ := w.(http.Flusher)
			if _, err := w.Write(body[:64<<10]); err != nil {
				return true
			}
			if fl != nil {
				fl.Flush()
			}
			shard0OtherReq.Add(1)
			otherOnce.Do(func() { close(otherSeen) })
			select {
			case <-otherRelease:
			case <-r.Context().Done():
				return true
			}
			if _, err := w.Write(body[64<<10:]); err != nil {
				return true
			}
			if fl != nil {
				fl.Flush()
			}
			return true
		}
		if start >= shardSize {
			shard1Req.Add(1)
		} else if start > 0 && end < shardSize {
			shard0OtherReq.Add(1)
			otherOnce.Do(func() { close(otherSeen) })
		}
		return false
	}
	u1 := &abRangeServer{data: data, fn: fn}
	u2 := &abRangeServer{data: data, fn: fn}
	srv1 := u1.start(t)
	srv2 := u2.start(t)
	eff := abTestEff(func(o *config.Options) {
		o.ChunkedDownloadShardSize = shardSize
		o.ChunkedDownloadFirstShardSize = shardSize
		o.ChunkedDownloadBlockSize = blockSize
		o.ChunkedDownloadFirstRaceGateBytes = gateBytes
		o.ChunkedDownloadFirstRaceGateTimeout = 10 * time.Second
		o.ChunkedDownloadVerifyEnabled = false
		o.ChunkedDownloadTailRaceEnabled = false
		o.ChunkedDownloadASlowResliceEnabled = false
		o.ChunkedDownloadRaceStrategyAEnabled = true
		o.ChunkedDownloadRaceSources = 2
		o.ChunkedDownloadRaceStrategyARatio = 0.05
		o.ChunkedDownloadConcurrency = 4
		o.ChunkedDownloadMaxConcurrency = 4
		o.ChunkedDownloadPerSource = 2
		o.ChunkedDownloadFastPerSource = 2
		o.ChunkedDownloadMaxSources = 3
	})
	run, _, logBuf := abTestRunWithServers(t, total, eff, srv1, srv2)
	// 首片应切成多块（两个 4MB 块）
	if len(run.tasks) < 2 || run.tasks[0].end != firstBlockEnd || run.tasks[1].shardIndex != 0 {
		t.Fatalf("首片应为多块场景，tasks=%d first=%v", len(run.tasks), run.tasks[0])
	}
	var gotMu sync.Mutex
	var got bytes.Buffer
	done := make(chan error, 1)
	go func() {
		done <- run.merge(func(p []byte) {
			gotMu.Lock()
			got.Write(p)
			gotMu.Unlock()
		}, func() bool { return false }, func(time.Time, int) {})
	}()
	// 主路 + 备份两路竞速首块均暂停在 128KB（闸门关闭）
	for i := 0; i < 2; i++ {
		select {
		case <-firstPaused:
		case <-time.After(4 * time.Second):
			run.abortAll("timeout")
			<-done
			t.Fatalf("等待两路首块竞速暂停超时\n%s", logBuf.String())
		}
	}
	// 闸门关闭期间：首片其余块必须能被继续拉取，后续分片必须被阻塞
	select {
	case <-otherSeen:
	case <-time.After(4 * time.Second):
		run.abortAll("timeout")
		<-done
		t.Fatalf("闸门关闭时首片其余块未被拉取\n%s", logBuf.String())
	}
	run.mu.Lock()
	gateClosed := !run.ab.firstGateOpen
	run.mu.Unlock()
	if !gateClosed {
		run.abortAll("timeout")
		<-done
		t.Fatalf("首片仅 128KB 时闸门不应打开\n%s", logBuf.String())
	}
	if n := shard1Req.Load(); n != 0 {
		run.abortAll("timeout")
		<-done
		t.Fatalf("闸门关闭时后续分片不应发起请求，实际 %d 次\n%s", n, logBuf.String())
	}
	if shard0OtherReq.Load() == 0 {
		t.Fatal("首片其余块应已发起真实 Range 请求")
	}
	// 推进到 320KB（>256KB 闸门，<419KB 竞速门槛）：后续分片应立即并发启动
	releaseStep1()
	deadline := time.After(5 * time.Second)
	for {
		if shard1Req.Load() > 0 {
			break
		}
		select {
		case <-deadline:
			run.abortAll("timeout")
			<-done
			t.Fatalf("首片前缀越过 256KB 后后续分片未并发启动\n%s", logBuf.String())
		case <-time.After(5 * time.Millisecond):
		}
	}
	run.mu.Lock()
	gateOpen := run.ab.firstGateOpen
	gateReason := run.ab.firstGateReason
	gateSeen := run.ab.firstGateSeen
	run.mu.Unlock()
	if !gateOpen || gateReason != "threshold" {
		run.abortAll("timeout")
		<-done
		t.Fatalf("闸门应按 threshold 在 256KB 放行: open=%v reason=%q seen=%d", gateOpen, gateReason, gateSeen)
	}
	if gateSeen < gateBytes {
		run.abortAll("timeout")
		<-done
		t.Fatalf("闸门进度应 >=256KB，得到 %d", gateSeen)
	}
	releaseOther()
	releaseStep2()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("下载失败: %v\n%s", err, logBuf.String())
		}
	case <-time.After(40 * time.Second):
		run.abortAll("timeout")
		t.Fatal("下载未完成")
	}
	gotMu.Lock()
	body := append([]byte(nil), got.Bytes()...)
	gotMu.Unlock()
	if len(body) != len(data) || !bytes.Equal(body, data) {
		t.Fatalf("内容不一致: got=%d want=%d", len(body), len(data))
	}
	if !strings.Contains(logBuf.String(), "首片竞速放行") {
		t.Fatalf("应记录首片闸门放行\n%s", logBuf.String())
	}
	if q := ChunkQuotaSnapshot(); q.used != 0 {
		t.Fatalf("完成后账本应归零: %+v", q)
	}
}

// TestABResliceTriggeredByRealDownload（问题 10）：真实下载数据面（takeBlock/appendBlock/
// 周期采样）触发 A 卡顿再分片：默认公平份额归一化（normalize=true，单路等价字面
// 0.60×v_avg）、3 样本/窗口、5s 预估、原片止于第二新片起点、合并后逐字节一致。
// 上游先快后慢（客户端快速消费、游标真正空等慢分片上游），避免把「客户端在消费缓冲」
// 误判成上游慢。
func TestABResliceTriggeredByRealDownload(t *testing.T) {
	abTestReset(t)
	const total = 24 << 20
	data := blobPattern(total)
	var fastAgain atomic.Bool
	started := time.Now()
	srvU := &abRangeServer{data: data}
	srvU.fn = func(w http.ResponseWriter, r *http.Request, start, end int64) bool {
		abWriteThrottledRange(w, r, data, start, end, func() time.Duration {
			if fastAgain.Load() {
				return 0
			}
			if time.Since(started) < 700*time.Millisecond {
				return 10 * time.Millisecond // 初始快阶段：产生 >=3 个高速样本
			}
			return 150 * time.Millisecond // 慢阶段：客户端快速消费，游标空等慢分片上游
		})
		return true
	}
	srv := srvU.start(t)
	eff := abTestEff(func(o *config.Options) {
		o.ChunkedDownloadVerifyEnabled = false
		o.ChunkedDownloadTailRaceEnabled = false
		o.ChunkedDownloadRaceStrategyAEnabled = false
		o.ChunkedDownloadASlowResliceEnabled = true
		o.ChunkedDownloadASlowShareNormalize = true // 默认公平份额口径
		o.ChunkedDownloadASlowRatio = 0.60
		o.ChunkedDownloadAvgWindow = 200 * time.Millisecond
		o.ChunkedDownloadAvgSamples = 3
		o.ChunkedDownloadMaxReslice = 1
		o.ChunkedDownloadResliceMinInterval = 10 * time.Millisecond
		o.ChunkedDownloadShardSize = 3 << 20
		o.ChunkedDownloadFirstShardSize = 3 << 20
		o.ChunkedDownloadBlockSize = 512 << 10
		o.ChunkedDownloadConcurrency = 1
		o.ChunkedDownloadMaxConcurrency = 1
		o.ChunkedDownloadPerSource = 2
		o.ChunkedDownloadFastPerSource = 2
	})
	run, _, logBuf := abTestRunWithServers(t, total, eff, srv)
	var outMu sync.Mutex
	var got bytes.Buffer
	var slowEntered atomic.Int64
	writeFn := func(p []byte) {
		outMu.Lock()
		got.Write(p)
		outMu.Unlock()
		run.mu.Lock()
		resliced := run.ab.resliceCount > 0
		run.mu.Unlock()
		if resliced {
			if slowEntered.CompareAndSwap(0, time.Now().UnixNano()) {
				fastAgain.Store(true) // 已触发再分片：解除上游节流快速收尾
			}
			return
		}
	}
	done := make(chan error, 1)
	go func() {
		done <- run.merge(writeFn, func() bool { return false }, func(time.Time, int) {})
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("实时下载触发再分片失败: %v\n%s", err, logBuf.String())
		}
	case <-time.After(20 * time.Second):
		run.abortAll("timeout")
		t.Fatal("实时下载触发再分片超时")
	}
	outMu.Lock()
	body := append([]byte(nil), got.Bytes()...)
	outMu.Unlock()
	if len(body) != len(data) || !bytes.Equal(body, data) {
		t.Fatalf("再分片实时下载内容不一致: got=%d want=%d", len(body), len(data))
	}
	run.mu.Lock()
	resliceCount := run.ab.resliceCount
	resliced := false
	for _, sh := range run.ab.shards {
		if sh != nil && sh.resliced {
			resliced = true
			break
		}
	}
	run.mu.Unlock()
	if resliceCount == 0 {
		t.Fatalf("真实下载应触发至少一次再分片\n%s", logBuf.String())
	}
	if !resliced {
		t.Fatal("原分片应标记 resliced")
	}
	if !strings.Contains(logBuf.String(), "触发再分片") {
		t.Fatalf("应记录触发再分片\n%s", logBuf.String())
	}
	if q := waitChunkQuotaZero(t, 2*time.Second); q.used != 0 {
		t.Fatalf("完成后账本应归零: %+v", q)
	}
}

// TestABPrefetchWaitBGateWakeAndCancelCleanup（问题 13/14）：waitBGate 阻塞中的 B 预取
// 在门禁打开后自动续跑；ctx 取消时立即退出并清理意图，不请求不占票。
func TestABPrefetchWaitBGateWakeAndCancelCleanup(t *testing.T) {
	t.Run("wake_after_gate_open", func(t *testing.T) {
		abTestReset(t)
		data := blobPattern(2 << 20)
		digest := "sha256:" + strings.Repeat("88", 32)
		var hits atomic.Int32
		u := &abRangeServer{data: data}
		u.fn = func(w http.ResponseWriter, r *http.Request, start, end int64) bool {
			hits.Add(1)
			return false
		}
		srv := u.start(t)
		env := newABPrefetchEnv(t, []*httptest.Server{srv}, digest, func(c *config.Config) {
			c.ChunkedDownloadBShardEnabled = boolPtr(false)
			c.ChunkedDownloadSources = strPtr(config.ChunkedDownloadSourcesWinner)
		})
		chunkLevelMgr.setGateConfig(0.5, 0)
		id, _ := chunkLevelMgr.registerARun("a", 100)
		chunkLevelMgr.updateARun(id, 100, 0, true)
		if chunkLevelMgr.bGateOpen() {
			t.Fatal("门禁应关闭")
		}
		r := env.request()
		eff := env.eff(r)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		done := make(chan struct{})
		go func() {
			defer close(done)
			env.s.prefetchOneBlob(ctx, r, env.name, env.digest, eff, env.disk)
		}()
		deadline := time.Now().Add(2 * time.Second)
		for !chunkLevelMgr.bIntentPending(env.key) {
			if time.Now().After(deadline) {
				t.Fatalf("等待 B 意图登记超时\n%s", env.logBuf.String())
			}
			time.Sleep(2 * time.Millisecond)
		}
		time.Sleep(50 * time.Millisecond)
		if hits.Load() != 0 || ChunkQuotaSnapshot().used != 0 {
			t.Fatalf("门禁关闭等待期间不得请求/占票: hits=%d snap=%+v", hits.Load(), ChunkQuotaSnapshot())
		}
		// 开门唤醒 waitBGate，自动继续执行预取
		chunkLevelMgr.updateARun(id, 100, 100, true)
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("门禁打开后 waitBGate 未被唤醒续跑")
		}
		if hits.Load() == 0 {
			t.Fatal("门禁打开后应真正发起预取请求")
		}
		if _, err := env.disk.Open(env.key); err != nil {
			t.Fatalf("唤醒续跑后应写入缓存: %v", err)
		}
		if chunkLevelMgr.bIntentPending(env.key) || chunkLevelMgr.bQueueLen() != 0 {
			t.Fatal("完成/唤醒后意图应清理")
		}
	})
	t.Run("cancel_cleanup_while_waiting", func(t *testing.T) {
		abTestReset(t)
		data := blobPattern(2 << 20)
		digest := "sha256:" + strings.Repeat("99", 32)
		u := &abRangeServer{data: data}
		var hits atomic.Int32
		u.fn = func(w http.ResponseWriter, r *http.Request, start, end int64) bool {
			hits.Add(1)
			return false
		}
		srv := u.start(t)
		env := newABPrefetchEnv(t, []*httptest.Server{srv}, digest, func(c *config.Config) {
			c.ChunkedDownloadBShardEnabled = boolPtr(false)
			c.ChunkedDownloadSources = strPtr(config.ChunkedDownloadSourcesWinner)
		})
		chunkLevelMgr.setGateConfig(0.5, 0)
		id, _ := chunkLevelMgr.registerARun("a2", 100)
		chunkLevelMgr.updateARun(id, 100, 0, true)
		r := env.request()
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
		defer cancel()
		env.s.prefetchOneBlob(ctx, r, env.name, env.digest, env.eff(r), env.disk)
		if hits.Load() != 0 {
			t.Fatalf("门禁关闭取消不得发请求，hits=%d", hits.Load())
		}
		if chunkLevelMgr.bIntentPending(env.key) || chunkLevelMgr.bQueueLen() != 0 {
			t.Fatalf("ctx 取消后意图应清理: pending=%v queue=%d",
				chunkLevelMgr.bIntentPending(env.key), chunkLevelMgr.bQueueLen())
		}
		if q := ChunkQuotaSnapshot(); q.used != 0 {
			t.Fatalf("取消后不得占票: %+v", q)
		}
	})
}

// TestABPrefetchBIndependentContextsTimeout（问题 16）：B 两个 blob 各自独立超时/取消，
// 一个超时失败不影响另一个成功落盘，且不泄漏归属/票。
func TestABPrefetchBIndependentContextsTimeout(t *testing.T) {
	abTestReset(t)
	dataA := blobPattern(2 << 20)
	dataB := blobPattern(2 << 20)
	digestA := "sha256:" + strings.Repeat("ab", 32)
	digestB := "sha256:" + strings.Repeat("cd", 32)
	u := &abRangeServer{data: dataB}
	u.fn = func(w http.ResponseWriter, r *http.Request, start, end int64) bool {
		if strings.Contains(r.URL.Path, digestA) {
			select {
			case <-time.After(400 * time.Millisecond):
			case <-r.Context().Done():
				return true
			}
			body := dataA
			w.Header().Set("Content-Type", "application/octet-stream")
			w.Header().Set("Content-Length", strconv.Itoa(len(body)))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(body)
			return true
		}
		body := dataB
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(body)
		return true
	}
	srv := u.start(t)
	env := newABPrefetchEnv(t, []*httptest.Server{srv}, digestB, func(c *config.Config) {
		c.ChunkedDownloadBShardEnabled = boolPtr(false)
		c.ChunkedDownloadSources = strPtr(config.ChunkedDownloadSourcesWinner)
	})
	keyA := cache.Key(config.BuildMatchStr(hostDockerRegistry, "v2/"+env.name+"/blobs/"+digestA))
	rA := prefetchBlobTestRequest(env.name, digestA)
	rB := prefetchBlobTestRequest(env.name, digestB)
	effA := env.s.cfg.ResolveOptions(rA.Host, "v2/"+env.name+"/blobs/"+digestA, false)
	effB := env.s.cfg.ResolveOptions(rB.Host, "v2/"+env.name+"/blobs/"+digestB, false)
	ctxA, cancelA := context.WithTimeout(context.Background(), 80*time.Millisecond)
	defer cancelA()
	ctxB, cancelB := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelB()
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		env.s.prefetchOneBlob(ctxA, rA, env.name, digestA, effA, env.disk)
	}()
	go func() {
		defer wg.Done()
		env.s.prefetchOneBlob(ctxB, rB, env.name, digestB, effB, env.disk)
	}()
	wg.Wait()
	if _, err := env.disk.Open(keyA); err == nil {
		t.Fatal("超时的 blob A 不应写缓存")
	}
	e, err := env.disk.Open(env.key)
	if err != nil {
		t.Fatalf("独立上下文的 blob B 应成功写缓存: %v\n%s", err, env.logBuf.String())
	}
	if e.BodySize() != int64(len(dataB)) {
		t.Fatalf("blob B 缓存长度不符: %d vs %d", e.BodySize(), len(dataB))
	}
	_ = e.Close()
	if q := ChunkQuotaSnapshot(); q.used != 0 {
		t.Fatalf("完成后账本应归零: %+v", q)
	}
	if chunkLevelMgr.activeBCount() != 0 || chunkQuota.preemptorCount() != 0 {
		t.Fatalf("完成后 B 状态应清理: activeB=%d preemptors=%d",
			chunkLevelMgr.activeBCount(), chunkQuota.preemptorCount())
	}
}

// TestABSlowSourceSwitchedMidDownload：新 AB 引擎下慢源中途换源真实数据面用例：
// 一源先快后慢（首块前 64KB 全速、之后降到约 13KB/s）触发慢分片看门狗按偏移续拉换源，
// 内容逐字节正确、账本归零、健康源不被误伤。
func TestABSlowSourceSwitchedMidDownload(t *testing.T) {
	abTestReset(t)
	const total = 6 << 20
	data := blobPattern(total)
	fastU := &abRangeServer{data: data}
	slowU := &abRangeServer{data: data}
	slowU.fn = func(w http.ResponseWriter, r *http.Request, start, end int64) bool {
		rng := r.Header.Get("Range")
		body := data[start : end+1]
		if rng == "" {
			w.Header().Set("Content-Length", strconv.Itoa(len(body)))
			w.Header().Set("Accept-Ranges", "bytes")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(body)
			return true
		}
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		w.WriteHeader(http.StatusPartialContent)
		fl, _ := w.(http.Flusher)
		// guard / 预探测（<=128KB）快速返回，不影响能力判定
		if len(body) <= 128<<10 {
			_, _ = w.Write(body)
			if fl != nil {
				fl.Flush()
			}
			return true
		}
		// 先快后慢：前 64KB 全速，之后 4KB/300ms（约 13KB/s）
		if _, err := w.Write(body[:64<<10]); err != nil {
			return true
		}
		if fl != nil {
			fl.Flush()
		}
		for off := 64 << 10; off < len(body); off += 4 << 10 {
			select {
			case <-r.Context().Done():
				return true
			default:
			}
			end := off + 4<<10
			if end > len(body) {
				end = len(body)
			}
			if _, err := w.Write(body[off:end]); err != nil {
				return true
			}
			if fl != nil {
				fl.Flush()
			}
			select {
			case <-r.Context().Done():
				return true
			case <-time.After(300 * time.Millisecond):
			}
		}
		return true
	}
	fastSrv := fastU.start(t)
	slowSrv := slowU.start(t)
	eff := abTestEff(func(o *config.Options) {
		o.ChunkedDownloadVerifyEnabled = false
		o.ChunkedDownloadTailRaceEnabled = false
		o.ChunkedDownloadRaceStrategyAEnabled = false
		o.ChunkedDownloadASlowResliceEnabled = false
		o.ChunkedDownloadBlockSize = 512 << 10
		o.ChunkedDownloadShardSize = 3 << 20
		o.ChunkedDownloadFirstShardSize = 3 << 20
		o.ChunkedDownloadConcurrency = 2
		o.ChunkedDownloadMaxConcurrency = 2
		o.ChunkedDownloadPerSource = 1
		o.ChunkedDownloadFastPerSource = 1
		o.ChunkedDownloadMaxSources = 3
	})
	run, _, logBuf := abTestRunWithServers(t, total, eff, fastSrv, slowSrv)
	fastSrc := abFindSourceByURL(run, fastSrv.URL)
	slowSrc := abFindSourceByURL(run, slowSrv.URL)
	if fastSrc == nil || slowSrc == nil {
		t.Fatal("源池缺少源")
	}
	var gotMu sync.Mutex
	var got bytes.Buffer
	if err := run.merge(func(p []byte) {
		gotMu.Lock()
		got.Write(p)
		gotMu.Unlock()
	}, func() bool { return false }, func(time.Time, int) {}); err != nil {
		t.Fatalf("慢源中途换源应完整交付: %v\n%s", err, logBuf.String())
	}
	gotMu.Lock()
	body := append([]byte(nil), got.Bytes()...)
	gotMu.Unlock()
	if len(body) != len(data) || !bytes.Equal(body, data) {
		t.Fatalf("慢源换源后内容不一致: got=%d want=%d\n%s", len(body), len(data), logBuf.String())
	}
	log := logBuf.String()
	if !strings.Contains(log, "多源分片检测到慢源，按偏移续拉换源") {
		t.Fatalf("应记录慢分片按偏移续拉换源日志\n%s", log)
	}
	if strings.Contains(log, "分片下载失败") {
		t.Fatalf("换源不应演变成整条流失败\n%s", log)
	}
	run.mu.Lock()
	healthyBad := fastSrc.removed || fastSrc.failures > 0 || fastSrc.slowHits > 0
	slowSwitched := slowSrc.slowHits > 0 || (slowSrc.removed && slowSrc.removeReason == chunkSourceReasonSlowSource)
	run.mu.Unlock()
	if healthyBad {
		t.Fatalf("健康源被误伤: removed=%v failures=%d slowHits=%d\n%s",
			fastSrc.removed, fastSrc.failures, fastSrc.slowHits, log)
	}
	if !slowSwitched {
		t.Fatalf("慢源应被看门狗判慢并换源: slowHits=%d removed=%v reason=%q",
			slowSrc.slowHits, slowSrc.removed, slowSrc.removeReason)
	}
	if q := ChunkQuotaSnapshot(); q.used != 0 || q.usedA != 0 || q.usedB != 0 {
		t.Fatalf("完成后账本应归零: %+v", q)
	}
}
