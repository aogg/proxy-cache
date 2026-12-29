// ab_review_round3_test.go —— 第三轮 review 3 条高/中问题的回归测试：
//   - finalize 窗口搭车提升不得泄漏 activeA/firstAFast/门禁统计，含 abBeginMerge 报错
//     路径 hooks 已注册后被 promote 的清理；
//   - preOwner A 路径校验 owner runID/gen/level，被其它 A 抢走时正常让路跳过（不拉流/
//     不占 A 票/不写缓存/返回跳过而非失败）；
//   - 单流预取路径 claim 即绑定 promote/stop hooks：A 接管能停止旧 B、搭车提升真实
//     生效（activeB→activeA/登记 activeA）且收尾不泄漏。

package proxy

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"proxy-cache/config"
)

// round3WaitFor 轮询等待条件成立（独立超时，避免测试忙等死循环）。
func round3WaitFor(t *testing.T, timeout time.Duration, desc string, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !fn() {
		if time.Now().After(deadline) {
			t.Fatalf("等待条件超时: %s", desc)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// TestABPrefetchFinalizePromotionNoActiveALeak（问题 1）：finalize 期间客户端搭车触发
// promoteToA 不得登记无人清理的 activeA；release 后 activeA/activeB/owner 归零，首片
// 资格与 B 门禁统计恢复；abBeginMerge 报错路径 hooks 已注册后被 promote 也能清理。
func TestABPrefetchFinalizePromotionNoActiveALeak(t *testing.T) {
	t.Run("finalize_ridealong_promote", func(t *testing.T) {
		abTestReset(t)
		data := blobPattern(4 << 20)
		digest := "sha256:" + strings.Repeat("d3", 32)
		u := &abRangeServer{data: data}
		srv := u.start(t)
		env := newABPrefetchEnv(t, []*httptest.Server{srv}, digest, nil)
		verifyEntered := make(chan struct{})
		releaseVerify := make(chan struct{})
		var enterOnce sync.Once
		env.s.blobDigestVerify = func(body []byte, dgst string) (string, bool) {
			enterOnce.Do(func() { close(verifyEntered) })
			<-releaseVerify
			return "", true
		}
		r := env.request()
		eff := env.eff(r)
		prefetchDone := make(chan struct{})
		go func() {
			defer close(prefetchDone)
			env.s.prefetchOneBlob(context.Background(), r, env.name, digest, eff, env.disk)
		}()
		select {
		case <-verifyEntered:
		case <-time.After(10 * time.Second):
			t.Fatalf("等待 B finalize 摘要校验开始超时\n%s", env.logBuf.String())
		}
		if !strings.Contains(env.logBuf.String(), "B级目标已登记") {
			t.Fatalf("测试未进入 B 分片引擎路径\n%s", env.logBuf.String())
		}
		if got := chunkLevelMgr.activeACount(); got != 0 {
			t.Fatalf("finalize 前 activeA 应为 0，得到 %d", got)
		}
		if got := chunkLevelMgr.activeBCount(); got != 1 {
			t.Fatalf("finalize 期间 activeB 应保持 1，得到 %d", got)
		}
		before := chunkLevelMgr.ownerOf(env.key)
		if before == nil || before.level != levelB {
			t.Fatalf("finalize 期间 owner 应仍为 B 凭据: %+v", before)
		}
		// 模拟客户端搭车订阅：提升 owner 为 A（打中 finalize 窗口）。
		if !chunkLevelMgr.promoteToA(env.key) {
			t.Fatal("finalize 期间搭车提升应返回 changed=true")
		}
		if got := chunkLevelMgr.activeACount(); got != 0 {
			t.Fatalf("finalize 窗口搭车提升不得泄漏 activeA，得到 %d\n%s", got, env.logBuf.String())
		}
		if o := chunkLevelMgr.ownerOf(env.key); o == nil || o.runID != before.runID || o.level != levelA {
			t.Fatalf("提升后 owner 应仍同 runID 且 level=A: before=%+v after=%+v", before, o)
		}
		close(releaseVerify)
		select {
		case <-prefetchDone:
		case <-time.After(10 * time.Second):
			t.Fatal("放行 finalize 后预取未完成")
		}
		if got := chunkLevelMgr.activeACount(); got != 0 {
			t.Fatalf("预取收尾后 activeA 应归零，得到 %d", got)
		}
		if got := chunkLevelMgr.activeBCount(); got != 0 {
			t.Fatalf("预取收尾后 activeB 应归零，得到 %d", got)
		}
		if o := chunkLevelMgr.ownerOf(env.key); o != nil {
			t.Fatalf("预取收尾后 owner 应释放，得到 %+v", o)
		}
		if q := ChunkQuotaSnapshot(); q.used != 0 || q.usedA != 0 || q.usedB != 0 {
			t.Fatalf("预取收尾后账本应归零: %+v", q)
		}
		if e, err := env.disk.Open(env.key); err != nil {
			t.Fatalf("预取应写入缓存: %v\n%s", err, env.logBuf.String())
		} else {
			_ = e.Close()
		}
		// B 门禁统计恢复：无 activeA 时门禁立即打开、统计归零。
		chunkLevelMgr.setGateConfig(0.5, 0)
		snap := chunkLevelMgr.evalBGate(time.Now(), 0.5, 0)
		if snap.totalA != 0 || snap.progressedA != 0 || snap.downloadableA || !snap.open {
			t.Fatalf("门禁统计未恢复: %+v", snap)
		}
		// 首片资格复位：下一个真实 A 仍可获首片快速路径资格。
		id1, isFirst := chunkLevelMgr.registerARun("real-a-1", 4)
		if !isFirst {
			t.Fatal("finalize 提升泄漏后第一个真实 A 应仍获得首片资格")
		}
		chunkLevelMgr.removeARun(id1)
		if got := chunkLevelMgr.activeACount(); got != 0 {
			t.Fatalf("真实 A 注销后 activeA 应归零，得到 %d", got)
		}
		id2, isFirst2 := chunkLevelMgr.registerARun("real-a-2", 4)
		if !isFirst2 {
			t.Fatal("activeA 归零后首片资格必须复位（下一个 A 仍 isFirst=true）")
		}
		// B 门禁按 A 进度恢复统计：3/4 > 50% 应开门。
		chunkLevelMgr.updateARun(id2, 4, 3, true)
		if !chunkLevelMgr.bGateOpen() {
			t.Fatal("A 进度 3/4 时 B 门禁应打开（门禁统计被污染）")
		}
		chunkLevelMgr.removeARun(id2)
		if got := chunkLevelMgr.activeACount(); got != 0 {
			t.Fatalf("清理后 activeA 应为 0，得到 %d", got)
		}
	})

	t.Run("ab_error_path_hooks_registered_then_promote_cleaned", func(t *testing.T) {
		abTestReset(t)
		const total = 4 << 20
		data := blobPattern(total)
		u := &abRangeServer{data: data}
		srv := u.start(t)
		eff := abTestEff(func(o *config.Options) {
			o.ChunkedDownloadVerifyEnabled = false
			o.ChunkedDownloadTailRaceEnabled = false
			o.ChunkedDownloadRaceStrategyAEnabled = false
			o.ChunkedDownloadASlowResliceEnabled = false
			o.ChunkedDownloadConcurrency = 2
			o.ChunkedDownloadMaxConcurrency = 2
		})
		run, _, _ := abTestRunWithServers(t, total, eff, srv)
		chunkLevelMgr.setGateConfig(0.5, 0)
		gateAID, _ := chunkLevelMgr.registerARun("gate-a", 100)
		chunkLevelMgr.updateARun(gateAID, 100, 0, true)
		chunkLevelMgr.evalBGate(time.Now(), 0.5, 0)
		if chunkLevelMgr.bGateOpen() {
			t.Fatal("门禁应关闭以触发 abBeginMerge 报错路径")
		}
		key := "err-path-key"
		bOwner, err := claimBOwner(key)
		if err != nil {
			t.Fatalf("claimBOwner 失败: %v", err)
		}
		defer bOwner.release()
		run.setABLevel(levelB, key)
		run.setBPreclaim(bOwner)
		_, abErr := run.abBeginMerge(context.Background())
		if !errors.Is(abErr, errABGateClosed) {
			t.Fatalf("门禁关闭时 abBeginMerge 应返回 errABGateClosed，得到 %v", abErr)
		}
		if chunkLevelMgr.activeACount() != 1 {
			t.Fatalf("报错前应只有 gate A，得到 %d", chunkLevelMgr.activeACount())
		}
		// hooks 已在 claim 时注册：报错返回后、收尾清理前被搭车提升。
		if !chunkLevelMgr.promoteToA(key) {
			t.Fatal("报错路径搭车提升应生效")
		}
		if chunkLevelMgr.activeACount() != 2 {
			t.Fatalf("提升后 activeA 应有 gate A + 提升 A 两项，得到 %d", chunkLevelMgr.activeACount())
		}
		// 覆盖 merge 报错路径的 markABMergeDone + bOwner.release 清理。
		run.markABMergeDone()
		bOwner.release()
		if got := chunkLevelMgr.activeACount(); got != 1 {
			t.Fatalf("报错路径收尾后提升 A 应被清理，只剩 gate A，得到 %d", got)
		}
		if got := chunkLevelMgr.activeBCount(); got != 0 {
			t.Fatalf("报错路径收尾后 activeB 应为 0，得到 %d", got)
		}
		chunkLevelMgr.removeARun(gateAID)
		if got := chunkLevelMgr.activeACount(); got != 0 {
			t.Fatalf("全部清理后 activeA 应为 0，得到 %d", got)
		}
	})
}

// TestABPrefetchOwnerStolenYieldsConflict（问题 2）：B 预占 owner 被另一 A 抢走后，
// 原 B 预取按正常让路跳过（不并行拉流/不占 A 票/不写缓存/返回跳过而非失败）；
// 同时验证 prefetch_b 与 abBeginMerge preOwner A 分支的 owner runID/gen/level 校验。
func TestABPrefetchOwnerStealYieldsConflict(t *testing.T) {
	t.Run("full_prefetch_owner_stolen_yields_skip", func(t *testing.T) {
		abTestReset(t)
		const total = 4 << 20
		data := blobPattern(total)
		digest := "sha256:" + strings.Repeat("e1", 32)
		requestSeen := make(chan struct{}, 1)
		release := make(chan struct{})
		var hits atomic.Int32
		u := &abRangeServer{data: data}
		u.fn = func(w http.ResponseWriter, r *http.Request, start, end int64) bool {
			if hits.Add(1) == 1 {
				requestSeen <- struct{}{}
				<-release
			}
			return false
		}
		srv := u.start(t)
		env := newABPrefetchEnv(t, []*httptest.Server{srv}, digest, nil)
		r := env.request()
		eff := env.eff(r)
		prefetchDone := make(chan struct{})
		go func() {
			defer close(prefetchDone)
			env.s.prefetchOneBlob(context.Background(), r, env.name, digest, eff, env.disk)
		}()
		select {
		case <-requestSeen:
		case <-time.After(10 * time.Second):
			t.Fatalf("未观察到 B 预取首路请求\n%s", env.logBuf.String())
		}
		before := chunkLevelMgr.ownerOf(env.key)
		if before == nil || before.level != levelB {
			t.Fatalf("B 预取预占 owner 应为 B: %+v", before)
		}
		oldB := before.runID
		// 另一 A 抢走 owner（新 runID=Y）；claim 更新 owner 表后阻塞等待旧 B done。
		aID := chunkLevelMgr.allocRunID()
		claimDone := make(chan bool, 1)
		go func() {
			ok, _ := chunkLevelMgr.claimOwner(env.key, levelA, aID)
			claimDone <- ok
		}()
		round3WaitFor(t, 3*time.Second, "owner 转移给 A runID", func() bool {
			o := chunkLevelMgr.ownerOf(env.key)
			return o != nil && o.runID == aID && o.level == levelA
		})
		close(release)
		select {
		case <-prefetchDone:
		case <-time.After(10 * time.Second):
			t.Fatal("B 预取未在 owner 被抢后返回")
		}
		select {
		case ok := <-claimDone:
			if !ok {
				t.Fatal("旧 B 释放后 A 接管应成功")
			}
		case <-time.After(5 * time.Second):
			t.Fatal("A 接管应随旧 B 收尾返回")
		}
		if env.logBuf.Len() > 0 {
			log := env.logBuf.String()
			if strings.Contains(log, "预取 blob 回源失败") || strings.Contains(log, "预取分片回源失败") ||
				strings.Contains(log, "预取流式回源") && strings.Contains(log, "失败") {
				t.Fatalf("owner 被抢应正常让路跳过而非失败\n%s", log)
			}
		}
		if _, err := env.disk.Open(env.key); err == nil {
			t.Fatal("owner 被抢的旧 B 不得写入缓存")
		}
		if q := ChunkQuotaSnapshot(); q.used != 0 || q.usedA != 0 || q.usedB != 0 {
			t.Fatalf("owner 被抢的旧 B 不得占用票: %+v", q)
		}
		if got := chunkLevelMgr.activeACount(); got != 0 {
			t.Fatalf("旧 B 不得登记 activeA，得到 %d", got)
		}
		reqs := u.seenRequests()
		if len(reqs) != 1 {
			t.Fatalf("owner 被抢后旧 B 不得继续并行拉流，请求数=%d %v", len(reqs), reqs)
		}
		if reqs[0] != "" {
			t.Fatalf("旧 B 不得发起 Range 并行拉流，得到 %v", reqs)
		}
		_ = oldB
		chunkLevelMgr.releaseOwner(env.key, aID)
		chunkLevelMgr.unregisterOwnerHooks(aID)
	})

	t.Run("prefetch_b_and_ab_begin_merge_validate_owner", func(t *testing.T) {
		abTestReset(t)
		const total = 4 << 20
		data := blobPattern(total)
		digest := "sha256:" + strings.Repeat("e2", 32)
		u := &abRangeServer{data: data}
		srv := u.start(t)
		env := newABPrefetchEnv(t, []*httptest.Server{srv}, digest, nil)
		r := env.request()
		eff := env.eff(r)
		target := env.target
		candidates := ExpandCandidates(eff.URLRedirect, NewRequestVars(r, target), eff)
		if len(candidates) == 0 {
			t.Fatal("候选展开为空")
		}
		// 1) prefetch_b：bOwner 预占后 owner 被另一 A 抢走/已释放 → handled=true +
		//    errABOwnerConflict，不登记 activeA/不占票/不拉流/不写数据。
		bOwner, err := claimBOwner(env.key)
		if err != nil {
			t.Fatalf("claimBOwner 失败: %v", err)
		}
		chunkLevelMgr.releaseOwner(env.key, bOwner.runID)
		otherA := chunkLevelMgr.allocRunID()
		if ok, _ := chunkLevelMgr.claimOwner(env.key, levelA, otherA); !ok {
			t.Fatal("模拟另一 A 抢走 owner 失败")
		}
		ent := env.s.prefetchHubOrInit().register(env.key, eff.Rule, env.name, digest, env.s.log)
		res := &probeResult{
			status: http.StatusOK,
			header: http.Header{
				"Content-Length": {strconv.Itoa(total)},
				"Content-Type":   {"application/octet-stream"},
			},
			url: candidates[0].url,
			wd:  newProgressWatchdog(context.Background(), 0),
		}
		var writeCalls atomic.Int32
		handled, cerr := env.s.runPrefetchBlobChunkEngine(context.Background(), r, res, candidates,
			env.key, target, digest, dockerLogInfo{image: env.name, digest: digest}, eff, ent,
			func(p []byte) error { writeCalls.Add(1); return nil }, bOwner, nil)
		if !handled || !errors.Is(cerr, errABOwnerConflict) {
			t.Fatalf("prefetch_b 应返回 handled=true/errABOwnerConflict，得到 handled=%v err=%v", handled, cerr)
		}
		if writeCalls.Load() != 0 {
			t.Fatalf("owner 被抢时不得写预取数据，writeCalls=%d", writeCalls.Load())
		}
		if chunkLevelMgr.activeACount() != 0 {
			t.Fatalf("prefetch_b 冲突不得登记 activeA，得到 %d", chunkLevelMgr.activeACount())
		}
		if q := ChunkQuotaSnapshot(); q.used != 0 || q.usedA != 0 || q.usedB != 0 {
			t.Fatalf("prefetch_b 冲突不得占票: %+v", q)
		}
		if len(u.seenRequests()) != 0 {
			t.Fatalf("prefetch_b 校验冲突不得发上游请求: %v", u.seenRequests())
		}
		bOwner.release()
		ent.finishFailed(errABOwnerConflict)
		chunkLevelMgr.releaseOwner(env.key, otherA)
		chunkLevelMgr.unregisterOwnerHooks(otherA)

		// 2) abBeginMerge preOwner A 分支：owner runID 不匹配（被另一 A 抢走）→
		//    errABOwnerConflict，不登记 activeA/不拉流。
		abTestReset(t)
		u2 := &abRangeServer{data: data}
		srv2 := u2.start(t)
		env2 := newABPrefetchEnv(t, []*httptest.Server{srv2}, digest, nil)
		eff2 := abTestEff(func(o *config.Options) {
			o.ChunkedDownloadVerifyEnabled = false
			o.ChunkedDownloadTailRaceEnabled = false
			o.ChunkedDownloadRaceStrategyAEnabled = false
			o.ChunkedDownloadASlowResliceEnabled = false
			o.ChunkedDownloadConcurrency = 2
			o.ChunkedDownloadMaxConcurrency = 2
		})
		run, _, _ := abTestRunWithServers(t, total, eff2, srv2)
		key2 := env2.key
		bOwner2, err := claimBOwner(key2)
		if err != nil {
			t.Fatalf("claimBOwner2 失败: %v", err)
		}
		// 模拟 owner 已被另一 A 抢走（runID 不匹配，A 分支必须让路）。
		chunkLevelMgr.releaseOwner(key2, bOwner2.runID)
		otherA2 := chunkLevelMgr.allocRunID()
		if ok, _ := chunkLevelMgr.claimOwner(key2, levelA, otherA2); !ok {
			t.Fatal("模拟另一 A 抢走 owner2 失败")
		}
		run.setAPreclaim(bOwner2)
		var out bytes.Buffer
		mergeErr := run.merge(func(p []byte) { out.Write(p) }, func() bool { return false }, func(time.Time, int) {})
		if !errors.Is(mergeErr, errABOwnerConflict) {
			t.Fatalf("abBeginMerge preOwner A 分支应返回 errABOwnerConflict，得到 %v", mergeErr)
		}
		if chunkLevelMgr.activeACount() != 0 {
			t.Fatalf("abBeginMerge 冲突不得登记 activeA，得到 %d", chunkLevelMgr.activeACount())
		}
		if q := ChunkQuotaSnapshot(); q.used != 0 || q.usedA != 0 || q.usedB != 0 {
			t.Fatalf("abBeginMerge 冲突不得占票: %+v", q)
		}
		if out.Len() != 0 || len(u2.seenRequests()) != 0 {
			t.Fatalf("abBeginMerge 冲突不得拉流/写数据: out=%d reqs=%v", out.Len(), u2.seenRequests())
		}
		bOwner2.release()
		chunkLevelMgr.releaseOwner(key2, otherA2)
		chunkLevelMgr.unregisterOwnerHooks(otherA2)
	})
}

// TestABPrefetchSingleStreamHooks（问题 3）：B shard 开启但对象不满足分片条件（<3MB）
// 走单流时，claim 即绑定 hooks：A 接管能立刻停止旧 B；搭车提升真实生效
// （activeB→activeA/登记 activeA）且收尾不泄漏；不并行拉流/不写缓存/返回跳过。
func TestABPrefetchSingleStreamHooks(t *testing.T) {
	newSingleStreamEnv := func(t *testing.T, digest string, started, release chan struct{}, hits, canceled *atomic.Int32) *abPrefetchEnv {
		t.Helper()
		// 2MB < 3MB 分片下限：chunk 门控拒绝（shardTooSmall），bShard 开启也走单流路径。
		data := blobPattern(2 << 20)
		u := &abRangeServer{data: data}
		u.fn = func(w http.ResponseWriter, r *http.Request, start, end int64) bool {
			if r.Header.Get("Range") != "" {
				return false
			}
			hits.Add(1)
			w.Header().Set("Content-Type", "application/octet-stream")
			w.Header().Set("Content-Length", strconv.Itoa(len(data)))
			w.Header().Set("Docker-Content-Digest", digest)
			w.Header().Set("Accept-Ranges", "bytes")
			w.WriteHeader(http.StatusOK)
			fl, _ := w.(http.Flusher)
			if _, err := w.Write(data[:64<<10]); err != nil {
				return true
			}
			if fl != nil {
				fl.Flush()
			}
			close(started)
			select {
			case <-release:
				if _, err := w.Write(data[64<<10:]); err != nil {
					return true
				}
				if fl != nil {
					fl.Flush()
				}
			case <-r.Context().Done():
				canceled.Add(1)
			}
			return true
		}
		srv := u.start(t)
		return newABPrefetchEnv(t, []*httptest.Server{srv}, digest, func(c *config.Config) {
			c.ChunkedDownloadBShardEnabled = boolPtr(true)
			c.ChunkedDownloadMultiSourceAB = boolPtr(true)
			c.ChunkedDownloadABScheduling = boolPtr(true)
		})
	}

	t.Run("ridealong_promotion_effective_and_cleaned", func(t *testing.T) {
		abTestReset(t)
		digest := "sha256:" + strings.Repeat("f1", 32)
		started := make(chan struct{})
		release := make(chan struct{})
		var hits, canceled atomic.Int32
		env := newSingleStreamEnv(t, digest, started, release, &hits, &canceled)
		r := env.request()
		eff := env.eff(r)
		prefetchDone := make(chan struct{})
		go func() {
			defer close(prefetchDone)
			env.s.prefetchOneBlob(context.Background(), r, env.name, digest, eff, env.disk)
		}()
		select {
		case <-started:
		case <-time.After(10 * time.Second):
			t.Fatalf("单流预取未开始\n%s", env.logBuf.String())
		}
		round3WaitFor(t, 5*time.Second, "预取在途条目快照就绪", func() bool {
			ent := env.s.prefetchHubOrInit().lookup(env.key)
			return ent != nil && ent.headerReadyOf()
		})
		if chunkLevelMgr.activeBCount() != 1 || chunkLevelMgr.activeACount() != 0 {
			t.Fatalf("单流读取中应为 activeB=1/activeA=0，得到 B=%d A=%d",
				chunkLevelMgr.activeBCount(), chunkLevelMgr.activeACount())
		}
		if !strings.Contains(env.logBuf.String(), "预取 blob 流式下载开始") {
			t.Fatalf("应进入单流带 hub 的预取路径\n%s", env.logBuf.String())
		}
		// 搭车提升：单流阶段惰性提升生效（activeB→0、登记 activeA）。
		if !chunkLevelMgr.promoteToA(env.key) {
			t.Fatal("单流期间搭车提升应返回 changed=true")
		}
		if got := chunkLevelMgr.activeBCount(); got != 0 {
			t.Fatalf("单流搭车提升后 activeB 应归零，得到 %d", got)
		}
		if got := chunkLevelMgr.activeACount(); got != 1 {
			t.Fatalf("单流搭车提升应登记 activeA=1，得到 %d", got)
		}
		if o := chunkLevelMgr.ownerOf(env.key); o == nil || o.level != levelA {
			t.Fatalf("单流搭车提升后 owner 应为 A: %+v", o)
		}
		close(release)
		select {
		case <-prefetchDone:
		case <-time.After(10 * time.Second):
			t.Fatal("单流预取未完成")
		}
		e, err := env.disk.Open(env.key)
		if err != nil {
			t.Fatalf("单流预取应写入缓存: %v\n%s", err, env.logBuf.String())
		}
		if e.BodySize() != 2<<20 {
			t.Fatalf("缓存长度不符: %d", e.BodySize())
		}
		_ = e.Close()
		if got := chunkLevelMgr.activeACount(); got != 0 {
			t.Fatalf("单流预取收尾后 activeA 应归零，得到 %d", got)
		}
		if got := chunkLevelMgr.activeBCount(); got != 0 {
			t.Fatalf("单流预取收尾后 activeB 应归零，得到 %d", got)
		}
		if o := chunkLevelMgr.ownerOf(env.key); o != nil {
			t.Fatalf("单流预取收尾后 owner 应释放: %+v", o)
		}
		if q := ChunkQuotaSnapshot(); q.used != 0 || q.usedA != 0 || q.usedB != 0 {
			t.Fatalf("单流预取收尾后账本应归零: %+v", q)
		}
		// 首片资格复位：下一个真实 A 可获首片资格。
		id, isFirst := chunkLevelMgr.registerARun("real-after-single", 4)
		if !isFirst {
			t.Fatal("单流提升收尾后 activeA 归零，下一个真实 A 应获首片资格")
		}
		chunkLevelMgr.removeARun(id)
	})

	t.Run("a_takeover_stops_old_b_single_stream", func(t *testing.T) {
		abTestReset(t)
		digest := "sha256:" + strings.Repeat("f2", 32)
		started := make(chan struct{})
		release := make(chan struct{})
		var hits, canceled atomic.Int32
		env := newSingleStreamEnv(t, digest, started, release, &hits, &canceled)
		defer close(release)
		r := env.request()
		eff := env.eff(r)
		prefetchDone := make(chan struct{})
		go func() {
			defer close(prefetchDone)
			env.s.prefetchOneBlob(context.Background(), r, env.name, digest, eff, env.disk)
		}()
		select {
		case <-started:
		case <-time.After(10 * time.Second):
			t.Fatalf("单流预取未开始\n%s", env.logBuf.String())
		}
		round3WaitFor(t, 5*time.Second, "预取在途条目快照就绪", func() bool {
			ent := env.s.prefetchHubOrInit().lookup(env.key)
			return ent != nil && ent.headerReadyOf()
		})
		o := chunkLevelMgr.ownerOf(env.key)
		if o == nil || o.level != levelB {
			t.Fatalf("单流预占 owner 应为 B: %+v", o)
		}
		// A 接管：claimOwner 触发 stop hook 取消单流读取并关闭上游连接，再等旧 B done。
		aID := chunkLevelMgr.allocRunID()
		claimDone := make(chan bool, 1)
		go func() {
			ok, _ := chunkLevelMgr.claimOwner(env.key, levelA, aID)
			claimDone <- ok
		}()
		select {
		case ok := <-claimDone:
			if !ok {
				t.Fatal("A 接管应成功")
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("A 接管未在旧 B 停止后返回（单流未及时中止）\n%s", env.logBuf.String())
		}
		select {
		case <-prefetchDone:
		case <-time.After(5 * time.Second):
			t.Fatal("被 A 接管的旧 B 单流未返回")
		}
		round3WaitFor(t, 3*time.Second, "旧 B 上游连接被取消", func() bool {
			return canceled.Load() > 0
		})
		if _, err := env.disk.Open(env.key); err == nil {
			t.Fatal("被 A 接管的旧 B 不得写入缓存")
		}
		if q := ChunkQuotaSnapshot(); q.used != 0 || q.usedA != 0 || q.usedB != 0 {
			t.Fatalf("被接管后账本应归零: %+v", q)
		}
		if got := chunkLevelMgr.activeACount(); got != 0 {
			t.Fatalf("旧 B 被接管不得登记 activeA，得到 %d", got)
		}
		if got := chunkLevelMgr.activeBCount(); got != 0 {
			t.Fatalf("旧 B 收尾后 activeB 应归零，得到 %d", got)
		}
		log := env.logBuf.String()
		if strings.Contains(log, "预取 blob 回源失败") || strings.Contains(log, "预取分片回源失败") ||
			strings.Contains(log, "预取流式回源读上游失败") {
			t.Fatalf("A 接管旧 B 应正常让路跳过而非失败\n%s", log)
		}
		if hits.Load() != 1 {
			t.Fatalf("单流 A 接管后旧 B 不得再发起新上游请求，hits=%d", hits.Load())
		}
		chunkLevelMgr.releaseOwner(env.key, aID)
		chunkLevelMgr.unregisterOwnerHooks(aID)
	})
}
