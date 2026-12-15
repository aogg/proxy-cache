package proxy

// admin_review_test.go —— 管理命令审查修复的补充单测（HTTP/统计口径/404 一致性）：
//   - dry_run 严格校验：裸参数/空值/重复/非 true|false（1/0/t/f/yes）一律 400，
//     TRUE 与带空白 false 可容忍；GET 空值/重复同样 400；
//   - key 级 legacy 策略：同 key 命中筛选即整 key 删除并计入 matched/deleted，legacy
//     不计入 skipped；反向（legacy 条目 + 命中筛选半截）同样整 key 删除；未命中 key
//     的 legacy 继续计入 skipped 且不删除；items 覆盖命中 key 全部产物；
//   - 失败统计口径：缓存目录 acquire 失败（GET/DELETE）与单 key 删除失败均使
//     skipped.failed == len(errors)、ok:false、HTTP 500；
//   - 禁用管理命令与未知管理子路径响应状态码/JSON 完全一致且不泄露配置信息。

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"proxy-cache/cache"
	"proxy-cache/config"
)

// TestAdminDryRunStrictValidationHTTP 验证 dry_run 严格校验在 HTTP 入口的 400/200 行为。
func TestAdminDryRunStrictValidationHTTP(t *testing.T) {
	s, _, _, _ := newAdminTestServer(t, true, adminTestToken, nil)
	base := adminDockerCachePath + "?image=adockero/proxy-cache"

	badCases := []struct {
		name   string
		method string
		query  string
	}{
		{"DELETE裸dry_run_400", http.MethodDelete, "&dry_run"},
		{"DELETE空值dry_run_400", http.MethodDelete, "&dry_run="},
		{"DELETE重复dry_run_400", http.MethodDelete, "&dry_run=true&dry_run=false"},
		{"DELETE_dry_run_1_400", http.MethodDelete, "&dry_run=1"},
		{"DELETE_dry_run_0_400", http.MethodDelete, "&dry_run=0"},
		{"DELETE_dry_run_t_400", http.MethodDelete, "&dry_run=t"},
		{"DELETE_dry_run_f_400", http.MethodDelete, "&dry_run=f"},
		{"DELETE_dry_run_yes_400", http.MethodDelete, "&dry_run=yes"},
		{"GET裸dry_run_400", http.MethodGet, "&dry_run"},
		{"GET空值dry_run_400", http.MethodGet, "&dry_run="},
		{"GET重复dry_run_400", http.MethodGet, "&dry_run=true&dry_run=true"},
	}
	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			rec := doAdminReq(t, s, tc.method, base+tc.query, adminTestToken, "")
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400；body=%s", rec.Code, rec.Body.String())
			}
			errResp := decodeAdminError(t, rec)
			if errResp.OK {
				t.Errorf("400 响应 ok = true, want false；body=%s", rec.Body.String())
			}
			if !strings.Contains(errResp.Error, "dry_run") {
				t.Errorf("400 响应 error = %q, want 包含 dry_run", errResp.Error)
			}
		})
	}

	okCases := []struct {
		name    string
		method  string
		query   string
		wantDry bool
	}{
		{"DELETE_dry_run_TRUE_容忍", http.MethodDelete, "&dry_run=TRUE", true},
		{"DELETE_dry_run_空白false_容忍", http.MethodDelete, "&dry_run=%20false%20", false},
		{"DELETE_dry_run_空白TRUE_容忍", http.MethodDelete, "&dry_run=%20TRUE%20", true},
		{"GET_dry_run_TRUE_容忍且恒true", http.MethodGet, "&dry_run=TRUE", true},
	}
	for _, tc := range okCases {
		t.Run(tc.name, func(t *testing.T) {
			rec := doAdminReq(t, s, tc.method, base+tc.query, adminTestToken, "")
			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d, want 200；body=%s", rec.Code, rec.Body.String())
			}
			resp := decodeAdminDockerResp(t, rec)
			if resp.DryRun != tc.wantDry {
				t.Errorf("DryRun = %v, want %v（query=%s）", resp.DryRun, tc.wantDry, tc.query)
			}
		})
	}
}

// TestAdminKeyLevelLegacyStrategy 验证 key 级 legacy 策略：
//   - 场景 A：同 key 命中筛选的带目标条目 + 无目标字段 legacy 半截/元数据；
//   - 场景 B：同 key 无目标字段 legacy 条目 + 命中筛选的带目标半截/元数据；
//   - 未命中 key 的 legacy 条目/半截继续计入 skipped 且不删除；
//   - GET/DELETE 将命中 key 全部产物计入 matched/deleted，items 数量等于全部产物。
func TestAdminKeyLevelLegacyStrategy(t *testing.T) {
	const host = "registry.example:5480"
	const img = "adockero/proxy-cache"
	dm := adminTestDigest("a")
	db := adminTestDigest("b")
	blobTarget := "v2/" + img + "/blobs/" + db

	t.Run("命中条目加legacy半截_整key删除", func(t *testing.T) {
		s, disk, _, _ := newAdminTestServer(t, true, adminTestToken, nil)
		keyMatch := adminEntryKey(host, blobTarget)
		seedAdminPathEntry(t, disk, host, blobTarget, bytes.Repeat([]byte("e"), 20), time.Now(), 0)
		// 同一 key 下写无目标字段的 legacy 半截 + 元数据。
		seedAdminPart(t, disk, keyMatch, "", "", db, bytes.Repeat([]byte("p"), 7), false)

		// 未命中 key 的 legacy 条目与 legacy 半截（应计入 skipped 且保留）。
		keyLegacyEntry := cache.Key("http://legacy.example/old-entry")
		writeProxyRawV1Entry(t, disk.FilePath(keyLegacyEntry), time.Now().Unix(), bytes.Repeat([]byte("l"), 30))
		keyLegacyPart := cache.Key("http://legacy.example/old-part")
		seedAdminPart(t, disk, keyLegacyPart, "", "", dm, bytes.Repeat([]byte("q"), 5), false)

		rec := doAdminReq(t, s, http.MethodGet, adminDockerURL("image="+img), adminTestToken, "")
		if rec.Code != http.StatusOK {
			t.Fatalf("GET status = %d, want 200；body=%s", rec.Code, rec.Body.String())
		}
		resp := decodeAdminDockerResp(t, rec)
		if resp.Matched.Entries != 1 || resp.Matched.PartFiles != 1 || resp.Matched.PartMetaFiles != 1 {
			t.Errorf("GET Matched = %+v, want entries=1 part=1 partmeta=1（同 key legacy 半截也计入 matched）", resp.Matched)
		}
		if resp.Matched.Bytes != 20+7 {
			t.Errorf("GET Matched.Bytes = %d, want %d", resp.Matched.Bytes, 20+7)
		}
		if resp.Skipped.LegacyUntaggedEntries != 1 || resp.Skipped.LegacyUntaggedParts != 1 {
			t.Errorf("GET Skipped legacy = (%d,%d), want (1,1)（仅未命中 key 的 legacy）",
				resp.Skipped.LegacyUntaggedEntries, resp.Skipped.LegacyUntaggedParts)
		}
		if resp.Items == nil || len(*resp.Items) != 3 {
			t.Fatalf("GET items 数 = %d, want 3（命中 key 的 entry+part+partmeta）", lenOrNeg(resp.Items))
		}
		kinds := map[string]int{}
		for _, it := range *resp.Items {
			if it.Key != keyMatch {
				t.Errorf("GET item.Key = %q, want %q（items 仅含命中 key 全部产物）", it.Key, keyMatch)
			}
			kinds[it.Kind]++
		}
		if kinds["entry"] != 1 || kinds["part"] != 1 || kinds["partmeta"] != 1 {
			t.Errorf("GET items kinds = %v, want entry=1 part=1 partmeta=1", kinds)
		}

		// DELETE：整 key 全部产物删除并计入 deleted。
		recDel := doAdminReq(t, s, http.MethodDelete, adminDockerURL("image="+img), adminTestToken, "")
		if recDel.Code != http.StatusOK {
			t.Fatalf("DELETE status = %d, want 200；body=%s", recDel.Code, recDel.Body.String())
		}
		respDel := decodeAdminDockerResp(t, recDel)
		if !respDel.OK || respDel.Deleted == nil {
			t.Fatalf("DELETE resp.OK=%v Deleted=%v, want true 非 nil", respDel.OK, respDel.Deleted)
		}
		if respDel.Deleted.Entries != 1 || respDel.Deleted.PartFiles != 1 || respDel.Deleted.PartMetaFiles != 1 ||
			respDel.Deleted.Bytes != 20+7 {
			t.Errorf("DELETE Deleted = %+v, want entries=1 part=1 partmeta=1 bytes=%d", *respDel.Deleted, 20+7)
		}
		if respDel.Skipped.LegacyUntaggedEntries != 1 || respDel.Skipped.LegacyUntaggedParts != 1 {
			t.Errorf("DELETE Skipped legacy = (%d,%d), want (1,1)（同 key 命中不计 skipped）",
				respDel.Skipped.LegacyUntaggedEntries, respDel.Skipped.LegacyUntaggedParts)
		}
		for _, path := range []string{
			disk.FilePath(keyMatch), disk.PartPath(keyMatch), disk.PartMetaPath(keyMatch),
		} {
			assertFileNotExist(t, path, "命中 key 全部产物")
		}
		for _, path := range []string{
			disk.FilePath(keyLegacyEntry), disk.PartPath(keyLegacyPart), disk.PartMetaPath(keyLegacyPart),
		} {
			assertFileExists(t, path, "未命中 key 的 legacy 产物")
		}
	})

	t.Run("legacy条目加命中筛选半截_整key删除", func(t *testing.T) {
		s, disk, _, _ := newAdminTestServer(t, true, adminTestToken, nil)
		keyMatch := adminEntryKey(host, blobTarget)
		// 同一 key 的正式条目是旧版无目标字段缓存文件（legacy entry）。
		writeProxyRawV1Entry(t, disk.FilePath(keyMatch), time.Now().Unix(), bytes.Repeat([]byte("l"), 25))
		// 同 key 的半截带目标字段且命中筛选。
		seedAdminPart(t, disk, keyMatch, host, blobTarget, db, bytes.Repeat([]byte("p"), 6), true)

		keyOtherEntry := cache.Key("http://legacy.example/old-entry2")
		writeProxyRawV1Entry(t, disk.FilePath(keyOtherEntry), time.Now().Unix(), bytes.Repeat([]byte("o"), 11))
		keyOtherPart := cache.Key("http://legacy.example/old-part2")
		seedAdminPart(t, disk, keyOtherPart, "", "", dm, bytes.Repeat([]byte("r"), 4), false)

		rec := doAdminReq(t, s, http.MethodGet, adminDockerURL("image="+img), adminTestToken, "")
		if rec.Code != http.StatusOK {
			t.Fatalf("GET status = %d, want 200；body=%s", rec.Code, rec.Body.String())
		}
		resp := decodeAdminDockerResp(t, rec)
		if resp.Matched.Entries != 1 || resp.Matched.PartFiles != 1 || resp.Matched.PartMetaFiles != 1 ||
			resp.Matched.Bytes != 25+6 {
			t.Errorf("GET Matched = %+v, want entries=1 part=1 partmeta=1 bytes=%d", resp.Matched, 25+6)
		}
		if resp.Skipped.LegacyUntaggedEntries != 1 || resp.Skipped.LegacyUntaggedParts != 1 {
			t.Errorf("GET Skipped legacy = (%d,%d), want (1,1)", resp.Skipped.LegacyUntaggedEntries, resp.Skipped.LegacyUntaggedParts)
		}
		if resp.Items == nil || len(*resp.Items) != 3 {
			t.Fatalf("GET items 数 = %d, want 3（legacy entry + 命中 part + partmeta）", lenOrNeg(resp.Items))
		}

		recDel := doAdminReq(t, s, http.MethodDelete, adminDockerURL("image="+img), adminTestToken, "")
		if recDel.Code != http.StatusOK {
			t.Fatalf("DELETE status = %d, want 200；body=%s", recDel.Code, recDel.Body.String())
		}
		respDel := decodeAdminDockerResp(t, recDel)
		if !respDel.OK || respDel.Deleted == nil {
			t.Fatalf("DELETE resp.OK=%v Deleted=%v, want true 非 nil", respDel.OK, respDel.Deleted)
		}
		if respDel.Deleted.Entries != 1 || respDel.Deleted.PartFiles != 1 || respDel.Deleted.PartMetaFiles != 1 ||
			respDel.Deleted.Bytes != 25+6 {
			t.Errorf("DELETE Deleted = %+v, want entries=1 part=1 partmeta=1 bytes=%d", *respDel.Deleted, 25+6)
		}
		if respDel.Skipped.LegacyUntaggedEntries != 1 || respDel.Skipped.LegacyUntaggedParts != 1 {
			t.Errorf("DELETE Skipped legacy = (%d,%d), want (1,1)",
				respDel.Skipped.LegacyUntaggedEntries, respDel.Skipped.LegacyUntaggedParts)
		}
		for _, path := range []string{
			disk.FilePath(keyMatch), disk.PartPath(keyMatch), disk.PartMetaPath(keyMatch),
		} {
			assertFileNotExist(t, path, "命中 key 全部产物（含 legacy 条目）")
		}
		for _, path := range []string{
			disk.FilePath(keyOtherEntry), disk.PartPath(keyOtherPart), disk.PartMetaPath(keyOtherPart),
		} {
			assertFileExists(t, path, "未命中 key 的 legacy 产物")
		}
	})
}

// TestAdminFailureStatsUnified 验证失败统计口径统一：
//   - 缓存目录 acquire 失败（路径为普通文件）时，GET 与 DELETE 均 ok:false、HTTP 500、
//     errors 含 step=acquire，且 skipped.failed == len(errors)；
//   - 单 key 删除失败（半截路径为非空目录使 os.Remove 失败）时 ok:false、HTTP 500、
//     errors 含 step=delete_key，且 skipped.failed == len(errors)。
func TestAdminFailureStatsUnified(t *testing.T) {
	t.Run("acquire失败_GET与DELETE均500且failed等于errors数", func(t *testing.T) {
		goodDir := filepath.Join(t.TempDir(), "good-cache")
		badPath := filepath.Join(t.TempDir(), "not-a-dir")
		if err := os.WriteFile(badPath, []byte("regular-file"), 0o644); err != nil {
			t.Fatalf("写坏缓存目录占位文件失败: %v", err)
		}
		cfg := config.Default()
		cfg.Cache.Enabled = true
		cfg.Cache.Path = goodDir
		cfg.Cache.CleanInterval = config.Duration(0)
		cfg.Admin.Enabled = true
		cfg.Admin.Token = adminTestToken
		badRulePath := badPath
		cfg.DomainRules = []config.DomainRule{{
			Name:  "bad-cache-rule",
			Match: `bad\.example`,
			Cache: config.RuleCache{Path: &badRulePath},
		}}
		if err := cfg.Validate(); err != nil {
			t.Fatalf("Validate(cfg 含坏缓存目录规则) 意外报错: %v", err)
		}
		mgr := cache.NewManager(context.Background())
		s, err := New(cfg, mgr, quietLogger())
		if err != nil {
			t.Fatalf("New(cfg) 意外报错: %v", err)
		}
		disk, err := mgr.Acquire(goodDir, 0)
		if err != nil {
			t.Fatalf("Acquire(goodDir=%q) 意外报错: %v", goodDir, err)
		}
		img := "adockero/proxy-cache"
		host := "registry.example:5480"
		key := seedAdminPathEntry(t, disk, host, "v2/"+img+"/manifests/"+adminTestDigest("9"), []byte("body"), time.Now(), 0)

		// GET：acquire 失败也返回 500 / ok:false / errors step=acquire，failed == len(errors)。
		recGet := doAdminReq(t, s, http.MethodGet, adminDockerURL("image="+img), adminTestToken, "")
		if recGet.Code != http.StatusInternalServerError {
			t.Fatalf("GET(acquire 失败) status = %d, want 500；body=%s", recGet.Code, recGet.Body.String())
		}
		respGet := decodeAdminDockerResp(t, recGet)
		if respGet.OK {
			t.Error("GET(acquire 失败) resp.OK = true, want false")
		}
		if respGet.Skipped.Failed != len(respGet.Errors) || respGet.Skipped.Failed == 0 {
			t.Errorf("GET(acquire 失败) skipped.failed=%d len(errors)=%d, want 相等且 >0",
				respGet.Skipped.Failed, len(respGet.Errors))
		}
		foundGet := false
		for _, e := range respGet.Errors {
			if e.Dir == badPath && e.Step == "acquire" && e.Error != "" {
				foundGet = true
			}
		}
		if !foundGet {
			t.Errorf("GET(acquire 失败) Errors = %+v, want 含 dir=%q step=acquire", respGet.Errors, badPath)
		}

		// DELETE：同样口径，且可用目录条目仍被删除。
		recDel := doAdminReq(t, s, http.MethodDelete, adminDockerURL("image="+img), adminTestToken, "")
		if recDel.Code != http.StatusInternalServerError {
			t.Fatalf("DELETE(acquire 失败) status = %d, want 500；body=%s", recDel.Code, recDel.Body.String())
		}
		respDel := decodeAdminDockerResp(t, recDel)
		if respDel.OK {
			t.Error("DELETE(acquire 失败) resp.OK = true, want false")
		}
		if respDel.Skipped.Failed != len(respDel.Errors) || respDel.Skipped.Failed == 0 {
			t.Errorf("DELETE(acquire 失败) skipped.failed=%d len(errors)=%d, want 相等且 >0",
				respDel.Skipped.Failed, len(respDel.Errors))
		}
		foundDel := false
		for _, e := range respDel.Errors {
			if e.Dir == badPath && e.Step == "acquire" && e.Error != "" {
				foundDel = true
			}
		}
		if !foundDel {
			t.Errorf("DELETE(acquire 失败) Errors = %+v, want 含 dir=%q step=acquire", respDel.Errors, badPath)
		}
		if respDel.Deleted == nil || respDel.Deleted.Entries != 1 {
			t.Errorf("DELETE(acquire 失败) Deleted = %+v, want Entries=1（可用目录条目仍删除）", respDel.Deleted)
		}
		assertFileNotExist(t, disk.FilePath(key), "acquire 失败时可用目录命中条目")
	})

	t.Run("单key删除失败_failed等于errors数", func(t *testing.T) {
		s, disk, _, _ := newAdminTestServer(t, true, adminTestToken, nil)
		const host = "registry.example:5480"
		const img = "adockero/proxy-cache"
		db := adminTestDigest("b")
		failTarget := "v2/" + img + "/blobs/" + db
		failKey := seedAdminPathEntry(t, disk, host, failTarget, bytes.Repeat([]byte("x"), 10), time.Now(), 0)
		// 把半截路径构造成非空目录：ScanParts 仍会把它当半截正文枚举，DeleteKey 删除失败。
		partDir := disk.PartPath(failKey)
		if err := os.MkdirAll(partDir, 0o755); err != nil {
			t.Fatalf("MkdirAll(partDir=%q) 失败: %v", partDir, err)
		}
		if err := os.WriteFile(filepath.Join(partDir, "inner"), []byte("y"), 0o644); err != nil {
			t.Fatalf("写 partDir 内文件失败: %v", err)
		}
		// 另一个正常命中的 key：验证单个失败不影响其余 key 删除。
		goodTarget := "v2/" + img + "/manifests/" + adminTestDigest("c")
		goodKey := seedAdminPathEntry(t, disk, host, goodTarget, bytes.Repeat([]byte("g"), 5), time.Now(), 0)

		rec := doAdminReq(t, s, http.MethodDelete, adminDockerURL("image="+img), adminTestToken, "")
		if rec.Code != http.StatusInternalServerError {
			t.Fatalf("DELETE(单 key 失败) status = %d, want 500；body=%s", rec.Code, rec.Body.String())
		}
		resp := decodeAdminDockerResp(t, rec)
		if resp.OK {
			t.Error("DELETE(单 key 失败) resp.OK = true, want false")
		}
		if resp.Skipped.Failed != len(resp.Errors) || resp.Skipped.Failed != 1 {
			t.Errorf("DELETE(单 key 失败) skipped.failed=%d len(errors)=%d, want 1/1",
				resp.Skipped.Failed, len(resp.Errors))
		}
		if len(resp.Errors) == 1 {
			e := resp.Errors[0]
			if e.Step != "delete_key" || e.Key != failKey || !strings.Contains(e.Error, "删除半截文件") {
				t.Errorf("DELETE(单 key 失败) Errors[0] = %+v, want step=delete_key key=%q 含「删除半截文件」", e, failKey)
			}
		}
		if resp.Deleted == nil {
			t.Fatal("DELETE(单 key 失败) Deleted = nil, want 非 nil")
		}
		if resp.Deleted.Entries != 2 || resp.Deleted.PartFiles != 0 || resp.Deleted.PartMetaFiles != 0 {
			t.Errorf("DELETE(单 key 失败) Deleted = %+v, want entries=2 part=0 partmeta=0", *resp.Deleted)
		}
		if resp.Deleted.Bytes != 10+5 {
			t.Errorf("DELETE(单 key 失败) Deleted.Bytes = %d, want %d（失败半截不计数，其余正常删除）",
				resp.Deleted.Bytes, 10+5)
		}
		assertFileNotExist(t, disk.FilePath(goodKey), "单 key 失败时其他命中条目仍删除")
		assertFileNotExist(t, disk.FilePath(failKey), "单 key 失败时正式条目仍删除（仅半截失败）")
	})
}

// TestAdminDisabledAndUnknownPath404Identical 验证禁用管理命令与未知管理子路径响应
// 状态码/JSON 完全一致，且文案不泄露 admin/enabled/未启用/token 等配置信息。
func TestAdminDisabledAndUnknownPath404Identical(t *testing.T) {
	disabled, _, _, _ := newAdminTestServer(t, false, "", nil)
	enabled, _, _, _ := newAdminTestServer(t, true, adminTestToken, nil)
	const query = "?image=adockero/proxy-cache"

	disabledGet := doAdminReq(t, disabled, http.MethodGet, "/_proxy-cache/admin/v1/docker-cache"+query, "", "")
	unknownGet := doAdminReq(t, enabled, http.MethodGet, "/_proxy-cache/admin/v1/unknown"+query, adminTestToken, "")
	if disabledGet.Code != http.StatusNotFound || unknownGet.Code != http.StatusNotFound {
		t.Fatalf("状态码 disabled=%d unknown=%d, want 均 404", disabledGet.Code, unknownGet.Code)
	}
	if disabledGet.Body.String() != unknownGet.Body.String() {
		t.Errorf("禁用管理命令与未知子路径响应 JSON 不一致：disabled=%s unknown=%s",
			disabledGet.Body.String(), unknownGet.Body.String())
	}
	if ctD, ctU := disabledGet.Header().Get("Content-Type"), unknownGet.Header().Get("Content-Type"); ctD != ctU {
		t.Errorf("Content-Type 不一致：disabled=%q unknown=%q", ctD, ctU)
	}

	// 各方法/认证与否均返回同一通用 404 JSON。
	wantBody := disabledGet.Body.String()
	for _, method := range []string{http.MethodGet, http.MethodDelete, http.MethodPost} {
		rec := doAdminReq(t, disabled, method, "/_proxy-cache/admin/v1/docker-cache"+query, "", "")
		if rec.Code != http.StatusNotFound {
			t.Errorf("disabled %s status = %d, want 404", method, rec.Code)
		}
		if rec.Body.String() != wantBody {
			t.Errorf("disabled %s body = %s, want 与 GET 完全一致 %s", method, rec.Body.String(), wantBody)
		}
		recUnknown := doAdminReq(t, enabled, method, "/_proxy-cache/admin/v1/unknown"+query, "", "")
		if recUnknown.Code != http.StatusNotFound {
			t.Errorf("unknown %s（无令牌）status = %d, want 404", method, recUnknown.Code)
		}
		if recUnknown.Body.String() != wantBody {
			t.Errorf("unknown %s body = %s, want %s", method, recUnknown.Body.String(), wantBody)
		}
	}

	var errResp adminErrorResponse
	if err := json.Unmarshal(disabledGet.Body.Bytes(), &errResp); err != nil {
		t.Fatalf("解析 404 JSON 失败: %v；body=%s", err, disabledGet.Body.String())
	}
	if errResp.OK || errResp.Error != adminNotFoundMessage {
		t.Errorf("404 JSON = %+v, want ok=false error=%q", errResp, adminNotFoundMessage)
	}
	lower := strings.ToLower(disabledGet.Body.String())
	for _, leak := range []string{"admin", "enabled", "token", "未启用", "配置"} {
		if strings.Contains(lower, strings.ToLower(leak)) {
			t.Errorf("404 响应不应泄露配置信息 %q，实际 body=%s", leak, disabledGet.Body.String())
		}
	}
}

// TestAdminMalformedQueryRejectedWithoutDeleting 验证 P2 修复：查询串含畸形百分号编码
// （dry_run=%zz）或未转义分号（dry_run=true;foo=bar）时，DELETE/GET 一律返回 400 且
// 不执行删除（绝不因解析错误静默丢弃 dry_run 而降级为默认 dry_run=false 真实删除）。
func TestAdminMalformedQueryRejectedWithoutDeleting(t *testing.T) {
	const host = "registry.example:5480"
	const img = "x"
	dm := adminTestDigest("a")
	target := "v2/" + img + "/blobs/" + dm

	cases := []struct {
		name   string
		method string
		query  string
	}{
		{"DELETE_畸形百分号_400", http.MethodDelete, "image=" + img + "&dry_run=%zz"},
		{"DELETE_未转义分号_400", http.MethodDelete, "image=" + img + "&dry_run=true;foo=bar"},
		{"GET_畸形百分号_400", http.MethodGet, "image=" + img + "&dry_run=%zz"},
		{"GET_未转义分号_400", http.MethodGet, "image=" + img + "&dry_run=true;foo=bar"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s, disk, _, _ := newAdminTestServer(t, true, adminTestToken, nil)
			key := seedAdminPathEntry(t, disk, host, target, []byte("keep-me"), time.Now(), 0)
			seedAdminPart(t, disk, key, host, target, dm, []byte("keep-part"), true)

			rec := doAdminReq(t, s, tc.method, adminDockerURL(tc.query), adminTestToken, "")
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400；body=%s", rec.Code, rec.Body.String())
			}
			errResp := decodeAdminError(t, rec)
			if errResp.OK {
				t.Errorf("400 响应 ok = true, want false；body=%s", rec.Body.String())
			}
			if !strings.Contains(errResp.Error, "查询参数解析失败") {
				t.Errorf("400 响应 error = %q, want 包含「查询参数解析失败」", errResp.Error)
			}
			assertFileExists(t, disk.FilePath(key), "畸形查询 400 后正式条目不得被删除")
			assertFileExists(t, disk.PartPath(key), "畸形查询 400 后半截不得被删除")
			assertFileExists(t, disk.PartMetaPath(key), "畸形查询 400 后半截元数据不得被删除")
		})
	}
}
