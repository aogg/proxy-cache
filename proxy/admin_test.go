package proxy

// admin_test.go —— HTTP 管理命令路由/鉴权/参数解析/匹配语义/目标元信息单测：
//   - 路由分流：admin.enabled=false 管理路径 404，/、/healthz、/v2/... 行为不变；
//   - 鉴权：Bearer 缺失/错误 401、正确 200、allowed-cidrs 403、认证日志不含令牌；
//   - 方法 405 + Allow、未知管理子路径 404、认证优先顺序；
//   - parseAdminDockerQuery 参数校验（image/host/digest/scope/limit/dry_run/tag/上限/互斥）；
//   - matchDockerTarget 与 dockerEndpointFields 匹配语义（精确镜像、host 大小写、digest、scope）；
//   - 目标归属元信息填充（路径目标 host+去查询串路径、完整 URL 目标脱敏）与写令牌失效日志；
//   - 旧 PartMeta（无目标字段）仍通过本地完整性校验（partMetaMatchesFile）。

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"proxy-cache/cache"
	"proxy-cache/config"
)

// adminTestToken 测试用管理令牌（>=16 字符）。
const adminTestToken = "admin-token-0123456789abcdef"

// adminTestDigest 构造指定字符的测试 sha256 摘要（64 位十六进制）。
func adminTestDigest(ch string) string {
	return "sha256:" + strings.Repeat(ch, 64)
}

// adminEntryKey 按真实路径目标缓存键输入构造缓存键：http://<host>/<target> 的 sha256。
func adminEntryKey(host, target string) string {
	return cache.Key(config.BuildMatchStr(host, target))
}

// newAdminTestConfig 构造启用/禁用管理命令的测试配置（全局缓存开启指向 dir）。
func newAdminTestConfig(t *testing.T, dir string, enabled bool, token string, cidrs []string) *config.Config {
	t.Helper()
	cfg := config.Default()
	cfg.Cache.Enabled = true
	cfg.Cache.Path = dir
	cfg.Cache.CleanInterval = config.Duration(0)
	cfg.Admin.Enabled = enabled
	cfg.Admin.Token = token
	cfg.Admin.AllowedCIDRs = append([]string(nil), cidrs...)
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate(dir=%q enabled=%v) 意外报错: %v", dir, enabled, err)
	}
	return cfg
}

// newAdminTestServer 构造带真实 Manager 与全局缓存目录的 Server，返回服务器、缓存实例、
// 缓存目录与日志缓冲区。
func newAdminTestServer(t *testing.T, enabled bool, token string, cidrs []string) (*Server, *cache.Cache, string, *bytes.Buffer) {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "cache")
	cfg := newAdminTestConfig(t, dir, enabled, token, cidrs)
	var buf bytes.Buffer
	mgr := cache.NewManager(context.Background())
	s, err := New(cfg, mgr, captureLogger(&buf))
	if err != nil {
		t.Fatalf("New(cfg) 意外报错: %v", err)
	}
	disk, err := mgr.Acquire(dir, 0)
	if err != nil {
		t.Fatalf("Acquire(dir=%q) 意外报错: %v", dir, err)
	}
	return s, disk, dir, &buf
}

// doAdminReq 发起一次管理命令请求（可指定方法、路径+查询、Bearer 令牌与 RemoteAddr）。
func doAdminReq(t *testing.T, s *Server, method, target, token, remoteAddr string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, target, nil)
	if remoteAddr == "" {
		remoteAddr = "192.0.2.1:12345"
	}
	req.RemoteAddr = remoteAddr
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rec := httptest.NewRecorder()
	s.ServeHTTP(rec, req)
	return rec
}

// decodeAdminDockerResp 校验 Content-Type 并解析管理命令成功响应 JSON。
func decodeAdminDockerResp(t *testing.T, rec *httptest.ResponseRecorder) adminDockerCacheResponse {
	t.Helper()
	ct := rec.Header().Get("Content-Type")
	if !strings.HasPrefix(ct, "application/json") {
		t.Errorf("Content-Type = %q, want application/json 前缀", ct)
	}
	var resp adminDockerCacheResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("解析响应 JSON 失败: %v；body=%s", err, rec.Body.String())
	}
	return resp
}

// decodeAdminError 校验 Content-Type 并解析管理命令错误响应 JSON。
func decodeAdminError(t *testing.T, rec *httptest.ResponseRecorder) adminErrorResponse {
	t.Helper()
	ct := rec.Header().Get("Content-Type")
	if !strings.HasPrefix(ct, "application/json") {
		t.Errorf("Content-Type = %q, want application/json 前缀", ct)
	}
	var resp adminErrorResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("解析错误响应 JSON 失败: %v；body=%s", err, rec.Body.String())
	}
	return resp
}

// TestAdminDisabledReturns404AndOtherRoutesUnchanged 验证 admin.enabled=false 时：
// 管理路径一律 404；/、/healthz 200 不变；普通 /v2/... 请求仍走代理流程（不被管理路由拦截）。
func TestAdminDisabledReturns404AndOtherRoutesUnchanged(t *testing.T) {
	s, _, _, buf := newAdminTestServer(t, false, "", nil)

	for _, method := range []string{http.MethodGet, http.MethodDelete, http.MethodPost} {
		rec := doAdminReq(t, s, method, "/_proxy-cache/admin/v1/docker-cache?image=adockero/proxy-cache", "", "")
		if rec.Code != http.StatusNotFound {
			t.Errorf("disabled %s 管理路径状态码 = %d, want %d", method, rec.Code, http.StatusNotFound)
		}
		errResp := decodeAdminError(t, rec)
		if errResp.OK {
			t.Errorf("disabled %s 管理路径响应 ok = true, want false", method)
		}
		if errResp.Error != adminNotFoundMessage {
			t.Errorf("disabled %s 管理路径错误说明 = %q, want %q（与未知子路径一致的通用 404）", method, errResp.Error, adminNotFoundMessage)
		}
		if strings.Contains(errResp.Error, "admin") || strings.Contains(errResp.Error, "未启用") ||
			strings.Contains(errResp.Error, "enabled") || strings.Contains(errResp.Error, "token") {
			t.Errorf("disabled %s 管理路径错误说明 = %q, 不应泄露管理命令/配置项信息", method, errResp.Error)
		}
	}

	// 首页与健康检查行为不变。
	recRoot := doAdminReq(t, s, http.MethodGet, "/", "", "")
	if recRoot.Code != http.StatusOK {
		t.Errorf("GET / 状态码 = %d, want 200", recRoot.Code)
	}
	if !strings.Contains(recRoot.Body.String(), "proxy-cache "+Version) {
		t.Errorf("GET / 响应应包含版本信息 %q，实际: %s", "proxy-cache "+Version, recRoot.Body.String())
	}
	recHealth := doAdminReq(t, s, http.MethodGet, "/healthz", "", "")
	if recHealth.Code != http.StatusOK {
		t.Errorf("GET /healthz 状态码 = %d, want 200", recHealth.Code)
	}
	if !strings.Contains(recHealth.Body.String(), `"status":"ok"`) {
		t.Errorf("GET /healthz 响应 = %q, want 包含 status ok", recHealth.Body.String())
	}

	// /v2/... 仍进入代理流程（无域名规则时路径目标按代理语义返回 400 错误 JSON，非管理命令响应）。
	recV2 := doAdminReq(t, s, http.MethodGet, "/v2/adockero/proxy-cache/manifests/latest", "", "")
	if recV2.Code != http.StatusBadRequest {
		t.Errorf("GET /v2/... 状态码 = %d, want 400（代理路径目标无规则报错）", recV2.Code)
	}
	var proxyErr map[string]any
	if err := json.Unmarshal(recV2.Body.Bytes(), &proxyErr); err != nil {
		t.Fatalf("解析 /v2/... 代理错误响应失败: %v；body=%s", err, recV2.Body.String())
	}
	if _, hasOK := proxyErr["ok"]; hasOK {
		t.Errorf("/v2/... 代理响应不应带管理命令字段 ok，实际: %s", recV2.Body.String())
	}
	if !strings.Contains(recV2.Body.String(), "路径目标") {
		t.Errorf("/v2/... 代理错误说明应来自 handleProxy，实际: %s", recV2.Body.String())
	}
	if strings.Contains(buf.String(), "管理命令") {
		t.Errorf("disabled 模式下普通代理请求不应触发管理命令日志，实际日志: %s", buf.String())
	}

	// 对照：启用并带正确令牌时同一管理路径返回 200。
	enabled, _, _, _ := newAdminTestServer(t, true, adminTestToken, nil)
	recOK := doAdminReq(t, enabled, http.MethodGet, "/_proxy-cache/admin/v1/docker-cache?image=adockero/proxy-cache", adminTestToken, "")
	if recOK.Code != http.StatusOK {
		t.Errorf("enabled GET 管理路径状态码 = %d, want 200；body=%s", recOK.Code, recOK.Body.String())
	}
}

// TestAdminBearerAuthAndLogsNoToken 验证 Bearer 鉴权：无/错令牌 401 + WWW-Authenticate，
// 正确令牌 200（Bearer 方案名大小写不敏感），认证失败/成功日志都不包含令牌原文。
func TestAdminBearerAuthAndLogsNoToken(t *testing.T) {
	s, _, _, buf := newAdminTestServer(t, true, adminTestToken, nil)
	const wrongToken = "wrong-secret-token-do-not-log-xyz"
	base := "/_proxy-cache/admin/v1/docker-cache?image=adockero/proxy-cache"

	cases := []struct {
		name       string
		authHeader string
		wantCode   int
	}{
		{"无Authorization_401", "", http.StatusUnauthorized},
		{"错误令牌_401", "Bearer " + wrongToken, http.StatusUnauthorized},
		{"非Bearer方案_401", "Basic " + adminTestToken, http.StatusUnauthorized},
		{"Bearer空令牌_401", "Bearer ", http.StatusUnauthorized},
		{"正确令牌_200", "Bearer " + adminTestToken, http.StatusOK},
		{"bearer小写方案_200", "bearer " + adminTestToken, http.StatusOK},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, base, nil)
			req.RemoteAddr = "192.0.2.1:12345"
			if tc.authHeader != "" {
				req.Header.Set("Authorization", tc.authHeader)
			}
			rec := httptest.NewRecorder()
			s.ServeHTTP(rec, req)
			if rec.Code != tc.wantCode {
				t.Errorf("status = %d, want %d；body=%s", rec.Code, tc.wantCode, rec.Body.String())
			}
			if tc.wantCode == http.StatusUnauthorized {
				if got := rec.Header().Get("WWW-Authenticate"); got != "Bearer" {
					t.Errorf("WWW-Authenticate = %q, want %q", got, "Bearer")
				}
				errResp := decodeAdminError(t, rec)
				if errResp.OK {
					t.Error("401 响应 ok = true, want false")
				}
			}
		})
	}

	logs := buf.String()
	if strings.Contains(logs, adminTestToken) {
		t.Errorf("日志不应包含管理令牌原文 %q，实际日志: %s", adminTestToken, logs)
	}
	if strings.Contains(logs, wrongToken) {
		t.Errorf("日志不应包含错误令牌原文 %q，实际日志: %s", wrongToken, logs)
	}
	if strings.Contains(logs, "Authorization") {
		t.Errorf("日志不应包含 Authorization 请求头原文，实际日志: %s", logs)
	}
	if !strings.Contains(logs, "管理命令认证失败") {
		t.Errorf("认证失败应输出「管理命令认证失败」日志，实际日志: %s", logs)
	}
}

// TestAdminAllowedCIDRs 验证 admin.allowed-cidrs 来源 IP 白名单：
// 不在白名单 403（优先于令牌校验），在白名单内 200；非法 RemoteAddr fail-closed 403。
func TestAdminAllowedCIDRs(t *testing.T) {
	s, _, _, _ := newAdminTestServer(t, true, adminTestToken, []string{"10.0.0.0/8", "127.0.0.1/32"})
	base := "/_proxy-cache/admin/v1/docker-cache?image=adockero/proxy-cache"

	cases := []struct {
		name       string
		remoteAddr string
		token      string
		wantCode   int
	}{
		{"白名单外_403", "192.168.1.10:1234", adminTestToken, http.StatusForbidden},
		{"白名单外即使令牌错误也先403", "192.168.1.10:1234", "bad-token", http.StatusForbidden},
		{"网段内_200", "10.5.6.7:9999", adminTestToken, http.StatusOK},
		{"单IP内_200", "127.0.0.1:5555", adminTestToken, http.StatusOK},
		{"非法RemoteAddr_403", "not-an-ip", adminTestToken, http.StatusForbidden},
		{"白名单内但令牌错_401", "10.1.2.3:4444", "bad-token", http.StatusUnauthorized},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := doAdminReq(t, s, http.MethodGet, base, tc.token, tc.remoteAddr)
			if rec.Code != tc.wantCode {
				t.Errorf("remoteAddr=%q status = %d, want %d；body=%s",
					tc.remoteAddr, rec.Code, tc.wantCode, rec.Body.String())
			}
			if tc.wantCode == http.StatusForbidden {
				errResp := decodeAdminError(t, rec)
				if errResp.OK || !strings.Contains(errResp.Error, "allowed-cidrs") {
					t.Errorf("403 响应 = %+v, want ok=false 且 error 包含 allowed-cidrs", errResp)
				}
			}
		})
	}

	// 空白名单不限制来源 IP（仍需令牌）。
	open, _, _, _ := newAdminTestServer(t, true, adminTestToken, nil)
	rec := doAdminReq(t, open, http.MethodGet, base, adminTestToken, "203.0.113.55:3333")
	if rec.Code != http.StatusOK {
		t.Errorf("空 allowed-cidrs 时任意来源应 200，实际 status=%d body=%s", rec.Code, rec.Body.String())
	}
}

// TestAdminMethodNotAllowedAndUnknownPath 验证方法 405 + Allow: GET, DELETE、
// 未知管理子路径 404，以及鉴权优先于方法检查。
func TestAdminMethodNotAllowedAndUnknownPath(t *testing.T) {
	s, _, _, _ := newAdminTestServer(t, true, adminTestToken, nil)
	valid := "/_proxy-cache/admin/v1/docker-cache?image=adockero/proxy-cache"

	for _, method := range []string{http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodHead} {
		rec := doAdminReq(t, s, method, valid, adminTestToken, "")
		if rec.Code != http.StatusMethodNotAllowed {
			t.Errorf("method=%s status = %d, want 405；body=%s", method, rec.Code, rec.Body.String())
		}
		if allow := rec.Header().Get("Allow"); allow != "GET, DELETE" {
			t.Errorf("method=%s Allow = %q, want %q", method, allow, "GET, DELETE")
		}
		errResp := decodeAdminError(t, rec)
		if errResp.OK {
			t.Errorf("method=%s 405 响应 ok = true, want false", method)
		}
	}

	// 未带令牌的方法错误请求应先返回 401（鉴权先于方法分发）。
	recNoAuth := doAdminReq(t, s, http.MethodPost, valid, "", "")
	if recNoAuth.Code != http.StatusUnauthorized {
		t.Errorf("无令牌 POST status = %d, want 401（鉴权先于方法校验）", recNoAuth.Code)
	}

	// 未知管理子路径一律 404（带合法令牌）。
	unknownPaths := []string{
		"/_proxy-cache/admin/v1/unknown",
		"/_proxy-cache/admin/v1/",
		"/_proxy-cache/admin/v1/docker-cache/extra",
		"/_proxy-cache/admin/v1/docker-cache2",
	}
	for _, p := range unknownPaths {
		rec := doAdminReq(t, s, http.MethodGet, p, adminTestToken, "")
		if rec.Code != http.StatusNotFound {
			t.Errorf("未知子路径 %q status = %d, want 404；body=%s", p, rec.Code, rec.Body.String())
		}
		errResp := decodeAdminError(t, rec)
		if errResp.OK {
			t.Errorf("未知子路径 %q 404 响应 ok = true, want false", p)
		}
	}
}

// TestAdminQueryParsing 表驱动验证 parseAdminDockerQuery 的参数解析、归一化与校验规则。
func TestAdminQueryParsing(t *testing.T) {
	// 构造 50 / 51 个唯一 image 与 digest 的查询串。
	makeRepeated := func(key, prefix string, n int, upper bool) string {
		parts := make([]string, 0, n)
		for i := 0; i < n; i++ {
			if key == "image" {
				parts = append(parts, fmt.Sprintf("image=%s%d", prefix, i))
			} else {
				d := "sha256:" + fmt.Sprintf("%064x", i)
				if upper {
					d = strings.ToUpper(d)
				}
				parts = append(parts, "digest="+d)
			}
		}
		return strings.Join(parts, "&")
	}

	type wantFilter struct {
		images  []string
		host    string
		digests []string
		scope   string
	}
	tests := []struct {
		name        string
		method      string
		query       string
		wantErr     string
		wantFilter  wantFilter
		wantLimit   int
		wantDryRun  bool
		wantNoError bool
	}{
		{
			name: "单image_GET默认dry_run", method: http.MethodGet, query: "image=adockero/proxy-cache",
			wantNoError: true, wantFilter: wantFilter{images: []string{"adockero/proxy-cache"}}, wantLimit: 200, wantDryRun: true,
		},
		{
			name: "重复image去重批量", method: http.MethodGet,
			query:       "image=adockero/proxy-cache&image=library/nginx&image=adockero/proxy-cache",
			wantNoError: true,
			wantFilter:  wantFilter{images: []string{"adockero/proxy-cache", "library/nginx"}},
			wantLimit:   200, wantDryRun: true,
		},
		{
			name: "image含空格trim且host大小写归一化", method: http.MethodGet,
			query:       "image=%20adockero/proxy-cache%20&host=REGISTRY.Example%3A5480",
			wantNoError: true,
			wantFilter:  wantFilter{images: []string{"adockero/proxy-cache"}, host: "registry.example:5480"},
			wantLimit:   200, wantDryRun: true,
		},
		{
			name: "DELETE默认dry_run_false", method: http.MethodDelete, query: "image=library/nginx",
			wantNoError: true, wantFilter: wantFilter{images: []string{"library/nginx"}}, wantLimit: 200, wantDryRun: false,
		},
		{
			name: "DELETE_dry_run_true", method: http.MethodDelete, query: "image=library/nginx&dry_run=true",
			wantNoError: true, wantFilter: wantFilter{images: []string{"library/nginx"}}, wantLimit: 200, wantDryRun: true,
		},
		{
			name: "GET_dry_run始终true", method: http.MethodGet, query: "image=library/nginx&dry_run=false",
			wantNoError: true, wantFilter: wantFilter{images: []string{"library/nginx"}}, wantLimit: 200, wantDryRun: true,
		},
		{
			name: "digest大写归一化小写", method: http.MethodGet,
			query:       "digest=" + adminTestDigest("A"),
			wantNoError: true,
			wantFilter:  wantFilter{digests: []string{adminTestDigest("a")}},
			wantLimit:   200, wantDryRun: true,
		},
		{
			name: "digest前缀SHA256大写容忍并归一化", method: http.MethodGet,
			query:       "digest=SHA256:" + strings.Repeat("B", 64),
			wantNoError: true,
			wantFilter:  wantFilter{digests: []string{adminTestDigest("b")}},
			wantLimit:   200, wantDryRun: true,
		},
		{
			name: "重复digest大小写去重", method: http.MethodGet,
			query:       "digest=" + adminTestDigest("A") + "&digest=" + adminTestDigest("a"),
			wantNoError: true,
			wantFilter:  wantFilter{digests: []string{adminTestDigest("a")}},
			wantLimit:   200, wantDryRun: true,
		},
		{
			name: "scope_docker", method: http.MethodDelete, query: "scope=docker",
			wantNoError: true, wantFilter: wantFilter{scope: "docker"}, wantLimit: 200, wantDryRun: false,
		},
		{
			name: "scope大写归一化", method: http.MethodGet, query: "scope=DOCKER",
			wantNoError: true, wantFilter: wantFilter{scope: "docker"}, wantLimit: 200, wantDryRun: true,
		},
		{
			name: "limit自定义", method: http.MethodGet, query: "image=a/b&limit=5",
			wantNoError: true, wantFilter: wantFilter{images: []string{"a/b"}}, wantLimit: 5, wantDryRun: true,
		},
		{
			name: "limit超过上限截断1000", method: http.MethodGet, query: "image=a/b&limit=5000",
			wantNoError: true, wantFilter: wantFilter{images: []string{"a/b"}}, wantLimit: 1000, wantDryRun: true,
		},
		{
			name: "image上限50个通过", method: http.MethodGet, query: makeRepeated("image", "img", 50, false),
			wantNoError: true, wantLimit: 200, wantDryRun: true,
		},
		{
			name: "digest上限50个通过", method: http.MethodGet, query: makeRepeated("digest", "", 50, true),
			wantNoError: true, wantLimit: 200, wantDryRun: true,
		},

		// ---- 非法参数 ----
		{name: "无参数_400", method: http.MethodGet, query: "", wantErr: "至少需要提供"},
		{name: "仅host_400", method: http.MethodGet, query: "host=registry.example:5480", wantErr: "至少需要提供"},
		{name: "tag参数_400", method: http.MethodGet, query: "tag=latest", wantErr: "tag"},
		{name: "tag与image同时传_400", method: http.MethodGet, query: "image=a/b&tag=v1", wantErr: "tag"},
		{name: "repo:tag形态image_400", method: http.MethodGet, query: "image=adockero/proxy-cache:latest", wantErr: "tag"},
		{name: "image为空_400", method: http.MethodGet, query: "image=", wantErr: "不能为空"},
		{name: "image以斜杠开头_400", method: http.MethodGet, query: "image=/adockero/proxy-cache", wantErr: "不能以 / 开头或结尾"},
		{name: "image以斜杠结尾_400", method: http.MethodGet, query: "image=adockero/proxy-cache/", wantErr: "不能以 / 开头或结尾"},
		{name: "image包含点点_400", method: http.MethodGet, query: "image=adockero/../proxy-cache", wantErr: ".."},
		{name: "digest为空_400", method: http.MethodGet, query: "digest=", wantErr: "不能为空"},
		{name: "digest无前缀_400", method: http.MethodGet, query: "digest=" + strings.Repeat("a", 64), wantErr: "digest 格式非法"},
		{name: "digest长度不足_400", method: http.MethodGet, query: "digest=sha256:" + strings.Repeat("a", 63), wantErr: "digest 格式非法"},
		{name: "digest非十六进制_400", method: http.MethodGet, query: "digest=sha256:" + strings.Repeat("g", 64), wantErr: "digest 格式非法"},
		{name: "digest算法md5_400", method: http.MethodGet, query: "digest=md5:" + strings.Repeat("a", 64), wantErr: "digest 格式非法"},
		{name: "digest多余字符_400", method: http.MethodGet, query: "digest=sha256:" + strings.Repeat("a", 64) + "x", wantErr: "digest 格式非法"},
		{name: "image超过50个_400", method: http.MethodGet, query: makeRepeated("image", "img", 51, false), wantErr: "上限 50"},
		{name: "digest超过50个_400", method: http.MethodGet, query: makeRepeated("digest", "", 51, true), wantErr: "上限 50"},
		{name: "scope非法值_400", method: http.MethodGet, query: "scope=all", wantErr: "仅支持 docker"},
		{name: "scope重复传_400", method: http.MethodGet, query: "scope=docker&scope=docker", wantErr: "只能传递一次"},
		{name: "scope与image混用_400", method: http.MethodDelete, query: "scope=docker&image=a/b", wantErr: "不能与"},
		{name: "scope与host混用_400", method: http.MethodGet, query: "scope=docker&host=registry.example:5480", wantErr: "不能与"},
		{name: "scope与digest混用_400", method: http.MethodGet, query: "scope=docker&digest=" + adminTestDigest("a"), wantErr: "不能与"},
		{name: "limit为0_400", method: http.MethodGet, query: "image=a/b&limit=0", wantErr: "limit"},
		{name: "limit为负数_400", method: http.MethodGet, query: "image=a/b&limit=-3", wantErr: "limit"},
		{name: "limit非数字_400", method: http.MethodGet, query: "image=a/b&limit=abc", wantErr: "limit"},
		{name: "dry_run非法值_400", method: http.MethodDelete, query: "image=a/b&dry_run=maybe", wantErr: "dry_run"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(tt.method, "/_proxy-cache/admin/v1/docker-cache?"+tt.query, nil)
			filter, limit, dryRun, err := parseAdminDockerQuery(req)
			if !tt.wantNoError {
				if err == nil {
					t.Fatalf("parseAdminDockerQuery(query=%q) err = nil, want 非 nil（含 %q）", tt.query, tt.wantErr)
				}
				if !strings.Contains(err.Error(), tt.wantErr) {
					t.Errorf("parseAdminDockerQuery(query=%q) err = %q, want 包含 %q", tt.query, err.Error(), tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("parseAdminDockerQuery(query=%q) 意外报错: %v", tt.query, err)
			}
			if limit != tt.wantLimit {
				t.Errorf("limit = %d, want %d", limit, tt.wantLimit)
			}
			if dryRun != tt.wantDryRun {
				t.Errorf("dryRun = %v, want %v", dryRun, tt.wantDryRun)
			}
			if tt.wantFilter.scope != "" || len(tt.wantFilter.images) > 0 || tt.wantFilter.host != "" || len(tt.wantFilter.digests) > 0 {
				if filter.Scope != tt.wantFilter.scope {
					t.Errorf("filter.Scope = %q, want %q", filter.Scope, tt.wantFilter.scope)
				}
				if filter.Host != tt.wantFilter.host {
					t.Errorf("filter.Host = %q, want %q", filter.Host, tt.wantFilter.host)
				}
				if tt.wantFilter.images != nil {
					if len(filter.Images) != len(tt.wantFilter.images) {
						t.Errorf("filter.Images = %v, want %v", filter.Images, tt.wantFilter.images)
					} else {
						for i := range tt.wantFilter.images {
							if filter.Images[i] != tt.wantFilter.images[i] {
								t.Errorf("filter.Images[%d] = %q, want %q（全部: %v）", i, filter.Images[i], tt.wantFilter.images[i], filter.Images)
							}
						}
					}
				}
				if tt.wantFilter.digests != nil {
					if len(filter.Digests) != len(tt.wantFilter.digests) {
						t.Errorf("filter.Digests = %v, want %v", filter.Digests, tt.wantFilter.digests)
					} else {
						for i := range tt.wantFilter.digests {
							if filter.Digests[i] != tt.wantFilter.digests[i] {
								t.Errorf("filter.Digests[%d] = %q, want %q（全部: %v）", i, filter.Digests[i], tt.wantFilter.digests[i], filter.Digests)
							}
						}
					}
				}
			}
		})
	}
}

// TestDockerEndpointFieldsAndMatchTarget 验证 docker 目标解析与匹配语义：
// image 精确匹配（同前缀不同仓库不误删）、host 大小写不敏感、digest 匹配 manifest/blob、
// scope=docker 只匹配 Docker 路径目标、非 docker/URL 目标不匹配、manifest tag 无 digest。
func TestDockerEndpointFieldsAndMatchTarget(t *testing.T) {
	dm := adminTestDigest("a")
	db := adminTestDigest("b")
	const (
		imgA  = "adockero/proxy-cache"
		imgA2 = "adockero/proxy-cache2"
		imgB  = "library/nginx"
	)

	// dockerEndpointFields 解析结果
	fieldsTests := []struct {
		name       string
		targetKind string
		target     string
		wantImage  string
		wantDigest string
	}{
		{"blob目标解析镜像与digest", cache.TargetKindPath, "v2/" + imgA + "/blobs/" + db, imgA, db},
		{"blob目标带前导斜杠", cache.TargetKindPath, "/v2/" + imgA + "/blobs/" + db, imgA, db},
		{"manifest_digest目标", cache.TargetKindPath, "v2/" + imgA + "/manifests/" + dm, imgA, dm},
		{"manifest_tag目标_只解析镜像无digest", cache.TargetKindPath, "v2/" + imgA + "/manifests/latest", imgA, ""},
		{"多级仓库名", cache.TargetKindPath, "v2/library/nvidia/cuda/blobs/" + db, "library/nvidia/cuda", db},
		{"非docker路径目标_空", cache.TargetKindPath, "api/v1/foo/" + dm, "", ""},
		{"URL目标_空", cache.TargetKindURL, "https://registry.example/v2/" + imgA + "/blobs/" + db, "", ""},
		{"空TargetKind_空", "", "v2/" + imgA + "/blobs/" + db, "", ""},
	}
	for _, tt := range fieldsTests {
		t.Run(tt.name, func(t *testing.T) {
			image, digest := dockerEndpointFields(tt.targetKind, tt.target)
			if image != tt.wantImage || digest != tt.wantDigest {
				t.Errorf("dockerEndpointFields(%q,%q) = (%q,%q), want (%q,%q)",
					tt.targetKind, tt.target, image, digest, tt.wantImage, tt.wantDigest)
			}
		})
	}

	// matchDockerTarget 匹配语义
	matchTests := []struct {
		name     string
		filter   adminDockerFilter
		kind     string
		host     string
		target   string
		want     bool
		scenario string
	}{
		{
			name:   "image精确匹配manifest_digest",
			filter: adminDockerFilter{Images: []string{imgA}},
			kind:   cache.TargetKindPath, host: "registry.example:5480",
			target: "v2/" + imgA + "/manifests/" + dm, want: true,
		},
		{
			name:   "image精确匹配blob",
			filter: adminDockerFilter{Images: []string{imgA}},
			kind:   cache.TargetKindPath, host: "registry.example:5480",
			target: "v2/" + imgA + "/blobs/" + db, want: true,
		},
		{
			name:   "同前缀不同仓库不误删_cache2",
			filter: adminDockerFilter{Images: []string{imgA}},
			kind:   cache.TargetKindPath, host: "registry.example:5480",
			target: "v2/" + imgA2 + "/manifests/" + dm, want: false,
		},
		{
			name:   "同前缀不同仓库不误删_nginx与nginx_ingress",
			filter: adminDockerFilter{Images: []string{imgB}},
			kind:   cache.TargetKindPath, host: "registry.example:5480",
			target: "v2/library/nginx-ingress/manifests/" + dm, want: false,
		},
		{
			name:   "host大小写不敏感匹配",
			filter: adminDockerFilter{Images: []string{imgA}, Host: "registry.example:5480"},
			kind:   cache.TargetKindPath, host: "REGISTRY.EXAMPLE:5480",
			target: "v2/" + imgA + "/blobs/" + db, want: true,
		},
		{
			name:   "host不匹配",
			filter: adminDockerFilter{Images: []string{imgA}, Host: "registry.example:5480"},
			kind:   cache.TargetKindPath, host: "other.example:5480",
			target: "v2/" + imgA + "/blobs/" + db, want: false,
		},
		{
			name:   "host过滤时条目无host不匹配",
			filter: adminDockerFilter{Images: []string{imgA}, Host: "registry.example:5480"},
			kind:   cache.TargetKindPath, host: "",
			target: "v2/" + imgA + "/blobs/" + db, want: false,
		},
		{
			name:   "digest匹配manifest_digest",
			filter: adminDockerFilter{Digests: []string{dm}},
			kind:   cache.TargetKindPath, host: "registry.example:5480",
			target: "v2/" + imgA + "/manifests/" + dm, want: true,
		},
		{
			name:   "digest匹配blob_digest",
			filter: adminDockerFilter{Digests: []string{db}},
			kind:   cache.TargetKindPath, host: "registry.example:5480",
			target: "v2/" + imgA + "/blobs/" + db, want: true,
		},
		{
			name:   "digest不匹配其他digest",
			filter: adminDockerFilter{Digests: []string{dm}},
			kind:   cache.TargetKindPath, host: "registry.example:5480",
			target: "v2/" + imgA + "/blobs/" + db, want: false,
		},
		{
			name:   "digest过滤时manifest_tag无digest不匹配",
			filter: adminDockerFilter{Digests: []string{dm}},
			kind:   cache.TargetKindPath, host: "registry.example:5480",
			target: "v2/" + imgA + "/manifests/latest", want: false,
		},
		{
			name:   "digest大小写不敏感匹配存储的大写digest",
			filter: adminDockerFilter{Digests: []string{dm}},
			kind:   cache.TargetKindPath, host: "registry.example:5480",
			target: "v2/" + imgA + "/manifests/SHA256:" + strings.Repeat("A", 64), want: true,
		},
		{
			name:   "image与digest组合_AND命中",
			filter: adminDockerFilter{Images: []string{imgA}, Digests: []string{db}},
			kind:   cache.TargetKindPath, host: "registry.example:5480",
			target: "v2/" + imgA + "/blobs/" + db, want: true,
		},
		{
			name:   "image与digest组合_镜像对digest错不命中",
			filter: adminDockerFilter{Images: []string{imgA}, Digests: []string{dm}},
			kind:   cache.TargetKindPath, host: "registry.example:5480",
			target: "v2/" + imgA + "/blobs/" + db, want: false,
		},
		{
			name:   "scope_docker匹配Docker路径目标",
			filter: adminDockerFilter{Scope: "docker"},
			kind:   cache.TargetKindPath, host: "registry.example:5480",
			target: "v2/" + imgA + "/blobs/" + db, want: true,
		},
		{
			name:   "scope_docker匹配带前导斜杠v2路径",
			filter: adminDockerFilter{Scope: "docker"},
			kind:   cache.TargetKindPath, host: "registry.example:5480",
			target: "/v2/" + imgA + "/blobs/" + db, want: true,
		},
		{
			name:   "scope_docker不匹配非v2路径目标",
			filter: adminDockerFilter{Scope: "docker"},
			kind:   cache.TargetKindPath, host: "registry.example:5480",
			target: "api/v1/foo", want: false,
		},
		{
			name:   "scope_docker不匹配URL目标",
			filter: adminDockerFilter{Scope: "docker"},
			kind:   cache.TargetKindURL, host: "",
			target: "https://example.com/v2/" + imgA + "/blobs/" + db, want: false,
		},
		{
			name:   "image过滤不匹配URL目标",
			filter: adminDockerFilter{Images: []string{imgA}},
			kind:   cache.TargetKindURL, host: "",
			target: "https://example.com/v2/" + imgA + "/blobs/" + db, want: false,
		},
		{
			name:   "image过滤不匹配空TargetKind旧条目",
			filter: adminDockerFilter{Images: []string{imgA}},
			kind:   "", host: "registry.example:5480",
			target: "v2/" + imgA + "/blobs/" + db, want: false,
		},
	}
	for _, tt := range matchTests {
		t.Run(tt.name, func(t *testing.T) {
			got := matchDockerTarget(tt.filter, tt.kind, tt.host, tt.target)
			if got != tt.want {
				t.Errorf("matchDockerTarget(filter=%+v kind=%q host=%q target=%q) = %v, want %v",
					tt.filter, tt.kind, tt.host, tt.target, got, tt.want)
			}
		})
	}
}

// TestStripAndSanitizeTarget 验证目标串去查询串与完整 URL 脱敏（去 query/userinfo/fragment）。
func TestStripAndSanitizeTarget(t *testing.T) {
	queryCases := map[string]string{
		"v2/app/blobs/sha256:abc":       "v2/app/blobs/sha256:abc",
		"v2/app/manifests/latest?foo=1": "v2/app/manifests/latest",
		"v2/app/manifests/latest?":      "v2/app/manifests/latest",
		"/v2/app/blobs/d?a=1&b=2#frag":  "/v2/app/blobs/d",
	}
	for in, want := range queryCases {
		if got := stripTargetQuery(in); got != want {
			t.Errorf("stripTargetQuery(%q) = %q, want %q", in, got, want)
		}
	}

	urlCases := []struct {
		in   string
		want string
	}{
		{"https://example.com/path/file.yaml?token=secret", "https://example.com/path/file.yaml"},
		{"https://user:pass@example.com/path/file.yaml?token=secret#frag", "https://example.com/path/file.yaml"},
		{"https://example.com/path/file.yaml?x=1&y=2", "https://example.com/path/file.yaml"},
		{"http://example.com:8080/a#frag", "http://example.com:8080/a"},
	}
	for _, tc := range urlCases {
		if got := sanitizeURLTarget(tc.in); got != tc.want {
			t.Errorf("sanitizeURLTarget(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}

	// targetMetadata：路径目标（host 小写 + 去查询串）与完整 URL 目标（脱敏）
	r, _ := http.NewRequest(http.MethodGet, "http://in.example/", nil)
	r.Host = " Registry.Example:5480 "
	kind, host, target := targetMetadata(r, "v2/app/blobs/sha256:abc?foo=1")
	if kind != cache.TargetKindPath || host != "registry.example:5480" || target != "v2/app/blobs/sha256:abc" {
		t.Errorf("targetMetadata(路径目标) = (%q,%q,%q), want (%q,%q,%q)",
			kind, host, target, cache.TargetKindPath, "registry.example:5480", "v2/app/blobs/sha256:abc")
	}
	kindURL, hostURL, targetURL := targetMetadata(r, "https://u:p@example.com/a/b?secret=1#x")
	if kindURL != cache.TargetKindURL || hostURL != "" || targetURL != "https://example.com/a/b" {
		t.Errorf("targetMetadata(URL目标) = (%q,%q,%q), want (%q,%q,%q)",
			kindURL, hostURL, targetURL, cache.TargetKindURL, "", "https://example.com/a/b")
	}
}

// TestFinalizeFetchEntryWritesTargetMetadata 验证代理写缓存链路 finalizeFetchEntry 会把
// 目标归属字段写入元信息（路径目标 host 小写 + 去查询串路径；URL 目标脱敏），且正文回放不变。
func TestFinalizeFetchEntryWritesTargetMetadata(t *testing.T) {
	s, disk, _, _ := newAdminTestServer(t, false, "", nil)
	dm := adminTestDigest("1")

	// ① 路径目标（manifest digest，带查询串）：host 小写、target 去查询串。
	targetPath := "v2/adockero/proxy-cache/manifests/" + dm + "?foo=bar"
	host := "Registry.Example:5480"
	r := httptest.NewRequest(http.MethodGet, "/", nil)
	r.Host = host
	key := cache.Key(config.BuildMatchStr(host, targetPath))
	eff := s.cfg.ResolveOptions(host, targetPath, false)
	ent := &cache.Entry{
		Status:   http.StatusOK,
		Header:   http.Header{"Content-Type": []string{"application/json"}},
		Body:     []byte(`{"schemaVersion":2}`),
		StoredAt: time.Now(),
		Source:   "direct",
	}
	if res := s.finalizeFetchEntry(r, key, targetPath, ent, eff, disk, dockerLogSourceClient); !res.Cached() {
		t.Fatalf("finalizeFetchEntry(路径目标) Cached() = false（res=%+v），want true", res)
	}
	e, oerr := disk.Open(key)
	if oerr != nil {
		t.Fatalf("Open(key=%q) 写缓存后应可读取，意外报错: %v", key, oerr)
	}
	if e.TargetKind != cache.TargetKindPath {
		t.Errorf("TargetKind = %q, want %q", e.TargetKind, cache.TargetKindPath)
	}
	if e.TargetHost != "registry.example:5480" {
		t.Errorf("TargetHost = %q, want %q（小写归一化）", e.TargetHost, "registry.example:5480")
	}
	wantTarget := "v2/adockero/proxy-cache/manifests/" + dm
	if e.Target != wantTarget {
		t.Errorf("Target = %q, want %q（去掉查询串）", e.Target, wantTarget)
	}
	body, berr := e.BodyBytes()
	_ = e.Close()
	if berr != nil || string(body) != `{"schemaVersion":2}` {
		t.Errorf("BodyBytes = %q (err=%v), want %q", body, berr, `{"schemaVersion":2}`)
	}

	// ② 完整 URL 目标（含 query/userinfo/fragment）：脱敏为 scheme://host/path。
	targetURL := "https://user:pass@example.com/user/repo/file.yaml?token=secret#frag"
	urlKey := cache.Key(targetURL)
	rURL := httptest.NewRequest(http.MethodGet, "/", nil)
	rURL.Host = "proxy.local"
	effURL := s.cfg.ResolveOptions(rURL.Host, targetURL, true)
	entURL := &cache.Entry{
		Status:   http.StatusOK,
		Header:   http.Header{"Content-Type": []string{"text/plain"}},
		Body:     []byte("web-content"),
		StoredAt: time.Now(),
		Source:   "direct",
	}
	if res := s.finalizeFetchEntry(rURL, urlKey, targetURL, entURL, effURL, disk, dockerLogSourceClient); !res.Cached() {
		t.Fatalf("finalizeFetchEntry(URL目标) Cached() = false（res=%+v），want true", res)
	}
	eURL, oerr2 := disk.Open(urlKey)
	if oerr2 != nil {
		t.Fatalf("Open(urlKey=%q) 写缓存后应可读取，意外报错: %v", urlKey, oerr2)
	}
	if eURL.TargetKind != cache.TargetKindURL {
		t.Errorf("URL 条目 TargetKind = %q, want %q", eURL.TargetKind, cache.TargetKindURL)
	}
	if eURL.TargetHost != "" {
		t.Errorf("URL 条目 TargetHost = %q, want 空串", eURL.TargetHost)
	}
	if eURL.Target != "https://example.com/user/repo/file.yaml" {
		t.Errorf("URL 条目 Target = %q, want %q（脱敏去 query/userinfo/fragment）",
			eURL.Target, "https://example.com/user/repo/file.yaml")
	}
	if strings.Contains(eURL.Target, "secret") || strings.Contains(eURL.Target, "pass") {
		t.Errorf("URL 条目 Target 不应包含敏感片段，实际: %q", eURL.Target)
	}
	bodyURL, berr2 := eURL.BodyBytes()
	_ = eURL.Close()
	if berr2 != nil || string(bodyURL) != "web-content" {
		t.Errorf("URL 条目 BodyBytes = %q (err=%v), want web-content", bodyURL, berr2)
	}
}

// TestFinalizeFetchEntryStaleTicketRejectedAndNewWriteAllowed 验证写令牌与删除代际在
// 代理写缓存链路的接入：旧下载持令牌写入时若期间被删除则被拒、不落盘、写 Info 日志；
// 删除后新请求领取新令牌可重新写入。
func TestFinalizeFetchEntryStaleTicketRejectedAndNewWriteAllowed(t *testing.T) {
	s, disk, _, buf := newAdminTestServer(t, false, "", nil)
	dm := adminTestDigest("2")
	target := "v2/adockero/proxy-cache/manifests/" + dm
	host := "registry.example:5480"
	key := cache.Key(config.BuildMatchStr(host, target))
	eff := s.cfg.ResolveOptions(host, target, false)

	// 下载开始：领取旧写令牌；期间执行删除（推进代际）。
	ticket := disk.BeginWrite(key)
	disk.DeleteKey(key)

	r := httptest.NewRequest(http.MethodGet, "/", nil)
	r.Host = host
	r = withWriteTicket(r, ticket)
	ent := &cache.Entry{
		Status: http.StatusOK, Header: http.Header{"Content-Type": []string{"application/json"}},
		Body: []byte(`{"stale":true}`), StoredAt: time.Now(), Source: "direct",
	}
	if res := s.finalizeFetchEntry(r, key, target, ent, eff, disk, dockerLogSourceClient); !res.Stale() || res.Cached() || res.Failed() || res.status != fetchFinalizeStale {
		t.Errorf("finalizeFetchEntry(旧令牌) Stale=%v Cached=%v Failed=%v status=%v（res=%+v），want Stale=true Cached=false Failed=false（删除后写入应被拒）",
			res.Stale(), res.Cached(), res.Failed(), res.status, res)
	} else if !errors.Is(res.Error(), cache.ErrWriteStale) {
		t.Errorf("finalizeFetchEntry(旧令牌) Error() = %v, want ErrWriteStale", res.Error())
	}
	if _, serr := os.Stat(disk.FilePath(key)); !os.IsNotExist(serr) {
		t.Errorf("旧令牌写入不应落盘，Stat(file=%q) err = %v, want NotExist", disk.FilePath(key), serr)
	}
	if lines := logLinesOf(buf.String(), "缓存写入因删除失效"); len(lines) == 0 {
		t.Errorf("旧令牌写入应输出「缓存写入因删除失效」日志，实际: %s", buf.String())
	} else if !strings.Contains(lines[0], "level=INFO") {
		t.Errorf("旧令牌写入的「缓存写入因删除失效」应为 Info 日志，实际: %s", lines[0])
	}
	ticket.End()

	// 删除后新请求领取新令牌：可正常写入。
	fresh := disk.BeginWrite(key)
	r2 := withWriteTicket(httptest.NewRequest(http.MethodGet, "/", nil), fresh)
	r2.Host = host
	ent2 := &cache.Entry{
		Status: http.StatusOK, Header: http.Header{"Content-Type": []string{"application/json"}},
		Body: []byte(`{"fresh":true}`), StoredAt: time.Now(), Source: "direct",
	}
	if res := s.finalizeFetchEntry(r2, key, target, ent2, eff, disk, dockerLogSourceClient); !res.Cached() {
		t.Errorf("finalizeFetchEntry(新令牌) Cached() = false（res=%+v），want true（删除后新请求可重新写入）", res)
	}
	fresh.End()
	e, oerr := disk.Open(key)
	if oerr != nil {
		t.Fatalf("新令牌写入后 Open(key=%q) 意外报错: %v", key, oerr)
	}
	if e.TargetKind != cache.TargetKindPath || e.TargetHost != host || e.Target != target {
		t.Errorf("新令牌写入条目目标字段 = (%q,%q,%q), want (%q,%q,%q)",
			e.TargetKind, e.TargetHost, e.Target, cache.TargetKindPath, host, target)
	}
	_ = e.Close()
}

// TestLegacyPartMetaStillValidates 验证旧 PartMeta（无目标字段）仍通过本地完整性校验
// （partMetaMatchesFile），新 PartMeta 带目标字段同样通过；读取旧元数据目标字段为空。
func TestLegacyPartMetaStillValidates(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "cache")
	disk, err := cache.New(dir)
	if err != nil {
		t.Fatalf("cache.New(dir=%q) 意外报错: %v", dir, err)
	}
	key := cache.Key("http://registry.example:5480/v2/app/blobs/" + adminTestDigest("c"))
	digest := adminTestDigest("c")
	content := []byte("hello")
	if werr := os.WriteFile(disk.PartPath(key), content, 0o644); werr != nil {
		t.Fatalf("写半截文件失败: %v", werr)
	}
	sum := sha256.Sum256(content)
	sumHex := hex.EncodeToString(sum[:])

	// 旧半截元数据（手写 JSON，无 target 字段、版本 2）。
	legacyJSON := fmt.Sprintf(`{"version":%d,"key":%q,"digest":%q,"size":%d,"sha256":%q,"updated_at":1700000000}`,
		cache.PartMetaVersion, key, digest, len(content), sumHex)
	if werr := os.WriteFile(disk.PartMetaPath(key), []byte(legacyJSON), 0o644); werr != nil {
		t.Fatalf("写旧 PartMeta 文件失败: %v", werr)
	}
	mu := disk.PartLock(key)
	mu.Lock()
	okOld := partMetaMatchesFile(disk, key, digest, int64(len(content)))
	mu.Unlock()
	if !okOld {
		t.Error("partMetaMatchesFile(旧 PartMeta 无目标字段) = false, want true（旧半截仍可续传）")
	}
	oldMeta, rerr := disk.ReadPartMeta(key)
	if rerr != nil {
		t.Fatalf("ReadPartMeta(旧 PartMeta) 意外报错: %v", rerr)
	}
	if oldMeta.TargetKind != "" || oldMeta.Host != "" || oldMeta.Target != "" {
		t.Errorf("旧 PartMeta 目标字段 = (%q,%q,%q), want 全空",
			oldMeta.TargetKind, oldMeta.Host, oldMeta.Target)
	}

	// 新 PartMeta 带目标字段：同样通过完整性校验。
	if merr := disk.WritePartMeta(key, cache.PartMeta{
		Digest: digest, Size: int64(len(content)), SHA256: sumHex,
		TargetKind: cache.TargetKindPath, Host: "registry.example:5480",
		Target: "v2/app/blobs/" + digest, UpdatedAt: time.Now().Unix(),
	}); merr != nil {
		t.Fatalf("WritePartMeta(新目标字段) 意外报错: %v", merr)
	}
	mu.Lock()
	okNew := partMetaMatchesFile(disk, key, digest, int64(len(content)))
	mu.Unlock()
	if !okNew {
		t.Error("partMetaMatchesFile(新 PartMeta 带目标字段) = false, want true")
	}
	newMeta, rerr2 := disk.ReadPartMeta(key)
	if rerr2 != nil {
		t.Fatalf("ReadPartMeta(新 PartMeta) 意外报错: %v", rerr2)
	}
	if newMeta.TargetKind != cache.TargetKindPath || newMeta.Host != "registry.example:5480" ||
		newMeta.Target != "v2/app/blobs/"+digest {
		t.Errorf("新 PartMeta 目标字段 = (%q,%q,%q), want (%q,%q,%q)",
			newMeta.TargetKind, newMeta.Host, newMeta.Target,
			cache.TargetKindPath, "registry.example:5480", "v2/app/blobs/"+digest)
	}
}
