package proxy

// target_metadata_review_test.go —— 目标归属判定与脱敏审查修复补充单测：
//   - targetMetadata 路径目标查询串含 "://" 仍判为目标 path、Host 正常、Target 去查询串；
//   - updatePartialPartMeta 同场景正确且剥离查询串；无 Host 保持 legacy 空字段、有 Host 兜底补齐；
//   - partTargetFields/savePartialPart 无 Host 保持 legacy 全空、有 Host 写入 path+host+target；
//   - sanitizeURLTarget 解析失败/scheme 缺失回退同样剥离 user:pass@（结果与明细不出现凭据）；
//   - 管理命令 items 不出现查询串中的账号密码。

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"proxy-cache/cache"
	"proxy-cache/config"
)

// TestTargetMetadataPathWithSchemeInQuery 验证路径目标查询串含 "://" 时仍按路径目标
// 处理（与 ExtractTarget 的 fullURL 语义一致），Host 归一化、Target 去除查询串。
func TestTargetMetadataPathWithSchemeInQuery(t *testing.T) {
	r := httptest.NewRequest(http.MethodGet, "http://in.example/", nil)
	r.Host = " Registry.Example:5480 "
	target := "v2/app/blobs/sha256:abc?next=http://user:pass@evil.example/x&y=1"
	kind, host, tgt := targetMetadata(r, target)
	if kind != cache.TargetKindPath {
		t.Errorf("targetMetadata(路径目标含://查询串) kind = %q, want %q", kind, cache.TargetKindPath)
	}
	if host != "registry.example:5480" {
		t.Errorf("targetMetadata(路径目标含://查询串) host = %q, want %q", host, "registry.example:5480")
	}
	if tgt != "v2/app/blobs/sha256:abc" {
		t.Errorf("targetMetadata(路径目标含://查询串) target = %q, want %q（去除查询串）", tgt, "v2/app/blobs/sha256:abc")
	}
	if strings.Contains(tgt, "user") || strings.Contains(tgt, "pass") || strings.Contains(tgt, "evil.example") {
		t.Errorf("targetMetadata Target 不应保留查询串内容，实际: %q", tgt)
	}
}

// TestSanitizeURLTargetFallbackStripsUserInfo 验证 sanitizeURLTarget 解析失败或缺失
// scheme/host 时的回退同样剥离 userinfo 与查询串/fragment，不泄露账号密码。
func TestSanitizeURLTargetFallbackStripsUserInfo(t *testing.T) {
	cases := []struct {
		name string
		in   string
		want string
	}{
		{
			name: "缺失scheme回退剥离userinfo与query",
			in:   "//user:pass@example.com/path/file?token=secret#frag",
			want: "//example.com/path/file",
		},
		{
			name: "解析失败回退剥离userinfo与query",
			in:   "https://user:pass@example.com/%zz?token=secret",
			want: "https://example.com/%zz",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := sanitizeURLTarget(tc.in)
			if got != tc.want {
				t.Errorf("sanitizeURLTarget(%q) = %q, want %q", tc.in, got, tc.want)
			}
			for _, leak := range []string{"user", "pass", "secret", "token"} {
				if strings.Contains(got, leak) {
					t.Errorf("sanitizeURLTarget(%q) = %q 不应包含 %q", tc.in, got, leak)
				}
			}
		})
	}
}

// TestUpdatePartialPartMetaTargetFields 验证 updatePartialPartMeta：
//   - 路径目标查询串含 "://" 仍写 TargetKind=path、Host 来自 extra.host（小写归一化）、
//     Target 剥离查询串，来源主机脱敏；
//   - 无 Host 的路径目标保持目标字段全空（legacy）；
//   - 有 Host 时兜底补齐 path + 目标（无显式目标字段也能从 target 推导）。
func TestUpdatePartialPartMetaTargetFields(t *testing.T) {
	s := newPartialTestServer(t)
	disk, err := cache.New(t.TempDir())
	if err != nil {
		t.Fatalf("cache.New() 意外报错: %v", err)
	}
	digest := adminTestDigest("a")
	data := []byte("partial-prefix-data")

	t.Run("查询串含scheme_Host小写_剥离查询串", func(t *testing.T) {
		key := cache.Key("http://registry.example:5480/v2/app/blobs/" + digest)
		if werr := os.WriteFile(disk.PartPath(key), data, 0o644); werr != nil {
			t.Fatalf("写半截失败: %v", werr)
		}
		h := sha256.New()
		_, _ = h.Write(data)
		target := "v2/app/blobs/" + digest + "?next=http://user:pass@evil.example/x"
		source := "https://upstream.example/candidate?token=secret"
		s.updatePartialPartMeta(disk, key, target, source, int64(len(data)), h, nil,
			partMetaWriteExtra{host: " Registry.Example:5480 "})
		meta, rerr := disk.ReadPartMeta(key)
		if rerr != nil {
			t.Fatalf("ReadPartMeta() 意外报错: %v", rerr)
		}
		if meta.TargetKind != cache.TargetKindPath {
			t.Errorf("TargetKind = %q, want %q", meta.TargetKind, cache.TargetKindPath)
		}
		if meta.Host != "registry.example:5480" {
			t.Errorf("Host = %q, want %q（小写归一化）", meta.Host, "registry.example:5480")
		}
		if meta.Target != "v2/app/blobs/"+digest {
			t.Errorf("Target = %q, want %q（剥离查询串）", meta.Target, "v2/app/blobs/"+digest)
		}
		if meta.SourceHost != "https://upstream.example" {
			t.Errorf("SourceHost = %q, want %q（脱敏来源主机）", meta.SourceHost, "https://upstream.example")
		}
		if strings.Contains(meta.Target+meta.SourceHost, "user") || strings.Contains(meta.Target+meta.SourceHost, "pass") ||
			strings.Contains(meta.Target+meta.SourceHost, "secret") {
			t.Errorf("PartMeta 不应含凭据/查询串：target=%q source_host=%q", meta.Target, meta.SourceHost)
		}
	})

	t.Run("无Host保持legacy空目标字段", func(t *testing.T) {
		key := cache.Key("http://registry.example:5480/v2/nohost/blobs/" + digest)
		if werr := os.WriteFile(disk.PartPath(key), data, 0o644); werr != nil {
			t.Fatalf("写半截失败: %v", werr)
		}
		h := sha256.New()
		_, _ = h.Write(data)
		target := "v2/nohost/blobs/" + digest
		s.updatePartialPartMeta(disk, key, target, "", int64(len(data)), h, nil)
		meta, rerr := disk.ReadPartMeta(key)
		if rerr != nil {
			t.Fatalf("ReadPartMeta() 意外报错: %v", rerr)
		}
		if meta.TargetKind != "" || meta.Host != "" || meta.Target != "" {
			t.Errorf("无 Host 路径目标 TargetKind/Host/Target = (%q,%q,%q), want 全空（legacy）",
				meta.TargetKind, meta.Host, meta.Target)
		}
		if meta.Digest != digest || meta.Size != int64(len(data)) || meta.SHA256 != hex.EncodeToString(h.Sum(nil)) {
			t.Errorf("无 Host 也应按原字段落盘：digest=%q size=%d sha=%q", meta.Digest, meta.Size, meta.SHA256)
		}
	})
}

// TestPartMetaTargetFieldsNoHostLegacyAndHostFallback 验证 partTargetFields / savePartialPart：
//   - 无 Host 的路径目标（withTarget 后 Host 为空）半截元数据目标字段全空（按 legacy 处理）；
//   - 有 Host 时写入 TargetKind=path、Host 归一化、Target 去查询串；
//   - 仅 image/digest 的旧调用方（无目标字段）不生成「path 类型但无 Host」的半截。
func TestPartMetaTargetFieldsNoHostLegacyAndHostFallback(t *testing.T) {
	s := newPartialTestServer(t)
	disk, err := cache.New(t.TempDir())
	if err != nil {
		t.Fatalf("cache.New() 意外报错: %v", err)
	}
	digest := adminTestDigest("b")
	data := []byte("hello-prefix")
	targetQS := "v2/app/demo/blobs/" + digest + "?redirect=http://evil.example/x"

	// 旧调用方仅 image/digest：无 Host，目标字段必须全空。
	oldFields := dockerLogInfo{image: "app/demo", digest: digest}
	k, h, tg := oldFields.partTargetFields()
	if k != "" || h != "" || tg != "" {
		t.Errorf("partTargetFields(仅 image/digest 无 Host) = (%q,%q,%q), want 全空", k, h, tg)
	}

	// 无 Host 请求的 withTarget：目标字段全空，savePartialPart 落盘为 legacy。
	rNoHost := httptest.NewRequest(http.MethodGet, "http://example.invalid/", nil)
	rNoHost.Host = ""
	labNoHost := dockerLogInfo{image: "app/demo", digest: digest}.withTarget(rNoHost, targetQS)
	k, h, tg = labNoHost.partTargetFields()
	if k != "" || h != "" || tg != "" {
		t.Errorf("partTargetFields(路径目标无 Host) = (%q,%q,%q), want 全空（legacy）", k, h, tg)
	}
	keyNoHost := cache.Key("http://example.invalid/" + targetQS)
	if !s.savePartialPart(disk, keyNoHost, data, labNoHost) {
		t.Fatal("savePartialPart(无 Host 路径目标) = false, want true（半截仍应保留为 legacy）")
	}
	metaNoHost, rerr := disk.ReadPartMeta(keyNoHost)
	if rerr != nil {
		t.Fatalf("ReadPartMeta(无 Host) 意外报错: %v", rerr)
	}
	if metaNoHost.TargetKind != "" || metaNoHost.Host != "" || metaNoHost.Target != "" {
		t.Errorf("无 Host 半截元信息目标字段 = (%q,%q,%q), want 全空",
			metaNoHost.TargetKind, metaNoHost.Host, metaNoHost.Target)
	}

	// 有 Host 请求的 withTarget：写入 path + Host（小写）+ 去查询串 Target。
	rHost := httptest.NewRequest(http.MethodGet, "http://registry.example:5480/", nil)
	rHost.Host = " Registry.Example:5480 "
	labHost := dockerLogInfo{image: "app/demo", digest: digest}.withTarget(rHost, targetQS)
	k, h, tg = labHost.partTargetFields()
	if k != cache.TargetKindPath || h != "registry.example:5480" || tg != "v2/app/demo/blobs/"+digest {
		t.Errorf("partTargetFields(有 Host) = (%q,%q,%q), want (%q,%q,%q)",
			k, h, tg, cache.TargetKindPath, "registry.example:5480", "v2/app/demo/blobs/"+digest)
	}
	keyHost := cache.Key("http://registry.example:5480/" + targetQS)
	if !s.savePartialPart(disk, keyHost, data, labHost) {
		t.Fatal("savePartialPart(有 Host 路径目标) = false, want true")
	}
	metaHost, rerr2 := disk.ReadPartMeta(keyHost)
	if rerr2 != nil {
		t.Fatalf("ReadPartMeta(有 Host) 意外报错: %v", rerr2)
	}
	if metaHost.TargetKind != cache.TargetKindPath || metaHost.Host != "registry.example:5480" ||
		metaHost.Target != "v2/app/demo/blobs/"+digest {
		t.Errorf("有 Host 半截元信息目标字段 = (%q,%q,%q), want (%q,%q,%q)",
			metaHost.TargetKind, metaHost.Host, metaHost.Target,
			cache.TargetKindPath, "registry.example:5480", "v2/app/demo/blobs/"+digest)
	}
}

// TestAdminItemsDoNotExposeCredentials 验证经代理写缓存链路落入元信息的路径目标
// 查询串（含账号密码）不会出现在管理命令 items 的 target/host 等字段与响应中。
func TestAdminItemsDoNotExposeCredentials(t *testing.T) {
	s, disk, _, _ := newAdminTestServer(t, true, adminTestToken, nil)
	const host = "registry.example:5480"
	const img = "adockero/proxy-cache"
	body := bytes.Repeat([]byte("z"), 16)
	digest := realDigestOf(body)
	target := "v2/" + img + "/blobs/" + digest + "?redirect=http://user:pass@evil.example/x&token=secret"
	r := httptest.NewRequest(http.MethodGet, "/", nil)
	r.Host = host
	key := cache.Key(config.BuildMatchStr(host, target))
	eff := s.cfg.ResolveOptions(host, target, false)
	ent := &cache.Entry{
		Status:   http.StatusOK,
		Header:   http.Header{"Content-Type": []string{"application/octet-stream"}},
		Body:     body,
		StoredAt: time.Now(),
		Source:   "https://up.example/candidate?token=secret",
	}
	if res := s.finalizeFetchEntry(r, key, target, ent, eff, disk, dockerLogSourceClient); !res.Cached() {
		t.Fatalf("finalizeFetchEntry Cached() = false（res=%+v），want true", res)
	}

	rec := doAdminReq(t, s, http.MethodGet, adminDockerURL("image="+img), adminTestToken, "")
	if rec.Code != http.StatusOK {
		t.Fatalf("GET status = %d, want 200；body=%s", rec.Code, rec.Body.String())
	}
	resp := decodeAdminDockerResp(t, rec)
	if resp.Items == nil || len(*resp.Items) != 1 {
		t.Fatalf("items 数 = %d, want 1", lenOrNeg(resp.Items))
	}
	it := (*resp.Items)[0]
	if it.Target != "v2/"+img+"/blobs/"+digest {
		t.Errorf("item.Target = %q, want %q（剥离查询串）", it.Target, "v2/"+img+"/blobs/"+digest)
	}
	if it.Host != host {
		t.Errorf("item.Host = %q, want %q", it.Host, host)
	}
	raw := rec.Body.String()
	for _, leak := range []string{"user:pass", "pass@", "secret", "evil.example"} {
		if strings.Contains(raw, leak) {
			t.Errorf("items 响应不应出现凭据/查询串片段 %q，实际 body=%s", leak, raw)
		}
	}
}
