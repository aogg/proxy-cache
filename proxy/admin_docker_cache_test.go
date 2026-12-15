package proxy

// admin_docker_cache_test.go —— 删除已缓存 Docker 镜像管理命令的业务单测（HTTP 层）：
//   - GET 查询预览：image 精确匹配（不误删同前缀仓库）、host 大小写不敏感、digest 匹配
//     manifest/blob（大写输入归一化）、scope=docker、legacy 跳过统计、limit 截断；
//   - DELETE 删除：删除条目/part/partmeta 与计数、字节统计、幂等、批量、dry_run、scope、
//     不删 web/legacy/.tmp/无关文件、部分失败 500 与错误明细且其他条目仍被删除；
//   - 并发：DELETE 与半截写入/并发删/并发查询/写令牌写入在 -race 下无竞态。

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"proxy-cache/cache"
	"proxy-cache/config"
)

// adminDockerFixture 管理命令业务测试夹具：预置多镜像/多入站 Host/web/旧条目/半截/无关文件。
type adminDockerFixture struct {
	s    *Server
	disk *cache.Cache
	dir  string
	buf  *bytes.Buffer

	host1 string
	host2 string
	imgA  string
	imgA2 string
	imgB  string

	dmA  string // imgA manifest digest
	dbA  string // imgA blob digest
	dmA2 string // imgA2 manifest digest
	dbA2 string // imgA2 blob digest
	dbB  string // imgB blob digest

	keyA1ManifestH1 string
	keyA2BlobH1     string
	keyA3ManifestH2 string
	keyA4BlobH2     string
	keyA2RepoManH1  string
	keyBBlobH1      string
	keyWeb          string
	keyLegacy       string
	keyPartA        string
	keyPartA2       string
	keyLegacyPart   string
	keyOrphanPart   string
	unrelatedNotes  string
	tmpFile         string
}

// seedAdminPathEntry 写入一条带路径目标归属字段的正式缓存条目，返回缓存键。
func seedAdminPathEntry(t *testing.T, disk *cache.Cache, host, target string, body []byte, storedAt time.Time, ttl time.Duration) string {
	t.Helper()
	key := adminEntryKey(host, target)
	if err := disk.Set(key, &cache.Entry{
		Status:     http.StatusOK,
		Header:     http.Header{"Content-Type": []string{"application/octet-stream"}},
		Body:       body,
		StoredAt:   storedAt,
		TTL:        ttl,
		TargetKind: cache.TargetKindPath,
		TargetHost: strings.ToLower(host),
		Target:     target,
	}); err != nil {
		t.Fatalf("seedAdminPathEntry(host=%q target=%q) Set 失败: %v", host, target, err)
	}
	return key
}

// writeProxyRawV1Entry 按旧版 v1 缓存文件格式（8 字节头 + 元信息 JSON + 正文，无目标字段）
// 直接写盘，用于验证管理命令对升级前旧缓存文件的兼容与 legacy 跳过统计。
func writeProxyRawV1Entry(t *testing.T, path string, storedAt int64, body []byte) {
	t.Helper()
	const formatMagic uint32 = 0x50433101
	metaJSON := `{"version":1,"status":200,"header":{"Content-Type":["application/octet-stream"]},` +
		`"stored_at":` + fmt.Sprintf("%d", storedAt) + `,"ttl_seconds":0}`
	mj := []byte(metaJSON)
	head := make([]byte, 8)
	binary.BigEndian.PutUint32(head[0:4], formatMagic)
	binary.BigEndian.PutUint32(head[4:8], uint32(len(mj)))
	data := append(append(head, mj...), body...)
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatalf("写旧 v1 缓存文件 path=%q 失败: %v", path, err)
	}
}

// seedAdminPart 写入一个半截正文与半截元数据；withTarget=false 时元数据无目标字段（旧半截）。
func seedAdminPart(t *testing.T, disk *cache.Cache, key, host, target, digest string, part []byte, withTarget bool) {
	t.Helper()
	if err := os.WriteFile(disk.PartPath(key), part, 0o644); err != nil {
		t.Fatalf("写半截文件 key=%q 失败: %v", key, err)
	}
	sum := sha256.Sum256(part)
	meta := cache.PartMeta{
		Digest:    digest,
		Size:      int64(len(part)),
		SHA256:    hex.EncodeToString(sum[:]),
		UpdatedAt: time.Now().Unix(),
	}
	if withTarget {
		meta.TargetKind = cache.TargetKindPath
		meta.Host = strings.ToLower(host)
		meta.Target = target
	}
	if err := disk.WritePartMeta(key, meta); err != nil {
		t.Fatalf("写半截元数据 key=%q 失败: %v", key, err)
	}
}

// newAdminDockerFixture 构造启用管理命令且预置全部测试条目的夹具。
func newAdminDockerFixture(t *testing.T) *adminDockerFixture {
	t.Helper()
	s, disk, dir, buf := newAdminTestServer(t, true, adminTestToken, nil)
	fx := &adminDockerFixture{
		s:     s,
		disk:  disk,
		dir:   dir,
		buf:   buf,
		host1: "registry.example:5480",
		host2: "registry2.example:5480",
		imgA:  "adockero/proxy-cache",
		imgA2: "adockero/proxy-cache2",
		imgB:  "library/nginx",
		dmA:   adminTestDigest("a"),
		dbA:   adminTestDigest("b"),
		dmA2:  adminTestDigest("d"),
		dbA2:  adminTestDigest("e"),
		dbB:   adminTestDigest("f"),
	}
	now := time.Now()
	fx.keyA1ManifestH1 = seedAdminPathEntry(t, disk, fx.host1,
		"v2/"+fx.imgA+"/manifests/"+fx.dmA, bytes.Repeat([]byte("1"), 10), now, time.Hour)
	fx.keyA2BlobH1 = seedAdminPathEntry(t, disk, fx.host1,
		"v2/"+fx.imgA+"/blobs/"+fx.dbA, bytes.Repeat([]byte("2"), 20), now, 0)
	fx.keyA3ManifestH2 = seedAdminPathEntry(t, disk, fx.host2,
		"v2/"+fx.imgA+"/manifests/"+fx.dmA, bytes.Repeat([]byte("3"), 30), now, 0)
	fx.keyA4BlobH2 = seedAdminPathEntry(t, disk, fx.host2,
		"v2/"+fx.imgA+"/blobs/"+fx.dbA, bytes.Repeat([]byte("4"), 40), now, 0)
	fx.keyA2RepoManH1 = seedAdminPathEntry(t, disk, fx.host1,
		"v2/"+fx.imgA2+"/manifests/"+fx.dmA2, bytes.Repeat([]byte("5"), 50), now, 0)
	fx.keyBBlobH1 = seedAdminPathEntry(t, disk, fx.host1,
		"v2/"+fx.imgB+"/blobs/"+fx.dbB, bytes.Repeat([]byte("6"), 60), now, 0)

	// web 完整 URL 条目（scope=docker / image 过滤都不应命中）。
	fx.keyWeb = cache.Key("https://example.com/file.yaml")
	if err := disk.Set(fx.keyWeb, &cache.Entry{
		Status: http.StatusOK, Header: http.Header{"Content-Type": []string{"text/plain"}},
		Body: bytes.Repeat([]byte("w"), 70), StoredAt: now, TTL: 0,
		TargetKind: cache.TargetKindURL, Target: "https://example.com/file.yaml",
	}); err != nil {
		t.Fatalf("写入 web 条目失败: %v", err)
	}
	// 旧 v1 缓存条目（手写旧格式文件，无目标字段，legacy 未标记条目）。
	fx.keyLegacy = cache.Key("http://legacy-registry.example/old-entry")
	writeProxyRawV1Entry(t, disk.FilePath(fx.keyLegacy), now.Unix(), bytes.Repeat([]byte("l"), 80))
	// 半截：imgA blob host1（与 keyA2BlobH1 同 key，7 字节）。
	fx.keyPartA = fx.keyA2BlobH1
	seedAdminPart(t, disk, fx.keyPartA, fx.host1, "v2/"+fx.imgA+"/blobs/"+fx.dbA, fx.dbA,
		bytes.Repeat([]byte("p"), 7), true)
	// 半截：imgA2 blob host1（3 字节）。
	fx.keyPartA2 = adminEntryKey(fx.host1, "v2/"+fx.imgA2+"/blobs/"+fx.dbA2)
	seedAdminPart(t, disk, fx.keyPartA2, fx.host1, "v2/"+fx.imgA2+"/blobs/"+fx.dbA2, fx.dbA2,
		bytes.Repeat([]byte("q"), 3), true)
	// 旧半截元数据（无目标字段，legacy 半截）+ 正文。
	fx.keyLegacyPart = cache.Key("http://legacy-registry.example/legacy-part")
	seedAdminPart(t, disk, fx.keyLegacyPart, "", "", "", bytes.Repeat([]byte("r"), 4), false)
	// 无元数据的半截（无法归属，legacy 半截）。
	fx.keyOrphanPart = cache.Key("http://orphan-registry.example/orphan-part")
	if err := os.WriteFile(disk.PartPath(fx.keyOrphanPart), bytes.Repeat([]byte("s"), 5), 0o644); err != nil {
		t.Fatalf("写无元数据半截失败: %v", err)
	}
	// 无关普通文件与 .tmp 临时文件。
	fx.unrelatedNotes = filepath.Join(dir, "notes.txt")
	if err := os.WriteFile(fx.unrelatedNotes, []byte("not-a-cache"), 0o644); err != nil {
		t.Fatalf("写无关文件失败: %v", err)
	}
	fx.tmpFile = filepath.Join(dir, ".tmp-keep")
	if err := os.WriteFile(fx.tmpFile, []byte("tmp"), 0o644); err != nil {
		t.Fatalf("写 .tmp 文件失败: %v", err)
	}
	return fx
}

// assertFileExists 断言文件/路径存在。
func assertFileExists(t *testing.T, path, what string) {
	t.Helper()
	if _, err := os.Stat(path); err != nil {
		t.Errorf("%s 应存在 path=%q，Stat err=%v", what, path, err)
	}
}

// assertFileNotExist 断言文件/路径不存在。
func assertFileNotExist(t *testing.T, path, what string) {
	t.Helper()
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Errorf("%s 应不存在 path=%q，Stat err=%v（want NotExist）", what, path, err)
	}
}

// adminDockerURL 构造管理命令目标路径（docker-cache + 查询串）。
func adminDockerURL(query string) string {
	if query == "" {
		return adminDockerCachePath
	}
	return adminDockerCachePath + "?" + query
}

// TestAdminDockerQueryPreview 验证 GET 查询预览（不删除）的匹配语义、统计、items 与 limit：
//   - image 精确匹配（同前缀不同仓库不误删）、匹配条目/manifest+blob/part/partmeta；
//   - host 大小写不敏感、只匹配指定 Host；
//   - digest 精确匹配 manifest/blob（大写输入归一化）、匹配半截元数据归属；
//   - scope=docker 只匹配 Docker 路径目标（不匹配 web/legacy）；
//   - legacy 跳过统计、无匹配、limit 截断与明细字段。
func TestAdminDockerQueryPreview(t *testing.T) {
	// 基准统计：8 个正式条目（6 docker + web + legacy）+ 7 个半截相关文件 = 15。
	const wantScannedFiles = 15

	t.Run("image精确匹配_不误删同前缀仓库_含半截", func(t *testing.T) {
		fx := newAdminDockerFixture(t)
		rec := doAdminReq(t, fx.s, http.MethodGet,
			adminDockerURL("image="+fx.imgA), adminTestToken, "")
		if rec.Code != http.StatusOK {
			t.Fatalf("GET status = %d, want 200；body=%s", rec.Code, rec.Body.String())
		}
		resp := decodeAdminDockerResp(t, rec)
		if !resp.OK || !resp.DryRun {
			t.Errorf("resp.OK=%v resp.DryRun=%v, want true true", resp.OK, resp.DryRun)
		}
		if resp.Deleted != nil {
			t.Errorf("GET 响应 Deleted = %+v, want nil（不移除字段）", resp.Deleted)
		}
		if resp.Matched.Entries != 4 {
			t.Errorf("Matched.Entries = %d, want 4（imgA 两个 Host 的 manifest+blob）", resp.Matched.Entries)
		}
		if resp.Matched.PartFiles != 1 || resp.Matched.PartMetaFiles != 1 {
			t.Errorf("Matched part/meta = (%d,%d), want (1,1)", resp.Matched.PartFiles, resp.Matched.PartMetaFiles)
		}
		if resp.Matched.Bytes != 10+20+30+40+7 {
			t.Errorf("Matched.Bytes = %d, want %d", resp.Matched.Bytes, 10+20+30+40+7)
		}
		if resp.Skipped.LegacyUntaggedEntries != 1 || resp.Skipped.LegacyUntaggedParts != 2 {
			t.Errorf("Skipped legacy entries/parts = (%d,%d), want (1,2)",
				resp.Skipped.LegacyUntaggedEntries, resp.Skipped.LegacyUntaggedParts)
		}
		if resp.Skipped.Failed != 0 {
			t.Errorf("Skipped.Failed = %d, want 0", resp.Skipped.Failed)
		}
		if resp.Scanned.Dirs != 1 || resp.Scanned.Files != wantScannedFiles {
			t.Errorf("Scanned dirs/files = (%d,%d), want (1,%d)",
				resp.Scanned.Dirs, resp.Scanned.Files, wantScannedFiles)
		}
		if len(resp.Filters.Images) != 1 || resp.Filters.Images[0] != fx.imgA ||
			resp.Filters.Host != "" || len(resp.Filters.Digests) != 0 || resp.Filters.Scope != "" {
			t.Errorf("Filters = %+v, want images=[%s] host=\"\" digests=[] scope=\"\"", resp.Filters, fx.imgA)
		}
		if resp.Items == nil {
			t.Fatal("GET 响应 Items = nil, want 非 nil")
		}
		items := *resp.Items
		if len(items) != 6 {
			t.Fatalf("items 数 = %d, want 6（4 条目 + part + partmeta），实际=%+v", len(items), items)
		}
		counts := map[string]int{}
		for _, it := range items {
			counts[it.Kind]++
			if it.Key == fx.keyA1ManifestH1 {
				if it.Image != fx.imgA || it.Digest != fx.dmA {
					t.Errorf("item(keyA1) image/digest = (%q,%q), want (%q,%q)", it.Image, it.Digest, fx.imgA, fx.dmA)
				}
				if it.StoredAt == nil || it.ExpiresAt == nil {
					t.Errorf("item(keyA1) stored_at=%v expires_at=%v, want 均非 nil（TTL=1h）", it.StoredAt, it.ExpiresAt)
				}
				if it.SizeBytes != 10 {
					t.Errorf("item(keyA1) size_bytes = %d, want 10", it.SizeBytes)
				}
			}
			if it.Key == fx.keyA2BlobH1 {
				if it.Kind == "entry" {
					if it.Image != fx.imgA || it.Digest != fx.dbA {
						t.Errorf("item(keyA2 entry) image/digest = (%q,%q), want (%q,%q)", it.Image, it.Digest, fx.imgA, fx.dbA)
					}
					if it.StoredAt == nil || it.ExpiresAt != nil {
						t.Errorf("item(keyA2 entry) stored_at=%v expires_at=%v, want stored非nil expires nil（TTL=0）",
							it.StoredAt, it.ExpiresAt)
					}
					if it.SizeBytes != 20 {
						t.Errorf("item(keyA2 entry) size_bytes = %d, want 20", it.SizeBytes)
					}
				}
				if it.Kind == "part" {
					if it.SizeBytes != 7 || it.Image != fx.imgA || it.Digest != fx.dbA {
						t.Errorf("part item = {size:%d image:%q digest:%q}, want {7 %q %q}",
							it.SizeBytes, it.Image, it.Digest, fx.imgA, fx.dbA)
					}
					if it.ExpiresAt != nil {
						t.Errorf("part item expires_at = %v, want nil", it.ExpiresAt)
					}
				}
			}
		}
		if counts["entry"] != 4 || counts["part"] != 1 || counts["partmeta"] != 1 {
			t.Errorf("items kinds 计数 = %v, want entry=4 part=1 partmeta=1", counts)
		}
		// GET 不删除：命中文件仍全部存在。
		for _, path := range []string{
			fx.disk.FilePath(fx.keyA1ManifestH1), fx.disk.FilePath(fx.keyA2BlobH1),
			fx.disk.FilePath(fx.keyA3ManifestH2), fx.disk.FilePath(fx.keyA4BlobH2),
			fx.disk.PartPath(fx.keyPartA), fx.disk.PartMetaPath(fx.keyPartA),
		} {
			assertFileExists(t, path, "GET 预览后命中文件")
		}
	})

	t.Run("host大小写不敏感_只匹配指定Host", func(t *testing.T) {
		fx := newAdminDockerFixture(t)
		rec := doAdminReq(t, fx.s, http.MethodGet,
			adminDockerURL("image="+fx.imgA+"&host=REGISTRY.Example:5480"), adminTestToken, "")
		if rec.Code != http.StatusOK {
			t.Fatalf("GET status = %d, want 200；body=%s", rec.Code, rec.Body.String())
		}
		resp := decodeAdminDockerResp(t, rec)
		if resp.Filters.Host != fx.host1 {
			t.Errorf("Filters.Host = %q, want %q（小写归一化）", resp.Filters.Host, fx.host1)
		}
		if resp.Matched.Entries != 2 {
			t.Errorf("Matched.Entries = %d, want 2（host1 下 imgA manifest+blob）", resp.Matched.Entries)
		}
		if resp.Matched.PartFiles != 1 || resp.Matched.PartMetaFiles != 1 {
			t.Errorf("Matched part/meta = (%d,%d), want (1,1)", resp.Matched.PartFiles, resp.Matched.PartMetaFiles)
		}
		if resp.Matched.Bytes != 10+20+7 {
			t.Errorf("Matched.Bytes = %d, want %d", resp.Matched.Bytes, 10+20+7)
		}
	})

	t.Run("digest大写归一化_匹配manifest与blob与半截", func(t *testing.T) {
		fx := newAdminDockerFixture(t)
		recManifest := doAdminReq(t, fx.s, http.MethodGet,
			adminDockerURL("digest="+strings.ToUpper(fx.dmA)), adminTestToken, "")
		if recManifest.Code != http.StatusOK {
			t.Fatalf("GET(digest manifest) status = %d, want 200；body=%s", recManifest.Code, recManifest.Body.String())
		}
		respManifest := decodeAdminDockerResp(t, recManifest)
		if len(respManifest.Filters.Digests) != 1 || respManifest.Filters.Digests[0] != fx.dmA {
			t.Errorf("Filters.Digests = %v, want [%s]（大写归一化小写）", respManifest.Filters.Digests, fx.dmA)
		}
		if respManifest.Matched.Entries != 2 || respManifest.Matched.PartFiles != 0 || respManifest.Matched.PartMetaFiles != 0 {
			t.Errorf("digest=manifest 匹配条目/半截 = (%d,%d,%d), want (2,0,0)",
				respManifest.Matched.Entries, respManifest.Matched.PartFiles, respManifest.Matched.PartMetaFiles)
		}
		if respManifest.Matched.Bytes != 10+30 {
			t.Errorf("digest=manifest Matched.Bytes = %d, want %d", respManifest.Matched.Bytes, 10+30)
		}

		recBlob := doAdminReq(t, fx.s, http.MethodGet,
			adminDockerURL("digest="+strings.ToUpper(fx.dbA)), adminTestToken, "")
		if recBlob.Code != http.StatusOK {
			t.Fatalf("GET(digest blob) status = %d, want 200；body=%s", recBlob.Code, recBlob.Body.String())
		}
		respBlob := decodeAdminDockerResp(t, recBlob)
		if respBlob.Matched.Entries != 2 || respBlob.Matched.PartFiles != 1 || respBlob.Matched.PartMetaFiles != 1 {
			t.Errorf("digest=blob 匹配条目/半截 = (%d,%d,%d), want (2,1,1)",
				respBlob.Matched.Entries, respBlob.Matched.PartFiles, respBlob.Matched.PartMetaFiles)
		}
		if respBlob.Matched.Bytes != 20+40+7 {
			t.Errorf("digest=blob Matched.Bytes = %d, want %d", respBlob.Matched.Bytes, 20+40+7)
		}
	})

	t.Run("image指定同前缀仓库imgA2只匹配自身", func(t *testing.T) {
		fx := newAdminDockerFixture(t)
		rec := doAdminReq(t, fx.s, http.MethodGet,
			adminDockerURL("image="+fx.imgA2), adminTestToken, "")
		if rec.Code != http.StatusOK {
			t.Fatalf("GET status = %d, want 200；body=%s", rec.Code, rec.Body.String())
		}
		resp := decodeAdminDockerResp(t, rec)
		if resp.Matched.Entries != 1 || resp.Matched.PartFiles != 1 || resp.Matched.PartMetaFiles != 1 {
			t.Errorf("imgA2 匹配条目/半截 = (%d,%d,%d), want (1,1,1)",
				resp.Matched.Entries, resp.Matched.PartFiles, resp.Matched.PartMetaFiles)
		}
		if resp.Matched.Bytes != 50+3 {
			t.Errorf("imgA2 Matched.Bytes = %d, want %d", resp.Matched.Bytes, 50+3)
		}
	})

	t.Run("scope_docker只匹配Docker路径目标不匹配web与legacy", func(t *testing.T) {
		fx := newAdminDockerFixture(t)
		rec := doAdminReq(t, fx.s, http.MethodGet,
			adminDockerURL("scope=docker"), adminTestToken, "")
		if rec.Code != http.StatusOK {
			t.Fatalf("GET(scope=docker) status = %d, want 200；body=%s", rec.Code, rec.Body.String())
		}
		resp := decodeAdminDockerResp(t, rec)
		if resp.Filters.Scope != "docker" {
			t.Errorf("Filters.Scope = %q, want docker", resp.Filters.Scope)
		}
		if resp.Matched.Entries != 6 || resp.Matched.PartFiles != 2 || resp.Matched.PartMetaFiles != 2 {
			t.Errorf("scope=docker 匹配条目/半截 = (%d,%d,%d), want (6,2,2)",
				resp.Matched.Entries, resp.Matched.PartFiles, resp.Matched.PartMetaFiles)
		}
		if resp.Matched.Bytes != 10+20+30+40+50+60+7+3 {
			t.Errorf("scope=docker Matched.Bytes = %d, want %d",
				resp.Matched.Bytes, 10+20+30+40+50+60+7+3)
		}
		if resp.Skipped.LegacyUntaggedEntries != 1 || resp.Skipped.LegacyUntaggedParts != 2 {
			t.Errorf("Skipped legacy = (%d,%d), want (1,2)",
				resp.Skipped.LegacyUntaggedEntries, resp.Skipped.LegacyUntaggedParts)
		}
		if resp.Items == nil {
			t.Fatal("GET(scope=docker) Items = nil, want 非 nil")
		}
		for _, it := range *resp.Items {
			if it.Key == fx.keyWeb || it.Key == fx.keyLegacy {
				t.Errorf("scope=docker 不应匹配 web/legacy 条目，实际命中 item=%+v", it)
			}
		}
	})

	t.Run("无匹配返回空统计且legacy仍统计", func(t *testing.T) {
		fx := newAdminDockerFixture(t)
		rec := doAdminReq(t, fx.s, http.MethodGet,
			adminDockerURL("image=does-not-exist"), adminTestToken, "")
		if rec.Code != http.StatusOK {
			t.Fatalf("GET status = %d, want 200；body=%s", rec.Code, rec.Body.String())
		}
		resp := decodeAdminDockerResp(t, rec)
		if resp.Matched.Entries != 0 || resp.Matched.PartFiles != 0 || resp.Matched.PartMetaFiles != 0 || resp.Matched.Bytes != 0 {
			t.Errorf("无匹配 Matched = %+v, want 全 0", resp.Matched)
		}
		if resp.Items == nil || len(*resp.Items) != 0 {
			t.Errorf("无匹配 Items = %v, want 非 nil 空数组", resp.Items)
		}
		if resp.Skipped.LegacyUntaggedEntries != 1 || resp.Skipped.LegacyUntaggedParts != 2 {
			t.Errorf("无匹配 Skipped legacy = (%d,%d), want (1,2)",
				resp.Skipped.LegacyUntaggedEntries, resp.Skipped.LegacyUntaggedParts)
		}
	})

	t.Run("limit截断明细不影响统计", func(t *testing.T) {
		fx := newAdminDockerFixture(t)
		rec := doAdminReq(t, fx.s, http.MethodGet,
			adminDockerURL("image="+fx.imgA+"&limit=2"), adminTestToken, "")
		if rec.Code != http.StatusOK {
			t.Fatalf("GET(limit=2) status = %d, want 200；body=%s", rec.Code, rec.Body.String())
		}
		resp := decodeAdminDockerResp(t, rec)
		if resp.Items == nil || len(*resp.Items) != 2 {
			t.Errorf("limit=2 Items 长度 = %d, want 2", lenOrNeg(resp.Items))
		}
		if resp.Matched.Entries != 4 || resp.Matched.PartFiles != 1 || resp.Matched.PartMetaFiles != 1 {
			t.Errorf("limit=2 匹配统计 = (%d,%d,%d), want (4,1,1)（统计不受 limit 影响）",
				resp.Matched.Entries, resp.Matched.PartFiles, resp.Matched.PartMetaFiles)
		}
	})
}

// lenOrNeg 返回 items 指针长度（nil 返回 -1，便于断言消息展示）。
func lenOrNeg(items *[]adminItem) int {
	if items == nil {
		return -1
	}
	return len(*items)
}

// TestAdminDockerDeleteByImageAndIdempotent 验证按 image 删除：计数/字节正确、命中文件全删、
// 非目标（同前缀仓库/web/legacy/其他半截/.tmp/无关文件）保留、第二次删除幂等返回 200 且计数 0。
func TestAdminDockerDeleteByImageAndIdempotent(t *testing.T) {
	fx := newAdminDockerFixture(t)
	rec := doAdminReq(t, fx.s, http.MethodDelete,
		adminDockerURL("image="+fx.imgA), adminTestToken, "")
	if rec.Code != http.StatusOK {
		t.Fatalf("DELETE status = %d, want 200；body=%s", rec.Code, rec.Body.String())
	}
	resp := decodeAdminDockerResp(t, rec)
	if !resp.OK || resp.DryRun {
		t.Errorf("resp.OK=%v resp.DryRun=%v, want true false", resp.OK, resp.DryRun)
	}
	if resp.Deleted == nil {
		t.Fatal("DELETE 响应 Deleted = nil, want 非 nil")
	}
	if resp.Deleted.Entries != 4 || resp.Deleted.PartFiles != 1 || resp.Deleted.PartMetaFiles != 1 {
		t.Errorf("Deleted = %+v, want entries=4 part=1 partmeta=1", *resp.Deleted)
	}
	if resp.Deleted.Bytes != 10+20+30+40+7 {
		t.Errorf("Deleted.Bytes = %d, want %d", resp.Deleted.Bytes, 10+20+30+40+7)
	}
	if resp.Matched.Entries != 4 || resp.Matched.Bytes != 10+20+30+40+7 {
		t.Errorf("Matched = %+v, want entries=4 bytes=%d", resp.Matched, 10+20+30+40+7)
	}
	if resp.Skipped.LegacyUntaggedEntries != 1 || resp.Skipped.LegacyUntaggedParts != 2 || resp.Skipped.Failed != 0 {
		t.Errorf("Skipped = %+v, want legacy entries=1 parts=2 failed=0", resp.Skipped)
	}
	if resp.Items != nil {
		t.Errorf("DELETE(非 dry_run) Items = %v, want nil（不返回明细）", resp.Items)
	}
	if len(resp.Errors) != 0 {
		t.Errorf("Errors = %v, want 空", resp.Errors)
	}

	// 命中文件全删（条目的 body 与 keyPartA 的半截/元数据同 key 一并删除）。
	for _, path := range []string{
		fx.disk.FilePath(fx.keyA1ManifestH1), fx.disk.FilePath(fx.keyA2BlobH1),
		fx.disk.FilePath(fx.keyA3ManifestH2), fx.disk.FilePath(fx.keyA4BlobH2),
		fx.disk.PartPath(fx.keyPartA), fx.disk.PartMetaPath(fx.keyPartA),
	} {
		assertFileNotExist(t, path, "DELETE 命中文件")
	}
	// 非目标保留：同前缀仓库 imgA2、imgB、web、legacy、imgA2 半截、legacy/orphan 半截、.tmp、无关文件。
	for _, path := range []string{
		fx.disk.FilePath(fx.keyA2RepoManH1), fx.disk.FilePath(fx.keyBBlobH1),
		fx.disk.FilePath(fx.keyWeb), fx.disk.FilePath(fx.keyLegacy),
		fx.disk.PartPath(fx.keyPartA2), fx.disk.PartMetaPath(fx.keyPartA2),
		fx.disk.PartPath(fx.keyLegacyPart), fx.disk.PartMetaPath(fx.keyLegacyPart),
		fx.disk.PartPath(fx.keyOrphanPart),
		fx.tmpFile, fx.unrelatedNotes,
	} {
		assertFileExists(t, path, "DELETE 非目标文件")
	}

	// 幂等：第二次相同删除返回 200、ok=true、计数全 0、legacy 仍统计。
	rec2 := doAdminReq(t, fx.s, http.MethodDelete,
		adminDockerURL("image="+fx.imgA), adminTestToken, "")
	if rec2.Code != http.StatusOK {
		t.Fatalf("第二次 DELETE status = %d, want 200；body=%s", rec2.Code, rec2.Body.String())
	}
	resp2 := decodeAdminDockerResp(t, rec2)
	if !resp2.OK {
		t.Error("第二次 DELETE resp.OK = false, want true")
	}
	if resp2.Deleted == nil || resp2.Deleted.Entries != 0 || resp2.Deleted.PartFiles != 0 ||
		resp2.Deleted.PartMetaFiles != 0 || resp2.Deleted.Bytes != 0 {
		t.Errorf("第二次 DELETE Deleted = %+v, want 全 0（幂等）", resp2.Deleted)
	}
	if resp2.Matched.Entries != 0 || resp2.Matched.PartFiles != 0 || resp2.Matched.PartMetaFiles != 0 || resp2.Matched.Bytes != 0 {
		t.Errorf("第二次 DELETE Matched = %+v, want 全 0", resp2.Matched)
	}
	if resp2.Skipped.LegacyUntaggedEntries != 1 || resp2.Skipped.LegacyUntaggedParts != 2 {
		t.Errorf("第二次 DELETE Skipped legacy = (%d,%d), want (1,2)",
			resp2.Skipped.LegacyUntaggedEntries, resp2.Skipped.LegacyUntaggedParts)
	}
	if len(resp2.Errors) != 0 {
		t.Errorf("第二次 DELETE Errors = %v, want 空", resp2.Errors)
	}
}

// TestAdminDockerDeleteByHostCaseInsensitive 验证 host 过滤删除：大小写不敏感、只删指定 Host，
// 其他 Host 的同镜像条目保留。
func TestAdminDockerDeleteByHostCaseInsensitive(t *testing.T) {
	fx := newAdminDockerFixture(t)
	rec := doAdminReq(t, fx.s, http.MethodDelete,
		adminDockerURL("image="+fx.imgA+"&host=REGISTRY.EXAMPLE:5480"), adminTestToken, "")
	if rec.Code != http.StatusOK {
		t.Fatalf("DELETE(host) status = %d, want 200；body=%s", rec.Code, rec.Body.String())
	}
	resp := decodeAdminDockerResp(t, rec)
	if !resp.OK || resp.Deleted == nil {
		t.Fatalf("resp.OK=%v resp.Deleted=%v, want true 非 nil", resp.OK, resp.Deleted)
	}
	if resp.Deleted.Entries != 2 || resp.Deleted.PartFiles != 1 || resp.Deleted.PartMetaFiles != 1 {
		t.Errorf("Deleted = %+v, want entries=2 part=1 partmeta=1", *resp.Deleted)
	}
	if resp.Deleted.Bytes != 10+20+7 {
		t.Errorf("Deleted.Bytes = %d, want %d", resp.Deleted.Bytes, 10+20+7)
	}
	// host1 的条目与半截删除
	for _, path := range []string{
		fx.disk.FilePath(fx.keyA1ManifestH1), fx.disk.FilePath(fx.keyA2BlobH1),
		fx.disk.PartPath(fx.keyPartA), fx.disk.PartMetaPath(fx.keyPartA),
	} {
		assertFileNotExist(t, path, "DELETE host1 命中文件")
	}
	// host2 的同镜像条目保留
	for _, path := range []string{
		fx.disk.FilePath(fx.keyA3ManifestH2), fx.disk.FilePath(fx.keyA4BlobH2),
	} {
		assertFileExists(t, path, "DELETE 未命中 host2 文件")
	}
	// 随后用相同过滤再查：host1 已无命中，host2 不在过滤范围。
	recAfter := doAdminReq(t, fx.s, http.MethodGet,
		adminDockerURL("image="+fx.imgA+"&host="+fx.host1), adminTestToken, "")
	if recAfter.Code != http.StatusOK {
		t.Fatalf("GET after DELETE status = %d, want 200", recAfter.Code)
	}
	respAfter := decodeAdminDockerResp(t, recAfter)
	if respAfter.Matched.Entries != 0 || respAfter.Matched.PartFiles != 0 || respAfter.Matched.Bytes != 0 {
		t.Errorf("删除后同过滤 Matched = %+v, want 全 0", respAfter.Matched)
	}
}

// TestAdminDockerDeleteByDigestUppercase 验证按 digest（大写输入归一化）删除：
// 同时命中 manifest digest 与 blob digest 及其半截；不误删其他 digest。
func TestAdminDockerDeleteByDigestUppercase(t *testing.T) {
	t.Run("digest_manifest", func(t *testing.T) {
		fx := newAdminDockerFixture(t)
		rec := doAdminReq(t, fx.s, http.MethodDelete,
			adminDockerURL("digest="+strings.ToUpper(fx.dmA)), adminTestToken, "")
		if rec.Code != http.StatusOK {
			t.Fatalf("DELETE(digest manifest) status = %d, want 200；body=%s", rec.Code, rec.Body.String())
		}
		resp := decodeAdminDockerResp(t, rec)
		if !resp.OK || resp.Deleted == nil {
			t.Fatalf("resp.OK=%v resp.Deleted=%v, want true 非 nil", resp.OK, resp.Deleted)
		}
		if resp.Deleted.Entries != 2 || resp.Deleted.PartFiles != 0 || resp.Deleted.PartMetaFiles != 0 {
			t.Errorf("Deleted = %+v, want entries=2 part=0 partmeta=0", *resp.Deleted)
		}
		if resp.Deleted.Bytes != 10+30 {
			t.Errorf("Deleted.Bytes = %d, want %d", resp.Deleted.Bytes, 10+30)
		}
		// 两个 Host 的同 digest manifest 删除，blob 条目与半截保留。
		for _, path := range []string{fx.disk.FilePath(fx.keyA1ManifestH1), fx.disk.FilePath(fx.keyA3ManifestH2)} {
			assertFileNotExist(t, path, "DELETE digest manifest 命中文件")
		}
		for _, path := range []string{
			fx.disk.FilePath(fx.keyA2BlobH1), fx.disk.FilePath(fx.keyA4BlobH2),
			fx.disk.PartPath(fx.keyPartA), fx.disk.PartMetaPath(fx.keyPartA),
		} {
			assertFileExists(t, path, "DELETE digest manifest 非目标文件")
		}
	})

	t.Run("digest_blob含半截", func(t *testing.T) {
		fx := newAdminDockerFixture(t)
		rec := doAdminReq(t, fx.s, http.MethodDelete,
			adminDockerURL("digest="+strings.ToUpper(fx.dbA)), adminTestToken, "")
		if rec.Code != http.StatusOK {
			t.Fatalf("DELETE(digest blob) status = %d, want 200；body=%s", rec.Code, rec.Body.String())
		}
		resp := decodeAdminDockerResp(t, rec)
		if !resp.OK || resp.Deleted == nil {
			t.Fatalf("resp.OK=%v resp.Deleted=%v, want true 非 nil", resp.OK, resp.Deleted)
		}
		if resp.Deleted.Entries != 2 || resp.Deleted.PartFiles != 1 || resp.Deleted.PartMetaFiles != 1 {
			t.Errorf("Deleted = %+v, want entries=2 part=1 partmeta=1", *resp.Deleted)
		}
		if resp.Deleted.Bytes != 20+40+7 {
			t.Errorf("Deleted.Bytes = %d, want %d", resp.Deleted.Bytes, 20+40+7)
		}
		for _, path := range []string{
			fx.disk.FilePath(fx.keyA2BlobH1), fx.disk.FilePath(fx.keyA4BlobH2),
			fx.disk.PartPath(fx.keyPartA), fx.disk.PartMetaPath(fx.keyPartA),
		} {
			assertFileNotExist(t, path, "DELETE digest blob 命中文件")
		}
		for _, path := range []string{
			fx.disk.FilePath(fx.keyA1ManifestH1), fx.disk.FilePath(fx.keyA3ManifestH2),
		} {
			assertFileExists(t, path, "DELETE digest blob 非目标文件")
		}
	})
}

// TestAdminDockerDeleteBatchAndScope 验证重复 image 批量删除（去重）与 scope=docker 清理全部
// Docker 路径目标缓存（保留 web/legacy/无关文件/legacy 半截）。
func TestAdminDockerDeleteBatchAndScope(t *testing.T) {
	t.Run("重复image批量去重", func(t *testing.T) {
		fx := newAdminDockerFixture(t)
		query := "image=" + fx.imgA + "&image=" + fx.imgB + "&image=" + fx.imgA
		rec := doAdminReq(t, fx.s, http.MethodDelete, adminDockerURL(query), adminTestToken, "")
		if rec.Code != http.StatusOK {
			t.Fatalf("DELETE(batch) status = %d, want 200；body=%s", rec.Code, rec.Body.String())
		}
		resp := decodeAdminDockerResp(t, rec)
		if !resp.OK || resp.Deleted == nil {
			t.Fatalf("resp.OK=%v resp.Deleted=%v, want true 非 nil", resp.OK, resp.Deleted)
		}
		if len(resp.Filters.Images) != 2 || resp.Filters.Images[0] != fx.imgA || resp.Filters.Images[1] != fx.imgB {
			t.Errorf("Filters.Images = %v, want [%s %s]（去重保持顺序）", resp.Filters.Images, fx.imgA, fx.imgB)
		}
		if resp.Deleted.Entries != 5 || resp.Deleted.PartFiles != 1 || resp.Deleted.PartMetaFiles != 1 {
			t.Errorf("Deleted = %+v, want entries=5 part=1 partmeta=1", *resp.Deleted)
		}
		if resp.Deleted.Bytes != 10+20+30+40+7+60 {
			t.Errorf("Deleted.Bytes = %d, want %d", resp.Deleted.Bytes, 10+20+30+40+7+60)
		}
		// imgA 与 imgB 删除；imgA2（同前缀不同仓库）保留。
		for _, path := range []string{
			fx.disk.FilePath(fx.keyA1ManifestH1), fx.disk.FilePath(fx.keyA2BlobH1),
			fx.disk.FilePath(fx.keyA3ManifestH2), fx.disk.FilePath(fx.keyA4BlobH2),
			fx.disk.FilePath(fx.keyBBlobH1),
			fx.disk.PartPath(fx.keyPartA), fx.disk.PartMetaPath(fx.keyPartA),
		} {
			assertFileNotExist(t, path, "DELETE batch 命中文件")
		}
		for _, path := range []string{
			fx.disk.FilePath(fx.keyA2RepoManH1),
			fx.disk.PartPath(fx.keyPartA2), fx.disk.PartMetaPath(fx.keyPartA2),
		} {
			assertFileExists(t, path, "DELETE batch 非目标文件")
		}
	})

	t.Run("scope_docker清空全部Docker缓存保留web与legacy", func(t *testing.T) {
		fx := newAdminDockerFixture(t)
		rec := doAdminReq(t, fx.s, http.MethodDelete, adminDockerURL("scope=docker"), adminTestToken, "")
		if rec.Code != http.StatusOK {
			t.Fatalf("DELETE(scope=docker) status = %d, want 200；body=%s", rec.Code, rec.Body.String())
		}
		resp := decodeAdminDockerResp(t, rec)
		if !resp.OK || resp.Deleted == nil {
			t.Fatalf("resp.OK=%v resp.Deleted=%v, want true 非 nil", resp.OK, resp.Deleted)
		}
		if resp.Deleted.Entries != 6 || resp.Deleted.PartFiles != 2 || resp.Deleted.PartMetaFiles != 2 {
			t.Errorf("Deleted = %+v, want entries=6 part=2 partmeta=2", *resp.Deleted)
		}
		if resp.Deleted.Bytes != 10+20+30+40+50+60+7+3 {
			t.Errorf("Deleted.Bytes = %d, want %d", resp.Deleted.Bytes, 10+20+30+40+50+60+7+3)
		}
		// 全部 docker 条目与对应半截删除
		for _, path := range []string{
			fx.disk.FilePath(fx.keyA1ManifestH1), fx.disk.FilePath(fx.keyA2BlobH1),
			fx.disk.FilePath(fx.keyA3ManifestH2), fx.disk.FilePath(fx.keyA4BlobH2),
			fx.disk.FilePath(fx.keyA2RepoManH1), fx.disk.FilePath(fx.keyBBlobH1),
			fx.disk.PartPath(fx.keyPartA), fx.disk.PartMetaPath(fx.keyPartA),
			fx.disk.PartPath(fx.keyPartA2), fx.disk.PartMetaPath(fx.keyPartA2),
		} {
			assertFileNotExist(t, path, "DELETE scope=docker 命中文件")
		}
		// web、legacy 条目、legacy/orphan 半截、无关文件与 .tmp 保留。
		for _, path := range []string{
			fx.disk.FilePath(fx.keyWeb), fx.disk.FilePath(fx.keyLegacy),
			fx.disk.PartPath(fx.keyLegacyPart), fx.disk.PartMetaPath(fx.keyLegacyPart),
			fx.disk.PartPath(fx.keyOrphanPart),
			fx.tmpFile, fx.unrelatedNotes,
		} {
			assertFileExists(t, path, "DELETE scope=docker 非目标文件")
		}
	})
}

// TestAdminDockerDeleteDryRun 验证 DELETE dry_run=true 只查询不删除：返回 items 与 matched，
// deleted 全 0，文件全部保留。
func TestAdminDockerDeleteDryRun(t *testing.T) {
	fx := newAdminDockerFixture(t)
	rec := doAdminReq(t, fx.s, http.MethodDelete,
		adminDockerURL("image="+fx.imgA+"&dry_run=true"), adminTestToken, "")
	if rec.Code != http.StatusOK {
		t.Fatalf("DELETE(dry_run=true) status = %d, want 200；body=%s", rec.Code, rec.Body.String())
	}
	resp := decodeAdminDockerResp(t, rec)
	if !resp.OK || !resp.DryRun {
		t.Errorf("resp.OK=%v resp.DryRun=%v, want true true", resp.OK, resp.DryRun)
	}
	if resp.Deleted == nil || resp.Deleted.Entries != 0 || resp.Deleted.PartFiles != 0 ||
		resp.Deleted.PartMetaFiles != 0 || resp.Deleted.Bytes != 0 {
		t.Errorf("DELETE dry_run Deleted = %+v, want 全 0", resp.Deleted)
	}
	if resp.Matched.Entries != 4 || resp.Matched.PartFiles != 1 || resp.Matched.PartMetaFiles != 1 {
		t.Errorf("DELETE dry_run Matched = %+v, want entries=4 part=1 partmeta=1", resp.Matched)
	}
	if resp.Items == nil || len(*resp.Items) != 6 {
		t.Errorf("DELETE dry_run Items 长度 = %d, want 6", lenOrNeg(resp.Items))
	}
	for _, path := range []string{
		fx.disk.FilePath(fx.keyA1ManifestH1), fx.disk.FilePath(fx.keyA2BlobH1),
		fx.disk.FilePath(fx.keyA3ManifestH2), fx.disk.FilePath(fx.keyA4BlobH2),
		fx.disk.PartPath(fx.keyPartA), fx.disk.PartMetaPath(fx.keyPartA),
	} {
		assertFileExists(t, path, "DELETE dry_run 不应删除文件")
	}
}

// TestAdminDockerDeletePartialFailure 验证部分失败：第二个缓存目录不可用（路径是普通文件，
// Acquire 失败）时返回 500、ok=false、errors 含失败明细，同时可用目录的命中条目仍被删除。
func TestAdminDockerDeletePartialFailure(t *testing.T) {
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
	var buf bytes.Buffer
	mgr := cache.NewManager(context.Background())
	s, err := New(cfg, mgr, captureLogger(&buf))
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

	rec := doAdminReq(t, s, http.MethodDelete, adminDockerURL("image="+img), adminTestToken, "")
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("DELETE(部分失败) status = %d, want 500；body=%s", rec.Code, rec.Body.String())
	}
	resp := decodeAdminDockerResp(t, rec)
	if resp.OK {
		t.Error("部分失败响应 ok = true, want false")
	}
	if len(resp.Errors) == 0 {
		t.Fatal("部分失败响应 Errors 为空，want 含失败明细")
	}
	foundAcquireErr := false
	for _, e := range resp.Errors {
		if e.Dir == badPath && e.Step == "acquire" && e.Error != "" {
			foundAcquireErr = true
		}
	}
	if !foundAcquireErr {
		t.Errorf("Errors = %+v, want 含 dir=%q step=acquire 的明细", resp.Errors, badPath)
	}
	if resp.Deleted == nil || resp.Deleted.Entries != 1 {
		t.Errorf("部分失败 Deleted = %+v, want Entries=1（可用目录的条目仍被删除）", resp.Deleted)
	}
	if resp.Deleted != nil && resp.Deleted.Bytes != int64(len("body")) {
		t.Errorf("部分失败 Deleted.Bytes = %d, want %d", resp.Deleted.Bytes, len("body"))
	}
	assertFileNotExist(t, disk.FilePath(key), "部分失败时可用目录命中条目")
}

// TestAdminServerNilManagerFallback 验证 Server 未注入 Manager（s.caches==nil）时，
// 管理命令仍可扫描并删除配置缓存目录中的条目（退回临时 Cache 实例）。
func TestAdminServerNilManagerFallback(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "cache")
	cfg := newAdminTestConfig(t, dir, true, adminTestToken, nil)
	disk, err := cache.New(dir)
	if err != nil {
		t.Fatalf("cache.New(dir=%q) 意外报错: %v", dir, err)
	}
	img := "adockero/proxy-cache"
	host := "registry.example:5480"
	key := seedAdminPathEntry(t, disk, host, "v2/"+img+"/manifests/"+adminTestDigest("7"), []byte("body"), time.Now(), 0)
	var buf bytes.Buffer
	s, err := New(cfg, nil, captureLogger(&buf))
	if err != nil {
		t.Fatalf("New(cfg, nil, logger) 意外报错: %v", err)
	}
	rec := doAdminReq(t, s, http.MethodDelete, adminDockerURL("image="+img), adminTestToken, "")
	if rec.Code != http.StatusOK {
		t.Fatalf("DELETE(nil manager) status = %d, want 200；body=%s", rec.Code, rec.Body.String())
	}
	resp := decodeAdminDockerResp(t, rec)
	if !resp.OK || resp.Deleted == nil || resp.Deleted.Entries != 1 {
		t.Errorf("nil manager DELETE resp = ok:%v deleted:%+v, want ok=true entries=1", resp.OK, resp.Deleted)
	}
	assertFileNotExist(t, disk.FilePath(key), "nil manager 删除命中条目")
}

// TestAdminDockerCacheConcurrentRace 并发验证（go test -race）：
// 管理命令 DELETE/GET 与半截写入（PartLock）、写令牌写入并发执行，不出现竞态/panic/数据损坏；
// 半截 part 与 partmeta 在并发删除/写入后保持一致（要么都存在要么都不存在）。
func TestAdminDockerCacheConcurrentRace(t *testing.T) {
	fx := newAdminDockerFixture(t)
	const loops = 15
	var wg sync.WaitGroup
	errCh := make(chan string, 128)

	// 两个 goroutine 并发 DELETE image=imgA。
	for g := 0; g < 2; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < loops; i++ {
				req := httptest.NewRequest(http.MethodDelete, adminDockerURL("image="+fx.imgA), nil)
				req.RemoteAddr = "192.0.2.1:12345"
				req.Header.Set("Authorization", "Bearer "+adminTestToken)
				rec := httptest.NewRecorder()
				fx.s.ServeHTTP(rec, req)
				if rec.Code != http.StatusOK {
					errCh <- "并发 DELETE 状态码非 200: " + rec.Body.String()
					return
				}
				var resp adminDockerCacheResponse
				if uerr := json.Unmarshal(rec.Body.Bytes(), &resp); uerr != nil || !resp.OK {
					errCh <- "并发 DELETE 响应异常: " + rec.Body.String()
					return
				}
			}
		}()
	}

	// 一个 goroutine 并发 GET 查询预览。
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < loops; i++ {
			req := httptest.NewRequest(http.MethodGet, adminDockerURL("scope=docker"), nil)
			req.RemoteAddr = "192.0.2.1:12345"
			req.Header.Set("Authorization", "Bearer "+adminTestToken)
			rec := httptest.NewRecorder()
			fx.s.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				errCh <- "并发 GET 状态码非 200: " + rec.Body.String()
				return
			}
		}
	}()

	// 一个 goroutine 模拟半截写入：持 PartLock 同时写 .part 与 .partmeta。
	wg.Add(1)
	go func() {
		defer wg.Done()
		part := bytes.Repeat([]byte("p"), 7)
		for i := 0; i < loops; i++ {
			mu := fx.disk.PartLock(fx.keyPartA)
			mu.Lock()
			_ = os.WriteFile(fx.disk.PartPath(fx.keyPartA), part, 0o644)
			sum := sha256.Sum256(part)
			_ = fx.disk.WritePartMeta(fx.keyPartA, cache.PartMeta{
				Digest: fx.dbA, Size: int64(len(part)), SHA256: hex.EncodeToString(sum[:]),
				TargetKind: cache.TargetKindPath, Host: fx.host1,
				Target: "v2/" + fx.imgA + "/blobs/" + fx.dbA, UpdatedAt: time.Now().Unix(),
			})
			mu.Unlock()
		}
	}()

	// 一个 goroutine 模拟在途下载写令牌写入/删除竞态（期望结果只能是成功或 ErrWriteStale）。
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < loops; i++ {
			ticket := fx.disk.BeginWrite(fx.keyPartA)
			err := fx.disk.SetWithTicket(fx.keyPartA, ticket, &cache.Entry{
				Status: http.StatusOK, Header: http.Header{"Content-Type": []string{"application/octet-stream"}},
				Body: []byte("concurrent"), StoredAt: time.Now(), TTL: time.Hour,
				TargetKind: cache.TargetKindPath, TargetHost: fx.host1,
				Target: "v2/" + fx.imgA + "/blobs/" + fx.dbA,
			})
			if err != nil && !strings.Contains(err.Error(), "删除失效") {
				errCh <- "SetWithTicket 意外错误: " + err.Error()
				ticket.End()
				return
			}
			ticket.End()
		}
	}()

	wg.Wait()
	close(errCh)
	for msg := range errCh {
		t.Error(msg)
	}

	// 半截 part/meta 最终一致（PartLock 串行化保证不出现孤立一侧）。
	_, partErr := os.Stat(fx.disk.PartPath(fx.keyPartA))
	_, metaErr := os.Stat(fx.disk.PartMetaPath(fx.keyPartA))
	hasPart := partErr == nil
	hasMeta := metaErr == nil
	if hasPart != hasMeta {
		t.Errorf("并发后 part/meta 不一致：hasPart=%v hasMeta=%v (key=%q)", hasPart, hasMeta, fx.keyPartA)
	}
	// 若 keyPartA 正式条目仍存在，必须是完整可读条目（不能是半截损坏文件）。
	if _, serr := os.Stat(fx.disk.FilePath(fx.keyPartA)); serr == nil {
		e, oerr := fx.disk.Open(fx.keyPartA)
		if oerr != nil {
			t.Errorf("并发后 keyPartA 条目存在但 Open 失败: %v", oerr)
		} else {
			_ = e.Close()
		}
	}
	// 未命中过滤的 imgB 条目不受影响。
	assertFileExists(t, fx.disk.FilePath(fx.keyBBlobH1), "并发过程中未命中过滤的 imgB 条目")
}
