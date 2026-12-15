package cache

// cache_test.go —— cache.ttl: 0 = 永不过期 语义与落盘取整的单测（同包白盒）：
//   - Entry.Expired：TTL<=0 恒不过期（含 StoredAt 很久以前的条目）；e==nil 视为过期；
//   - Set/Get 往返：TTL=0 条目可落盘、可命中，读回 TTL 仍为 0；
//   - Clean：永久条目（StoredAt 很久以前）不删除；损坏文件照删；
//   - encodeEntry/readEntry：亚秒 TTL 向上取整为至少 1s（绝不能落盘成 ttl_seconds=0 的永久标记），
//     TTL<=0 写 ttl_seconds=0，读回 Entry.TTL=0。

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// farFuture 距现在约 100 年后的时刻，用于「任意未来时刻都不过期」断言。
var farFuture = time.Now().Add(100 * 365 * 24 * time.Hour)

// mustSet 写入缓存条目，失败时终止测试。
func mustSet(t *testing.T, c *Cache, key string, e *Entry) {
	t.Helper()
	if err := c.Set(key, e); err != nil {
		t.Fatalf("Set(key=%s...) 意外报错: %v", key[:8], err)
	}
}

// TestEntryExpired 表驱动验证 Expired 对 TTL<=0（永不过期）与正常 TTL 的判定：
// e==nil 视为过期；TTL<=0 恒为 false（即使 StoredAt 在很久以前）；TTL>0 按时长判定。
func TestEntryExpired(t *testing.T) {
	stored := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC) // 固定的过去时刻

	tests := []struct {
		name string
		e    *Entry
		at   time.Time // 判定过期所用时刻
		want bool
	}{
		{"nil条目_视为过期", nil, farFuture, true},
		{"TTL为0_StoredAt很久以前_永不过期", &Entry{StoredAt: stored, TTL: 0}, farFuture, false},
		{"TTL为负_同样永不过期", &Entry{StoredAt: stored, TTL: -time.Second}, farFuture, false},
		{"TTL为0_当前时刻_不过期", &Entry{StoredAt: stored, TTL: 0}, time.Now(), false},
		{"TTL正_未到期_不过期", &Entry{StoredAt: stored, TTL: time.Hour}, stored.Add(time.Hour - time.Second), false},
		{"TTL正_恰好满时长_过期", &Entry{StoredAt: stored, TTL: time.Hour}, stored.Add(time.Hour), true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.e.Expired(tt.at); got != tt.want {
				t.Errorf("Expired(%v) = %v, want %v (TTL=%v)", tt.at, got, tt.want, tt.e.TTL)
			}
		})
	}
}

// TestSetGetPermanentEntry TTL=0 条目正常落盘并可命中：
// 读回 TTL 仍为 0、任意未来时刻不过期、内容完整往返；StoredAt 特意取过去时刻，
// 排除「刚写入还没到期」造成的命中假阳性。
func TestSetGetPermanentEntry(t *testing.T) {
	c, err := New(filepath.Join(t.TempDir(), "cache"))
	if err != nil {
		t.Fatalf("New() 意外报错: %v", err)
	}

	key := Key("https://example.com/permanent.yaml")
	storedAt := time.Now().Add(-30 * 24 * time.Hour) // 30 天前写入
	mustSet(t, c, key, &Entry{
		Status:   http.StatusOK,
		Header:   http.Header{"Content-Type": []string{"text/plain"}},
		Body:     []byte("permanent-body"),
		StoredAt: storedAt,
		TTL:      0, // 0 = 永不过期
	})

	got, ok := c.Get(key)
	if !ok {
		t.Fatal("TTL=0 条目 StoredAt=30 天前，Get 应命中，实际未命中")
	}
	if got.TTL != 0 {
		t.Errorf("读回 TTL = %v, want 0（0 = 永不过期标记跨落盘保持）", got.TTL)
	}
	if got.Expired(farFuture) {
		t.Error("读回的永久条目在任意未来时刻都不应过期")
	}
	if got.Status != http.StatusOK {
		t.Errorf("读回 Status = %d, want %d", got.Status, http.StatusOK)
	}
	if string(got.Body) != "permanent-body" {
		t.Errorf("读回 Body = %q, want %q", got.Body, "permanent-body")
	}
	if got.StoredAt.Unix() != storedAt.Unix() {
		t.Errorf("读回 StoredAt = %v, want %v（Unix 秒精度）", got.StoredAt, storedAt)
	}
}

// TestCleanKeepsPermanentEntry 后台清理不得删除永久条目：
// TTL=0 且 StoredAt=30 天前的条目 Clean 后仍在且可命中；损坏文件（格式非法）仍被删除。
func TestCleanKeepsPermanentEntry(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "cache")
	c, err := New(dir)
	if err != nil {
		t.Fatalf("New() 意外报错: %v", err)
	}

	// 永久条目：TTL=0，写入时刻为 30 天前（若被当作普通条目早已过期）
	permKey := Key("https://example.com/perm.yaml")
	mustSet(t, c, permKey, &Entry{
		Status:   http.StatusOK,
		Body:     []byte("keep-me"),
		StoredAt: time.Now().Add(-30 * 24 * time.Hour),
		TTL:      0,
	})

	// 损坏文件：内容不是合法缓存格式，Clean 应删除
	badPath := filepath.Join(dir, Key("https://example.com/broken.yaml"))
	if err := os.WriteFile(badPath, []byte("not a cache file"), 0o644); err != nil {
		t.Fatalf("写损坏缓存文件失败: %v", err)
	}

	if removed := c.Clean(); removed != 1 {
		t.Errorf("Clean() removed = %d, want 1（仅损坏文件被删，永久条目必须保留）", removed)
	}
	if _, err := os.Stat(c.path(permKey)); err != nil {
		t.Errorf("永久条目（TTL=0, StoredAt=30天前）不应被 Clean 删除: %v", err)
	}
	if _, err := os.Stat(badPath); !os.IsNotExist(err) {
		t.Errorf("损坏文件应被 Clean 删除，Stat err = %v, want NotNotExist", err)
	}
	// 清理后永久条目仍可正常命中
	if _, ok := c.Get(permKey); !ok {
		t.Error("Clean 后永久条目仍应可命中")
	}
}

// TestEncodeEntryTTLRounding 白盒验证落盘编码的 TTL 取整规则（encodeEntry -> readEntry 往返）：
//   - TTL<=0（含负数）写 ttl_seconds=0，读回 Entry.TTL=0（永不过期标记）；
//   - TTL>0 的亚秒值向上取整为至少 1s —— 400ms 落盘必须按 1s 过期，绝不能变成永久；
//   - 整秒与超过 1s 的值按 Round 取整，且读回条目在 StoredAt+TTL 时刻确实过期（非永久）。
func TestEncodeEntryTTLRounding(t *testing.T) {
	storedAt := time.Unix(1700000000, 0) // 固定写入时刻，保证断言确定性

	tests := []struct {
		name    string
		ttl     time.Duration
		wantTTL time.Duration // readEntry 读回的 Entry.TTL
	}{
		{"TTL为0_写永久标记读回0", 0, 0},
		{"TTL为负_同样写永久标记", -time.Second, 0},
		{"亚秒400ms_向上取整为1s_绝不变永久", 400 * time.Millisecond, time.Second},
		{"整秒1s_保持1s", time.Second, time.Second},
		{"1点4秒_取整为1s", 1400 * time.Millisecond, time.Second},
		{"1点5秒_取整为2s", 1500 * time.Millisecond, 2 * time.Second},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			data, err := encodeEntry(&Entry{
				Status:   http.StatusOK,
				Body:     []byte("x"),
				StoredAt: storedAt,
				TTL:      tt.ttl,
			})
			if err != nil {
				t.Fatalf("encodeEntry(TTL=%v) 意外报错: %v", tt.ttl, err)
			}
			e, err := readEntry(bytes.NewReader(data))
			if err != nil {
				t.Fatalf("readEntry 意外报错: %v", err)
			}
			if e.TTL != tt.wantTTL {
				t.Errorf("TTL=%v 落盘读回 = %v, want %v", tt.ttl, e.TTL, tt.wantTTL)
			}
			// TTL>0 的条目取整后必须仍是「会过期」的条目：到期时刻判定为过期（非永久）；
			// TTL<=0 的条目任意未来时刻都不过期。
			if tt.ttl > 0 && !e.Expired(e.StoredAt.Add(e.TTL)) {
				t.Errorf("TTL=%v 读回条目在 StoredAt+TTL 时刻应判过期，实际未过期（疑似被写成永久）", tt.ttl)
			}
			if tt.ttl <= 0 && e.Expired(farFuture) {
				t.Errorf("TTL=%v 读回条目应为永久（任意未来时刻不过期）", tt.ttl)
			}
		})
	}
}

// TestPartPathSizeRemove 验证 blob 半截文件 API（PartPath / PartSize / RemovePart，
// 配套 proxy 包 partial_resume.go 的半截保留与无感续传）：路径定位、大小读取、幂等删除。
func TestPartPathSizeRemove(t *testing.T) {
	dir := t.TempDir()
	c, err := New(dir)
	if err != nil {
		t.Fatalf("New() 意外报错: %v", err)
	}
	key := Key("https://registry.example.com/v2/app/blobs/sha256:aa")

	// PartPath 定位到缓存目录内的 .part-<key>
	wantPath := filepath.Join(dir, ".part-"+key)
	if got := c.PartPath(key); got != wantPath {
		t.Errorf("PartPath = %q, want %q", got, wantPath)
	}

	// 不存在：ok=false
	if _, ok := c.PartSize(key); ok {
		t.Error("半截文件不存在时 PartSize 应返回 ok=false")
	}

	// 写入后：大小与内容一致
	if err := os.WriteFile(c.PartPath(key), []byte("12345"), 0o644); err != nil {
		t.Fatalf("写半截文件失败: %v", err)
	}
	if n, ok := c.PartSize(key); !ok || n != 5 {
		t.Errorf("PartSize = (%d, %v), want (5, true)", n, ok)
	}

	// 删除幂等：删除后 ok=false，再次删除静默成功不 panic
	c.RemovePart(key)
	if _, ok := c.PartSize(key); ok {
		t.Error("RemovePart 后半截应不存在")
	}
	c.RemovePart(key) // 幂等
}

// TestCleanPartialFiles 表驱动验证 Clean 的半截清理规则（对 .part- 前缀文件不按条目
// 解析）：新鲜非空半截（活跃下载/续传中，mtime 新鲜）保留；空半截（下载刚起步残留）
// 与 mtime 早于 partMaxAge（24h）的孤儿半截删除。
func TestCleanPartialFiles(t *testing.T) {
	dir := t.TempDir()
	c, err := New(dir)
	if err != nil {
		t.Fatalf("New() 意外报错: %v", err)
	}

	freshKey := Key("https://registry.example.com/v2/app/blobs/sha256:01")  // 活跃下载中的半截
	emptyKey := Key("https://registry.example.com/v2/app/blobs/sha256:02")  // 刚起步就中断的空残留
	orphanKey := Key("https://registry.example.com/v2/app/blobs/sha256:03") // 早已结束的孤儿残留

	if err := os.WriteFile(c.PartPath(freshKey), []byte("alive"), 0o644); err != nil {
		t.Fatalf("写新鲜半截失败: %v", err)
	}
	if err := os.WriteFile(c.PartPath(emptyKey), nil, 0o644); err != nil {
		t.Fatalf("写空半截失败: %v", err)
	}
	if err := os.WriteFile(c.PartPath(orphanKey), []byte("stale"), 0o644); err != nil {
		t.Fatalf("写孤儿半截失败: %v", err)
	}
	stale := time.Now().Add(-partMaxAge - time.Hour) // 早于 24h 孤儿判定年龄
	if err := os.Chtimes(c.PartPath(orphanKey), stale, stale); err != nil {
		t.Fatalf("改孤儿半截 mtime 失败: %v", err)
	}

	removed := c.Clean()
	if removed != 2 {
		t.Errorf("Clean 删除数量 = %d, want 2（空半截 + 孤儿半截）", removed)
	}

	// 新鲜非空半截（持续被追加写入、mtime 新鲜）不被清理
	if n, ok := c.PartSize(freshKey); !ok || n != 5 {
		t.Errorf("活跃半截应保留, PartSize = (%d, %v), want (5, true)", n, ok)
	}
	// 空半截与孤儿半截已删除
	if _, ok := c.PartSize(emptyKey); ok {
		t.Error("空半截应被 Clean 删除（无续传价值）")
	}
	if _, ok := c.PartSize(orphanKey); ok {
		t.Error("超过 partMaxAge 的孤儿半截应被 Clean 删除")
	}
}

// TestPartMetaRoundTripAndClean 验证半截校验元数据侧车文件：写/读往返、RemovePart
// 一并删除、Clean 清理无主孤儿元数据并随半截清理删除对应元数据。
func TestPartMetaRoundTripAndClean(t *testing.T) {
	dir := t.TempDir()
	c, err := New(dir)
	if err != nil {
		t.Fatalf("New() 意外报错: %v", err)
	}
	key := Key("https://registry.example.com/v2/app/blobs/sha256:ff")
	if got, want := c.PartMetaPath(key), filepath.Join(dir, ".partmeta-"+key); got != want {
		t.Fatalf("PartMetaPath = %q, want %q", got, want)
	}
	meta := PartMeta{Digest: "sha256:ff", Size: 5, SHA256: "abc", SourceHost: "https://up.example"}
	if err := c.WritePartMeta(key, meta); err != nil {
		t.Fatalf("WritePartMeta 失败: %v", err)
	}
	got, err := c.ReadPartMeta(key)
	if err != nil {
		t.Fatalf("ReadPartMeta 失败: %v", err)
	}
	if got.Version != PartMetaVersion || got.Key != key || got.Digest != meta.Digest ||
		got.Size != meta.Size || got.SHA256 != meta.SHA256 || got.SourceHost != meta.SourceHost {
		t.Errorf("元数据往返不一致: got %+v", got)
	}

	// 孤儿元数据（对应半截不存在）被 Clean 删除
	if removed := c.Clean(); removed != 1 {
		t.Errorf("Clean 应删除 1 个孤儿元数据，实际 %d", removed)
	}
	if _, err := os.Stat(c.PartMetaPath(key)); err == nil {
		t.Error("无主半截元数据应被 Clean 删除")
	}

	// RemovePart 同时删除半截与元数据（幂等）
	if err := os.WriteFile(c.PartPath(key), []byte("12345"), 0o644); err != nil {
		t.Fatalf("写半截失败: %v", err)
	}
	if err := c.WritePartMeta(key, meta); err != nil {
		t.Fatalf("WritePartMeta 失败: %v", err)
	}
	c.RemovePart(key)
	if _, err := os.Stat(c.PartPath(key)); err == nil {
		t.Error("RemovePart 后半截应不存在")
	}
	if _, err := os.Stat(c.PartMetaPath(key)); err == nil {
		t.Error("RemovePart 后元数据应不存在")
	}
}

// manage_test.go —— 测试缓存管理能力（cache/manage.go 与元信息目标字段扩展）：
//   - 元信息新增目标字段（target_kind/host/target）编码/解码往返、旧格式条目（无目标字段）兼容；
//   - 旧 PartMeta（无目标字段）仍可读取；新 PartMeta 目标字段往返；含目标字段条目不破坏回放；
//   - ScanEntries/ScanParts 只读文件头/元信息（不读响应体），坏元信息与异常文件不 panic；
//   - 写令牌 + 删除代际：旧令牌被拒、新令牌可写、写状态表清理、PartWriteAllowed 语义；
//   - DeleteKey：删除条目/半截/半截元数据、字节统计、幂等、失败明细、不删 .tmp/无关文件；
//   - 并发：删除与写入/半截写入并发（go test -race 下无竞态），半截 part/meta 保持一致。

const (
	// testTargetDigestA 测试用 sha256 摘要（64 位十六进制）。
	testTargetDigestA = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	// testTargetDigestB 测试用 sha256 摘要（64 位十六进制）。
	testTargetDigestB = "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
)

// newManageTestCache 创建临时目录缓存实例。
func newManageTestCache(t *testing.T) (*Cache, string) {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "cache")
	c, err := New(dir)
	if err != nil {
		t.Fatalf("New(dir=%q) 意外报错: %v", dir, err)
	}
	return c, dir
}

// writeRawLegacyFile 按旧格式（8 字节头 + 元信息 JSON + 正文）写缓存文件（用于 v1 兼容测试）。
func writeRawLegacyFile(t *testing.T, path string, metaJSON string, body []byte) {
	t.Helper()
	mj := []byte(metaJSON)
	head := make([]byte, headLen)
	binary.BigEndian.PutUint32(head[0:4], formatMagic)
	binary.BigEndian.PutUint32(head[4:8], uint32(len(mj)))
	data := append(append(head, mj...), body...)
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatalf("写旧格式缓存文件 path=%q 失败: %v", path, err)
	}
}

// TestMetaTargetFieldsRoundTrip 验证新目标字段写入后可被 Get/Open/encodeEntry 正确读回，
// 且空目标字段不落到 JSON（omitempty，旧条目兼容），meta.Version 为新版本 2。
func TestMetaTargetFieldsRoundTrip(t *testing.T) {
	c, _ := newManageTestCache(t)
	target := "v2/adockero/proxy-cache/blobs/" + testTargetDigestA
	key := Key("http://registry.example:5480/" + target)
	storedAt := time.Now()
	want := &Entry{
		Status:     http.StatusOK,
		Header:     http.Header{"Content-Type": []string{"application/octet-stream"}},
		Body:       []byte("targeted-body"),
		StoredAt:   storedAt,
		TTL:        time.Hour,
		TargetKind: TargetKindPath,
		TargetHost: "registry.example:5480",
		Target:     target,
	}
	if err := c.Set(key, want); err != nil {
		t.Fatalf("Set(key=%q) 意外报错: %v", key, err)
	}
	got, ok := c.Get(key)
	if !ok {
		t.Fatalf("Get(key=%q) 未命中，期望命中", key)
	}
	if got.TargetKind != want.TargetKind || got.TargetHost != want.TargetHost || got.Target != want.Target {
		t.Errorf("读回目标字段 = (%q,%q,%q), want (%q,%q,%q)",
			got.TargetKind, got.TargetHost, got.Target,
			want.TargetKind, want.TargetHost, want.Target)
	}
	if !bytes.Equal(got.Body, want.Body) {
		t.Errorf("读回 Body = %q, want %q", got.Body, want.Body)
	}
	if got.TTL != want.TTL {
		t.Errorf("读回 TTL = %v, want %v", got.TTL, want.TTL)
	}

	// 落盘元信息 JSON：Version=2、目标字段存在；空目标字段不输出 target_kind/host/target。
	raw, rerr := os.ReadFile(c.path(key))
	if rerr != nil {
		t.Fatalf("ReadFile(path=%q) 失败: %v", c.path(key), rerr)
	}
	metaLen := binary.BigEndian.Uint32(raw[4:8])
	var m meta
	if err := json.Unmarshal(raw[headLen:headLen+int64(metaLen)], &m); err != nil {
		t.Fatalf("解析落盘元信息 JSON 失败: %v", err)
	}
	if m.Version != 2 {
		t.Errorf("落盘 meta.Version = %d, want 2", m.Version)
	}
	if m.TargetKind != TargetKindPath || m.Host != "registry.example:5480" || m.Target != target {
		t.Errorf("落盘 meta 目标字段 = (%q,%q,%q), want (%q,%q,%q)",
			m.TargetKind, m.Host, m.Target, TargetKindPath, "registry.example:5480", target)
	}

	// 无目标字段的条目（旧调用方构造）：encodeEntry 不应写出目标键（omitempty）。
	plain, eerr := encodeEntry(&Entry{Status: http.StatusOK, Body: []byte("plain"), StoredAt: storedAt, TTL: time.Minute})
	if eerr != nil {
		t.Fatalf("encodeEntry(plain) 意外报错: %v", eerr)
	}
	plainMetaLen := binary.BigEndian.Uint32(plain[4:8])
	plainJSON := string(plain[headLen : headLen+int64(plainMetaLen)])
	for _, field := range []string{"target_kind", "host", "target"} {
		if strings.Contains(plainJSON, `"`+field+`"`) {
			t.Errorf("无目标字段条目元信息 JSON 不应包含 %q，实际: %s", field, plainJSON)
		}
	}
	readBack, rerr2 := readEntry(bytes.NewReader(plain))
	if rerr2 != nil {
		t.Fatalf("readEntry(plain) 意外报错: %v", rerr2)
	}
	if readBack.TargetKind != "" || readBack.TargetHost != "" || readBack.Target != "" {
		t.Errorf("无目标字段条目读回目标字段 = (%q,%q,%q), want 全空",
			readBack.TargetKind, readBack.TargetHost, readBack.Target)
	}

	// 完整 URL 目标字段往返（encodeEntry -> readEntry）。
	urlTarget := &Entry{
		Status:     http.StatusOK,
		Body:       []byte("web-body"),
		StoredAt:   storedAt,
		TTL:        0,
		TargetKind: TargetKindURL,
		TargetHost: "",
		Target:     "https://example.com/file.yaml",
	}
	urlData, uerr := encodeEntry(urlTarget)
	if uerr != nil {
		t.Fatalf("encodeEntry(urlTarget) 意外报错: %v", uerr)
	}
	urlRead, urerr := readEntry(bytes.NewReader(urlData))
	if urerr != nil {
		t.Fatalf("readEntry(urlTarget) 意外报错: %v", urerr)
	}
	if urlRead.TargetKind != TargetKindURL || urlRead.TargetHost != "" ||
		urlRead.Target != "https://example.com/file.yaml" {
		t.Errorf("URL 目标字段读回 = (%q,%q,%q), want (%q,%q,%q)",
			urlRead.TargetKind, urlRead.TargetHost, urlRead.Target,
			TargetKindURL, "", "https://example.com/file.yaml")
	}
	if !bytes.Equal(urlRead.Body, urlTarget.Body) {
		t.Errorf("URL 条目 Body 读回 = %q, want %q", urlRead.Body, urlTarget.Body)
	}
}

// TestLegacyV1EntryWithoutTargetFields 验证旧 v1 缓存文件（无目标字段）仍可 Open 与回放，
// ScanEntries 读出目标字段为空（legacy 未标记条目）且字节统计正确。
func TestLegacyV1EntryWithoutTargetFields(t *testing.T) {
	c, _ := newManageTestCache(t)
	now := time.Now().Unix()
	key := Key("http://registry.example:5480/v2/legacy/app/manifests/latest")
	body := []byte("legacy-body-content")
	metaJSON := `{"version":1,"status":200,"header":{"Content-Type":["application/octet-stream"]},` +
		`"stored_at":` + itoa(now) + `,"ttl_seconds":0}`
	writeRawLegacyFile(t, c.path(key), metaJSON, body)

	e, err := c.Open(key)
	if err != nil {
		t.Fatalf("Open(key=%q) 旧 v1 缓存文件应可读取，意外报错: %v", key, err)
	}
	gotBody, berr := e.BodyBytes()
	_ = e.Close()
	if berr != nil || !bytes.Equal(gotBody, body) {
		t.Fatalf("旧 v1 条目 Body 读回 = %q (err=%v), want %q", gotBody, berr, body)
	}
	if e.TargetKind != "" || e.TargetHost != "" || e.Target != "" {
		t.Errorf("旧 v1 条目目标字段 = (%q,%q,%q), want 全空",
			e.TargetKind, e.TargetHost, e.Target)
	}

	var infos []EntryInfo
	if serr := c.ScanEntries(func(info EntryInfo) bool {
		infos = append(infos, info)
		return true
	}); serr != nil {
		t.Fatalf("ScanEntries() 意外报错: %v", serr)
	}
	if len(infos) != 1 {
		t.Fatalf("ScanEntries 结果数 = %d, want 1", len(infos))
	}
	info := infos[0]
	if info.Key != key {
		t.Errorf("EntryInfo.Key = %q, want %q", info.Key, key)
	}
	if info.Size != int64(len(body)) {
		t.Errorf("EntryInfo.Size = %d, want %d", info.Size, len(body))
	}
	if info.TargetKind != "" || info.Host != "" || info.Target != "" {
		t.Errorf("旧 v1 条目 EntryInfo 目标字段 = (%q,%q,%q), want 全空",
			info.TargetKind, info.Host, info.Target)
	}
	if info.TTL != 0 {
		t.Errorf("旧 v1 永久条目 EntryInfo.TTL = %v, want 0", info.TTL)
	}
}

// itoa 避免在测试中引入 strconv 仅用于一处拼接（复用 fmt 风格的十进制）。
func itoa(n int64) string {
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}

// TestTargetFieldsDoNotAffectReplay 验证带目标字段写入的条目正文回放、区间切片与大小不变。
func TestTargetFieldsDoNotAffectReplay(t *testing.T) {
	c, _ := newManageTestCache(t)
	key := Key("http://registry.example:5480/v2/app/blobs/" + testTargetDigestA)
	body := bytes.Repeat([]byte("0123456789"), 1000) // 10KB
	if err := c.Set(key, &Entry{
		Status:     http.StatusOK,
		Header:     http.Header{"Content-Type": []string{"application/octet-stream"}},
		Body:       body,
		StoredAt:   time.Now(),
		TTL:        time.Hour,
		TargetKind: TargetKindPath,
		TargetHost: "registry.example:5480",
		Target:     "v2/app/blobs/" + testTargetDigestA,
	}); err != nil {
		t.Fatalf("Set(key=%q) 意外报错: %v", key, err)
	}
	e, err := c.Open(key)
	if err != nil {
		t.Fatalf("Open(key=%q) 意外报错: %v", key, err)
	}
	defer e.Close()
	if e.BodySize() != int64(len(body)) {
		t.Errorf("BodySize() = %d, want %d", e.BodySize(), len(body))
	}
	src, serr := e.Section(10, 50)
	if serr != nil {
		t.Fatalf("Section(10,50) 意外报错: %v", serr)
	}
	part := make([]byte, 40)
	if _, rerr := src.Read(part); rerr != nil {
		t.Fatalf("Section 读取失败: %v", rerr)
	}
	_ = src.Close()
	if !bytes.Equal(part, body[10:50]) {
		t.Errorf("Section 读回 = %q, want %q", part, body[10:50])
	}
	all, berr := e.BodyBytes()
	if berr != nil || !bytes.Equal(all, body) {
		t.Fatalf("BodyBytes 回放不一致 (len=%d, err=%v), want len=%d", len(all), berr, len(body))
	}
}

// TestPartMetaTargetFieldsAndLegacyCompat 验证新 PartMeta 目标字段往返、旧 PartMeta（无目标字段）
// 兼容读取，以及空目标字段不落盘（omitempty）。
func TestPartMetaTargetFieldsAndLegacyCompat(t *testing.T) {
	c, _ := newManageTestCache(t)
	key := Key("http://registry.example:5480/v2/app/blobs/" + testTargetDigestA)

	// 新 PartMeta 带目标字段往返。
	full := PartMeta{
		Digest:     testTargetDigestA,
		Size:       5,
		SHA256:     "abc",
		SourceHost: "https://up.example",
		TargetKind: TargetKindPath,
		Host:       "registry.example:5480",
		Target:     "v2/app/blobs/" + testTargetDigestA,
		UpdatedAt:  time.Unix(1700000000, 0).Unix(),
	}
	if err := c.WritePartMeta(key, full); err != nil {
		t.Fatalf("WritePartMeta(key=%q) 意外报错: %v", key, err)
	}
	got, err := c.ReadPartMeta(key)
	if err != nil {
		t.Fatalf("ReadPartMeta(key=%q) 意外报错: %v", key, err)
	}
	if got.Version != PartMetaVersion {
		t.Errorf("PartMeta.Version = %d, want %d", got.Version, PartMetaVersion)
	}
	if got.TargetKind != full.TargetKind || got.Host != full.Host || got.Target != full.Target {
		t.Errorf("PartMeta 目标字段读回 = (%q,%q,%q), want (%q,%q,%q)",
			got.TargetKind, got.Host, got.Target, full.TargetKind, full.Host, full.Target)
	}

	// 空目标字段不写入 JSON（旧形态兼容）。
	keyPlain := Key("http://registry.example:5480/v2/app/blobs/" + testTargetDigestB)
	if err := c.WritePartMeta(keyPlain, PartMeta{Digest: testTargetDigestB, Size: 1, SHA256: "def"}); err != nil {
		t.Fatalf("WritePartMeta(keyPlain=%q) 意外报错: %v", keyPlain, err)
	}
	raw, rerr := os.ReadFile(c.PartMetaPath(keyPlain))
	if rerr != nil {
		t.Fatalf("ReadFile(path=%q) 失败: %v", c.PartMetaPath(keyPlain), rerr)
	}
	for _, field := range []string{"target_kind", "host", "target"} {
		if strings.Contains(string(raw), `"`+field+`"`) {
			t.Errorf("空目标字段 PartMeta JSON 不应包含 %q，实际: %s", field, string(raw))
		}
	}

	// 旧 PartMeta（手写 JSON，无目标字段，版本 2）：可读取，目标字段为空。
	legacyKey := Key("http://registry.example:5480/v2/legacy/blobs/" + testTargetDigestA)
	legacyJSON := `{"version":2,"key":"` + legacyKey + `","digest":"` + testTargetDigestA +
		`","size":5,"sha256":"abc","source_host":"https://old.example"}`
	if werr := os.WriteFile(c.PartMetaPath(legacyKey), []byte(legacyJSON), 0o644); werr != nil {
		t.Fatalf("写旧 PartMeta 文件失败: %v", werr)
	}
	oldMeta, oerr := c.ReadPartMeta(legacyKey)
	if oerr != nil {
		t.Fatalf("ReadPartMeta(legacyKey=%q) 旧元数据应可读取，意外报错: %v", legacyKey, oerr)
	}
	if oldMeta.Version != PartMetaVersion || oldMeta.Key != legacyKey || oldMeta.Digest != testTargetDigestA ||
		oldMeta.Size != 5 || oldMeta.SHA256 != "abc" {
		t.Errorf("旧 PartMeta 字段读回 = %+v, want version=%d key=%q digest=%q size=5 sha256=abc",
			oldMeta, PartMetaVersion, legacyKey, testTargetDigestA)
	}
	if oldMeta.TargetKind != "" || oldMeta.Host != "" || oldMeta.Target != "" {
		t.Errorf("旧 PartMeta 目标字段 = (%q,%q,%q), want 全空",
			oldMeta.TargetKind, oldMeta.Host, oldMeta.Target)
	}
}

// TestScanEntriesReadsOnlyMetaNotBody 验证扫描大正文条目只读文件头与元信息：
// 32MB 稀疏正文文件的 ScanEntries 统计正确、回调信息正确，且总分配内存远小于正文体积。
func TestScanEntriesReadsOnlyMetaNotBody(t *testing.T) {
	c, _ := newManageTestCache(t)
	key := Key("http://registry.example:5480/v2/app/blobs/" + testTargetDigestA)
	target := "v2/app/blobs/" + testTargetDigestA
	metaJSON := `{"version":2,"status":200,"header":{"Content-Type":["application/octet-stream"]},` +
		`"stored_at":` + itoa(time.Now().Unix()) + `,"ttl_seconds":3600,` +
		`"target_kind":"path","host":"registry.example:5480","target":"` + target + `"}`
	const bodySize = 32 << 20 // 32MB 稀疏正文
	mj := []byte(metaJSON)
	head := make([]byte, headLen)
	binary.BigEndian.PutUint32(head[0:4], formatMagic)
	binary.BigEndian.PutUint32(head[4:8], uint32(len(mj)))
	path := c.path(key)
	f, err := os.Create(path)
	if err != nil {
		t.Fatalf("Create(path=%q) 失败: %v", path, err)
	}
	if _, werr := f.Write(append(head, mj...)); werr != nil {
		_ = f.Close()
		t.Fatalf("写文件头与元信息失败: %v", werr)
	}
	bodyOff := int64(headLen + len(mj))
	if terr := f.Truncate(bodyOff + bodySize); terr != nil {
		_ = f.Close()
		t.Fatalf("Truncate 稀疏正文失败: %v", terr)
	}
	if cerr := f.Close(); cerr != nil {
		t.Fatalf("Close(path=%q) 失败: %v", path, cerr)
	}

	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	var infos []EntryInfo
	if serr := c.ScanEntries(func(info EntryInfo) bool {
		infos = append(infos, info)
		return true
	}); serr != nil {
		t.Fatalf("ScanEntries() 意外报错: %v", serr)
	}
	runtime.ReadMemStats(&after)
	if len(infos) != 1 {
		t.Fatalf("ScanEntries 结果数 = %d, want 1", len(infos))
	}
	info := infos[0]
	if info.Size != bodySize {
		t.Errorf("EntryInfo.Size = %d, want %d（只按文件大小计算正文长度，不读正文）", info.Size, bodySize)
	}
	if info.TargetKind != TargetKindPath || info.Host != "registry.example:5480" || info.Target != target {
		t.Errorf("EntryInfo 目标字段 = (%q,%q,%q), want (%q,%q,%q)",
			info.TargetKind, info.Host, info.Target, TargetKindPath, "registry.example:5480", target)
	}
	if info.TTL != time.Hour {
		t.Errorf("EntryInfo.TTL = %v, want %v", info.TTL, time.Hour)
	}
	allocated := after.TotalAlloc - before.TotalAlloc
	if allocated >= bodySize/4 {
		t.Errorf("ScanEntries 分配内存 = %d 字节，超过正文体积的 1/4（%d）：疑似读取了响应体正文",
			allocated, bodySize/4)
	}
}

// TestScanEntriesSkipsBadFilesAndEarlyStop 验证：
//   - 目录、.tmp/.part/.partmeta 前缀文件、子目录内条目均被跳过；
//   - 损坏魔数 / 截断 / 元信息长度异常 / 非法 JSON / 普通文本 / 断链符号链接不会 panic，被跳过；
//   - 回调返回 false 时提前终止并返回 nil。
func TestScanEntriesSkipsBadFilesAndEarlyStop(t *testing.T) {
	dir := t.TempDir()
	c, err := New(dir)
	if err != nil {
		t.Fatalf("New(dir=%q) 意外报错: %v", dir, err)
	}
	goodKey := Key("http://registry.example:5480/v2/good/manifests/" + testTargetDigestA)
	if serr := c.Set(goodKey, &Entry{
		Status:     http.StatusOK,
		Header:     http.Header{"Content-Type": []string{"application/json"}},
		Body:       []byte("good"),
		StoredAt:   time.Now(),
		TTL:        time.Hour,
		TargetKind: TargetKindPath,
		TargetHost: "registry.example:5480",
		Target:     "v2/good/manifests/" + testTargetDigestA,
	}); serr != nil {
		t.Fatalf("Set(goodKey=%q) 意外报错: %v", goodKey, serr)
	}
	// 损坏文件：魔数错误
	if werr := os.WriteFile(filepath.Join(dir, strings.Repeat("1", 64)), []byte("garbage"), 0o644); werr != nil {
		t.Fatalf("写坏魔数文件失败: %v", werr)
	}
	// 损坏文件：只有文件头（元信息短读）
	shortHead := make([]byte, headLen)
	binary.BigEndian.PutUint32(shortHead[0:4], formatMagic)
	binary.BigEndian.PutUint32(shortHead[4:8], 100)
	if werr := os.WriteFile(filepath.Join(dir, strings.Repeat("2", 64)), shortHead, 0o644); werr != nil {
		t.Fatalf("写短元信息文件失败: %v", werr)
	}
	// 损坏文件：元信息长度 0
	zeroLen := make([]byte, headLen)
	binary.BigEndian.PutUint32(zeroLen[0:4], formatMagic)
	binary.BigEndian.PutUint32(zeroLen[4:8], 0)
	if werr := os.WriteFile(filepath.Join(dir, strings.Repeat("3", 64)), zeroLen, 0o644); werr != nil {
		t.Fatalf("写零长度元信息文件失败: %v", werr)
	}
	// 损坏文件：元信息长度超过上限
	hugeLen := make([]byte, headLen)
	binary.BigEndian.PutUint32(hugeLen[0:4], formatMagic)
	binary.BigEndian.PutUint32(hugeLen[4:8], metaMaxLen+1)
	if werr := os.WriteFile(filepath.Join(dir, strings.Repeat("4", 64)), hugeLen, 0o644); werr != nil {
		t.Fatalf("写超限元信息长度文件失败: %v", werr)
	}
	// 损坏文件：元信息 JSON 非法
	badJSON := []byte(`{not-json`)
	headBad := make([]byte, headLen)
	binary.BigEndian.PutUint32(headBad[0:4], formatMagic)
	binary.BigEndian.PutUint32(headBad[4:8], uint32(len(badJSON)))
	if werr := os.WriteFile(filepath.Join(dir, strings.Repeat("5", 64)), append(headBad, badJSON...), 0o644); werr != nil {
		t.Fatalf("写非法 JSON 元信息文件失败: %v", werr)
	}
	// 普通非缓存文件
	if werr := os.WriteFile(filepath.Join(dir, "notes.txt"), []byte("not a cache file"), 0o644); werr != nil {
		t.Fatalf("写普通文本文件失败: %v", werr)
	}
	// 特殊前缀文件与子目录
	if werr := os.WriteFile(filepath.Join(dir, ".tmp-abc"), []byte("tmp"), 0o644); werr != nil {
		t.Fatalf("写 .tmp 文件失败: %v", werr)
	}
	if werr := os.WriteFile(filepath.Join(dir, ".part-abc"), []byte("part"), 0o644); werr != nil {
		t.Fatalf("写 .part 文件失败: %v", werr)
	}
	if werr := os.WriteFile(filepath.Join(dir, ".partmeta-abc"), []byte("meta"), 0o644); werr != nil {
		t.Fatalf("写 .partmeta 文件失败: %v", werr)
	}
	subDir := filepath.Join(dir, "sub")
	if merr := os.MkdirAll(subDir, 0o755); merr != nil {
		t.Fatalf("创建子目录失败: %v", merr)
	}
	if werr := os.WriteFile(filepath.Join(subDir, strings.Repeat("6", 64)), []byte("x"), 0o644); werr != nil {
		t.Fatalf("写子目录文件失败: %v", werr)
	}
	// 断链符号链接（打开失败处理路径）
	if lerr := os.Symlink(filepath.Join(dir, "nonexistent-target"), filepath.Join(dir, strings.Repeat("7", 64))); lerr != nil {
		t.Fatalf("创建断链符号链接失败: %v", lerr)
	}

	var infos []EntryInfo
	if serr := c.ScanEntries(func(info EntryInfo) bool {
		infos = append(infos, info)
		return true
	}); serr != nil {
		t.Fatalf("ScanEntries() 含损坏文件时不应返回错误，实际: %v", serr)
	}
	if len(infos) != 1 {
		t.Fatalf("ScanEntries 结果数 = %d, want 1（仅合法条目），实际 keys=%v", len(infos), entryInfoKeys(infos))
	}
	if infos[0].Key != goodKey {
		t.Errorf("ScanEntries 结果 Key = %q, want %q", infos[0].Key, goodKey)
	}

	// 回调返回 false 提前终止：返回 nil 且只回调一次。
	calls := 0
	if serr := c.ScanEntries(func(info EntryInfo) bool {
		calls++
		return false
	}); serr != nil {
		t.Errorf("ScanEntries(提前终止) 返回错误: %v", serr)
	}
	if calls != 1 {
		t.Errorf("ScanEntries 提前终止回调次数 = %d, want 1", calls)
	}
}

// entryInfoKeys 提取扫描结果 key 列表（断言失败时展示用）。
func entryInfoKeys(infos []EntryInfo) []string {
	keys := make([]string, 0, len(infos))
	for _, info := range infos {
		keys = append(keys, info.Key)
	}
	return keys
}

// TestScanPartsMergesPartAndMeta 验证 ScanParts 按 key 合并 .part- 与 .partmeta-：
// 有正文+元数据、仅正文无元数据、仅元数据、正文+损坏元数据四类都能枚举，大小与元数据正确，
// 顺序按 key 字典序稳定；.tmp 与目录被忽略。
func TestScanPartsMergesPartAndMeta(t *testing.T) {
	c, dir := newManageTestCache(t)

	keyA := strings.Repeat("a", 64)
	keyB := strings.Repeat("b", 64)
	keyC := strings.Repeat("c", 64)
	keyD := strings.Repeat("d", 64)
	if werr := os.WriteFile(c.PartPath(keyA), []byte("12345"), 0o644); werr != nil {
		t.Fatalf("写 keyA 半截失败: %v", werr)
	}
	metaA := PartMeta{
		Digest:     testTargetDigestA,
		Size:       5,
		SHA256:     "abc",
		TargetKind: TargetKindPath,
		Host:       "registry.example:5480",
		Target:     "v2/app/blobs/" + testTargetDigestA,
		UpdatedAt:  1700000000,
	}
	if merr := c.WritePartMeta(keyA, metaA); merr != nil {
		t.Fatalf("WritePartMeta(keyA) 失败: %v", merr)
	}
	if werr := os.WriteFile(c.PartPath(keyB), []byte("abc"), 0o644); werr != nil {
		t.Fatalf("写 keyB 半截失败: %v", werr)
	}
	if merr := c.WritePartMeta(keyC, PartMeta{Size: 0, SHA256: "def"}); merr != nil {
		t.Fatalf("WritePartMeta(keyC) 失败: %v", merr)
	}
	if werr := os.WriteFile(c.PartPath(keyD), []byte("xy"), 0o644); werr != nil {
		t.Fatalf("写 keyD 半截失败: %v", werr)
	}
	if werr := os.WriteFile(c.PartMetaPath(keyD), []byte("bad-json"), 0o644); werr != nil {
		t.Fatalf("写 keyD 损坏元数据失败: %v", werr)
	}
	// 干扰文件：.tmp 与子目录
	if werr := os.WriteFile(filepath.Join(dir, ".tmp-x"), []byte("tmp"), 0o644); werr != nil {
		t.Fatalf("写 .tmp 干扰文件失败: %v", werr)
	}
	if merr := os.MkdirAll(filepath.Join(dir, ".partmeta-"+strings.Repeat("e", 64)), 0o755); merr != nil {
		t.Fatalf("创建目录干扰项失败: %v", merr)
	}

	var parts []PartInfo
	if serr := c.ScanParts(func(p PartInfo) bool {
		parts = append(parts, p)
		return true
	}); serr != nil {
		t.Fatalf("ScanParts() 意外报错: %v", serr)
	}
	if len(parts) != 4 {
		t.Fatalf("ScanParts 结果数 = %d, want 4，实际 keys=%v", len(parts), partInfoKeys(parts))
	}
	wantOrder := []string{keyA, keyB, keyC, keyD}
	for i, key := range wantOrder {
		if parts[i].Key != key {
			t.Errorf("ScanParts[%d].Key = %q, want %q（按 key 字典序）", i, parts[i].Key, key)
		}
	}
	// keyA：正文+元数据齐全，目标字段可读
	if !parts[0].HasPart || !parts[0].HasMeta || parts[0].PartSize != 5 {
		t.Errorf("keyA PartInfo = {HasPart:%v HasMeta:%v PartSize:%d}, want {true true 5}",
			parts[0].HasPart, parts[0].HasMeta, parts[0].PartSize)
	}
	if parts[0].MetaErr != nil {
		t.Errorf("keyA MetaErr = %v, want nil", parts[0].MetaErr)
	}
	if parts[0].Meta.TargetKind != TargetKindPath || parts[0].Meta.Host != "registry.example:5480" ||
		parts[0].Meta.Target != metaA.Target {
		t.Errorf("keyA Meta 目标字段 = (%q,%q,%q), want (%q,%q,%q)",
			parts[0].Meta.TargetKind, parts[0].Meta.Host, parts[0].Meta.Target,
			TargetKindPath, "registry.example:5480", metaA.Target)
	}
	// keyB：仅正文无元数据
	if !parts[1].HasPart || parts[1].HasMeta || parts[1].PartSize != 3 {
		t.Errorf("keyB PartInfo = {HasPart:%v HasMeta:%v PartSize:%d}, want {true false 3}",
			parts[1].HasPart, parts[1].HasMeta, parts[1].PartSize)
	}
	if parts[1].MetaErr == nil || !errors.Is(parts[1].MetaErr, os.ErrNotExist) {
		t.Errorf("keyB MetaErr = %v, want fs.ErrNotExist", parts[1].MetaErr)
	}
	// keyC：仅元数据
	if parts[2].HasPart || !parts[2].HasMeta || parts[2].PartSize != 0 {
		t.Errorf("keyC PartInfo = {HasPart:%v HasMeta:%v PartSize:%d}, want {false true 0}",
			parts[2].HasPart, parts[2].HasMeta, parts[2].PartSize)
	}
	if parts[2].MetaErr != nil {
		t.Errorf("keyC MetaErr = %v, want nil", parts[2].MetaErr)
	}
	// keyD：正文+损坏元数据
	if !parts[3].HasPart || !parts[3].HasMeta || parts[3].PartSize != 2 {
		t.Errorf("keyD PartInfo = {HasPart:%v HasMeta:%v PartSize:%d}, want {true true 2}",
			parts[3].HasPart, parts[3].HasMeta, parts[3].PartSize)
	}
	if parts[3].MetaErr == nil {
		t.Error("keyD MetaErr = nil, want 非 nil（损坏元数据）")
	}

	// 回调返回 false 提前终止
	calls := 0
	if serr := c.ScanParts(func(p PartInfo) bool {
		calls++
		return false
	}); serr != nil {
		t.Errorf("ScanParts(提前终止) 返回错误: %v", serr)
	}
	if calls != 1 {
		t.Errorf("ScanParts 提前终止回调次数 = %d, want 1", calls)
	}
}

// partInfoKeys 提取半截扫描结果 key 列表（断言失败时展示用）。
func partInfoKeys(parts []PartInfo) []string {
	keys := make([]string, 0, len(parts))
	for _, p := range parts {
		keys = append(keys, p.Key)
	}
	return keys
}

// TestWriteTicketGenerationsAndStateCleanup 验证写令牌与删除代际的核心语义：
//   - BeginWrite/End 的 active 计数与写状态表清理（归零删除表项，End 幂等）；
//   - DeleteKey 推进代际使旧令牌 Valid/PartWriteAllowed 变 false；
//   - SetWithTicket 旧令牌被拒（ErrWriteStale，不落盘），新令牌可写；
//   - 跨 Cache 令牌被拒、nil 令牌退回 Set 语义、PartWriteAllowed(nil) 为 true。
func TestWriteTicketGenerationsAndStateCleanup(t *testing.T) {
	c, _ := newManageTestCache(t)

	key := Key("http://registry.example:5480/v2/app/blobs/" + testTargetDigestA)
	t1 := c.BeginWrite(key)
	c.stateMu.Lock()
	st, exists := c.writeStates[key]
	active := -1
	if exists && st != nil {
		active = st.active
	}
	c.stateMu.Unlock()
	if !exists || active != 1 {
		t.Errorf("BeginWrite 后 writeStates[key] 存在=%v active=%d, want true 1", exists, active)
	}
	if !t1.Valid() {
		t.Error("新领取的写令牌 Valid() = false, want true")
	}
	if !c.PartWriteAllowed(t1) {
		t.Error("新领取的写令牌 PartWriteAllowed() = false, want true")
	}
	t2 := c.BeginWrite(key)
	c.stateMu.Lock()
	active2 := c.writeStates[key].active
	c.stateMu.Unlock()
	if active2 != 2 {
		t.Errorf("两次 BeginWrite 后 active = %d, want 2", active2)
	}
	t1.End()
	t1.End() // 幂等，不能重复减 active
	c.stateMu.Lock()
	st2 := c.writeStates[key]
	activeAfter := -1
	if st2 != nil {
		activeAfter = st2.active
	}
	c.stateMu.Unlock()
	if activeAfter != 1 {
		t.Errorf("t1.End() 两次后 active = %d, want 1（End 幂等）", activeAfter)
	}
	if t1.Valid() {
		t.Error("End 后 t1.Valid() = true, want false（已释放）")
	}

	// 删除推进代际：t2 失效；删除后状态仍存在（active>0），gen=1。
	c.DeleteKey(key)
	if t2.Valid() {
		t.Error("DeleteKey 后旧令牌 t2.Valid() = true, want false（代际已变化）")
	}
	if c.PartWriteAllowed(t2) {
		t.Error("DeleteKey 后旧令牌 PartWriteAllowed() = true, want false")
	}
	c.stateMu.Lock()
	stAfterDelete := c.writeStates[key]
	genAfterDelete := -1
	if stAfterDelete != nil {
		genAfterDelete = int(stAfterDelete.gen)
	}
	c.stateMu.Unlock()
	if genAfterDelete != 1 {
		t.Errorf("DeleteKey 后 writeStates[key].gen = %d, want 1", genAfterDelete)
	}
	t2.End()
	c.stateMu.Lock()
	_, stillThere := c.writeStates[key]
	stateCount := len(c.writeStates)
	c.stateMu.Unlock()
	if stillThere || stateCount != 0 {
		t.Errorf("所有令牌 End 后 writeStates 仍有残留：stillThere=%v len=%d, want false 0",
			stillThere, stateCount)
	}

	// 旧令牌写入被拒且不产生缓存文件。
	if err := c.SetWithTicket(key, t2, &Entry{Status: http.StatusOK, Body: []byte("stale"), StoredAt: time.Now()}); !errors.Is(err, ErrWriteStale) {
		t.Errorf("SetWithTicket(旧令牌) err = %v, want ErrWriteStale", err)
	}
	if _, serr := os.Stat(c.path(key)); !errors.Is(serr, os.ErrNotExist) {
		t.Errorf("旧令牌写入不应产生缓存文件，Stat err = %v, want NotExist", serr)
	}

	// 新请求领取新令牌后可正常写入。
	t3 := c.BeginWrite(key)
	if err := c.SetWithTicket(key, t3, &Entry{
		Status: http.StatusOK, Body: []byte("fresh"), StoredAt: time.Now(), TTL: time.Hour,
		TargetKind: TargetKindPath, TargetHost: "registry.example:5480", Target: "v2/app/blobs/" + testTargetDigestA,
	}); err != nil {
		t.Fatalf("SetWithTicket(新令牌) 意外报错: %v", err)
	}
	t3.End()
	got, ok := c.Get(key)
	if !ok || string(got.Body) != "fresh" {
		t.Fatalf("新令牌写入后 Get = (%v, body=%q), want (true, fresh)", ok, got.Body)
	}

	// 删除与旧令牌：删除后 PartWriteAllowed(t) 为 false；nil 令牌兼容旧行为。
	t4 := c.BeginWrite(key)
	c.DeleteKey(key)
	if c.PartWriteAllowed(t4) {
		t.Error("删除后 PartWriteAllowed(t4) = true, want false")
	}
	t4.End()
	if !c.PartWriteAllowed(nil) {
		t.Error("PartWriteAllowed(nil) = false, want true（nil 令牌兼容旧行为）")
	}

	// 跨 Cache 令牌被拒。
	c2, _ := newManageTestCache(t)
	foreign := c2.BeginWrite(key)
	defer foreign.End()
	if err := c.SetWithTicket(key, foreign, &Entry{Status: http.StatusOK, Body: []byte("foreign"), StoredAt: time.Now()}); !errors.Is(err, ErrWriteStale) {
		t.Errorf("SetWithTicket(跨缓存令牌) err = %v, want ErrWriteStale", err)
	}
	if c.PartWriteAllowed(foreign) {
		t.Error("PartWriteAllowed(其他 Cache 的令牌) = true, want false")
	}

	// nil 令牌：SetWithTicket 退回 Set 语义正常写入。
	if err := c.SetWithTicket(key, nil, &Entry{Status: http.StatusOK, Body: []byte("nil-ticket"), StoredAt: time.Now(), TTL: time.Hour}); err != nil {
		t.Fatalf("SetWithTicket(nil 令牌) 意外报错: %v", err)
	}
	if got2, ok2 := c.Get(key); !ok2 || string(got2.Body) != "nil-ticket" {
		t.Errorf("nil 令牌写入后 Get = (%v, body=%q), want (true, nil-ticket)", ok2, got2.Body)
	}

	// 没有在途写入时 DeleteKey 不向状态表新增表项。
	emptyKey := Key("http://registry.example:5480/v2/empty/blobs/" + testTargetDigestB)
	c.DeleteKey(emptyKey)
	c.stateMu.Lock()
	_, added := c.writeStates[emptyKey]
	c.stateMu.Unlock()
	if added {
		t.Error("无在途写入时 DeleteKey 不应向 writeStates 添加表项")
	}
}

// TestDeleteKeyOutcomeAndIdempotent 验证单 key 删除结果统计、幂等性与不误删：
// 删除条目 + .part + .partmeta、字节 = 正文 + 半截正文、第二次删除计数全 0；
// 不删除 .tmp-*、其他 key 的半截、无关文件。
func TestDeleteKeyOutcomeAndIdempotent(t *testing.T) {
	c, dir := newManageTestCache(t)

	key := Key("http://registry.example:5480/v2/app/blobs/" + testTargetDigestA)
	entryBody := []byte("entry-body-10") // 13 字节
	if err := c.Set(key, &Entry{Status: http.StatusOK, Body: entryBody, StoredAt: time.Now(), TTL: time.Hour}); err != nil {
		t.Fatalf("Set(key=%q) 失败: %v", key, err)
	}
	partBytes := []byte("12345")
	if werr := os.WriteFile(c.PartPath(key), partBytes, 0o644); werr != nil {
		t.Fatalf("写半截失败: %v", werr)
	}
	if merr := c.WritePartMeta(key, PartMeta{Digest: testTargetDigestA, Size: int64(len(partBytes)), SHA256: "abc"}); merr != nil {
		t.Fatalf("WritePartMeta(key) 失败: %v", merr)
	}
	// 干扰项：.tmp 文件、其他 key 的半截与条目、无关文件。
	tmpFile := filepath.Join(dir, ".tmp-keep")
	if werr := os.WriteFile(tmpFile, []byte("tmp"), 0o644); werr != nil {
		t.Fatalf("写 .tmp 文件失败: %v", werr)
	}
	otherKey := Key("http://registry.example:5480/v2/other/blobs/" + testTargetDigestB)
	if werr := os.WriteFile(c.PartPath(otherKey), []byte("other-part"), 0o644); werr != nil {
		t.Fatalf("写其他 key 半截失败: %v", werr)
	}
	if oerr := c.Set(otherKey, &Entry{Status: http.StatusOK, Body: []byte("other"), StoredAt: time.Now(), TTL: time.Hour}); oerr != nil {
		t.Fatalf("Set(otherKey) 失败: %v", oerr)
	}
	unrelated := filepath.Join(dir, "notes.txt")
	if werr := os.WriteFile(unrelated, []byte("notes"), 0o644); werr != nil {
		t.Fatalf("写无关文件失败: %v", werr)
	}

	out := c.DeleteKey(key)
	if !out.EntryDeleted || !out.PartDeleted || !out.PartMetaDeleted {
		t.Errorf("DeleteKey(%q) 删除标记 = {Entry:%v Part:%v PartMeta:%v}, want {true true true}",
			key, out.EntryDeleted, out.PartDeleted, out.PartMetaDeleted)
	}
	wantBytes := int64(len(entryBody) + len(partBytes))
	if out.Bytes != wantBytes {
		t.Errorf("DeleteKey(%q).Bytes = %d, want %d（正文 %d + 半截 %d）",
			key, out.Bytes, wantBytes, len(entryBody), len(partBytes))
	}
	if out.Err != nil {
		t.Errorf("DeleteKey(%q).Err = %v, want nil", key, out.Err)
	}
	for _, path := range []string{c.path(key), c.PartPath(key), c.PartMetaPath(key)} {
		if _, serr := os.Stat(path); !errors.Is(serr, os.ErrNotExist) {
			t.Errorf("删除后 path=%q Stat err = %v, want NotExist", path, serr)
		}
	}
	for _, path := range []string{tmpFile, c.PartPath(otherKey), c.path(otherKey), unrelated} {
		if _, serr := os.Stat(path); serr != nil {
			t.Errorf("DeleteKey 不应删除无关文件 path=%q，Stat err = %v", path, serr)
		}
	}

	// 幂等：第二次删除返回成功且计数全 0。
	second := c.DeleteKey(key)
	if second.EntryDeleted || second.PartDeleted || second.PartMetaDeleted || second.Bytes != 0 || second.Err != nil {
		t.Errorf("第二次 DeleteKey(%q) = %+v, want 全部 false/0/nil（幂等）", key, second)
	}
	// 不存在的 key 静默成功。
	missing := c.DeleteKey(strings.Repeat("f", 64))
	if missing.EntryDeleted || missing.PartDeleted || missing.PartMetaDeleted || missing.Bytes != 0 || missing.Err != nil {
		t.Errorf("DeleteKey(不存在 key) = %+v, want 全部 false/0/nil", missing)
	}

	// 仅条目无半截：EntryDeleted=true，Part/PartMeta=false，Bytes=正文大小。
	onlyKey := Key("http://registry.example:5480/v2/only/manifests/" + testTargetDigestA)
	onlyBody := []byte("only-entry-body")
	if oerr := c.Set(onlyKey, &Entry{Status: http.StatusOK, Body: onlyBody, StoredAt: time.Now(), TTL: time.Hour}); oerr != nil {
		t.Fatalf("Set(onlyKey) 失败: %v", oerr)
	}
	onlyOut := c.DeleteKey(onlyKey)
	if !onlyOut.EntryDeleted || onlyOut.PartDeleted || onlyOut.PartMetaDeleted || onlyOut.Bytes != int64(len(onlyBody)) || onlyOut.Err != nil {
		t.Errorf("DeleteKey(onlyKey) = %+v, want EntryDeleted=true Part=false PartMeta=false Bytes=%d Err=nil",
			onlyOut, len(onlyBody))
	}
}

// TestDeleteKeyFailureReported 验证删除失败会进入 Err（不 panic），且不存在的产物不算失败：
// 把正式条目路径与半截路径构造成「非空目录」使 os.Remove 失败，同时 partmeta 仍被正常删除。
func TestDeleteKeyFailureReported(t *testing.T) {
	c, _ := newManageTestCache(t)
	key := strings.Repeat("9", 64)
	// 正式条目路径做成非空目录 → os.Remove 失败。
	entryDir := c.path(key)
	if merr := os.MkdirAll(entryDir, 0o755); merr != nil {
		t.Fatalf("MkdirAll(entryDir=%q) 失败: %v", entryDir, merr)
	}
	if werr := os.WriteFile(filepath.Join(entryDir, "inner"), []byte("x"), 0o644); werr != nil {
		t.Fatalf("写条目目录内文件失败: %v", werr)
	}
	// 半截路径做成非空目录 → os.Remove 失败。
	partDir := c.PartPath(key)
	if merr := os.MkdirAll(partDir, 0o755); merr != nil {
		t.Fatalf("MkdirAll(partDir=%q) 失败: %v", partDir, merr)
	}
	if werr := os.WriteFile(filepath.Join(partDir, "inner"), []byte("y"), 0o644); werr != nil {
		t.Fatalf("写半截目录内文件失败: %v", werr)
	}
	// 半截元数据做成普通文件 → 应仍被删除。
	if merr := c.WritePartMeta(key, PartMeta{Size: 1, SHA256: "abc"}); merr != nil {
		t.Fatalf("WritePartMeta(key) 失败: %v", merr)
	}

	out := c.DeleteKey(key)
	if out.EntryDeleted {
		t.Error("条目删除失败时 EntryDeleted = true, want false")
	}
	if out.PartDeleted {
		t.Error("半截删除失败时 PartDeleted = true, want false")
	}
	if !out.PartMetaDeleted {
		t.Error("半截元数据独立删除成功时 PartMetaDeleted = false, want true")
	}
	if out.Err == nil {
		t.Fatal("DeleteKey 含失败项时 Err = nil, want 非 nil")
	}
	errMsg := out.Err.Error()
	if !strings.Contains(errMsg, "删除缓存条目") || !strings.Contains(errMsg, "删除半截文件") {
		t.Errorf("DeleteKey 错误明细 = %q, 期望同时包含条目与半截删除失败信息", errMsg)
	}
	if _, serr := os.Stat(c.PartMetaPath(key)); !errors.Is(serr, os.ErrNotExist) {
		t.Errorf("半截元数据应已被删除，Stat err = %v, want NotExist", serr)
	}

	// 同目录其他正常 key 仍可成功删除（失败不相互影响）。
	goodKey := strings.Repeat("8", 64)
	if err := c.Set(goodKey, &Entry{Status: http.StatusOK, Body: []byte("good"), StoredAt: time.Now(), TTL: time.Hour}); err != nil {
		t.Fatalf("Set(goodKey) 失败: %v", err)
	}
	goodOut := c.DeleteKey(goodKey)
	if !goodOut.EntryDeleted || goodOut.Err != nil {
		t.Errorf("DeleteKey(goodKey) = %+v, want EntryDeleted=true Err=nil", goodOut)
	}
}

// TestDeleteKeyConcurrentWithWriteAndPart 验证并发场景（-race）：
//   - 多 goroutine 同时 SetWithTicket/BeginWrite/DeleteKey 同一 key 不竞态、不 panic；
//   - 并发删除与半截写入（持 PartLock 同时写 .part 与 .partmeta）串行化后两者始终一致
//     （要么都存在、要么都不存在，绝不残留孤立 partmeta 或孤立 part）；
//   - 全部结束后写状态表清理干净。
func TestDeleteKeyConcurrentWithWriteAndPart(t *testing.T) {
	c, _ := newManageTestCache(t)

	// ① SetWithTicket 与 DeleteKey 并发（跨 goroutine 每轮循环）。
	key := Key("http://registry.example:5480/v2/app/blobs/" + testTargetDigestA)
	const loops = 30
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < loops; i++ {
				switch id % 2 {
				case 0:
					tk := c.BeginWrite(key)
					_ = c.SetWithTicket(key, tk, &Entry{
						Status: http.StatusOK, Body: []byte("concurrent"), StoredAt: time.Now(), TTL: time.Hour,
						TargetKind: TargetKindPath, TargetHost: "registry.example:5480",
						Target: "v2/app/blobs/" + testTargetDigestA,
					})
					_ = c.PartWriteAllowed(tk)
					tk.End()
				default:
					c.DeleteKey(key)
				}
			}
		}(g)
	}
	wg.Wait()
	// 若仍存在条目，必须是完整可读的有效条目（不出现半截正式文件）。
	if _, serr := os.Stat(c.path(key)); serr == nil {
		e, oerr := c.Open(key)
		if oerr != nil {
			t.Fatalf("并发写删后若条目存在应可 Open，实际 err=%v", oerr)
		}
		_ = e.Close()
	}

	// ② 删除与半截写入并发：写侧持 PartLock 写 part + partmeta；删除持 PartLock 删两者。
	const rounds = 40
	for r := 0; r < rounds; r++ {
		pKey := fmt.Sprintf("%064x", r) // 每轮唯一 key
		var pw sync.WaitGroup
		pw.Add(2)
		go func() {
			defer pw.Done()
			mu := c.PartLock(pKey)
			mu.Lock()
			defer mu.Unlock()
			if werr := os.WriteFile(c.PartPath(pKey), []byte("part"), 0o644); werr != nil {
				t.Errorf("并发写半截失败 pKey=%q: %v", pKey, werr)
				return
			}
			if merr := c.WritePartMeta(pKey, PartMeta{Size: 4, SHA256: "abc"}); merr != nil {
				t.Errorf("并发写半截元数据失败 pKey=%q: %v", pKey, merr)
			}
		}()
		go func() {
			defer pw.Done()
			c.DeleteKey(pKey)
		}()
		pw.Wait()
		_, partErr := os.Stat(c.PartPath(pKey))
		_, metaErr := os.Stat(c.PartMetaPath(pKey))
		hasPart := partErr == nil
		hasMeta := metaErr == nil
		if hasPart != hasMeta {
			t.Fatalf("并发删除与半截写入后 part/meta 不一致：hasPart=%v hasMeta=%v (pKey=%q)",
				hasPart, hasMeta, pKey)
		}
	}

	// ③ 写状态表清理：全部 goroutine 结束且令牌 End 后不应有残留 keyState。
	deadline := time.Now().Add(2 * time.Second)
	for {
		c.stateMu.Lock()
		n := len(c.writeStates)
		c.stateMu.Unlock()
		if n == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Errorf("并发结束后 writeStates 残留 %d 项，期望全部清理", n)
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// TestDeleteKeyNoPartDoesNotGrowPartLocks 验证无 .part/.partmeta 的 key 执行 DeleteKey
// 后 PartLockCount 不增加；仅存在 partmeta 或仅存在 part 仍正确删除并统计。
func TestDeleteKeyNoPartDoesNotGrowPartLocks(t *testing.T) {
	c, _ := newManageTestCache(t)
	beforeLocks := c.PartLockCount()

	// 仅有正式条目（无半截）：DeleteKey 后锁表不增长。
	entryKey := Key("http://registry.example:5480/v2/app/blobs/" + testTargetDigestA)
	if err := c.Set(entryKey, &Entry{
		Status: http.StatusOK, Body: []byte("entry-body"), StoredAt: time.Now(), TTL: time.Hour,
	}); err != nil {
		t.Fatalf("Set(entryKey=%q) 失败: %v", entryKey, err)
	}
	out := c.DeleteKey(entryKey)
	if !out.EntryDeleted || out.PartDeleted || out.PartMetaDeleted || out.Err != nil {
		t.Errorf("DeleteKey(entryKey) = %+v, want EntryDeleted=true Part=false PartMeta=false Err=nil", out)
	}
	if got := c.PartLockCount(); got != beforeLocks {
		t.Errorf("无半截 key DeleteKey 后 PartLockCount = %d, want %d（不得为无半截 key 留下锁表条目）",
			got, beforeLocks)
	}

	// 完全不存在的 key：幂等成功且锁表不增长。
	missingKey := Key("http://registry.example:5480/v2/missing/blobs/" + testTargetDigestB)
	missingOut := c.DeleteKey(missingKey)
	if missingOut.EntryDeleted || missingOut.PartDeleted || missingOut.PartMetaDeleted ||
		missingOut.Bytes != 0 || missingOut.Err != nil {
		t.Errorf("DeleteKey(missingKey) = %+v, want 全 false/0/nil（幂等）", missingOut)
	}
	if got := c.PartLockCount(); got != beforeLocks {
		t.Errorf("不存在 key DeleteKey 后 PartLockCount = %d, want %d（不得增长）", got, beforeLocks)
	}

	// 仅有 partmeta（无 part、无正式条目）：正确删除 partmeta。
	metaOnlyKey := Key("http://registry.example:5480/v2/meta-only/blobs/" + testTargetDigestA)
	if werr := c.WritePartMeta(metaOnlyKey, PartMeta{
		Digest: testTargetDigestA, Size: 12, SHA256: strings.Repeat("a", 64),
		TargetKind: TargetKindPath, Host: "registry.example:5480",
		Target: "v2/meta-only/blobs/" + testTargetDigestA,
	}); werr != nil {
		t.Fatalf("WritePartMeta(metaOnlyKey) 失败: %v", werr)
	}
	metaOut := c.DeleteKey(metaOnlyKey)
	if metaOut.EntryDeleted || metaOut.PartDeleted || !metaOut.PartMetaDeleted ||
		metaOut.Bytes != 0 || metaOut.Err != nil {
		t.Errorf("DeleteKey(仅 partmeta) = %+v, want Entry=false Part=false PartMeta=true Bytes=0 Err=nil", metaOut)
	}
	if _, serr := os.Stat(c.PartMetaPath(metaOnlyKey)); !errors.Is(serr, fs.ErrNotExist) {
		t.Errorf("仅 partmeta 删除后 Stat(meta) err = %v, want NotExist", serr)
	}

	// 仅有 part（无 partmeta、无正式条目）：正确删除 part 并统计字节。
	partOnlyKey := Key("http://registry.example:5480/v2/part-only/blobs/" + testTargetDigestB)
	partData := []byte("only-part")
	if werr := os.WriteFile(c.PartPath(partOnlyKey), partData, 0o644); werr != nil {
		t.Fatalf("写仅 part 文件失败: %v", werr)
	}
	partOut := c.DeleteKey(partOnlyKey)
	if partOut.EntryDeleted || !partOut.PartDeleted || partOut.PartMetaDeleted ||
		partOut.Bytes != int64(len(partData)) || partOut.Err != nil {
		t.Errorf("DeleteKey(仅 part) = %+v, want Entry=false Part=true PartMeta=false Bytes=%d Err=nil",
			partOut, len(partData))
	}
	if _, serr := os.Stat(c.PartPath(partOnlyKey)); !errors.Is(serr, fs.ErrNotExist) {
		t.Errorf("仅 part 删除后 Stat(part) err = %v, want NotExist", serr)
	}
}

// TestSetWithTicketRejectsCrossKeyTicket 验证 SetWithTicket 校验 ticket.key 与写入 key 一致：
// BeginWrite(keyA) 令牌写 keyB 返回 ErrWriteStale，不写/不覆盖 keyB；同 key 令牌正常写入。
func TestSetWithTicketRejectsCrossKeyTicket(t *testing.T) {
	c, _ := newManageTestCache(t)
	keyA := Key("http://registry.example:5480/v2/app/blobs/" + testTargetDigestA)
	keyB := Key("http://registry.example:5480/v2/app/blobs/" + testTargetDigestB)

	ticketA := c.BeginWrite(keyA)
	defer ticketA.End()

	// keyB 原本不存在：跨 key 令牌不得写入。
	crossErr := c.SetWithTicket(keyB, ticketA, &Entry{
		Status: http.StatusOK, Body: []byte("cross-key"), StoredAt: time.Now(), TTL: time.Hour,
	})
	if !errors.Is(crossErr, ErrWriteStale) {
		t.Errorf("SetWithTicket(keyB, ticketA) err = %v, want ErrWriteStale（令牌与写入 key 不同）", crossErr)
	}
	if _, serr := os.Stat(c.FilePath(keyB)); !errors.Is(serr, fs.ErrNotExist) {
		t.Errorf("跨 key 令牌不得写出 keyB 文件，Stat err = %v, want NotExist", serr)
	}

	// keyB 已有内容：跨 key 令牌不得覆盖。
	if err := c.Set(keyB, &Entry{
		Status: http.StatusOK, Body: []byte("keep-keyB"), StoredAt: time.Now(), TTL: time.Hour,
	}); err != nil {
		t.Fatalf("Set(keyB 预置) 失败: %v", err)
	}
	crossErr2 := c.SetWithTicket(keyB, ticketA, &Entry{
		Status: http.StatusOK, Body: []byte("overwrite-attempt"), StoredAt: time.Now(), TTL: time.Hour,
	})
	if !errors.Is(crossErr2, ErrWriteStale) {
		t.Errorf("SetWithTicket(keyB 已有条目, ticketA) err = %v, want ErrWriteStale", crossErr2)
	}
	gotB, okB := c.Get(keyB)
	if !okB || string(gotB.Body) != "keep-keyB" {
		t.Errorf("跨 key 令牌不得覆盖 keyB，Get = (ok=%v body=%q), want (true, keep-keyB)", okB, gotB.Body)
	}

	// 同 key 令牌可正常写入。
	ticketB := c.BeginWrite(keyB)
	if err := c.SetWithTicket(keyB, ticketB, &Entry{
		Status: http.StatusOK, Body: []byte("valid-keyB"), StoredAt: time.Now(), TTL: time.Hour,
	}); err != nil {
		t.Fatalf("SetWithTicket(keyB, ticketB) 意外报错: %v", err)
	}
	ticketB.End()
	gotB2, okB2 := c.Get(keyB)
	if !okB2 || string(gotB2.Body) != "valid-keyB" {
		t.Errorf("同 key 令牌写入后 Get = (ok=%v body=%q), want (true, valid-keyB)", okB2, gotB2.Body)
	}
	// keyA 本身仍无缓存条目（跨 key 失败不产生副作用）。
	if _, serr := os.Stat(c.FilePath(keyA)); !errors.Is(serr, fs.ErrNotExist) {
		t.Errorf("跨 key 写入失败不应写出 keyA 文件，Stat err = %v, want NotExist", serr)
	}
}

// TestDeleteKeyConcurrentIdempotentCounts 验证并发 DeleteKey 同一 key 的幂等计数：
// 多个 goroutine 并发删除同一 key 时，条目/半截/半截元数据各自恰好只被统计一次、
// 字节只累计一次、均无错误；并发期间其他 key 的 BeginWrite/End 可正常完成（无死锁/长阻塞）。
func TestDeleteKeyConcurrentIdempotentCounts(t *testing.T) {
	c, _ := newManageTestCache(t)
	const rounds = 12

	otherKey := Key("http://registry.example:5480/v2/other/blobs/" + testTargetDigestA)
	stopOther := make(chan struct{})
	otherDone := make(chan struct{})
	go func() {
		defer close(otherDone)
		for {
			select {
			case <-stopOther:
				return
			default:
			}
			tk := c.BeginWrite(otherKey)
			if !tk.Valid() {
				// 记录错误通过 panic? 用原子标记更安全；这里只在测试主线程断言无法传递，
				// 用 t.Errorf 不安全（跨 goroutine）；改为直接 End 并返回由下方等待可见。
				tk.End()
				return
			}
			tk.End()
		}
	}()

	for r := 0; r < rounds; r++ {
		key := fmt.Sprintf("%064x", r+1)
		entryBody := bytes.Repeat([]byte("E"), 512+r)
		if err := c.Set(key, &Entry{
			Status: http.StatusOK, Body: entryBody, StoredAt: time.Now(), TTL: time.Hour,
		}); err != nil {
			t.Fatalf("round=%d Set(key=%q) 失败: %v", r, key, err)
		}
		partData := bytes.Repeat([]byte("P"), 64+r)
		if werr := os.WriteFile(c.PartPath(key), partData, 0o644); werr != nil {
			t.Fatalf("round=%d 写 part 失败: %v", r, werr)
		}
		if merr := c.WritePartMeta(key, PartMeta{
			Digest: testTargetDigestA, Size: int64(len(partData)), SHA256: strings.Repeat("b", 64),
		}); merr != nil {
			t.Fatalf("round=%d WritePartMeta 失败: %v", r, merr)
		}

		var wg sync.WaitGroup
		var entryDel, partDel, metaDel atomic.Int32
		var totalBytes atomic.Int64
		errCh := make(chan error, 3)
		for g := 0; g < 3; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				out := c.DeleteKey(key)
				if out.EntryDeleted {
					entryDel.Add(1)
				}
				if out.PartDeleted {
					partDel.Add(1)
				}
				if out.PartMetaDeleted {
					metaDel.Add(1)
				}
				totalBytes.Add(out.Bytes)
				if out.Err != nil {
					errCh <- out.Err
				}
			}()
		}
		roundDone := make(chan struct{})
		go func() { wg.Wait(); close(roundDone) }()
		select {
		case <-roundDone:
		case <-time.After(5 * time.Second):
			t.Fatalf("round=%d 并发 DeleteKey 5s 未完成（疑似死锁或临界区阻塞）", r)
		}
		close(errCh)
		for err := range errCh {
			t.Errorf("round=%d 并发 DeleteKey 意外报错: %v", r, err)
		}
		if got := entryDel.Load(); got != 1 {
			t.Errorf("round=%d EntryDeleted 计数 = %d, want 1（幂等只统计一次）", r, got)
		}
		if got := partDel.Load(); got != 1 {
			t.Errorf("round=%d PartDeleted 计数 = %d, want 1（幂等只统计一次）", r, got)
		}
		if got := metaDel.Load(); got != 1 {
			t.Errorf("round=%d PartMetaDeleted 计数 = %d, want 1（幂等只统计一次）", r, got)
		}
		if want := int64(len(entryBody) + len(partData)); totalBytes.Load() != want {
			t.Errorf("round=%d 总 Bytes = %d, want %d（条目正文 + 半截正文各只计一次）", r, totalBytes.Load(), want)
		}
		if _, serr := os.Stat(c.FilePath(key)); !errors.Is(serr, fs.ErrNotExist) {
			t.Errorf("round=%d 删除后条目仍存在，Stat err = %v", r, serr)
		}
		if _, serr := os.Stat(c.PartMetaPath(key)); !errors.Is(serr, fs.ErrNotExist) {
			t.Errorf("round=%d 删除后 partmeta 仍存在，Stat err = %v", r, serr)
		}
	}

	close(stopOther)
	select {
	case <-otherDone:
	case <-time.After(5 * time.Second):
		t.Fatal("并发 DeleteKey 期间其他 key 的 BeginWrite/End 未能完成（疑似锁阻塞）")
	}
	// 结束前所有令牌 End 后写状态表清理。
	deadline := time.Now().Add(2 * time.Second)
	for {
		c.stateMu.Lock()
		n := len(c.writeStates)
		c.stateMu.Unlock()
		if n == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Errorf("并发结束后 writeStates 残留 %d 项，want 0", n)
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// TestDeleteKeyWaitsForPartWriterEvenWhenPartAbsent 验证 P1 修复：即使删除开始时
// .part/.partmeta 都不存在（写侧刚通过 PartWriteAllowed、仍在复制大前缀到临时文件），
// DeleteKey 也必须持半截写锁等待，并在写侧落盘 part+meta 后将其一并删除，不得残留。
func TestDeleteKeyWaitsForPartWriterEvenWhenPartAbsent(t *testing.T) {
	c, _ := newManageTestCache(t)
	key := Key("http://registry.example:5480/v2/app/blobs/" + testTargetDigestA)

	ticket := c.BeginWrite(key)
	defer ticket.End()
	if !c.PartWriteAllowed(ticket) {
		t.Fatal("新领取写令牌 PartWriteAllowed() = false, want true（写侧应获准保存半截）")
	}

	// 模拟写侧已通过 PartWriteAllowed 并持有半截写锁：此刻正在复制前缀到临时文件，
	// 正式的 .part/.partmeta 尚未出现（删除此刻 stat 两者都不存在）。
	unlockWriter := c.LockPart(key)
	if _, serr := os.Stat(c.PartPath(key)); !errors.Is(serr, fs.ErrNotExist) {
		unlockWriter()
		t.Fatalf("模拟写侧持锁初期 .part 不应存在，Stat err = %v, want NotExist", serr)
	}
	if _, serr := os.Stat(c.PartMetaPath(key)); !errors.Is(serr, fs.ErrNotExist) {
		unlockWriter()
		t.Fatalf("模拟写侧持锁初期 .partmeta 不应存在，Stat err = %v, want NotExist", serr)
	}

	deleteDone := make(chan DeleteOutcome, 1)
	go func() { deleteDone <- c.DeleteKey(key) }()

	// 等待 DeleteKey 进入并阻塞在分 key 半截写锁上（refs 从 1 增至 2）。
	deadline := time.Now().Add(3 * time.Second)
	for {
		c.partLocksMu.Lock()
		e := c.partLocks[key]
		refs := -1
		if e != nil {
			refs = e.refs
		}
		c.partLocksMu.Unlock()
		if refs >= 2 {
			break
		}
		if time.Now().After(deadline) {
			unlockWriter()
			t.Fatalf("DeleteKey 未在 3s 内进入分 key 半截写锁等待（partLocks[%q].refs 未达到 2）", key)
		}
		time.Sleep(1 * time.Millisecond)
	}
	select {
	case out := <-deleteDone:
		unlockWriter()
		t.Fatalf("DeleteKey 在写侧仍持锁时提前返回（out=%+v），半截写侧随后落盘将残留", out)
	default:
	}

	// 写侧完成复制并发布 part + meta（仍在写锁内），随后释放锁。
	partData := []byte("large-prefix-while-delete-waits")
	if werr := os.WriteFile(c.PartPath(key), partData, 0o644); werr != nil {
		unlockWriter()
		t.Fatalf("写侧写半截失败: %v", werr)
	}
	if merr := c.WritePartMeta(key, PartMeta{
		Digest: testTargetDigestA, Size: int64(len(partData)), SHA256: strings.Repeat("c", 64),
	}); merr != nil {
		unlockWriter()
		t.Fatalf("写侧写半截元数据失败: %v", merr)
	}
	unlockWriter()

	var out DeleteOutcome
	select {
	case out = <-deleteDone:
	case <-time.After(3 * time.Second):
		t.Fatal("释放写侧锁后 DeleteKey 3s 内未完成")
	}
	if out.Err != nil {
		t.Fatalf("DeleteKey(key=%q) 意外错误: %v", key, out.Err)
	}
	if !out.PartDeleted || !out.PartMetaDeleted {
		t.Errorf("DeleteKey 结果 = %+v, want PartDeleted=true PartMetaDeleted=true（写侧落盘后应被删除）", out)
	}
	for _, path := range []string{c.PartPath(key), c.PartMetaPath(key)} {
		if _, serr := os.Stat(path); !errors.Is(serr, fs.ErrNotExist) {
			t.Errorf("DeleteKey 返回后不得残留半截产物 path=%q, Stat err = %v, want NotExist", path, serr)
		}
	}
	if got := c.PartLockCount(); got != 0 {
		t.Errorf("写锁释放且删除完成后 PartLockCount = %d, want 0（引用计数应回收锁表条目）", got)
	}
}

// TestBatchDeleteKeyDoesNotGrowPartLocks 验证批量 DeleteKey（正式条目 / 仅 part / 仅
// partmeta / part+meta 混合）结束后半截锁表与条目锁表都不随历史 key 增长。
func TestBatchDeleteKeyDoesNotGrowPartLocks(t *testing.T) {
	c, _ := newManageTestCache(t)
	const n = 64
	for i := 0; i < n; i++ {
		key := fmt.Sprintf("%064x", i+1)
		withEntry := i%2 == 0
		withPart := i%3 != 0
		withMeta := i%4 != 0
		if withEntry {
			if err := c.Set(key, &Entry{
				Status: http.StatusOK, Body: []byte(fmt.Sprintf("body-%d", i)),
				StoredAt: time.Now(), TTL: time.Hour,
			}); err != nil {
				t.Fatalf("i=%d Set(key=%q) 失败: %v", i, key, err)
			}
		}
		if withPart {
			if err := os.WriteFile(c.PartPath(key), []byte(fmt.Sprintf("part-%d", i)), 0o644); err != nil {
				t.Fatalf("i=%d 写 part 失败: %v", i, err)
			}
		}
		if withMeta {
			if err := c.WritePartMeta(key, PartMeta{Digest: testTargetDigestA, Size: 1, SHA256: "x"}); err != nil {
				t.Fatalf("i=%d 写 partmeta 失败: %v", i, err)
			}
		}
		out := c.DeleteKey(key)
		if out.Err != nil {
			t.Fatalf("i=%d DeleteKey(key=%q) 意外错误: %v", i, key, out.Err)
		}
		if out.EntryDeleted != withEntry || out.PartDeleted != withPart || out.PartMetaDeleted != withMeta {
			t.Errorf("i=%d DeleteKey 结果 = %+v, want Entry=%v Part=%v PartMeta=%v",
				i, out, withEntry, withPart, withMeta)
		}
		for _, path := range []string{c.FilePath(key), c.PartPath(key), c.PartMetaPath(key)} {
			if _, serr := os.Stat(path); !errors.Is(serr, fs.ErrNotExist) {
				t.Errorf("i=%d DeleteKey 后 path=%q 应不存在，Stat err = %v", i, path, serr)
			}
		}
	}
	if got := c.PartLockCount(); got != 0 {
		t.Errorf("批量 DeleteKey 后 PartLockCount = %d, want 0（锁表不得随历史 key 增长）", got)
	}
	c.entryLocksMu.Lock()
	entryLockN := len(c.entryLocks)
	c.entryLocksMu.Unlock()
	if entryLockN != 0 {
		t.Errorf("批量 DeleteKey 后条目锁表条目数 = %d, want 0（锁表不得随历史 key 增长）", entryLockN)
	}
}

// TestDeleteKeyDoesNotBlockOtherKeyEntryOps 验证 P4 锁粒度：keyA 的 DeleteKey 已持有
// 其条目锁并等待自己的分 key 半截锁时，同缓存实例其他 key 的 BeginWrite 与
// SetWithTicket 必须能立即完成（全局 stateMu 未被删除临界区占用），且 keyA 释放后
// 正常删除、keyB 数据完整。
func TestDeleteKeyDoesNotBlockOtherKeyEntryOps(t *testing.T) {
	c, _ := newManageTestCache(t)
	keyA := Key("http://registry.example:5480/v2/app/blobs/" + testTargetDigestA)
	keyB := Key("http://registry.example:5480/v2/other/blobs/" + testTargetDigestB)

	if err := c.Set(keyA, &Entry{
		Status: http.StatusOK, Body: []byte("entry-A"), StoredAt: time.Now(), TTL: time.Hour,
	}); err != nil {
		t.Fatalf("Set(keyA) 失败: %v", err)
	}
	if err := os.WriteFile(c.PartPath(keyA), []byte("part-A"), 0o644); err != nil {
		t.Fatalf("写 keyA 半截失败: %v", err)
	}

	// 人为占住 keyA 的分 key 半截写锁，让 DeleteKey(keyA) 停在持条目锁之后的阶段。
	unlockPartA := c.LockPart(keyA)
	deleteDone := make(chan DeleteOutcome, 1)
	go func() { deleteDone <- c.DeleteKey(keyA) }()

	deadline := time.Now().Add(3 * time.Second)
	for {
		c.partLocksMu.Lock()
		e := c.partLocks[keyA]
		refs := -1
		if e != nil {
			refs = e.refs
		}
		c.partLocksMu.Unlock()
		if refs >= 2 {
			break
		}
		if time.Now().After(deadline) {
			unlockPartA()
			t.Fatalf("DeleteKey(keyA) 未在 3s 内进入分 key 半截锁等待（refs 未达到 2）")
		}
		time.Sleep(1 * time.Millisecond)
	}
	select {
	case out := <-deleteDone:
		unlockPartA()
		t.Fatalf("DeleteKey(keyA) 在持锁等待阶段提前返回: %+v", out)
	default:
	}

	// 全局状态锁必须空闲：删除的临界区不应在等待分 key 锁时占着 stateMu。
	if !c.stateMu.TryLock() {
		unlockPartA()
		t.Fatal("DeleteKey(keyA) 等待分 key 锁时仍占用 stateMu（会阻塞其他 key 的 BeginWrite/SetWithTicket）")
	}
	c.stateMu.Unlock()

	// 其他 key 的 BeginWrite + SetWithTicket 必须能在此刻完成。
	wantB := []byte("keyB-written-while-keyA-deleting")
	otherDone := make(chan error, 1)
	go func() {
		tk := c.BeginWrite(keyB)
		err := c.SetWithTicket(keyB, tk, &Entry{
			Status: http.StatusOK, Body: wantB, StoredAt: time.Now(), TTL: time.Hour,
			TargetKind: TargetKindPath, TargetHost: "registry.example:5480",
			Target: "v2/other/blobs/" + testTargetDigestB,
		})
		tk.End()
		otherDone <- err
	}()
	select {
	case err := <-otherDone:
		if err != nil {
			unlockPartA()
			t.Fatalf("DeleteKey(keyA) 进行中 SetWithTicket(keyB) 意外错误: %v", err)
		}
	case <-time.After(2 * time.Second):
		unlockPartA()
		t.Fatal("DeleteKey(keyA) 进行中其他 key 的 BeginWrite/SetWithTicket 2s 未完成（被阻塞）")
	}
	if got, ok := c.Get(keyB); !ok || string(got.Body) != string(wantB) {
		c.Remove(keyB)
		unlockPartA()
		t.Fatalf("其他 key 写入后 Get(keyB) = (ok=%v body=%q), want (true, %q)", ok, got.Body, wantB)
	}

	// 放行 keyA 的半截锁：删除正常完成。
	unlockPartA()
	var out DeleteOutcome
	select {
	case out = <-deleteDone:
	case <-time.After(3 * time.Second):
		t.Fatal("放行后 DeleteKey(keyA) 3s 内未完成")
	}
	if out.Err != nil {
		t.Fatalf("DeleteKey(keyA) 意外错误: %v", out.Err)
	}
	if !out.EntryDeleted || !out.PartDeleted {
		t.Errorf("DeleteKey(keyA) 结果 = %+v, want EntryDeleted=true PartDeleted=true", out)
	}
	for _, path := range []string{c.FilePath(keyA), c.PartPath(keyA)} {
		if _, serr := os.Stat(path); !errors.Is(serr, fs.ErrNotExist) {
			t.Errorf("DeleteKey(keyA) 后 path=%q 应不存在，Stat err = %v", path, serr)
		}
	}
	if got, ok := c.Get(keyB); !ok || string(got.Body) != string(wantB) {
		t.Errorf("keyA 删除后 keyB 不应受影响，Get(keyB) = (ok=%v body=%q)", ok, got.Body)
	}
	if got := c.PartLockCount(); got != 0 {
		t.Errorf("全部操作完成后 PartLockCount = %d, want 0", got)
	}
	c.entryLocksMu.Lock()
	entryLockN := len(c.entryLocks)
	c.entryLocksMu.Unlock()
	if entryLockN != 0 {
		t.Errorf("全部操作完成后条目锁表条目数 = %d, want 0", entryLockN)
	}
}

// TestPartLockPinnedVsLockPartRecycled 验证兼容接口 PartLock 的 pinned 语义与生产
// LockPart 引用计数回收语义：直接 PartLock 获取的条目标记 pinned，不随引用归零回收
// （旧调用方无法报告释放，避免旧指针与新指针互斥失效）；生产路径 LockPart 释放后
// 引用归零即回收，不随历史 key 增长锁表。
func TestPartLockPinnedVsLockPartRecycled(t *testing.T) {
	c, _ := newManageTestCache(t)
	pinnedKey := "k-pinned-lock"
	recycledKey := "k-recycled-lock"

	mu := c.PartLock(pinnedKey)
	mu.Lock()
	mu.Unlock()
	if got := c.PartLockCount(); got != 1 {
		t.Fatalf("PartLock 获取后 PartLockCount = %d, want 1", got)
	}
	// 通过 LockPart 获取同一 key 复用同一条目；释放后因 pinned 仍保留。
	unlockPinned := c.LockPart(pinnedKey)
	if got := c.PartLockCount(); got != 1 {
		t.Errorf("锁定 key 经 LockPart 后 PartLockCount = %d, want 1（同 key 复用条目）", got)
	}
	unlockPinned()
	if got := c.PartLockCount(); got != 1 {
		t.Errorf("pinned 条目释放成员引用后 PartLockCount = %d, want 1（pinned 不自动回收）", got)
	}

	// 另一 key 走生产 LockPart：释放后引用归零回收（总条目数只剩 pinned 那条）。
	unlockRecycled := c.LockPart(recycledKey)
	if got := c.PartLockCount(); got != 2 {
		t.Errorf("LockPart(新 key) 期间 PartLockCount = %d, want 2", got)
	}
	unlockRecycled()
	if got := c.PartLockCount(); got != 1 {
		t.Errorf("LockPart(新 key) 释放后 PartLockCount = %d, want 1（可回收 key 不残留）", got)
	}
}
