// represent_test.go —— 传输表示识别与归一化的单测（归一化合并 MVP）：
// 覆盖判定表每一行、gzip/zstd 归一化往返、归一化响应头语义、探测准入档位阈值。
package proxy

import (
	"bytes"
	"compress/gzip"
	"io"
	"net/http"
	"testing"

	"github.com/klauspost/compress/zstd"
)

// zstdCompress 测试辅助：zstd 压缩（固定输出，失败即 Fatal）。
func zstdCompress(t *testing.T, raw []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw, err := zstd.NewWriter(&buf)
	if err != nil {
		t.Fatalf("创建 zstd 写入器失败: %v", err)
	}
	if _, err := zw.Write(raw); err != nil {
		t.Fatalf("zstd 压缩失败: %v", err)
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("zstd 收尾失败: %v", err)
	}
	return buf.Bytes()
}

// mustGzip 测试辅助：gzip 压缩（包内实现，与 tests/gzip_replay_test.go 的同名 helper 语义一致，失败即 panic 便于发现）。
func mustGzip(raw []byte) []byte {
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if _, err := zw.Write(raw); err != nil {
		panic(err)
	}
	if err := zw.Close(); err != nil {
		panic(err)
	}
	return buf.Bytes()
}

// TestIdentifyTransportReprTable 判定表逐行覆盖（主证=响应头，佐证=头部魔数）。
func TestIdentifyTransportReprTable(t *testing.T) {
	gz := []byte{0x1f, 0x8b, 0x08, 0x00, 0x00}
	zs := []byte{0x28, 0xb5, 0x2f, 0xfd, 0x00}
	raw := []byte("plain text content")
	cases := []struct {
		name string
		ce   string
		head []byte
		want transportRepr
	}{
		{"头空_无魔数_identity", "", raw, reprIdentity},
		{"头identity_无魔数", "identity", raw, reprIdentity},
		{"头空_内容gzip包_不解码", "", gz, reprIdentity},
		{"头identity_内容zstd包_不解码", "identity", zs, reprIdentity},
		{"头gzip_魔数一致_传输gzip", "gzip", gz, reprGzip},
		{"头x-gzip等价识别", "X-GZIP", gz, reprGzip},
		{"头zstd_魔数一致_传输zstd", "zstd", zs, reprZstd},
		{"头gzip_魔数矛盾_不可识别", "gzip", raw, reprUnrecognized},
		{"头zstd_魔数矛盾_不可识别", "zstd", raw, reprUnrecognized},
		{"头br_无法交叉验证", "br", raw, reprUnrecognized},
		{"头deflate_不支持", "deflate", raw, reprUnrecognized},
		{"头未知编码值", "xz", raw, reprUnrecognized},
		{"多值含不支持编码", "gzip, br", gz, reprUnrecognized},
		{"样本不足信头_gzip", "gzip", gz[:1], reprGzip},
		{"样本不足信头_zstd", "zstd", zs[:2], reprZstd},
		{"无样本信头_identity", "identity", nil, reprIdentity},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			if got := identifyTransportRepr(tc.ce, tc.head); got != tc.want {
				t.Fatalf("identifyTransportRepr(ce=%q, head=%x) = %s, want %s", tc.ce, tc.head, got, tc.want)
			}
		})
	}
}

// TestNormalizationRoundTrip gzip/zstd 归一化往返：压缩流 → 识别 → 解一层 → 原文逐字节一致。
func TestNormalizationRoundTrip(t *testing.T) {
	original := bytes.Repeat([]byte("proxy-cache 归一化往返测试内容。"), 500)
	for _, tc := range []struct {
		name string
		ce   string
		wire []byte
	}{
		{"gzip 往返", "gzip", mustGzip(original)},
		{"zstd 往返", "zstd", zstdCompress(t, original)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// 首部样本与剩余 body 分两段喂入，验证 MultiReader 顺序解码正确
			repr := identifyTransportRepr(tc.ce, tc.wire[:4])
			if repr != reprGzip && repr != reprZstd {
				t.Fatalf("识别结果 = %s, want 传输编码", repr)
			}
			rc, err := buildNormalizedReader(repr, tc.wire[:10], bytes.NewReader(tc.wire[10:]))
			if err != nil {
				t.Fatalf("构建归一化读流失败: %v", err)
			}
			defer func() { _ = rc.Close() }()
			got, err := io.ReadAll(rc)
			if err != nil {
				t.Fatalf("归一化读流出错: %v", err)
			}
			if !bytes.Equal(got, original) {
				t.Fatalf("归一化往返不一致（len got=%d want=%d）", len(got), len(original))
			}
		})
	}
}

// TestApplyNormalizedEntryHeader 归一化响应头语义：剥 Content-Encoding 与 Content-Length，
// 其余头保留。
func TestApplyNormalizedEntryHeader(t *testing.T) {
	h := http.Header{}
	h.Set("Content-Type", "application/octet-stream")
	h.Set("Content-Encoding", "gzip")
	h.Set("Content-Length", "123")
	applyNormalizedEntryHeader(h)
	if got := h.Get("Content-Encoding"); got != "" {
		t.Errorf("Content-Encoding = %q, want 空（归一化后剥离）", got)
	}
	if got := h.Get("Content-Length"); got != "" {
		t.Errorf("Content-Length = %q, want 空（压缩域长度作废）", got)
	}
	if got := h.Get("Content-Type"); got != "application/octet-stream" {
		t.Errorf("Content-Type = %q, 不应被改动", got)
	}
}

// TestProbeAdmissionTier 探测准入档位阈值边界（按归一化后字节数）。
func TestProbeAdmissionTier(t *testing.T) {
	cases := []struct {
		b    int64
		want string
	}{
		{32 << 10, probeTierFull},
		{32<<10 - 1, probeTierSlow},
		{4 << 10, probeTierSlow},
		{4<<10 - 1, probeTierIDOnly},
		{16, probeTierIDOnly},
		{15, probeTierNone},
		{0, probeTierNone},
	}
	for _, tc := range cases {
		if got := probeAdmissionTier(tc.b); got != tc.want {
			t.Fatalf("probeAdmissionTier(%d) = %s, want %s", tc.b, got, tc.want)
		}
	}
}
