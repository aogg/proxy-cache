// represent.go —— 传输表示识别与归一化（归一化合并 MVP，2026-12-23 设计评审通过）。
//
// 公理：不假定任何源返回错误内容，每个源都是正确的；多源之间的问题只出在「合并」——
// 不同源对同一内容块的「传输表示」可能不同（identity(原样) / gzip / zstd 传输编码），
// 跨源按字节拼接必须建立在「同一表示」（blob 存储字节域）上。理论支点：blob 的 sha256
// 摘要定义在存储字节本身，正确源解出传输编码后的字节必然与摘要一致 ⇒ 正确源归一化后
// 必然逐字节一致。头判定因此不是「抓坏源」，而是「识别表示 + 确认可合并」。
//
// 判定表（主证=响应头 Content-Encoding(内容编码响应头)，佐证=头部字节魔数）：
//   头无/identity + 无魔数             → identity（直接在归一化域比对）
//   头无/identity + gzip 魔数(1F 8B)   → identity（内容块本身就是 gzip 包，docker 层正是如此；不解码）
//   头无/identity + zstd 魔数          → identity（同上不解码）
//   头 gzip + gzip 魔数                → 传输 gzip（解一层）
//   头 zstd + zstd 魔数                → 传输 zstd（解一层）
//   头与魔数矛盾 / br 等无法交叉验证 / 未知编码 → 不可识别（仅本次合并剔除，不熔断）
//   样本字节少于魔数长度               → 信响应头（样本不足以证伪魔数）
package proxy

import (
	"bytes"
	"compress/gzip"
	"io"
	"net/http"
	"strings"

	"github.com/klauspost/compress/zstd"
)

// 传输表示枚举（判定结果；String() 供结构化日志 verdict 字段使用）。
type transportRepr int

const (
	// reprIdentity 原样表示：线上字节即 blob 存储字节（含「内容块本身是 gzip/zstd 包
	// 但响应头未声明传输编码」的情形——魔数是内容属性，不是传输属性，绝不因此解码）。
	reprIdentity transportRepr = iota
	// reprGzip 传输 gzip：需解一层传输编码。
	reprGzip
	// reprZstd 传输 zstd：需解一层传输编码。
	reprZstd
	// reprUnrecognized 表示不可识别：头与魔数矛盾 / br 等无法交叉验证 / 未知编码值。
	// 处置=仅本次合并剔除（公理下源是正确的，异常只是「这次没能合并」，不熔断不封禁）。
	reprUnrecognized
)

// String 传输表示的人类可读值（日志 verdict 字段）。
func (r transportRepr) String() string {
	switch r {
	case reprIdentity:
		return "identity"
	case reprGzip:
		return "gzip"
	case reprZstd:
		return "zstd"
	default:
		return "unrecognized"
	}
}

// 传输编码魔数（佐证用）：gzip 2 字节、zstd 4 字节。
var (
	magicGzip = []byte{0x1f, 0x8b}
	magicZstd = []byte{0x28, 0xb5, 0x2f, 0xfd}
)

// hasMagicPrefix 头部样本是否以 magic 开头（样本不足魔数长度时返回 false，由判定表
// 按「样本不足信响应头」规则处理）。
func hasMagicPrefix(head []byte, magic []byte) bool {
	return len(head) >= len(magic) && bytes.Equal(head[:len(magic)], magic)
}

// reprMagicLabel 头部样本的魔数展示值（结构化日志 magic 字段）：
// "gzip_magic" / "zstd_magic" / "none"（样本不足或无魔数）。
func reprMagicLabel(head []byte) string {
	switch {
	case hasMagicPrefix(head, magicGzip):
		return "gzip_magic"
	case hasMagicPrefix(head, magicZstd):
		return "zstd_magic"
	default:
		return "none"
	}
}

// identifyTransportRepr 按判定表识别一次上游响应的传输表示。
// ceHeader 为响应头 Content-Encoding 原值；head 为探测/缓冲的首部字节样本（可为 nil：
// 无样本时完全信响应头；中段 Range 探测的场景传 nil——中段字节天然无魔数可比）。
func identifyTransportRepr(ceHeader string, head []byte) transportRepr {
	ce := strings.ToLower(strings.TrimSpace(ceHeader))
	if ce == "" {
		ce = "identity"
	}
	// 只要出现本方案不支持的编码值（br / deflate / xz / 多值组合里的未知项等）即判
	// 不可识别：部分解码会产出「半段压缩拼半段原样」的混合体，绝不放行
	for _, tok := range strings.Split(ce, ",") {
		tok = strings.TrimSpace(tok)
		switch tok {
		case "identity", "gzip", "x-gzip", "zstd":
		default:
			return reprUnrecognized
		}
	}
	switch {
	case strings.Contains(ce, "gzip"):
		if len(head) < len(magicGzip) || hasMagicPrefix(head, magicGzip) {
			return reprGzip
		}
		return reprUnrecognized
	case strings.Contains(ce, "zstd"):
		if len(head) < len(magicZstd) || hasMagicPrefix(head, magicZstd) {
			return reprZstd
		}
		return reprUnrecognized
	default:
		// identity：魔数只是内容属性佐证，无论有无都不改变判定（不解码）
		return reprIdentity
	}
}

// 探测准入档位阈值（按「归一化后字节数」分级，非线上字节；归一化比率<1）。
const (
	// chunkProbeTierFullBytes 完整确认档：≥32KB 归一化字节，完整一致确认，正常入池。
	chunkProbeTierFullBytes int64 = 32 << 10
	// chunkProbeTierSlowBytes 慢层档：≥4KB 不足 32KB，初步一致（复用既有 50% 降层语义）。
	chunkProbeTierSlowBytes int64 = 4 << 10
	// chunkProbeTierIdentifyBytes 仅识别档：≥16 字节即完成表示识别（本层不入分片池，
	// 表示档案随结构化日志保留）。
	chunkProbeTierIdentifyBytes int64 = 16
)

// 探测准入档位枚举（结构化日志 tier 字段）。
const (
	probeTierFull    = "full"    // ≥32KB：完整一致确认，正常入池
	probeTierSlow    = "slow"    // 4KB~32KB：初步一致，入慢层
	probeTierIDOnly  = "id_only" // 16B~4KB：仅完成表示识别，本层不入池
	probeTierNone    = "none"    // 不足 16 字节：无法识别，按既有探测失败处理
	probeTierEncoded = "non_identity"
)

// probeAdmissionTier 按归一化后字节数判定探测准入档位（纯函数，可单测）。
func probeAdmissionTier(normBytes int64) string {
	switch {
	case normBytes >= chunkProbeTierFullBytes:
		return probeTierFull
	case normBytes >= chunkProbeTierSlowBytes:
		return probeTierSlow
	case normBytes >= chunkProbeTierIdentifyBytes:
		return probeTierIDOnly
	default:
		return probeTierNone
	}
}

// buildNormalizedReader 构建归一化读流：把「首部样本 + 活体 body」按识别出的传输表示
// 解一层，输出 blob 存储字节域的字节。identity 原样包装返回。返回值 Close 释放解码器
// 资源（流式路径经 probeResult.onClose 注册，随上游关闭链统一收尾）；解一层的中途失败
// 以 Read 错误形态上浮，由调用方既有「commit 后失败」路径终止。
func buildNormalizedReader(repr transportRepr, head []byte, body io.Reader) (io.ReadCloser, error) {
	var src io.Reader = body
	if len(head) > 0 {
		src = io.MultiReader(bytes.NewReader(head), body)
	}
	switch repr {
	case reprGzip:
		return gzip.NewReader(src)
	case reprZstd:
		zr, err := zstd.NewReader(src, zstd.WithDecoderConcurrency(1))
		if err != nil {
			return nil, err
		}
		return zr.IOReadCloser(), nil
	default:
		return io.NopCloser(src), nil
	}
}

// applyNormalizedEntryHeader 归一化语义的响应头重写：剥 Content-Encoding（缓存信封与
// 客户端响应都按 identity 语义），删 Content-Length（压缩域长度对归一化流无意义——
// 流式路径交给 Go 按 chunked 直供；serveEntry 回放按条目实际长度回填）。
func applyNormalizedEntryHeader(h http.Header) {
	h.Del("Content-Encoding")
	h.Del("Content-Length")
}

// normalizeBucketToIdentity 把整包缓冲的压缩域字节流解码转存为新的原样字节桶：
// 返回新桶与归一化长度。解码中途失败返回错误（调用方保留原桶退化旧语义），原桶不动。
func normalizeBucketToIdentity(bucket *bodyBucket, repr transportRepr, dir string) (*bodyBucket, int64, error) {
	src, err := bucket.Section(0, -1)
	if err != nil {
		return nil, 0, err
	}
	defer func() { _ = src.Close() }()
	dec, err := buildNormalizedReader(repr, nil, src)
	if err != nil {
		return nil, 0, err
	}
	defer func() { _ = dec.Close() }()
	nb := newBodyBucket(dir)
	n, cerr := io.CopyBuffer(nb, dec, make([]byte, streamChunkSize))
	if cerr != nil {
		_ = nb.Close()
		return nil, 0, cerr
	}
	return nb, n, nil
}
