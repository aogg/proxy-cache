// partial_provenance.go —— blob 半截文件的来源可信度与内容级校验：
// 半截元数据的自哈希只能证明「文件内容与元数据一致」，不能证明前缀属于目标 digest；
// 复用前必须额外做内容级校验（向可用上游按少量样本 Range 对账前缀字节），并修掉
// TOCTOU / meta 发布非原子 / 清理不持锁等问题；绝不能把未经内容校验的毒前缀回放给客户端。

package proxy

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"proxy-cache/cache"
	"proxy-cache/config"
)

// PartProbeHeader 半截前缀内容校验探测请求的内部标记头（测试假上游据此区分探测请求；
// 真实上游忽略该头。属于内部请求头，不来自客户端透传白名单）。
const PartProbeHeader = "X-Proxy-Cache-Part-Probe"

// errResumePartialUnusable 半截文件来源不可信/校验失败/截断后仍不满足区间：
// 已丢弃半截，调用方按无半截处理（完整 GET 在执行方内降级全量回源；区间请求走旧版 206 透传）。
var errResumePartialUnusable = errors.New("本地 blob 半截不可复用（来源不可信或校验失败）")

// partSampleWindow 内容级校验单次采样的字节数（前缀首/中/尾各采一段，常量内存）。
const partSampleWindow = 4 << 10

// partMetaMaxProbeRounds 内容校验最多尝试的候选数（避免候选很多时探测请求过多）。
const partMetaMaxProbeRounds = 8

// verifiedPartial 通过本地元数据完整性校验的半截前缀快照：size 为已校验字节数；
// file 为校验时打开的稳定 inode 句柄（后续回放/追加/对账都用同一句柄，杜绝路径被
// 并发替换的 TOCTOU）；hash 已写入该前缀，续传追加时继续滚动更新。
type verifiedPartial struct {
	// size 已校验的半截前缀字节数。
	size int64
	// hash 已吸收前 size 字节的 sha256 状态（供追加更新与失败落盘元数据）。
	hash hash.Hash
	// file 校验时打开的稳定句柄（O_RDWR；调用方负责 Close）。
	file *os.File
	// meta 当前校验元数据（含脱敏来源主机）。
	meta cache.PartMeta
}

// close 关闭校验句柄（幂等）。
func (v *verifiedPartial) close() {
	if v != nil && v.file != nil {
		_ = v.file.Close()
		v.file = nil
	}
}

// byteRange 前缀内的采样区间（含首尾）。
type byteRange struct {
	start int64
	end   int64
}

// prefixSampleRanges 返回前缀内容校验的确定性采样区间（常量内存、总字节 <= 12KB）：
// 小前缀（<=8KB）直接全量采样一次；否则首/中/尾各 4KB（互不重叠）。
func prefixSampleRanges(size int64) []byteRange {
	if size <= 0 {
		return nil
	}
	if size <= 2*partSampleWindow {
		return []byteRange{{start: 0, end: size - 1}}
	}
	ranges := []byteRange{{start: 0, end: partSampleWindow - 1}}
	if size > 3*partSampleWindow {
		mid := size / 2
		start := mid - partSampleWindow/2
		if start < partSampleWindow {
			start = partSampleWindow
		}
		end := start + partSampleWindow - 1
		if end < size-partSampleWindow {
			ranges = append(ranges, byteRange{start: start, end: end})
		}
	}
	ranges = append(ranges, byteRange{start: size - partSampleWindow, end: size - 1})
	return ranges
}

// prefixSample 一段待对账的前缀采样字节。
type prefixSample struct {
	// off 采样在完整 blob 中的绝对偏移。
	off int64
	// data 采样字节。
	data []byte
}

// readPrefixSamples 从已打开的稳定句柄按偏移读取前缀采样（常量内存）。
func readPrefixSamples(f *os.File, size int64) ([]prefixSample, error) {
	ranges := prefixSampleRanges(size)
	out := make([]prefixSample, 0, len(ranges))
	for _, rg := range ranges {
		n := rg.end - rg.start + 1
		if n <= 0 {
			continue
		}
		buf := make([]byte, n)
		if _, err := f.ReadAt(buf, rg.start); err != nil {
			return nil, err
		}
		out = append(out, prefixSample{off: rg.start, data: buf})
	}
	return out, nil
}

// partSourceHost 从候选 URL 提取脱敏来源主机（scheme://host[:port]），绝不返回路径/
// query/userinfo/token；解析失败返回空串。
func partSourceHost(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" || raw == "part-resume" {
		return ""
	}
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		return ""
	}
	scheme := u.Scheme
	if scheme == "" {
		scheme = "http"
	}
	return scheme + "://" + u.Host
}

// partMetaMatchesFile 校验现有半截的元数据与实际文件内容（版本/键目标 digest/长度/
// 前缀 sha256 全一致）：写侧「进度不回退」判断必须用这个，绝不能只看长度自洽。
// 调用方须已持有 disk.PartLock(key)。
func partMetaMatchesFile(disk *cache.Cache, key, targetDigest string, size int64) bool {
	if disk == nil || size <= 0 {
		return false
	}
	m, err := disk.ReadPartMeta(key)
	if err != nil {
		return false
	}
	if m.Version != cache.PartMetaVersion || m.Key != key || m.Size != size ||
		m.Digest != targetDigest || strings.TrimSpace(m.SHA256) == "" {
		return false
	}
	actual, herr := filePrefixSHA256(disk.PartPath(key), size)
	if herr != nil {
		return false
	}
	return strings.EqualFold(actual, strings.TrimSpace(m.SHA256))
}

// filePrefixSHA256 流式计算文件前 n 字节的 sha256（常量内存）。
func filePrefixSHA256(path string, n int64) (string, error) {
	if n <= 0 {
		return "", errors.New("前缀长度必须为正")
	}
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.CopyN(h, f, n); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// filePrefixSource 把磁盘上已有文件适配为 partialPrefixSource（预取半截保留做内容
// 对账时用；按需打开、不把整段前缀物化进内存）。
type filePrefixSource struct {
	// path 文件路径。
	path string
	// size 前缀字节数。
	size int64
}

// Len 实现 partialPrefixSource。
func (f filePrefixSource) Len() int64 { return f.size }

// SectionReader 实现 partialPrefixSource。
func (f filePrefixSource) SectionReader(off, n int64) (io.ReadCloser, error) {
	fh, err := os.Open(f.path)
	if err != nil {
		return nil, err
	}
	if n < 0 || off+n > f.size {
		n = f.size - off
	}
	if off < 0 || n < 0 {
		_ = fh.Close()
		return nil, fmt.Errorf("区间越界（off=%d, n=%d, size=%d）", off, n, f.size)
	}
	return &bucketSection{f: fh, r: io.NewSectionReader(fh, off, n)}, nil
}

// prefixesAgree 比较现有半截与待写入新前缀在重叠区间上的采样字节是否一致：不一致
// 说明二者至少有一个不是同 digest 原文前缀（例如旧半截是毒前缀），保存方绝不能因
// 「旧半截更长」就丢弃新前缀。调用方须已持有 disk.PartLock(key)。
func prefixesAgree(disk *cache.Cache, key string, existingSize int64, src partialPrefixSource, newSize int64) bool {
	overlap := existingSize
	if newSize < overlap {
		overlap = newSize
	}
	if overlap <= 0 {
		return true
	}
	f, err := os.Open(disk.PartPath(key))
	if err != nil {
		return false
	}
	defer f.Close()
	for _, rg := range prefixSampleRanges(overlap) {
		n := rg.end - rg.start + 1
		if n <= 0 {
			continue
		}
		cur := make([]byte, n)
		if _, rerr := f.ReadAt(cur, rg.start); rerr != nil {
			return false
		}
		rd, serr := src.SectionReader(rg.start, n)
		if serr != nil {
			return false
		}
		fresh := make([]byte, n)
		_, ierr := io.ReadFull(rd, fresh)
		_ = rd.Close()
		if ierr != nil {
			return false
		}
		if !bytes.Equal(cur, fresh) {
			return false
		}
	}
	return true
}

// verifyPartialPart 校验半截文件本地元数据完整性与内容摘要（调用方须已确保同一 key
// 无并发写者，如 flight 执行方内）：元数据缺失/版本/键/digest/长度/前缀 sha256 任一
// 不符即丢弃半截并返回 invalid=true；文件尾超出元数据长度的未入账字节截断到已校验
// 前缀。成功后返回持有 O_RDWR 稳定句柄的 verifiedPartial（后续回放/追加用同一 inode，
// 不再按路径重新打开，消除校验与使用之间的 TOCTOU）；内容级可信度校验由调用方再用
// 上游 Range 样本对账（见 probePrefixSamplesAgainstCandidate）。
func (s *Server) verifyPartialPart(disk *cache.Cache, key, target string, labels dockerLogInfo, eff config.Options) (vp *verifiedPartial, invalid bool) {
	mu := disk.PartLock(key)
	mu.Lock()
	path := disk.PartPath(key)
	st, err := os.Stat(path)
	if err != nil || st.Size() <= 0 {
		mu.Unlock()
		return nil, false // 不存在/空文件：按无半截处理（不告警）
	}
	fileSize := st.Size()
	var fh *os.File
	fail := func(reason string) (*verifiedPartial, bool) {
		if fh != nil {
			_ = fh.Close()
			fh = nil
		}
		disk.RemovePartLocked(key)
		mu.Unlock()
		s.log.Warn("blob 半截文件来源不可信，已丢弃（绝不复用未校验/被篡改半截，本次按无半截重新回源）",
			labels.attrs(dockerLogSourceResume, "rule", eff.Rule, "part_bytes", fileSize, "reason", reason)...)
		return nil, true
	}
	meta, merr := disk.ReadPartMeta(key)
	if merr != nil {
		return fail(fmt.Sprintf("缺少或无法读取校验元数据: %v", merr))
	}
	if meta.Version != cache.PartMetaVersion {
		return fail(fmt.Sprintf("校验元数据版本不符（got %d, want %d）", meta.Version, cache.PartMetaVersion))
	}
	if meta.Key != key {
		return fail("校验元数据缓存键与半截文件不一致")
	}
	if meta.Size <= 0 || meta.Size > fileSize {
		return fail(fmt.Sprintf("校验元数据长度 %d 与文件长度 %d 不一致", meta.Size, fileSize))
	}
	if meta.SHA256 == "" {
		return fail("校验元数据缺少前缀 sha256")
	}
	if digest, ok := parseDockerBlobTarget(target); ok && digest != "" {
		if meta.Digest == "" {
			return fail("校验元数据缺少目标 digest")
		}
		if meta.Digest != digest {
			return fail("校验元数据 digest 与目标 digest 不一致")
		}
	}
	var oerr error
	fh, oerr = os.OpenFile(path, os.O_RDWR, 0o644)
	if oerr != nil {
		return fail(fmt.Sprintf("打开半截文件失败: %v", oerr))
	}
	if fst, ferr := fh.Stat(); ferr != nil {
		return fail(fmt.Sprintf("读取半截文件大小失败: %v", ferr))
	} else if fst.Size() != fileSize {
		return fail(fmt.Sprintf("半截文件校验期间被改动（%d → %d 字节）", fileSize, fst.Size()))
	}
	h := sha256.New()
	n, cerr := io.CopyN(h, fh, meta.Size)
	if cerr != nil || n != meta.Size {
		return fail(fmt.Sprintf("读取半截前缀失败（实读 %d / 期望 %d）: %v", n, meta.Size, cerr))
	}
	actual := hex.EncodeToString(h.Sum(nil))
	if !strings.EqualFold(actual, strings.TrimSpace(meta.SHA256)) {
		return fail("半截前缀 sha256 与校验元数据不符（半截被篡改或损坏）")
	}
	if fileSize > meta.Size {
		// 崩溃/异常退出可能留下未写入元数据的尾部字节：只保留已校验前缀
		if terr := fh.Truncate(meta.Size); terr != nil {
			return fail(fmt.Sprintf("截断未入账尾部字节失败: %v", terr))
		}
		s.log.Info("blob 半截文件尾部存在未入账字节，已截断到已校验前缀",
			labels.attrs(dockerLogSourceResume, "rule", eff.Rule,
				"verified_bytes", meta.Size, "truncated_bytes", fileSize-meta.Size)...)
	}
	mu.Unlock()
	return &verifiedPartial{size: meta.Size, hash: h, file: fh, meta: meta}, false
}

// prefixProbeVerdict 候选上前缀采样对账的判定结果。
type prefixProbeVerdict int

const (
	// prefixProbeFailed 候选不可用于对账（网络失败/非 206/区间头不合规）：无内容结论。
	prefixProbeFailed prefixProbeVerdict = iota
	// prefixProbeMatch 候选返回的样本字节与本地前缀完全一致。
	prefixProbeMatch
	// prefixProbeMismatch 候选返回了合规 206 样本但字节与本地前缀不同（内容冲突）。
	prefixProbeMismatch
)

// probePrefixSamplesAgainstCandidate 向单个候选发起少量小 Range 探测，对账本地半截
// 前缀采样与上游返回字节（常量内存，流量 <= 12KB；绝不下整包）。只有每个采样都返回
// 合规 206 + 对应 Content-Range 且字节一致才判 match；任一采样字节不同判 mismatch；
// 其余（候选不支持 Range/超时/格式异常）判 failed。探测请求带内部标记头供测试假上游识别。
func (s *Server) probePrefixSamplesAgainstCandidate(ctx context.Context, r *http.Request, cand candidate, eff config.Options, samples []prefixSample, partSize int64) prefixProbeVerdict {
	for _, sm := range samples {
		if len(sm.data) == 0 {
			continue
		}
		want := int64(len(sm.data))
		rangeHeader := fmt.Sprintf("bytes=%d-%d", sm.off, sm.off+want-1)
		up, uerr := s.startUpstream(ctx, r, cand, eff, rangeHeader, nil, nil,
			map[string]string{PartProbeHeader: "1"})
		if uerr != nil {
			return prefixProbeFailed
		}
		ok := false
		mismatch := false
		func() {
			defer up.Close()
			if up.status != http.StatusPartialContent {
				return
			}
			st, en, total, pok := parseContentRange(up.header.Get("Content-Range"))
			// 容忍服务端把闭区间放宽返回（Content-Range 终点 >= 请求终点、起点严格一致，
			// RFC 允许服务端返回更大区间但起点必须匹配）：只需前 want 字节与本地采样一致。
			if !pok || total <= 0 || total < partSize || st != sm.off || en < sm.off+want-1 {
				return
			}
			if cl := strings.TrimSpace(up.header.Get("Content-Length")); cl != "" {
				clv, cerr := strconv.ParseInt(cl, 10, 64)
				if cerr != nil || clv < want || clv != en-st+1 {
					return
				}
			}
			got := make([]byte, 0, want)
			if len(up.first) > 0 {
				n := len(up.first)
				if int64(n) > want {
					n = int(want)
				}
				got = append(got, up.first[:n]...)
			}
			if int64(len(got)) < want {
				if up.body == nil {
					return
				}
				rest := make([]byte, want-int64(len(got)))
				if _, rerr := io.ReadFull(up.body, rest); rerr != nil {
					return
				}
				got = append(got, rest...)
			}
			ok = true
			if !bytes.Equal(got, sm.data) {
				mismatch = true
			}
		}()
		if mismatch {
			return prefixProbeMismatch
		}
		if !ok {
			return prefixProbeFailed
		}
	}
	return prefixProbeMatch
}

// updatePartialPartMeta 续传失败/滚动更新时把已校验前缀 + 追加增量写回校验元数据
// （进度不回退：下次仍可复用更长前缀）。文件已被替换/长度不符/句柄与路径不是同一
// inode 时跳过，绝不覆盖更新前缀；来源只落盘脱敏主机。
func (s *Server) updatePartialPartMeta(disk *cache.Cache, key, target, source string, size int64, hasher hash.Hash, fh *os.File) {
	if disk == nil || size <= 0 || hasher == nil {
		return
	}
	summary := hex.EncodeToString(hasher.Sum(nil))
	digest, _ := parseDockerBlobTarget(target)
	mu := disk.PartLock(key)
	mu.Lock()
	defer mu.Unlock()
	st, err := os.Stat(disk.PartPath(key))
	if err != nil || st.Size() != size {
		return
	}
	if fh != nil {
		fst, ferr := fh.Stat()
		if ferr != nil || !os.SameFile(st, fst) {
			return
		}
	}
	meta := cache.PartMeta{
		Version:    cache.PartMetaVersion,
		Key:        key,
		Digest:     digest,
		Size:       size,
		SHA256:     summary,
		SourceHost: partSourceHost(source),
		UpdatedAt:  time.Now().Unix(),
	}
	if werr := disk.WritePartMeta(key, meta); werr != nil {
		s.log.Warn("更新 blob 半截校验元数据失败（旧元数据仍可校验更短前缀，下次会安全回退）",
			"key", key, "bytes", size, "err", werr)
	}
}
