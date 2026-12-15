// partial_provenance.go —— blob 半截文件的来源可信度与高风险毒前缀抽样检测：
// 半截元数据的自哈希只能证明「文件内容与元数据一致」，不能证明前缀属于目标 digest；
// 复用前必须额外向可用上游按少量样本 Range 对账前缀字节（这是**高风险毒前缀抽样检测**，
// 不是内容级证明：采样窗口外的损坏/投毒无法被保证发现，写缓存前仍由 sha256 强校验兜底），
// 并修掉 TOCTOU / meta 发布非原子 / 清理不持锁等问题；绝不能把未经抽样检测的前缀回放给客户端。

package proxy

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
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

// errResumePartialUnusable 半截文件来源不可信/抽样检测失败/截断后仍不满足区间：
// 已丢弃半截，调用方按无半截处理（完整 GET 在执行方内降级全量回源；区间请求走旧版 206 透传）。
var errResumePartialUnusable = errors.New("本地 blob 半截不可复用（来源不可信或抽样检测失败）")

// 半截前缀抽样检测参数（高风险毒前缀抽样检测，非内容级证明；总流量与请求数均有界）：
//   - partSampleWindow 单个采样窗口字节数（4KB）；
//   - partProbeMaxSamples 单候选最多采样点数/探测请求数（首/尾 + 至多 2 个随机内点，共 <=4 个、
//     <=16KB；小前缀 <=8KB 单请求全量采样）；
//   - partProbePhaseTimeout 单候选全部探测请求的合计时限（受候选 probe-timeout 进一步收紧），
//     避免探测阶段把续传扫描总预算耗尽（预算公式 resumeScanBudgetFor 已计入该额度）。
const (
	partSampleWindow      = 4 << 10
	partProbeMaxSamples   = 4
	partProbePhaseTimeout = 5 * time.Second
)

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

// prefixSampleRanges 返回前缀高风险毒前缀抽样检测的采样区间（常量内存；最多
// partProbeMaxSamples 个区间、每区间 <=partSampleWindow 字节、总字节 <=16KB）：
// 小前缀（<=8KB）直接全量单点采样一次；否则首/尾各 4KB + 内点（按前缀长度最多 2 个，
// 内点在各自均分槽位内随机偏移，覆盖更均匀且请求数/总字节有上界）。
// 说明：这是抽样检测而非内容级证明，窗口外的损坏不会被保证发现。
func prefixSampleRanges(size int64) []byteRange {
	if size <= 0 {
		return nil
	}
	if size <= 2*partSampleWindow {
		return []byteRange{{start: 0, end: size - 1}}
	}
	ranges := []byteRange{{start: 0, end: partSampleWindow - 1}}
	ranges = append(ranges, interiorSampleRanges(size)...)
	ranges = append(ranges, byteRange{start: size - partSampleWindow, end: size - 1})
	return ranges
}

// interiorSampleRanges 返回首/尾窗口之间的内点采样区间（最多 partProbeMaxSamples-2 个）：
// 内点空间均分为 slots 个槽位，每槽在可移动范围内随机偏移，保证区间不越过首/尾窗口且互不重叠。
func interiorSampleRanges(size int64) []byteRange {
	inner := size - 2*partSampleWindow
	if inner < partSampleWindow {
		return nil
	}
	slots := int(inner / partSampleWindow)
	if slots > partProbeMaxSamples-2 {
		slots = partProbeMaxSamples - 2
	}
	if slots <= 0 {
		return nil
	}
	slotWidth := inner / int64(slots)
	maxStart := size - 2*partSampleWindow
	out := make([]byteRange, 0, slots)
	for i := 0; i < slots; i++ {
		start := partSampleWindow + int64(i)*slotWidth
		if maxJitter := slotWidth - partSampleWindow; maxJitter > 0 {
			var rb [8]byte
			if _, rerr := rand.Read(rb[:]); rerr == nil {
				start += int64(binary.LittleEndian.Uint64(rb[:]) % uint64(maxJitter+1))
			} else {
				start += maxJitter / 2
			}
		}
		if start > maxStart {
			start = maxStart
		}
		out = append(out, byteRange{start: start, end: start + partSampleWindow - 1})
	}
	return out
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
// 无并发写者，如 flight 执行方内）：元数据缺失/旧版本（v1 等）/键/digest/长度/前缀 sha256
// 任一不符即丢弃半截并返回 invalid=true；文件尾超出元数据长度的未入账字节截断到已校验
// 前缀。成功后返回持有 O_RDWR 稳定句柄的 verifiedPartial（后续回放/追加/对账用同一 inode，
// 不再按路径重新打开，消除校验与使用之间的 TOCTOU）；高风险毒前缀抽样检测由调用方再用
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
	// prefixProbeFailed 候选不可用于对账（网络失败/206 响应头或区间不合规/读取失败）：无内容结论。
	prefixProbeFailed prefixProbeVerdict = iota
	// prefixProbeMatch 候选返回的样本字节与本地前缀完全一致。
	prefixProbeMatch
	// prefixProbeMismatch 候选返回了合规 206 样本但字节与本地前缀不同（内容冲突）。
	prefixProbeMismatch
	// prefixProbeRangeRejected 候选对探测 Range 明确回 200 全量 / 416（明确不支持按断点
	// Range 续传）：扫描方应按 invalid 语义处理（不可用于续传，也不再保留半截反复探测）。
	// 其余非 206（401/403/404/429/5xx 等）不代表明确拒绝 Range，归 prefixProbeFailed。
	prefixProbeRangeRejected
)

// probePrefixSamplesAgainstCandidate 向单个候选发起少量小 Range 探测（最多
// partProbeMaxSamples 个串行请求、每请求 <=partSampleWindow 字节、总流量 <=16KB；
// 复用候选约定客户端连接与 token 缓存，绝不下整包），对账本地半截前缀采样与上游返回
// 字节：这是**高风险毒前缀抽样检测**（采样窗口外无法保证发现，写缓存前 sha256 仍是最终
// 把关）。只有每个采样都返回合规 206 + 对应 Content-Range 且字节一致才判 match；任一
// 样本字节不同判 mismatch；候选对样本 Range 明确回 200/416（不支持断点续传）判
// rangeRejected；其余非 206（401/403/404/429/5xx 等临时/鉴权/服务端错误，不表示明确
// 拒绝 Range）与网络失败/206 头不合规/读取失败一律判 failed（无内容结论，不置 invalid、
// 不删半截）。每候选探测阶段受 partProbePhaseTimeout（及候选 probe-timeout 更小值）
// 约束；返回实际发出的探测请求数（观测/断言用）。
func (s *Server) probePrefixSamplesAgainstCandidate(ctx context.Context, r *http.Request, cand candidate, eff config.Options, samples []prefixSample, partSize int64) (prefixProbeVerdict, int) {
	phaseLimit := partProbePhaseTimeout
	if cand.probeTimeout > 0 && cand.probeTimeout < phaseLimit {
		phaseLimit = cand.probeTimeout
	}
	probeCtx, cancel := context.WithTimeout(ctx, phaseLimit)
	defer cancel()
	var testHeaders map[string]string
	if hook := s.partProbeHeadersHook(); hook != nil {
		testHeaders = hook()
	}
	requests := 0
	for _, sm := range samples {
		if len(sm.data) == 0 {
			continue
		}
		want := int64(len(sm.data))
		rangeHeader := fmt.Sprintf("bytes=%d-%d", sm.off, sm.off+want-1)
		requests++
		up, uerr := s.startUpstream(probeCtx, r, cand, eff, rangeHeader, nil, nil, testHeaders)
		if uerr != nil {
			return prefixProbeFailed, requests
		}
		if up.status != http.StatusPartialContent {
			up.Close()
			// 仅 200 全量 / 416 表示上游明确不支持按断点 Range 续传（invalid 语义）；
			// 403/404/429/401/5xx 等临时/鉴权/服务端错误不构成「明确拒绝 Range」的内容
			// 结论，归探测失败（不置 invalid、不删其它候选可复用的大半截）。
			if up.status == http.StatusOK || up.status == http.StatusRequestedRangeNotSatisfiable {
				return prefixProbeRangeRejected, requests
			}
			return prefixProbeFailed, requests
		}
		ok := false
		mismatch := false
		func() {
			defer up.Close()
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
			return prefixProbeMismatch, requests
		}
		if !ok {
			return prefixProbeFailed, requests
		}
	}
	return prefixProbeMatch, requests
}

// partMetaWriteExtra 半截元数据更新时的可选附加信息（来源请求的入站 Host 与写令牌）：
// 用于补齐目标归属字段与删除代际检查；不传时保持旧调用语义（无令牌协调/从旧元数据继承 Host）。
type partMetaWriteExtra struct {
	// host 入站 Host（小写归一化前原值，内部统一归一化）。
	host string
	// ticket 本次下载的写令牌（删除后过期则跳过元数据更新）。
	ticket *cache.WriteTicket
}

// updatePartialPartMeta 续传失败/滚动更新时把已校验前缀 + 追加增量写回校验元数据
// （进度不回退：下次仍可复用更长前缀）。文件已被替换/长度不符/句柄与路径不是同一
// inode 时跳过，绝不覆盖更新前缀；来源只落盘脱敏主机。写入前在 PartLock 内做删除
// 代际检查（写令牌失效即跳过，不把已删半截的元数据写回来）。
func (s *Server) updatePartialPartMeta(disk *cache.Cache, key, target, source string, size int64, hasher hash.Hash, fh *os.File, extras ...partMetaWriteExtra) {
	if disk == nil || size <= 0 || hasher == nil {
		return
	}
	var extra partMetaWriteExtra
	if len(extras) > 0 {
		extra = extras[0]
	}
	summary := hex.EncodeToString(hasher.Sum(nil))
	digest, _ := parseDockerBlobTarget(target)
	mu := disk.PartLock(key)
	mu.Lock()
	defer mu.Unlock()
	if !disk.PartWriteAllowed(extra.ticket) {
		s.log.Debug("blob 半截元数据更新因缓存删除失效，已跳过",
			"key", key, "bytes", size, "reason", "deleted_generation_stale")
		return
	}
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
	// 目标归属字段：路径目标记录入站 Host 与去查询串路径；完整 URL 目标记录脱敏地址。
	// 目标类型判定与 ExtractTarget 的 fullURL 语义一致（含查询串含 :// 的路径目标仍
	// 归为 path，不误标 url）。
	targetKind, _, targetID := targetMetadata(nil, target)
	var targetHost string
	if targetKind == cache.TargetKindPath {
		targetHost = strings.ToLower(strings.TrimSpace(extra.host))
		if targetHost == "" {
			// 旧调用方未传 Host 时沿用旧元数据里的 Host（避免覆盖丢失归属）
			if oldMeta, rerr := disk.ReadPartMeta(key); rerr == nil {
				targetHost = oldMeta.Host
			}
		}
		if targetHost == "" {
			// 无 Host 的路径目标无法归属：保持目标字段全空（按 legacy 处理），
			// 不生成「带 path 类型但无 Host」的半截元数据
			targetKind, targetID = "", ""
		}
	}
	meta := cache.PartMeta{
		Version:    cache.PartMetaVersion,
		Key:        key,
		Digest:     digest,
		Size:       size,
		SHA256:     summary,
		SourceHost: partSourceHost(source),
		TargetKind: targetKind,
		Host:       targetHost,
		Target:     targetID,
		UpdatedAt:  time.Now().Unix(),
	}
	if werr := disk.WritePartMeta(key, meta); werr != nil {
		s.log.Warn("更新 blob 半截校验元数据失败（旧元数据仍可校验更短前缀，下次会安全回退）",
			"key", key, "bytes", size, "err", werr)
	}
}
