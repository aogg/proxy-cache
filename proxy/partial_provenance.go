// partial_provenance.go —— blob 半截文件的来源可信度与完整性校验：
// 旧版本/错误来源/被篡改的半截前缀绝不能回放给客户端或拼进续传流（现场：旧容器留下的
// 持久化毒半截被续传复用后首字节就错，客户端 digest 校验失败只能重试）。
// 约定：每个 .part-<key> 必须配一份 .partmeta-<key> 校验元数据（版本/缓存键/digest/
// 覆盖字节数/前缀 sha256）；复用前流式校验前缀 sha256，缺失/不匹配一律丢弃按无半截处理。
// 校验只读磁盘前缀、常量内存；不做整包内存加载，也不额外回源。

package proxy

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"
	"strings"
	"time"

	"proxy-cache/cache"
	"proxy-cache/config"
)

// errResumePartialUnusable 半截文件来源不可信/校验失败/截断后仍不满足区间：
// 已丢弃半截，调用方按无半截处理（完整 GET 在执行方内降级全量回源；区间请求走旧版 206 透传）。
var errResumePartialUnusable = errors.New("本地 blob 半截不可复用（来源不可信或校验失败）")

// verifiedPartial 通过校验的半截前缀快照：size 为已校验字节数；hash 已写入该前缀，
// 续传追加时继续滚动更新，失败收尾据此刷新元数据（进度不回退）。
type verifiedPartial struct {
	// size 已校验的半截前缀字节数。
	size int64
	// hash 已吸收前 size 字节的 sha256 状态（供追加更新与失败落盘元数据）。
	hash hash.Hash
}

// partMetaMatchesSize 轻量判断现有半截是否带可信元数据且长度自洽（写侧进度不回退判断用）。
func partMetaMatchesSize(disk *cache.Cache, key string, size int64) bool {
	if disk == nil || size <= 0 {
		return false
	}
	m, err := disk.ReadPartMeta(key)
	return err == nil && m.Version == cache.PartMetaVersion && m.Key == key &&
		m.Size == size && strings.TrimSpace(m.SHA256) != ""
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

// verifyPartialPart 校验半截文件来源与完整性（调用方须已确保同一 key 无并发写者，
// 如 flight 执行方内）：元数据缺失/版本/键/digest/长度/前缀 sha256 任一不符即丢弃
// 半截并返回 invalid=true；文件尾超出元数据长度的未入账字节截断到已校验前缀。
func (s *Server) verifyPartialPart(disk *cache.Cache, key, target string, labels dockerLogInfo, eff config.Options) (vp *verifiedPartial, invalid bool) {
	mu := s.partWriter(key)
	mu.Lock()
	defer mu.Unlock()
	path := disk.PartPath(key)
	st, err := os.Stat(path)
	if err != nil || st.Size() <= 0 {
		return nil, false // 不存在/空文件：按无半截处理（不告警）
	}
	fileSize := st.Size()
	fail := func(reason string) (*verifiedPartial, bool) {
		disk.RemovePart(key)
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
	f, oerr := os.Open(path)
	if oerr != nil {
		return fail(fmt.Sprintf("打开半截文件失败: %v", oerr))
	}
	h := sha256.New()
	n, cerr := io.CopyN(h, f, meta.Size)
	_ = f.Close()
	if cerr != nil || n != meta.Size {
		return fail(fmt.Sprintf("读取半截前缀失败（实读 %d / 期望 %d）: %v", n, meta.Size, cerr))
	}
	actual := hex.EncodeToString(h.Sum(nil))
	if !strings.EqualFold(actual, strings.TrimSpace(meta.SHA256)) {
		return fail("半截前缀 sha256 与校验元数据不符（半截被篡改或损坏）")
	}
	if fileSize > meta.Size {
		// 崩溃/异常退出可能留下未写入元数据的尾部字节：只保留已校验前缀
		if terr := os.Truncate(path, meta.Size); terr != nil {
			return fail(fmt.Sprintf("截断未入账尾部字节失败: %v", terr))
		}
		s.log.Info("blob 半截文件尾部存在未入账字节，已截断到已校验前缀",
			labels.attrs(dockerLogSourceResume, "rule", eff.Rule,
				"verified_bytes", meta.Size, "truncated_bytes", fileSize-meta.Size)...)
	}
	return &verifiedPartial{size: meta.Size, hash: h}, false
}

// updatePartialPartMeta 续传失败收尾时把已校验前缀 + 追加增量写回校验元数据
// （进度不回退：下次仍可复用更长前缀）。文件已被替换/长度不符时跳过，绝不覆盖更新前缀。
func (s *Server) updatePartialPartMeta(disk *cache.Cache, key, target, source string, size int64, hasher hash.Hash) {
	if disk == nil || size <= 0 || hasher == nil {
		return
	}
	summary := hex.EncodeToString(hasher.Sum(nil))
	digest, _ := parseDockerBlobTarget(target)
	mu := s.partWriter(key)
	mu.Lock()
	defer mu.Unlock()
	st, err := os.Stat(disk.PartPath(key))
	if err != nil || st.Size() != size {
		return
	}
	meta := cache.PartMeta{
		Version:   cache.PartMetaVersion,
		Key:       key,
		Digest:    digest,
		Size:      size,
		SHA256:    summary,
		Source:    source,
		UpdatedAt: time.Now().Unix(),
	}
	if werr := disk.WritePartMeta(key, meta); werr != nil {
		s.log.Warn("更新 blob 半截校验元数据失败（旧元数据仍可校验更短前缀，下次会安全回退）",
			"key", key, "bytes", size, "err", werr)
	}
}
