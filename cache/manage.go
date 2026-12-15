// manage.go —— 缓存管理能力：元信息扫描（不读响应体）、按 key 的写令牌与删除代际、
// 单 key 原子删除。供 HTTP 管理命令（proxy/admin_docker_cache.go）删除已缓存的
// Docker 镜像条目与半截文件，同时与在途下载/预取/续传协调（删除后旧写入放弃落盘）。
package cache

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"time"
)

// ErrWriteStale 写入使用的写令牌已因删除而失效（删除代际已推进）：本次写入必须放弃
// 落盘（不 rename 覆盖），由调用方按「未写入缓存」处理，不影响已经发给客户端的响应。
var ErrWriteStale = errors.New("缓存写入因删除失效（删除代际已变化）")

// keyState 单个 key 的写入协调状态：gen 为删除代际（删除时递增），active 为当前持有
// 写令牌的链路数（归零时从 writeStates 清理，防止表长期增长）。
type keyState struct {
	// gen 删除代际编号：写令牌记录领取时的代际，提交时不一致即视为被删除失效。
	gen uint64
	// active 当前参与该 key 写入的活跃写令牌数。
	active int
}

// WriteTicket 写令牌：调用方在下载/写入开始前通过 BeginWrite 领取，提交时交给
// SetWithTicket 做代际校验；链路结束（成功/失败/取消）必须调用 End 释放（幂等）。
// 删除先推进代际再删文件：旧令牌提交会被拒绝，不会把刚删的内容写回来。
type WriteTicket struct {
	// c 所属缓存实例。
	c *Cache
	// key 所属缓存键。
	key string
	// gen 领取时的删除代际。
	gen uint64
	// ended 是否已释放（End 幂等保护，受所属 Cache.stateMu 保护）。
	ended bool
}

// BeginWrite 为 key 领取写令牌：下载/写入开始前调用，记录当前删除代际并增加活跃写入数；
// 使用完毕必须调用返回令牌的 End（建议 defer）。与 DeleteKey 共用 Cache.stateMu 协调。
func (c *Cache) BeginWrite(key string) *WriteTicket {
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	if c.writeStates == nil {
		c.writeStates = make(map[string]*keyState)
	}
	st := c.writeStates[key]
	if st == nil {
		st = &keyState{}
		c.writeStates[key] = st
	}
	st.active++
	return &WriteTicket{c: c, key: key, gen: st.gen}
}

// End 释放写令牌（幂等）：活跃写入数减一，归零后清理该 key 的状态表项。
// 调用后该令牌不再有效（Valid 返回 false）。
func (t *WriteTicket) End() {
	if t == nil || t.c == nil {
		return
	}
	c := t.c
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	if t.ended {
		return
	}
	t.ended = true
	st := c.writeStates[t.key]
	if st == nil {
		return
	}
	if st.active > 0 {
		st.active--
	}
	if st.active == 0 {
		// 没有活跃写令牌后不再需要保存代际（后续 BeginWrite 会新建状态）；
		// 清理表项保证 writeStates 大小只与在途写入数相关，不随历史 key 增长。
		delete(c.writeStates, t.key)
	}
}

// Valid 判断写令牌当前是否仍然有效（未被释放且删除代际未变化）。
// 注意：nil 令牌返回 false（不持有任何协调）；需要旧调用方兼容的场景请用 PartWriteAllowed。
func (t *WriteTicket) Valid() bool {
	if t == nil || t.c == nil {
		return false
	}
	c := t.c
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	return t.validLocked()
}

// validLocked 在已持有 stateMu 时判断写令牌是否有效。
func (t *WriteTicket) validLocked() bool {
	if t == nil || t.ended || t.c == nil {
		return false
	}
	st := t.c.writeStates[t.key]
	return st != nil && st.gen == t.gen
}

// PartWriteAllowed 判断半截文件写侧是否可以继续保存（删除代际检查）：
// ticket 为 nil 时保持旧行为（兼容未接入写令牌的调用方/测试）返回 true；
// 非 nil 时必须属于本 Cache 且代际未变才允许写入。
// 注意：本函数不接收 key，无法校验 ticket 是否属于当前半截的 key——调用方必须保证
// 传入的 ticket 与当前 key 同 key（BeginWrite 时使用的 key），跨 key 令牌不得混用。
func (c *Cache) PartWriteAllowed(ticket *WriteTicket) bool {
	if ticket == nil {
		return true
	}
	if c == nil || ticket.c != c {
		return false
	}
	return ticket.Valid()
}

// EntryInfo 扫描到的正式缓存条目元信息（不读取响应体）。
type EntryInfo struct {
	// Key 缓存键（文件名，64 位十六进制或目录内实际条目名）。
	Key string
	// Path 缓存文件完整路径。
	Path string
	// Size 响应体字节数（文件大小减去文件头与元信息长度）。
	Size int64
	// TargetKind 目标类型（path/url；旧条目为空串）。
	TargetKind string
	// Host 路径目标的入站 Host（小写归一化；旧条目为空串）。
	Host string
	// Target 目标标识（旧条目为空串）。
	Target string
	// StoredAt 写入时刻。
	StoredAt time.Time
	// TTL 缓存有效期（<=0 表示永不过期）。
	TTL time.Duration
}

// ScanEntries 遍历缓存目录中的正式条目文件，仅读取文件头与元信息（不读响应体，内存
// 占用与条目体积无关）。跳过子目录与 .tmp- / .part- / .partmeta- 前缀文件；单文件读取
// 失败/损坏只记 Warn 并跳过，不中断整体扫描；目录读取失败返回错误。
// fn 返回 false 提前终止扫描（返回 nil）。
func (c *Cache) ScanEntries(fn func(EntryInfo) bool) error {
	des, err := os.ReadDir(c.dir)
	if err != nil {
		return fmt.Errorf("扫描缓存目录 %s 失败: %w", c.dir, err)
	}
	for _, de := range des {
		if de.IsDir() {
			continue
		}
		name := de.Name()
		if name == "" ||
			len(name) >= len(tmpPrefix) && name[:len(tmpPrefix)] == tmpPrefix ||
			len(name) >= len(partPrefix) && name[:len(partPrefix)] == partPrefix ||
			len(name) >= len(partMetaPrefix) && name[:len(partMetaPrefix)] == partMetaPrefix {
			continue
		}
		full := filepath.Join(c.dir, name)
		f, oerr := os.Open(full)
		if oerr != nil {
			slog.Warn("扫描缓存条目失败（打开文件失败，已跳过）", "file", full, "err", oerr)
			continue
		}
		m, bodyOff, merr := readEntryMeta(f)
		if merr != nil {
			_ = f.Close()
			slog.Warn("扫描缓存条目元信息失败（已跳过）", "file", full, "err", merr)
			continue
		}
		st, serr := f.Stat()
		_ = f.Close()
		if serr != nil {
			slog.Warn("扫描缓存条目大小失败（已跳过）", "file", full, "err", serr)
			continue
		}
		if st.Size() < bodyOff {
			slog.Warn("扫描缓存条目长度异常（已跳过）", "file", full, "bytes", st.Size()-bodyOff)
			continue
		}
		info := EntryInfo{
			Key:        name,
			Path:       full,
			Size:       st.Size() - bodyOff,
			TargetKind: m.TargetKind,
			Host:       m.Host,
			Target:     m.Target,
			StoredAt:   time.Unix(m.StoredAt, 0),
			TTL:        time.Duration(m.TTLSeconds) * time.Second,
		}
		if !fn(info) {
			return nil
		}
	}
	return nil
}

// PartInfo 扫描到的半截文件与半截元数据信息（按 key 合并，只 stat 与读元数据，不读正文）。
type PartInfo struct {
	// Key 缓存键。
	Key string
	// HasPart 是否存在 .part-<key> 半截正文文件。
	HasPart bool
	// HasMeta 是否存在 .partmeta-<key> 半截校验元数据文件。
	HasMeta bool
	// PartSize 半截正文文件当前大小（字节；HasPart=false 时为 0）。
	PartSize int64
	// Meta 半截校验元数据（HasMeta=true 且读取成功时有效）。
	Meta PartMeta
	// MetaErr 元数据缺失或读取/解析失败的错误（无 meta 时非 nil，表示无法归属）。
	MetaErr error
}

// ScanParts 遍历缓存目录中的 .part-<key> 与 .partmeta-<key>（两者按 key 合并去重），
// 大小用 os.Stat 获取，元数据用 ReadPartMeta（上限 64KB），绝不读取半截正文内容。
// 返回顺序按 key 字典序稳定排序；fn 返回 false 提前终止扫描（返回 nil）。
func (c *Cache) ScanParts(fn func(PartInfo) bool) error {
	des, err := os.ReadDir(c.dir)
	if err != nil {
		return fmt.Errorf("扫描缓存目录 %s 失败: %w", c.dir, err)
	}
	seen := make(map[string]struct{})
	for _, de := range des {
		if de.IsDir() {
			continue
		}
		name := de.Name()
		switch {
		case len(name) > len(partMetaPrefix) && name[:len(partMetaPrefix)] == partMetaPrefix:
			seen[name[len(partMetaPrefix):]] = struct{}{}
		case len(name) > len(partPrefix) && name[:len(partPrefix)] == partPrefix:
			seen[name[len(partPrefix):]] = struct{}{}
		}
	}
	keys := make([]string, 0, len(seen))
	for key := range seen {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		info := PartInfo{Key: key}
		if st, serr := os.Stat(c.PartPath(key)); serr == nil {
			info.HasPart = true
			info.PartSize = st.Size()
		}
		if _, merr := os.Stat(c.PartMetaPath(key)); merr == nil {
			info.HasMeta = true
			m, rerr := c.ReadPartMeta(key)
			info.Meta = m
			info.MetaErr = rerr
		} else if errors.Is(merr, fs.ErrNotExist) {
			info.MetaErr = merr
		} else {
			info.MetaErr = merr
		}
		if !info.HasPart && !info.HasMeta {
			continue // 扫描期间已被并发删除：跳过
		}
		if !fn(info) {
			return nil
		}
	}
	return nil
}

// DeleteOutcome 单 key 删除结果：EntryDeleted/PartDeleted/PartMetaDeleted 表示对应文件
// 实际被删除（原本不存在不算失败）；Bytes 为删除释放的字节数（正式条目响应体 + 半截
// 正文，不含元信息与半截校验元数据）；Err 汇集删除过程中的失败（不存在不算失败）。
type DeleteOutcome struct {
	// EntryDeleted 正式缓存条目文件是否实际被删除。
	EntryDeleted bool
	// PartDeleted 半截正文文件是否实际被删除。
	PartDeleted bool
	// PartMetaDeleted 半截校验元数据文件是否实际被删除。
	PartMetaDeleted bool
	// Bytes 实际删除释放的字节数（正式条目响应体 + 半截正文）。
	Bytes int64
	// Err 删除过程中的失败（多个错误合并；无失败为 nil）。
	Err error
}

// setEntryWithTicket 原子写入缓存条目（Set 与 SetWithTicket 的共用实现）：
// 写临时文件与拷贝正文在锁外完成（大 body 不阻塞删除/其他提交），仅「代际校验 + rename」
// 在 Cache.stateMu 内完成，从而与 DeleteKey 的「推进代际 + 删除正式条目」互斥：
// 要么提交先发生随后被删除清掉，要么删除先发生、旧令牌校验失败放弃落盘。
// ticket==nil 时退回无协调的 Set 语义（兼容旧调用方/测试）。
func (c *Cache) setEntryWithTicket(key string, e *Entry, ticket *WriteTicket) error {
	if e == nil {
		return nil
	}
	if ticket != nil && !ticket.Valid() {
		return ErrWriteStale
	}
	w, err := c.NewWriter(key, e)
	if err != nil {
		return err
	}
	if e.BodyStream != nil {
		src, serr := e.Section(0, -1)
		if serr != nil {
			w.Abort()
			return fmt.Errorf("读取缓存体失败: %w", serr)
		}
		_, cerr := io.CopyBuffer(w, src, make([]byte, bodyChunkSize))
		_ = src.Close()
		if cerr != nil {
			w.Abort()
			return fmt.Errorf("写入缓存体失败: %w", cerr)
		}
	} else if len(e.Body) > 0 {
		if _, werr := w.Write(e.Body); werr != nil {
			w.Abort()
			return fmt.Errorf("写入缓存体失败: %w", werr)
		}
	}
	// 正文写完先关闭临时文件（关闭耗时不计入 stateMu 临界区），再进入提交互斥区
	if cerr := w.f.Close(); cerr != nil {
		w.done = true
		_ = os.Remove(w.tmp)
		w.tmp = ""
		return fmt.Errorf("关闭缓存临时文件失败: %w", cerr)
	}
	w.done = true
	tmpName := w.tmp
	rename := func() error {
		if rerr := os.Rename(tmpName, c.path(key)); rerr != nil {
			_ = os.Remove(tmpName)
			return fmt.Errorf("缓存文件落盘失败: %w", rerr)
		}
		return nil
	}
	if ticket != nil {
		c.stateMu.Lock()
		if !ticket.validLocked() {
			c.stateMu.Unlock()
			_ = os.Remove(tmpName)
			return ErrWriteStale
		}
		rerr := rename()
		c.stateMu.Unlock()
		if rerr != nil {
			return rerr
		}
	} else if rerr := rename(); rerr != nil {
		return rerr
	}
	w.tmp = ""
	if e.BodyStream != nil {
		old := e.BodyStream
		e.BodyStream = &BodyStream{
			Path:   c.path(key),
			Offset: w.bodyOffset,
			Size:   w.size,
			// 正式缓存文件里的字节就是刚校验/刚写入的正文：保留写侧滚动摘要
			Sum: old.Sum,
		}
		e.Body = nil
		if old.Temp && old.Path != "" && old.Path != e.BodyStream.Path {
			// 临时落盘来源已完成使命（正文已复制进正式文件）：删除，避免大临时文件滞留
			_ = os.Remove(old.Path)
		}
	}
	return nil
}

// SetWithTicket 带写令牌的原子写入（语义同 Set）：ticket==nil 时退回 Set；ticket 非 nil
// 时必须与当前写入同 key 且属于本 Cache（ticket.key != key 或 ticket.c != c 返回
// ErrWriteStale，防止错配令牌绕过目标 key 的删除代际保护）；随后先校验代际再写临时
// 文件，提交时再次在 stateMu 内校验并在锁内 rename；代际已变化（下载期间该 key 被删除）
// 则删除临时文件并返回 ErrWriteStale，不覆盖删除结果。
func (c *Cache) SetWithTicket(key string, ticket *WriteTicket, e *Entry) error {
	if ticket == nil {
		return c.Set(key, e)
	}
	if ticket.c != c || ticket.key != key {
		return ErrWriteStale
	}
	return c.setEntryWithTicket(key, e, ticket)
}

// DeleteKey 原子删除单个缓存键对应的全部缓存产物，顺序严格按「并发安全约定」执行：
//  1. 在 stateMu 外统计正式条目正文大小（允许轻微竞态，仅影响返回字节数）；
//  2. 持 stateMu：若该 key 有在途写状态则删除代际 gen++，并删除正式条目文件（rename 级
//     操作，很快）；随后立即释放 stateMu（临界区只保留 gen++ 与 os.Remove，不阻塞同缓存
//     实例其他 key 的写令牌/删除；也不与 PartLock 嵌套，避免死锁）；
//  3. 先无锁 os.Stat 探测 .part-<key> / .partmeta-<key> 是否存在，两者都不存在则跳过
//     PartLock（避免给无半截的 key 在 partLocks 表永久留下 Mutex）；存在才持
//     PartLock(key)，锁内复查后删除（与半截写侧共用同一把锁，避免 TOCTOU 与并发删写）；
//  4. 返回实际删除结果；不存在的文件视为成功（幂等），其他 IO 错误汇入 Err。
//
// 删除不主动关闭已打开的文件句柄：Linux 下正在读取旧条目的请求可继续读完，新请求按未命中。
func (c *Cache) DeleteKey(key string) DeleteOutcome {
	var out DeleteOutcome
	var errs []error

	// //////////////////  状态锁外统计正式条目字节数  start  ////////////////////////////////////////////////
	entryPath := c.path(key)
	var entryBody int64
	if st, serr := os.Stat(entryPath); serr == nil {
		// 计算正文大小用于返回字节统计（只读文件头与元信息，不读响应体；stat 与删除之间
		// 允许轻微竞态，字节统计仅作释放空间观测，不影响删除正确性）
		if f, oerr := os.Open(entryPath); oerr == nil {
			if _, bodyOff, merr := readEntryMeta(f); merr == nil && st.Size() >= bodyOff {
				entryBody = st.Size() - bodyOff
			}
			_ = f.Close()
		}
	}
	// //////////////////  状态锁外统计正式条目字节数  end  //////////////////////////////////////////////////

	// //////////////////  临界区：推进删除代际并删除正式条目  start  //////////////////////////////////////////
	c.stateMu.Lock()
	if st, ok := c.writeStates[key]; ok {
		st.gen++
	}
	rerr := os.Remove(entryPath)
	c.stateMu.Unlock()
	if rerr == nil {
		out.EntryDeleted = true
		out.Bytes += entryBody
	} else if !errors.Is(rerr, fs.ErrNotExist) {
		errs = append(errs, fmt.Errorf("删除缓存条目 %s 失败: %w", entryPath, rerr))
	}
	// //////////////////  临界区：推进删除代际并删除正式条目  end  ////////////////////////////////////////////

	// //////////////////  持半截锁删除半截与半截元数据  start  ////////////////////////////////////////////////
	partPath := c.PartPath(key)
	metaPath := c.PartMetaPath(key)
	// 先无锁探测：两者都不存在（确定 ErrNotExist）时不取 PartLock，避免无半截 key 在
	// partLocks 表里永久留下 Mutex（锁表无界增长）；其他 stat 异常按「可能存在」处理，
	// 交由锁内删除路径暴露真实错误。
	partExists := pathPresent(partPath)
	metaExists := pathPresent(metaPath)
	if partExists || metaExists {
		mu := c.PartLock(key)
		mu.Lock()
		// 锁内复查后删除（与半截写侧共用同一把锁，锁内结果才是权威）
		var partSize int64
		if st, serr := os.Stat(partPath); serr == nil {
			partSize = st.Size()
		}
		if rerr := os.Remove(partPath); rerr == nil {
			out.PartDeleted = true
			out.Bytes += partSize
		} else if !errors.Is(rerr, fs.ErrNotExist) {
			errs = append(errs, fmt.Errorf("删除半截文件 %s 失败: %w", partPath, rerr))
		}
		if rerr := os.Remove(metaPath); rerr == nil {
			out.PartMetaDeleted = true
		} else if !errors.Is(rerr, fs.ErrNotExist) {
			errs = append(errs, fmt.Errorf("删除半截元数据 %s 失败: %w", metaPath, rerr))
		}
		mu.Unlock()
	}
	// //////////////////  持半截锁删除半截与半截元数据  end  //////////////////////////////////////////////////

	out.Err = errors.Join(errs...)
	return out
}

// pathPresent 判断路径是否存在或无法确认（stat 成功或返回非 ErrNotExist 错误都视为
// 「可能存在」，用于避免为确定不存在的半截文件创建锁表条目，同时不吞掉权限等异常）。
func pathPresent(path string) bool {
	_, err := os.Stat(path)
	return err == nil || !errors.Is(err, fs.ErrNotExist)
}
