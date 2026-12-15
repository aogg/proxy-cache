package proxy

// partial_delete_race_review_test.go —— 复审修复 P1 生产写侧回归：
//   - 写侧（savePartialPartFrom）通过 PartWriteAllowed 并持有分 key 半截写锁、正在把
//     大前缀复制到临时文件（此时 .part/.partmeta 尚不存在）时并发 DeleteKey：删除必须
//     阻塞等待写侧完成，并在写侧落盘 part+meta 后将其清掉；删除返回后绝不残留
//     .part/.partmeta，半截锁表引用计数回收。
//   - 真实写入路径从 LockPart 到 rename 全流程（不依赖测试直接调用 PartLock）。

import (
	"bytes"
	"errors"
	"io"
	"io/fs"
	"os"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"proxy-cache/cache"
)

// blockingPrefixSource 在 SectionReader 被调用（写侧已持锁并通过 PartWriteAllowed、开始
// 复制前缀）时发信号并阻塞，直到测试放行；用于确定性命中「写侧复制大前缀」窗口。
type blockingPrefixSource struct {
	data    []byte
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (b *blockingPrefixSource) Len() int64 { return int64(len(b.data)) }

func (b *blockingPrefixSource) SectionReader(off, n int64) (io.ReadCloser, error) {
	b.once.Do(func() { close(b.entered) })
	<-b.release
	total := int64(len(b.data))
	if off < 0 {
		off = 0
	}
	if off > total {
		off = total
	}
	if n < 0 || off+n > total {
		n = total - off
	}
	return io.NopCloser(bytes.NewReader(b.data[off : off+n])), nil
}

// waitDeleteKeyBlockedOnLock 轮询等待 DeleteKey 协程进入分 key 锁等待；若 DeleteKey
// 提前返回（旧缺陷：无半截时跳过 PartLock）立即失败。
func waitDeleteKeyBlockedOnLock(t *testing.T, deleteDone <-chan cache.DeleteOutcome, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		select {
		case out := <-deleteDone:
			t.Fatalf("DeleteKey 在写侧复制大前缀期间提前返回（未等待分 key 半截锁）: %+v", out)
		default:
		}
		buf := make([]byte, 1<<20)
		n := runtime.Stack(buf, true)
		for _, g := range strings.Split(string(buf[:n]), "\n\n") {
			if strings.Contains(g, "(*Cache).DeleteKey") &&
				(strings.Contains(g, "sync.Mutex.Lock") || strings.Contains(g, "sync.(*Mutex).Lock")) {
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("DeleteKey 未在 %s 内进入分 key 锁等待；当前栈:\n%s", timeout, string(buf[:n]))
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// TestSavePartialPartConcurrentDeleteLeavesNoPart 验证 P1：真实写侧 savePartialPartFrom
// 通过 PartWriteAllowed 并持锁复制大前缀期间（.part/.partmeta 尚未出现）并发 DeleteKey，
// 删除等待写侧落盘后把 part+meta 一并删除，返回后无任何残留。
func TestSavePartialPartConcurrentDeleteLeavesNoPart(t *testing.T) {
	fx := newResumeFixture(t, nil)
	name := prefetchName
	content := hubBlobContent(0x61, 4<<20) // 4MB 大前缀：拉长复制窗口
	digest := realDigestOf(content)
	key := prefetchBlobKey(name, digest)

	ticket := fx.disk.BeginWrite(key)
	defer ticket.End()

	src := &blockingPrefixSource{
		data:    content,
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(src.release) }) }
	defer release()

	writerDone := make(chan bool, 1)
	go func() {
		writerDone <- fx.s.savePartialPartFrom(fx.disk, key, src,
			dockerLogInfo{image: name, digest: digest, ticket: ticket})
	}()
	select {
	case <-src.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("写侧 savePartialPartFrom 3s 内未进入前缀复制阶段")
	}
	// 写侧已持锁、已通过 PartWriteAllowed，但尚未落盘 part/meta。
	if _, serr := os.Stat(fx.disk.PartPath(key)); !errors.Is(serr, fs.ErrNotExist) {
		t.Fatalf("写侧复制阶段 .part 不应存在，Stat err = %v, want NotExist", serr)
	}
	if _, serr := os.Stat(fx.disk.PartMetaPath(key)); !errors.Is(serr, fs.ErrNotExist) {
		t.Fatalf("写侧复制阶段 .partmeta 不应存在，Stat err = %v, want NotExist", serr)
	}

	deleteDone := make(chan cache.DeleteOutcome, 1)
	go func() { deleteDone <- fx.disk.DeleteKey(key) }()
	waitDeleteKeyBlockedOnLock(t, deleteDone, 3*time.Second)

	// 放行写侧：完成大前缀复制并发布 part + meta，随后释放半截写锁。
	release()
	select {
	case kept := <-writerDone:
		if !kept {
			t.Fatal("写侧 savePartialPartFrom 返回 kept=false, want true（已通过代际检查应完成落盘）")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("写侧 savePartialPartFrom 10s 内未完成")
	}

	var out cache.DeleteOutcome
	select {
	case out = <-deleteDone:
	case <-time.After(3 * time.Second):
		t.Fatal("写侧完成后 DeleteKey 3s 内未完成")
	}
	if out.Err != nil {
		t.Fatalf("DeleteKey(key=%q) 意外错误: %v", key, out.Err)
	}
	if !out.PartDeleted || !out.PartMetaDeleted {
		t.Errorf("DeleteKey 结果 = %+v, want PartDeleted=true PartMetaDeleted=true（写侧落盘产物应被删除）", out)
	}
	for _, path := range []string{fx.disk.PartPath(key), fx.disk.PartMetaPath(key)} {
		if _, serr := os.Stat(path); !errors.Is(serr, fs.ErrNotExist) {
			t.Errorf("DeleteKey 返回后不得残留半截产物 path=%q, Stat err = %v, want NotExist", path, serr)
		}
	}
	if _, serr := os.Stat(fx.disk.FilePath(key)); !errors.Is(serr, fs.ErrNotExist) {
		t.Errorf("DeleteKey 后不应存在正式缓存条目，Stat err = %v, want NotExist", serr)
	}
	if got := fx.disk.PartLockCount(); got != 0 {
		t.Errorf("并发写删完成后 PartLockCount = %d, want 0（锁表应回收）", got)
	}
}
