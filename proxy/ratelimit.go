// ratelimit.go —— 进程级全局限速器（只消费 netRecv）。
//
// 手工记录「注意事项」：竞速重复流量必须计入速度限制——一个分片两个来源各下载 500KiB，
// 只有一路胜出时有效数据 500KiB，但网络实际消耗 1000KiB；全局限速必须按实际网络接收量
// 计算，不能只统计有效文件数据。
//
// 规则：
//   - 配置 chunked-download-global-rate-limit（bytes/s，0 = 不限速，默认 0 保持线上行为）
//     与 env PROXY_CACHE_CHUNK_GLOBAL_RATE_LIMIT；burst 默认约 1s 量级；
//   - 只对**上游 socket 读入**的字节（netRecv）扣令牌，包括竞速落败路、尾竞速副本、guard、
//     源池预探测、B 预取、slowdownload；缓存 HIT / 本地磁盘回放绝不经过本限速器；
//   - 令牌桶等待在无锁状态下进行（锁内只做账本运算并预约等待时长），可被 context 取消
//     （客户端断开 / 暂停 / 抢占立即退出，不泄漏 goroutine）；
//   - 默认 rate=0 时 consume 是零开销空操作，但仍正常统计 netRecv。

package proxy

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

// errRateLimitCanceled 限速等待被 ctx 取消（客户端断开/抢占/暂停）。
var errRateLimitCanceled = errors.New("限速等待已取消")

// chunkRateLimiter 令牌桶限速器（进程级单例，可热更新配置）。
type chunkRateLimiter struct {
	mu            sync.Mutex
	rate          float64 // bytes/s；<=0 不限速
	burst         float64
	tokens        float64
	last          time.Time
	waitMs        atomic.Int64
	throttledByte atomic.Int64
}

// newChunkRateLimiter 创建限速器（rate<=0 不限速）。
func newChunkRateLimiter(rate, burst int64) *chunkRateLimiter {
	rl := &chunkRateLimiter{last: time.Now()}
	rl.setConfig(rate, burst)
	return rl
}

// setConfig 设置速率与 burst（0 = 1s 量级即 rate 字节；rate<=0 = 不限速）。
func (r *chunkRateLimiter) setConfig(rate, burst int64) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if rate <= 0 {
		r.rate = 0
		r.burst = 0
		r.tokens = 0
		r.last = time.Now()
		return
	}
	r.rate = float64(rate)
	if burst <= 0 {
		burst = rate
	}
	if burst < 1 {
		burst = 1
	}
	r.burst = float64(burst)
	if r.tokens > r.burst {
		r.tokens = r.burst
	}
	if r.tokens <= 0 {
		r.tokens = r.burst
	}
	r.last = time.Now()
}

// chunkRateLimit 进程级全局限速器（默认 0 = 不限速）。
var chunkRateLimit = newChunkRateLimiter(0, 0)

// ConfigureChunkRateLimit 设置进程级全局限速（bytes/s；0 = 不限速）。
func ConfigureChunkRateLimit(rate, burst int64) {
	if rate < 0 {
		rate = 0
	}
	if burst < 0 {
		burst = 0
	}
	chunkRateLimit.setConfig(rate, burst)
}

// ChunkRateLimitStats 返回限速器累计观测（等待毫秒数、被限流字节数）。
func ChunkRateLimitStats() (waitMs, throttledBytes int64) {
	return chunkRateLimit.waitMs.Load(), chunkRateLimit.throttledByte.Load()
}

// chunkRateLimitReset 单测用：清零统计并恢复不限速。
func chunkRateLimitReset() {
	chunkRateLimit.setConfig(0, 0)
	chunkRateLimit.waitMs.Store(0)
	chunkRateLimit.throttledByte.Store(0)
}

// consume 消费 n 字节的令牌：锁内预约等待时长，锁外等待（可被 ctx 取消）。
// 返回 nil 表示已放行；ctx 取消返回 errRateLimitCanceled。
func (r *chunkRateLimiter) consume(ctx context.Context, n int64) error {
	if r == nil || n <= 0 {
		return nil
	}
	r.mu.Lock()
	if r.rate <= 0 {
		r.mu.Unlock()
		return nil
	}
	now := time.Now()
	if !r.last.IsZero() {
		elapsed := now.Sub(r.last).Seconds()
		if elapsed > 0 {
			r.tokens += elapsed * r.rate
			if r.tokens > r.burst {
				r.tokens = r.burst
			}
		}
	}
	r.last = now
	r.tokens -= float64(n)
	var wait time.Duration
	if r.tokens < 0 {
		wait = time.Duration((-r.tokens / r.rate) * float64(time.Second))
		r.throttledByte.Add(n)
	}
	r.mu.Unlock()
	if wait <= 0 {
		return nil
	}
	r.waitMs.Add(wait.Milliseconds())
	if ctx == nil {
		ctx = context.Background()
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return errRateLimitCanceled
	}
}

// chunkNetRecvThrottle 统一的上游读点计量+限速入口：先计 netRecv（进程级），再按限速器
// 消费 n 字节令牌。仅用于**新增/补齐**的读点（预取单流、slowdownload 等）；分片 lane 等
// 已调用 run.noteRecv 的路径在 noteRecv 内做同样的事，避免重复计数。
func chunkNetRecvThrottle(ctx context.Context, n int64) error {
	if n <= 0 {
		return nil
	}
	chunkNetRecvAdd(n)
	return chunkRateLimit.consume(ctx, n)
}

// ThrottleUpstreamReader 包装上游 body 读取：每次 Read 后按实际 n 计 netRecv 并限速
// （用于预取单流 / slowdownload 等未接 run.noteRecv 的读循环）。缓存 HIT 不包装。
type throttleUpstreamReader struct {
	r   interface{ Read([]byte) (int, error) }
	ctx context.Context
	wd  *progressWatchdog
}

// Read 读上游并按实际读入字节计 netRecv + 限速。
func (t *throttleUpstreamReader) Read(buf []byte) (int, error) {
	var n int
	var err error
	if t.wd != nil {
		pr := &progressReader{r: t.r, wd: t.wd}
		n, err = pr.Read(buf)
	} else {
		n, err = t.r.Read(buf)
	}
	if n > 0 {
		if terr := chunkNetRecvThrottle(t.ctx, int64(n)); terr != nil {
			return n, terr
		}
	}
	return n, err
}
