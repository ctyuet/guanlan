package main

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

// demoKeyPattern 是 demo-server 写进 Redis 的 key。压测器只删这些 key，不碰 Redis 里的其他数据。
const demoKeyPattern = "guanlan-demo:item:*"

// redisProbe 读取 Redis 的统计数据。只用一条连接：新连接的握手命令会混进命令计数，
// 用同一条连接可以准确扣掉压测器自己发的命令。
type redisProbe struct{ rdb *redis.Client }

func newRedisProbe(addr string) *redisProbe {
	return &redisProbe{rdb: redis.NewClient(&redis.Options{Addr: addr, PoolSize: 1})}
}

func (p *redisProbe) close() { p.rdb.Close() }

func (p *redisProbe) info(ctx context.Context, section, field string) (string, error) {
	s, err := p.rdb.Info(ctx, section).Result()
	if err != nil {
		return "", err
	}
	for _, line := range strings.Split(s, "\r\n") {
		if v, ok := strings.CutPrefix(line, field+":"); ok {
			return v, nil
		}
	}
	return "", fmt.Errorf("INFO %s has no %s", section, field)
}

// totalCommands 返回 Redis 累计处理的命令数（INFO stats 的 total_commands_processed）。
// 返回值不包括这次 INFO 本身，下一次读取时才会算上它。
func (p *redisProbe) totalCommands(ctx context.Context) (int64, error) {
	v, err := p.info(ctx, "stats", "total_commands_processed")
	if err != nil {
		return 0, err
	}
	return strconv.ParseInt(v, 10, 64)
}

func (p *redisProbe) version(ctx context.Context) (string, error) {
	return p.info(ctx, "server", "redis_version")
}

// othersCommands 观察 d 时间，返回这段时间里其他客户端发的命令数（扣掉压测器自己的 INFO）。
func (p *redisProbe) othersCommands(ctx context.Context, d time.Duration) (int64, error) {
	t1, err := p.totalCommands(ctx)
	if err != nil {
		return 0, err
	}
	select {
	case <-time.After(d):
	case <-ctx.Done():
		return 0, ctx.Err()
	}
	t2, err := p.totalCommands(ctx)
	if err != nil {
		return 0, err
	}
	return t2 - t1 - 1, nil
}

// cleanDemoKeys 删除 demo-server 之前写进 Redis 的数据，让每组压测从同样的状态开始。
func (p *redisProbe) cleanDemoKeys(ctx context.Context) (int, error) {
	n := 0
	var batch []string
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		err := p.rdb.Unlink(ctx, batch...).Err()
		n += len(batch)
		batch = batch[:0]
		return err
	}
	iter := p.rdb.Scan(ctx, 0, demoKeyPattern, 1000).Iterator()
	for iter.Next(ctx) {
		batch = append(batch, iter.Val())
		if len(batch) == 500 {
			if err := flush(); err != nil {
				return n, err
			}
		}
	}
	if err := iter.Err(); err != nil {
		return n, err
	}
	return n, flush()
}

// pingRTT 顺序发 n 次 PING，返回往返耗时的中位数和 P99（纳秒）。
func (p *redisProbe) pingRTT(ctx context.Context, n int) (p50, p99 int64, err error) {
	lat := make([]int64, 0, n)
	for range n {
		t0 := nanotime()
		if err := p.rdb.Ping(ctx).Err(); err != nil {
			return 0, 0, err
		}
		lat = append(lat, nanotime()-t0)
	}
	slices.Sort(lat)
	return percentile(lat, 0.5), percentile(lat, 0.99), nil
}
