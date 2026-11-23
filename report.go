package guanlan

import (
	"hash/maphash"
	"sync"
	"time"

	guanlanpb "github.com/ctyuet/guanlan/api/proto"
)

const (
	// MaxKeyLen 是可以上报的 key 的最大长度（字节）。更长的 key 不上报，只计入丢弃计数。
	MaxKeyLen = 256

	// maxBatchKeys 是单条 ReportBatch 最多包含的 key 数。配合 MaxKeyLen，
	// 单条消息远小于 gRPC 默认的 4MB 上限。
	maxBatchKeys = 2000

	// numCounterShards 是计数表的分片数，必须是 2 的幂。
	numCounterShards = 64

	defaultReportInterval = 500 * time.Millisecond

	// defaultCleanInterval 是后台清理到期热 key 和过期本地值的周期。
	defaultCleanInterval = time.Second
)

// counterShard 是计数表的一个分片。末尾填充到 64 字节，让相邻分片的锁不落在同一条缓存行上，
// 避免不同 key 的并发访问互相干扰（伪共享）。
type counterShard struct {
	mu sync.Mutex
	m  map[string]uint32
	_  [48]byte
}

// counter 是按 key 哈希分片的访问计数表。
//
// 同一个 key 在一个上报周期内不管被访问多少次，都只占一条记录，所以上报量取决于周期内出现过的
// 不同 key 的数量，而不是请求数。一个周期内同一个 key 不可能被访问 2^32 次，计数不做溢出检查。
type counter struct {
	seed   maphash.Seed // 只用于选分片，进程内有效即可，和 Worker 路由用的哈希无关
	shards [numCounterShards]counterShard
}

func newCounter() *counter {
	c := &counter{seed: maphash.MakeSeed()}
	for i := range c.shards {
		c.shards[i].m = make(map[string]uint32)
	}
	return c
}

func (c *counter) shard(key string) *counterShard {
	return &c.shards[maphash.String(c.seed, key)&(numCounterShards-1)]
}

func (c *counter) add(key string) {
	s := c.shard(key)
	s.mu.Lock()
	s.m[key]++
	s.mu.Unlock()
}

// get 返回 key 在当前周期内已经累计的访问次数。
func (c *counter) get(key string) uint32 {
	s := c.shard(key)
	s.mu.Lock()
	n := s.m[key]
	s.mu.Unlock()
	return n
}

// swap 把每个非空分片的表换成一张新的空表，返回换下来的旧表。
// 旧表之后不会再被写入，调用方可以在锁外随意读取。
func (c *counter) swap() []map[string]uint32 {
	var out []map[string]uint32
	for i := range c.shards {
		s := &c.shards[i]
		s.mu.Lock()
		if old := s.m; len(old) > 0 {
			s.m = make(map[string]uint32, len(old)) // 按上个周期的规模预留，减少扩容
			out = append(out, old)
		}
		s.mu.Unlock()
	}
	return out
}

// buildBatches 把换下来的计数表按 key 的归属 Worker 分组，每组按 maxKeys 拆成多批。
// owner 返回空字符串表示没有可用的 Worker，这些 key 计入 dropped。
func buildBatches(tables []map[string]uint32, owner func(key string) string, maxKeys int) (batches map[string][][]*guanlanpb.KeyCount, dropped int) {
	total := 0
	for _, t := range tables {
		total += len(t)
	}
	batches = make(map[string][][]*guanlanpb.KeyCount)
	for _, t := range tables {
		for key, n := range t {
			addr := owner(key)
			if addr == "" {
				dropped++
				continue
			}
			bs := batches[addr]
			if len(bs) == 0 || len(bs[len(bs)-1]) == maxKeys {
				bs = append(bs, make([]*guanlanpb.KeyCount, 0, min(maxKeys, total)))
			}
			last := len(bs) - 1
			bs[last] = append(bs[last], &guanlanpb.KeyCount{Key: key, Count: n})
			batches[addr] = bs
		}
	}
	return batches, dropped
}
