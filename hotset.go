package guanlan

import (
	"hash/maphash"
	"sync"
	"time"
)

// numHotShards 是热 key 集合的分片数，必须是 2 的幂。
const numHotShards = 16

// hotSet 是本实例的热 key 集合，记录每个热 key 的到期时间和本地值的有效期。
//
// 读取远多于写入：每次 IsHot 都要查一次，写入只发生在收到推送时，所以用读写锁分片。
// 过期的条目在读取时视为不存在。
// TODO: 加后台协程定期清理过期条目，否则冷却之后再也没人读的 key 会一直留在 map 里。
type hotSet struct {
	seed   maphash.Seed
	shards [numHotShards]hotShard
}

type hotShard struct {
	mu sync.RWMutex
	m  map[string]hotEntry
}

type hotEntry struct {
	expiresAt time.Time
	valueTTL  time.Duration // 本地值的有效期，写入本地缓存时使用
}

func newHotSet() *hotSet {
	h := &hotSet{seed: maphash.MakeSeed()}
	for i := range h.shards {
		h.shards[i].m = make(map[string]hotEntry)
	}
	return h
}

func (h *hotSet) shard(key string) *hotShard {
	return &h.shards[maphash.String(h.seed, key)&(numHotShards-1)]
}

// put 记入或续期一个热 key：到期时间从 now 起算 ttl。续期时直接覆盖，到期时间随之延长。
func (h *hotSet) put(key string, ttl, valueTTL time.Duration, now time.Time) {
	s := h.shard(key)
	s.mu.Lock()
	s.m[key] = hotEntry{expiresAt: now.Add(ttl), valueTTL: valueTTL}
	s.mu.Unlock()
}

// contains 报告 key 在 now 时刻是否是热 key。
func (h *hotSet) contains(key string, now time.Time) bool {
	s := h.shard(key)
	s.mu.RLock()
	e, ok := s.m[key]
	s.mu.RUnlock()
	return ok && now.Before(e.expiresAt)
}
