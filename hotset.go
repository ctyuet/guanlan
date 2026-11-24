package guanlan

import (
	"hash/maphash"
	"sync"
	"sync/atomic"
	"time"
)

// numHotShards 是热 key 集合的分片数，必须是 2 的幂。
const numHotShards = 16

// hotSet 是本实例的热 key 集合，记录每个热 key 的到期时间、本地值的有效期和上一周期的访问次数。
//
// 读取远多于写入：每次 IsHot、GetOrLoad 都要查一次，写入只发生在收到推送时，所以用读写锁分片。
// 到期的条目在读取时视为不存在，由 Client 的后台协程定期调用 purge 删除。
type hotSet struct {
	seed   maphash.Seed
	n      atomic.Int64 // 条目数，包括已经到期、还没被清理的
	shards [numHotShards]hotShard
}

type hotShard struct {
	mu sync.RWMutex
	m  map[string]*hotEntry
}

// hotEntry 是一个热 key 的状态。expiresAt 和 valueTTL 由所在分片的锁保护；
// heat 由上报协程在读锁下原子写入，避免为记录热度去抢写锁。
type hotEntry struct {
	expiresAt time.Time
	valueTTL  time.Duration // 本地值的有效期，写入本地缓存时使用
	heat      atomic.Uint64 // 高 32 位是周期编号，低 32 位是本实例在这个周期内的访问次数，见 heatAt
}

func packHeat(cycle, count uint32) uint64 { return uint64(cycle)<<32 | uint64(count) }

// heatAt 从 heat 字段解出“上一周期的访问次数”。cur 是已经结束的周期数（Client.cycle）。
//
// 只有周期编号是 cur（刚结束的周期）或 cur+1（上报协程正在写入、还没推进 cur 的那个周期）时，
// 次数才有效；否则说明这个 key 上一周期没有被访问，按 0 计。这样不需要逐个清零，也不需要定期衰减。
func heatAt(h uint64, cur uint32) uint32 {
	cycle, count := uint32(h>>32), uint32(h)
	if cycle == cur || cycle == cur+1 {
		return count
	}
	return 0
}

func newHotSet() *hotSet {
	h := &hotSet{seed: maphash.MakeSeed()}
	for i := range h.shards {
		h.shards[i].m = make(map[string]*hotEntry)
	}
	return h
}

func (h *hotSet) shard(key string) *hotShard {
	return &h.shards[maphash.String(h.seed, key)&(numHotShards-1)]
}

// len 返回条目数，包括已经到期、还没被清理的。
func (h *hotSet) len() int { return int(h.n.Load()) }

// put 记入或续期一个热 key：到期时间从 now 起算 ttl。续期时原地覆盖，到期时间随之延长，热度保留。
// 返回 key 是不是新变热的：之前不在集合里，或者已经到期。
func (h *hotSet) put(key string, ttl, valueTTL time.Duration, now time.Time) (fresh bool) {
	s := h.shard(key)
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.m[key]
	if !ok {
		e = &hotEntry{}
		s.m[key] = e
		h.n.Add(1)
	}
	fresh = !ok || !now.Before(e.expiresAt)
	e.expiresAt = now.Add(ttl)
	e.valueTTL = valueTTL
	return fresh
}

// get 报告 key 在 now 时刻是不是热 key，是的话一并返回最近一次推送带来的本地值有效期。
func (h *hotSet) get(key string, now time.Time) (valueTTL time.Duration, ok bool) {
	s := h.shard(key)
	s.mu.RLock()
	e := s.m[key]
	if e != nil && now.Before(e.expiresAt) {
		valueTTL, ok = e.valueTTL, true
	}
	s.mu.RUnlock()
	return valueTTL, ok
}

// contains 报告 key 在 now 时刻是否是热 key。
func (h *hotSet) contains(key string, now time.Time) bool {
	_, ok := h.get(key, now)
	return ok
}

// heat 返回 key 上一周期的访问次数（cur 的含义见 heatAt）。key 在 now 时刻不是热 key 时返回 0：
// 已经冷却的 key 应该最先被淘汰。
func (h *hotSet) heat(key string, now time.Time, cur uint32) uint32 {
	n, _ := h.heatOf(key, now, cur)
	return n
}

// heatOf 和 heat 相同，另外报告这个次数是否已知。key 刚变热、上报协程还没记录过它的热度时，
// 次数未知（known 为 false）：这时按 0 算，同一批刚变热的 key 会在缓存满时互相淘汰、反复回源，
// 直到下一个上报周期热度记下来。已经冷却的 key 返回 (0, true)。
func (h *hotSet) heatOf(key string, now time.Time, cur uint32) (count uint32, known bool) {
	s := h.shard(key)
	s.mu.RLock()
	defer s.mu.RUnlock()
	e := s.m[key]
	if e == nil || !now.Before(e.expiresAt) {
		return 0, true
	}
	raw := e.heat.Load()
	if raw == 0 { // 从没被 recordHeat 写过：recordHeat 写入的周期编号至少是 1
		return 0, false
	}
	return heatAt(raw, cur), true
}

// recordHeat 把周期 cycle 内热 key 的访问次数写进各自的条目。tables 是这个周期换下来的计数表，
// 其中不是热 key 的条目直接跳过。
func (h *hotSet) recordHeat(tables []map[string]uint32, cycle uint32) {
	for _, t := range tables {
		for key, n := range t {
			s := h.shard(key)
			s.mu.RLock()
			if e := s.m[key]; e != nil {
				e.heat.Store(packHeat(cycle, n))
			}
			s.mu.RUnlock()
		}
	}
}

// purge 删除 now 时刻已经到期的条目，每次只锁一个分片。expired 不为 nil 时，
// 在锁外对每个删除的 key 回调一次，传入它的到期时刻。
func (h *hotSet) purge(now time.Time, expired func(key string, at time.Time)) {
	type gone struct {
		key string
		at  time.Time
	}
	var buf []gone
	for i := range h.shards {
		s := &h.shards[i]
		buf = buf[:0]
		s.mu.Lock()
		for k, e := range s.m {
			if !now.Before(e.expiresAt) {
				delete(s.m, k)
				h.n.Add(-1)
				if expired != nil {
					buf = append(buf, gone{k, e.expiresAt})
				}
			}
		}
		s.mu.Unlock()
		for _, g := range buf {
			expired(g.key, g.at)
		}
	}
}
