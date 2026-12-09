package guanlan

import (
	"context"
	"hash/maphash"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/singleflight"
)

const (
	// DefaultCapacity 是 Cache 默认的本地条目数上限。
	DefaultCapacity = 10_000

	// DefaultLoadTimeout 是 singleflight 回源的默认超时。回源不随第一个调用方取消，
	// 靠这个超时避免回源卡死时协程一直挂着。
	DefaultLoadTimeout = 3 * time.Second

	// DefaultInvalidationHold 是失效之后拒绝写入本地的时长，见 WithInvalidationHold。
	DefaultInvalidationHold = time.Second

	// maxCacheShards 是 Cache 的最大分片数，必须是 2 的幂。
	maxCacheShards = 16

	// minShardEntries 是每个分片平均至少应容纳的条目数。容量很小时减少分片数，
	// 保证缓存满时目标分片里有条目可以抽样淘汰。
	minShardEntries = 32

	// evictionSamples 是缓存满时从目标分片里抽样的条目数。
	evictionSamples = 5

	// evictionFactor：新 key 的热度至少是淘汰对象的这么多倍才替换它，避免热度相近的 key 来回替换。
	evictionFactor = 2
)

// CacheOption 配置 Cache。
type CacheOption func(*cacheOptions)

type cacheOptions struct {
	capacity    int
	loadTimeout time.Duration
	noEviction  bool
	hold        time.Duration
}

// WithCapacity 设置本地条目数上限，默认 DefaultCapacity。小于等于 0 时使用默认值。
func WithCapacity(n int) CacheOption {
	return func(o *cacheOptions) { o.capacity = n }
}

// WithLoadTimeout 设置热 key 回源的超时，默认 DefaultLoadTimeout。小于等于 0 时使用默认值。
//
// 热 key 的回源由 singleflight 合并，回源函数拿到的 ctx 不随任何一个调用方取消，只受这个超时限制；
// 调用方自己的 ctx 只决定它自己最多等多久。非热 key 的回源直接使用调用方的 ctx，不受它影响。
func WithLoadTimeout(d time.Duration) CacheOption {
	return func(o *cacheOptions) { o.loadTimeout = d }
}

// WithInvalidationHold 设置禁写窗口：一个 key 失效之后（本实例调用 Invalidate，或者收到 Worker 的失效通知），
// 这么长时间内回源拿到的值只返回给调用方，不写入本地，默认 DefaultInvalidationHold。小于等于 0 时关闭。
//
// 失效之前发出的回源，结果本来就不会写入（见 Invalidate）。禁写窗口防的是失效之后才发起的回源读到旧数据：
// 数据库从库还没同步，或者 Redis 被别的请求用旧值回填。没有它，这份旧值会在本地留到 value_ttl；
// 有了它，只要数据源在窗口结束前变成新值，本地就不会存下旧值。代价是窗口内这个 key 的读取都要回源
// （每个实例同一时刻只有一次，由 singleflight 合并）。
func WithInvalidationHold(d time.Duration) CacheOption {
	return func(o *cacheOptions) { o.hold = d }
}

// WithoutEviction 让缓存满时一律拒绝新 key，不按热度淘汰已有条目。
//
// 默认的做法（按热度采样淘汰，design.md 4.5 节）能让突然暴涨的 key 几毫秒内进入本地缓存；一律拒绝时，
// 新 key 要等已有条目的值过期、腾出位置才能进来，最多要等一个 value_ttl，这段时间它的流量全部回源。
// 这个选项主要用来对比两种做法，一般不需要设置。
func WithoutEviction() CacheOption {
	return func(o *cacheOptions) { o.noEviction = true }
}

// Cache 是带类型的本地缓存视图，只缓存热 key。一个 Client 可以创建多个 Cache，共用连接和上报通道。
//
// 命名空间作为前缀拼到 key 上：NewCache[Item](client, "item") 的 GetOrLoad(ctx, "42", …)
// 上报和判热用的 key 是 "item:42"，Worker 的规则按这个前缀匹配。
//
// 从 Cache 拿到的值被所有调用方共享，只能读：V 是指针，或者包含切片、map 时，修改它会影响之后所有读到它的请求，
// 并发修改还会造成数据竞争。需要修改时先复制一份。
type Cache[V any] struct {
	client      *Client
	prefix      string
	capacity    int64
	loadTimeout time.Duration
	noEviction  bool
	hold        time.Duration

	seed   maphash.Seed
	mask   uint64
	shards []cacheShard[V]
	n      atomic.Int64 // 本地条目数，所有分片合计，不超过 capacity
	group  singleflight.Group

	bypass     atomic.Uint64 // 非热 key 的读取，直接回源
	loads      atomic.Uint64
	loadErrors atomic.Uint64
	evictions  atomic.Uint64
	rejections atomic.Uint64
	expired    atomic.Uint64
	held       atomic.Uint64 // 禁写窗口内放弃的写入
}

type cacheShard[V any] struct {
	mu sync.RWMutex
	m  map[string]cacheEntry[V]
	// epoch 在每次失效时加一，由 mu 保护。回源开始前记下它，写入前再比较：
	// 回源期间这个分片有过失效，结果就可能是旧值，放弃写入。
	epoch uint64
	// held 记录还在禁写窗口内的 key 和窗口结束的时刻，由 mu 保护，第一次失效时才创建。
	// 写入时发现窗口已过就删掉，其余的由 purge 清理，条目数不超过窗口时长内的失效次数。
	held map[string]time.Time

	// 命中路径上的计数器放在分片里，和锁在同一条缓存行附近，不额外争抢一个全局计数器。
	hits   atomic.Uint64
	misses atomic.Uint64
	_      [64]byte // 隔开相邻分片，避免伪共享
}

type cacheEntry[V any] struct {
	v         V
	expiresAt time.Time
}

// NewCache 创建一个本地缓存视图。namespace 为空时 key 不加前缀。
func NewCache[V any](client *Client, namespace string, opts ...CacheOption) *Cache[V] {
	o := cacheOptions{capacity: DefaultCapacity, loadTimeout: DefaultLoadTimeout, hold: DefaultInvalidationHold}
	for _, opt := range opts {
		opt(&o)
	}
	if o.capacity <= 0 {
		o.capacity = DefaultCapacity
	}
	if o.loadTimeout <= 0 {
		o.loadTimeout = DefaultLoadTimeout
	}
	prefix := ""
	if namespace != "" {
		prefix = namespace + ":"
	}
	n := numCacheShards(o.capacity)
	c := &Cache[V]{
		client:      client,
		prefix:      prefix,
		capacity:    int64(o.capacity),
		loadTimeout: o.loadTimeout,
		noEviction:  o.noEviction,
		hold:        max(o.hold, 0),
		seed:        maphash.MakeSeed(),
		mask:        uint64(n - 1),
		shards:      make([]cacheShard[V], n),
	}
	for i := range c.shards {
		c.shards[i].m = make(map[string]cacheEntry[V])
	}
	client.addCache(c)
	return c
}

// numCacheShards 按容量选分片数：每个分片平均至少 minShardEntries 条，最多 maxCacheShards 个，取 2 的幂。
func numCacheShards(capacity int) int {
	n := 1
	for n < maxCacheShards && n*2*minShardEntries <= capacity {
		n *= 2
	}
	return n
}

func (c *Cache[V]) shard(key string) *cacheShard[V] {
	return &c.shards[maphash.String(c.seed, key)&c.mask]
}

// GetOrLoad 读取 id 对应的值，并记录一次访问（相当于调用了 Client.Report）。
//
//   - 不是热 key：直接用调用方的 ctx 调用 load，结果不写本地。
//   - 是热 key 且本地有未过期的值：直接返回。
//   - 是热 key 但本地没有：通过 singleflight 回源，同一时刻同一个 key 只调用一次 load，其余调用方等待并共享结果，
//     成功的结果写入本地，有效期为 Worker 下发的 value_ttl。调用方的 ctx 取消或超时时先返回 ctx.Err()，
//     回源继续进行，结果留给其他调用方。
//
// load 返回错误时不写本地，错误原样返回给这一轮所有等待的调用方。
func (c *Cache[V]) GetOrLoad(ctx context.Context, id string, load func(ctx context.Context) (V, error)) (V, error) {
	key := c.prefix + id
	c.client.Report(key)
	now := time.Now()
	if !c.client.hot.contains(key, now) {
		c.bypass.Add(1)
		return c.call(ctx, load)
	}
	s := c.shard(key)
	if v, ok := c.lookup(s, key, now); ok {
		s.hits.Add(1)
		return v, nil
	}
	s.misses.Add(1)
	return c.loadShared(ctx, s, key, load)
}

// Invalidate 在数据更新之后调用，让所有实例丢掉 id 的本地副本。
//
// 本实例同步处理：删除本地副本，让这个 key 正在进行的回源作废（结果不写入本地，之后的读取发起新的回源），
// 并开启禁写窗口（WithInvalidationHold）。返回时本实例已经不会再读到旧值。
//
// 其他实例异步处理：失效消息发给这个 key 的归属 Worker，由它广播给同一应用的所有实例，各实例收到后做同样的处理。
// 广播尽力而为，不重试、不补发；没送到的实例，旧值最迟在 value_ttl 后过期。
func (c *Cache[V]) Invalidate(id string) {
	key := c.prefix + id
	c.invalidateKey(key)
	c.client.sendInvalidate(key)
}

// lookup 查本地，发现过期就顺手删除（惰性删除）。
func (c *Cache[V]) lookup(s *cacheShard[V], key string, now time.Time) (V, bool) {
	s.mu.RLock()
	e, ok := s.m[key]
	s.mu.RUnlock()
	if ok && now.Before(e.expiresAt) {
		return e.v, true
	}
	if ok {
		s.mu.Lock()
		if e, ok := s.m[key]; ok && !now.Before(e.expiresAt) {
			c.removeLocked(s, key)
			c.expired.Add(1)
		}
		s.mu.Unlock()
	}
	var zero V
	return zero, false
}

// loadShared 通过 singleflight 回源，成功的结果写入本地。
func (c *Cache[V]) loadShared(ctx context.Context, s *cacheShard[V], key string, load func(context.Context) (V, error)) (V, error) {
	ch := c.group.DoChan(key, func() (any, error) {
		s.mu.RLock()
		epoch := s.epoch
		s.mu.RUnlock()

		// 回源不随第一个调用方取消，否则它一取消，所有等待者都会失败；但要带超时。
		lctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), c.loadTimeout)
		defer cancel()
		v, err := c.call(lctx, load)
		if err == nil {
			c.store(s, key, v, epoch)
		}
		return v, err
	})
	select {
	case r := <-ch:
		v, _ := r.Val.(V) // V 是接口类型、回源返回 nil 时，断言失败，得到的零值正是 nil
		return v, r.Err
	case <-ctx.Done():
		var zero V
		return zero, ctx.Err()
	}
}

func (c *Cache[V]) call(ctx context.Context, load func(context.Context) (V, error)) (V, error) {
	c.loads.Add(1)
	v, err := load(ctx)
	if err != nil {
		c.loadErrors.Add(1)
	}
	return v, err
}

// store 把回源结果写入本地。key 已经不是热 key，或者回源期间分片有过失效（epoch 变了）时放弃。
// 新增了条目时发出 EventStore；事件钩子在分片锁外调用，慢的钩子不会卡住这个分片。
func (c *Cache[V]) store(s *cacheShard[V], key string, v V, epoch uint64) {
	now := time.Now()
	valueTTL, hot := c.client.hot.get(key, now) // 用这个 key 最近一次推送带来的 value_ttl
	if !hot || valueTTL <= 0 {
		return
	}
	if c.insert(s, key, cacheEntry[V]{v: v, expiresAt: now.Add(valueTTL)}, epoch, now) {
		if hook := c.client.opts.eventHook; hook != nil {
			hook(Event{Type: EventStore, Key: key, Time: now})
		}
	}
}

// insert 在分片锁内写入，返回是否新增了一个条目；覆盖已有的值、放弃或拒绝写入时返回 false。
//
// 缓存满时先删掉目标分片里过期的值；仍然没有空位，就按热度抽样淘汰（evictLocked），淘汰不了就拒绝写入。
// 设置了 WithoutEviction 时不淘汰，直接拒绝。
func (c *Cache[V]) insert(s *cacheShard[V], key string, e cacheEntry[V], epoch uint64, now time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.epoch != epoch {
		return false
	}
	if until, ok := s.held[key]; ok {
		if now.Before(until) {
			c.held.Add(1)
			return false
		}
		delete(s.held, key)
	}
	if _, ok := s.m[key]; ok {
		s.m[key] = e
		return false
	}
	if !c.reserve() {
		c.purgeExpiredLocked(s, now)
		if !c.reserve() && (c.noEviction || !c.evictLocked(s, key, now)) {
			c.rejections.Add(1)
			return false
		}
	}
	s.m[key] = e
	return true
}

// reserve 在不超过容量的前提下占一个条目名额。
func (c *Cache[V]) reserve() bool {
	for {
		n := c.n.Load()
		if n >= c.capacity {
			return false
		}
		if c.n.CompareAndSwap(n, n+1) {
			return true
		}
	}
}

// evictLocked 从分片 s 里抽样 evictionSamples 个条目，取上一周期访问次数最少的一个。新 key 的热度
// 至少是它的 evictionFactor 倍时淘汰它，名额直接转给新 key，返回 true；否则返回 false。
//
// 新 key 的热度取上一周期次数和当前周期实时次数中较大的一个。当前周期刚开始时实时次数只会偏小，
// 所以这个比较只会偏保守；真正暴涨的 key 不用等周期结束就能超过淘汰对象。
//
// 刚变热、还没记录过热度的条目不参与淘汰（hotSet.heatOf）：它的热度未知，不是 0。
// 抽到的条目全是这种时不淘汰，最多等一个上报周期，热度记下来之后再比较。
func (c *Cache[V]) evictLocked(s *cacheShard[V], key string, now time.Time) bool {
	cl := c.client
	cur := cl.cycle.Load()
	victim, victimHeat, found, sampled := "", uint64(math.MaxUint64), false, 0
	for k := range s.m { // map 的遍历起点是随机的，取前几个就是随机抽样
		if h, known := cl.hot.heatOf(k, now, cur); known && uint64(h) < victimHeat {
			victim, victimHeat, found = k, uint64(h), true
		}
		if sampled++; sampled == evictionSamples {
			break
		}
	}
	if !found {
		// 目标分片为空（容量按分片数选过，几乎不会发生），或者抽到的条目热度都还未知：拒绝写入。
		return false
	}
	heat := uint64(max(cl.hot.heat(key, now, cur), cl.counter.get(key)))
	if heat == 0 || heat < evictionFactor*victimHeat {
		return false
	}
	delete(s.m, victim)
	c.evictions.Add(1)
	return true
}

// purgeExpiredLocked 删除分片 s 里值已经过期的条目。只比较时间，不查热 key 集合，开销很小。
func (c *Cache[V]) purgeExpiredLocked(s *cacheShard[V], now time.Time) {
	for k, e := range s.m {
		if !now.Before(e.expiresAt) {
			c.removeLocked(s, k)
			c.expired.Add(1)
		}
	}
}

func (c *Cache[V]) removeLocked(s *cacheShard[V], key string) {
	delete(s.m, key)
	c.n.Add(-1)
}

// 以下方法实现 localCache，供 Client 调用。

func (c *Cache[V]) owns(key string) bool { return strings.HasPrefix(key, c.prefix) }

// invalidateKey 删除本地副本，推进 epoch 让进行中的回源放弃写入，并 Forget，
// 让之后的读取发起新的回源，而不是搭上失效之前发出的那一次；再开启禁写窗口。
// 本实例的 Invalidate 和收到 Worker 的失效通知都走这里；调用方随后还会收到自己那条广播，窗口相应延后一点。
func (c *Cache[V]) invalidateKey(key string) {
	s := c.shard(key)
	s.mu.Lock()
	if _, ok := s.m[key]; ok {
		c.removeLocked(s, key)
	}
	s.epoch++
	c.group.Forget(key)
	if c.hold > 0 {
		if s.held == nil {
			s.held = make(map[string]time.Time)
		}
		s.held[key] = time.Now().Add(c.hold)
	}
	s.mu.Unlock()
}

// purge 逐个分片扫描，删除值已经过期、或者 key 已经不是热 key 的条目。每次只锁一个分片。
func (c *Cache[V]) purge(now time.Time) {
	for i := range c.shards {
		s := &c.shards[i]
		s.mu.Lock()
		for k, e := range s.m {
			if !now.Before(e.expiresAt) || !c.client.hot.contains(k, now) {
				c.removeLocked(s, k)
				c.expired.Add(1)
			}
		}
		for k, until := range s.held {
			if !now.Before(until) {
				delete(s.held, k)
			}
		}
		s.mu.Unlock()
	}
}

func (c *Cache[V]) addStats(st *Stats) {
	var hits, misses uint64
	for i := range c.shards {
		hits += c.shards[i].hits.Load()
		misses += c.shards[i].misses.Load()
	}
	bypass := c.bypass.Load()
	st.Gets += hits + misses + bypass
	st.LocalHits += hits
	st.LocalMisses += misses
	st.Loads += c.loads.Load()
	st.LoadErrors += c.loadErrors.Load()
	st.Entries += int(c.n.Load())
	st.Evictions += c.evictions.Load()
	st.Rejections += c.rejections.Load()
	st.Expired += c.expired.Load()
	st.HeldStores += c.held.Load()
}
