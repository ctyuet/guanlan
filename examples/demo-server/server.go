package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/pprof"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/ctyuet/guanlan"
)

// Item 是商品详情。
type Item struct {
	ID        int64     `json:"id"`
	Name      string    `json:"name"`
	Price     int64     `json:"price"` // 单位：分
	Version   int64     `json:"version"`
	UpdatedAt time.Time `json:"updated_at"`
}

var errNotFound = errors.New("item not found")

// redisKeyPrefix 隔开演示数据和 Redis 里的其他数据。
const redisKeyPrefix = "guanlan-demo:item:"

// mockDB 用内存 map 模拟数据库，每次查询和修改都人为延迟 delay。
type mockDB struct {
	delay time.Duration
	mu    sync.RWMutex
	items map[int64]Item
}

func newMockDB(n int, delay time.Duration) *mockDB {
	db := &mockDB{delay: delay, items: make(map[int64]Item, n)}
	now := time.Now()
	for i := range int64(n) {
		db.items[i] = Item{ID: i, Name: fmt.Sprintf("商品 %d", i), Price: 100 + i%9900, Version: 1, UpdatedAt: now}
	}
	return db
}

func (db *mockDB) wait(ctx context.Context) error {
	if db.delay <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(db.delay)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (db *mockDB) get(ctx context.Context, id int64) (Item, error) {
	if err := db.wait(ctx); err != nil {
		return Item{}, err
	}
	db.mu.RLock()
	defer db.mu.RUnlock()
	it, ok := db.items[id]
	if !ok {
		return Item{}, errNotFound
	}
	return it, nil
}

// update 修改商品：版本号加一，name、price 不为 nil 时一并修改。
func (db *mockDB) update(ctx context.Context, id int64, name *string, price *int64) (Item, error) {
	if err := db.wait(ctx); err != nil {
		return Item{}, err
	}
	db.mu.Lock()
	defer db.mu.Unlock()
	it, ok := db.items[id]
	if !ok {
		return Item{}, errNotFound
	}
	if name != nil {
		it.Name = *name
	}
	if price != nil {
		it.Price = *price
	}
	it.Version++
	it.UpdatedAt = time.Now()
	db.items[id] = it
	return it, nil
}

// store 是 Redis 这一层，测试时换成内存实现。
type store interface {
	get(ctx context.Context, key string) (val []byte, ok bool, err error)
	set(ctx context.Context, key string, val []byte, ttl time.Duration) error
	del(ctx context.Context, key string) error
}

type redisStore struct{ rdb *redis.Client }

func (s redisStore) get(ctx context.Context, key string) ([]byte, bool, error) {
	b, err := s.rdb.Get(ctx, key).Bytes()
	if errors.Is(err, redis.Nil) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	return b, true, nil
}

func (s redisStore) set(ctx context.Context, key string, val []byte, ttl time.Duration) error {
	return s.rdb.Set(ctx, key, val, ttl).Err()
}

func (s redisStore) del(ctx context.Context, key string) error {
	return s.rdb.Del(ctx, key).Err()
}

type server struct {
	logger    *slog.Logger
	store     store
	db        *mockDB
	redisTTL  time.Duration
	client    *guanlan.Client      // -guanlan=off 时为 nil
	items     *guanlan.Cache[Item] // -guanlan=off 时为 nil
	events    *eventLog
	startedAt time.Time

	gets, puts, badRequests, notFound, failures atomic.Uint64
	redisHits, dbReads, redisErrors             atomic.Uint64
}

func (s *server) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /item/{id}", s.getItem)
	mux.HandleFunc("PUT /item/{id}", s.putItem)
	return mux
}

func (s *server) getItem(w http.ResponseWriter, r *http.Request) {
	s.gets.Add(1)
	id, ok := s.parseID(w, r)
	if !ok {
		return
	}
	var it Item
	var err error
	if s.items != nil {
		it, err = s.items.GetOrLoad(r.Context(), strconv.FormatInt(id, 10), func(ctx context.Context) (Item, error) {
			return s.loadItem(ctx, id)
		})
	} else {
		it, err = s.loadItem(r.Context(), id)
	}
	s.reply(w, it, err)
}

// loadItem 是观澜之外的读取路径：先查 Redis，未命中再查 DB 并写回 Redis。
// Redis 出错时直接查 DB，读取不因 Redis 故障而失败。
//
// 这是常见的旁路缓存写法，有一个已知的竞态：读请求从 DB 读到旧值后，如果修改请求恰好在它写回 Redis 之前
// 完成了删除，旧值会留在 Redis 里，直到 -redis-ttl 过期。演示服务不处理这个问题。
func (s *server) loadItem(ctx context.Context, id int64) (Item, error) {
	key := redisKeyPrefix + strconv.FormatInt(id, 10)
	b, ok, err := s.store.get(ctx, key)
	switch {
	case err != nil:
		s.redisErrors.Add(1)
	case ok:
		var it Item
		if json.Unmarshal(b, &it) == nil {
			s.redisHits.Add(1)
			return it, nil
		}
		// 解析失败当作未命中，下面用 DB 的值覆盖它。
	}

	s.dbReads.Add(1)
	it, err := s.db.get(ctx, id)
	if err != nil {
		return Item{}, err
	}
	if b, err := json.Marshal(it); err == nil {
		if err := s.store.set(ctx, key, b, s.redisTTL); err != nil {
			s.redisErrors.Add(1)
		}
	}
	return it, nil
}

func (s *server) putItem(w http.ResponseWriter, r *http.Request) {
	s.puts.Add(1)
	id, ok := s.parseID(w, r)
	if !ok {
		return
	}
	var patch struct {
		Name  *string `json:"name"`
		Price *int64  `json:"price"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&patch); err != nil && !errors.Is(err, io.EOF) {
		s.badRequests.Add(1)
		http.Error(w, "invalid JSON body: "+err.Error(), http.StatusBadRequest)
		return
	}
	it, err := s.db.update(r.Context(), id, patch.Name, patch.Price)
	if err != nil {
		s.reply(w, it, err)
		return
	}
	// 先删 Redis，再让本地副本失效（design.md 4.6 节）。删除失败时 Redis 里的旧值留到 -redis-ttl 过期。
	if err := s.store.del(r.Context(), redisKeyPrefix+strconv.FormatInt(id, 10)); err != nil {
		s.redisErrors.Add(1)
		s.logger.Warn("delete redis key after update", "id", id, "err", err)
	}
	if s.items != nil {
		s.items.Invalidate(strconv.FormatInt(id, 10))
	}
	s.reply(w, it, nil)
}

func (s *server) parseID(w http.ResponseWriter, r *http.Request) (int64, bool) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		s.badRequests.Add(1)
		http.Error(w, "id must be an integer", http.StatusBadRequest)
		return 0, false
	}
	return id, true
}

func (s *server) reply(w http.ResponseWriter, it Item, err error) {
	switch {
	case err == nil:
		writeJSON(w, it)
	case errors.Is(err, errNotFound):
		s.notFound.Add(1)
		http.Error(w, err.Error(), http.StatusNotFound)
	default:
		s.failures.Add(1)
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}

// debugStats 是 /debug/stats 的响应。
type debugStats struct {
	Time      time.Time `json:"time"`
	StartedAt time.Time `json:"started_at"`
	Guanlan   bool      `json:"guanlan"`
	Requests  struct {
		Get        uint64 `json:"get"`
		Put        uint64 `json:"put"`
		BadRequest uint64 `json:"bad_request"`
		NotFound   uint64 `json:"not_found"`
		Failed     uint64 `json:"failed"`
	} `json:"requests"`
	// Layers 是各层承担的读取次数。singleflight 合并的等待者不计入任何一层，
	// 所以三者之和可能小于 GET 请求数。
	Layers struct {
		Local uint64 `json:"local"` // 命中观澜本地缓存
		Redis uint64 `json:"redis"`
		DB    uint64 `json:"db"`
	} `json:"layers"`
	RedisErrors uint64         `json:"redis_errors"`
	SDK         *guanlan.Stats `json:"sdk,omitempty"` // -guanlan=off 时没有
}

func (s *server) stats() debugStats {
	var st debugStats
	st.Time = time.Now()
	st.StartedAt = s.startedAt
	st.Guanlan = s.client != nil
	st.Requests.Get = s.gets.Load()
	st.Requests.Put = s.puts.Load()
	st.Requests.BadRequest = s.badRequests.Load()
	st.Requests.NotFound = s.notFound.Load()
	st.Requests.Failed = s.failures.Load()
	st.Layers.Redis = s.redisHits.Load()
	st.Layers.DB = s.dbReads.Load()
	st.RedisErrors = s.redisErrors.Load()
	if s.client != nil {
		sdk := s.client.Stats()
		st.SDK = &sdk
		st.Layers.Local = sdk.LocalHits
	}
	return st
}

func (s *server) debugRoutes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /debug/stats", func(w http.ResponseWriter, r *http.Request) {
		writeDebugJSON(w, s.stats())
	})
	mux.HandleFunc("GET /debug/events", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		writeDebugJSON(w, s.events.snapshot(q.Get("key"), q.Get("type")))
	})
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	return mux
}

// writeJSON 输出紧凑的 JSON，用于业务接口：压测时每个请求都要序列化一次，不加缩进。
func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v) // 写失败只可能是客户端断开
}

// writeDebugJSON 输出带缩进的 JSON，用于调试接口，方便人直接看。
func writeDebugJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	_ = enc.Encode(v)
}
