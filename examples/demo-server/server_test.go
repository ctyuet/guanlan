package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"go.uber.org/goleak"
	"google.golang.org/grpc"

	"github.com/ctyuet/guanlan"
	guanlanpb "github.com/ctyuet/guanlan/api/proto"
	"github.com/ctyuet/guanlan/internal/registry"
	"github.com/ctyuet/guanlan/internal/worker"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

var discardLogger = slog.New(slog.DiscardHandler)

// memStore 是内存里的 Redis 替身。fail 为 true 时所有操作都返回错误。
type memStore struct {
	mu   sync.Mutex
	m    map[string][]byte
	fail bool
}

func newMemStore() *memStore { return &memStore{m: make(map[string][]byte)} }

var errStoreDown = errors.New("store down")

func (s *memStore) get(_ context.Context, key string) ([]byte, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fail {
		return nil, false, errStoreDown
	}
	b, ok := s.m[key]
	return b, ok, nil
}

func (s *memStore) set(_ context.Context, key string, val []byte, _ time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fail {
		return errStoreDown
	}
	s.m[key] = val
	return nil
}

func (s *memStore) del(_ context.Context, key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fail {
		return errStoreDown
	}
	delete(s.m, key)
	return nil
}

func newTestServer(st store) *server {
	return &server{
		logger:    discardLogger,
		store:     st,
		db:        newMockDB(100, 0),
		redisTTL:  time.Minute,
		events:    newEventLog(16),
		startedAt: time.Now(),
	}
}

func do(t *testing.T, h http.Handler, method, target, body string) (int, string) {
	t.Helper()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(method, target, strings.NewReader(body)))
	return rec.Code, rec.Body.String()
}

func getItem(t *testing.T, h http.Handler, id int) Item {
	t.Helper()
	code, body := do(t, h, http.MethodGet, fmt.Sprintf("/item/%d", id), "")
	if code != http.StatusOK {
		t.Fatalf("GET /item/%d: %d %s", id, code, body)
	}
	var it Item
	if err := json.Unmarshal([]byte(body), &it); err != nil {
		t.Fatal(err)
	}
	return it
}

func TestParseFlags(t *testing.T) {
	c, err := parseFlags(nil)
	if err != nil || !c.guanlan || !c.evict || c.redisAddr != "127.0.0.1:6379" || len(c.workers) != 1 || c.items != 10_000 {
		t.Fatalf("defaults = %+v, %v", c, err)
	}
	c, err = parseFlags([]string{"-guanlan", "off", "-worker", ""})
	if err != nil || c.guanlan {
		t.Fatalf("-guanlan off = %+v, %v", c, err)
	}
	c, err = parseFlags([]string{"-worker", "a:1, b:2,"})
	if err != nil || fmt.Sprint(c.workers) != "[a:1 b:2]" {
		t.Fatalf("worker list = %v, %v", c.workers, err)
	}
	c, err = parseFlags([]string{"-etcd", "e1:2379,e2:2379", "-etcd-prefix", "/p/"})
	if err != nil || fmt.Sprint(c.etcd) != "[e1:2379 e2:2379]" || len(c.workers) != 0 || c.etcdPfx != "/p/" {
		t.Fatalf("with -etcd: etcd = %v, workers = %v, prefix = %q, err = %v; want etcd only", c.etcd, c.workers, c.etcdPfx, err)
	}
	if _, err := parseFlags([]string{"-etcd", "e1:2379", "-worker", "a:1"}); err == nil {
		t.Error("parseFlags accepted both -etcd and -worker")
	}
	if c, err := parseFlags([]string{"-eviction", "reject"}); err != nil || c.evict {
		t.Fatalf("-eviction reject = %+v, %v", c, err)
	}
	for _, args := range [][]string{{"-guanlan", "yes"}, {"-worker", ""}, {"-items", "0"}, {"-eviction", "lru"}} {
		if _, err := parseFlags(args); err == nil {
			t.Errorf("parseFlags(%q) accepted invalid flags", args)
		}
	}
}

// TestReadThroughRedis：关闭观澜时，第一次读取查 DB 并写回 Redis，之后命中 Redis。
func TestReadThroughRedis(t *testing.T) {
	st := newMemStore()
	s := newTestServer(st)
	h := s.routes()
	if it := getItem(t, h, 1); it.ID != 1 || it.Version != 1 {
		t.Fatalf("first read = %+v", it)
	}
	getItem(t, h, 1)
	if _, ok := st.m[redisKeyPrefix+"1"]; !ok {
		t.Fatal("item was not written back to redis")
	}
	if code, _ := do(t, h, http.MethodGet, "/item/100", ""); code != http.StatusNotFound {
		t.Errorf("GET unknown id = %d, want 404", code)
	}
	if code, _ := do(t, h, http.MethodGet, "/item/abc", ""); code != http.StatusBadRequest {
		t.Errorf("GET non-integer id = %d, want 400", code)
	}
	st2 := s.stats()
	if st2.Layers.DB != 2 || st2.Layers.Redis != 1 || st2.Requests.Get != 4 || st2.Requests.NotFound != 1 || st2.Requests.BadRequest != 1 || st2.SDK != nil {
		t.Fatalf("stats = %+v", st2)
	}
}

func TestRedisDownFallsBackToDB(t *testing.T) {
	st := newMemStore()
	st.fail = true
	s := newTestServer(st)
	if it := getItem(t, s.routes(), 3); it.ID != 3 {
		t.Fatalf("read with redis down = %+v", it)
	}
	if got := s.stats(); got.Layers.DB != 1 || got.RedisErrors != 2 { // 读失败一次，写回失败一次
		t.Fatalf("stats = %+v", got)
	}
}

func TestPutUpdatesAndDeletesRedis(t *testing.T) {
	st := newMemStore()
	s := newTestServer(st)
	h := s.routes()
	getItem(t, h, 5) // 写进 Redis
	code, body := do(t, h, http.MethodPut, "/item/5", `{"name":"新名字","price":999}`)
	if code != http.StatusOK {
		t.Fatalf("PUT: %d %s", code, body)
	}
	if _, ok := st.m[redisKeyPrefix+"5"]; ok {
		t.Fatal("redis key still present after PUT")
	}
	if it := getItem(t, h, 5); it.Version != 2 || it.Name != "新名字" || it.Price != 999 {
		t.Fatalf("read after PUT = %+v", it)
	}
	if code, _ := do(t, h, http.MethodPut, "/item/5", `{bad json`); code != http.StatusBadRequest {
		t.Errorf("PUT with bad JSON = %d, want 400", code)
	}
	if code, _ := do(t, h, http.MethodPut, "/item/500", ""); code != http.StatusNotFound {
		t.Errorf("PUT unknown id = %d, want 404", code)
	}
}

func TestEventLogKeepsNewest(t *testing.T) {
	l := newEventLog(3)
	for i := range 5 {
		typ := guanlan.EventHot
		if i%2 == 1 {
			typ = guanlan.EventRenew
		}
		l.add(guanlan.Event{Type: typ, Key: fmt.Sprintf("item:%d", i)})
	}
	got := l.snapshot("", "")
	var keys []string
	for _, e := range got.Events {
		keys = append(keys, e.Key)
	}
	if got.Total != 5 || got.Capacity != 3 || fmt.Sprint(keys) != "[item:2 item:3 item:4]" {
		t.Fatalf("snapshot = %+v", got)
	}
	if n := len(l.snapshot("", "hot").Events); n != 2 {
		t.Errorf("type filter returned %d events, want 2", n)
	}
	if e := l.snapshot("item:3", "").Events; len(e) != 1 || e[0].Type != guanlan.EventRenew {
		t.Errorf("key filter returned %+v", e)
	}
}

// startWorker 在本机随机端口上启动一个带判热逻辑的 Worker，返回它的地址。
func startWorker(t *testing.T) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	rules := []registry.Rule{{App: "demo", Prefix: "item:", WindowMs: 1000, Threshold: 500, HotTTLMs: 60_000, ValueTTLMs: 10_000}}
	det := worker.NewDetector(rules, discardLogger)
	srv := worker.NewServer(worker.Config{Logger: discardLogger, Handler: det})
	det.SetBroadcast(srv.Broadcast)
	gs := grpc.NewServer(worker.ServerOptions()...)
	guanlanpb.RegisterGuanlanServer(gs, srv)
	go gs.Serve(lis)
	t.Cleanup(func() {
		srv.Close()
		gs.Stop()
	})
	return lis.Addr().String()
}

// TestGuanlanOn 走一遍开启观澜时的完整链路：猛读一个商品，它被判热后改由本地缓存承担；
// 修改之后本地副本失效，下一次读取拿到新版本。
func TestGuanlanOn(t *testing.T) {
	addr := startWorker(t)
	s := newTestServer(newMemStore())
	client, err := guanlan.NewClient(guanlan.WithApp("demo"), guanlan.WithWorkers(addr),
		guanlan.WithLogger(discardLogger), guanlan.WithEventHook(s.events.add))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { client.Close() })
	s.client = client
	s.items = guanlan.NewCache[Item](client, "item")
	h, debug := s.routes(), s.debugRoutes()

	deadline := time.Now().Add(5 * time.Second)
	for s.stats().Layers.Local == 0 {
		if time.Now().After(deadline) {
			t.Fatalf("item 7 never served locally: %+v", s.stats())
		}
		for range 100 {
			getItem(t, h, 7)
		}
		time.Sleep(10 * time.Millisecond)
	}

	_, body := do(t, debug, http.MethodGet, "/debug/events?key=item:7&type=hot", "")
	var ev eventsResponse
	if err := json.Unmarshal([]byte(body), &ev); err != nil || len(ev.Events) != 1 {
		t.Fatalf("/debug/events = %s (%v), want one hot event for item:7", body, err)
	}

	if code, body := do(t, h, http.MethodPut, "/item/7", `{"name":"改过了"}`); code != http.StatusOK {
		t.Fatalf("PUT: %d %s", code, body)
	}
	if it := getItem(t, h, 7); it.Version != 2 || it.Name != "改过了" {
		t.Fatalf("read after PUT = %+v, want the new version", it)
	}

	_, body = do(t, debug, http.MethodGet, "/debug/stats", "")
	for _, field := range []string{`"local": `, `"local_hits": `, `"guanlan": true`} {
		if !strings.Contains(body, field) {
			t.Errorf("/debug/stats has no %s: %s", field, body)
		}
	}
}
