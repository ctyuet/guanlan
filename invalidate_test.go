package guanlan

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
)

// newPoolClient 创建一个连着 pool 里全部 Worker 的 Client（固定地址列表）。
func newPoolClient(t *testing.T, p *workerPool, names ...string) *Client {
	t.Helper()
	var addrs []string
	for _, n := range names {
		addrs = append(addrs, bufAddr(n))
	}
	c, err := NewClient(WithApp("demo"), WithWorkers(addrs...), WithLogger(discardLogger),
		withDialOptions(grpc.WithContextDialer(p.dial)),
		withBackoff(backoffConfig{base: 10 * time.Millisecond, max: 100 * time.Millisecond, stableAfter: time.Second}),
		withReportInterval(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

// TestInvalidateReachesOtherInstances：A 调用 Invalidate，失效消息发给 key 的归属 Worker，
// 由它广播给 A 和 B；B 丢掉本地副本。归属 Worker 停掉之后改发给另一个 Worker；全部停掉时只计数。
func TestInvalidateReachesOtherInstances(t *testing.T) {
	p := newWorkerPool(t, "a", "b")
	ca := newPoolClient(t, p, "a", "b")
	cb := newPoolClient(t, p, "a", "b")
	waitWorkers(t, p, ca, "a", "b")
	waitWorkers(t, p, cb, "a", "b")

	itemsA := NewCache[string](ca, "item")
	itemsB := NewCache[string](cb, "item")
	const key = "item:1"
	ca.markHot(key, time.Minute)
	cb.markHot(key, time.Minute)
	var loadsB atomic.Int64
	if v := mustGet(t, itemsB, "1", countingLoad(&loadsB)); v != "v1" {
		t.Fatalf("B's first read = %q", v)
	}

	owner := strings.TrimPrefix(ca.ring.Load().Get(key), "passthrough:///")
	other := map[string]string{"a": "b", "b": "a"}[owner]

	itemsA.Invalidate("1")
	waitFor(t, "both instances to receive the evict", func() bool {
		return ca.Stats().Evicts == 1 && cb.Stats().Evicts == 1
	})
	if v := mustGet(t, itemsB, "1", countingLoad(&loadsB)); v != "v2" {
		t.Fatalf("B's read after A invalidated = %q, want a reload v2", v)
	}
	if got := p.workers[owner].server().Stats().Invalidations; got != 1 {
		t.Fatalf("owner %s got %d invalidations, want 1", owner, got)
	}
	if got := p.workers[other].server().Stats().Invalidations; got != 0 {
		t.Fatalf("non-owner %s got %d invalidations, want 0", other, got)
	}

	// 归属 Worker 停掉：A 改发给另一个 Worker，B 仍然收到。
	p.workers[owner].stop()
	waitWorkers(t, p, ca, other)
	waitWorkers(t, p, cb, other)
	itemsA.Invalidate("1")
	waitFor(t, "B to receive the evict through the other worker", func() bool { return cb.Stats().Evicts == 2 })
	if got := p.workers[other].server().Stats().Invalidations; got != 1 {
		t.Fatalf("fallback %s got %d invalidations, want 1", other, got)
	}

	// 全部停掉：发不出去，只计数；本实例照样失效。
	p.workers[other].stop()
	waitFor(t, "A to lose all connections", func() bool { return ca.connectedWorkers() == 0 })
	itemsA.Invalidate("1")
	if st := ca.Stats(); st.Invalidations != 2 || st.InvalidationDrops != 1 {
		t.Fatalf("Invalidations = %d, InvalidationDrops = %d, want 2 and 1", st.Invalidations, st.InvalidationDrops)
	}
}

// TestSendInvalidate：断开、关闭中或队列满时拒绝，由调用方改发给别的 Worker；
// 被强制关闭时，队列里还没发出的算作失败。
func TestSendInvalidate(t *testing.T) {
	var failed atomic.Uint64
	ctx, cancel := context.WithCancel(context.Background())
	wc := &workerConn{invq: make(chan string, 1), invFailed: &failed, invDone: make(chan struct{}), closing: make(chan struct{})}
	if wc.sendInvalidate("a") {
		t.Fatal("sendInvalidate succeeded while disconnected")
	}
	wc.connected.Store(true)
	if !wc.sendInvalidate("b") {
		t.Fatal("sendInvalidate failed with room in the queue")
	}
	if wc.sendInvalidate("c") {
		t.Fatal("sendInvalidate succeeded with a full queue")
	}
	cancel() // 还没启动 invalidateLoop：它一启动就看到 ctx 已取消，把 b 算作失败
	wc.invalidateLoop(ctx)
	if got := failed.Load(); got != 1 {
		t.Fatalf("failed = %d, want 1", got)
	}
	close(wc.closing)
	if wc.sendInvalidate("d") {
		t.Fatal("sendInvalidate succeeded while closing")
	}
}
