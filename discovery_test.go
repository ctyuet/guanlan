package guanlan

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"
)

// chanDiscovery 是测试用的 Discovery：测试往 updates 里放一份列表，它就推送给 SDK。
// closeEarly 关闭后，它会在 ctx 结束之前就关闭推送的 channel，模拟违反约定的实现。
type chanDiscovery struct {
	updates    chan []string
	closeEarly chan struct{}
}

func newChanDiscovery() *chanDiscovery {
	return &chanDiscovery{updates: make(chan []string), closeEarly: make(chan struct{})}
}

func (d *chanDiscovery) Watch(ctx context.Context) <-chan []string {
	out := make(chan []string)
	go func() {
		defer close(out)
		for {
			select {
			case <-ctx.Done():
				return
			case <-d.closeEarly:
				return
			case addrs := <-d.updates:
				select {
				case out <- addrs:
				case <-ctx.Done():
					return
				}
			}
		}
	}()
	return out
}

// push 推送一份列表，并等 SDK 处理完。SDK 在一个协程里依次处理推送；同一份列表再放两次，
// 第三次能被取走时，SDK 已经读走了第二份，也就处理完了第一份（后两份不改变节点集合）。
func (d *chanDiscovery) push(t *testing.T, addrs ...string) {
	t.Helper()
	for range 3 {
		v := addrs
		select {
		case d.updates <- v:
		case <-time.After(3 * time.Second):
			t.Fatal("timed out pushing a worker list")
		}
	}
}

// workerPool 是一组内存连接上的 Worker，按地址拨号。
type workerPool struct {
	workers  map[string]*testWorker // 按 passthrough:/// 之后的名字
	handlers map[string]*countingHandler
}

func newWorkerPool(t *testing.T, names ...string) *workerPool {
	p := &workerPool{workers: map[string]*testWorker{}, handlers: map[string]*countingHandler{}}
	for _, n := range names {
		h := newCountingHandler()
		p.handlers[n] = h
		p.workers[n] = startTestWorkerWith(t, h)
	}
	return p
}

func (p *workerPool) dial(ctx context.Context, addr string) (net.Conn, error) {
	if w, ok := p.workers[addr]; ok {
		return w.dial(ctx, addr)
	}
	return nil, fmt.Errorf("unknown address %q", addr)
}

func bufAddr(name string) string { return "passthrough:///" + name }

func newDiscoveryClient(t *testing.T, p *workerPool, d Discovery) *Client {
	t.Helper()
	c, err := NewClient(WithApp("demo"), WithDiscovery(d), WithLogger(discardLogger),
		withDialOptions(grpc.WithContextDialer(p.dial)),
		withBackoff(backoffConfig{base: 10 * time.Millisecond, max: 100 * time.Millisecond, stableAfter: time.Second}),
		withReportInterval(time.Hour)) // 只靠手动 flush
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

// waitWorkers 等 SDK 连上 names 里的所有 Worker，而且只连着这些：两边都确认连接，
// 其余 Worker 上已经没有这个实例的连接。
func waitWorkers(t *testing.T, p *workerPool, c *Client, names ...string) {
	t.Helper()
	want := map[string]bool{}
	for _, n := range names {
		want[n] = true
	}
	waitFor(t, fmt.Sprintf("client to be connected to exactly %v", names), func() bool {
		if c.connectedWorkers() != len(names) {
			return false
		}
		for n, w := range p.workers {
			if w.hasSession("demo", c.InstanceID()) != want[n] {
				return false
			}
		}
		return true
	})
}

// reportAll 上报 n 个 key 各一次并立即发出，返回这一批里被丢弃的 key 数。
func reportAll(c *Client, round, n int) (dropped uint64) {
	before := c.droppedKeys.Load()
	for i := range n {
		c.Report(fmt.Sprintf("item:%d:%d", round, i))
	}
	c.flush()
	return c.droppedKeys.Load() - before
}

// TestDiscoveryUpdatesWorkers 按节点加入、扩容、下线、清空、恢复的顺序推送列表，
// 验证每一步的连接、路由和 Stats 都跟着变。
func TestDiscoveryUpdatesWorkers(t *testing.T) {
	p := newWorkerPool(t, "a", "b")
	d := newChanDiscovery()
	c := newDiscoveryClient(t, p, d)

	if st := c.Stats(); st.Workers != 0 || st.WorkerChanges != 0 || !st.WorkersChangedAt.IsZero() {
		t.Fatalf("before any list: Stats = %+v, want no workers and no changes", st)
	}
	if dropped := reportAll(c, 0, 10); dropped != 10 {
		t.Fatalf("with no workers, dropped %d of 10 keys, want all", dropped)
	}

	// 只有 a：所有 key 都发给 a。
	d.push(t, bufAddr("a"))
	waitWorkers(t, p, c, "a")
	reportAll(c, 1, 100)
	waitFor(t, "a to receive all keys", func() bool { k, _ := p.handlers["a"].snapshot(); return k == 100 })

	// 扩容到 a、b：两个都连上，key 按哈希环分到两边。地址的顺序和重复不影响结果。
	before := time.Now()
	d.push(t, bufAddr("b"), bufAddr("a"), bufAddr("b"), "")
	waitWorkers(t, p, c, "a", "b")
	st := c.Stats()
	if st.Workers != 2 || st.ConnectedWorkers != 2 || st.WorkerChanges != 2 || st.WorkersChangedAt.Before(before) {
		t.Fatalf("after scaling out: Stats = %+v, want 2 workers, 2 connected, 2 changes, changed after %v", st, before)
	}
	ka, _ := p.handlers["a"].snapshot()
	reportAll(c, 2, 1000)
	waitFor(t, "keys to reach both workers", func() bool {
		a, _ := p.handlers["a"].snapshot()
		b, _ := p.handlers["b"].snapshot()
		return a+b == ka+1000
	})
	if b, _ := p.handlers["b"].snapshot(); b == 0 || b == 1000 {
		t.Fatalf("b received %d of 1000 keys, want a share of them", b)
	}

	// a 下线：SDK 关闭到 a 的连接，所有 key 改发给 b。
	kb, _ := p.handlers["b"].snapshot()
	d.push(t, bufAddr("b"))
	waitWorkers(t, p, c, "b")
	ka, _ = p.handlers["a"].snapshot()
	if dropped := reportAll(c, 3, 100); dropped != 0 {
		t.Fatalf("after a left, dropped %d keys, want 0", dropped)
	}
	waitFor(t, "b to receive all keys", func() bool { k, _ := p.handlers["b"].snapshot(); return k == kb+100 })
	if k, _ := p.handlers["a"].snapshot(); k != ka {
		t.Fatalf("a received %d keys after it left the list", k-ka)
	}

	// 清空：没有 Worker，计数全部丢弃。
	d.push(t)
	waitWorkers(t, p, c)
	if dropped := reportAll(c, 4, 10); dropped != 10 {
		t.Fatalf("with an empty list, dropped %d of 10 keys, want all", dropped)
	}

	// 恢复：重新连上 a。
	d.push(t, bufAddr("a"))
	waitWorkers(t, p, c, "a")
	if st := c.Stats(); st.Workers != 1 || st.WorkerChanges != 5 {
		t.Fatalf("after recovery: Stats = %+v, want 1 worker and 5 changes", st)
	}
}

// TestDiscoveryUnchangedListIsNoop 重复推送同一组节点（顺序不同）不算变化，也不会重建连接。
func TestDiscoveryUnchangedListIsNoop(t *testing.T) {
	p := newWorkerPool(t, "a", "b")
	d := newChanDiscovery()
	c := newDiscoveryClient(t, p, d)

	d.push(t, bufAddr("a"), bufAddr("b"))
	waitWorkers(t, p, c, "a", "b")
	c.mu.Lock()
	conn := c.conns[bufAddr("a")]
	c.mu.Unlock()

	d.push(t, bufAddr("b"), bufAddr("a"))
	if st := c.Stats(); st.WorkerChanges != 1 {
		t.Fatalf("WorkerChanges = %d after pushing the same set again, want 1", st.WorkerChanges)
	}
	c.mu.Lock()
	same := c.conns[bufAddr("a")] == conn
	c.mu.Unlock()
	if !same {
		t.Fatal("connection to a was recreated for an unchanged list")
	}
}

// TestDiscoveryClosedEarlyKeepsWorkers：Discovery 在 Close 之前就关闭了 channel，
// SDK 保留最后一份列表继续上报，Close 时照常关闭所有连接。
func TestDiscoveryClosedEarlyKeepsWorkers(t *testing.T) {
	p := newWorkerPool(t, "a")
	d := newChanDiscovery()
	c := newDiscoveryClient(t, p, d)

	d.push(t, bufAddr("a"))
	waitWorkers(t, p, c, "a")
	close(d.closeEarly)
	time.Sleep(50 * time.Millisecond) // 让 SDK 看到 channel 关闭

	if st := c.Stats(); st.Workers != 1 {
		t.Fatalf("Workers = %d after the discovery channel closed, want 1", st.Workers)
	}
	if dropped := reportAll(c, 0, 10); dropped != 0 {
		t.Fatalf("dropped %d keys after the discovery channel closed, want 0", dropped)
	}
	waitFor(t, "a to receive the keys", func() bool { k, _ := p.handlers["a"].snapshot(); return k == 10 })

	c.Close()
	waitWorkers(t, p, c)
}

// stuckDiscovery 推送一次列表后，ctx 结束也不关闭 channel。
type stuckDiscovery struct{ addrs []string }

func (d stuckDiscovery) Watch(context.Context) <-chan []string {
	ch := make(chan []string, 1)
	ch <- d.addrs
	return ch
}

// TestCloseDoesNotWaitForDiscovery：Discovery 不关闭 channel，Close 也不会被卡住。
func TestCloseDoesNotWaitForDiscovery(t *testing.T) {
	p := newWorkerPool(t, "a")
	c := newDiscoveryClient(t, p, stuckDiscovery{addrs: []string{bufAddr("a")}})
	waitWorkers(t, p, c, "a")

	done := make(chan struct{})
	go func() {
		c.Close()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("Close blocked on a Discovery that never closes its channel")
	}
}
