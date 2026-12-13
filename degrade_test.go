package guanlan

import (
	"fmt"
	"sync/atomic"
	"testing"
	"time"
)

// workerStats 返回 Stats 里地址为 bufAddr(name) 的连接状态。
func workerStats(t *testing.T, st Stats, name string) WorkerStats {
	t.Helper()
	for _, ws := range st.WorkerConns {
		if ws.Addr == bufAddr(name) {
			return ws
		}
	}
	t.Fatalf("no worker %s in %+v", name, st.WorkerConns)
	return WorkerStats{}
}

// keysOwnedBy 返回 n 个归 bufAddr(name) 的 key。
func keysOwnedBy(c *Client, name string, n int) []string {
	var keys []string
	for i := 0; len(keys) < n; i++ {
		k := fmt.Sprintf("item:%d", i)
		if c.ring.Load().Get(k) == bufAddr(name) {
			keys = append(keys, k)
		}
	}
	return keys
}

// TestWorkerReachability：Stats 为每个 Worker 记录连续不可达的时长、累计时长、断开次数，
// 以及因为与它断开而没有上报的 key 数；重连后当前时长归零，累计时长保留。
func TestWorkerReachability(t *testing.T) {
	p := newWorkerPool(t, "a", "b")
	c := newPoolClient(t, p, "a", "b")
	waitWorkers(t, p, c, "a", "b")

	st := c.Stats()
	if len(st.WorkerConns) != 2 || st.LongestDownMs != 0 {
		t.Fatalf("stats while connected: %+v", st)
	}
	for _, ws := range st.WorkerConns {
		if !ws.Connected || ws.DownMs != 0 || !ws.DownSince.IsZero() || ws.Disconnects != 0 || ws.DroppedKeys != 0 {
			t.Fatalf("worker %+v, want connected with nothing dropped", ws)
		}
	}

	p.workers["a"].stop()
	waitWorkers(t, p, c, "b")
	toA, toB := keysOwnedBy(c, "a", 3), keysOwnedBy(c, "b", 2)
	for _, k := range append(toA, toB...) {
		c.Report(k)
	}
	c.flush()
	time.Sleep(100 * time.Millisecond)

	st = c.Stats()
	a, b := workerStats(t, st, "a"), workerStats(t, st, "b")
	if a.Connected || a.DownSince.IsZero() || a.DownMs < 100 || a.Disconnects != 1 || a.DroppedKeys != 3 || a.DroppedMessages != 1 {
		t.Fatalf("stopped worker a: %+v", a)
	}
	if !b.Connected || b.DownMs != 0 || b.DroppedKeys != 0 {
		t.Fatalf("running worker b: %+v", b)
	}
	if st.LongestDownMs != a.DownMs || st.DroppedKeys != 3 || st.ReportedKeys != 2 {
		t.Fatalf("longest down %d (a: %d), dropped keys %d, reported %d; want a's, 3 and 2",
			st.LongestDownMs, a.DownMs, st.DroppedKeys, st.ReportedKeys)
	}
	downFor := a.DownMs

	p.workers["a"].start()
	waitWorkers(t, p, c, "a", "b")
	a = workerStats(t, c.Stats(), "a")
	if !a.Connected || a.DownMs != 0 || !a.DownSince.IsZero() || a.DownTotalMs < downFor || a.Disconnects != 1 || a.DroppedKeys != 3 {
		t.Fatalf("worker a after reconnecting: %+v, want the %d ms outage kept in the total", a, downFor)
	}
	if st := c.Stats(); st.LongestDownMs != 0 {
		t.Fatalf("longest down = %d after every worker reconnected", st.LongestDownMs)
	}
}

// TestAllWorkersDown：Worker 全部不可用时业务照常：Report 不阻塞、计数直接丢弃，非热 key 直接回源，
// 已有的热 key 继续从本地读取，Invalidate 只删本地；Worker 恢复后自动重连、恢复上报。
func TestAllWorkersDown(t *testing.T) {
	p := newWorkerPool(t, "a", "b")
	c := newPoolClient(t, p, "a", "b")
	waitWorkers(t, p, c, "a", "b")
	items := NewCache[string](c, "item")
	c.markHot("item:hot", time.Minute)
	var loads atomic.Int64
	mustGet(t, items, "hot", countingLoad(&loads))

	p.workers["a"].stop()
	p.workers["b"].stop()
	waitFor(t, "the client to lose every connection", func() bool { return c.connectedWorkers() == 0 })

	start := time.Now()
	for i := range 200_000 {
		c.Report(fmt.Sprintf("item:%d", i%5000))
	}
	c.flush()
	if took := time.Since(start); took > 2*time.Second {
		t.Fatalf("reporting 200k keys with every worker down took %v", took)
	}

	before := loads.Load()
	mustGet(t, items, "hot", countingLoad(&loads))
	if loads.Load() != before {
		t.Fatal("a hot key was loaded again while every worker was down; want it served locally")
	}
	mustGet(t, items, "cold", countingLoad(&loads))
	if loads.Load() != before+1 {
		t.Fatal("a cold key was not loaded from the source")
	}
	items.Invalidate("hot") // 发不出去，只计数；本地照样删除，下次读取回源
	if mustGet(t, items, "hot", countingLoad(&loads)); loads.Load() != before+2 {
		t.Fatal("the invalidated hot key was not loaded again")
	}

	st := c.Stats()
	// 5000 个 key，加上停掉之前读过、还没上报的 item:hot。
	if st.ConnectedWorkers != 0 || st.DroppedKeys != 5001 || st.ReportedKeys != 0 || st.InvalidationDrops != 1 || st.LongestDownMs <= 0 {
		t.Fatalf("stats with every worker down: connected %d, dropped keys %d, reported %d, invalidation drops %d, longest down %d",
			st.ConnectedWorkers, st.DroppedKeys, st.ReportedKeys, st.InvalidationDrops, st.LongestDownMs)
	}

	p.workers["a"].start()
	p.workers["b"].start()
	waitWorkers(t, p, c, "a", "b")
	c.Report("item:1")
	c.flush()
	// item:1，加上 Worker 停掉期间、上一次 flush 之后读过的 item:hot 和 item:cold。
	if st := c.Stats(); st.ReportedKeys != 3 || st.LongestDownMs != 0 {
		t.Fatalf("after the workers came back: reported %d, longest down %d", st.ReportedKeys, st.LongestDownMs)
	}
}
