package guanlan

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	guanlanpb "github.com/ctyuet/guanlan/api/proto"
	"github.com/ctyuet/guanlan/internal/hashring"
)

// newBareClient 返回一个不连 Worker、没有后台协程的 Client，用来单独测试本地缓存和热度记录。
func newBareClient() *Client {
	c := &Client{hot: newHotSet(), counter: newCounter()}
	c.ring.Store(hashring.New(nil, 0))
	return c
}

// markHot 把 key 记成热 key，热 key 状态一小时内不过期。
func (c *Client) markHot(key string, valueTTL time.Duration) {
	c.hot.put(key, time.Hour, valueTTL, time.Now())
}

// countingLoad 返回一个回源函数，每次调用返回 "v<次数>"，并记录调用次数。
func countingLoad(n *atomic.Int64) func(context.Context) (string, error) {
	return func(context.Context) (string, error) {
		return fmt.Sprintf("v%d", n.Add(1)), nil
	}
}

func mustGet(t *testing.T, c *Cache[string], id string, load func(context.Context) (string, error)) string {
	t.Helper()
	v, err := c.GetOrLoad(context.Background(), id, load)
	if err != nil {
		t.Fatalf("GetOrLoad(%q): %v", id, err)
	}
	return v
}

func TestNumCacheShards(t *testing.T) {
	for _, tc := range []struct{ capacity, want int }{
		{1, 1}, {63, 1}, {64, 2}, {127, 2}, {128, 4}, {512, 16}, {DefaultCapacity, 16},
	} {
		if got := numCacheShards(tc.capacity); got != tc.want {
			t.Errorf("numCacheShards(%d) = %d, want %d", tc.capacity, got, tc.want)
		}
	}
}

func TestCacheColdKeyBypassesLocal(t *testing.T) {
	cl := newBareClient()
	c := NewCache[string](cl, "item")
	var loads atomic.Int64
	mustGet(t, c, "1", countingLoad(&loads))
	mustGet(t, c, "1", countingLoad(&loads))

	if loads.Load() != 2 {
		t.Fatalf("cold key loaded %d times, want 2", loads.Load())
	}
	if n := cl.counter.get("item:1"); n != 2 {
		t.Fatalf("GetOrLoad reported item:1 %d times, want 2 (namespace must be the key prefix)", n)
	}
	st := cl.Stats()
	if st.Gets != 2 || st.Loads != 2 || st.LocalHits != 0 || st.LocalMisses != 0 || st.Entries != 0 {
		t.Fatalf("stats = %+v", st)
	}
}

func TestCacheHotKeyServedLocally(t *testing.T) {
	cl := newBareClient()
	c := NewCache[string](cl, "item")
	cl.markHot("item:1", time.Minute)
	var loads atomic.Int64
	if v := mustGet(t, c, "1", countingLoad(&loads)); v != "v1" {
		t.Fatalf("first read = %q", v)
	}
	if v := mustGet(t, c, "1", countingLoad(&loads)); v != "v1" {
		t.Fatalf("second read = %q, want the cached v1", v)
	}
	st := cl.Stats()
	if st.Gets != 2 || st.LocalHits != 1 || st.LocalMisses != 1 || st.Loads != 1 || st.Entries != 1 {
		t.Fatalf("stats = %+v", st)
	}
}

// TestValueTTLNotExtendedByRenewal：热 key 续期不延长本地值的有效期。
func TestValueTTLNotExtendedByRenewal(t *testing.T) {
	cl := newBareClient()
	c := NewCache[string](cl, "item")
	cl.markHot("item:1", 30*time.Millisecond)
	var loads atomic.Int64
	mustGet(t, c, "1", countingLoad(&loads))

	time.Sleep(15 * time.Millisecond)
	cl.markHot("item:1", 30*time.Millisecond) // 续期
	time.Sleep(25 * time.Millisecond)         // 距写入已超过 30ms

	if v := mustGet(t, c, "1", countingLoad(&loads)); v != "v2" {
		t.Fatalf("read after value_ttl = %q, want a fresh v2", v)
	}
	if st := cl.Stats(); st.Expired != 1 || st.Entries != 1 {
		t.Fatalf("stats = %+v, want 1 lazily expired entry replaced by the reload", st)
	}
}

func TestCacheSingleflight(t *testing.T) {
	cl := newBareClient()
	c := NewCache[string](cl, "item")
	cl.markHot("item:1", time.Minute)

	release := make(chan struct{})
	var loads atomic.Int64
	load := func(context.Context) (string, error) {
		loads.Add(1)
		<-release
		return "v", nil
	}
	const n = 50
	var wg sync.WaitGroup
	errs := make(chan error, n)
	for range n {
		wg.Go(func() {
			v, err := c.GetOrLoad(context.Background(), "1", load)
			if err == nil && v != "v" {
				err = fmt.Errorf("got %q", v)
			}
			errs <- err
		})
	}
	waitFor(t, "all readers to miss", func() bool { return cl.Stats().LocalMisses == n })
	close(release)
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if loads.Load() != 1 {
		t.Fatalf("load called %d times for %d concurrent readers, want 1", loads.Load(), n)
	}
}

// TestWaiterCancelDoesNotCancelLoad：调用方取消只让它自己先返回，回源继续进行，结果照常写入本地。
func TestWaiterCancelDoesNotCancelLoad(t *testing.T) {
	cl := newBareClient()
	c := NewCache[string](cl, "item")
	cl.markHot("item:1", time.Minute)

	release := make(chan struct{})
	loadErr := make(chan error, 1)
	load := func(ctx context.Context) (string, error) {
		<-release
		loadErr <- ctx.Err()
		return "v", nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := c.GetOrLoad(ctx, "1", load); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("GetOrLoad with expired ctx: err = %v, want DeadlineExceeded", err)
	}
	close(release)
	if err := <-loadErr; err != nil {
		t.Fatalf("load ctx was cancelled with the first caller: %v", err)
	}
	waitFor(t, "the load result to be stored", func() bool { return cl.Stats().Entries == 1 })
	if v := mustGet(t, c, "1", nil); v != "v" { // 命中本地，不会调用 nil 回源函数
		t.Fatalf("read after load = %q", v)
	}
}

func TestLoadTimeout(t *testing.T) {
	cl := newBareClient()
	c := NewCache[string](cl, "item", WithLoadTimeout(20*time.Millisecond))
	cl.markHot("item:1", time.Minute)
	load := func(ctx context.Context) (string, error) {
		<-ctx.Done()
		return "", ctx.Err()
	}
	if _, err := c.GetOrLoad(context.Background(), "1", load); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want DeadlineExceeded from the load timeout", err)
	}
	if st := cl.Stats(); st.LoadErrors != 1 || st.Entries != 0 {
		t.Fatalf("stats = %+v", st)
	}
}

func TestLoadErrorNotCached(t *testing.T) {
	cl := newBareClient()
	c := NewCache[string](cl, "item")
	cl.markHot("item:1", time.Minute)
	boom := errors.New("boom")
	if _, err := c.GetOrLoad(context.Background(), "1", func(context.Context) (string, error) { return "", boom }); !errors.Is(err, boom) {
		t.Fatalf("err = %v, want boom", err)
	}
	var loads atomic.Int64
	if v := mustGet(t, c, "1", countingLoad(&loads)); v != "v1" {
		t.Fatalf("read after failed load = %q", v)
	}
}

// TestInterfaceValueNil：V 是接口类型时，回源返回 nil 不会让类型断言 panic。
func TestInterfaceValueNil(t *testing.T) {
	cl := newBareClient()
	c := NewCache[error](cl, "item")
	cl.markHot("item:1", time.Minute)
	v, err := c.GetOrLoad(context.Background(), "1", func(context.Context) (error, error) { return nil, nil })
	if v != nil || err != nil {
		t.Fatalf("got (%v, %v), want (nil, nil)", v, err)
	}
}

func TestInvalidate(t *testing.T) {
	cl := newBareClient()
	c := NewCache[string](cl, "item")
	cl.markHot("item:1", time.Minute)
	var loads atomic.Int64
	mustGet(t, c, "1", countingLoad(&loads))
	c.Invalidate("1")
	if v := mustGet(t, c, "1", countingLoad(&loads)); v != "v2" {
		t.Fatalf("read after Invalidate = %q, want a fresh v2", v)
	}
}

// TestInvalidateDuringLoad：失效之前发出的回源，结果不写入本地；失效之后的读取发起新的回源，不搭旧的那次。
// 关掉禁写窗口，单独检查 epoch：失效之后那次回源的结果要能写入本地。
func TestInvalidateDuringLoad(t *testing.T) {
	cl := newBareClient()
	c := NewCache[string](cl, "item", WithInvalidationHold(0))
	cl.markHot("item:1", time.Minute)

	release := make(chan struct{})
	started := make(chan struct{})
	oldLoad := func(context.Context) (string, error) {
		close(started)
		<-release
		return "old", nil
	}
	got := make(chan string)
	go func() {
		v, _ := c.GetOrLoad(context.Background(), "1", oldLoad)
		got <- v
	}()
	<-started
	c.Invalidate("1")

	if v := mustGet(t, c, "1", func(context.Context) (string, error) { return "new", nil }); v != "new" {
		t.Fatalf("read after Invalidate joined the stale load: got %q", v)
	}
	close(release)
	if v := <-got; v != "old" {
		t.Fatalf("the caller that started before Invalidate got %q, want old", v)
	}
	// 本地是失效之后那次回源写入的 new，旧回源的结果没有覆盖它。
	if v := mustGet(t, c, "1", nil); v != "new" {
		t.Fatalf("local value = %q, want new", v)
	}
}

// TestInvalidationHold：失效之后的禁写窗口内，回源结果只返回、不写入本地；窗口过后恢复写入。
// 本实例的 Invalidate 和 Worker 的失效通知都会开启窗口，过期的窗口由 purge 清理。
func TestInvalidationHold(t *testing.T) {
	cl := newBareClient()
	c := NewCache[string](cl, "item", WithInvalidationHold(100*time.Millisecond))
	cl.markHot("item:1", time.Minute)
	cl.markHot("item:2", time.Minute)
	var loads atomic.Int64
	mustGet(t, c, "1", countingLoad(&loads)) // v1 写入本地

	c.Invalidate("1")
	for _, want := range []string{"v2", "v3"} { // 窗口内每次读取都回源，结果不写入
		if v := mustGet(t, c, "1", countingLoad(&loads)); v != want {
			t.Fatalf("read inside the hold = %q, want %q", v, want)
		}
	}
	if st := cl.Stats(); st.HeldStores != 2 || st.Entries != 0 {
		t.Fatalf("HeldStores = %d, Entries = %d, want 2 and 0", st.HeldStores, st.Entries)
	}

	time.Sleep(120 * time.Millisecond)
	if v := mustGet(t, c, "1", countingLoad(&loads)); v != "v4" {
		t.Fatalf("first read after the hold = %q, want v4", v)
	}
	if v := mustGet(t, c, "1", countingLoad(&loads)); v != "v4" {
		t.Fatalf("second read after the hold = %q, want the local v4", v)
	}

	// 失效通知同样开启窗口；窗口过后没人再读，purge 把它清掉。
	cl.handleServerMessage("w1", &ServerMessage{Body: &guanlanpb.ServerMessage_Evict{Evict: &guanlanpb.Evict{Key: "item:2"}}})
	mustGet(t, c, "2", countingLoad(&loads))
	if st := cl.Stats(); st.HeldStores != 3 || st.Evicts != 1 {
		t.Fatalf("HeldStores = %d, Evicts = %d, want 3 and 1", st.HeldStores, st.Evicts)
	}
	c.purge(time.Now().Add(time.Second))
	for i := range c.shards {
		if n := len(c.shards[i].held); n != 0 {
			t.Fatalf("shard %d still holds %d keys after purge", i, n)
		}
	}
}

func TestEvictFromWorkerDropsLocalCopy(t *testing.T) {
	cl := newBareClient()
	var events []Event
	cl.opts.eventHook = func(e Event) {
		if e.Type != EventStore { // 写入本地的事件由 TestStoreEvent 检查
			events = append(events, e)
		}
	}
	items := NewCache[string](cl, "item")
	users := NewCache[string](cl, "user")
	cl.markHot("item:1", time.Minute)
	cl.markHot("user:1", time.Minute)
	var loads atomic.Int64
	mustGet(t, items, "1", countingLoad(&loads))
	mustGet(t, users, "1", countingLoad(&loads))

	cl.handleServerMessage("w1", &ServerMessage{Body: &guanlanpb.ServerMessage_Evict{Evict: &guanlanpb.Evict{Key: "item:1"}}})

	if v := mustGet(t, items, "1", countingLoad(&loads)); v != "v3" {
		t.Fatalf("item:1 after Evict = %q, want a reload", v)
	}
	if v := mustGet(t, users, "1", countingLoad(&loads)); v != "v2" {
		t.Fatalf("user:1 = %q, want the untouched local v2", v)
	}
	if len(events) != 1 || events[0].Type != EventEvict || events[0].Key != "item:1" {
		t.Fatalf("events = %v", events)
	}
}

// fill 把 keys 依次标成热 key 并读进本地缓存。
func fill(t *testing.T, cl *Client, c *Cache[string], valueTTL time.Duration, ids ...string) {
	t.Helper()
	for _, id := range ids {
		cl.markHot("item:"+id, valueTTL)
		mustGet(t, c, id, func(context.Context) (string, error) { return id, nil })
	}
}

// setHeat 模拟上报协程结束了一个周期：把 heats 作为这个周期的访问次数写进热 key 条目。
func setHeat(cl *Client, heats map[string]uint32) {
	cycle := cl.cycle.Load() + 1
	cl.hot.recordHeat([]map[string]uint32{heats}, cycle)
	cl.cycle.Store(cycle)
}

func TestFullCacheEvictsColdestSample(t *testing.T) {
	cl := newBareClient()
	c := NewCache[string](cl, "item", WithCapacity(3)) // 一个分片，抽样覆盖全部条目
	fill(t, cl, c, time.Minute, "a", "b", "c")
	setHeat(cl, map[string]uint32{"item:a": 50, "item:b": 100, "item:c": 100})

	// 新 key d 只有本周期的 1 次访问，远不到最冷条目（50）的两倍：拒绝写入。
	fill(t, cl, c, time.Minute, "d")
	if st := cl.Stats(); st.Rejections != 1 || st.Evictions != 0 || st.Entries != 3 {
		t.Fatalf("after cold newcomer: stats = %+v", st)
	}

	// 新 key e 上一周期 100 次：正好是 a 的两倍，淘汰 a。
	cl.markHot("item:e", time.Minute)
	cl.hot.recordHeat([]map[string]uint32{{"item:e": 100}}, cl.cycle.Load())
	fill(t, cl, c, time.Minute, "e")
	if st := cl.Stats(); st.Evictions != 1 || st.Entries != 3 {
		t.Fatalf("after hot newcomer: stats = %+v", st)
	}
	var loads atomic.Int64
	mustGet(t, c, "a", countingLoad(&loads))
	mustGet(t, c, "b", countingLoad(&loads))
	if loads.Load() != 1 {
		t.Fatalf("a should have been evicted and b kept; loads = %d", loads.Load())
	}
}

// TestBurstingKeyEntersFullCache：缓存被刚过阈值的 key 占满后，一个本周期内访问暴涨的 key
// 不用等周期结束，凭实时计数就能进入本地缓存。
func TestBurstingKeyEntersFullCache(t *testing.T) {
	cl := newBareClient()
	c := NewCache[string](cl, "item", WithCapacity(3))
	fill(t, cl, c, time.Minute, "a", "b", "c")
	setHeat(cl, map[string]uint32{"item:a": 10, "item:b": 10, "item:c": 10})

	cl.markHot("item:flash", time.Minute)
	for range 30 {
		cl.Report("item:flash")
	}
	fill(t, cl, c, time.Minute, "flash")
	if st := cl.Stats(); st.Evictions != 1 || st.Rejections != 0 {
		t.Fatalf("stats = %+v, want the bursting key admitted", st)
	}
}

// TestStaleHeatCountsAsZero：上一周期没有访问的条目热度按 0 计，任何有访问的新 key 都能替换它。
func TestStaleHeatCountsAsZero(t *testing.T) {
	cl := newBareClient()
	c := NewCache[string](cl, "item", WithCapacity(1))
	fill(t, cl, c, time.Minute, "a")
	setHeat(cl, map[string]uint32{"item:a": 1000})
	setHeat(cl, nil) // 又过了一个周期，a 没有被访问

	fill(t, cl, c, time.Minute, "b")
	if st := cl.Stats(); st.Evictions != 1 {
		t.Fatalf("stats = %+v, want a (stale heat) evicted", st)
	}
}

// TestFullCachePurgesExpiredFirst：缓存满时先删目标分片里过期的值，有空位就不淘汰。
func TestFullCachePurgesExpiredFirst(t *testing.T) {
	cl := newBareClient()
	c := NewCache[string](cl, "item", WithCapacity(2))
	fill(t, cl, c, 10*time.Millisecond, "a", "b")
	time.Sleep(20 * time.Millisecond)
	fill(t, cl, c, time.Minute, "c")
	if st := cl.Stats(); st.Expired != 2 || st.Evictions != 0 || st.Rejections != 0 || st.Entries != 1 {
		t.Fatalf("stats = %+v", st)
	}
}

func TestCapacityNeverExceeded(t *testing.T) {
	cl := newBareClient()
	const capacity = 64
	c := NewCache[string](cl, "item", WithCapacity(capacity))
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Go(func() {
			for i := range 200 {
				id := fmt.Sprintf("%d-%d", g, i)
				cl.markHot("item:"+id, time.Minute)
				for range i % 7 { // 热度参差不齐，有淘汰也有拒绝
					cl.Report("item:" + id)
				}
				c.GetOrLoad(context.Background(), id, func(context.Context) (string, error) { return id, nil })
			}
		})
	}
	wg.Wait()

	total := 0
	for i := range c.shards {
		total += len(c.shards[i].m)
	}
	st := cl.Stats()
	if st.Entries != total || total > capacity {
		t.Fatalf("Entries = %d, entries in shards = %d, capacity %d", st.Entries, total, capacity)
	}
	t.Logf("entries %d, evictions %d, rejections %d", total, st.Evictions, st.Rejections)
}

func TestHeatAt(t *testing.T) {
	for _, tc := range []struct {
		tag, cur, want uint32
	}{
		{tag: 5, cur: 5, want: 7},          // 刚结束的周期
		{tag: 6, cur: 5, want: 7},          // 上报协程正在写入、还没推进 cur 的周期
		{tag: 4, cur: 5, want: 0},          // 上一周期没有访问
		{tag: 0, cur: ^uint32(0), want: 7}, // 周期编号回绕
	} {
		if got := heatAt(packHeat(tc.tag, 7), tc.cur); got != tc.want {
			t.Errorf("heatAt(tag %d, cur %d) = %d, want %d", tc.tag, tc.cur, got, tc.want)
		}
	}
}

// TestFlushRecordsHeat：上报协程换表后，把热 key 的访问次数写进热 key 条目；非热 key 不记。
func TestFlushRecordsHeat(t *testing.T) {
	cl := newBareClient()
	cl.markHot("item:hot", time.Minute)
	for range 7 {
		cl.Report("item:hot")
		cl.Report("item:cold")
	}
	cl.flush()
	now := time.Now()
	if h := cl.hot.heat("item:hot", now, cl.cycle.Load()); h != 7 {
		t.Fatalf("heat after flush = %d, want 7", h)
	}
	if cl.hot.len() != 1 {
		t.Fatalf("hot set has %d entries, want only item:hot", cl.hot.len())
	}
	cl.flush() // 一个没有访问的周期
	if h := cl.hot.heat("item:hot", now, cl.cycle.Load()); h != 0 {
		t.Fatalf("heat after an idle cycle = %d, want 0", h)
	}
}

// TestCleanRemovesCooledKeys：后台清理删除到期的热 key 和它的本地值，并发出到期事件。
func TestCleanRemovesCooledKeys(t *testing.T) {
	cl := newBareClient()
	var events []Event
	cl.opts.eventHook = func(e Event) {
		if e.Type != EventStore { // 写入本地的事件由 TestStoreEvent 检查
			events = append(events, e)
		}
	}
	c := NewCache[string](cl, "item")
	now := time.Now()
	cl.hot.put("item:1", 10*time.Second, time.Minute, now) // 热 key 状态先于本地值到期
	mustGet(t, c, "1", func(context.Context) (string, error) { return "v", nil })
	cl.markHot("item:2", time.Minute)
	mustGet(t, c, "2", func(context.Context) (string, error) { return "v", nil })

	cl.clean(now.Add(20 * time.Second)) // 在 item:1 的热 key 到期之后、本地值到期之前

	st := cl.Stats()
	if st.HotKeys != 1 || st.Entries != 1 || st.Expired != 1 {
		t.Fatalf("stats = %+v, want only item:2 left", st)
	}
	if len(events) != 1 || events[0].Type != EventExpire || events[0].Key != "item:1" || !events[0].Time.Equal(now.Add(10*time.Second)) {
		t.Fatalf("events = %v", events)
	}
}

func TestHotAndRenewEvents(t *testing.T) {
	cl := newBareClient()
	var events []Event
	cl.opts.eventHook = func(e Event) { events = append(events, e) }
	push := func(ttlMs uint32) {
		cl.handleServerMessage("w1", &ServerMessage{Body: &guanlanpb.ServerMessage_Hot{Hot: &guanlanpb.HotKeyBatch{
			Keys: []*guanlanpb.HotKey{{Key: "item:1", TtlMs: ttlMs, ValueTtlMs: 1000}},
		}}})
	}
	push(60_000)
	push(60_000)
	push(1) // 续期成 1ms 后到期
	time.Sleep(5 * time.Millisecond)
	push(60_000) // 已经到期：重新变热
	var got []EventType
	for _, e := range events {
		got = append(got, e.Type)
	}
	if fmt.Sprint(got) != "[hot renew renew hot]" {
		t.Fatalf("event types = %v", got)
	}
}

// TestGetOrLoadWithWorker 是端到端的验证：猛打一个 key，它被判热后改从本地读取，期间 SDK 发出判热事件。
func TestGetOrLoadWithWorker(t *testing.T) {
	w, _ := startDetectorWorker(t)
	hot := make(chan Event, 16)
	cl := newTestClient(t, w, withReportInterval(50*time.Millisecond), WithEventHook(func(e Event) {
		select {
		case hot <- e:
		default:
		}
	}))
	waitConnected(t, w, cl)
	c := NewCache[string](cl, "item")

	var loads atomic.Int64
	waitFor(t, "item:42 to be served locally", func() bool {
		for range 100 {
			mustGet(t, c, "42", countingLoad(&loads))
		}
		return cl.Stats().LocalHits > 0
	})
	if e := <-hot; e.Type != EventHot || e.Key != "item:42" {
		t.Fatalf("first event = %+v, want hot item:42", e)
	}
	st := cl.Stats()
	if st.ReportBatches == 0 || st.ReportedKeys == 0 || st.HotKeys != 1 || st.Entries != 1 {
		t.Fatalf("stats = %+v", st)
	}
	t.Logf("loads before item:42 became local: %d, stats %+v", loads.Load(), st)
}

func BenchmarkGetOrLoadHit(b *testing.B) {
	cl := newBareClient()
	c := NewCache[string](cl, "item")
	cl.markHot("item:42", time.Hour)
	load := func(context.Context) (string, error) { return "v", nil }
	c.GetOrLoad(context.Background(), "42", load)
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		ctx := context.Background()
		for pb.Next() {
			c.GetOrLoad(ctx, "42", load)
		}
	})
}

// TestWithoutEvictionRejects：一律拒绝时，再热的新 key 也进不来，要等已有条目的值过期腾出位置；被拒绝时没有 EventStore。
func TestWithoutEvictionRejects(t *testing.T) {
	cl := newBareClient()
	var mu sync.Mutex
	stores := map[string]int{}
	cl.opts.eventHook = func(e Event) {
		if e.Type == EventStore {
			mu.Lock()
			stores[e.Key]++
			mu.Unlock()
		}
	}
	c := NewCache[string](cl, "item", WithCapacity(3), WithoutEviction())
	fill(t, cl, c, 30*time.Millisecond, "a", "b", "c")
	setHeat(cl, map[string]uint32{"item:a": 1, "item:b": 1, "item:c": 1})

	cl.markHot("item:flash", time.Minute)
	for range 1000 {
		cl.Report("item:flash") // 按热度早该替换掉别人
	}
	fill(t, cl, c, time.Minute, "flash")
	if st := cl.Stats(); st.Rejections != 1 || st.Evictions != 0 || st.Entries != 3 {
		t.Fatalf("stats = %+v, want the newcomer rejected without eviction", st)
	}
	mu.Lock()
	if stores["item:flash"] != 0 || stores["item:a"] != 1 {
		t.Fatalf("store events = %v, want one per filler and none for the rejected key", stores)
	}
	mu.Unlock()

	time.Sleep(40 * time.Millisecond) // a、b、c 的值过期
	fill(t, cl, c, time.Minute, "flash")
	if st := cl.Stats(); st.Evictions != 0 || st.Expired != 3 || st.Entries != 1 {
		t.Fatalf("stats = %+v, want flash admitted after the expired values were purged", st)
	}
	mu.Lock()
	defer mu.Unlock()
	if stores["item:flash"] != 1 {
		t.Fatalf("store events for flash = %d, want 1", stores["item:flash"])
	}
}

// TestStoreEvent：回源后写入本地发出 EventStore；命中本地不发；值到期后重新写入再发一次。
func TestStoreEvent(t *testing.T) {
	cl := newBareClient()
	var mu sync.Mutex
	var events []Event
	cl.opts.eventHook = func(e Event) {
		mu.Lock()
		events = append(events, e)
		mu.Unlock()
	}
	c := NewCache[string](cl, "item")
	cl.markHot("item:1", 20*time.Millisecond)
	var loads atomic.Int64
	mustGet(t, c, "1", countingLoad(&loads))
	mustGet(t, c, "1", countingLoad(&loads)) // 命中本地
	time.Sleep(30 * time.Millisecond)
	mustGet(t, c, "1", countingLoad(&loads)) // 值到期，重新写入

	mu.Lock()
	defer mu.Unlock()
	if len(events) != 2 || events[0].Type != EventStore || events[0].Key != "item:1" || events[1].Type != EventStore {
		t.Fatalf("events = %v, want two store events for item:1", events)
	}
	if loads.Load() != 2 {
		t.Fatalf("loads = %d, want 2", loads.Load())
	}
}

// TestNewlyHotEntriesNotEvicted：一批 key 同时变热、缓存装不下时，还没记录过热度的条目热度未知，
// 不能当作 0 互相淘汰；热度记下来之后，按热度比较照常进行。
func TestNewlyHotEntriesNotEvicted(t *testing.T) {
	cl := newBareClient()
	c := NewCache[string](cl, "item", WithCapacity(3))
	fill(t, cl, c, time.Minute, "a", "b", "c") // 刚变热，还没经过一次上报，热度未知

	cl.markHot("item:d", time.Minute)
	for range 5 {
		cl.Report("item:d")
	}
	fill(t, cl, c, time.Minute, "d")
	if st := cl.Stats(); st.Evictions != 0 || st.Rejections != 1 {
		t.Fatalf("stats = %+v, want d rejected instead of evicting an entry whose heat is unknown", st)
	}

	// 一个周期之后热度记下来了：a 只有 1 次，d 有 10 次，可以替换。
	setHeat(cl, map[string]uint32{"item:a": 1, "item:b": 20, "item:c": 20, "item:d": 10})
	fill(t, cl, c, time.Minute, "d")
	if st := cl.Stats(); st.Evictions != 1 {
		t.Fatalf("stats = %+v, want d to evict a once heat is known", st)
	}
}
