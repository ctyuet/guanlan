package guanlan

import (
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
	"unsafe"

	guanlanpb "github.com/ctyuet/guanlan/api/proto"
)

// countingHandler 是测试用的 worker.Handler，按 key 累加收到的计数。
type countingHandler struct {
	mu      sync.Mutex
	counts  map[string]uint64
	batches int
}

func newCountingHandler() *countingHandler {
	return &countingHandler{counts: make(map[string]uint64)}
}

func (h *countingHandler) OnReport(_ string, counts []*guanlanpb.KeyCount) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.batches++
	for _, kc := range counts {
		h.counts[kc.GetKey()] += uint64(kc.GetCount())
	}
}

func (h *countingHandler) get(key string) uint64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.counts[key]
}

func (h *countingHandler) snapshot() (keys int, batches int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.counts), h.batches
}

func sumTables(tables []map[string]uint32) map[string]uint64 {
	out := map[string]uint64{}
	for _, t := range tables {
		for k, v := range t {
			out[k] += uint64(v)
		}
	}
	return out
}

func TestCounterShardFillsCacheLine(t *testing.T) {
	if got := unsafe.Sizeof(counterShard{}); got != 64 {
		t.Fatalf("counterShard is %d bytes, want 64 (adjust the padding)", got)
	}
}

func TestCounterAggregatesAndSwaps(t *testing.T) {
	c := newCounter()
	for range 3 {
		c.add("item:1")
	}
	c.add("item:2")

	got := sumTables(c.swap())
	if len(got) != 2 || got["item:1"] != 3 || got["item:2"] != 1 {
		t.Fatalf("first swap = %v", got)
	}
	if tables := c.swap(); len(tables) != 0 {
		t.Fatalf("second swap returned %d non-empty tables, want 0", len(tables))
	}
}

func TestCounterConcurrent(t *testing.T) {
	c := newCounter()
	const goroutines, perGoroutine, numKeys = 8, 10_000, 100
	var wg sync.WaitGroup
	for g := range goroutines {
		wg.Go(func() {
			for i := range perGoroutine {
				c.add(fmt.Sprintf("item:%d", (g+i)%numKeys))
			}
		})
	}
	wg.Wait()

	got := sumTables(c.swap())
	if len(got) != numKeys {
		t.Fatalf("got %d keys, want %d", len(got), numKeys)
	}
	for k, v := range got {
		if v != goroutines*perGoroutine/numKeys {
			t.Fatalf("key %s counted %d times, want %d", k, v, goroutines*perGoroutine/numKeys)
		}
	}
}

func TestReportSkipsEmptyAndOversizeKeys(t *testing.T) {
	c := &Client{counter: newCounter()}
	c.Report("")
	c.Report(strings.Repeat("k", MaxKeyLen+1))
	c.Report(strings.Repeat("k", MaxKeyLen))

	got := sumTables(c.counter.swap())
	if len(got) != 1 || got[strings.Repeat("k", MaxKeyLen)] != 1 {
		t.Fatalf("counted %v, want only the %d-byte key", got, MaxKeyLen)
	}
	if n := c.oversizeKeys.Load(); n != 1 {
		t.Fatalf("oversizeKeys = %d, want 1", n)
	}
}

func TestBuildBatches(t *testing.T) {
	table := map[string]uint32{}
	for i := range 4500 {
		table[fmt.Sprintf("item:%d", i)] = uint32(i%7 + 1)
	}

	t.Run("split by max keys", func(t *testing.T) {
		batches, dropped := buildBatches([]map[string]uint32{table}, func(string) string { return "w1" }, 2000)
		if dropped != 0 || len(batches) != 1 {
			t.Fatalf("dropped=%d owners=%d", dropped, len(batches))
		}
		var sizes []int
		got := map[string]uint32{}
		for _, b := range batches["w1"] {
			sizes = append(sizes, len(b))
			for _, kc := range b {
				got[kc.GetKey()] = kc.GetCount()
			}
		}
		if fmt.Sprint(sizes) != "[2000 2000 500]" {
			t.Fatalf("batch sizes = %v, want [2000 2000 500]", sizes)
		}
		for k, v := range table {
			if got[k] != v {
				t.Fatalf("key %s: count %d, want %d", k, got[k], v)
			}
		}
	})

	t.Run("group by owner", func(t *testing.T) {
		owner := func(k string) string {
			if strings.HasSuffix(k, "0") {
				return "w1"
			}
			return "w2"
		}
		batches, _ := buildBatches([]map[string]uint32{table}, owner, 2000)
		for addr, bs := range batches {
			for _, b := range bs {
				for _, kc := range b {
					if owner(kc.GetKey()) != addr {
						t.Fatalf("key %s batched for %s", kc.GetKey(), addr)
					}
				}
			}
		}
	})

	t.Run("no worker", func(t *testing.T) {
		batches, dropped := buildBatches([]map[string]uint32{table}, func(string) string { return "" }, 2000)
		if len(batches) != 0 || dropped != len(table) {
			t.Fatalf("batches=%d dropped=%d, want 0 and %d", len(batches), dropped, len(table))
		}
	})
}

func TestReportReachesWorker(t *testing.T) {
	h := newCountingHandler()
	w := startTestWorkerWith(t, h)
	c := newTestClient(t, w, withReportInterval(20*time.Millisecond))
	waitConnected(t, w, c)

	for range 5 {
		c.Report("item:1")
	}
	c.Report("item:2")
	waitFor(t, "worker to receive the counts", func() bool { return h.get("item:1") == 5 && h.get("item:2") == 1 })
}

func TestReportSplitsLargePeriods(t *testing.T) {
	h := newCountingHandler()
	w := startTestWorkerWith(t, h)
	c := newTestClient(t, w, withReportInterval(time.Hour)) // 只靠下面手动 flush
	waitConnected(t, w, c)

	const n = maxBatchKeys*2 + 10
	for i := range n {
		c.Report(fmt.Sprintf("item:%d", i))
	}
	c.flush()
	waitFor(t, "all keys to arrive", func() bool { keys, _ := h.snapshot(); return keys == n })
	if _, batches := h.snapshot(); batches != 3 {
		t.Fatalf("worker received %d batches, want 3", batches)
	}
}

// TestCloseFlushesLastBatch 验证 Close 会发出最后一批计数，而且在 Close 返回时 Worker 已经处理完：
// SDK 发完后半关闭流，Worker 读完所有消息才结束这条流。
func TestCloseFlushesLastBatch(t *testing.T) {
	h := newCountingHandler()
	w := startTestWorkerWith(t, h)
	c := newTestClient(t, w, withReportInterval(time.Hour)) // 周期内不会自动上报
	waitConnected(t, w, c)

	for range 3 {
		c.Report("item:9")
	}
	start := time.Now()
	c.Close()
	if got := h.get("item:9"); got != 3 {
		t.Fatalf("after Close the worker has %d counts for item:9, want 3", got)
	}
	if took := time.Since(start); took >= closeTimeout {
		t.Fatalf("Close took %v, want well under the %v timeout", took, closeTimeout)
	}
}

func TestReportDroppedWhenDisconnected(t *testing.T) {
	h := newCountingHandler()
	w := startTestWorkerWith(t, h)
	w.stop() // Worker 不可用
	c := newTestClient(t, w, withReportInterval(time.Hour))

	c.Report("item:1")
	c.flush()
	if got := c.droppedKeys.Load(); got != 1 {
		t.Fatalf("droppedKeys = %d, want 1", got)
	}
}

// BenchmarkReport 是热点 key 的情况：所有协程都在访问同一个 key，竞争同一个分片的锁。
func BenchmarkReport(b *testing.B) {
	c := &Client{counter: newCounter()}
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			c.Report("item:42")
		}
	})
}

// BenchmarkReportManyKeys 是 1024 个 key 均匀访问的情况，竞争分散到各个分片。
func BenchmarkReportManyKeys(b *testing.B) {
	keys := make([]string, 1024)
	for i := range keys {
		keys[i] = fmt.Sprintf("item:%d", i)
	}
	c := &Client{counter: newCounter()}
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			c.Report(keys[i&1023])
			i++
		}
	})
}
