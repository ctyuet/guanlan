package worker

import (
	"fmt"
	"log/slog"
	"math"
	"sync"
	"testing"
	"time"

	guanlanpb "github.com/ctyuet/guanlan/api/proto"
	"github.com/ctyuet/guanlan/internal/registry"
)

var discardLogger = slog.New(slog.DiscardHandler)

var testRules = []registry.Rule{
	{App: "demo", Prefix: "item:", WindowMs: 1000, Threshold: 500, HotTTLMs: 60_000, ValueTTLMs: 10_000},
	{App: "other", Prefix: "item:", WindowMs: 1000, Threshold: 500, HotTTLMs: 60_000, ValueTTLMs: 10_000},
}

// testDetector 是带假时钟、记录广播内容的 Detector。
type testDetector struct {
	*Detector
	mu    sync.Mutex
	clock time.Time
	sent  []sentBatch
}

type sentBatch struct {
	app  string
	keys []*guanlanpb.HotKey
}

func newTestDetector() *testDetector {
	td := &testDetector{Detector: NewDetector(testRules, discardLogger), clock: time.Unix(1_700_000_000, 0)}
	td.now = func() time.Time { td.mu.Lock(); defer td.mu.Unlock(); return td.clock }
	td.SetBroadcast(func(app string, msg *guanlanpb.ServerMessage) int {
		td.mu.Lock()
		defer td.mu.Unlock()
		td.sent = append(td.sent, sentBatch{app, msg.GetHot().GetKeys()})
		return 1
	})
	return td
}

func (td *testDetector) advance(d time.Duration) {
	td.mu.Lock()
	defer td.mu.Unlock()
	td.clock = td.clock.Add(d)
}

// takeSent 返回并清空到目前为止广播过的热 key。
func (td *testDetector) takeSent() []sentBatch {
	td.mu.Lock()
	defer td.mu.Unlock()
	s := td.sent
	td.sent = nil
	return s
}

func report(app string, pairs ...any) (string, []*guanlanpb.KeyCount) {
	var counts []*guanlanpb.KeyCount
	for i := 0; i < len(pairs); i += 2 {
		counts = append(counts, &guanlanpb.KeyCount{Key: pairs[i].(string), Count: uint32(pairs[i+1].(int))})
	}
	return app, counts
}

func TestDetectorDetectsAtThreshold(t *testing.T) {
	td := newTestDetector()
	td.OnReport(report("demo", "item:1", 300))
	if s := td.takeSent(); len(s) != 0 {
		t.Fatalf("pushed %v below the threshold", s)
	}

	td.advance(400 * time.Millisecond) // 仍在 1 秒窗口内，累计 550 >= 500
	td.OnReport(report("demo", "item:1", 250))
	s := td.takeSent()
	if len(s) != 1 || s[0].app != "demo" || len(s[0].keys) != 1 {
		t.Fatalf("sent = %v, want one batch with one key for demo", s)
	}
	k := s[0].keys[0]
	if k.GetKey() != "item:1" || k.GetTtlMs() != 60_000 || k.GetValueTtlMs() != 10_000 {
		t.Fatalf("pushed %v", k)
	}
	if st := td.Stats(); st.Detected != 1 || st.HotKeys != 1 {
		t.Fatalf("Stats = %+v", st)
	}
}

// TestDetectorExactThreshold 卡住阈值的边界：正好达到阈值就判热，差 1 次不判热。
func TestDetectorExactThreshold(t *testing.T) {
	td := newTestDetector()
	td.OnReport(report("demo", "item:1", 499))
	if s := td.takeSent(); len(s) != 0 {
		t.Fatalf("pushed at 499 of 500: %v", s)
	}
	td.OnReport(report("demo", "item:1", 1))
	if s := td.takeSent(); len(s) != 1 {
		t.Fatalf("sent = %v, want a push at exactly the threshold", s)
	}
}

// TestDetectorConcurrentReportsPushOnce 模拟多个 SDK 同时上报同一个 key：
// 计数一次不丢，判热只推送一次。
func TestDetectorConcurrentReportsPushOnce(t *testing.T) {
	td := newTestDetector()
	const sessions, perSession = 8, 100
	var wg sync.WaitGroup
	for range sessions {
		wg.Go(func() {
			for range perSession {
				td.OnReport(report("demo", "item:1", 1))
			}
		})
	}
	wg.Wait()

	if s := td.takeSent(); len(s) != 1 {
		t.Fatalf("pushed %d times, want exactly once", len(s))
	}
	s := td.shard("item:1")
	s.mu.Lock()
	sum := s.windows[appKey{"demo", "item:1"}].Sum(td.now())
	s.mu.Unlock()
	if sum != sessions*perSession {
		t.Fatalf("window sum = %d, want %d", sum, sessions*perSession)
	}
}

func TestDetectorIgnoresKeysWithoutRule(t *testing.T) {
	td := newTestDetector()
	td.OnReport(report("demo", "user:1", 100_000))
	td.OnReport(report("nobody", "item:1", 100_000))
	if s := td.takeSent(); len(s) != 0 {
		t.Fatalf("pushed %v for keys without a rule", s)
	}
	if st := td.Stats(); st.Windows != 0 {
		t.Fatalf("created %d windows for keys without a rule, want 0", st.Windows)
	}
}

func TestDetectorIsolatesApps(t *testing.T) {
	td := newTestDetector()
	td.OnReport(report("demo", "item:1", 300))
	td.OnReport(report("other", "item:1", 300)) // 同名 key，不同应用，不能加在一起
	if s := td.takeSent(); len(s) != 0 {
		t.Fatalf("counts of different apps were merged: %v", s)
	}
	td.OnReport(report("other", "item:1", 300))
	if s := td.takeSent(); len(s) != 1 || s[0].app != "other" {
		t.Fatalf("sent = %v, want one batch for app other", s)
	}
}

func TestDetectorRenewsInSecondHalfOfTTL(t *testing.T) {
	td := newTestDetector()
	td.OnReport(report("demo", "item:1", 600))
	td.takeSent()

	// 仍然很热，但剩余有效期还超过一半：不重复推送。
	td.advance(10 * time.Second)
	td.OnReport(report("demo", "item:1", 600))
	if s := td.takeSent(); len(s) != 0 {
		t.Fatalf("pushed again with more than half of the TTL left: %v", s)
	}

	// 剩余有效期不到一半：续期推送。
	td.advance(21 * time.Second)
	td.OnReport(report("demo", "item:1", 600))
	if s := td.takeSent(); len(s) != 1 {
		t.Fatalf("sent = %v, want a renewal push", s)
	}
	if st := td.Stats(); st.Detected != 1 || st.Renewed != 1 {
		t.Fatalf("Stats = %+v, want 1 detected and 1 renewed", st)
	}
}

// TestDetectorRenewsAtRenewThreshold 检查防抖动：判热之后，窗口内的次数降到判热阈值以下、
// 但不低于续期阈值（默认是判热阈值的一半，250）时照样续期。
func TestDetectorRenewsAtRenewThreshold(t *testing.T) {
	td := newTestDetector()
	td.OnReport(report("demo", "item:1", 600))
	td.takeSent()

	// 剩余有效期不到一半，次数 300：低于判热阈值 500，但达到续期阈值 250。
	td.advance(31 * time.Second)
	td.OnReport(report("demo", "item:1", 300))
	if s := td.takeSent(); len(s) != 1 || s[0].keys[0].GetTtlMs() != 60_000 {
		t.Fatalf("sent = %v, want a renewal push with the full TTL", s)
	}
	if st := td.Stats(); st.Detected != 1 || st.Renewed != 1 || st.RenewedBelowThreshold != 1 {
		t.Fatalf("Stats = %+v, want 1 detected, 1 renewed, 1 renewed below the threshold", st)
	}

	// 续期后到期时间顺延，原来的到期时刻（判热后 60 秒）过后仍然是热 key。
	td.advance(30 * time.Second)
	if keys := td.HotKeys("demo"); len(keys) != 1 {
		t.Fatalf("HotKeys = %v, want item:1 still hot after the renewal", keys)
	}
	if list := td.HotKeyList("demo"); len(list) != 1 || !list[0].DetectedAt.Equal(time.Unix(1_700_000_000, 0)) {
		t.Fatalf("HotKeyList = %v, want detected_at unchanged by the renewal", list)
	}
}

// TestDetectorBelowRenewThreshold 检查续期阈值的边界和过期之后的规则：差 1 次不续期；
// 过期之后要重新达到判热阈值，续期阈值不起作用。
func TestDetectorBelowRenewThreshold(t *testing.T) {
	td := newTestDetector()
	td.OnReport(report("demo", "item:1", 600))
	td.takeSent()

	td.advance(31 * time.Second)
	td.OnReport(report("demo", "item:1", 249))
	if s := td.takeSent(); len(s) != 0 {
		t.Fatalf("renewed at 249 with a renew threshold of 250: %v", s)
	}
	td.OnReport(report("demo", "item:1", 1))
	if s := td.takeSent(); len(s) != 1 {
		t.Fatalf("sent = %v, want a renewal at exactly the renew threshold", s)
	}

	td.advance(61 * time.Second) // 期间没有上报，热 key 状态过期
	td.OnReport(report("demo", "item:1", 400))
	if s := td.takeSent(); len(s) != 0 {
		t.Fatalf("pushed %v after expiry below the detection threshold", s)
	}
	td.OnReport(report("demo", "item:1", 100))
	if s := td.takeSent(); len(s) != 1 {
		t.Fatalf("sent = %v, want a new detection at the threshold", s)
	}
	if st := td.Stats(); st.Detected != 2 || st.Renewed != 1 {
		t.Fatalf("Stats = %+v, want 2 detected and 1 renewed", st)
	}
}

// TestDetectorRenewThresholdEqualToThreshold 检查续期阈值等于判热阈值时不防抖动，和以前的行为一致。
func TestDetectorRenewThresholdEqualToThreshold(t *testing.T) {
	td := newTestDetector()
	r := testRules[0]
	r.RenewThreshold = r.Threshold
	td.SetRules([]registry.Rule{r})
	td.OnReport(report("demo", "item:1", 600))
	td.takeSent()

	td.advance(31 * time.Second)
	td.OnReport(report("demo", "item:1", 499))
	if s := td.takeSent(); len(s) != 0 {
		t.Fatalf("renewed below the threshold with renew_threshold = threshold: %v", s)
	}
	td.OnReport(report("demo", "item:1", 1))
	if s := td.takeSent(); len(s) != 1 {
		t.Fatalf("sent = %v, want a renewal at the threshold", s)
	}
	if st := td.Stats(); st.RenewedBelowThreshold != 0 {
		t.Fatalf("RenewedBelowThreshold = %d, want 0", st.RenewedBelowThreshold)
	}
}

func TestDetectorCoolsDownAndRedetects(t *testing.T) {
	td := newTestDetector()
	td.OnReport(report("demo", "item:1", 600))
	td.takeSent()

	td.advance(61 * time.Second) // 期间没有上报，热 key 状态过期
	if keys := td.HotKeys("demo"); len(keys) != 0 {
		t.Fatalf("HotKeys after expiry = %v, want none", keys)
	}
	td.OnReport(report("demo", "item:1", 100))
	if s := td.takeSent(); len(s) != 0 {
		t.Fatalf("pushed %v after cooling down below the threshold", s)
	}
	td.OnReport(report("demo", "item:1", 600))
	if s := td.takeSent(); len(s) != 1 {
		t.Fatalf("sent = %v, want a new detection", s)
	}
	if st := td.Stats(); st.Detected != 2 {
		t.Fatalf("Detected = %d, want 2", st.Detected)
	}
}

func TestDetectorHotKeysRemainingTTL(t *testing.T) {
	td := newTestDetector()
	td.OnReport(report("demo", "item:1", 600, "item:2", 600))
	td.OnReport(report("other", "item:9", 600))
	td.advance(10 * time.Second)

	keys := td.HotKeys("demo")
	if len(keys) != 2 {
		t.Fatalf("HotKeys(demo) = %v, want 2 keys", keys)
	}
	for _, k := range keys {
		if k.GetTtlMs() != 50_000 || k.GetValueTtlMs() != 10_000 {
			t.Fatalf("HotKeys returned %v, want ttl 50000ms left and value ttl 10000ms", k)
		}
	}
}

func TestHotKeyBatches(t *testing.T) {
	keys := make([]*guanlanpb.HotKey, 2500)
	for i := range keys {
		keys[i] = &guanlanpb.HotKey{Key: fmt.Sprintf("item:%d", i)}
	}
	var sizes []int
	for _, m := range hotKeyBatches(keys) {
		sizes = append(sizes, len(m.GetHot().GetKeys()))
	}
	if fmt.Sprint(sizes) != "[1000 1000 500]" {
		t.Fatalf("batch sizes = %v", sizes)
	}
	if got := hotKeyBatches(nil); len(got) != 0 {
		t.Fatalf("hotKeyBatches(nil) = %v, want none", got)
	}
}

// benchDetector 返回一个阈值极高的 Detector 和一批 1000 个 key 的上报：key 一直不会变热，
// 测的是计数、记入窗口的稳态开销，不含判热推送。
func benchDetector() (*Detector, []*guanlanpb.KeyCount) {
	rules := []registry.Rule{{App: "demo", Prefix: "item:", WindowMs: 1000, Threshold: math.MaxUint32, HotTTLMs: 60_000, ValueTTLMs: 10_000}}
	d := NewDetector(rules, discardLogger)
	counts := make([]*guanlanpb.KeyCount, 1000)
	for i := range counts {
		counts[i] = &guanlanpb.KeyCount{Key: fmt.Sprintf("item:%d", i), Count: 1}
	}
	return d, counts
}

// BenchmarkDetectorOnReport 是单个协程处理上报：每次 OnReport 一批 1000 个 key。
func BenchmarkDetectorOnReport(b *testing.B) {
	d, counts := benchDetector()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		d.OnReport("demo", counts)
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*len(counts)), "ns/key")
}

// BenchmarkDetectorOnReportParallel 模拟很多 SDK 同时上报同一批 key，竞争分散到 64 个分片的锁上。
func BenchmarkDetectorOnReportParallel(b *testing.B) {
	d, counts := benchDetector()
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			d.OnReport("demo", counts)
		}
	})
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*len(counts)), "ns/key")
}

// TestNewConnectionGetsHotKeys 验证新连接建立后，Worker 先全量下发当前的热 key。
func TestNewConnectionGetsHotKeys(t *testing.T) {
	td := newTestDetector()
	td.OnReport(report("demo", "item:1", 600))
	td.OnReport(report("other", "item:2", 600))

	_, c := startServer(t, Config{Handler: td.Detector})
	stream := connect(t, c, "demo", "i1")
	msg, err := stream.Recv()
	if err != nil {
		t.Fatal(err)
	}
	keys := msg.GetHot().GetKeys()
	if len(keys) != 1 || keys[0].GetKey() != "item:1" {
		t.Fatalf("full sync = %v, want only demo's item:1", keys)
	}
}

// TestDetectorHotKeyList：续期不改变判热时刻；冷却后重新判热时刻更新。
func TestDetectorHotKeyList(t *testing.T) {
	td := newTestDetector()
	t0 := td.now()
	td.OnReport(report("demo", "item:1", 600))
	td.advance(time.Second)
	td.OnReport(report("other", "item:9", 600))
	td.advance(30 * time.Second)
	td.OnReport(report("demo", "item:1", 600)) // t0+31s：剩余不到一半，续期

	all := td.HotKeyList("")
	if len(all) != 2 || all[0].App != "demo" || all[1].App != "other" {
		t.Fatalf("HotKeyList(\"\") = %+v, want demo then other", all)
	}
	if got := all[0]; !got.DetectedAt.Equal(t0) || !got.ExpiresAt.Equal(t0.Add(91*time.Second)) {
		t.Fatalf("after renewal: %+v, want detected at t0 and expiring at t0+91s", got)
	}
	if only := td.HotKeyList("other"); len(only) != 1 || only[0].Key != "item:9" {
		t.Fatalf("HotKeyList(other) = %+v", only)
	}

	td.advance(2 * time.Minute) // 都过期了
	if l := td.HotKeyList(""); len(l) != 0 {
		t.Fatalf("HotKeyList after expiry = %+v, want none", l)
	}
	td.OnReport(report("demo", "item:1", 600))
	if l := td.HotKeyList("demo"); len(l) != 1 || !l[0].DetectedAt.Equal(td.now()) {
		t.Fatalf("after re-detection: %+v, want a new detection time", l)
	}
}

func TestDetectorCountsKeys(t *testing.T) {
	td := newTestDetector()
	td.OnReport(report("demo", "item:1", 1, "item:2", 1, "user:1", 1))
	td.OnReport(report("nobody", "item:1", 1))
	if st := td.Stats(); st.CountedKeys != 2 || st.IgnoredKeys != 2 {
		t.Fatalf("Stats = %+v, want 2 counted and 2 ignored", st)
	}
}

// TestDetectorSweep：窗口滑空就回收，回收前后判热结果一样；热 key 状态到期后才清理，窗口回收不影响它。
func TestDetectorSweep(t *testing.T) {
	td := newTestDetector()
	td.OnReport(report("demo", "item:1", 600, "item:2", 100))
	td.takeSent()

	td.advance(500 * time.Millisecond) // 两个窗口都还有计数
	if w, h := td.Sweep(); w != 0 || h != 0 {
		t.Fatalf("Sweep inside the window reclaimed %d windows, %d hot keys", w, h)
	}

	td.advance(600 * time.Millisecond) // 超过 1 秒的窗口：两个都滑空了
	if w, h := td.Sweep(); w != 2 || h != 0 {
		t.Fatalf("Sweep = %d windows, %d hot keys, want 2 and 0 (item:1 is still hot)", w, h)
	}
	if st := td.Stats(); st.Windows != 0 || st.HotKeys != 1 || st.ReclaimedWindows != 2 || st.Sweeps != 2 {
		t.Fatalf("Stats = %+v", st)
	}

	// 回收之后再上报，从零开始计数，和窗口一直留着时一样：400 次不到阈值，再来 100 次才判热。
	td.advance(61 * time.Second) // item:1 的热 key 状态也过期了
	td.OnReport(report("demo", "item:1", 400))
	if s := td.takeSent(); len(s) != 0 {
		t.Fatalf("pushed %v below the threshold after reclaim", s)
	}
	td.OnReport(report("demo", "item:1", 100))
	if s := td.takeSent(); len(s) != 1 {
		t.Fatalf("sent = %v, want a detection at the threshold", s)
	}

	td.advance(2 * time.Second)
	td.Sweep()
	td.advance(61 * time.Second)
	if w, h := td.Sweep(); w != 0 || h != 1 {
		t.Fatalf("final Sweep = %d windows, %d hot keys, want 0 and 1", w, h)
	}
	if st := td.Stats(); st.Windows != 0 || st.HotKeys != 0 || st.ExpiredHotKeys != 1 {
		t.Fatalf("Stats after expiry = %+v", st)
	}
}

// BenchmarkDetectorSweep 测一次回收的耗时，以及单个分片持锁的最长时间。
func BenchmarkDetectorSweep(b *testing.B) {
	for _, n := range []int{100_000, 1_000_000} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			// 持锁时间要用真实的时钟测；窗口滑空靠在真实时间上加一个偏移。
			d := NewDetector(testRules, discardLogger)
			var offset time.Duration
			d.now = func() time.Time { return time.Now().Add(offset) }
			counts := make([]*guanlanpb.KeyCount, n)
			for i := range counts {
				counts[i] = &guanlanpb.KeyCount{Key: fmt.Sprintf("item:%d", i), Count: 1}
			}
			var hold float64
			for b.Loop() {
				b.StopTimer()
				d.OnReport("demo", counts)
				offset += 2 * time.Second
				b.StartTimer()
				d.Sweep()
				hold = max(hold, d.Stats().LastSweepHoldMs)
			}
			b.ReportMetric(hold, "max-hold-ms")
		})
	}
}

// TestDetectorSetRules：换规则后阈值立即生效；窗口长度变了的 key 换成新窗口，之前的计数清零。
func TestDetectorSetRules(t *testing.T) {
	td := newTestDetector()
	td.OnReport(report("demo", "item:1", 300, "item:2", 300))
	if sent := td.takeSent(); len(sent) != 0 {
		t.Fatalf("pushed %v below the threshold", sent)
	}

	lower := []registry.Rule{{App: "demo", Prefix: "item:", WindowMs: 1000, Threshold: 400, HotTTLMs: 60_000, ValueTTLMs: 10_000}}
	td.SetRules(lower)
	td.OnReport(report("demo", "item:1", 100)) // 300+100 达到新阈值 400
	if sent := td.takeSent(); len(sent) != 1 || len(sent[0].keys) != 1 || sent[0].keys[0].GetKey() != "item:1" {
		t.Fatalf("pushed %v, want item:1 under the new threshold", sent)
	}

	longer := []registry.Rule{{App: "demo", Prefix: "item:", WindowMs: 2000, Threshold: 400, HotTTLMs: 60_000, ValueTTLMs: 10_000}}
	td.SetRules(longer)
	td.OnReport(report("demo", "item:2", 100)) // 换了窗口，之前的 300 不算
	if sent := td.takeSent(); len(sent) != 0 {
		t.Fatalf("pushed %v, want the old counts dropped with the old window", sent)
	}
	td.advance(1500 * time.Millisecond) // 新窗口 2 秒，1.5 秒前的 100 还在
	td.OnReport(report("demo", "item:2", 300))
	if sent := td.takeSent(); len(sent) != 1 || sent[0].keys[0].GetKey() != "item:2" {
		t.Fatalf("pushed %v, want item:2 within the 2s window", sent)
	}

	td.SetRules(nil)
	td.OnReport(report("demo", "item:3", 1000))
	if sent := td.takeSent(); len(sent) != 0 {
		t.Fatalf("pushed %v with no rules", sent)
	}
	if st := td.Stats(); st.Rules != 0 || st.RuleUpdates != 4 {
		t.Fatalf("rules %d, rule updates %d; want 0 and 4", st.Rules, st.RuleUpdates)
	}
}
