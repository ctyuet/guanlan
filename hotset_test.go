package guanlan

import (
	"testing"
	"time"

	guanlanpb "github.com/ctyuet/guanlan/api/proto"
	"github.com/ctyuet/guanlan/internal/registry"
	"github.com/ctyuet/guanlan/internal/worker"
)

func TestHotSetExpiryAndRenewal(t *testing.T) {
	h := newHotSet()
	t0 := time.Unix(1_700_000_000, 0)
	h.put("item:1", time.Second, 10*time.Second, t0)

	if !h.contains("item:1", t0.Add(500*time.Millisecond)) {
		t.Fatal("key not hot before its TTL")
	}
	if h.contains("item:1", t0.Add(time.Second)) {
		t.Fatal("key still hot at its expiry time")
	}
	if h.contains("item:2", t0) {
		t.Fatal("unknown key reported as hot")
	}

	// 续期：重新推送会覆盖到期时间。
	h.put("item:1", time.Second, 10*time.Second, t0.Add(800*time.Millisecond))
	if !h.contains("item:1", t0.Add(1500*time.Millisecond)) {
		t.Fatal("renewal did not extend the expiry")
	}
}

// TestPushedTTLIsHonored 验证 SDK 按推送里的 ttl 计算热 key 的到期时间。
func TestPushedTTLIsHonored(t *testing.T) {
	c := &Client{hot: newHotSet()}
	push := func(key string, ttlMs uint32) {
		c.handleServerMessage("w1", &ServerMessage{Body: &guanlanpb.ServerMessage_Hot{Hot: &guanlanpb.HotKeyBatch{
			Keys: []*guanlanpb.HotKey{{Key: key, TtlMs: ttlMs, ValueTtlMs: 1000}},
		}}})
	}
	push("item:short", 30)
	push("item:long", 60_000)
	if !c.IsHot("item:short") || !c.IsHot("item:long") {
		t.Fatal("pushed keys are not hot")
	}
	time.Sleep(60 * time.Millisecond)
	if c.IsHot("item:short") {
		t.Fatal("item:short still hot after its 30ms ttl")
	}
	if !c.IsHot("item:long") {
		t.Fatal("item:long expired before its 60s ttl")
	}
}

var detectorRules = []registry.Rule{
	{App: "demo", Prefix: "item:", WindowMs: 1000, Threshold: 500, HotTTLMs: 60_000, ValueTTLMs: 10_000},
}

// startDetectorWorker 启动一个带真实判热逻辑的 Worker。Worker 重启后，广播发往新的 Server；
// Detector 的状态保留下来，用来模拟“断开期间有 key 变热”的情况。
func startDetectorWorker(t *testing.T) (*testWorker, *worker.Detector) {
	t.Helper()
	det := worker.NewDetector(detectorRules, discardLogger)
	w := startTestWorkerWith(t, det)
	det.SetBroadcast(func(app string, msg *guanlanpb.ServerMessage) int { return w.server().Broadcast(app, msg) })
	return w, det
}

func hotReport(key string, n uint32) []*guanlanpb.KeyCount {
	return []*guanlanpb.KeyCount{{Key: key, Count: n}}
}

// TestHotKeyDetectedWithinOneSecond 是 v0.1 的完成标准：猛打一个 key，
// 1 秒内 SDK 收到推送，IsHot 返回 true。使用默认的 500ms 上报周期。
func TestHotKeyDetectedWithinOneSecond(t *testing.T) {
	w, _ := startDetectorWorker(t)
	c := newTestClient(t, w)
	waitConnected(t, w, c)

	start := time.Now()
	deadline := start.Add(time.Second)
	for !c.IsHot("item:42") {
		if time.Now().After(deadline) {
			t.Fatal("item:42 not hot within 1s")
		}
		for range 50 {
			c.Report("item:42")
		}
		time.Sleep(time.Millisecond)
	}
	t.Logf("item:42 became hot after %v", time.Since(start).Round(time.Millisecond))

	if c.IsHot("item:43") {
		t.Fatal("a key that was never reported is hot")
	}
}

func TestNewClientGetsExistingHotKeys(t *testing.T) {
	w, det := startDetectorWorker(t)
	det.OnReport("demo", hotReport("item:7", 600)) // 在任何 SDK 连上之前就已经是热 key

	c := newTestClient(t, w)
	waitFor(t, "full sync on connect", func() bool { return c.IsHot("item:7") })
}

// TestFullSyncAfterWorkerRestart 验证重连后的全量下发：断开期间变热的 key，重连后立即可见。
func TestFullSyncAfterWorkerRestart(t *testing.T) {
	w, det := startDetectorWorker(t)
	c := newTestClient(t, w)
	waitConnected(t, w, c)

	w.stop()
	det.OnReport("demo", hotReport("item:8", 600)) // 此时没有 SDK 连着，广播没人收到
	if c.IsHot("item:8") {
		t.Fatal("item:8 hot before reconnecting")
	}
	w.start()
	waitFor(t, "item:8 to arrive with the full sync after reconnecting", func() bool { return c.IsHot("item:8") })
}

func BenchmarkIsHot(b *testing.B) {
	c := &Client{hot: newHotSet()}
	c.hot.put("item:42", time.Hour, time.Minute, time.Now())
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			c.IsHot("item:42")
		}
	})
}
