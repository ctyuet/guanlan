package guanlan

import (
	"context"
	"log/slog"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.uber.org/goleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/test/bufconn"

	guanlanpb "github.com/ctyuet/guanlan/api/proto"
	"github.com/ctyuet/guanlan/internal/worker"
)

var discardLogger = slog.New(slog.DiscardHandler)

// TestMain 在所有测试结束后检查有没有遗留的协程：Client 关闭后，上报、收发、重连等常驻协程都必须退出。
func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

// testWorker 在内存连接上运行一个 Worker。stop 之后再 start，会在一条新的内存连接上启动
// 一个全新的 Worker，用来模拟 Worker 重启。
type testWorker struct {
	handler worker.Handler // 可选，接收上报

	mu  sync.Mutex
	lis *bufconn.Listener
	srv *worker.Server
	gs  *grpc.Server
}

func startTestWorker(t *testing.T) *testWorker {
	return startTestWorkerWith(t, nil)
}

func startTestWorkerWith(t *testing.T, h worker.Handler) *testWorker {
	t.Helper()
	w := &testWorker{handler: h}
	w.start()
	t.Cleanup(w.stop)
	return w
}

func (w *testWorker) start() {
	lis := bufconn.Listen(1 << 20)
	srv := worker.NewServer(worker.Config{Logger: discardLogger, Handler: w.handler})
	gs := grpc.NewServer(worker.ServerOptions()...)
	guanlanpb.RegisterGuanlanServer(gs, srv)
	go gs.Serve(lis)

	w.mu.Lock()
	w.lis, w.srv, w.gs = lis, srv, gs
	w.mu.Unlock()
}

func (w *testWorker) stop() {
	w.mu.Lock()
	srv, gs := w.srv, w.gs
	w.mu.Unlock()
	srv.Close()
	gs.Stop() // 同时关闭监听，之后的拨号会失败
}

func (w *testWorker) server() *worker.Server {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.srv
}

func (w *testWorker) dial(ctx context.Context, _ string) (net.Conn, error) {
	w.mu.Lock()
	lis := w.lis
	w.mu.Unlock()
	return lis.DialContext(ctx)
}

// hasSession 报告 Worker 上是否有这个实例的连接。
func (w *testWorker) hasSession(app, instanceID string) bool {
	return slices.ContainsFunc(w.server().Sessions(), func(s worker.SessionInfo) bool {
		return s.App == app && s.InstanceID == instanceID
	})
}

// connectedWorkers 返回 SDK 一侧已经建好流的 Worker 数。
func (c *Client) connectedWorkers() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, wc := range c.conns {
		if wc.connected.Load() {
			n++
		}
	}
	return n
}

// waitConnected 等两边都认为连接已建立：Worker 登记了这个实例，SDK 也标记为已连接。
// 只看 Worker 一侧不够：SDK 可能还没来得及标记，这时 flush 会把计数当作断开丢弃。
func waitConnected(t *testing.T, w *testWorker, c *Client) {
	t.Helper()
	waitFor(t, "client and worker to connect", func() bool {
		return c.connectedWorkers() == 1 && w.hasSession("demo", c.InstanceID())
	})
}

func newTestClient(t *testing.T, w *testWorker, extra ...Option) *Client {
	t.Helper()
	opts := []Option{
		WithApp("demo"),
		WithWorkers("passthrough:///bufnet"),
		WithLogger(discardLogger),
		withDialOptions(grpc.WithContextDialer(w.dial)),
		withBackoff(backoffConfig{base: 10 * time.Millisecond, max: 100 * time.Millisecond, stableAfter: time.Second}),
	}
	c, err := NewClient(append(opts, extra...)...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after 3s waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestNewClientValidation(t *testing.T) {
	if _, err := NewClient(WithWorkers("127.0.0.1:7700")); err == nil {
		t.Error("NewClient without app succeeded")
	}
	if _, err := NewClient(WithApp("demo")); err == nil {
		t.Error("NewClient without workers succeeded")
	}
	if _, err := NewClient(WithApp("demo"), WithWorkers("")); err == nil {
		t.Error("NewClient with only an empty worker address succeeded")
	}
	if _, err := NewClient(WithApp("demo"), WithDiscovery(nil)); err == nil {
		t.Error("NewClient with a nil Discovery succeeded")
	}
	d := stuckDiscovery{addrs: []string{"127.0.0.1:7700"}}
	if _, err := NewClient(WithApp("demo"), WithWorkers("127.0.0.1:7700"), WithDiscovery(d)); err == nil {
		t.Error("NewClient with both WithWorkers and WithDiscovery succeeded")
	}
}

func TestClientConnectsWithHello(t *testing.T) {
	w := startTestWorker(t)
	c := newTestClient(t, w)
	waitFor(t, "worker to see the client's Hello", func() bool { return w.hasSession("demo", c.InstanceID()) })
}

func TestClientReceivesBroadcast(t *testing.T) {
	w := startTestWorker(t)
	got := make(chan *ServerMessage, 1)
	c := newTestClient(t, w, withServerMessageHook(func(_ string, msg *ServerMessage) { got <- msg }))
	waitFor(t, "client to connect", func() bool { return w.hasSession("demo", c.InstanceID()) })

	msg := &guanlanpb.ServerMessage{Body: &guanlanpb.ServerMessage_Hot{Hot: &guanlanpb.HotKeyBatch{
		Keys: []*guanlanpb.HotKey{{Key: "item:42", TtlMs: 60000, ValueTtlMs: 10000}},
	}}}
	if n := w.server().Broadcast("demo", msg); n != 1 {
		t.Fatalf("Broadcast reached %d sessions, want 1", n)
	}
	select {
	case m := <-got:
		if k := m.GetHot().GetKeys(); len(k) != 1 || k[0].GetKey() != "item:42" {
			t.Fatalf("got %v", m)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("broadcast not received")
	}
}

func TestClientReconnectsAfterWorkerRestart(t *testing.T) {
	w := startTestWorker(t)
	c := newTestClient(t, w)
	waitFor(t, "first connection", func() bool { return w.hasSession("demo", c.InstanceID()) })

	w.stop()
	w.start()
	waitFor(t, "client to reconnect to the restarted worker", func() bool { return w.hasSession("demo", c.InstanceID()) })
}

func TestClientClose(t *testing.T) {
	w := startTestWorker(t)
	c := newTestClient(t, w)
	waitFor(t, "client to connect", func() bool { return w.hasSession("demo", c.InstanceID()) })

	done := make(chan struct{})
	go func() {
		c.Close()
		c.Close() // 重复调用是安全的
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("Close did not return")
	}
	waitFor(t, "worker to drop the session", func() bool { return !w.hasSession("demo", c.InstanceID()) })
}

func TestClientCloseWhileWorkerDown(t *testing.T) {
	w := startTestWorker(t)
	w.stop() // Worker 一直不可用：连接卡在等待就绪，Close 也必须能返回
	c := newTestClient(t, w)

	done := make(chan struct{})
	go func() { c.Close(); close(done) }()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("Close did not return while the worker was down")
	}
}

// stuckServer 是一个不配合关闭的 Worker：收到 Hello 之后既不再读，也不结束这条流。
type stuckServer struct {
	guanlanpb.UnimplementedGuanlanServer
}

func (stuckServer) Channel(stream guanlanpb.Guanlan_ChannelServer) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	<-stream.Context().Done()
	return stream.Context().Err()
}

// TestCloseGivesUpOnUnresponsiveWorker 验证 Worker 不响应时，Close 等满 closeTimeout 就强制关闭，
// 不会一直卡住；也验证它确实等过，而不是一上来就放弃。
func TestCloseGivesUpOnUnresponsiveWorker(t *testing.T) {
	lis := bufconn.Listen(1 << 20)
	gs := grpc.NewServer()
	guanlanpb.RegisterGuanlanServer(gs, stuckServer{})
	go gs.Serve(lis)
	t.Cleanup(gs.Stop)

	c, err := NewClient(WithApp("demo"), WithWorkers("passthrough:///bufnet"), WithLogger(discardLogger),
		withDialOptions(grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) })),
		withBackoff(backoffConfig{base: 10 * time.Millisecond, max: 100 * time.Millisecond, stableAfter: time.Second}))
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, "client to connect", func() bool { return c.connectedWorkers() == 1 })

	start := time.Now()
	c.Close()
	took := time.Since(start)
	if took < closeTimeout-100*time.Millisecond || took > closeTimeout+time.Second {
		t.Fatalf("Close took %v, want about the %v close timeout", took, closeTimeout)
	}
}

func TestSendDropsWhenDisconnectedOrFull(t *testing.T) {
	var lost atomic.Uint64
	wc := &workerConn{sendq: make(chan *guanlanpb.ClientMessage, 2), keysLost: &lost}
	msg := func(key string) *guanlanpb.ClientMessage {
		return &guanlanpb.ClientMessage{Body: &guanlanpb.ClientMessage_Report{Report: &guanlanpb.ReportBatch{Counts: []*guanlanpb.KeyCount{{Key: key, Count: 1}}}}}
	}

	if wc.send(msg("a")) {
		t.Fatal("send succeeded while disconnected")
	}
	if got := wc.dropped.Load(); got != 1 {
		t.Fatalf("dropped = %d, want 1", got)
	}
	if wc.droppedKeys.Load() != 1 || lost.Load() != 1 {
		t.Fatalf("dropped keys = %d, client lost %d; want 1 and 1", wc.droppedKeys.Load(), lost.Load())
	}

	wc.connected.Store(true)
	for _, k := range []string{"b", "c", "d"} {
		if !wc.send(msg(k)) {
			t.Fatalf("send(%s) failed while connected", k)
		}
	}
	// 队列长度为 2：放入 d 时丢弃了最旧的 b。队列满不是断开，不计入丢弃的 key。
	if got := wc.dropped.Load(); got != 2 || wc.droppedKeys.Load() != 1 {
		t.Fatalf("dropped = %d, dropped keys %d; want 2 and 1", got, wc.droppedKeys.Load())
	}
	for _, want := range []string{"c", "d"} {
		if got := (<-wc.sendq).GetReport().GetCounts()[0].GetKey(); got != want {
			t.Fatalf("queued %q, want %q", got, want)
		}
	}
}
