package worker

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"go.uber.org/goleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	guanlanpb "github.com/ctyuet/guanlan/api/proto"
)

// TestMain 在所有测试结束后检查有没有遗留的协程。
func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

// startServer 在内存连接上启动一个 Worker，返回 Server 和一个连到它的 gRPC 客户端。
func startServer(t *testing.T, cfg Config) (*Server, guanlanpb.GuanlanClient) {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	srv := NewServer(cfg)
	gs := grpc.NewServer(ServerOptions()...)
	guanlanpb.RegisterGuanlanServer(gs, srv)
	go gs.Serve(lis)

	cc, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cc.Close()
		srv.Close()
		gs.Stop()
	})
	return srv, guanlanpb.NewGuanlanClient(cc)
}

// streamTimeout 是测试里每条流的最长寿命。行为出错时，等待中的 Recv 会在超时后报错，
// 测试失败而不是一直卡住。
const streamTimeout = 5 * time.Second

func openStream(t *testing.T, c guanlanpb.GuanlanClient) guanlanpb.Guanlan_ChannelClient {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), streamTimeout)
	t.Cleanup(cancel)
	stream, err := c.Channel(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return stream
}

func hello(app, id string) *guanlanpb.ClientMessage {
	return &guanlanpb.ClientMessage{Body: &guanlanpb.ClientMessage_Hello{Hello: &guanlanpb.Hello{App: app, InstanceId: id}}}
}

func connect(t *testing.T, c guanlanpb.GuanlanClient, app, id string) guanlanpb.Guanlan_ChannelClient {
	t.Helper()
	stream := openStream(t, c)
	if err := stream.Send(hello(app, id)); err != nil {
		t.Fatal(err)
	}
	return stream
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func wantCode(t *testing.T, err error, want codes.Code) {
	t.Helper()
	if got := status.Code(err); got != want {
		t.Fatalf("status code = %v (err %v), want %v", got, err, want)
	}
}

func TestHelloTimeout(t *testing.T) {
	_, c := startServer(t, Config{HelloTimeout: 100 * time.Millisecond})
	stream := openStream(t, c)
	_, err := stream.Recv()
	wantCode(t, err, codes.DeadlineExceeded)
}

func TestHelloValidation(t *testing.T) {
	_, c := startServer(t, Config{})

	t.Run("first message is not Hello", func(t *testing.T) {
		stream := openStream(t, c)
		report := &guanlanpb.ClientMessage{Body: &guanlanpb.ClientMessage_Report{Report: &guanlanpb.ReportBatch{}}}
		if err := stream.Send(report); err != nil {
			t.Fatal(err)
		}
		_, err := stream.Recv()
		wantCode(t, err, codes.InvalidArgument)
	})

	t.Run("empty app", func(t *testing.T) {
		stream := connect(t, c, "", "i1")
		_, err := stream.Recv()
		wantCode(t, err, codes.InvalidArgument)
	})

	t.Run("duplicate Hello", func(t *testing.T) {
		stream := connect(t, c, "demo", "i1")
		if err := stream.Send(hello("demo", "i1")); err != nil {
			t.Fatal(err)
		}
		_, err := stream.Recv()
		wantCode(t, err, codes.InvalidArgument)
	})
}

type recordingHandler struct {
	mu   sync.Mutex
	apps []string
	keys []string
}

func (h *recordingHandler) OnReport(app string, counts []*guanlanpb.KeyCount) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, kc := range counts {
		h.apps = append(h.apps, app)
		h.keys = append(h.keys, kc.GetKey())
	}
}

func (h *recordingHandler) HotKeys(string) []*guanlanpb.HotKey { return nil }

func (h *recordingHandler) len() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.keys)
}

func TestReportReachesHandler(t *testing.T) {
	h := &recordingHandler{}
	srv, c := startServer(t, Config{Handler: h})
	stream := connect(t, c, "demo", "i1")

	report := &guanlanpb.ClientMessage{Body: &guanlanpb.ClientMessage_Report{Report: &guanlanpb.ReportBatch{
		Counts: []*guanlanpb.KeyCount{{Key: "item:1", Count: 3}, {Key: "item:2", Count: 1}},
	}}}
	if err := stream.Send(report); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "handler to receive 2 keys", func() bool { return h.len() == 2 })
	if h.apps[0] != "demo" || h.keys[0] != "item:1" || h.keys[1] != "item:2" {
		t.Fatalf("handler got apps=%v keys=%v", h.apps, h.keys)
	}
	if st := srv.Stats(); st.ReportBatches != 1 || st.ReportedKeys != 2 || st.Sessions != 1 {
		t.Fatalf("Stats = %+v", st)
	}
}

func TestBroadcastIsolatedByApp(t *testing.T) {
	srv, c := startServer(t, Config{})
	a1 := connect(t, c, "a", "a1")
	a2 := connect(t, c, "a", "a2")
	connect(t, c, "b", "b1")
	waitFor(t, "3 sessions", func() bool { return len(srv.Sessions()) == 3 })

	msg := &guanlanpb.ServerMessage{Body: &guanlanpb.ServerMessage_Hot{Hot: &guanlanpb.HotKeyBatch{
		Keys: []*guanlanpb.HotKey{{Key: "item:42", TtlMs: 60000, ValueTtlMs: 10000}},
	}}}
	if n := srv.Broadcast("a", msg); n != 2 {
		t.Fatalf("Broadcast reached %d sessions, want 2", n)
	}
	for _, s := range []guanlanpb.Guanlan_ChannelClient{a1, a2} {
		got, err := s.Recv()
		if err != nil {
			t.Fatal(err)
		}
		if k := got.GetHot().GetKeys()[0]; k.GetKey() != "item:42" || k.GetValueTtlMs() != 10000 {
			t.Fatalf("got %v", got)
		}
	}
}

// TestInvalidateBroadcastsEvict：Invalidate RPC 把失效通知广播给同一应用的所有连接，不交给 Handler；
// 缺少 app 或 key 时拒绝。
func TestInvalidateBroadcastsEvict(t *testing.T) {
	h := &recordingHandler{}
	srv, c := startServer(t, Config{Handler: h})
	a1 := connect(t, c, "a", "a1")
	a2 := connect(t, c, "a", "a2")
	b1 := connect(t, c, "b", "b1")
	waitFor(t, "3 sessions", func() bool { return len(srv.Sessions()) == 3 })

	ctx := context.Background()
	for _, req := range []*guanlanpb.InvalidateRequest{{App: "a"}, {Key: "item:42"}} {
		_, err := c.Invalidate(ctx, req)
		wantCode(t, err, codes.InvalidArgument)
	}
	resp, err := c.Invalidate(ctx, &guanlanpb.InvalidateRequest{App: "a", Key: "item:42"})
	if err != nil {
		t.Fatal(err)
	}
	if resp.GetReceivers() != 2 {
		t.Fatalf("Receivers = %d, want 2", resp.GetReceivers())
	}
	for _, s := range []guanlanpb.Guanlan_ChannelClient{a1, a2} {
		got, err := s.Recv()
		if err != nil {
			t.Fatal(err)
		}
		if k := got.GetEvict().GetKey(); k != "item:42" {
			t.Fatalf("got %v, want Evict item:42", got)
		}
	}
	if st := srv.Stats(); st.Invalidations != 1 || st.EvictsSent != 2 {
		t.Fatalf("Invalidations = %d, EvictsSent = %d, want 1 and 2", st.Invalidations, st.EvictsSent)
	}
	if h.len() != 0 {
		t.Fatalf("handler got %d keys from an invalidation", h.len())
	}

	// 另一个应用收不到：给 b 广播一条热 key，b1 收到的第一条消息就是它。
	srv.Broadcast("b", &guanlanpb.ServerMessage{Body: &guanlanpb.ServerMessage_Hot{Hot: &guanlanpb.HotKeyBatch{}}})
	got, err := b1.Recv()
	if err != nil {
		t.Fatal(err)
	}
	if got.GetHot() == nil {
		t.Fatalf("app b got %v, want only its own hot batch", got)
	}
}

func TestCloseEndsSessionsAndRejectsNew(t *testing.T) {
	srv, c := startServer(t, Config{})
	stream := connect(t, c, "demo", "i1")
	waitFor(t, "session", func() bool { return len(srv.Sessions()) == 1 })

	srv.Close()
	_, err := stream.Recv()
	wantCode(t, err, codes.Unavailable)

	_, err = connect(t, c, "demo", "i2").Recv()
	wantCode(t, err, codes.Unavailable)
	waitFor(t, "sessions to drain", func() bool { return len(srv.Sessions()) == 0 })
}

// blockingSender 的 Send 会一直阻塞，直到 release 被关闭，用来模拟消费不动的 SDK。
type blockingSender struct {
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func (b *blockingSender) Send(*guanlanpb.ServerMessage) error {
	b.once.Do(func() { close(b.started) })
	<-b.release
	return nil
}

func TestSlowConsumerIsDisconnected(t *testing.T) {
	sess := newSession(context.Background(), "demo", "slow", 2)
	out := &blockingSender{started: make(chan struct{}), release: make(chan struct{})}
	done := make(chan error, 1)
	go func() { done <- sess.sendLoop(out) }()

	msg := &guanlanpb.ServerMessage{}
	if !sess.enqueue(msg) {
		t.Fatal("first enqueue failed")
	}
	<-out.started // 发送循环取走了第一条，正阻塞在 Send 上

	if !sess.enqueue(msg) || !sess.enqueue(msg) {
		t.Fatal("enqueue failed before the queue was full")
	}
	if sess.enqueue(msg) {
		t.Fatal("enqueue succeeded on a full queue")
	}
	if cause := context.Cause(sess.ctx); !errors.Is(cause, errSlowConsumer) {
		t.Fatalf("cause = %v, want errSlowConsumer", cause)
	}
	if sess.enqueue(msg) {
		t.Fatal("enqueue succeeded on a closed session")
	}

	close(out.release) // 阻塞的 Send 返回后，发送循环应该退出
	select {
	case err := <-done:
		if !errors.Is(err, errSlowConsumer) {
			t.Fatalf("sendLoop returned %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("sendLoop did not exit")
	}
	if got := toStatus(errSlowConsumer); status.Code(got) != codes.ResourceExhausted {
		t.Fatalf("toStatus = %v", got)
	}
}
