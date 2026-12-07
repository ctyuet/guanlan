package worker

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"

	guanlanpb "github.com/ctyuet/guanlan/api/proto"
)

// stuckHandler 在 stuck 时让 HotKeys 卡住，模拟判热模块死锁：新连接的全量下发会一直等下去。
type stuckHandler struct {
	mu      sync.Mutex
	stuck   bool
	release chan struct{}
}

func newStuckHandler() *stuckHandler { return &stuckHandler{release: make(chan struct{})} }

func (h *stuckHandler) OnReport(string, []*guanlanpb.KeyCount) {}

func (h *stuckHandler) HotKeys(string) []*guanlanpb.HotKey {
	h.mu.Lock()
	stuck, release := h.stuck, h.release
	h.mu.Unlock()
	if stuck {
		<-release
	}
	return nil
}

func (h *stuckHandler) setStuck(stuck bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.stuck && !stuck {
		close(h.release) // 放走卡住的调用
		h.release = make(chan struct{})
	}
	h.stuck = stuck
}

// startTCPServer 在本机随机端口上运行 Worker 的 gRPC 服务。自检走真实的 TCP 连接。
func startTCPServer(t *testing.T, h Handler) (*Server, *grpc.Server, net.Listener) {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := NewServer(Config{Logger: discardLogger, Handler: h})
	gs := grpc.NewServer(ServerOptions()...)
	guanlanpb.RegisterGuanlanServer(gs, srv)
	go gs.Serve(lis)
	t.Cleanup(func() {
		srv.Close()
		gs.Stop()
	})
	return srv, gs, lis
}

func newSelfChecker(t *testing.T, lis net.Listener) *SelfChecker {
	t.Helper()
	c, err := NewSelfChecker(LoopbackAddr(lis.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

func check(c *SelfChecker, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return c.Check(ctx)
}

func TestSelfCheckHealthy(t *testing.T) {
	srv, _, lis := startTCPServer(t, nil)
	c := newSelfChecker(t, lis)
	for range 3 {
		if err := check(c, 2*time.Second); err != nil {
			t.Fatalf("self check on a healthy worker: %v", err)
		}
	}
	if st := c.Stats(); st.Checks != 3 || st.Failures != 0 || !st.LastSucceeded || st.LastError != "" {
		t.Fatalf("Stats() = %+v, want 3 successful checks", st)
	}
	// 自检连接不计入连接数，也不产生上报。
	if st := srv.Stats(); st.Sessions != 0 || st.ReportBatches != 0 {
		t.Fatalf("server Stats() = %+v, want no sessions and no reports from self checks", st)
	}
}

// TestSelfCheckDetectsStuckWorker：Worker 卡住时自检超时失败；恢复后自检重新通过。
func TestSelfCheckDetectsStuckWorker(t *testing.T) {
	h := newStuckHandler()
	_, _, lis := startTCPServer(t, h)
	c := newSelfChecker(t, lis)
	if err := check(c, 2*time.Second); err != nil {
		t.Fatalf("self check before getting stuck: %v", err)
	}

	h.setStuck(true)
	start := time.Now()
	if err := check(c, 300*time.Millisecond); err == nil {
		t.Fatal("self check passed while the worker was stuck")
	}
	if took := time.Since(start); took > time.Second {
		t.Fatalf("failed self check took %v, want about the 300ms timeout", took)
	}
	if st := c.Stats(); st.Failures != 1 || st.LastSucceeded || st.LastError == "" {
		t.Fatalf("Stats() = %+v, want one failure with its error", st)
	}

	h.setStuck(false)
	if err := check(c, 2*time.Second); err != nil {
		t.Fatalf("self check after recovering: %v", err)
	}
}

func TestSelfCheckWorkerDown(t *testing.T) {
	_, gs, lis := startTCPServer(t, nil)
	c := newSelfChecker(t, lis)
	gs.Stop()
	if err := check(c, time.Second); err == nil {
		t.Fatal("self check passed after the gRPC server stopped")
	}
}

func TestLoopbackAddr(t *testing.T) {
	cases := []struct {
		addr net.Addr
		want string
	}{
		{&net.TCPAddr{IP: net.IPv4zero, Port: 7700}, "127.0.0.1:7700"},
		{&net.TCPAddr{IP: net.IPv6unspecified, Port: 7700}, "127.0.0.1:7700"},
		{&net.TCPAddr{Port: 7700}, "127.0.0.1:7700"},
		{&net.TCPAddr{IP: net.IPv4(10, 0, 0, 5), Port: 7700}, "10.0.0.5:7700"},
		{&net.TCPAddr{IP: net.IPv6loopback, Port: 7700}, "[::1]:7700"},
	}
	for _, c := range cases {
		if got := LoopbackAddr(c.addr); got != c.want {
			t.Errorf("LoopbackAddr(%v) = %q, want %q", c.addr, got, c.want)
		}
	}
}
