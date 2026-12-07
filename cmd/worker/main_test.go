package main

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go.uber.org/goleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	guanlanpb "github.com/ctyuet/guanlan/api/proto"
	"github.com/ctyuet/guanlan/internal/registry"
)

// TestMain 在所有测试结束后检查有没有遗留的协程。
func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

const shutdownTimeout = 5 * time.Second

// startRun 在随机端口上运行 Worker，返回 gRPC 监听地址、触发关闭的函数和 run 的返回值。
func startRun(t *testing.T, rules []registry.Rule) (addr string, stop context.CancelFunc, runErr <-chan error) {
	t.Helper()
	addr, _, stop, runErr = startRunWithDebug(t, rules, false)
	return addr, stop, runErr
}

// startRunWithDebug 和 startRun 相同；debug 为 true 时同时在随机端口上开启调试接口，返回它的地址。
func startRunWithDebug(t *testing.T, rules []registry.Rule, debug bool) (addr, debugAddr string, stop context.CancelFunc, runErr <-chan error) {
	t.Helper()
	return startRunConfig(t, config{rules: rules, shutdownTimeout: shutdownTimeout}, debug)
}

// startRunConfig 用给定的配置运行 Worker。
func startRunConfig(t *testing.T, cfg config, debug bool) (addr, debugAddr string, stop context.CancelFunc, runErr <-chan error) {
	t.Helper()
	lis := listenLocal(t)
	var debugLis net.Listener
	if debug {
		debugLis = listenLocal(t)
		debugAddr = debugLis.Addr().String()
	}
	ctx, stop := context.WithCancel(context.Background())
	errc := make(chan error, 1)
	go func() {
		errc <- run(ctx, slog.New(slog.DiscardHandler), lis, debugLis, cfg)
		close(errc) // 测试和 Cleanup 都可能读它：读走返回值之后，再读会立即返回
	}()
	t.Cleanup(func() {
		stop()
		<-errc
	})
	return lis.Addr().String(), debugAddr, stop, errc
}

func listenLocal(t *testing.T) net.Listener {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	return lis
}

// openChannel 连上 Worker 并发送 Hello。流最多存活 5 秒，行为出错时 Recv 会超时报错，而不是一直卡住。
func openChannel(t *testing.T, addr string) guanlanpb.Guanlan_ChannelClient {
	t.Helper()
	cc, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cc.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	stream, err := guanlanpb.NewGuanlanClient(cc).Channel(ctx, grpc.WaitForReady(true))
	if err != nil {
		t.Fatal(err)
	}
	hello := &guanlanpb.ClientMessage{Body: &guanlanpb.ClientMessage_Hello{Hello: &guanlanpb.Hello{App: "demo", InstanceId: "i1"}}}
	if err := stream.Send(hello); err != nil {
		t.Fatal(err)
	}
	return stream
}

// TestShutdownWithOpenStreams 验证有双向流存在时，Worker 能在远小于超时时间内关闭。
// 只调用 GracefulStop 的话，双向流不会自己结束，这里会一直等到 shutdownTimeout。
func TestShutdownWithOpenStreams(t *testing.T) {
	addr, stop, runErr := startRun(t, nil)
	stream := openChannel(t, addr)
	time.Sleep(100 * time.Millisecond) // 让 Worker 登记这条连接

	start := time.Now()
	stop()
	select {
	case err := <-runErr:
		if err != nil {
			t.Fatalf("run returned %v", err)
		}
	case <-time.After(shutdownTimeout):
		t.Fatal("worker did not stop before the shutdown timeout")
	}
	if took := time.Since(start); took > time.Second {
		t.Fatalf("shutdown took %v, want well under %v", took, shutdownTimeout)
	}
	if _, err := stream.Recv(); status.Code(err) != codes.Unavailable {
		t.Fatalf("stream ended with %v, want Unavailable", err)
	}
}

// TestRunPushesHotKeys 走一遍 Worker 的完整装配：从文件加载规则，判热结果经广播推给 SDK。
// 判热模块如果没有接到广播上，这里收不到推送。
func TestRunPushesHotKeys(t *testing.T) {
	path := filepath.Join(t.TempDir(), "rules.json")
	rulesJSON := `[{"app":"demo","prefix":"item:","window_ms":1000,"threshold":500,"hot_ttl_ms":60000,"value_ttl_ms":10000}]`
	if err := os.WriteFile(path, []byte(rulesJSON), 0o600); err != nil {
		t.Fatal(err)
	}
	rules, err := loadRules(path)
	if err != nil {
		t.Fatalf("loadRules: %v", err)
	}

	addr, _, _ := startRun(t, rules)
	stream := openChannel(t, addr)
	report := &guanlanpb.ClientMessage{Body: &guanlanpb.ClientMessage_Report{Report: &guanlanpb.ReportBatch{
		Counts: []*guanlanpb.KeyCount{{Key: "item:1", Count: 600}, {Key: "user:1", Count: 600}},
	}}}
	if err := stream.Send(report); err != nil {
		t.Fatal(err)
	}
	msg, err := stream.Recv()
	if err != nil {
		t.Fatalf("waiting for the hot key push: %v", err)
	}
	keys := msg.GetHot().GetKeys()
	if len(keys) != 1 || keys[0].GetKey() != "item:1" || keys[0].GetValueTtlMs() != 10_000 {
		t.Fatalf("pushed %v, want only item:1 (user:1 has no rule)", keys)
	}
}

func TestLoadRules(t *testing.T) {
	if rules, err := loadRules(""); err != nil || rules != nil {
		t.Fatalf(`loadRules("") = %v, %v; want no rules and no error`, rules, err)
	}
	if _, err := loadRules(filepath.Join(t.TempDir(), "missing.json")); err == nil {
		t.Fatal("loadRules accepted a missing file")
	}
}

// TestRunServesDebug：调试接口在单独的端口上，能看到连接和判热结果；Worker 关闭后端口随之关闭。
func TestRunServesDebug(t *testing.T) {
	rules := []registry.Rule{{App: "demo", Prefix: "item:", WindowMs: 1000, Threshold: 500, HotTTLMs: 60_000, ValueTTLMs: 10_000}}
	addr, debugAddr, stop, runErr := startRunWithDebug(t, rules, true)
	stream := openChannel(t, addr)
	report := &guanlanpb.ClientMessage{Body: &guanlanpb.ClientMessage_Report{Report: &guanlanpb.ReportBatch{
		Counts: []*guanlanpb.KeyCount{{Key: "item:1", Count: 600}},
	}}}
	if err := stream.Send(report); err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Recv(); err != nil { // 收到推送，说明已经判热
		t.Fatalf("waiting for the hot key push: %v", err)
	}

	// 不复用连接：测试结束时不能留下空闲连接的协程。
	hc := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}, Timeout: 5 * time.Second}
	fetch := func(path string) string {
		t.Helper()
		resp, err := hc.Get("http://" + debugAddr + path)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		if err != nil || resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s: status %d, err %v", path, resp.StatusCode, err)
		}
		return string(body)
	}
	if body := fetch("/debug/hotkeys?app=demo"); !strings.Contains(body, `"key": "item:1"`) {
		t.Fatalf("/debug/hotkeys = %s, want item:1", body)
	}
	if body := fetch("/debug/stats"); !strings.Contains(body, `"sessions": 1`) {
		t.Fatalf("/debug/stats = %s, want 1 session", body)
	}

	stop()
	if err := <-runErr; err != nil {
		t.Fatalf("run returned %v", err)
	}
	if _, err := hc.Get("http://" + debugAddr + "/debug/stats"); err == nil {
		t.Fatal("debug port still serving after the worker stopped")
	}
}

// fakeRegistration 记录被撤销的时刻。
type fakeRegistration struct {
	closed   chan struct{}
	closedAt time.Time
}

func (r *fakeRegistration) Close(context.Context) error {
	r.closedAt = time.Now()
	close(r.closed)
	return nil
}

// TestShutdownDeregistersFirst 验证关闭顺序：先撤销注册，等 deregisterWait 期间照常处理上报和推送，之后才关闭连接。
func TestShutdownDeregistersFirst(t *testing.T) {
	const wait = 300 * time.Millisecond
	reg := &fakeRegistration{closed: make(chan struct{})}
	registered := make(chan struct{})
	cfg := config{
		rules:           []registry.Rule{{App: "demo", Prefix: "item:", WindowMs: 1000, Threshold: 500, HotTTLMs: 60_000, ValueTTLMs: 10_000}},
		shutdownTimeout: shutdownTimeout,
		deregisterWait:  wait,
		register: func() (registration, error) {
			close(registered)
			return reg, nil
		},
	}
	addr, _, stop, runErr := startRunConfig(t, cfg, false)
	<-registered
	stream := openChannel(t, addr)
	time.Sleep(100 * time.Millisecond) // 让 Worker 登记这条连接

	stop()
	select {
	case <-reg.closed:
	case <-time.After(time.Second):
		t.Fatal("registration was not closed on shutdown")
	}

	// 已经撤销注册，但还在等待期内：上报照常处理，判热结果照常推送。
	report := &guanlanpb.ClientMessage{Body: &guanlanpb.ClientMessage_Report{Report: &guanlanpb.ReportBatch{
		Counts: []*guanlanpb.KeyCount{{Key: "item:1", Count: 600}},
	}}}
	if err := stream.Send(report); err != nil {
		t.Fatal(err)
	}
	if msg, err := stream.Recv(); err != nil || len(msg.GetHot().GetKeys()) != 1 {
		t.Fatalf("during the deregister wait: got %v, %v; want a hot key push", msg, err)
	}

	if _, err := stream.Recv(); status.Code(err) != codes.Unavailable {
		t.Fatalf("stream ended with %v, want Unavailable", err)
	}
	if gap := time.Since(reg.closedAt); gap < wait {
		t.Fatalf("stream closed %v after deregistering, want at least %v", gap, wait)
	}
	if err := <-runErr; err != nil {
		t.Fatalf("run returned %v", err)
	}
}

func TestAdvertiseAddr(t *testing.T) {
	cases := []struct {
		advertise, listen, want string
		wantErr                 bool
	}{
		{"worker-1:7700", ":7700", "worker-1:7700", false},
		{"", "127.0.0.1:7700", "127.0.0.1:7700", false},
		{"", "worker-1:7700", "worker-1:7700", false},
		{"", ":7700", "", true},
		{"", "0.0.0.0:7700", "", true},
		{"", "[::]:7700", "", true},
		{"", "bad", "", true},
	}
	for _, c := range cases {
		got, err := advertiseAddr(c.advertise, c.listen)
		if got != c.want || (err != nil) != c.wantErr {
			t.Errorf("advertiseAddr(%q, %q) = %q, %v; want %q, error %v", c.advertise, c.listen, got, err, c.want, c.wantErr)
		}
	}
}
