package etcd

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/goleak"
	"go.uber.org/zap"
	"google.golang.org/grpc"

	"github.com/ctyuet/guanlan"
	guanlanpb "github.com/ctyuet/guanlan/api/proto"
	"github.com/ctyuet/guanlan/internal/worker"
)

var _ guanlan.Discovery = (*Discovery)(nil)

var discardLogger = slog.New(slog.DiscardHandler)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

// testClient 连接 GUANLAN_ETCD 指定的 etcd（逗号分隔的地址），没有设置时跳过测试。
// 每个测试用自己的前缀，结束时删除前缀下的所有 key。
func testClient(t *testing.T) (*clientv3.Client, string) {
	t.Helper()
	endpoints := os.Getenv("GUANLAN_ETCD")
	if endpoints == "" {
		t.Skip("GUANLAN_ETCD is not set; skipping tests that need a real etcd")
	}
	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   strings.Split(endpoints, ","),
		DialTimeout: 3 * time.Second,
		Logger:      zap.NewNop(),
	})
	if err != nil {
		t.Fatal(err)
	}
	prefix := fmt.Sprintf("/guanlan-test/%s-%d/", t.Name(), time.Now().UnixNano())
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if _, err := cli.Delete(ctx, prefix, clientv3.WithPrefix()); err != nil {
			t.Errorf("clean up %s: %v", prefix, err)
		}
		cli.Close()
	})
	return cli, prefix
}

func put(t *testing.T, cli *clientv3.Client, key, val string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, err := cli.Put(ctx, key, val); err != nil {
		t.Fatal(err)
	}
}

func del(t *testing.T, cli *clientv3.Client, key string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, err := cli.Delete(ctx, key); err != nil {
		t.Fatal(err)
	}
}

// watch 启动 Discovery，测试结束时停止。
func watch(t *testing.T, cli *clientv3.Client, prefix string) <-chan []string {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	ch := NewDiscovery(cli, WithPrefix(prefix), WithLogger(discardLogger)).Watch(ctx)
	t.Cleanup(func() {
		cancel()
		for range ch { // 等后台协程退出
		}
	})
	return ch
}

// expectPush 等下一次推送，要求它等于 want。
func expectPush(t *testing.T, ch <-chan []string, within time.Duration, want ...string) {
	t.Helper()
	if want == nil {
		want = []string{}
	}
	select {
	case got, ok := <-ch:
		if !ok {
			t.Fatalf("channel closed, want push %v", want)
		}
		if !slices.Equal(got, want) {
			t.Fatalf("pushed %v, want %v", got, want)
		}
	case <-time.After(within):
		t.Fatalf("no push within %v, want %v", within, want)
	}
}

// expectNoPush 要求 d 时间内没有推送。
func expectNoPush(t *testing.T, ch <-chan []string, d time.Duration) {
	t.Helper()
	select {
	case got := <-ch:
		t.Fatalf("unexpected push %v", got)
	case <-time.After(d):
	}
}

func TestDiscoveryFollowsKeys(t *testing.T) {
	cli, prefix := testClient(t)
	put(t, cli, prefix+"a", "a:7700")
	put(t, cli, prefix+"b", "b:7700")

	ch := watch(t, cli, prefix)
	expectPush(t, ch, 3*time.Second, "a:7700", "b:7700")

	put(t, cli, prefix+"c", "c:7700")
	expectPush(t, ch, 3*time.Second, "a:7700", "b:7700", "c:7700")

	del(t, cli, prefix+"a")
	expectPush(t, ch, 3*time.Second, "b:7700", "c:7700")

	// 地址集合没有变化的写入（例如重新注册）不推送；前缀之外的 key 不影响列表。
	put(t, cli, prefix+"b", "b:7700")
	put(t, cli, strings.TrimSuffix(prefix, "/")+"-other/x", "x:7700")
	expectNoPush(t, ch, 300*time.Millisecond)
	del(t, cli, strings.TrimSuffix(prefix, "/")+"-other/x")
}

func TestDiscoveryEmptyThenRegister(t *testing.T) {
	cli, prefix := testClient(t)
	ch := watch(t, cli, prefix)
	expectPush(t, ch, 3*time.Second) // 还没有 Worker：推送空列表

	r, err := Register(cli, "w1:7700", WithPrefix(prefix), WithTTL(2*time.Second), WithLogger(discardLogger))
	if err != nil {
		t.Fatal(err)
	}
	expectPush(t, ch, 3*time.Second, "w1:7700")
	waitRegistered(t, r, "after the key appeared")
	if r.Key() != prefix+"w1:7700" {
		t.Fatalf("Key() = %q", r.Key())
	}

	// 超过 TTL 仍然在列表里：后台在续约。
	expectNoPush(t, ch, 3*time.Second)
	if !r.Registered() {
		t.Fatal("Registered() = false after renewals")
	}

	// Close 撤销租约，key 立即删除，不用等 TTL。
	start := time.Now()
	if err := r.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	expectPush(t, ch, time.Second)
	if took := time.Since(start); took >= time.Second {
		t.Fatalf("deregistration took %v, want well under the TTL", took)
	}
	if r.Registered() {
		t.Fatal("Registered() = true after Close")
	}
	if err := r.Close(context.Background()); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

// TestRegisterRecoversLostLease 模拟租约丢失（例如 etcd 重启、网络断开超过 TTL）：
// 从外面撤销租约，key 被删除；下一次检查时重新注册。
func TestRegisterRecoversLostLease(t *testing.T) {
	cli, prefix := testClient(t)
	ch := watch(t, cli, prefix)
	expectPush(t, ch, 3*time.Second)

	r, err := Register(cli, "w1:7700", WithPrefix(prefix), WithTTL(2*time.Second), WithLogger(discardLogger))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close(context.Background())
	expectPush(t, ch, 3*time.Second, "w1:7700")

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	resp, err := cli.Get(ctx, r.Key())
	if err != nil || len(resp.Kvs) != 1 {
		t.Fatalf("get %s: %v, %d keys", r.Key(), err, len(resp.Kvs))
	}
	if _, err := cli.Revoke(ctx, clientv3.LeaseID(resp.Kvs[0].Lease)); err != nil {
		t.Fatal(err)
	}
	expectPush(t, ch, time.Second)
	expectPush(t, ch, 3*time.Second, "w1:7700") // 续约间隔是 TTL 的三分之一
}

// TestHealthCheckStopsRenewal：自检失败时不续约，租约过期后被摘除；自检恢复后重新注册。
func TestHealthCheckStopsRenewal(t *testing.T) {
	cli, prefix := testClient(t)
	ch := watch(t, cli, prefix)
	expectPush(t, ch, 3*time.Second)

	var healthy atomic.Bool
	healthy.Store(true)
	check := func(context.Context) error {
		if !healthy.Load() {
			return fmt.Errorf("stuck")
		}
		return nil
	}
	r, err := Register(cli, "w1:7700", WithPrefix(prefix), WithTTL(2*time.Second),
		WithHealthCheck(check), WithLogger(discardLogger))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close(context.Background())
	expectPush(t, ch, 3*time.Second, "w1:7700")

	healthy.Store(false)
	start := time.Now()
	expectPush(t, ch, 5*time.Second) // 最长：上一次续约后的 TTL（2s），再加 etcd 检查过期的延迟
	t.Logf("removed %v after the health check started failing", time.Since(start).Round(time.Millisecond))
	if r.Registered() {
		t.Fatal("Registered() = true after the lease expired")
	}

	healthy.Store(true)
	expectPush(t, ch, 3*time.Second, "w1:7700")
	waitRegistered(t, r, "after re-registering")
}

func TestRegisterValidation(t *testing.T) {
	if _, err := Register(nil, "w1:7700"); err == nil {
		t.Error("Register with a nil client succeeded")
	}
	cli, err := clientv3.New(clientv3.Config{Endpoints: []string{"127.0.0.1:1"}, Logger: zap.NewNop()})
	if err != nil {
		t.Fatal(err)
	}
	defer cli.Close()
	if _, err := Register(cli, ""); err == nil {
		t.Error("Register with an empty address succeeded")
	}
}

// TestClientFollowsEtcd 端到端：Worker 在真实的 TCP 端口上服务并注册到 etcd，
// SDK 通过 etcd 发现它、连上它；Worker 注销后，SDK 把它移出哈希环、关闭连接。
func TestClientFollowsEtcd(t *testing.T) {
	cli, prefix := testClient(t)

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := worker.NewServer(worker.Config{Logger: discardLogger})
	gs := grpc.NewServer(worker.ServerOptions()...)
	guanlanpb.RegisterGuanlanServer(gs, srv)
	go gs.Serve(lis)
	defer func() {
		srv.Close()
		gs.Stop()
	}()

	c, err := guanlan.NewClient(guanlan.WithApp("demo"), guanlan.WithLogger(discardLogger),
		guanlan.WithDiscovery(NewDiscovery(cli, WithPrefix(prefix), WithLogger(discardLogger))))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	r, err := Register(cli, lis.Addr().String(), WithPrefix(prefix), WithTTL(2*time.Second), WithLogger(discardLogger))
	if err != nil {
		t.Fatal(err)
	}
	waitUntil(t, "the client to connect to the registered worker", func() bool {
		st := c.Stats()
		return st.Workers == 1 && st.ConnectedWorkers == 1 && len(srv.Sessions()) == 1
	})

	if err := r.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, "the client to drop the deregistered worker", func() bool {
		st := c.Stats()
		return st.Workers == 0 && st.ConnectedWorkers == 0 && st.WorkerChanges == 2 && len(srv.Sessions()) == 0
	})
}

func waitUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after 5s waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// stuckHandler 在 stuck 时让新连接的全量下发卡住，模拟 Worker 的判热模块死锁（“假死”）。
type stuckHandler struct {
	stuck   atomic.Bool
	release chan struct{}
}

func (h *stuckHandler) OnReport(string, []*guanlanpb.KeyCount) {}

func (h *stuckHandler) HotKeys(string) []*guanlanpb.HotKey {
	if h.stuck.Load() {
		<-h.release
	}
	return nil
}

// TestStuckWorkerIsRemoved 验证假死退化为宕机：Worker 进程还在、租约本可以续，但 gRPC 处理卡住了；
// 续约前的自检失败，租约过期后 SDK 把它摘除。恢复之后自检通过，重新注册。
func TestStuckWorkerIsRemoved(t *testing.T) {
	cli, prefix := testClient(t)
	h := &stuckHandler{release: make(chan struct{})}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := worker.NewServer(worker.Config{Logger: discardLogger, Handler: h})
	gs := grpc.NewServer(worker.ServerOptions()...)
	guanlanpb.RegisterGuanlanServer(gs, srv)
	go gs.Serve(lis)
	defer func() {
		srv.Close()
		gs.Stop()
	}()
	checker, err := worker.NewSelfChecker(worker.LoopbackAddr(lis.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer checker.Close()

	ch := watch(t, cli, prefix)
	expectPush(t, ch, 3*time.Second)
	r, err := Register(cli, lis.Addr().String(), WithPrefix(prefix), WithTTL(2*time.Second),
		WithHealthCheck(checker.Check), WithLogger(discardLogger))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close(context.Background())
	expectPush(t, ch, 3*time.Second, lis.Addr().String())

	h.stuck.Store(true)
	start := time.Now()
	expectPush(t, ch, 5*time.Second)
	t.Logf("stuck worker removed %v after it got stuck", time.Since(start).Round(time.Millisecond))
	if st := checker.Stats(); st.Failures == 0 {
		t.Fatalf("self check stats = %+v, want failures", st)
	}

	h.stuck.Store(false)
	close(h.release) // 放走卡住的自检连接
	expectPush(t, ch, 3*time.Second, lis.Addr().String())
}

// waitRegistered 等 Registered() 变成 true。Put 返回之后后台协程才更新状态，
// watch 有可能先看到 key，所以看到 key 之后还要等一小会儿。
func waitRegistered(t *testing.T, r *Registration, when string) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for !r.Registered() {
		if time.Now().After(deadline) {
			t.Fatalf("Registered() = false %s", when)
		}
		time.Sleep(5 * time.Millisecond)
	}
}
