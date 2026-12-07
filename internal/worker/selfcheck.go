package worker

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	guanlanpb "github.com/ctyuet/guanlan/api/proto"
)

// SelfCheckApp 是自检连接使用的应用名。这类连接不计入 Sessions 和 Stats，连接日志降为 Debug 级别。
const SelfCheckApp = "_guanlan_selfcheck"

// SelfChecker 通过本机回环地址连接 Worker 自己的 gRPC 端口，像 SDK 一样走一遍连接流程：
// 发送 Hello，然后半关闭，等 Worker 正常结束这条流。
//
// 能正常结束，说明这些环节都是通的：gRPC 接受新流，Server 登记连接（Server 的锁），
// 全量下发热 key（遍历判热模块所有分片的锁），接收循环读到结束，发送循环正常退出。
// 任何一环卡住（死锁、长时间 GC、协程耗尽），Check 都会超时返回错误。
//
// 自检不发送上报，不影响上报和判热的计数。
type SelfChecker struct {
	cc *grpc.ClientConn

	checks   atomic.Uint64
	failures atomic.Uint64
	mu       sync.Mutex
	lastErr  error
	lastTook time.Duration
}

// SelfCheckStats 是自检的计数，供调试接口使用。
type SelfCheckStats struct {
	Checks        uint64  `json:"checks"`
	Failures      uint64  `json:"failures"`
	LastError     string  `json:"last_error,omitempty"`
	LastTookMs    float64 `json:"last_took_ms"`
	LastSucceeded bool    `json:"last_succeeded"`
}

// NewSelfChecker 创建连接 addr 的自检器。addr 应该是 Worker 监听端口的本机回环地址，见 LoopbackAddr。
// 连接是惰性建立的，创建时不会失败于网络问题。
func NewSelfChecker(addr string) (*SelfChecker, error) {
	cc, err := grpc.NewClient("passthrough:///"+addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	return &SelfChecker{cc: cc}, nil
}

// LoopbackAddr 把监听地址转换成本机可以连接的地址：监听在所有网卡（0.0.0.0、::）时用 127.0.0.1。
func LoopbackAddr(lis net.Addr) string {
	tcp, ok := lis.(*net.TCPAddr)
	if !ok {
		return lis.String()
	}
	ip := tcp.IP
	if ip == nil || ip.IsUnspecified() {
		ip = net.IPv4(127, 0, 0, 1)
	}
	return net.JoinHostPort(ip.String(), fmt.Sprint(tcp.Port))
}

// Check 做一次自检，ctx 决定最长等待时间。
func (c *SelfChecker) Check(ctx context.Context) error {
	start := time.Now()
	err := c.check(ctx)
	c.checks.Add(1)
	if err != nil {
		c.failures.Add(1)
	}
	c.mu.Lock()
	c.lastErr, c.lastTook = err, time.Since(start)
	c.mu.Unlock()
	return err
}

func (c *SelfChecker) check(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel() // 出错返回时结束这条流
	stream, err := guanlanpb.NewGuanlanClient(c.cc).Channel(ctx)
	if err != nil {
		return fmt.Errorf("self check: open stream: %w", err)
	}
	hello := &guanlanpb.ClientMessage{Body: &guanlanpb.ClientMessage_Hello{
		Hello: &guanlanpb.Hello{App: SelfCheckApp, InstanceId: "self-check"},
	}}
	if err := stream.Send(hello); err != nil {
		return fmt.Errorf("self check: send hello: %w", err)
	}
	if err := stream.CloseSend(); err != nil {
		return fmt.Errorf("self check: close send: %w", err)
	}
	for {
		// 自检应用没有热 key，正常情况下直接收到流的结束；收到消息也没关系，继续读到结束。
		_, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("self check: %w", err)
		}
	}
}

// Stats 返回自检的计数。
func (c *SelfChecker) Stats() SelfCheckStats {
	c.mu.Lock()
	defer c.mu.Unlock()
	st := SelfCheckStats{
		Checks:     c.checks.Load(),
		Failures:   c.failures.Load(),
		LastTookMs: float64(c.lastTook.Microseconds()) / 1000,
	}
	if c.lastErr != nil {
		st.LastError = c.lastErr.Error()
	}
	st.LastSucceeded = st.Checks > 0 && c.lastErr == nil
	return st
}

// Close 关闭自检用的连接。
func (c *SelfChecker) Close() error { return c.cc.Close() }
