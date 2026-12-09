// Package worker 实现观澜的 Worker：接收 SDK 上报的访问计数、判热，并把热 key 推送给 SDK。
//
// 每个 SDK 实例与 Worker 之间保持一条 gRPC 双向流（Channel）。
package worker

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/status"

	guanlanpb "github.com/ctyuet/guanlan/api/proto"
)

// MaxMsgSize 是 Worker 单条消息的最大接收大小。SDK 按批发送并限制 key 长度，
// 单条上报远小于这个值。
const MaxMsgSize = 4 << 20

// ServerOptions 返回 Worker 的 gRPC 服务端参数。
//
// keepalive 的 EnforcementPolicy 必须和 SDK 的 ping 间隔（10 秒）配套：
// 服务端默认只允许每 5 分钟一次 ping，客户端 ping 得更勤会被以 too_many_pings 断开。
func ServerOptions() []grpc.ServerOption {
	return []grpc.ServerOption{
		grpc.KeepaliveParams(keepalive.ServerParameters{
			Time:    10 * time.Second, // 定期 ping 客户端，及时清理已死的 SDK 连接
			Timeout: 3 * time.Second,
		}),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
			MinTime:             5 * time.Second,
			PermitWithoutStream: true,
		}),
		grpc.MaxRecvMsgSize(MaxMsgSize),
	}
}

// Handler 处理 SDK 的上报，并提供当前的热 key 集合。
type Handler interface {
	// OnReport 处理一批上报。同一个 session 的上报按到达顺序串行调用，不同 session 之间并发调用。
	OnReport(app string, counts []*guanlanpb.KeyCount)
	// HotKeys 返回应用当前的热 key 及剩余有效期。新连接建立时全量下发给它，
	// 新实例不用等到下一轮判热。
	HotKeys(app string) []*guanlanpb.HotKey
}

type nopHandler struct{}

func (nopHandler) OnReport(string, []*guanlanpb.KeyCount) {}
func (nopHandler) HotKeys(string) []*guanlanpb.HotKey     { return nil }

// maxHotKeysPerBatch 是单条 HotKeyBatch 最多包含的热 key 数。
const maxHotKeysPerBatch = 1000

// hotKeyBatches 把热 key 按 maxHotKeysPerBatch 拆成多条 HotKeyBatch 消息。
func hotKeyBatches(keys []*guanlanpb.HotKey) []*guanlanpb.ServerMessage {
	var out []*guanlanpb.ServerMessage
	for len(keys) > 0 {
		n := min(len(keys), maxHotKeysPerBatch)
		out = append(out, &guanlanpb.ServerMessage{Body: &guanlanpb.ServerMessage_Hot{Hot: &guanlanpb.HotKeyBatch{Keys: keys[:n]}}})
		keys = keys[n:]
	}
	return out
}

// Config 是 Server 的配置，零值字段使用默认值。
type Config struct {
	HelloTimeout  time.Duration // 等待第一条 Hello 的时间，默认 5 秒
	SendQueueSize int           // 每个 session 的发送队列长度，默认 1024
	Handler       Handler       // 默认丢弃上报
	Logger        *slog.Logger  // 默认 slog.Default()
}

// SessionInfo 描述一条已建立的 SDK 连接。
type SessionInfo struct {
	App         string
	InstanceID  string
	ConnectedAt time.Time
}

// Stats 是 Server 的计数器快照。
type Stats struct {
	Sessions       int    `json:"sessions"`         // 当前连接数
	ReportBatches  uint64 `json:"report_batches"`   // 收到的上报批次数
	ReportedKeys   uint64 `json:"reported_keys"`    // 收到的 key 条数（每个 KeyCount 算一条）
	SlowDisconnect uint64 `json:"slow_disconnects"` // 因发送队列满被断开的连接数
	Invalidations  uint64 `json:"invalidations"`    // 收到的失效消息数
	EvictsSent     uint64 `json:"evicts_sent"`      // 广播出去的失效通知数，每个收到的连接算一条
}

// Server 实现 guanlanpb.GuanlanServer。
type Server struct {
	guanlanpb.UnimplementedGuanlanServer

	cfg    Config
	logger *slog.Logger

	mu     sync.Mutex
	closed bool
	apps   map[string]map[*session]struct{} // 按应用隔离：热 key 只广播给同一应用的实例

	reportBatches  atomic.Uint64
	reportedKeys   atomic.Uint64
	slowDisconnect atomic.Uint64
	invalidations  atomic.Uint64
	evictsSent     atomic.Uint64
}

// NewServer 创建 Server。
func NewServer(cfg Config) *Server {
	if cfg.HelloTimeout <= 0 {
		cfg.HelloTimeout = 5 * time.Second
	}
	if cfg.SendQueueSize <= 0 {
		cfg.SendQueueSize = 1024
	}
	if cfg.Handler == nil {
		cfg.Handler = nopHandler{}
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &Server{
		cfg:    cfg,
		logger: cfg.Logger,
		apps:   make(map[string]map[*session]struct{}),
	}
}

// Channel 处理一条 SDK 连接。
//
// 发送在 handler 自己的协程里进行，接收放在单独的协程里：handler 返回后，
// 只可能还有一个阻塞中的 Recv（流结束时会返回），不会出现 handler 返回后还在 Send 的情况。
func (s *Server) Channel(stream guanlanpb.Guanlan_ChannelServer) error {
	hello, err := s.recvHello(stream)
	if err != nil {
		return err
	}

	sess := newSession(stream.Context(), hello.GetApp(), hello.GetInstanceId(), s.cfg.SendQueueSize)
	defer sess.cancel(nil)
	if !s.register(sess) {
		return status.Error(codes.Unavailable, errServerClosing.Error())
	}
	defer s.unregister(sess)

	// 全量下发当前热 key。必须在登记之后取快照：登记之后才判热的 key 会通过广播发给这个连接，
	// 登记之前已经是热 key 的都在快照里，两者之间没有缺口。广播和快照可能重复，重复推送没有副作用。
	hot := s.cfg.Handler.HotKeys(sess.app)
	for _, msg := range hotKeyBatches(hot) {
		if !sess.enqueue(msg) {
			break
		}
	}

	log := s.logger.With("app", sess.app, "instance", sess.instanceID)
	level := slog.LevelInfo
	if sess.app == SelfCheckApp {
		level = slog.LevelDebug // 自检每隔几秒连一次，不刷屏
	}
	log.Log(sess.ctx, level, "sdk connected", "hot_keys_synced", len(hot))

	go s.recvLoop(stream, sess)
	err = sess.sendLoop(stream)

	if errors.Is(err, errSlowConsumer) {
		s.slowDisconnect.Add(1)
	}
	log.Log(sess.ctx, level, "sdk disconnected", "reason", err, "duration", time.Since(sess.connectedAt).Round(time.Millisecond))
	return toStatus(err)
}

// recvHello 读取第一条消息，它必须是带 app 的 Hello，并在 HelloTimeout 内到达。
func (s *Server) recvHello(stream guanlanpb.Guanlan_ChannelServer) (*guanlanpb.Hello, error) {
	type result struct {
		msg *guanlanpb.ClientMessage
		err error
	}
	ch := make(chan result, 1)
	go func() {
		msg, err := stream.Recv()
		ch <- result{msg, err}
	}()

	timer := time.NewTimer(s.cfg.HelloTimeout)
	defer timer.Stop()
	select {
	case r := <-ch:
		if r.err != nil {
			return nil, r.err
		}
		hello := r.msg.GetHello()
		if hello == nil {
			return nil, status.Error(codes.InvalidArgument, "first message must be Hello")
		}
		if hello.GetApp() == "" {
			return nil, status.Error(codes.InvalidArgument, "Hello.app is empty")
		}
		return hello, nil
	case <-timer.C:
		return nil, status.Error(codes.DeadlineExceeded, "Hello not received in time")
	case <-stream.Context().Done():
		return nil, stream.Context().Err()
	}
}

// recvLoop 读取 SDK 的消息并分发，出错或对端关闭时结束 session。
func (s *Server) recvLoop(stream guanlanpb.Guanlan_ChannelServer, sess *session) {
	for {
		msg, err := stream.Recv()
		if err != nil {
			sess.cancel(err)
			return
		}
		switch body := msg.GetBody().(type) {
		case *guanlanpb.ClientMessage_Report:
			counts := body.Report.GetCounts()
			s.reportBatches.Add(1)
			s.reportedKeys.Add(uint64(len(counts)))
			s.cfg.Handler.OnReport(sess.app, counts)
		case *guanlanpb.ClientMessage_Hello:
			sess.cancel(status.Error(codes.InvalidArgument, "duplicate Hello"))
			return
		}
	}
}

func (s *Server) register(sess *session) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return false
	}
	set := s.apps[sess.app]
	if set == nil {
		set = make(map[*session]struct{})
		s.apps[sess.app] = set
	}
	set[sess] = struct{}{}
	return true
}

func (s *Server) unregister(sess *session) {
	s.mu.Lock()
	defer s.mu.Unlock()
	set := s.apps[sess.app]
	delete(set, sess)
	if len(set) == 0 {
		delete(s.apps, sess.app)
	}
}

// Invalidate 把失效通知广播给同一应用的所有实例，包括调用方自己（重复删除没有副作用），返回放进了多少个连接的发送队列。
// 不改动这个 key 的窗口和热 key 状态：数据变了，热度没变。
//
// 它是单独的 RPC，由 gRPC 在自己的协程里调用，不会排在 Channel 上还没处理完的上报批次后面。
func (s *Server) Invalidate(_ context.Context, req *guanlanpb.InvalidateRequest) (*guanlanpb.InvalidateResponse, error) {
	if req.GetApp() == "" || req.GetKey() == "" {
		return nil, status.Error(codes.InvalidArgument, "app and key are required")
	}
	s.invalidations.Add(1)
	n := s.Broadcast(req.GetApp(), &guanlanpb.ServerMessage{Body: &guanlanpb.ServerMessage_Evict{Evict: &guanlanpb.Evict{Key: req.GetKey()}}})
	s.evictsSent.Add(uint64(n))
	return &guanlanpb.InvalidateResponse{Receivers: uint32(n)}, nil
}

// Broadcast 把消息放进同一应用所有 session 的发送队列，返回成功放入的数量。
// 它只入队、不等待发送完成；队列已满的 session 会被断开，不会拖慢其他 session。
func (s *Server) Broadcast(app string, msg *guanlanpb.ServerMessage) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for sess := range s.apps[app] {
		if sess.enqueue(msg) {
			n++
		}
	}
	return n
}

// Sessions 返回当前所有连接的快照，不包括自检连接。
func (s *Server) Sessions() []SessionInfo {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []SessionInfo
	for app, set := range s.apps {
		if app == SelfCheckApp {
			continue
		}
		for sess := range set {
			out = append(out, SessionInfo{App: sess.app, InstanceID: sess.instanceID, ConnectedAt: sess.connectedAt})
		}
	}
	return out
}

// Stats 返回计数器快照。
func (s *Server) Stats() Stats {
	s.mu.Lock()
	n := 0
	for app, set := range s.apps {
		if app != SelfCheckApp {
			n += len(set)
		}
	}
	s.mu.Unlock()
	return Stats{
		Sessions:       n,
		ReportBatches:  s.reportBatches.Load(),
		ReportedKeys:   s.reportedKeys.Load(),
		SlowDisconnect: s.slowDisconnect.Load(),
		Invalidations:  s.invalidations.Load(),
		EvictsSent:     s.evictsSent.Load(),
	}
}

// Close 拒绝新连接，并结束所有已有连接。
//
// 双向流不会自己结束，单靠 grpc.Server.GracefulStop 会一直等到超时；
// 关闭时应先调用 GracefulStop（在另一个协程里，停止接收新连接），再调用 Close。
func (s *Server) Close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	for _, set := range s.apps {
		for sess := range set {
			sess.cancel(errServerClosing)
		}
	}
}

// toStatus 把 session 的结束原因转换成返回给 SDK 的 gRPC 状态。
func toStatus(err error) error {
	switch {
	case err == nil, errors.Is(err, io.EOF):
		return nil // SDK 主动关闭了发送方向
	case errors.Is(err, errSlowConsumer):
		return status.Error(codes.ResourceExhausted, err.Error())
	case errors.Is(err, errServerClosing):
		return status.Error(codes.Unavailable, err.Error())
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return status.FromContextError(err).Err()
	}
	if _, ok := status.FromError(err); ok {
		return err
	}
	return status.Error(codes.Internal, err.Error())
}
