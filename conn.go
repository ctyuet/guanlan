package guanlan

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"

	guanlanpb "github.com/ctyuet/guanlan/api/proto"
)

const (
	// sendQueueSize 是每个 Worker 的上报发送队列长度（单位：批）。
	sendQueueSize = 64

	// invalidateQueueSize 是每个 Worker 待发的失效消息上限（单位：条）。失效消息走单独的 Invalidate RPC，
	// 不和上报共用队列：上报队列满时会丢掉最旧的批次，Worker 也要按顺序处理完流上的上报才轮得到后面的消息。
	invalidateQueueSize = 1024

	// invalidateTimeout 是一次 Invalidate RPC 的超时。
	invalidateTimeout = time.Second

	// closeTimeout 是优雅关闭一条连接的最长等待时间：发完剩余消息，并等 Worker 读完。
	closeTimeout = time.Second
)

// errClosing 表示发送协程已经发完剩余消息并半关闭了流。
var errClosing = errors.New("connection closing")

// workerConn 管理到单个 Worker 的连接：一个长期存在的 grpc.ClientConn，
// 加上一条 Channel 流。流断开后按指数退避重开，重开后重新发送 Hello。
type workerConn struct {
	addr      string
	hello     *guanlanpb.Hello
	cc        *grpc.ClientConn
	client    guanlanpb.GuanlanClient
	backoff   backoffConfig
	logger    *slog.Logger
	onMessage func(addr string, msg *ServerMessage)

	sendq       chan *guanlanpb.ClientMessage // 上报批次
	connected   atomic.Bool
	dropped     atomic.Uint64  // 因断开或队列满而丢弃的上报批次数
	droppedKeys atomic.Uint64  // 因为与这个 Worker 断开而没有上报的 key 数
	keysLost    *atomic.Uint64 // 同上，同时计入 Client 的 DroppedKeys

	// 可达性。建连接时算作不可达，直到第一次建好流。
	stateMu     sync.Mutex
	downSince   time.Time     // 当前这次不可达的开始时刻，连接正常时为零值
	downTotal   time.Duration // 已经结束的不可达时段的累计
	disconnects uint64        // 建好的流又断开的次数

	invq      chan string    // 待发的失效 key，由 invalidateLoop 逐条发出
	invFailed *atomic.Uint64 // 发送失败的失效消息，计入 Client 的 InvalidationDrops
	invDone   chan struct{}

	closing   chan struct{} // 关闭后：发完剩余消息、半关闭流，不再重连
	closeOnce sync.Once
	cancel    context.CancelFunc
	done      chan struct{}
}

func newWorkerConn(addr string, hello *guanlanpb.Hello, o options, logger *slog.Logger,
	onMessage func(string, *ServerMessage), keysLost, invFailed *atomic.Uint64) (*workerConn, error) {
	cc, err := grpc.NewClient(addr, dialOptions(o)...)
	if err != nil {
		return nil, err
	}
	// 连接的生命周期只由 shutdown 控制，不跟随 Client 的 ctx：关闭时要先优雅地发完最后一批。
	ctx, cancel := context.WithCancel(context.Background())
	wc := &workerConn{
		addr:      addr,
		hello:     hello,
		cc:        cc,
		client:    guanlanpb.NewGuanlanClient(cc),
		backoff:   o.backoff,
		logger:    logger.With("worker", addr),
		onMessage: onMessage,
		sendq:     make(chan *guanlanpb.ClientMessage, sendQueueSize),
		keysLost:  keysLost,
		downSince: time.Now(),
		invq:      make(chan string, invalidateQueueSize),
		invFailed: invFailed,
		invDone:   make(chan struct{}),
		closing:   make(chan struct{}),
		cancel:    cancel,
		done:      make(chan struct{}),
	}
	go wc.run(ctx)
	go wc.invalidateLoop(ctx)
	return wc, nil
}

func dialOptions(o options) []grpc.DialOption {
	opts := []grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		// 每 10 秒 ping 一次，3 秒内没有响应就判定连接已死。
		// Worker 的 EnforcementPolicy 允许最短 5 秒一次，两边必须配套。
		grpc.WithKeepaliveParams(keepalive.ClientParameters{
			Time:                10 * time.Second,
			Timeout:             3 * time.Second,
			PermitWithoutStream: true,
		}),
		// gRPC 自己的建连退避默认最长 120 秒；Worker 重启后要尽快连回来，上限和流的重连退避保持一致。
		grpc.WithConnectParams(grpc.ConnectParams{
			Backoff: backoff.Config{
				BaseDelay:  o.backoff.base,
				Multiplier: 1.6,
				Jitter:     0.2,
				MaxDelay:   o.backoff.max,
			},
			MinConnectTimeout: 5 * time.Second,
		}),
	}
	return append(opts, o.dialOpts...)
}

// shutdown 优雅关闭连接，返回时后台协程都已退出。
//
// 连接正常时，发送协程先发完队列里剩余的消息，再半关闭流；Worker 读完后结束这条流，
// 这样已经入队的计数不会因为关闭而丢失。待发的失效消息也会发完。最多等 timeout，之后强制关闭。
// 没有连上时直接关闭。
func (wc *workerConn) shutdown(timeout time.Duration) {
	wc.closeOnce.Do(func() { close(wc.closing) })
	if wc.connected.Load() {
		t := time.NewTimer(timeout)
		for _, ch := range []chan struct{}{wc.done, wc.invDone} {
			select {
			case <-ch:
			case <-t.C:
			}
		}
		t.Stop()
	}
	wc.cancel()
	<-wc.done
	<-wc.invDone
}

func (wc *workerConn) isClosing() bool {
	select {
	case <-wc.closing:
		return true
	default:
		return false
	}
}

// send 把消息交给发送协程，不会阻塞，返回是否放入了队列。
//
// 与 Worker 断开期间直接丢弃，计入这个 Worker 的丢弃 key 数；队列满时丢弃最旧的一条，
// 保证调用方永远不会被阻塞。热度是统计值，少量丢失可以接受。
func (wc *workerConn) send(msg *guanlanpb.ClientMessage) bool {
	if !wc.connected.Load() {
		wc.dropped.Add(1)
		wc.loseKeys(msg)
		return false
	}
	for {
		select {
		case wc.sendq <- msg:
			return true
		default:
		}
		select {
		case <-wc.sendq:
			wc.dropped.Add(1)
		default:
		}
	}
}

// sendInvalidate 把失效 key 交给 invalidateLoop，不会阻塞，返回是否放入了队列。
// 流没有连上（用来判断这个 Worker 当前是否可用）或者队列已满时返回 false，调用方会改发给别的 Worker。
func (wc *workerConn) sendInvalidate(key string) bool {
	if !wc.connected.Load() || wc.isClosing() {
		return false
	}
	select {
	case wc.invq <- key:
		return true
	default:
		return false
	}
}

// invalidateLoop 逐条调用 Worker 的 Invalidate RPC。它和 Channel 流共用一条 gRPC 连接，
// 但 Worker 在单独的协程里处理，不会排在流上还没处理完的上报批次后面。
// 关闭时发完队列里剩下的再退出；被强制关闭时，没发完的都算失败。
func (wc *workerConn) invalidateLoop(ctx context.Context) {
	defer close(wc.invDone)
	for {
		select {
		case key := <-wc.invq:
			wc.invalidate(ctx, key)
		case <-wc.closing:
			for {
				select {
				case key := <-wc.invq:
					wc.invalidate(ctx, key)
				default:
					return
				}
			}
		case <-ctx.Done():
			for {
				select {
				case <-wc.invq:
					wc.invFailed.Add(1)
				default:
					return
				}
			}
		}
	}
}

func (wc *workerConn) invalidate(ctx context.Context, key string) {
	if ctx.Err() != nil { // 已经被强制关闭，不再发起调用
		wc.invFailed.Add(1)
		return
	}
	ctx, cancel := context.WithTimeout(ctx, invalidateTimeout)
	defer cancel()
	if _, err := wc.client.Invalidate(ctx, &guanlanpb.InvalidateRequest{App: wc.hello.GetApp(), Key: key}); err != nil {
		wc.invFailed.Add(1)
		wc.logger.Debug("invalidate failed", "key", key, "err", err)
	}
}

// run 维持到 Worker 的流，断开后按指数退避重开，直到被关闭。
func (wc *workerConn) run(ctx context.Context) {
	defer close(wc.done)
	defer wc.cc.Close()

	delay := wc.backoff.base
	for {
		connectedFor, err := wc.serve(ctx)
		if ctx.Err() != nil || wc.isClosing() {
			return
		}
		if connectedFor >= wc.backoff.stableAfter {
			delay = wc.backoff.base // 上一条流已经稳定运行过，重新从最短的等待开始
		}
		wait := jitter(delay)
		wc.logger.Warn("worker stream ended, reconnecting", "err", err, "retry_in", wait.Round(time.Millisecond))

		t := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			t.Stop()
			return
		case <-wc.closing:
			t.Stop()
			return
		case <-t.C:
		}
		delay = min(delay*2, wc.backoff.max)
	}
}

// serve 打开一条流并发送 Hello，然后收发消息直到流结束。返回流建立之后持续的时间和结束原因。
func (wc *workerConn) serve(ctx context.Context) (time.Duration, error) {
	sctx, cancel := context.WithCancel(ctx)
	defer cancel()

	// WaitForReady：Worker 不可用时在这里等待连接就绪（由 gRPC 按上面的退避参数重连），而不是立即失败。
	stream, err := wc.client.Channel(sctx, grpc.WaitForReady(true))
	if err != nil {
		return 0, err
	}
	hello := &guanlanpb.ClientMessage{Body: &guanlanpb.ClientMessage_Hello{Hello: wc.hello}}
	if err := stream.Send(hello); err != nil {
		return 0, recvCause(stream, err)
	}

	connectedAt := time.Now()
	wc.markUp(connectedAt)
	wc.logger.Info("connected to worker")
	defer func() {
		wc.markDown(time.Now())
		wc.drainQueue()
	}()

	sendErr := make(chan error, 1)
	recvErr := make(chan error, 1)
	go func() { sendErr <- wc.sendLoop(sctx, stream) }()
	go func() { recvErr <- wc.recvLoop(stream) }()

	// 取消 sctx 会中止这条流，阻塞中的 Send 和 Recv 都会返回，所以可以等两个协程都退出。
	select {
	case err = <-recvErr:
		cancel()
		<-sendErr
	case err = <-sendErr:
		if errors.Is(err, errClosing) || errors.Is(err, io.EOF) {
			// errClosing：已经半关闭，等 Worker 读完剩余消息、结束这条流，Recv 会返回 io.EOF；
			// io.EOF：流已经结束，Recv 会立即返回真正的原因。
			// Worker 迟迟不结束时，shutdown 超时后会取消 ctx，Recv 同样会返回。
			err = <-recvErr
		} else {
			cancel()
			<-recvErr
		}
	}
	return time.Since(connectedAt), err
}

// sendLoop 是这条流上唯一调用 Send 的协程（gRPC 不允许并发 Send）。
func (wc *workerConn) sendLoop(ctx context.Context, stream guanlanpb.Guanlan_ChannelClient) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-wc.closing:
			// 发完队列里剩下的消息，再半关闭流，让 Worker 读完后正常结束这条流。
			for {
				select {
				case msg := <-wc.sendq:
					if err := stream.Send(msg); err != nil {
						return err
					}
				default:
					_ = stream.CloseSend() // 总是返回 nil
					return errClosing
				}
			}
		case msg := <-wc.sendq:
			if err := stream.Send(msg); err != nil {
				return err
			}
		}
	}
}

func (wc *workerConn) recvLoop(stream guanlanpb.Guanlan_ChannelClient) error {
	for {
		msg, err := stream.Recv()
		if err != nil {
			return err
		}
		wc.onMessage(wc.addr, msg)
	}
}

// drainQueue 丢弃断开时还没发出的消息：断开期间的计数不再上报。
// 与 send 之间存在竞态，个别消息可能留到下一条流再发，对统计没有影响。
// 失效消息不在这里：它走单独的 RPC，发不出去时 invalidateLoop 自己计数。
func (wc *workerConn) drainQueue() {
	for {
		select {
		case msg := <-wc.sendq:
			wc.dropped.Add(1)
			wc.loseKeys(msg)
		default:
			return
		}
	}
}

// loseKeys 记下因为断开而没有上报的 key 数。
func (wc *workerConn) loseKeys(msg *guanlanpb.ClientMessage) {
	n := uint64(len(msg.GetReport().GetCounts()))
	wc.droppedKeys.Add(n)
	wc.keysLost.Add(n)
}

// markUp 在流建好时调用：结束当前这次不可达，累计它的时长。
func (wc *workerConn) markUp(now time.Time) {
	wc.stateMu.Lock()
	if !wc.downSince.IsZero() {
		wc.downTotal += now.Sub(wc.downSince)
		wc.downSince = time.Time{}
	}
	wc.stateMu.Unlock()
	wc.connected.Store(true)
}

// markDown 在流断开时调用：开始一次新的不可达。
func (wc *workerConn) markDown(now time.Time) {
	wc.connected.Store(false)
	wc.stateMu.Lock()
	wc.downSince = now
	wc.disconnects++
	wc.stateMu.Unlock()
}

// stats 返回这条连接的状态。
func (wc *workerConn) stats(now time.Time) WorkerStats {
	wc.stateMu.Lock()
	downSince, total, disconnects := wc.downSince, wc.downTotal, wc.disconnects
	wc.stateMu.Unlock()
	st := WorkerStats{
		Addr:            wc.addr,
		Connected:       downSince.IsZero(),
		DownSince:       downSince,
		Disconnects:     disconnects,
		DroppedKeys:     wc.droppedKeys.Load(),
		DroppedMessages: wc.dropped.Load(),
	}
	if !downSince.IsZero() {
		down := now.Sub(downSince)
		st.DownMs = down.Milliseconds()
		total += down
	}
	st.DownTotalMs = total.Milliseconds()
	return st
}

// recvCause 在 Send 返回 io.EOF 时，从 Recv 取出流结束的真正原因。
func recvCause(stream guanlanpb.Guanlan_ChannelClient, sendErr error) error {
	if !errors.Is(sendErr, io.EOF) {
		return sendErr
	}
	if _, err := stream.Recv(); err != nil {
		return err
	}
	return sendErr
}

// jitter 在 [d/2, d) 之间随机取值，避免大量实例同时重连。
func jitter(d time.Duration) time.Duration {
	half := d / 2
	if half <= 0 {
		return d
	}
	return half + rand.N(half)
}
