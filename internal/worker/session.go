package worker

import (
	"context"
	"errors"
	"time"

	guanlanpb "github.com/ctyuet/guanlan/api/proto"
)

var (
	// errSlowConsumer 表示 session 的发送队列已满：SDK 跟不上，Worker 断开它，让它重连。
	errSlowConsumer = errors.New("send queue full: slow consumer")
	// errServerClosing 表示 Worker 正在关闭。
	errServerClosing = errors.New("worker is shutting down")
)

// sender 是 session 发送消息需要的最小接口，测试时可以替换成会阻塞的假实现。
type sender interface {
	Send(*guanlanpb.ServerMessage) error
}

// session 对应一条 SDK 连接（一个 Channel 流）。
//
// 每个 session 有一个有界发送队列，由唯一的发送循环负责调用 Send（gRPC 不允许并发 Send）。
// 广播只往队列里放消息、从不等待；队列满说明这个 SDK 跟不上了，直接断开它，让它重连。
type session struct {
	app         string
	instanceID  string
	connectedAt time.Time

	queue  chan *guanlanpb.ServerMessage
	ctx    context.Context
	cancel context.CancelCauseFunc
}

func newSession(parent context.Context, app, instanceID string, queueSize int) *session {
	ctx, cancel := context.WithCancelCause(parent)
	return &session{
		app:         app,
		instanceID:  instanceID,
		connectedAt: time.Now(),
		queue:       make(chan *guanlanpb.ServerMessage, queueSize),
		ctx:         ctx,
		cancel:      cancel,
	}
}

// enqueue 把消息放进发送队列，不会阻塞。队列满时断开这个 session 并返回 false。
// 队列从不关闭，所以 session 结束之后再调用也是安全的，消息会被直接丢弃。
func (s *session) enqueue(msg *guanlanpb.ServerMessage) bool {
	if s.ctx.Err() != nil {
		return false
	}
	select {
	case s.queue <- msg:
		return true
	default:
		s.cancel(errSlowConsumer)
		return false
	}
}

// sendLoop 依次发送队列里的消息，直到 session 结束或发送出错，返回结束原因。
//
// 如果 Send 因为流控阻塞（慢连接正是这种情况），要等 Send 返回才能退出：
// 要么对端读走了数据，要么 keepalive 判定连接已死，传输层关闭。
func (s *session) sendLoop(out sender) error {
	for {
		select {
		case <-s.ctx.Done():
			return context.Cause(s.ctx)
		case msg := <-s.queue:
			if err := out.Send(msg); err != nil {
				s.cancel(err)
				return err
			}
		}
	}
}
