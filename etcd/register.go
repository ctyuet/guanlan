package etcd

import (
	"context"
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// Registration 是一个 Worker 在 etcd 里的注册。
//
// 它在后台每隔 TTL 的三分之一续约一次，而不是用 etcd 客户端自带的自动续约：
// 每次续约前可以先自检（WithHealthCheck），自检不通过就不续约。
//
// 续约请求都发在同一条长期保持的流上，而不是每次新开一个请求（KeepAliveOnce）：etcd 优雅关闭时，
// 有好几秒拒绝新请求、但已有的流照常处理，租约照常过期。每次新开请求的话，这几秒里续不上约，
// 租约过期，key 被删除，删除事件还会通过 SDK 已有的 watch 流推出去，SDK 就把还活着的 Worker 摘掉了。
// 租约丢失（etcd 重启、网络断开超过 TTL、自检失败一段时间）后，下一次检查会重新注册。
type Registration struct {
	cli  *clientv3.Client
	key  string
	addr string
	opts options

	cancel    context.CancelFunc
	done      chan struct{}
	closeOnce sync.Once
	closeErr  error

	// 以下只由后台协程写入；Close 在后台协程退出后读取。
	lease clientv3.LeaseID
	ka    *keepAliveStream // 续约用的流，出错后关闭，下次续约时重新打开
	// renewedUntil 是租约最晚的到期时刻（UnixNano）：最近一次注册或续约成功的时刻加上 TTL。0 表示没有注册。
	renewedUntil atomic.Int64
}

// Register 把 addr 注册到 etcd，并在后台续约，直到调用 Close。addr 是 SDK 用来连接这个 Worker 的地址。
// 可用的选项是 WithPrefix、WithTTL、WithHealthCheck 和 WithLogger。
//
// Register 不等待第一次注册完成；连不上 etcd 时在后台重试。用 Registered 查看当前状态。
func Register(cli *clientv3.Client, addr string, opts ...Option) (*Registration, error) {
	if cli == nil {
		return nil, errors.New("etcd: nil client")
	}
	if addr == "" {
		return nil, errors.New("etcd: empty worker address")
	}
	o := defaultOptions()
	for _, opt := range opts {
		opt(&o)
	}
	if o.ttl < time.Second {
		o.ttl = time.Second
	}
	ctx, cancel := context.WithCancel(context.Background())
	r := &Registration{
		cli:    cli,
		key:    o.prefix + addr,
		addr:   addr,
		opts:   o,
		cancel: cancel,
		done:   make(chan struct{}),
	}
	go r.run(ctx)
	return r, nil
}

// Key 返回注册在 etcd 里的 key。
func (r *Registration) Key() string { return r.key }

// Registered 报告租约当前是否有效：注册成功过，而且距离最近一次成功续约还不到 TTL。
// 自检失败、连不上 etcd 时，它会在 TTL 之后变成 false。
func (r *Registration) Registered() bool {
	until := r.renewedUntil.Load()
	return until != 0 && time.Now().UnixNano() < until
}

// Close 停止续约并撤销租约，key 随之从 etcd 删除，SDK 收到新的节点列表后不再向这个 Worker 上报。
// 可以重复调用，只有第一次生效。ctx 用来限制撤销租约的时间；撤销失败时，租约在 TTL 后自然过期。
func (r *Registration) Close(ctx context.Context) error {
	r.closeOnce.Do(func() {
		r.cancel()
		<-r.done
		if r.lease == 0 {
			return
		}
		r.renewedUntil.Store(0)
		if _, err := r.cli.Revoke(ctx, r.lease); err != nil && !errors.Is(err, rpctypes.ErrLeaseNotFound) {
			r.closeErr = err
			return
		}
		r.opts.logger.Info("etcd: deregistered", "key", r.key)
	})
	return r.closeErr
}

func (r *Registration) run(ctx context.Context) {
	defer close(r.done)
	defer r.closeStream()
	interval := r.opts.ttl / 3
	t := time.NewTimer(0) // 立即注册
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		r.tick(ctx, interval)
		t.Reset(interval)
	}
}

// tick 做一次检查：自检通过后，有租约就续约，没有（或者已经丢失）就重新注册。
func (r *Registration) tick(parent context.Context, timeout time.Duration) {
	ctx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()
	if hc := r.opts.healthCheck; hc != nil {
		if err := hc(ctx); err != nil {
			if parent.Err() == nil {
				r.opts.logger.Warn("etcd: health check failed, not renewing the lease", "key", r.key, "err", err)
			}
			return
		}
	}
	if r.lease != 0 {
		sent := time.Now() // 租约从 etcd 处理请求时算起，用发出请求的时刻估计到期时间，只会偏早
		ttl, err := r.renew(parent, ctx)
		if err != nil {
			if parent.Err() == nil {
				r.opts.logger.Warn("etcd: renew lease failed, will retry", "key", r.key, "err", err)
			}
			return // 租约真的过期了的话，下一次续约会收到 TTL <= 0
		}
		if ttl > 0 {
			r.renewedUntil.Store(sent.Add(time.Duration(ttl) * time.Second).UnixNano())
			return
		}
		r.opts.logger.Warn("etcd: lease expired, registering again", "key", r.key)
		r.lease = 0
		r.renewedUntil.Store(0)
	}
	r.register(ctx)
}

// renew 在续约流上续约一次，返回新的 TTL（秒），租约已经不存在时 TTL <= 0。
// 流在 parent 结束前一直保持；出错或超时就关闭它，下次重新打开。
func (r *Registration) renew(parent, ctx context.Context) (int64, error) {
	if r.ka == nil {
		ka, err := openKeepAlive(parent, r.cli)
		if err != nil {
			return 0, err
		}
		r.ka = ka
	}
	ttl, err := r.ka.keepAlive(ctx, r.lease)
	if err != nil {
		r.closeStream()
	}
	return ttl, err
}

func (r *Registration) closeStream() {
	if r.ka != nil {
		r.ka.close()
		r.ka = nil
	}
}

// keepAliveStream 是一条续约流：一次发一个请求，等到回复再发下一个。
type keepAliveStream struct {
	stream pb.Lease_LeaseKeepAliveClient
	cancel context.CancelFunc
	resps  chan *pb.LeaseKeepAliveResponse
	err    error // recvLoop 退出的原因，resps 关闭之后才能读
}

func openKeepAlive(parent context.Context, cli *clientv3.Client) (*keepAliveStream, error) {
	// WithRequireLeader：连着的 etcd 节点失去 leader 时中断这条流，下次换一个节点重开。
	ctx, cancel := context.WithCancel(clientv3.WithRequireLeader(parent))
	stream, err := pb.NewLeaseClient(cli.ActiveConnection()).LeaseKeepAlive(ctx)
	if err != nil {
		cancel()
		return nil, err
	}
	ka := &keepAliveStream{stream: stream, cancel: cancel, resps: make(chan *pb.LeaseKeepAliveResponse, 1)}
	go ka.recvLoop()
	return ka, nil
}

func (ka *keepAliveStream) recvLoop() {
	defer close(ka.resps)
	for {
		resp, err := ka.stream.Recv()
		if err != nil {
			ka.err = err
			return
		}
		ka.resps <- resp // 一次只有一个请求在途，缓冲为 1 不会阻塞
	}
}

// keepAlive 续约一次，返回新的 TTL；ctx 结束前没有收到回复就返回错误，调用方应关闭这条流。
func (ka *keepAliveStream) keepAlive(ctx context.Context, id clientv3.LeaseID) (int64, error) {
	if err := ka.stream.Send(&pb.LeaseKeepAliveRequest{ID: int64(id)}); err != nil {
		return 0, err
	}
	select {
	case resp, ok := <-ka.resps:
		if !ok {
			return 0, ka.err
		}
		return resp.TTL, nil
	case <-ctx.Done():
		return 0, ctx.Err()
	}
}

// close 关闭流并等接收协程退出。
func (ka *keepAliveStream) close() {
	ka.cancel()
	for range ka.resps {
	}
}

func (r *Registration) register(ctx context.Context) {
	ttl := int64(math.Ceil(r.opts.ttl.Seconds()))
	sent := time.Now() // 同 tick：到期时间从申请租约之前算起
	grant, err := r.cli.Grant(ctx, ttl)
	if err != nil {
		r.logFailure(ctx, "grant lease", err)
		return
	}
	if _, err := r.cli.Put(ctx, r.key, r.addr, clientv3.WithLease(grant.ID)); err != nil {
		r.logFailure(ctx, "put key", err) // 没有绑定 key 的租约会自己过期
		return
	}
	r.lease = grant.ID
	r.renewedUntil.Store(sent.Add(time.Duration(grant.TTL) * time.Second).UnixNano())
	r.opts.logger.Info("etcd: registered", "key", r.key, "ttl", time.Duration(grant.TTL)*time.Second)
}

func (r *Registration) logFailure(ctx context.Context, op string, err error) {
	if errors.Is(ctx.Err(), context.Canceled) {
		return // 正在 Close
	}
	r.opts.logger.Warn("etcd: register failed, will retry", "key", r.key, "op", op, "err", err)
}
