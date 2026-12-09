package etcd

import (
	"context"
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// Registration 是一个 Worker 在 etcd 里的注册。
//
// 它在后台每隔 TTL 的三分之一续约一次，而不是用 etcd 客户端自带的自动续约：
// 每次续约前可以先自检（WithHealthCheck），自检不通过就不续约。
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
		resp, err := r.cli.KeepAliveOnce(ctx, r.lease)
		if err == nil {
			r.renewedUntil.Store(sent.Add(time.Duration(resp.TTL) * time.Second).UnixNano())
			return
		}
		if parent.Err() != nil {
			return // 正在 Close
		}
		if !errors.Is(err, rpctypes.ErrLeaseNotFound) {
			r.opts.logger.Warn("etcd: renew lease failed, will retry", "key", r.key, "err", err)
			return // 租约真的过期了的话，下一次会收到 ErrLeaseNotFound
		}
		r.opts.logger.Warn("etcd: lease expired, registering again", "key", r.key)
		r.lease = 0
		r.renewedUntil.Store(0)
	}
	r.register(ctx)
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
