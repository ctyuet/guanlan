// Package etcd 用 etcd 做观澜的节点发现：Worker 用 Register 注册自己（带租约），
// SDK 用 NewDiscovery 监听节点列表，再通过 guanlan.WithDiscovery 传给 Client。
//
// 每个 Worker 在 etcd 里是一个 key：前缀加上它的地址，值是地址本身，绑定在 Worker 的租约上。
// Worker 正常下线时撤销租约，key 立即删除；意外宕机时租约在 TTL 后过期，key 随之删除。
//
// SDK 主包不引用这个包，不用 etcd 的服务不会编译到 etcd 客户端。
// 这个包不创建也不关闭 etcd 客户端，*clientv3.Client 由调用方管理；创建时建议传入 DialOptions()。
package etcd

import (
	"context"
	"log/slog"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
)

const (
	// DefaultPrefix 是 Worker 注册的 key 前缀。Worker 和 SDK 必须使用相同的前缀。
	DefaultPrefix = "/guanlan/workers/"
	// DefaultTTL 是 Worker 租约的默认 TTL，也就是意外宕机后被摘除前的最长时间。
	DefaultTTL = 5 * time.Second
)

// retryDelay 是连不上 etcd 时重试的间隔。
const retryDelay = time.Second

// DialOptions 返回建议在创建 etcd 客户端时传入的 gRPC 选项（clientv3.Config.DialOptions）：
// 把断线重连的等待上限从 gRPC 默认的 120 秒降到 1 秒。
//
// etcd 停了十几秒之后，默认的重连等待已经退避到好几秒；etcd 恢复后，Worker 要等这么久才能连回去续约，
// 而 etcd 重启后只给租约重新计时一个 TTL（默认 5 秒），来不及续约的话 Worker 会被摘掉再重新注册，
// 所有 SDK 的节点列表跟着抖动一次。SDK 一侧连回去得慢，节点列表也会晚一些更新。
func DialOptions() []grpc.DialOption {
	return []grpc.DialOption{grpc.WithConnectParams(grpc.ConnectParams{
		Backoff:           backoff.Config{BaseDelay: 100 * time.Millisecond, Multiplier: 1.6, Jitter: 0.2, MaxDelay: time.Second},
		MinConnectTimeout: 5 * time.Second,
	})}
}

// Option 配置 NewDiscovery 和 Register。
type Option func(*options)

type options struct {
	prefix      string
	logger      *slog.Logger
	ttl         time.Duration
	healthCheck func(context.Context) error
}

func defaultOptions() options {
	return options{prefix: DefaultPrefix, logger: slog.Default(), ttl: DefaultTTL}
}

// WithPrefix 设置 key 前缀，默认 DefaultPrefix。Worker 和 SDK 必须一致。
func WithPrefix(prefix string) Option {
	return func(o *options) {
		if prefix != "" {
			o.prefix = prefix
		}
	}
}

// WithLogger 设置日志输出，默认使用 slog.Default()。
func WithLogger(logger *slog.Logger) Option {
	return func(o *options) {
		if logger != nil {
			o.logger = logger
		}
	}
}

// WithTTL 设置租约的 TTL，只对 Register 有效，默认 DefaultTTL。按秒向上取整，最少 1 秒；
// etcd 服务端还有自己的下限（默认配置下是 2 秒），低于下限时以服务端为准。
//
// TTL 越短，意外宕机后被摘除得越快；但 Worker 的长时间停顿（例如 GC）或者和 etcd 之间的网络抖动，
// 也更容易让一个其实还活着的 Worker 被误摘除。
func WithTTL(ttl time.Duration) Option {
	return func(o *options) { o.ttl = ttl }
}

// WithHealthCheck 设置续约前的自检，只对 Register 有效。每次续约前调用，返回错误就跳过这一次续约；
// 一直失败的话租约会过期，Worker 被摘除，自检恢复后自动重新注册。用来让“进程还在、但已经无法服务”
// 的 Worker 退化成普通的宕机。
//
// f 的 ctx 带超时（续约间隔，TTL 的三分之一），f 要在超时前返回。
func WithHealthCheck(f func(ctx context.Context) error) Option {
	return func(o *options) { o.healthCheck = f }
}
