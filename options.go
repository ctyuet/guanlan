package guanlan

import (
	"log/slog"
	"time"

	"google.golang.org/grpc"
)

// Option 配置 Client。
type Option func(*options)

type options struct {
	app     string
	workers []string
	logger  *slog.Logger

	// 以下只供测试使用。
	dialOpts       []grpc.DialOption
	backoff        backoffConfig
	reportInterval time.Duration
	onServer       func(addr string, msg *ServerMessage)
}

// backoffConfig 是断线重连的指数退避参数。
type backoffConfig struct {
	base        time.Duration // 第一次重试前的等待
	max         time.Duration // 等待时间上限
	stableAfter time.Duration // 一条流持续这么久，就认为连接已稳定，退避时间重置为 base
}

var defaultBackoff = backoffConfig{
	base:        100 * time.Millisecond,
	max:         5 * time.Second,
	stableAfter: 5 * time.Second,
}

func defaultOptions() options {
	return options{
		logger:         slog.Default(),
		backoff:        defaultBackoff,
		reportInterval: defaultReportInterval,
	}
}

// WithApp 设置应用名。Worker 的窗口、规则和热 key 广播都按应用隔离。必填。
func WithApp(app string) Option {
	return func(o *options) { o.app = app }
}

// WithWorkers 设置 Worker 的固定地址列表（单机或静态部署）。
func WithWorkers(addrs ...string) Option {
	return func(o *options) { o.workers = append(o.workers, addrs...) }
}

// WithLogger 设置日志输出，默认使用 slog.Default()。
func WithLogger(logger *slog.Logger) Option {
	return func(o *options) {
		if logger != nil {
			o.logger = logger
		}
	}
}

// withDialOptions 追加 gRPC 拨号参数，测试时用来接入内存连接。
func withDialOptions(opts ...grpc.DialOption) Option {
	return func(o *options) { o.dialOpts = append(o.dialOpts, opts...) }
}

// withBackoff 覆盖重连退避参数，测试时用来缩短等待。
func withBackoff(b backoffConfig) Option {
	return func(o *options) { o.backoff = b }
}

// withReportInterval 覆盖上报周期，测试时用来缩短或拉长等待。
func withReportInterval(d time.Duration) Option {
	return func(o *options) { o.reportInterval = d }
}

// withServerMessageHook 在收到 Worker 推送时回调，测试时用来观察推送。
func withServerMessageHook(f func(addr string, msg *ServerMessage)) Option {
	return func(o *options) { o.onServer = f }
}
