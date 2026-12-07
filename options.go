package guanlan

import (
	"log/slog"
	"time"

	"google.golang.org/grpc"
)

// Option 配置 Client。
type Option func(*options)

type options struct {
	app          string
	workers      []string
	discovery    Discovery
	discoverySet bool // 调用过 WithDiscovery，用来区分“没设置”和“设成了 nil”
	logger       *slog.Logger
	eventHook    func(Event)

	// 以下只供测试使用。
	dialOpts       []grpc.DialOption
	backoff        backoffConfig
	reportInterval time.Duration
	cleanInterval  time.Duration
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
		cleanInterval:  defaultCleanInterval,
	}
}

// WithApp 设置应用名。Worker 的窗口、规则和热 key 广播都按应用隔离。必填。
func WithApp(app string) Option {
	return func(o *options) { o.app = app }
}

// WithWorkers 设置 Worker 的固定地址列表（单机或静态部署）。和 WithDiscovery 只能二选一。
func WithWorkers(addrs ...string) Option {
	return func(o *options) { o.workers = append(o.workers, addrs...) }
}

// WithDiscovery 设置节点发现，用于 Worker 会增减的部署。SDK 跟随它推送的列表新建或关闭连接、重建哈希环。
// 和 WithWorkers 只能二选一。
//
// 列表可以暂时为空：这期间的计数直接丢弃（计入 Stats.DroppedKeys），Worker 出现后自动连接。
func WithDiscovery(d Discovery) Option {
	return func(o *options) { o.discovery, o.discoverySet = d, true }
}

// WithLogger 设置日志输出，默认使用 slog.Default()。
func WithLogger(logger *slog.Logger) Option {
	return func(o *options) {
		if logger != nil {
			o.logger = logger
		}
	}
}

// WithEventHook 设置事件回调：判热、续期、到期、收到失效通知和值写入本地缓存时调用，见 EventType。
//
// 回调在 SDK 的协程里同步执行（收推送的协程、过期清理协程、热 key 回源的协程），必须很快返回、不能阻塞，
// 否则会拖慢推送的接收和回源。需要保存事件时，写进环形缓冲区之类的结构，再由别的协程处理。
func WithEventHook(f func(Event)) Option {
	return func(o *options) { o.eventHook = f }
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

// withCleanInterval 覆盖过期清理的周期，测试时用来缩短等待。
func withCleanInterval(d time.Duration) Option {
	return func(o *options) { o.cleanInterval = d }
}

// withServerMessageHook 在收到 Worker 推送时回调，测试时用来观察推送。
func withServerMessageHook(f func(addr string, msg *ServerMessage)) Option {
	return func(o *options) { o.onServer = f }
}
