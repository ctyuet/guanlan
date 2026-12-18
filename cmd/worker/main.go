// Command worker 启动一个观澜 Worker。
//
//	go run ./cmd/worker -addr :7700 -rules examples/rules.json
//
// 单机部署时规则来自 -rules 指定的 JSON 文件（格式见 internal/registry.ParseRules）。
//
// 调试接口（/debug/stats、/debug/hotkeys、/debug/pprof/）在 -debug-addr 上单独监听，
// 默认只监听本机回环地址；在容器里需要别的容器访问时，设成 :7701。设为空字符串则关闭。
//
// 指定 -etcd 时，Worker 启动后把 -advertise 地址注册到 etcd（带租约），SDK 通过 etcd 发现它：
//
//	go run ./cmd/worker -addr :7700 -rules examples/rules.json -etcd 127.0.0.1:2379 -advertise 127.0.0.1:7700
//
// 再加上 -rules-from-etcd 时，规则改从 etcd 读取（不再用 -rules），在 etcd 里改了规则立即生效，不用重启。
// 每个应用一个 key，格式见 internal/etcdrules。启动时最多等 5 秒读取规则，读不到就先不判热，读到后再生效。
//
// 收到 Ctrl+C 或 SIGTERM（docker stop）时先撤销注册，等 -deregister-wait 让 SDK 切换到其他 Worker，再关闭。
// 每次续约前先自检：通过本机回环地址连接自己的 gRPC 端口走一遍连接流程，不通就不续约，
// 进程还在、但已经无法服务的 Worker 会在租约 TTL 后被摘除。
//
// 版本号在 /debug/stats 和启动日志里，make build-linux 编译时写入 git describe 的结果。
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"runtime/debug"
	"strings"
	"syscall"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
	"google.golang.org/grpc"

	guanlanpb "github.com/ctyuet/guanlan/api/proto"
	guanlanetcd "github.com/ctyuet/guanlan/etcd"
	"github.com/ctyuet/guanlan/internal/etcdrules"
	"github.com/ctyuet/guanlan/internal/registry"
	"github.com/ctyuet/guanlan/internal/worker"
)

func main() {
	addr := flag.String("addr", ":7700", "gRPC 监听地址")
	debugAddr := flag.String("debug-addr", "127.0.0.1:7701", "调试接口的 HTTP 监听地址，为空则不开启")
	rulesPath := flag.String("rules", "", "判热规则 JSON 文件路径")
	rulesFromEtcd := flag.Bool("rules-from-etcd", false, "从 etcd 读取判热规则并监听变化，需要同时指定 -etcd，不能和 -rules 一起用")
	etcdRulesPrefix := flag.String("etcd-rules-prefix", etcdrules.DefaultPrefix, "规则在 etcd 里的 key 前缀，后面接应用名")
	sweepInterval := flag.Duration("sweep-interval", 10*time.Second, "回收空闲窗口的间隔：窗口内已经没有计数的 key 不再占内存；0 表示不回收")
	shutdownTimeout := flag.Duration("shutdown-timeout", 5*time.Second, "优雅关闭的最长等待时间，超时后强制关闭")
	etcdAddrs := flag.String("etcd", "", "etcd 地址，多个用逗号分隔；为空则不注册（单机形态）")
	advertise := flag.String("advertise", "", "注册到 etcd 的地址，SDK 用它连接本 Worker；默认取 -addr，-addr 没写主机时必须指定")
	etcdPrefix := flag.String("etcd-prefix", guanlanetcd.DefaultPrefix, "注册用的 key 前缀，和 SDK 一侧一致")
	leaseTTL := flag.Duration("lease-ttl", guanlanetcd.DefaultTTL, "租约 TTL：意外宕机后最长这么久被摘除")
	deregisterWait := flag.Duration("deregister-wait", time.Second,
		"撤销注册后等待多久再关闭，留时间让 SDK 收到新的节点列表、把计数改发给其他 Worker；不少于一个上报周期（默认 500ms）")
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	logger.Info("worker starting", "version", buildVersion())

	// Windows 上 Ctrl+C 是 os.Interrupt；容器里 docker stop 发送的是 SIGTERM。
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if *rulesFromEtcd && (*etcdAddrs == "" || *rulesPath != "") {
		logger.Error("-rules-from-etcd needs -etcd and cannot be used with -rules")
		os.Exit(1)
	}
	rules, err := loadRules(*rulesPath)
	if err != nil {
		logger.Error("load rules", "err", err)
		os.Exit(1)
	}
	lis, err := net.Listen("tcp", *addr)
	if err != nil {
		logger.Error("listen", "err", err)
		os.Exit(1)
	}
	var debugLis net.Listener
	if *debugAddr != "" {
		if debugLis, err = net.Listen("tcp", *debugAddr); err != nil {
			logger.Error("listen debug", "err", err)
			os.Exit(1)
		}
	}
	cfg := config{rules: rules, sweepInterval: *sweepInterval, shutdownTimeout: *shutdownTimeout, deregisterWait: *deregisterWait, version: buildVersion()}
	if *etcdAddrs != "" {
		self, err := advertiseAddr(*advertise, *addr)
		if err != nil {
			logger.Error("etcd registration", "err", err)
			os.Exit(1)
		}
		cli, err := clientv3.New(clientv3.Config{
			Endpoints:   strings.Split(*etcdAddrs, ","),
			DialTimeout: 5 * time.Second,
			DialOptions: guanlanetcd.DialOptions(), // etcd 恢复后尽快连回去续约
			Logger:      zap.NewNop(),              // 连接问题由注册的日志报告
		})
		if err != nil {
			logger.Error("etcd client", "err", err)
			os.Exit(1)
		}
		defer cli.Close()
		if *rulesFromEtcd {
			src := etcdrules.New(cli, *etcdRulesPrefix, logger)
			cfg.ruleSource = src
			cfg.ruleStatus = func() any { return src.Stats() }
		}
		cfg.register = func(listen net.Addr) (registration, error) {
			return registerEtcd(cli, self, listen, guanlanetcd.WithPrefix(*etcdPrefix),
				guanlanetcd.WithTTL(*leaseTTL), guanlanetcd.WithLogger(logger))
		}
	}
	if err := run(ctx, logger, lis, debugLis, cfg); err != nil {
		logger.Error("worker exited", "err", err)
		os.Exit(1)
	}
}

// advertiseAddr 返回注册到 etcd 的地址：显式指定的 -advertise，或者带主机名的 -addr。
func advertiseAddr(advertise, listen string) (string, error) {
	if advertise != "" {
		return advertise, nil
	}
	host, _, err := net.SplitHostPort(listen)
	if err != nil {
		return "", fmt.Errorf("-addr %q: %w", listen, err)
	}
	if ip := net.ParseIP(host); host == "" || (ip != nil && ip.IsUnspecified()) {
		return "", fmt.Errorf("-addr %q has no host that SDKs can connect to; set -advertise", listen)
	}
	return listen, nil
}

// version 由编译参数写入：-ldflags "-X main.version=..."，见 Makefile 的 build-linux。
var version string

// buildVersion 返回程序版本：编译时写入的 version；没有写入时用 Go 自动记录的 git 提交（改动未提交时加 -dirty）。
func buildVersion() string {
	if version != "" {
		return version
	}
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return "unknown"
	}
	var rev string
	var dirty bool
	for _, s := range info.Settings {
		switch s.Key {
		case "vcs.revision":
			rev = s.Value
		case "vcs.modified":
			dirty = s.Value == "true"
		}
	}
	if rev == "" {
		return "dev" // go run 或 go test，不记录提交
	}
	if len(rev) > 12 {
		rev = rev[:12]
	}
	if dirty {
		rev += "-dirty"
	}
	return rev
}

// registration 是 Worker 在节点发现里的注册，关闭时撤销。
type registration interface {
	Close(ctx context.Context) error
	Status() worker.RegistrationStatus
}

// etcdRegistration 是注册到 etcd 的 Worker，每次续约前先自检。
type etcdRegistration struct {
	reg     *guanlanetcd.Registration
	checker *worker.SelfChecker
}

// registerEtcd 把 self 注册到 etcd，续约前通过 listen 的本机回环地址自检。
func registerEtcd(cli *clientv3.Client, self string, listen net.Addr, opts ...guanlanetcd.Option) (*etcdRegistration, error) {
	checker, err := worker.NewSelfChecker(worker.LoopbackAddr(listen))
	if err != nil {
		return nil, err
	}
	reg, err := guanlanetcd.Register(cli, self, append(opts, guanlanetcd.WithHealthCheck(checker.Check))...)
	if err != nil {
		checker.Close()
		return nil, err
	}
	return &etcdRegistration{reg: reg, checker: checker}, nil
}

func (r *etcdRegistration) Close(ctx context.Context) error {
	err := r.reg.Close(ctx) // 先停止续约，自检连接才能关闭
	r.checker.Close()
	return err
}

func (r *etcdRegistration) Status() worker.RegistrationStatus {
	st := r.checker.Stats()
	return worker.RegistrationStatus{Key: r.reg.Key(), Registered: r.reg.Registered(), SelfCheck: &st}
}

// defaultInitialRulesWait 是启动时等待规则来源第一次推送的最长时间。
const defaultInitialRulesWait = 5 * time.Second

type config struct {
	rules []registry.Rule // 固定的规则，ruleSource 为 nil 时使用
	// ruleSource 不为 nil 时，规则从这里读取并随它的推送更新；ruleStatus 是它的状态，显示在 /debug/stats 里。
	ruleSource registry.RuleSource
	ruleStatus func() any
	// initialRulesWait 是启动时等待第一次推送的最长时间，超时后先不判热，规则到了再生效；0 表示 defaultInitialRulesWait。
	initialRulesWait time.Duration
	sweepInterval    time.Duration // 回收空闲窗口的间隔，0 表示不回收
	shutdownTimeout  time.Duration
	// register 在 gRPC 开始服务之后调用，把 Worker 注册到节点发现；listen 是 gRPC 实际监听的地址，自检用。
	// nil 表示不注册（单机形态）。
	register func(listen net.Addr) (registration, error)
	// deregisterWait 是撤销注册之后、关闭 gRPC 之前的等待：SDK 还没切换走时发来的计数照常处理。
	deregisterWait time.Duration
	version        string // 显示在 /debug/stats 里
}

// run 在 lis 上提供 gRPC 服务、在 debugLis 上提供调试接口（为 nil 时不开启），直到 ctx 结束后优雅关闭。
// 配置了 register 时，开始服务后注册，关闭时先撤销注册、等 deregisterWait，再关闭 gRPC。
func run(ctx context.Context, logger *slog.Logger, lis, debugLis net.Listener, cfg config) error {
	ruleSource := cfg.ruleSource
	if ruleSource == nil {
		static, err := registry.NewStaticRuleSource(cfg.rules)
		if err != nil {
			return err
		}
		ruleSource = static
	}
	updates := ruleSource.Watch(ctx)
	wait := cfg.initialRulesWait
	if wait <= 0 {
		wait = defaultInitialRulesWait
	}
	var initial []registry.Rule
	select {
	case rs, ok := <-updates:
		if !ok {
			return nil // 还没读到规则就收到了退出信号
		}
		initial = rs
		logRules(logger, initial)
	case <-time.After(wait):
		logger.Warn("no rules received yet; starting without rules, they take effect once received", "waited", wait)
	}
	detector := worker.NewDetector(initial, logger)
	go detector.RunSweeper(ctx, cfg.sweepInterval)
	go func() {
		for rs := range updates { // 固定规则只推送一次；规则来自 etcd 时，这里接收每一次改动
			logRules(logger, rs)
			detector.SetRules(rs)
		}
	}()

	srv := worker.NewServer(worker.Config{Logger: logger, Handler: detector})
	detector.SetBroadcast(srv.Broadcast)
	gs := grpc.NewServer(worker.ServerOptions()...)
	guanlanpb.RegisterGuanlanServer(gs, srv)

	serveErr := make(chan error, 1)
	go func() { serveErr <- gs.Serve(lis) }()
	logger.Info("worker listening", "addr", lis.Addr().String())

	var reg registration
	if cfg.register != nil {
		var err error
		if reg, err = cfg.register(lis.Addr()); err != nil {
			gs.Stop()
			<-serveErr
			return fmt.Errorf("register: %w", err)
		}
	}

	if debugLis != nil {
		opts := worker.DebugOptions{Version: cfg.version, RuleSource: cfg.ruleStatus}
		if reg != nil {
			opts.Registration = reg.Status
		}
		hs := &http.Server{Handler: worker.DebugHandler(srv, detector, opts), ReadHeaderTimeout: 5 * time.Second}
		debugDone := make(chan struct{})
		go func() {
			defer close(debugDone)
			// 调试接口出错不影响 Worker 的主要功能，只记日志。
			if err := hs.Serve(debugLis); !errors.Is(err, http.ErrServerClosed) {
				logger.Error("debug server", "err", err)
			}
		}()
		logger.Info("debug listening", "addr", debugLis.Addr().String())
		defer func() {
			hs.Close() // 调试请求不需要优雅结束
			<-debugDone
		}()
	}

	select {
	case err := <-serveErr:
		if reg != nil {
			deregister(logger, reg, cfg.shutdownTimeout)
		}
		return err
	case <-ctx.Done():
	}

	// 先撤销注册：SDK 收到新的节点列表后，把这个 Worker 负责的 key 改发给其他节点。
	// 等待期间 gRPC 照常服务，切换之前发来的计数不会因为连接关闭而丢失。
	if reg != nil {
		deregister(logger, reg, cfg.shutdownTimeout)
		logger.Info("waiting for SDKs to switch to other workers", "wait", cfg.deregisterWait)
		time.Sleep(cfg.deregisterWait)
	}

	// 关闭顺序：先 GracefulStop（停止接收新连接），再由 Worker 主动结束所有双向流。
	// 双向流不会自己结束，只调用 GracefulStop 会一直等到超时。
	logger.Info("shutting down")
	stopped := make(chan struct{})
	go func() {
		gs.GracefulStop()
		close(stopped)
	}()
	srv.Close()

	select {
	case <-stopped:
		logger.Info("worker stopped")
	case <-time.After(cfg.shutdownTimeout):
		logger.Warn("graceful stop timed out, forcing", "timeout", cfg.shutdownTimeout)
		gs.Stop()
		<-stopped
	}
	if err := <-serveErr; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
		return err
	}
	return nil
}

// deregister 撤销注册。失败时只记日志：租约会在 TTL 后自然过期，只是 SDK 切换得慢一些。
func deregister(logger *slog.Logger, reg registration, timeout time.Duration) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	if err := reg.Close(ctx); err != nil {
		logger.Warn("deregister failed; the lease will expire on its own", "err", err)
	}
}

func loadRules(path string) ([]registry.Rule, error) {
	if path == "" {
		return nil, nil
	}
	rules, err := registry.LoadRulesFile(path)
	if err != nil {
		return nil, fmt.Errorf("-rules: %w", err)
	}
	return rules, nil
}

func logRules(logger *slog.Logger, rules []registry.Rule) {
	if len(rules) == 0 {
		logger.Warn("no rules loaded: every reported key will be ignored (use -rules or -rules-from-etcd)")
		return
	}
	for _, r := range rules {
		logger.Info("rule loaded", "app", r.App, "prefix", r.Prefix, "window", r.Window(),
			"threshold", r.Threshold, "renew_threshold", r.RenewAt(), "hot_ttl", r.HotTTL(), "value_ttl", r.ValueTTL())
	}
}
