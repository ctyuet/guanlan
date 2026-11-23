// Command worker 启动一个观澜 Worker。
//
//	go run ./cmd/worker -addr :7700 -rules examples/rules.json
//
// 单机部署时规则来自 -rules 指定的 JSON 文件（格式见 internal/registry.ParseRules）。
//
// 调试接口（/debug/stats、/debug/hotkeys、/debug/pprof/）在 -debug-addr 上单独监听，
// 默认只监听本机回环地址；在容器里需要别的容器访问时，设成 :7701。设为空字符串则关闭。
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
	"syscall"
	"time"

	"google.golang.org/grpc"

	guanlanpb "github.com/ctyuet/guanlan/api/proto"
	"github.com/ctyuet/guanlan/internal/registry"
	"github.com/ctyuet/guanlan/internal/worker"
)

func main() {
	addr := flag.String("addr", ":7700", "gRPC 监听地址")
	debugAddr := flag.String("debug-addr", "127.0.0.1:7701", "调试接口的 HTTP 监听地址，为空则不开启")
	rulesPath := flag.String("rules", "", "判热规则 JSON 文件路径")
	shutdownTimeout := flag.Duration("shutdown-timeout", 5*time.Second, "优雅关闭的最长等待时间，超时后强制关闭")
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))

	// Windows 上 Ctrl+C 是 os.Interrupt；容器里 docker stop 发送的是 SIGTERM。
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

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
	if err := run(ctx, logger, lis, debugLis, rules, *shutdownTimeout); err != nil {
		logger.Error("worker exited", "err", err)
		os.Exit(1)
	}
}

// run 在 lis 上提供 gRPC 服务、在 debugLis 上提供调试接口（为 nil 时不开启），直到 ctx 结束后优雅关闭。
func run(ctx context.Context, logger *slog.Logger, lis, debugLis net.Listener, rules []registry.Rule, shutdownTimeout time.Duration) error {
	ruleSource, err := registry.NewStaticRuleSource(rules)
	if err != nil {
		return err
	}
	updates := ruleSource.Watch(ctx)
	initial := <-updates
	logRules(logger, initial)
	detector := worker.NewDetector(initial, logger)
	go func() {
		for rs := range updates { // 静态规则只推送一次；换成 etcd 后，这里接收规则变更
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

	if debugLis != nil {
		hs := &http.Server{Handler: worker.DebugHandler(srv, detector), ReadHeaderTimeout: 5 * time.Second}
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
		return err
	case <-ctx.Done():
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
	case <-time.After(shutdownTimeout):
		logger.Warn("graceful stop timed out, forcing", "timeout", shutdownTimeout)
		gs.Stop()
		<-stopped
	}
	if err := <-serveErr; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
		return err
	}
	return nil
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
		logger.Warn("no rules loaded: every reported key will be ignored (use -rules)")
		return
	}
	for _, r := range rules {
		logger.Info("rule loaded", "app", r.App, "prefix", r.Prefix, "window", r.Window(),
			"threshold", r.Threshold, "hot_ttl", r.HotTTL(), "value_ttl", r.ValueTTL())
	}
}
