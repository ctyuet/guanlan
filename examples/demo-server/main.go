// Command demo-server 是观澜的演示服务：一个读多写少、有热点的商品详情接口，
// 用来对比开启和关闭观澜时 Redis 的请求量和接口延迟。
//
//	go -C examples run ./demo-server -redis 127.0.0.1:6379 -worker 127.0.0.1:7700 -guanlan on
//
// 多 Worker 部署时用 -etcd 代替 -worker，通过 etcd 发现 Worker（Worker 要带 -etcd 启动）：
//
//	go -C examples run ./demo-server -redis 127.0.0.1:6379 -etcd 127.0.0.1:2379
//
// examples 是单独的 Go 模块，所以在仓库根目录用 go -C examples 运行，或者先进入 examples 目录。
//
// 读取：观澜本地缓存（只缓存热 key）→ Redis → 模拟 DB（内存 map，每次查询人为延迟 -db-delay）。
// 修改：写模拟 DB → 删 Redis → Invalidate（删本实例的本地副本，并经 Worker 广播给其他实例）。
//
// 业务端口（-addr）：
//
//	GET /item/{id}    读取商品。预置的商品 id 是 0 到 -items 减 1
//	PUT /item/{id}    修改商品，版本号加一。请求体可选：{"name": "...", "price": 123}
//
// 调试端口（-debug-addr，默认只监听本机，为空则关闭）：
//
//	GET /debug/stats   请求数、各层承担的读取次数（本地、Redis、DB）、SDK 计数器
//	GET /debug/events  最近的 SDK 事件（判热、续期、到期、失效），可用 ?key= 和 ?type= 过滤
//	    /debug/pprof/  Go 运行时性能分析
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
	"strings"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"

	"github.com/ctyuet/guanlan"
	guanlanetcd "github.com/ctyuet/guanlan/etcd"
)

type config struct {
	addr      string
	debugAddr string
	redisAddr string
	redisTTL  time.Duration
	guanlan   bool
	app       string
	workers   []string
	etcd      []string // 不为空时通过 etcd 发现 Worker，不用 workers
	etcdPfx   string
	items     int
	dbDelay   time.Duration
	capacity  int
	evict     bool // 缓存满时按热度淘汰；false 表示一律拒绝新 key
	events    int
}

func parseFlags(args []string) (config, error) {
	fs := flag.NewFlagSet("demo-server", flag.ContinueOnError)
	var c config
	var mode, workers, etcdAddrs, eviction string
	fs.StringVar(&c.addr, "addr", "127.0.0.1:8080", "业务 HTTP 监听地址")
	fs.StringVar(&c.debugAddr, "debug-addr", "127.0.0.1:8081", "调试接口的 HTTP 监听地址，为空则不开启")
	fs.StringVar(&c.redisAddr, "redis", "127.0.0.1:6379", "Redis 地址")
	fs.DurationVar(&c.redisTTL, "redis-ttl", 10*time.Minute, "写入 Redis 的商品的过期时间")
	fs.StringVar(&mode, "guanlan", "on", "是否开启观澜：on 或 off（对照组）")
	fs.StringVar(&c.app, "app", "demo", "观澜的应用名，要和 Worker 规则里的 app 一致")
	fs.StringVar(&workers, "worker", "127.0.0.1:7700", "Worker 的 gRPC 地址，多个用逗号分隔")
	fs.StringVar(&etcdAddrs, "etcd", "", "etcd 地址，多个用逗号分隔；指定后通过 etcd 发现 Worker，不能和 -worker 同时使用")
	fs.StringVar(&c.etcdPfx, "etcd-prefix", guanlanetcd.DefaultPrefix, "Worker 注册用的 key 前缀，和 Worker 的 -etcd-prefix 一致")
	fs.IntVar(&c.items, "items", 10_000, "模拟 DB 里预置的商品数")
	fs.DurationVar(&c.dbDelay, "db-delay", 5*time.Millisecond, "模拟 DB 每次查询的延迟")
	fs.IntVar(&c.capacity, "capacity", guanlan.DefaultCapacity, "观澜本地缓存的条目数上限")
	fs.StringVar(&eviction, "eviction", "heat", "缓存满时的做法：heat（按热度采样淘汰，默认）或 reject（一律拒绝新 key，用于对比）")
	fs.IntVar(&c.events, "events", 4096, "/debug/events 保留的最近事件数")
	if err := fs.Parse(args); err != nil {
		return config{}, err
	}
	switch mode {
	case "on":
		c.guanlan = true
	case "off":
	default:
		return config{}, fmt.Errorf("-guanlan must be on or off, got %q", mode)
	}
	c.etcd = splitList(etcdAddrs)
	if len(c.etcd) > 0 {
		explicitWorker := false
		fs.Visit(func(f *flag.Flag) { explicitWorker = explicitWorker || f.Name == "worker" })
		if explicitWorker {
			return config{}, errors.New("-worker and -etcd cannot be used together")
		}
	} else {
		c.workers = splitList(workers)
		if c.guanlan && len(c.workers) == 0 {
			return config{}, errors.New("-worker or -etcd is required when -guanlan=on")
		}
	}
	switch eviction {
	case "heat":
		c.evict = true
	case "reject":
	default:
		return config{}, fmt.Errorf("-eviction must be heat or reject, got %q", eviction)
	}
	if c.items <= 0 || c.events <= 0 {
		return config{}, errors.New("-items and -events must be positive")
	}
	return c, nil
}

// splitList 把逗号分隔的列表拆开，去掉空白和空项。
func splitList(s string) []string {
	var out []string
	for _, v := range strings.Split(s, ",") {
		if v = strings.TrimSpace(v); v != "" {
			out = append(out, v)
		}
	}
	return out
}

func main() {
	cfg, err := parseFlags(os.Args[1:])
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return
		}
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, logger, cfg); err != nil {
		logger.Error("demo-server exited", "err", err)
		os.Exit(1)
	}
}

// run 连接 Redis 和观澜，提供业务接口和调试接口，直到 ctx 结束后关闭。
func run(ctx context.Context, logger *slog.Logger, cfg config) error {
	rdb := redis.NewClient(&redis.Options{Addr: cfg.redisAddr})
	defer rdb.Close()
	pingCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	err := rdb.Ping(pingCtx).Err()
	cancel()
	if err != nil {
		return fmt.Errorf("connect redis %s: %w", cfg.redisAddr, err)
	}

	events := newEventLog(cfg.events)
	s := &server{
		logger:    logger,
		store:     redisStore{rdb},
		db:        newMockDB(cfg.items, cfg.dbDelay),
		redisTTL:  cfg.redisTTL,
		events:    events,
		startedAt: time.Now(),
	}
	if cfg.guanlan {
		workers := guanlan.WithWorkers(cfg.workers...)
		if len(cfg.etcd) > 0 {
			cli, err := clientv3.New(clientv3.Config{
				Endpoints:   cfg.etcd,
				DialTimeout: 5 * time.Second,
				DialOptions: guanlanetcd.DialOptions(), // etcd 恢复后尽快连回去
				Logger:      zap.NewNop(),              // 连接问题由节点发现的日志报告
			})
			if err != nil {
				return fmt.Errorf("etcd client: %w", err)
			}
			defer cli.Close() // 在观澜 Client 关闭之后执行
			workers = guanlan.WithDiscovery(guanlanetcd.NewDiscovery(cli,
				guanlanetcd.WithPrefix(cfg.etcdPfx), guanlanetcd.WithLogger(logger)))
		}
		client, err := guanlan.NewClient(
			guanlan.WithApp(cfg.app),
			workers,
			guanlan.WithLogger(logger),
			guanlan.WithEventHook(events.add),
		)
		if err != nil {
			return err
		}
		defer client.Close() // 在 HTTP 服务关闭之后执行
		s.client = client
		opts := []guanlan.CacheOption{guanlan.WithCapacity(cfg.capacity)}
		if !cfg.evict {
			opts = append(opts, guanlan.WithoutEviction())
		}
		s.items = guanlan.NewCache[Item](client, "item", opts...)
	}

	lis, err := net.Listen("tcp", cfg.addr)
	if err != nil {
		return err
	}
	var dlis net.Listener
	if cfg.debugAddr != "" {
		if dlis, err = net.Listen("tcp", cfg.debugAddr); err != nil {
			lis.Close()
			return err
		}
	}

	hs := &http.Server{Handler: s.routes(), ReadHeaderTimeout: 5 * time.Second, IdleTimeout: time.Minute}
	serveErr := make(chan error, 1)
	go func() { serveErr <- hs.Serve(lis) }()

	var ds *http.Server
	debugDone := make(chan struct{})
	if dlis != nil {
		ds = &http.Server{Handler: s.debugRoutes(), ReadHeaderTimeout: 5 * time.Second}
		go func() {
			defer close(debugDone)
			// 调试接口出错不影响业务接口，只记日志（和 Worker 的做法一致）。
			if err := ds.Serve(dlis); !errors.Is(err, http.ErrServerClosed) {
				logger.Error("debug server", "err", err)
			}
		}()
	} else {
		close(debugDone)
	}
	logger.Info("demo-server listening", "addr", lis.Addr().String(), "debug", cfg.debugAddr,
		"guanlan", cfg.guanlan, "workers", cfg.workers, "etcd", cfg.etcd, "evict", cfg.evict, "items", cfg.items, "db_delay", cfg.dbDelay)

	select {
	case err = <-serveErr:
	case <-ctx.Done():
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if serr := hs.Shutdown(shutdownCtx); serr != nil {
		hs.Close()
	}
	if ds != nil {
		ds.Close() // 调试请求不需要优雅结束
	}
	<-debugDone
	if err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	logger.Info("demo-server stopped")
	return nil
}
