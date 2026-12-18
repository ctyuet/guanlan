// Command bench 是观澜的端到端压测器。它从仓库源码编译并启动 Worker 和 demo-server，
// 按固定速率施加 Zipf 流量，对比开启和关闭观澜时的 Redis 请求量和接口延迟，并测量判热延迟。
// 结果输出为 markdown，可以原样贴进 docs/benchmark.md，同时保存在 -out 目录下。
//
//	go -C bench run . -redis 127.0.0.1:6379
//
// bench 是单独的 Go 模块，所以在仓库根目录用 go -C bench 运行。
//
// 场景（-scenario）：
//
//	compare  开关观澜的对照：每组用新进程，先清理 demo-server 在 Redis 里的数据（只删 guanlan-demo:item:*），
//	         预热 -warmup，再统计 -duration；共 -runs 轮，每轮开、关各一组，轮与轮之间交换先后
//	detect   判热延迟：在后台流量之上，挑冷门 id 突然以 -burst-rate 访问，测到 SDK 收到推送的耗时，重复 -detect-runs 次
//	full     缓存满时的新热点：先用 -full-fillers 个刚过阈值的 key 占满容量为 -full-capacity 的本地缓存，
//	         再让一个冷门 key 以 -burst-rate 暴涨 -full-surge；对比按热度淘汰和一律拒绝两种做法，各 -full-runs 轮
//	memory   内存稳定性：每 -mem-rotate 换一批 -mem-batch 个新的热点 key，持续 -mem-duration，采样本地条目数、
//	         强制 GC 之后的堆和协程数；默认 30 分钟，不包含在 all 里，要单独指定
//	failover 故障恢复：对 -workers 里最后一个 Worker 轮流执行 docker stop 和 docker kill（通过 -fault-cmd），
//	         测所有 SDK 摘除它、它负责的热 key 在其他 Worker 上重新判热、再拉起后重新加入的时间；
//	         需要 -etcd，不包含在 all 里
//	degrade  降级：不间断的流量下依次停 etcd、kill 全部 Worker、冻结一个 Worker，每种故障统计故障前、故障中、恢复三段的
//	         请求成败、延迟、Redis 压力和 SDK 状态；需要 -etcd、-workers 和带 {action}、{target} 的 -fault-cmd，不包含在 all 里
//	cluster  多节点验证：不间断的流量下从 2 个 Worker 扩到 -workers 的全部，逐个滚动重启，同时 kill 最后 3 个再拉起，
//	         测每一步所有 SDK 的节点列表多久收敛一致、请求是否失败、各 Worker 的上报份额；需要的参数同 degrade，
//	         至少 5 个 Worker，不包含在 all 里
//	debounce 判热防抖动：-debounce-keys 个 key 的访问速率在判热阈值的 -debounce-high 倍和 -debounce-low 倍之间交替
//	         （高 -debounce-high-for、低 -debounce-low-for），对比续期阈值等于判热阈值和规则里的续期阈值两种做法，
//	         统计判热次数、本地缓存承担的读取和 Redis 压力；各 -debounce-runs 组，每组约 1+-debounce-cycles 个周期，不包含在 all 里
//	all      compare、detect、full 都跑（默认，按默认参数约 20 分钟）
//
// 指定 -etcd 时不在本机起 Worker，demo-server 通过 etcd 发现已部署的 Worker（v0.3 的多 Worker 环境），
// 这时 all 只包含 compare 和 detect；-instances 起多个 demo-server，压测流量轮流发给它们（只用于 compare）。
//
// Redis 请求量取自 INFO stats 的 total_commands_processed，其他客户端的命令也会被算进去。
// 所以测量期间不要用别的程序访问这个 Redis；每组开始前会观察 2 秒，发现别的命令就中止。
// 报告里不写 Redis 的地址。
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"
)

type config struct {
	redisAddr    string
	scenario     string
	repo         string
	rulesPath    string
	outDir       string
	rate         float64
	ids          int
	zipfS        float64
	seed         int64
	warmup       time.Duration
	duration     time.Duration
	runs         int
	conc         int
	dbDelay      time.Duration
	capacity     int
	detectRuns   int
	burstRate    float64
	detectBgRate float64

	fullRuns       int
	fullCapacity   int
	fullFillers    int
	fullFillerRate float64
	fullFill       time.Duration
	fullSurge      time.Duration

	memDuration time.Duration
	memRotate   time.Duration
	memSample   time.Duration
	memBatch    int
	memCapacity int
	memKeyRate  float64
	memBgRate   float64

	workerPort int
	demoPort   int

	etcd      string // 不为空时 Worker 由外部提供，demo-server 通过这个 etcd 发现它们
	instances int    // demo-server 的个数

	workers      []string // failover：所有外部 Worker 的 gRPC 地址，故障注入针对最后一个
	faultCmd     string   // failover：故障命令，{action} 换成 stop、kill、start、inspect
	faultRuns    int
	faultTimeout time.Duration

	etcdContainer    string   // degrade：etcd 的容器名
	workerContainers []string // degrade：Worker 的容器名，和 -workers 一一对应
	degradePhase     time.Duration
	clusterWindow    time.Duration // cluster：收敛后统计上报份额的时长

	debounceKeys    int
	debounceHigh    float64 // 高的那段的速率，判热阈值的倍数
	debounceLow     float64 // 低的那段的速率，判热阈值的倍数
	debounceHighFor time.Duration
	debounceLowFor  time.Duration
	debounceCycles  int
	debounceRuns    int
}

func parseFlags(args []string) (config, error) {
	fs := flag.NewFlagSet("bench", flag.ContinueOnError)
	var c config
	fs.StringVar(&c.redisAddr, "redis", "127.0.0.1:6379", "Redis 地址（不会写进报告）")
	fs.StringVar(&c.scenario, "scenario", "all", "compare、detect、full、memory、failover、degrade、cluster、debounce 或 all（all 只含前三个）")
	fs.StringVar(&c.repo, "repo", "..", "仓库根目录，用来编译 Worker 和 demo-server")
	fs.StringVar(&c.rulesPath, "rules", "rules.json", "Worker 的规则文件")
	fs.StringVar(&c.outDir, "out", "results", "保存报告和进程日志的目录")
	fs.Float64Var(&c.rate, "rate", 3000, "对照实验的请求速率（次/秒）")
	fs.IntVar(&c.ids, "ids", 10_000, "id 的个数，也是 demo-server 预置的商品数")
	fs.Float64Var(&c.zipfS, "zipf-s", 1.1, "Zipf 分布的参数 s，必须大于 1")
	fs.Int64Var(&c.seed, "seed", 1, "随机种子，同一个种子产生同一个请求序列")
	fs.DurationVar(&c.warmup, "warmup", 30*time.Second, "每组的预热时长，不计入统计")
	fs.DurationVar(&c.duration, "duration", 60*time.Second, "每组的统计时长")
	fs.IntVar(&c.runs, "runs", 3, "对照实验的轮数")
	fs.IntVar(&c.conc, "conc", 64, "压测器的最大并发请求数")
	fs.DurationVar(&c.dbDelay, "db-delay", 5*time.Millisecond, "demo-server 模拟 DB 的查询延迟")
	fs.IntVar(&c.capacity, "capacity", 10_000, "观澜本地缓存的条目数上限")
	fs.IntVar(&c.detectRuns, "detect-runs", 20, "判热延迟的测量次数，每次用一个不同的 id")
	fs.Float64Var(&c.burstRate, "burst-rate", 5000, "判热延迟场景里突发访问的速率（次/秒）")
	fs.Float64Var(&c.detectBgRate, "detect-bg-rate", 3000, "判热延迟场景的后台 Zipf 流量（次/秒），0 表示不加")
	fs.IntVar(&c.fullRuns, "full-runs", 5, "缓存满场景每种做法的轮数")
	fs.IntVar(&c.fullCapacity, "full-capacity", 50, "缓存满场景里本地缓存的容量")
	fs.IntVar(&c.fullFillers, "full-fillers", 60, "用来占满缓存的 key 数，要大于容量")
	fs.Float64Var(&c.fullFillerRate, "full-filler-rate", 40, "每个填充 key 的访问速率（次/秒），要刚好超过判热阈值")
	fs.DurationVar(&c.fullFill, "full-fill", 20*time.Second, "暴涨前填充缓存的时长（另加 0～value_ttl 的随机抖动）")
	fs.DurationVar(&c.fullSurge, "full-surge", 15*time.Second, "暴涨持续的时长，要比 value_ttl 长")
	fs.DurationVar(&c.memDuration, "mem-duration", 30*time.Minute, "内存稳定性场景的时长")
	fs.DurationVar(&c.memRotate, "mem-rotate", time.Minute, "多久换一批热点 key")
	fs.DurationVar(&c.memSample, "mem-sample", 10*time.Second, "采样间隔")
	fs.IntVar(&c.memBatch, "mem-batch", 60, "每批热点 key 的个数")
	fs.IntVar(&c.memCapacity, "mem-capacity", 50, "内存稳定性场景里本地缓存的容量")
	fs.Float64Var(&c.memKeyRate, "mem-key-rate", 40, "每个热点 key 的访问速率（次/秒）")
	fs.Float64Var(&c.memBgRate, "mem-bg-rate", 600, "内存稳定性场景的 Zipf 背景流量（次/秒），0 表示不加")
	fs.IntVar(&c.workerPort, "worker-port", 17700, "Worker 的 gRPC 端口，调试端口用下一个")
	fs.IntVar(&c.demoPort, "demo-port", 18080, "demo-server 的业务端口，调试端口用下一个；多个 demo-server 时依次加 2")
	fs.StringVar(&c.etcd, "etcd", "", "etcd 地址，多个用逗号分隔（不会写进报告）。指定后不在本机起 Worker，demo-server 通过 etcd 发现已部署的 Worker")
	fs.IntVar(&c.instances, "instances", 1, "demo-server 的个数，压测流量按请求轮流发给它们；大于 1 时只能跑 compare 和 failover")
	var workers string
	fs.StringVar(&workers, "workers", "", "failover：所有 Worker 注册的 gRPC 地址，逗号分隔，故障注入针对最后一个；调试接口是端口加 1（不会写进报告）")
	fs.StringVar(&c.faultCmd, "fault-cmd", "", "failover：对最后一个 Worker 执行 docker 子命令的命令行，{action} 会换成 stop、kill、start、inspect，例如 ssh <主机> docker {action} guanlan-worker-2")
	fs.IntVar(&c.faultRuns, "fault-runs", 3, "failover：docker stop 和 docker kill 各做几次")
	fs.DurationVar(&c.faultTimeout, "fault-timeout", 30*time.Second, "failover：等待摘除、恢复、重新加入的最长时间")
	fs.StringVar(&c.etcdContainer, "etcd-container", "guanlan-etcd", "degrade：etcd 的容器名，替换 -fault-cmd 里的 {target}")
	var workerContainers string
	fs.StringVar(&workerContainers, "worker-containers", "guanlan-worker-1,guanlan-worker-2", "degrade：Worker 的容器名，逗号分隔，和 -workers 一一对应")
	fs.DurationVar(&c.degradePhase, "degrade-phase", 20*time.Second, "degrade：每种故障的故障前、故障中、恢复三段各统计多久")
	fs.DurationVar(&c.clusterWindow, "cluster-window", 10*time.Second, "cluster：节点列表收敛后统计各 Worker 上报份额的时长")
	fs.IntVar(&c.debounceKeys, "debounce-keys", 20, "debounce：波动的 key 数")
	fs.Float64Var(&c.debounceHigh, "debounce-high", 1.2, "debounce：高的那段的访问速率，判热阈值的倍数")
	fs.Float64Var(&c.debounceLow, "debounce-low", 0.7, "debounce：低的那段的访问速率，判热阈值的倍数，要低于 1、高于续期阈值")
	fs.DurationVar(&c.debounceHighFor, "debounce-high-for", 20*time.Second, "debounce：高的那段持续多久")
	fs.DurationVar(&c.debounceLowFor, "debounce-low-for", 70*time.Second, "debounce：低的那段持续多久，要不短于 hot_ttl，不防抖动时热 key 才会到期")
	fs.IntVar(&c.debounceCycles, "debounce-cycles", 3, "debounce：每组统计几个周期（预热另加一个周期）")
	fs.IntVar(&c.debounceRuns, "debounce-runs", 2, "debounce：每种做法几组")
	if err := fs.Parse(args); err != nil {
		return config{}, err
	}
	c.workers = splitList(workers)
	c.workerContainers = splitList(workerContainers)
	switch {
	case !slices.Contains([]string{"all", "compare", "detect", "full", "memory", "failover", "degrade", "cluster", "debounce"}, c.scenario):
		return config{}, fmt.Errorf("-scenario must be all, compare, detect, full, memory, failover, degrade, cluster or debounce, got %q", c.scenario)
	case c.zipfS <= 1:
		return config{}, errors.New("-zipf-s must be greater than 1")
	case c.rate <= 0 || c.ids <= 1 || c.runs <= 0 || c.conc <= 0 || c.detectRuns <= 0 || c.burstRate <= 0:
		return config{}, errors.New("-rate, -ids, -runs, -conc, -detect-runs and -burst-rate must be positive")
	case c.detectRuns > c.ids/2:
		return config{}, errors.New("-detect-runs must be at most half of -ids")
	case c.fullRuns <= 0 || c.fullCapacity <= 0 || c.fullFillerRate <= 0 || c.fullSurge <= 0:
		return config{}, errors.New("-full-runs, -full-capacity, -full-filler-rate and -full-surge must be positive")
	case c.fullFillers <= c.fullCapacity:
		return config{}, errors.New("-full-fillers must be larger than -full-capacity, otherwise the cache never fills")
	case fullFillerBase+c.fullFillers > c.ids*9/10:
		return config{}, errors.New("-full-fillers is too large for -ids")
	case c.memDuration <= 0 || c.memRotate <= 0 || c.memSample <= 0 || c.memBatch <= 0 || c.memCapacity <= 0 || c.memKeyRate <= 0:
		return config{}, errors.New("-mem-duration, -mem-rotate, -mem-sample, -mem-batch, -mem-capacity and -mem-key-rate must be positive")
	case memBase+(int(c.memDuration/c.memRotate)+2)*c.memBatch > c.ids*9/10:
		return config{}, errors.New("-mem-duration / -mem-rotate * -mem-batch is too large for -ids: hot keys would run into the cold ids")
	case c.debounceKeys <= 0 || c.debounceHighFor <= 0 || c.debounceLowFor <= 0 || c.debounceCycles <= 0 || c.debounceRuns <= 0:
		return config{}, errors.New("-debounce-keys, -debounce-high-for, -debounce-low-for, -debounce-cycles and -debounce-runs must be positive")
	case c.debounceHigh < 1.1 || c.debounceLow <= 0 || c.debounceLow >= 1:
		return config{}, errors.New("-debounce-high must be at least 1.1 and -debounce-low between 0 and 1 (exclusive)")
	case debounceBase+c.debounceKeys > c.ids*9/10:
		return config{}, errors.New("-debounce-keys is too large for -ids")
	case c.instances < 1:
		return config{}, errors.New("-instances must be positive")
	case c.instances > 1 && !slices.Contains([]string{"compare", "failover", "degrade", "cluster"}, c.scenario):
		return config{}, errors.New("-instances greater than 1 only works with -scenario compare, failover, degrade or cluster")
	case c.scenario == "failover" && (c.etcd == "" || len(c.workers) < 2):
		return config{}, errors.New("-scenario failover needs -etcd and at least 2 -workers")
	case c.scenario == "failover" && (!strings.Contains(c.faultCmd, "{action}") || c.faultRuns <= 0 || c.faultTimeout <= 0):
		return config{}, errors.New("-scenario failover needs -fault-cmd containing {action}, and positive -fault-runs and -fault-timeout")
	case c.scenario == "degrade" && (c.etcd == "" || len(c.workers) == 0 || len(c.workerContainers) != len(c.workers)):
		return config{}, errors.New("-scenario degrade needs -etcd, -workers, and one -worker-containers entry per worker")
	case c.scenario == "degrade" && (!strings.Contains(c.faultCmd, "{action}") || !strings.Contains(c.faultCmd, "{target}") ||
		c.etcdContainer == "" || c.degradePhase <= 0):
		return config{}, errors.New("-scenario degrade needs -fault-cmd containing {action} and {target}, -etcd-container and a positive -degrade-phase")
	case c.scenario == "cluster" && (c.etcd == "" || len(c.workers) < 5 || len(c.workerContainers) != len(c.workers)):
		return config{}, errors.New("-scenario cluster needs -etcd, at least 5 -workers, and one -worker-containers entry per worker")
	case c.scenario == "cluster" && (!strings.Contains(c.faultCmd, "{action}") || !strings.Contains(c.faultCmd, "{target}") ||
		c.faultTimeout <= 0 || c.clusterWindow <= 0):
		return config{}, errors.New("-scenario cluster needs -fault-cmd containing {action} and {target}, and positive -fault-timeout and -cluster-window")
	case c.etcd != "" && (c.scenario == "full" || c.scenario == "memory" || c.scenario == "debounce"):
		// 这几个场景要求 Worker 从空白状态开始（full），要读本机 Worker 的调试接口（memory），或者要换 Worker 的规则（debounce）。
		return config{}, fmt.Errorf("-scenario %s needs the local worker, drop -etcd", c.scenario)
	}
	for _, w := range c.workers {
		if _, port, err := net.SplitHostPort(w); err != nil {
			return config{}, fmt.Errorf("-workers: %w", err)
		} else if _, err := strconv.Atoi(port); err != nil {
			return config{}, fmt.Errorf("-workers: bad port in %q", w)
		}
	}
	var err error
	if c.repo, err = filepath.Abs(c.repo); err != nil {
		return config{}, err
	}
	if c.rulesPath, err = filepath.Abs(c.rulesPath); err != nil {
		return config{}, err
	}
	return c, nil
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
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, cfg); err != nil {
		fmt.Fprintln(os.Stderr, "bench:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, cfg config) error {
	progress := func(msg string) { fmt.Fprintf(os.Stderr, "[%s] %s\n", time.Now().Format("15:04:05"), msg) }

	r, err := loadRule(cfg.rulesPath)
	if err != nil {
		return err
	}
	if cfg.includes("memory") && cfg.memKeyRate*float64(r.WindowMs)/1000 < float64(r.Threshold)*1.2 {
		return fmt.Errorf("-mem-key-rate %.0f/s is too close to the threshold (%d per %d ms): keys may not become hot",
			cfg.memKeyRate, r.Threshold, r.WindowMs)
	}
	if cfg.includes("full") && cfg.fullFillerRate*float64(r.WindowMs)/1000 < float64(r.Threshold)*1.2 {
		return fmt.Errorf("-full-filler-rate %.0f/s is too close to the threshold (%d per %d ms): fillers may not stay hot",
			cfg.fullFillerRate, r.Threshold, r.WindowMs)
	}
	if cfg.includes("debounce") {
		if err := checkDebounce(cfg, r); err != nil {
			return err
		}
	}
	stamp := time.Now().Format("20060102-150405")
	git := readGit(cfg.repo)
	logDir := filepath.Join(cfg.outDir, stamp+"-logs")
	if err := os.MkdirAll(logDir, 0o755); err != nil {
		return err
	}
	binDir, err := os.MkdirTemp("", "guanlan-bench-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(binDir)

	progress("building worker and demo-server")
	bins, err := buildBinaries(ctx, cfg.repo, binDir)
	if err != nil {
		return err
	}
	probe := newRedisProbe(cfg.redisAddr)
	defer probe.close()
	version, err := probe.version(ctx)
	if err != nil {
		return fmt.Errorf("redis: %w", err)
	}
	rtt50, rtt99, err := probe.pingRTT(ctx, 500)
	if err != nil {
		return err
	}
	e := &env{cfg: cfg, bins: bins, probe: probe, rule: r, logDir: logDir, debug: &http.Client{Timeout: 5 * time.Second}}

	var b strings.Builder
	writeHeader(&b, cfg, r, git, version, rtt50, rtt99)
	var runErr error
	if cfg.includes("compare") {
		groups, err := e.runCompare(ctx, progress)
		if len(groups) > 0 {
			writeCompare(&b, groups)
		}
		runErr = err
	}
	if runErr == nil && cfg.includes("detect") {
		res, err := e.runDetect(ctx, progress)
		if len(res.lat) > 0 || res.timeouts > 0 {
			writeDetect(&b, res, cfg)
		}
		runErr = err
	}
	if runErr == nil && cfg.includes("full") {
		results, err := e.runFull(ctx, progress)
		if len(results) > 0 {
			writeFull(&b, results, cfg, r)
		}
		runErr = err
	}
	if runErr == nil && cfg.includes("memory") {
		res, err := e.runMemory(ctx, progress)
		if len(res.samples) > 0 {
			writeMemory(&b, res, cfg, r)
		}
		runErr = err
	}
	if runErr == nil && cfg.includes("debounce") {
		results, err := e.runDebounce(ctx, progress)
		if len(results) > 0 {
			writeDebounce(&b, results, cfg, r)
		}
		runErr = err
	}
	if runErr == nil && cfg.includes("failover") {
		results, overhead, err := e.runFailover(ctx, progress)
		if len(results) > 0 {
			writeFailover(&b, results, overhead, cfg)
		}
		runErr = err
	}
	if runErr == nil && cfg.includes("cluster") {
		results, err := e.runCluster(ctx, progress)
		if len(results) > 0 {
			writeCluster(&b, results, cfg)
		}
		runErr = err
	}
	if runErr == nil && cfg.includes("degrade") {
		results, err := e.runDegrade(ctx, progress)
		if len(results) > 0 {
			writeDegrade(&b, results, cfg)
		}
		runErr = err
	}
	if runErr != nil {
		fmt.Fprintf(&b, "**压测中止：** %v\n", runErr)
	}

	report := b.String()
	fmt.Print(report)
	path := filepath.Join(cfg.outDir, stamp+"-"+git.label()+".md")
	if err := os.WriteFile(path, []byte(report), 0o644); err != nil {
		return err
	}
	progress("report saved to " + path)
	return runErr
}

// includes 报告这次是否要跑 scenario 这个场景。memory、debounce 要跑很久，failover 等要准备故障命令，all 都不包含；
// 指定 -etcd 时 all 也不包含 full。
func (c config) includes(scenario string) bool {
	if c.scenario == scenario {
		return true
	}
	return c.scenario == "all" && !slices.Contains([]string{"memory", "failover", "degrade", "cluster", "debounce"}, scenario) && (c.etcd == "" || scenario != "full")
}

// writeHeader 输出报告开头：版本与环境、规则，以及对照实验的参数（只在跑了对照实验时）。
func writeHeader(b *strings.Builder, cfg config, r rule, git gitInfo, redisVersion string, rtt50, rtt99 int64) {
	commit := "`" + git.label() + "`"
	switch {
	case git.codeDirty:
		commit += "（被测代码有未提交的改动）"
	case git.benchDirty:
		commit += "（压测器本身有未提交的改动，被测代码就是这个 commit）"
	}
	fmt.Fprintf(b, "## 端到端压测 %s\n\n", time.Now().Format("2006-01-02"))
	fmt.Fprintf(b, "- commit：%s；%s/%s，%d 个逻辑 CPU，%s；计时：%s\n", commit, runtime.GOOS, runtime.GOARCH, runtime.NumCPU(), runtime.Version(), clockSource)
	fmt.Fprintf(b, "- Redis %s，在虚拟机里；压测机到 Redis 的往返（PING 500 次）P50 %s ms，P99 %s ms\n", redisVersion, ms(rtt50), ms(rtt99))
	if cfg.etcd == "" {
		b.WriteString("- Worker：本机 1 个，和 demo-server 一起每组新起\n")
	} else {
		fmt.Fprintf(b, "- Worker：已部署的 Worker，demo-server 通过 etcd 发现；各组之间不重启，热 key 状态会保留到 hot_ttl 过期；demo-server %d 个，请求轮流发给它们\n", cfg.instances)
	}
	fmt.Fprintf(b, "- 规则：窗口 %d ms，阈值 %d 次，hot_ttl %d s，value_ttl %d s；模拟 DB 延迟 %s；随机种子 %d\n",
		r.WindowMs, r.Threshold, r.HotTTLMs/1000, r.ValueTTLMs/1000, cfg.dbDelay, cfg.seed)
	if cfg.includes("compare") {
		hot, share := zipfHotSet(cfg.ids, cfg.zipfS, cfg.rate, r)
		fmt.Fprintf(b, "- 对照实验：%d 个 id，Zipf s=%g，固定 %.0f 次/秒（开环），阈值是总流量的 %.1f%%；压测器最大并发 %d；本地缓存容量 %d\n",
			cfg.ids, cfg.zipfS, cfg.rate, float64(r.Threshold)/(cfg.rate*float64(r.WindowMs)/1000)*100, cfg.conc, cfg.capacity)
		fmt.Fprintf(b, "- 每组预热 %s、统计 %s，%d 轮，每轮开关各一组、交替先后；每组用新进程，开始前清空演示数据\n", cfg.warmup, cfg.duration, cfg.runs)
		fmt.Fprintf(b, "- 按 Zipf 公式，一个窗口内期望访问次数达到阈值的 id 有 %d 个，占总流量 %.1f%%：开启观澜后 Redis 请求量的下降比例应该接近这个值\n", hot, share*100)
	}
	b.WriteString("\n")
}
