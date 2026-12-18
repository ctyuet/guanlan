// Command worker 是 Worker 的吞吐压测器。它模拟多个 SDK，直接通过 gRPC 向 Worker 上报，
// 按 -rates 逐级加大速率，每一级读 Worker 的 /debug/stats，算出每秒处理的 key 条数和占用的 CPU。
// 处理量不再随速率上升、CPU 接近 GOMAXPROCS 时，就是 Worker 的处理上限。
//
//	go -C bench run ./worker -workers 10.0.0.5:7700
//	go -C bench run ./worker -workers 10.0.0.5:7700,10.0.0.5:7710
//
// 多个 Worker 时，key 按 SDK 同样的一致性哈希分配，每个 Worker 收到自己那一份。
// key 在 -keys 个之间均匀分布，每个 key 每秒被上报的次数远低于判热阈值，测的是计数本身的开销，
// 不包含判热推送。报告输出为 markdown，同时保存在 -out 目录下。
//
// Worker 的调试接口要能从压测机访问（默认是 gRPC 端口加 1）。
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
	"strconv"
	"strings"
	"syscall"
	"time"
)

type config struct {
	workers     []string
	debugAddrs  []string // 每个 Worker 调试接口的地址，由 -debug-offset 推出
	debugOffset int
	app         string
	prefix      string
	keys        int
	sdks        int
	interval    time.Duration
	batch       int
	rates       []float64 // 0 表示不限速
	warmup      time.Duration
	step        time.Duration
	outDir      string
	reclaim     time.Duration // 施压结束后观察窗口回收的时长，0 表示不观察
}

func parseFlags(args []string) (config, error) {
	fs := flag.NewFlagSet("worker", flag.ContinueOnError)
	var c config
	var workers, rates string
	fs.StringVar(&workers, "workers", "", "Worker 的 gRPC 地址，多个用逗号分隔（必填，不会写进报告）")
	fs.IntVar(&c.debugOffset, "debug-offset", 1, "调试接口端口 = gRPC 端口 + 这个值")
	fs.StringVar(&c.app, "app", "demo", "上报使用的应用名，要和 Worker 的规则一致")
	fs.StringVar(&c.prefix, "prefix", "item:", "key 前缀，要能匹配 Worker 的规则，否则 key 会被直接丢弃")
	fs.IntVar(&c.keys, "keys", 200_000, "key 的个数")
	fs.IntVar(&c.sdks, "sdks", 8, "模拟的 SDK 个数，每个 SDK 对每个 Worker 一条连接")
	fs.DurationVar(&c.interval, "interval", 500*time.Millisecond, "上报周期，和 SDK 默认值一致")
	fs.IntVar(&c.batch, "batch", 2000, "每批最多的 key 数，和 SDK 一致")
	fs.StringVar(&rates, "rates", "100000,200000,400000,800000,0", "逐级的总速率（key 条数/秒），0 表示不限速")
	fs.DurationVar(&c.warmup, "warmup", 3*time.Second, "每一级的预热时长")
	fs.DurationVar(&c.step, "step", 10*time.Second, "每一级的统计时长")
	fs.StringVar(&c.outDir, "out", "results", "保存报告的目录")
	fs.DurationVar(&c.reclaim, "reclaim", 0, "施压结束后继续观察多久：窗口数、回收耗时、单个分片持锁和 GC 之后的堆；0 表示不观察")
	if err := fs.Parse(args); err != nil {
		return config{}, err
	}
	for _, w := range strings.Split(workers, ",") {
		if w = strings.TrimSpace(w); w != "" {
			c.workers = append(c.workers, w)
		}
	}
	for _, r := range strings.Split(rates, ",") {
		v, err := strconv.ParseFloat(strings.TrimSpace(r), 64)
		if err != nil || v < 0 {
			return config{}, fmt.Errorf("-rates: bad rate %q", r)
		}
		c.rates = append(c.rates, v)
	}
	switch {
	case len(c.workers) == 0:
		return config{}, errors.New("-workers is required")
	case c.keys < len(c.workers) || c.sdks <= 0 || c.batch <= 0 || c.interval <= 0 || c.step <= 0 || c.warmup < 0 || c.reclaim < 0:
		return config{}, errors.New("-keys, -sdks, -batch, -interval and -step must be positive, -keys at least the number of workers, -warmup and -reclaim not negative")
	}
	for _, w := range c.workers {
		d, err := debugAddr(w, c.debugOffset)
		if err != nil {
			return config{}, err
		}
		c.debugAddrs = append(c.debugAddrs, d)
	}
	return c, nil
}

// debugAddr 由 gRPC 地址推出调试接口的地址。
func debugAddr(grpcAddr string, offset int) (string, error) {
	host, port, err := net.SplitHostPort(grpcAddr)
	if err != nil {
		return "", fmt.Errorf("worker address %q: %w", grpcAddr, err)
	}
	p, err := strconv.Atoi(port)
	if err != nil {
		return "", fmt.Errorf("worker address %q: bad port", grpcAddr)
	}
	return net.JoinHostPort(host, strconv.Itoa(p+offset)), nil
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
	progress := func(msg string) { fmt.Fprintf(os.Stderr, "[%s] %s\n", time.Now().Format("15:04:05"), msg) }
	report, err := run(ctx, cfg, progress)
	if report != "" {
		fmt.Print(report)
		if path, werr := save(cfg.outDir, report); werr != nil {
			fmt.Fprintln(os.Stderr, "bench/worker:", werr)
		} else {
			progress("report saved to " + path)
		}
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "bench/worker:", err)
		os.Exit(1)
	}
}

func save(dir, report string) (string, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", err
	}
	path := filepath.Join(dir, "worker-"+time.Now().Format("20060102-150405")+".md")
	return path, os.WriteFile(path, []byte(report), 0o644)
}

// run 连接所有 Worker，逐级施压并统计，返回 markdown 报告。中途出错时返回已经测完的部分。
func run(ctx context.Context, cfg config, progress func(string)) (string, error) {
	hc := &http.Client{Timeout: 5 * time.Second}
	nodes := make([]*node, len(cfg.workers))
	for i, w := range cfg.workers {
		nodes[i] = &node{addr: w, debugURL: "http://" + cfg.debugAddrs[i] + "/debug/stats"}
	}
	before, err := snapshot(ctx, hc, nodes)
	if err != nil {
		return "", err
	}
	var memBefore []memPoint
	if cfg.reclaim > 0 {
		if memBefore, err = memSnapshot(ctx, hc, cfg); err != nil {
			return "", err
		}
	}

	progress(fmt.Sprintf("connecting %d sdks to %d workers", cfg.sdks, len(nodes)))
	l, err := newLoad(ctx, cfg)
	if err != nil {
		return "", err
	}
	defer l.close()

	var steps []stepResult
	var runErr error
	for _, rate := range cfg.rates {
		progress("rate " + rateName(rate))
		s, err := measureStep(ctx, hc, nodes, l, rate, cfg)
		if err != nil {
			runErr = fmt.Errorf("rate %s: %w", rateName(rate), err)
			break
		}
		steps = append(steps, s)
		if err := l.err(); err != nil {
			runErr = err
			break
		}
	}

	var b strings.Builder
	writeReport(&b, cfg, before, steps)
	if runErr == nil && cfg.reclaim > 0 {
		progress(fmt.Sprintf("load stopped, watching reclaim for %s", cfg.reclaim))
		res, err := observeReclaim(ctx, hc, cfg, memBefore, cfg.reclaim)
		if err != nil {
			runErr = fmt.Errorf("reclaim: %w", err)
		} else {
			writeReclaim(&b, res, cfg.reclaim)
		}
	}
	if runErr != nil {
		fmt.Fprintf(&b, "**压测中止：** %v\n", runErr)
	}
	return b.String(), runErr
}

// stepResult 是一级速率的统计结果。
type stepResult struct {
	rate    float64
	elapsed time.Duration
	sent    uint64      // 压测器发出的 key 条数
	nodes   []nodeDelta // 每个 Worker 的增量，顺序同 -workers
}

type nodeDelta struct {
	reported, counted, detected uint64
	cpuSeconds                  float64
}

// measureStep 以 rate 施压：先预热，再统计 step 时长内压测器发出的量和每个 Worker 处理的量。
func measureStep(ctx context.Context, hc *http.Client, nodes []*node, l *load, rate float64, cfg config) (stepResult, error) {
	stop := l.start(rate)
	defer stop()
	if err := sleepCtx(ctx, cfg.warmup); err != nil {
		return stepResult{}, err
	}
	s1, err := snapshot(ctx, hc, nodes)
	if err != nil {
		return stepResult{}, err
	}
	sent1, t1 := l.sent(), time.Now()
	if err := sleepCtx(ctx, cfg.step); err != nil {
		return stepResult{}, err
	}
	sent2, t2 := l.sent(), time.Now()
	s2, err := snapshot(ctx, hc, nodes)
	if err != nil {
		return stepResult{}, err
	}
	r := stepResult{rate: rate, elapsed: t2.Sub(t1), sent: sent2 - sent1}
	for i := range nodes {
		a, b := s1[i], s2[i]
		r.nodes = append(r.nodes, nodeDelta{
			reported:   b.Server.ReportedKeys - a.Server.ReportedKeys,
			counted:    b.Detector.CountedKeys - a.Detector.CountedKeys,
			detected:   b.Detector.Detected - a.Detector.Detected,
			cpuSeconds: b.Runtime.CPUSeconds - a.Runtime.CPUSeconds,
		})
	}
	return r, nil
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func rateName(rate float64) string {
	if rate == 0 {
		return "不限速"
	}
	return fmtCount(rate)
}

// fmtCount 把大数写成“12.3 万”这样的形式。
func fmtCount(v float64) string {
	if v >= 10_000 {
		return strconv.FormatFloat(v/10_000, 'f', 1, 64) + " 万"
	}
	return strconv.FormatFloat(v, 'f', 0, 64)
}

func writeReport(b *strings.Builder, cfg config, before []workerStats, steps []stepResult) {
	fmt.Fprintf(b, "## Worker 吞吐 %s\n\n", time.Now().Format("2006-01-02"))
	for i, st := range before {
		fmt.Fprintf(b, "- Worker %d：版本 `%s`，GOMAXPROCS %d，可用 CPU %d；开始时已有 %d 个窗口\n",
			i+1, orDash(st.Version), st.Runtime.GOMAXPROCS, st.Runtime.NumCPU, st.Detector.Windows)
	}
	fmt.Fprintf(b, "- 压测机：%s/%s，%d 个逻辑 CPU，%s\n", runtime.GOOS, runtime.GOARCH, runtime.NumCPU(), runtime.Version())
	fmt.Fprintf(b, "- 模拟 %d 个 SDK，每 %s 上报一次，每批最多 %d 个 key；%d 个 key 均匀分布（前缀 `%s`）；每级预热 %s、统计 %s\n",
		cfg.sdks, cfg.interval, cfg.batch, cfg.keys, cfg.prefix, cfg.warmup, cfg.step)
	b.WriteString("- 处理量取自 Worker 的 `reported_keys`（收到的 key 条数，处理是同步的，收到即处理完）；CPU 是 Worker 进程占用的核数\n\n")

	b.WriteString("| 设定速率（条/秒） | 实际发出 | Worker 处理 |")
	for i := range before {
		fmt.Fprintf(b, " Worker %d 处理 | Worker %d CPU |", i+1, i+1)
	}
	b.WriteString("\n|---|---|---|")
	for range before {
		b.WriteString("---|---|")
	}
	b.WriteString("\n")
	var notes []string
	for _, s := range steps {
		sec := s.elapsed.Seconds()
		var total, detected uint64
		var uncounted bool
		for _, n := range s.nodes {
			total += n.reported
			detected += n.detected
			// 两个计数在同一次采样里也不是同一时刻读的，有少量出入；规则配错时 counted 会接近 0
			uncounted = uncounted || float64(n.counted) < float64(n.reported)*0.9
		}
		fmt.Fprintf(b, "| %s | %s | %s |", rateName(s.rate), fmtCount(float64(s.sent)/sec), fmtCount(float64(total)/sec))
		for _, n := range s.nodes {
			fmt.Fprintf(b, " %s | %.2f 核 |", fmtCount(float64(n.reported)/sec), n.cpuSeconds/sec)
		}
		b.WriteString("\n")
		if detected > 0 {
			notes = append(notes, fmt.Sprintf("速率 %s 时有 %d 次判热，处理量里包含了推送的开销", rateName(s.rate), detected))
		}
		if uncounted {
			notes = append(notes, fmt.Sprintf("速率 %s 时有 key 没有匹配规则（counted_keys 小于 reported_keys），检查 -app 和 -prefix", rateName(s.rate)))
		}
	}
	b.WriteString("\n")
	for _, n := range notes {
		fmt.Fprintf(b, "- 注意：%s\n", n)
	}
	if len(notes) > 0 {
		b.WriteString("\n")
	}
}

func orDash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}
