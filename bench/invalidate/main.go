// Command invalidate 测失效广播的延迟：一个实例调用 Invalidate，到各个实例收到 Worker 的失效通知（EventEvict）。
//
//	go -C bench run ./invalidate -workers 10.0.0.5:7700,10.0.0.5:7710
//
// 它在一个进程里创建 -instances 个 SDK Client（各自的连接和实例 ID，和多个业务实例一样），
// 轮流由其中一个对一个新 key 调用 Invalidate，用事件回调记下每个实例收到失效通知的时刻。
// 发出和收到都在同一个进程里，用同一个单调时钟计时，不受跨机器时钟偏差和 Windows 时钟精度的影响。
//
// 实例依次创建，间隔上报周期除以实例数，各实例的上报时刻错开，和独立启动的业务实例一样。
//
// 每一级先让每个实例以 -rates 里的速率在后台上报（key 在 -keys 个之间均匀分布，远低于判热阈值），
// 测上报压力下的延迟：Worker 按顺序处理同一条连接上的消息，失效消息可能排在上报批次后面。
// 报告输出为 markdown，同时保存在 -out 目录下。
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"math"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/ctyuet/guanlan"
)

// reportInterval 是 SDK 默认的上报周期，用来错开各实例的上报时刻。
const reportInterval = 500 * time.Millisecond

type config struct {
	workers   []string
	app       string
	prefix    string
	instances int
	runs      int
	interval  time.Duration
	timeout   time.Duration
	rates     []float64 // 每个实例每秒上报的次数，0 表示不上报
	keys      int
	warmup    time.Duration
	outDir    string
	// debugOffset 是调试接口端口相对 gRPC 端口的偏移，用来读 Worker 的版本号写进报告；读不到时写“-”。
	debugOffset int
}

func parseFlags(args []string) (config, error) {
	fs := flag.NewFlagSet("invalidate", flag.ContinueOnError)
	var c config
	var workers, rates string
	fs.StringVar(&workers, "workers", "", "Worker 的 gRPC 地址，多个用逗号分隔（必填，不会写进报告）")
	fs.StringVar(&c.app, "app", "demo", "应用名，要和 Worker 的规则一致")
	fs.StringVar(&c.prefix, "prefix", "item:", "key 前缀，以冒号结尾，冒号之前的部分作为 Cache 的命名空间")
	fs.IntVar(&c.instances, "instances", 3, "模拟的业务实例个数，至少 2 个")
	fs.IntVar(&c.runs, "runs", 500, "每一级的失效次数")
	fs.DurationVar(&c.interval, "interval", 20*time.Millisecond, "两次失效之间的间隔")
	fs.DurationVar(&c.timeout, "timeout", time.Second, "等待所有实例收到失效通知的最长时间，超时算丢失")
	fs.StringVar(&rates, "rates", "0,100000,400000", "逐级的后台上报速率（每个实例每秒的次数），0 表示不上报")
	fs.IntVar(&c.keys, "keys", 200_000, "后台上报的 key 个数")
	fs.DurationVar(&c.warmup, "warmup", 2*time.Second, "每一级开始上报之后、开始失效之前的等待")
	fs.StringVar(&c.outDir, "out", "results", "保存报告的目录")
	fs.IntVar(&c.debugOffset, "debug-offset", 1, "Worker 调试接口端口 = gRPC 端口 + 这个值，用来读版本号写进报告")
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
	case c.instances < 2:
		return config{}, errors.New("-instances must be at least 2")
	case !strings.HasSuffix(c.prefix, ":") || len(c.prefix) < 2:
		return config{}, errors.New("-prefix must look like name:")
	case c.runs <= 0 || c.keys <= 0 || c.timeout <= 0 || c.interval < 0 || c.warmup < 0:
		return config{}, errors.New("-runs, -keys and -timeout must be positive, -interval and -warmup not negative")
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
	progress := func(msg string) { fmt.Fprintf(os.Stderr, "[%s] %s\n", time.Now().Format("15:04:05"), msg) }
	report, err := run(ctx, cfg, progress)
	if report != "" {
		fmt.Print(report)
		if path, werr := save(cfg.outDir, report); werr != nil {
			fmt.Fprintln(os.Stderr, "bench/invalidate:", werr)
		} else {
			progress("report saved to " + path)
		}
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "bench/invalidate:", err)
		os.Exit(1)
	}
}

func save(dir, report string) (string, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", err
	}
	path := filepath.Join(dir, "invalidate-"+time.Now().Format("20060102-150405")+".md")
	return path, os.WriteFile(path, []byte(report), 0o644)
}

// evict 是某个实例收到的一条失效通知。at 取自 SDK 的事件，带单调时钟读数。
type evict struct {
	inst int
	key  string
	at   time.Time
}

type instance struct {
	client *guanlan.Client
	cache  *guanlan.Cache[struct{}]
}

// cluster 是同一进程里的一组 SDK 实例。
type cluster struct {
	insts    []instance
	evicts   chan evict
	overflow atomic.Uint64 // 事件通道满了而丢掉的通知，正常应为 0
}

func newCluster(cfg config) (*cluster, error) {
	cl := &cluster{evicts: make(chan evict, 4096)}
	invPrefix := cfg.prefix + "inv-"
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	for i := range cfg.instances {
		hook := func(e guanlan.Event) {
			if e.Type != guanlan.EventEvict || !strings.HasPrefix(e.Key, invPrefix) {
				return
			}
			select { // 回调在 SDK 收推送的协程里执行，不能阻塞
			case cl.evicts <- evict{inst: i, key: e.Key, at: e.Time}:
			default:
				cl.overflow.Add(1)
			}
		}
		c, err := guanlan.NewClient(guanlan.WithApp(cfg.app), guanlan.WithWorkers(cfg.workers...),
			guanlan.WithLogger(logger), guanlan.WithEventHook(hook))
		if err != nil {
			cl.close()
			return nil, err
		}
		cl.insts = append(cl.insts, instance{client: c, cache: guanlan.NewCache[struct{}](c, strings.TrimSuffix(cfg.prefix, ":"))})
		if i < cfg.instances-1 {
			time.Sleep(reportInterval / time.Duration(cfg.instances)) // 错开上报时刻
		}
	}
	return cl, nil
}

func (cl *cluster) close() {
	for _, in := range cl.insts {
		in.client.Close()
	}
}

// waitConnected 等所有实例都连上全部 Worker。
func (cl *cluster) waitConnected(ctx context.Context, n int, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		all := true
		for _, in := range cl.insts {
			if in.client.Stats().ConnectedWorkers != n {
				all = false
			}
		}
		if all {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("instances not connected to all %d workers after %s", n, timeout)
		}
		if err := sleepCtx(ctx, 20*time.Millisecond); err != nil {
			return err
		}
	}
}

func (cl *cluster) reported() uint64 {
	var n uint64
	for _, in := range cl.insts {
		n += in.client.Stats().ReportedKeys
	}
	return n
}

func (cl *cluster) invalidationDrops() uint64 {
	var n uint64
	for _, in := range cl.insts {
		n += in.client.Stats().InvalidationDrops
	}
	return n
}

// level 是一级速率的结果。延迟单位是纳秒，已排序。
type level struct {
	rate     float64
	reported float64 // 实际上报的 key 条数/秒，所有实例合计
	others   []int64 // 其他实例收到通知的延迟
	self     []int64 // 发起方自己收到广播的延迟
	lost     int     // 超时没收到的通知数
	drops    uint64  // 发不出去的失效消息数（没有连接正常的 Worker）
}

func run(ctx context.Context, cfg config, progress func(string)) (string, error) {
	cl, err := newCluster(cfg)
	if err != nil {
		return "", err
	}
	defer cl.close()
	progress(fmt.Sprintf("connecting %d instances to %d workers", cfg.instances, len(cfg.workers)))
	if err := cl.waitConnected(ctx, len(cfg.workers), 10*time.Second); err != nil {
		return "", err
	}

	keys := make([]string, cfg.keys)
	for i := range keys {
		keys[i] = cfg.prefix + strconv.Itoa(i)
	}
	var levels []level
	var runErr error
	for li, rate := range cfg.rates {
		progress(fmt.Sprintf("level %d/%d: %s reports/s per instance", li+1, len(cfg.rates), rateName(rate)))
		lv, err := measureLevel(ctx, cl, cfg, keys, li, rate)
		if err != nil {
			runErr = err
			break
		}
		levels = append(levels, lv)
	}
	if len(levels) == 0 {
		return "", runErr
	}
	var b strings.Builder
	writeReport(&b, cfg, workerVersions(ctx, cfg), levels, cl.overflow.Load())
	return b.String(), runErr
}

func measureLevel(ctx context.Context, cl *cluster, cfg config, keys []string, li int, rate float64) (level, error) {
	lv := level{rate: rate}
	loadCtx, stopLoad := context.WithCancel(ctx)
	var wg sync.WaitGroup
	if rate > 0 {
		for i, in := range cl.insts {
			wg.Go(func() { reportLoop(loadCtx, in.client, keys, rate, uint64(li*1000+i)) })
		}
	}
	defer func() {
		stopLoad()
		wg.Wait()
	}()
	if err := sleepCtx(ctx, cfg.warmup); err != nil {
		return lv, err
	}

	drops0, rep0, start := cl.invalidationDrops(), cl.reported(), time.Now()
	n := len(cl.insts)
	got := make([]time.Duration, n)
	for r := range cfg.runs {
		id := fmt.Sprintf("inv-%d-%d", li, r)
		key := cfg.prefix + id
		writer := r % n
		for i := range got {
			got[i] = -1
		}
		t0 := time.Now()
		cl.insts[writer].cache.Invalidate(id)
		received := 0
		timer := time.NewTimer(cfg.timeout)
	wait:
		for received < n {
			select {
			case ev := <-cl.evicts:
				if ev.key != key || got[ev.inst] >= 0 {
					continue // 上一次超时之后才到的通知
				}
				got[ev.inst] = ev.at.Sub(t0)
				received++
			case <-timer.C:
				break wait
			case <-ctx.Done():
				timer.Stop()
				return lv, ctx.Err()
			}
		}
		timer.Stop()
		for i, d := range got {
			switch {
			case d < 0:
				lv.lost++
			case i == writer:
				lv.self = append(lv.self, int64(d))
			default:
				lv.others = append(lv.others, int64(d))
			}
		}
		if err := sleepCtx(ctx, cfg.interval); err != nil {
			return lv, err
		}
	}
	lv.reported = float64(cl.reported()-rep0) / time.Since(start).Seconds()
	lv.drops = cl.invalidationDrops() - drops0
	slices.Sort(lv.others)
	slices.Sort(lv.self)
	return lv, nil
}

// reportLoop 以 rate 次/秒对随机 key 调用 Report，每 10 毫秒补齐一次。
func reportLoop(ctx context.Context, c *guanlan.Client, keys []string, rate float64, seed uint64) {
	rng := rand.New(rand.NewPCG(seed, 0x9e3779b97f4a7c15))
	t := time.NewTicker(10 * time.Millisecond)
	defer t.Stop()
	start := time.Now()
	var done float64
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-t.C:
			due := now.Sub(start).Seconds() * rate
			for ; done < due; done++ {
				c.Report(keys[rng.IntN(len(keys))])
			}
		}
	}
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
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
		return "不上报"
	}
	return fmtCount(rate)
}

func fmtCount(v float64) string {
	if v >= 10_000 {
		return strconv.FormatFloat(v/10_000, 'f', 1, 64) + " 万"
	}
	return strconv.FormatFloat(v, 'f', 0, 64)
}

func percentile(sorted []int64, p float64) int64 {
	if len(sorted) == 0 {
		return 0
	}
	i := int(math.Ceil(p*float64(len(sorted)))) - 1
	return sorted[min(max(i, 0), len(sorted)-1)]
}

func ms(ns int64) string { return strconv.FormatFloat(float64(ns)/1e6, 'f', 3, 64) }

func writeReport(b *strings.Builder, cfg config, versions []string, levels []level, overflow uint64) {
	fmt.Fprintf(b, "## 失效广播延迟 %s\n\n", time.Now().Format("2006-01-02"))
	fmt.Fprintf(b, "- Worker 版本：%s\n", strings.Join(versions, "，"))
	fmt.Fprintf(b, "- %d 个 Worker；同一进程里 %d 个 SDK 实例，各自连接全部 Worker，上报时刻依次错开 %s\n",
		len(cfg.workers), cfg.instances, (reportInterval / time.Duration(cfg.instances)).Round(time.Millisecond))
	fmt.Fprintf(b, "- 压测机：%s/%s，%d 个逻辑 CPU，%s\n", runtime.GOOS, runtime.GOARCH, runtime.NumCPU(), runtime.Version())
	fmt.Fprintf(b, "- 每一级失效 %d 次，间隔 %s，实例轮流发起，每次一个新 key；后台上报的 key 在 %d 个之间均匀分布，每级先上报 %s 再开始\n",
		cfg.runs, cfg.interval, cfg.keys, cfg.warmup)
	b.WriteString("- 延迟从调用 Invalidate 算起，到实例的 SDK 收到失效通知为止，同一个进程、同一个单调时钟\n\n")
	b.WriteString("| 后台上报（每实例/秒） | Worker 收到（合并后的 key 条数/秒） | 其他实例 P50 (ms) | P90 | P99 | 最大 | 发起方自己 P50 (ms) | P99 | 丢失 |\n")
	b.WriteString("|---|---|---|---|---|---|---|---|---|\n")
	for _, lv := range levels {
		fmt.Fprintf(b, "| %s | %s | %s | %s | %s | %s | %s | %s | %d / %d |\n",
			rateName(lv.rate), fmtCount(lv.reported),
			ms(percentile(lv.others, 0.5)), ms(percentile(lv.others, 0.9)), ms(percentile(lv.others, 0.99)), ms(percentile(lv.others, 1)),
			ms(percentile(lv.self, 0.5)), ms(percentile(lv.self, 0.99)),
			lv.lost, cfg.runs*cfg.instances)
	}
	b.WriteString("\n")
	for _, lv := range levels {
		if lv.drops > 0 {
			fmt.Fprintf(b, "- 注意：%s 这一级有 %d 条失效消息没有发出（没有连接正常的 Worker）\n", rateName(lv.rate), lv.drops)
		}
	}
	if overflow > 0 {
		fmt.Fprintf(b, "- 注意：事件通道满，丢掉了 %d 条通知，对应的次数算作丢失\n", overflow)
	}
}

// workerVersions 读每个 Worker 调试接口上的版本号，读不到的写“-”，不影响压测本身。
func workerVersions(ctx context.Context, cfg config) []string {
	hc := &http.Client{Timeout: 2 * time.Second}
	out := make([]string, len(cfg.workers))
	for i, w := range cfg.workers {
		out[i] = "-"
		host, port, err := net.SplitHostPort(w)
		if err != nil {
			continue
		}
		p, err := strconv.Atoi(port)
		if err != nil {
			continue
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+net.JoinHostPort(host, strconv.Itoa(p+cfg.debugOffset))+"/debug/stats", nil)
		if err != nil {
			continue
		}
		resp, err := hc.Do(req)
		if err != nil {
			continue
		}
		var st struct {
			Version string `json:"version"`
		}
		if json.NewDecoder(resp.Body).Decode(&st) == nil && st.Version != "" {
			out[i] = "`" + st.Version + "`"
		}
		resp.Body.Close()
	}
	return out
}
