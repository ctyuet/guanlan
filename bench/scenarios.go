package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"net/http"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
)

// env 是一次压测的运行环境：配置、编译好的程序、Redis 探针和日志目录。
type env struct {
	cfg    config
	bins   binaries
	probe  *redisProbe
	rule   rule
	logDir string
	debug  *http.Client
}

func (e *env) workerAddr() string      { return "127.0.0.1:" + strconv.Itoa(e.cfg.workerPort) }
func (e *env) workerDebugAddr() string { return "127.0.0.1:" + strconv.Itoa(e.cfg.workerPort+1) }

// 第 i 个 demo-server 的业务端口是 demoPort+2i，调试端口是再加 1。
func (e *env) demoAddr(i int) string      { return "127.0.0.1:" + strconv.Itoa(e.cfg.demoPort+2*i) }
func (e *env) demoDebugAddr(i int) string { return "127.0.0.1:" + strconv.Itoa(e.cfg.demoPort+2*i+1) }
func (e *env) demoURL(i int) string       { return "http://" + e.demoAddr(i) }
func (e *env) demoDebugURL(i int) string  { return "http://" + e.demoDebugAddr(i) }

// demoURLs 返回所有 demo-server 的地址，压测流量轮流发给它们。
func (e *env) demoURLs() []string {
	out := make([]string, e.cfg.instances)
	for i := range out {
		out[i] = e.demoURL(i)
	}
	return out
}

func modeName(on bool) string {
	if on {
		return "on"
	}
	return "off"
}

// startServers 启动一组新的进程：开启观澜、又没有指定 -etcd 时先起本机的 Worker，再起 instances 个 demo-server。
// 每组都用新进程，本地缓存、模拟 DB 都从空白开始；指定 -etcd 时 Worker 是外部的，热 key 状态在组与组之间保留。
// demoArgs 追加到 demo-server 的参数后面，同名参数以后面的为准。返回的 stop 按相反顺序结束它们。
func (e *env) startServers(ctx context.Context, on bool, tag string, demoArgs ...string) (stop func(), err error) {
	var procs []*proc
	stop = func() {
		for i := len(procs) - 1; i >= 0; i-- {
			procs[i].stop()
		}
	}
	workerArgs := []string{"-etcd", e.cfg.etcd}
	if e.cfg.etcd == "" {
		workerArgs = []string{"-worker", e.workerAddr()}
		if on {
			w, err := startProc("worker", e.bins.worker, filepath.Join(e.logDir, tag+"-worker.log"),
				"-addr", e.workerAddr(), "-debug-addr", e.workerDebugAddr(), "-rules", e.cfg.rulesPath)
			if err != nil {
				return nil, err
			}
			procs = append(procs, w)
			if err := waitReady(ctx, w, "http://"+e.workerDebugAddr()+"/debug/stats"); err != nil {
				stop()
				return nil, err
			}
		}
	}
	for i := range e.cfg.instances {
		name := "demo"
		if e.cfg.instances > 1 {
			name += strconv.Itoa(i + 1)
		}
		args := append([]string{
			"-addr", e.demoAddr(i), "-debug-addr", e.demoDebugAddr(i), "-redis", e.cfg.redisAddr,
			"-guanlan", modeName(on), "-items", strconv.Itoa(e.cfg.ids),
			"-db-delay", e.cfg.dbDelay.String(), "-capacity", strconv.Itoa(e.cfg.capacity),
		}, workerArgs...)
		args = append(args, demoArgs...)
		d, err := startProc(name, e.bins.demo, filepath.Join(e.logDir, tag+"-"+name+".log"), args...)
		if err != nil {
			stop()
			return nil, err
		}
		procs = append(procs, d)
		if err := waitReady(ctx, d, e.demoDebugURL(i)+"/debug/stats"); err != nil {
			stop()
			return nil, err
		}
		if on {
			if err := e.waitConnected(ctx, i, 0); err != nil {
				stop()
				return nil, fmt.Errorf("%s: %w", name, err)
			}
		}
	}
	return stop, nil
}

// waitConnected 等第 i 个 demo-server 的 SDK 发现了 Worker 并全部连上；want 大于 0 时还要求 Worker 数等于 want。
// 返回前最多等 10 秒。
func (e *env) waitConnected(ctx context.Context, i, want int) error {
	deadline := time.Now().Add(10 * time.Second)
	var st demoStats
	for {
		err := e.getJSON(ctx, e.demoDebugURL(i)+"/debug/stats", &st)
		if err == nil && st.SDK != nil && st.SDK.Workers > 0 && st.SDK.ConnectedWorkers == st.SDK.Workers &&
			(want == 0 || st.SDK.Workers == want) {
			return nil
		}
		if time.Now().After(deadline) {
			if err != nil {
				return err
			}
			if st.SDK == nil {
				return errors.New("guanlan is off")
			}
			return fmt.Errorf("sdk sees %d workers, %d connected after 10s", st.SDK.Workers, st.SDK.ConnectedWorkers)
		}
		if err := sleepCtx(ctx, 50*time.Millisecond); err != nil {
			return err
		}
	}
}

// demoStats 是 demo-server /debug/stats 里压测用到的字段。
type demoStats struct {
	Requests struct {
		Get uint64 `json:"get"`
		Put uint64 `json:"put"`
	} `json:"requests"`
	Layers struct {
		Local uint64 `json:"local"`
		Redis uint64 `json:"redis"`
		DB    uint64 `json:"db"`
	} `json:"layers"`
	SDK *sdkStats `json:"sdk"`
}

// sdkStats 是 demo-server /debug/stats 里 SDK 部分压测用到的字段。
type sdkStats struct {
	HotKeys     int    `json:"hot_keys"`
	Entries     int    `json:"entries"`
	LocalHits   uint64 `json:"local_hits"`
	LocalMisses uint64 `json:"local_misses"`
	Evictions   uint64 `json:"evictions"`
	Rejections  uint64 `json:"rejections"`
	Expired     uint64 `json:"expired"`

	Workers          int    `json:"workers"`
	ConnectedWorkers int    `json:"connected_workers"`
	LongestDownMs    int64  `json:"longest_down_ms"`
	DroppedKeys      uint64 `json:"dropped_keys"`
	WorkerConns      []struct {
		Addr      string `json:"addr"`
		Connected bool   `json:"connected"`
	} `json:"worker_conns"`
}

// nodes 返回哈希环上的 Worker 地址（排好序），以及是否全部连上。
func (s *sdkStats) nodes() (addrs []string, connected bool) {
	connected = true
	for _, w := range s.WorkerConns {
		addrs = append(addrs, w.Addr)
		connected = connected && w.Connected
	}
	slices.Sort(addrs)
	return addrs, connected
}

// allDemoStats 读取所有 demo-server 的计数并加起来；热 key 数和最长不可达时长取最大值，Worker 数取最小值。
func (e *env) allDemoStats(ctx context.Context) (demoStats, error) {
	var sum demoStats
	for i := range e.cfg.instances {
		var st demoStats
		if err := e.getJSON(ctx, e.demoDebugURL(i)+"/debug/stats", &st); err != nil {
			return demoStats{}, err
		}
		sum.add(st)
	}
	return sum, nil
}

func (d *demoStats) add(o demoStats) {
	d.Requests.Get += o.Requests.Get
	d.Requests.Put += o.Requests.Put
	d.Layers.Local += o.Layers.Local
	d.Layers.Redis += o.Layers.Redis
	d.Layers.DB += o.Layers.DB
	if o.SDK == nil {
		return
	}
	if d.SDK == nil {
		c := *o.SDK
		d.SDK = &c
		return
	}
	s := d.SDK
	s.HotKeys = max(s.HotKeys, o.SDK.HotKeys)
	s.Entries += o.SDK.Entries
	s.LocalHits += o.SDK.LocalHits
	s.LocalMisses += o.SDK.LocalMisses
	s.Evictions += o.SDK.Evictions
	s.Rejections += o.SDK.Rejections
	s.Expired += o.SDK.Expired
	s.Workers = min(s.Workers, o.SDK.Workers)
	s.ConnectedWorkers = min(s.ConnectedWorkers, o.SDK.ConnectedWorkers)
	s.LongestDownMs = max(s.LongestDownMs, o.SDK.LongestDownMs)
	s.DroppedKeys += o.SDK.DroppedKeys
}

func (e *env) getJSON(ctx context.Context, url string, v any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	resp, err := e.debug.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("GET %s: %s", url, resp.Status)
	}
	return json.NewDecoder(resp.Body).Decode(v)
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

// groupResult 是对照实验里一组（开或关、第几轮）在统计窗口内的结果。
type groupResult struct {
	on      bool
	round   int
	window  time.Duration // 统计窗口的实际时长
	dropped int64         // 整组（含预热）因来不及发送而丢弃的请求，大于 0 时这组作废
	ok      int64
	failed  int64
	lat     []int64 // 成功请求的耗时，纳秒，已排序

	redisCmds int64  // Redis 自己统计的命令增量，已扣掉压测器的 INFO
	expected  int64  // 按 demo-server 计数推算的命令数：每次回源一个 GET，查了 DB 的再加一个 SET，每次修改一个 DEL
	gets      uint64 // demo-server 处理的 GET 数
	local     uint64 // 其中由观澜本地缓存承担的（等于 SDK 的本地命中数）
	misses    uint64 // 热 key 本地未命中的读取数，包括 singleflight 合并后等待结果的
	hotKeys   int    // 统计窗口结束时 SDK 的热 key 数（多个 demo-server 时取最大的）
	workers   int    // 统计窗口结束时 SDK 看到的 Worker 数（多个 demo-server 时取最小的）
}

// invalid 返回这组作废的原因，有效时返回空字符串。有失败或丢弃，说明这组实际收到的流量和设定的不同；
// 计数核对差值过大，说明可能有别的客户端在访问 Redis。
func (g groupResult) invalid() string {
	var why []string
	if g.failed > 0 {
		why = append(why, fmt.Sprintf("失败 %d 个请求", g.failed))
	}
	if g.dropped > 0 {
		why = append(why, fmt.Sprintf("丢弃 %d 个请求", g.dropped))
	}
	if suspicious(g.redisCmds-g.expected, g.redisCmds) {
		why = append(why, "计数核对差值过大")
	}
	return strings.Join(why, "，")
}

// hitRate 是热 key 的本地命中率：热 key 的读取里，直接由本地缓存返回的比例。
func (g groupResult) hitRate() float64 {
	if g.local+g.misses == 0 {
		return 0
	}
	return float64(g.local) / float64(g.local+g.misses)
}

// runCompareGroup 跑一组对照：清理 Redis，起新进程，确认没有别的客户端在用 Redis，
// 按固定速率施加 Zipf 流量，预热之后统计 duration 时长。
func (e *env) runCompareGroup(ctx context.Context, on bool, round int) (groupResult, error) {
	r := groupResult{on: on, round: round}
	if _, err := e.probe.cleanDemoKeys(ctx); err != nil {
		return r, fmt.Errorf("clean redis: %w", err)
	}
	stop, err := e.startServers(ctx, on, fmt.Sprintf("compare-%d-%s", round, modeName(on)))
	if err != nil {
		return r, err
	}
	defer stop()
	if n, err := e.probe.othersCommands(ctx, 2*time.Second); err != nil {
		return r, err
	} else if n > 5 {
		return r, fmt.Errorf("2 秒内有 %d 条命令来自其他客户端：请关掉 Redis 图形化工具等程序后重试", n)
	}

	rec := newRecorder(e.cfg.conc)
	client := newHTTPClient(e.cfg.conc)
	defer client.CloseIdleConnections() // 这组的进程马上要结束，连接不再复用
	gen := &loadGen{targets: e.demoURLs(), client: client, workers: e.cfg.conc, rec: rec}
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan int64, 1)
	go func() {
		_, dropped := gen.run(runCtx, e.cfg.rate, zipfIDs(e.cfg.seed, e.cfg.zipfS, e.cfg.ids))
		done <- dropped
	}()
	finish := func() { cancel(); r.dropped = <-done }

	snapshot := func() (int64, demoStats, error) {
		t, err := e.probe.totalCommands(ctx)
		if err != nil {
			return 0, demoStats{}, err
		}
		st, err := e.allDemoStats(ctx)
		return t, st, err
	}
	if err := sleepCtx(ctx, e.cfg.warmup); err != nil {
		finish()
		return r, err
	}
	t1, s1, err := snapshot()
	if err != nil {
		finish()
		return r, err
	}
	start := time.Now()
	rec.on.Store(true)
	err = sleepCtx(ctx, e.cfg.duration)
	rec.on.Store(false)
	r.window = time.Since(start)
	if err != nil {
		finish()
		return r, err
	}
	t2, s2, err := snapshot()
	finish()
	if err != nil {
		return r, err
	}

	r.ok, r.failed = rec.ok.Load(), rec.failed.Load()
	r.lat = rec.latencies()
	r.redisCmds = t2 - t1 - 1
	r.expected = int64(s2.Layers.Redis-s1.Layers.Redis) + 2*int64(s2.Layers.DB-s1.Layers.DB) + int64(s2.Requests.Put-s1.Requests.Put)
	r.gets = s2.Requests.Get - s1.Requests.Get
	r.local = s2.Layers.Local - s1.Layers.Local
	if s1.SDK != nil && s2.SDK != nil {
		r.misses = s2.SDK.LocalMisses - s1.SDK.LocalMisses
		r.hotKeys = s2.SDK.HotKeys
		r.workers = s2.SDK.Workers
	}
	return r, nil
}

// runCompare 跑 runs 轮对照，每轮开、关各一组，轮与轮之间交换先后顺序，抵消机器状态随时间的漂移。
func (e *env) runCompare(ctx context.Context, progress func(string)) ([]groupResult, error) {
	var out []groupResult
	for round := 1; round <= e.cfg.runs; round++ {
		order := []bool{false, true}
		if round%2 == 0 {
			order = []bool{true, false}
		}
		for _, on := range order {
			progress(fmt.Sprintf("compare round %d/%d, guanlan %s", round, e.cfg.runs, modeName(on)))
			r, err := e.runCompareGroup(ctx, on, round)
			if err != nil {
				return out, fmt.Errorf("compare round %d (guanlan %s): %w", round, modeName(on), err)
			}
			out = append(out, r)
		}
	}
	return out, nil
}

// detectResult 是判热延迟场景的结果。
type detectResult struct {
	lat       []time.Duration // 每个 key 从突发开始到 SDK 收到判热推送的时间
	timeouts  int
	bgDropped int64
}

// runDetect 测判热延迟：在后台 Zipf 流量之上，挑一个原本很冷的 id 突然以 burstRate 访问，
// 从第一个请求发出（T0）到 demo-server 的 SDK 收到这个 key 的判热推送（T1，取自 /debug/events）。
// 换 detectRuns 个不同的 id 重复。所有进程在同一台机器上，共用一个时钟，直接相减。
//
// 返回值用命名结果：后台流量的丢弃数在 defer 里停掉后台流量时才拿到，必须写进真正返回的那份结果。
func (e *env) runDetect(ctx context.Context, progress func(string)) (res detectResult, err error) {
	if _, err := e.probe.cleanDemoKeys(ctx); err != nil {
		return res, fmt.Errorf("clean redis: %w", err)
	}
	stop, err := e.startServers(ctx, true, "detect")
	if err != nil {
		return res, err
	}
	defer stop()

	bgCtx, bgCancel := context.WithCancel(ctx)
	bgDone := make(chan int64, 1)
	bgClient := newHTTPClient(e.cfg.conc)
	defer bgClient.CloseIdleConnections()
	if e.cfg.detectBgRate > 0 {
		bg := &loadGen{targets: []string{e.demoURL(0)}, client: bgClient, workers: e.cfg.conc}
		go func() {
			_, d := bg.run(bgCtx, e.cfg.detectBgRate, zipfIDs(e.cfg.seed, e.cfg.zipfS, e.cfg.ids))
			bgDone <- d
		}()
	} else {
		bgDone <- 0
	}
	defer func() {
		bgCancel()
		res.bgDropped = <-bgDone
	}()
	progress("detect: background traffic warming up for 10s")
	if err := sleepCtx(ctx, 10*time.Second); err != nil {
		return res, err
	}

	rnd := newRand(e.cfg.seed)
	burstClient := newHTTPClient(32)
	defer burstClient.CloseIdleConnections()
	for i, id := range coldIDs(rnd, e.cfg.ids, e.cfg.detectRuns) {
		progress(fmt.Sprintf("detect %d/%d: item:%d", i+1, e.cfg.detectRuns, id))
		burst := &loadGen{targets: []string{e.demoURL(0)}, client: burstClient, workers: 32}
		bctx, bcancel := context.WithTimeout(ctx, 3*time.Second)
		bdone := make(chan struct{})
		t0 := time.Now()
		go func() {
			burst.run(bctx, e.cfg.burstRate, func() int { return id })
			close(bdone)
		}()
		t1, found := e.waitHotEvent(bctx, id)
		bcancel()
		<-bdone
		if ctx.Err() != nil {
			return res, ctx.Err()
		}
		if found {
			res.lat = append(res.lat, t1.Sub(t0))
		} else {
			res.timeouts++
		}
		// 间隔里加随机抖动，让突发的起点随机落在上报周期的不同位置。
		if err := sleepCtx(ctx, time.Second+time.Duration(rnd.Int63n(int64(500*time.Millisecond)))); err != nil {
			return res, err
		}
	}
	return res, nil
}

// waitHotEvent 轮询 demo-server 的事件记录，直到出现 id 的判热事件，返回事件里记录的时刻。
func (e *env) waitHotEvent(ctx context.Context, id int) (time.Time, bool) {
	url := e.demoDebugURL(0) + "/debug/events?type=hot&key=item:" + strconv.Itoa(id)
	for {
		var ev struct {
			Events []struct {
				Time time.Time `json:"time"`
			} `json:"events"`
		}
		if err := e.getJSON(ctx, url, &ev); err == nil && len(ev.Events) > 0 {
			return ev.Events[0].Time, true
		}
		if sleepCtx(ctx, 10*time.Millisecond) != nil {
			return time.Time{}, false
		}
	}
}

func newRand(seed int64) *rand.Rand { return rand.New(rand.NewSource(seed)) }

// coldIDs 从最冷的 10% 的 id 里随机挑 n 个不重复的。
func coldIDs(rnd *rand.Rand, ids, n int) []int {
	lo := ids - max(ids/10, n)
	perm := rnd.Perm(ids - lo)
	out := make([]int, n)
	for i := range out {
		out[i] = lo + perm[i]
	}
	return out
}
