package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// memBase 是内存稳定性场景里轮换热点的起始 id：避开对照实验最热的 id，也远离判热场景挑选的最冷的 10%。
const memBase = 1000

// memSample 是内存稳定性场景的一次采样。
type memSample struct {
	at    time.Duration // 从开始施压算起
	batch int           // 当前是第几批热点

	hotKeys, entries               int    // demo-server 的 SDK：热 key 数、本地条目数
	evictions, rejections, expired uint64 // 累计值
	heap                           uint64 // demo-server 强制 GC 之后的堆（HeapAlloc）
	goroutines                     int

	workerWindows, workerHotKeys int
	workerHeap                   uint64 // Worker 强制 GC 之后的堆
}

type memResult struct {
	samples         []memSample
	failed, dropped int64
	profiles        []string // 保存下来的堆 profile 文件名（在日志目录里）
	pprofDiff       string   // 结束减开始的 pprof 对比（go tool pprof -top -base），说明堆的变化来自哪里
}

// pprofDiff 用 go tool pprof 对比两份堆 profile，返回按 inuse_space 排序的前几行。
// 输出开头的 File、Build ID 等行带有本机的临时路径，去掉，从“Showing nodes”开始保留。
func pprofDiff(ctx context.Context, base, target string) (string, error) {
	out, err := exec.CommandContext(ctx, "go", "tool", "pprof", "-top", "-nodecount=12",
		"-sample_index=inuse_space", "-base", base, target).Output()
	if err != nil {
		return "", err
	}
	return trimPprofHeader(string(out)), nil
}

// trimPprofHeader 去掉 pprof 输出开头带本机路径的 File、Build ID 等行，从“Showing nodes”开始保留。
func trimPprofHeader(text string) string {
	if i := strings.Index(text, "Showing nodes"); i >= 0 {
		text = text[i:]
	}
	return strings.TrimRight(text, "\n")
}

// runMemory 测长时间运行的内存稳定性：每 memRotate 换一批 memBatch 个新的热点 key，每个 memKeyRate 次/秒，
// 另有 memBgRate 次/秒的 Zipf 背景流量，持续 memDuration。每 memSample 采样一次本地条目数、热 key 数、
// 强制 GC 之后的堆和协程数；开始和结束时各保存一份堆 profile，可以用 go tool pprof -base 对比。
func (e *env) runMemory(ctx context.Context, progress func(string)) (res memResult, err error) {
	if _, err := e.probe.cleanDemoKeys(ctx); err != nil {
		return res, fmt.Errorf("clean redis: %w", err)
	}
	stop, err := e.startServers(ctx, true, "memory", "-capacity", strconv.Itoa(e.cfg.memCapacity))
	if err != nil {
		return res, err
	}
	defer stop()

	start := time.Now()
	batchOf := func(d time.Duration) int { return int(d / e.cfg.memRotate) }
	loadCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	type gen struct {
		g    *loadGen
		rec  *recorder
		done chan int64
	}
	launch := func(workers int, rate float64, next func() int) gen {
		rec := newRecorder(workers)
		rec.on.Store(true)
		g := gen{g: &loadGen{baseURL: "http://" + e.demoAddr(), client: newHTTPClient(workers), workers: workers, rec: rec}, rec: rec, done: make(chan int64, 1)}
		go func() {
			_, d := g.g.run(loadCtx, rate, next)
			g.done <- d
		}()
		return g
	}
	i := 0
	hot := launch(e.cfg.conc, float64(e.cfg.memBatch)*e.cfg.memKeyRate, func() int {
		id := memBase + batchOf(time.Since(start))*e.cfg.memBatch + i%e.cfg.memBatch
		i++
		return id
	})
	gens := []gen{hot}
	if e.cfg.memBgRate > 0 {
		gens = append(gens, launch(e.cfg.conc, e.cfg.memBgRate, zipfIDs(e.cfg.seed, e.cfg.zipfS, e.cfg.ids)))
	}
	defer func() {
		cancel()
		for _, g := range gens {
			res.dropped += <-g.done
			res.failed += g.rec.failed.Load()
			g.g.client.CloseIdleConnections()
		}
	}()

	demo, worker := "http://"+e.demoDebugAddr(), "http://"+e.workerDebugAddr()
	saveProfile := func(name string) {
		path := filepath.Join(e.logDir, name)
		if err := e.download(ctx, demo+"/debug/pprof/heap?gc=1", path); err == nil {
			res.profiles = append(res.profiles, name)
		}
	}
	tick := time.NewTicker(e.cfg.memSample)
	defer tick.Stop()
	savedStart := false
	for {
		select {
		case <-ctx.Done():
			return res, ctx.Err()
		case <-tick.C:
		}
		at := time.Since(start)
		s, err := e.memSnapshot(ctx, demo, worker)
		if err != nil {
			return res, err
		}
		s.at, s.batch = at, batchOf(at)
		res.samples = append(res.samples, s)
		if !savedStart && at >= 2*e.cfg.memRotate { // 前两批之后，各种池和缓存都已经建起来
			saveProfile("memory-heap-start.pb.gz")
			savedStart = true
		}
		if at >= e.cfg.memDuration {
			saveProfile("memory-heap-end.pb.gz")
			if len(res.profiles) == 2 {
				diff, err := pprofDiff(ctx, filepath.Join(e.logDir, res.profiles[0]), filepath.Join(e.logDir, res.profiles[1]))
				if err != nil {
					diff = "pprof 对比失败：" + err.Error()
				}
				res.pprofDiff = diff
			}
			return res, nil
		}
		if len(res.samples)%6 == 0 {
			progress(fmt.Sprintf("memory: %s / %s, entries %d, heap %.1f MB", at.Round(time.Second), e.cfg.memDuration, s.entries, mb(s.heap)))
		}
	}
}

// memSnapshot 读一次 demo-server 和 Worker 的计数、强制 GC 之后的堆和协程数。
func (e *env) memSnapshot(ctx context.Context, demo, worker string) (memSample, error) {
	var s memSample
	var st demoStats
	if err := e.getJSON(ctx, demo+"/debug/stats", &st); err != nil {
		return s, err
	}
	if st.SDK != nil {
		s.hotKeys, s.entries = st.SDK.HotKeys, st.SDK.Entries
		s.evictions, s.rejections, s.expired = st.SDK.Evictions, st.SDK.Rejections, st.SDK.Expired
	}
	var ws struct {
		Detector struct {
			Windows int `json:"windows"`
			HotKeys int `json:"hot_keys"`
		} `json:"detector"`
	}
	if err := e.getJSON(ctx, worker+"/debug/stats", &ws); err != nil {
		return s, err
	}
	s.workerWindows, s.workerHotKeys = ws.Detector.Windows, ws.Detector.HotKeys
	var err error
	if s.heap, err = e.heapAfterGC(ctx, demo); err != nil {
		return s, err
	}
	if s.workerHeap, err = e.heapAfterGC(ctx, worker); err != nil {
		return s, err
	}
	s.goroutines, err = e.goroutines(ctx, demo)
	return s, err
}

func (e *env) getText(ctx context.Context, url string) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return "", err
	}
	resp, err := e.debug.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	return string(b), err
}

// heapAfterGC 让进程先做一次 GC，再读它的 HeapAlloc（pprof 堆 profile 文本格式的末尾带有 runtime.MemStats）。
// GC 之后的堆就是存活对象的大小，内存泄漏会体现为它持续上涨。
func (e *env) heapAfterGC(ctx context.Context, base string) (uint64, error) {
	text, err := e.getText(ctx, base+"/debug/pprof/heap?gc=1&debug=1")
	if err != nil {
		return 0, err
	}
	return parseHeapAlloc(text)
}

func parseHeapAlloc(text string) (uint64, error) {
	sc := bufio.NewScanner(strings.NewReader(text))
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for sc.Scan() {
		if v, ok := strings.CutPrefix(sc.Text(), "# HeapAlloc = "); ok {
			return strconv.ParseUint(strings.TrimSpace(v), 10, 64)
		}
	}
	return 0, fmt.Errorf("no HeapAlloc in heap profile")
}

func (e *env) goroutines(ctx context.Context, base string) (int, error) {
	text, err := e.getText(ctx, base+"/debug/pprof/goroutine?debug=1")
	if err != nil {
		return 0, err
	}
	return parseGoroutines(text)
}

// parseGoroutines 读 goroutine profile 文本格式的第一行“goroutine profile: total N”。
func parseGoroutines(text string) (int, error) {
	first, _, _ := strings.Cut(text, "\n")
	v, ok := strings.CutPrefix(first, "goroutine profile: total ")
	if !ok {
		return 0, fmt.Errorf("unexpected goroutine profile header %q", first)
	}
	return strconv.Atoi(strings.TrimSpace(v))
}

func (e *env) download(ctx context.Context, url, path string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	resp, err := e.debug.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	_, err = io.Copy(f, resp.Body)
	return err
}

func mb(b uint64) float64 { return float64(b) / (1 << 20) }

// memWindow 返回 [from, to) 时间段内采样的堆的平均值（字节）和采样数。
func memWindow(samples []memSample, from, to time.Duration, f func(memSample) uint64) (avg float64, n int) {
	var sum float64
	for _, s := range samples {
		if s.at >= from && s.at < to {
			sum += float64(f(s))
			n++
		}
	}
	if n == 0 {
		return 0, 0
	}
	return sum / float64(n), n
}

// writeMemory 输出内存稳定性的逐分钟数据和结论。
func writeMemory(b *strings.Builder, res memResult, cfg config, r rule) {
	b.WriteString("### 内存稳定性\n\n")
	fmt.Fprintf(b, "本地缓存容量 %d。每 %s 换一批 %d 个从没访问过的热点 key，每个 %.0f 次/秒（判热阈值是每 %d ms %d 次）；另有 %.0f 次/秒的 Zipf 背景流量。"+
		"持续 %s，每 %s 采样一次；堆是让进程先做一次 GC 之后的 HeapAlloc，也就是存活对象的大小。\n\n",
		cfg.memCapacity, cfg.memRotate, cfg.memBatch, cfg.memKeyRate, r.WindowMs, r.Threshold, cfg.memBgRate, cfg.memDuration, cfg.memSample)

	b.WriteString("| 时间 | 热点批次 | SDK 热 key 数 | 本地条目数（区间最大） | 淘汰（累计） | 拒绝（累计） | 过期删除（累计） | demo-server 堆 (MB) | 协程数 | Worker 窗口数 | Worker 堆 (MB) |\n")
	b.WriteString("|---|---|---|---|---|---|---|---|---|---|---|\n")
	maxEntries := 0
	var rows []memSample
	rowMax := 0
	for i, s := range res.samples {
		maxEntries = max(maxEntries, s.entries)
		rowMax = max(rowMax, s.entries)
		// 每满一个轮换周期输出一行，取这一段里最后一次采样，条目数取这一段里的最大值。
		last := i == len(res.samples)-1
		if last || res.samples[i+1].at/cfg.memRotate != s.at/cfg.memRotate {
			s.entries = rowMax
			rows = append(rows, s)
			rowMax = 0
		}
	}
	for _, s := range rows {
		fmt.Fprintf(b, "| %s | %d | %d | %d | %d | %d | %d | %.2f | %d | %d | %.2f |\n",
			s.at.Round(time.Second), s.batch+1, s.hotKeys, s.entries, s.evictions, s.rejections, s.expired, mb(s.heap), s.goroutines, s.workerWindows, mb(s.workerHeap))
	}
	b.WriteString("\n")

	if len(res.samples) == 0 {
		b.WriteString("**没有采样数据。**\n\n")
		return
	}
	// 前段（跳过最初两批，等池和缓存建起来）、中段、后段三段的平均堆。只比较前段和后段分不清
	// “某一时刻多分配了一块、之后平稳”和“一直在涨”：后者在中段到后段之间仍然会涨。
	span := max(cfg.memDuration/6, cfg.memRotate)
	mid := (2*cfg.memRotate + span + cfg.memDuration - span) / 2
	heapOf := func(s memSample) uint64 { return s.heap }
	early, n1 := memWindow(res.samples, 2*cfg.memRotate, 2*cfg.memRotate+span, heapOf)
	middle, nm := memWindow(res.samples, mid-span/2, mid+span/2, heapOf)
	late, n2 := memWindow(res.samples, cfg.memDuration-span, cfg.memDuration+cfg.memSample, heapOf)
	wEarly, _ := memWindow(res.samples, 2*cfg.memRotate, 2*cfg.memRotate+span, func(s memSample) uint64 { return s.workerHeap })
	wLate, _ := memWindow(res.samples, cfg.memDuration-span, cfg.memDuration+cfg.memSample, func(s memSample) uint64 { return s.workerHeap })
	first, lastS := res.samples[0], res.samples[len(res.samples)-1]
	maxHot := 0
	for _, s := range res.samples {
		maxHot = max(maxHot, s.hotKeys)
	}

	b.WriteString("**结论**\n\n")
	verdict := func(ok bool) string {
		if ok {
			return "通过"
		}
		return "**不通过**"
	}
	fmt.Fprintf(b, "- 本地条目数始终不超过上限：%s。采样到的最大值 %d，上限 %d。\n", verdict(maxEntries <= cfg.memCapacity), maxEntries, cfg.memCapacity)
	if n1 > 0 && n2 > 0 && nm > 0 {
		total, tail := (late-early)/early*100, (late-middle)/middle*100
		fmt.Fprintf(b, "- demo-server 的堆（GC 后）：前段（%s～%s）平均 %.2f MB，中段（%s 前后）%.2f MB，后段（最后 %s）%.2f MB；前段到后段 %+.1f%%，中段到后段 %+.1f%%。",
			(2 * cfg.memRotate).Round(time.Second), (2*cfg.memRotate + span).Round(time.Second), mb(uint64(early)),
			mid.Round(time.Second), mb(uint64(middle)), span.Round(time.Second), mb(uint64(late)), total, tail)
		switch {
		case total <= 10 && total >= -10:
			b.WriteString("变化在 ±10% 以内，平稳。\n")
		case tail <= 5 && tail >= -5:
			b.WriteString("增长集中在前半段，后半段没有继续上涨，不像持续泄漏；增长来源看下面的 pprof 对比。\n")
		default:
			b.WriteString("**后半段仍在上涨，疑似持续增长**，看下面的 pprof 对比。\n")
		}
		fmt.Fprintf(b, "- Worker 的堆（GC 后）：同样两段平均 %.2f MB → %.2f MB，窗口数 %d → %d。Worker 还不回收空闲的窗口（v0.4），每个出现过的 key 都留着一个窗口，所以它会随出现过的 key 数增长。\n",
			mb(uint64(wEarly)), mb(uint64(wLate)), first.workerWindows, lastS.workerWindows)
	}
	fmt.Fprintf(b, "- SDK 热 key 数最多 %d：每批 %d 个，上一批的热 key 状态要到最后一次续期之后 hot_ttl（%d s）才到期，所以换批之后的一段时间里同时有两批，另外还有背景流量里少数够热的 key。\n",
		maxHot, cfg.memBatch, r.HotTTLMs/1000)
	fmt.Fprintf(b, "- 协程数：开始 %d，结束 %d。\n", first.goroutines, lastS.goroutines)
	if res.failed > 0 || res.dropped > 0 {
		fmt.Fprintf(b, "- **注意：** 失败 %d 个请求，丢弃 %d 个请求，压测器没有完全跟上设定速率。\n", res.failed, res.dropped)
	} else {
		b.WriteString("- 没有失败或丢弃的请求。\n")
	}
	if len(res.profiles) > 0 {
		fmt.Fprintf(b, "- 堆 profile：%s（在压测日志目录里，可以用 `go tool pprof -base` 对比）。\n", strings.Join(res.profiles, "、"))
	}
	b.WriteString("\n")
	if res.pprofDiff != "" {
		b.WriteString("**pprof 对比**（demo-server 结束时的堆减去开始时的堆，inuse_space；堆 profile 是抽样统计，数字是估计值）\n\n```text\n" +
			res.pprofDiff + "\n```\n\n")
	}
}
