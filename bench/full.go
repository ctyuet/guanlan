package main

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// fullFillerBase 是填充 key 的起始 id：避开对照实验里最热的那些 id，也远离判热场景挑选的最冷的 10%。
const fullFillerBase = 100

// fullResult 是“缓存满时的新热点”场景里一轮的结果。
type fullResult struct {
	evict   bool // true：按热度采样淘汰（默认做法）；false：一律拒绝（WithoutEviction）
	round   int
	surgeID int
	entries int // 暴涨前本地缓存的条目数
	fillHot int // 暴涨前的热 key 数

	hot, stored     bool          // 暴涨期间是否被判热、是否进入了本地缓存
	toHot, toStored time.Duration // 从暴涨开始到判热、到进入本地缓存

	baseRedis  float64 // 暴涨前 5 秒的 Redis 命令/秒
	surgeRedis float64 // 暴涨期间的 Redis 命令/秒
	surgeLat   []int64 // 暴涨 key 的请求耗时，纳秒，已排序

	surgeFailed, surgeDropped int64
	fillFailed, fillDropped   int64
	evictions, rejections     uint64 // 暴涨期间
}

func (r fullResult) mode() string {
	if r.evict {
		return "按热度淘汰"
	}
	return "一律拒绝"
}

// admitDelay 是从判热到进入本地缓存的耗时。
func (r fullResult) admitDelay() time.Duration { return r.toStored - r.toHot }

// invalid 返回这一轮作废的原因，有效时返回空字符串。
func (r fullResult) invalid(capacity int) string {
	var why []string
	if r.entries < capacity {
		why = append(why, fmt.Sprintf("暴涨前缓存只有 %d 条，没占满", r.entries))
	}
	if n := r.surgeFailed + r.fillFailed; n > 0 {
		why = append(why, fmt.Sprintf("失败 %d 个请求", n))
	}
	if n := r.surgeDropped + r.fillDropped; n > 0 {
		why = append(why, fmt.Sprintf("丢弃 %d 个请求", n))
	}
	if !r.hot {
		why = append(why, "暴涨的 key 没有被判热")
	}
	return strings.Join(why, "，")
}

// runFull 跑“缓存满时的新热点”：两种做法交替先后，各 fullRuns 轮，每轮用新进程。
func (e *env) runFull(ctx context.Context, progress func(string)) ([]fullResult, error) {
	var out []fullResult
	rnd := newRand(e.cfg.seed)
	surgeID := e.cfg.ids - 1 // 从最冷的 id 往前取，每轮用一个没访问过的
	for round := 1; round <= e.cfg.fullRuns; round++ {
		order := []bool{true, false}
		if round%2 == 0 {
			order = []bool{false, true}
		}
		for _, evict := range order {
			// 填充时长加上 0～value_ttl 的随机抖动：一律拒绝时，新 key 要等已有条目的值过期，
			// 过期时刻相对暴涨起点的位置不同，等待时间就不同。
			jitter := time.Duration(rnd.Int63n(int64(e.rule.ValueTTLMs)+1)) * time.Millisecond
			r := fullResult{evict: evict, round: round, surgeID: surgeID}
			progress(fmt.Sprintf("full round %d/%d, %s, item:%d", round, e.cfg.fullRuns, r.mode(), surgeID))
			if err := e.runFullGroup(ctx, &r, jitter); err != nil {
				return out, fmt.Errorf("full round %d (%s): %w", round, r.mode(), err)
			}
			out = append(out, r)
			surgeID--
		}
	}
	return out, nil
}

func (e *env) runFullGroup(ctx context.Context, r *fullResult, jitter time.Duration) error {
	if _, err := e.probe.cleanDemoKeys(ctx); err != nil {
		return fmt.Errorf("clean redis: %w", err)
	}
	mode := "reject"
	if r.evict {
		mode = "heat"
	}
	stop, err := e.startServers(ctx, true, fmt.Sprintf("full-%d-%s", r.round, mode),
		"-capacity", strconv.Itoa(e.cfg.fullCapacity), "-eviction", mode)
	if err != nil {
		return err
	}
	defer stop()
	if n, err := e.probe.othersCommands(ctx, 2*time.Second); err != nil {
		return err
	} else if n > 5 {
		return fmt.Errorf("2 秒内有 %d 条命令来自其他客户端：请关掉 Redis 图形化工具等程序后重试", n)
	}
	statsURL := "http://" + e.demoDebugAddr() + "/debug/stats"

	// 填充：fullFillers 个 key 轮流访问，每个 fullFillerRate 次/秒，刚好超过判热阈值。
	fillRec := newRecorder(e.cfg.conc)
	fillRec.on.Store(true)
	fillClient := newHTTPClient(e.cfg.conc)
	defer fillClient.CloseIdleConnections()
	fill := &loadGen{baseURL: "http://" + e.demoAddr(), client: fillClient, workers: e.cfg.conc, rec: fillRec}
	fillCtx, fillCancel := context.WithCancel(ctx)
	fillDone := make(chan int64, 1)
	next := 0
	go func() {
		_, d := fill.run(fillCtx, float64(e.cfg.fullFillers)*e.cfg.fullFillerRate, func() int {
			id := fullFillerBase + next
			next = (next + 1) % e.cfg.fullFillers
			return id
		})
		fillDone <- d
	}()
	var stopFillOnce sync.Once
	stopFill := func() {
		stopFillOnce.Do(func() {
			fillCancel()
			r.fillDropped = <-fillDone
			r.fillFailed = fillRec.failed.Load()
		})
	}
	defer stopFill()

	if err := sleepCtx(ctx, e.cfg.fullFill+jitter); err != nil {
		return err
	}
	var st demoStats
	if err := e.getJSON(ctx, statsURL, &st); err != nil {
		return err
	}
	if st.SDK != nil {
		r.entries, r.fillHot = st.SDK.Entries, st.SDK.HotKeys
	}

	// 暴涨前 5 秒的 Redis 基线。
	tb, err := e.probe.totalCommands(ctx)
	if err != nil {
		return err
	}
	baseStart := time.Now()
	if err := sleepCtx(ctx, 5*time.Second); err != nil {
		return err
	}
	t1, err := e.probe.totalCommands(ctx)
	if err != nil {
		return err
	}
	r.baseRedis = float64(t1-tb-1) / time.Since(baseStart).Seconds()
	var s1 demoStats
	if err := e.getJSON(ctx, statsURL, &s1); err != nil {
		return err
	}

	// 暴涨：一个从没访问过的 key 突然以 burstRate 访问 fullSurge 时长。
	surgeRec := newRecorder(32)
	surgeRec.on.Store(true)
	surgeClient := newHTTPClient(32)
	defer surgeClient.CloseIdleConnections()
	surge := &loadGen{baseURL: "http://" + e.demoAddr(), client: surgeClient, workers: 32, rec: surgeRec}
	sctx, scancel := context.WithTimeout(ctx, e.cfg.fullSurge)
	defer scancel()
	surgeDone := make(chan int64, 1)
	id := r.surgeID
	t0 := time.Now()
	go func() {
		_, d := surge.run(sctx, e.cfg.burstRate, func() int { return id })
		surgeDone <- d
	}()
	hotAt, storedAt, hot, stored := e.watchAdmission(sctx, id)
	r.surgeDropped = <-surgeDone // 统计到暴涨结束，即使早就进入了本地缓存
	surgeSecs := time.Since(t0).Seconds()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	t2, err := e.probe.totalCommands(ctx)
	if err != nil {
		return err
	}
	var s2 demoStats
	if err := e.getJSON(ctx, statsURL, &s2); err != nil {
		return err
	}
	stopFill()

	r.hot, r.stored = hot, stored
	r.toHot, r.toStored = hotAt.Sub(t0), storedAt.Sub(t0)
	r.surgeRedis = float64(t2-t1-1) / surgeSecs
	r.surgeLat = surgeRec.latencies()
	r.surgeFailed = surgeRec.failed.Load()
	if s1.SDK != nil && s2.SDK != nil {
		r.evictions = s2.SDK.Evictions - s1.SDK.Evictions
		r.rejections = s2.SDK.Rejections - s1.SDK.Rejections
	}
	return nil
}

// watchAdmission 轮询 demo-server 的事件记录，等 id 先被判热、再写入本地缓存，返回两个事件的时刻。
// ctx 结束时返回已经看到的部分。
func (e *env) watchAdmission(ctx context.Context, id int) (hotAt, storedAt time.Time, hot, stored bool) {
	url := "http://" + e.demoDebugAddr() + "/debug/events?key=item:" + strconv.Itoa(id)
	for {
		var ev struct {
			Events []struct {
				Type string    `json:"type"`
				Time time.Time `json:"time"`
			} `json:"events"`
		}
		if err := e.getJSON(ctx, url, &ev); err == nil {
			for _, x := range ev.Events {
				switch {
				case x.Type == "hot" && !hot:
					hotAt, hot = x.Time, true
				case x.Type == "store" && hot && !stored && !x.Time.Before(hotAt):
					storedAt, stored = x.Time, true
				}
			}
			if hot && stored {
				return
			}
		}
		if sleepCtx(ctx, 10*time.Millisecond) != nil {
			return
		}
	}
}

// writeFull 输出“缓存满时的新热点”的每轮明细和两种做法的对比。
func writeFull(b *strings.Builder, results []fullResult, cfg config, r rule) {
	b.WriteString("### 缓存满时的新热点\n\n")
	fmt.Fprintf(b, "先用 %d 个 key、每个 %.0f 次/秒（判热阈值是每 %d ms %d 次）占满容量为 %d 的本地缓存，再让一个从没访问过的 key 以 %.0f 次/秒暴涨 %s。"+
		"每轮用新进程，填充时长 %s 再加 0～%d ms 的随机抖动；两种做法交替先后，各 %d 轮。\n\n",
		cfg.fullFillers, cfg.fullFillerRate, r.WindowMs, r.Threshold, cfg.fullCapacity, cfg.burstRate, cfg.fullSurge,
		cfg.fullFill, r.ValueTTLMs, cfg.fullRuns)
	b.WriteString("| 做法 | 轮次 | 暴涨前缓存 | 判热 (ms) | 判热 → 进入本地 (ms) | 暴涨前 Redis 命令/秒 | 暴涨期间 Redis 命令/秒 | 暴涨 key P50 (ms) | 暴涨 key P99 (ms) | 淘汰 | 拒绝 | 失败 / 丢弃 | 结论 |\n")
	b.WriteString("|---|---|---|---|---|---|---|---|---|---|---|---|---|\n")
	for _, x := range results {
		toHot, admit := "–", "–"
		if x.hot {
			toHot = fmt.Sprintf("%.0f", float64(x.toHot)/float64(time.Millisecond))
			admit = fmt.Sprintf("未进入（暴涨 %s 内）", cfg.fullSurge)
			if x.stored {
				admit = fmt.Sprintf("%.1f", float64(x.admitDelay())/float64(time.Millisecond))
			}
		}
		verdict := "有效"
		if why := x.invalid(cfg.fullCapacity); why != "" {
			verdict = "作废：" + why
		}
		fmt.Fprintf(b, "| %s | %d | %d/%d | %s | %s | %.0f | %.0f | %s | %s | %d | %d | %d / %d | %s |\n",
			x.mode(), x.round, x.entries, cfg.fullCapacity, toHot, admit, x.baseRedis, x.surgeRedis,
			ms(percentile(x.surgeLat, 0.5)), ms(percentile(x.surgeLat, 0.99)), x.evictions, x.rejections,
			x.surgeFailed+x.fillFailed, x.surgeDropped+x.fillDropped, verdict)
	}
	b.WriteString("\n判热 → 进入本地：从 SDK 收到判热推送，到暴涨的 key 的值第一次写入本地缓存（SDK 的 EventStore 事件）。" +
		"一律拒绝时，新 key 要等已有条目的值过期、腾出位置才能进来。\n\n")

	var heat, reject []fullResult
	for _, x := range results {
		switch {
		case x.invalid(cfg.fullCapacity) != "":
		case x.evict:
			heat = append(heat, x)
		default:
			reject = append(reject, x)
		}
	}
	if len(heat) == 0 || len(reject) == 0 {
		b.WriteString("**没有汇总：** 有一种做法没有有效的轮次，请重测。\n\n")
		return
	}
	type metric struct {
		name   string
		f      func(fullResult) float64
		format string
	}
	admitMs := func(x fullResult) float64 {
		if !x.stored { // 暴涨期间一直没进来：按暴涨结束算，是下限
			return float64(cfg.fullSurge-x.toHot) / float64(time.Millisecond)
		}
		return float64(x.admitDelay()) / float64(time.Millisecond)
	}
	metrics := []metric{
		{"判热 → 进入本地（中位数，ms）", admitMs, "%.1f"},
		{"暴涨期间 Redis 命令/秒的增量", func(x fullResult) float64 { return x.surgeRedis - x.baseRedis }, "%.0f"},
		{"暴涨 key 的 P50 (ms)", func(x fullResult) float64 { return float64(percentile(x.surgeLat, 0.5)) / 1e6 }, "%.3f"},
		{"暴涨 key 的 P99 (ms)", func(x fullResult) float64 { return float64(percentile(x.surgeLat, 0.99)) / 1e6 }, "%.3f"},
	}
	fmt.Fprintf(b, "**汇总（有效轮的中位数：按热度淘汰 %d 轮，一律拒绝 %d 轮）**\n\n| 指标 | 按热度淘汰 | 一律拒绝 |\n|---|---|---|\n", len(heat), len(reject))
	med := func(xs []fullResult, f func(fullResult) float64) float64 {
		var v []float64
		for _, x := range xs {
			v = append(v, f(x))
		}
		return median(v)
	}
	for _, m := range metrics {
		fmt.Fprintf(b, "| %s | "+m.format+" | "+m.format+" |\n", m.name, med(heat, m.f), med(reject, m.f))
	}
	longest := func(xs []fullResult) float64 {
		var v []float64
		for _, x := range xs {
			v = append(v, admitMs(x))
		}
		return slices.Max(v)
	}
	fmt.Fprintf(b, "| 判热 → 进入本地（最长，ms） | %.1f | %.1f |\n", longest(heat), longest(reject))
	notIn := func(xs []fullResult) int {
		n := 0
		for _, x := range xs {
			if !x.stored {
				n++
			}
		}
		return n
	}
	if a, c := notIn(heat), notIn(reject); a+c > 0 {
		fmt.Fprintf(b, "\n暴涨期间一直没进入本地的轮次（按热度淘汰 %d 轮，一律拒绝 %d 轮）按暴涨结束计时，是下限。\n", a, c)
	}
	b.WriteString("\n")
}
