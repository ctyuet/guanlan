package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// debounceBase 是防抖动场景里波动 key 的起始 id，避开对照实验里最热的那些 id，也远离判热场景挑选的最冷的 10%。
const debounceBase = 200

// debounceResult 是防抖动场景里一组的结果，计数都是统计窗口内的增量。
type debounceResult struct {
	debounce bool // true：用规则文件里的续期阈值（没写时是判热阈值的一半）；false：续期阈值等于判热阈值
	round    int
	renewAt  uint32 // 这一组生效的续期阈值
	window   time.Duration

	detected, renewed, renewedBelow uint64 // Worker 的判热、续期、靠续期阈值续上的次数

	gets, local, redisLayer uint64 // demo-server 处理的读取，其中本地缓存承担的、读 Redis 的
	redisCmds               int64  // Redis 自己统计的命令增量，已扣掉压测器的 INFO
	lat                     []int64
	failed, dropped         int64
}

func (r debounceResult) mode() string {
	if r.debounce {
		return "防抖动"
	}
	return "不防抖动"
}

// invalid 返回这组作废的原因，有效时返回空字符串。
func (r debounceResult) invalid() string {
	var why []string
	if r.failed > 0 {
		why = append(why, fmt.Sprintf("失败 %d 个请求", r.failed))
	}
	if r.dropped > 0 {
		why = append(why, fmt.Sprintf("丢弃 %d 个请求", r.dropped))
	}
	return strings.Join(why, "，")
}

// localShare 是本地缓存承担的读取比例。
func (r debounceResult) localShare() float64 {
	if r.gets == 0 {
		return 0
	}
	return float64(r.local) / float64(r.gets)
}

func (r debounceResult) redisRate() float64 { return float64(r.redisCmds) / r.window.Seconds() }

// wave 描述一个 key 的方波流量：高 highFor、低 lowFor 交替，offset 是它在周期里的起点，让各个 key 错开。
type wave struct {
	highFor, lowFor time.Duration
	offset          time.Duration
}

func (w wave) cycle() time.Duration { return w.highFor + w.lowFor }

// at 返回开始后 t 时刻是不是高的那段，以及这一段还剩多久。
func (w wave) at(t time.Duration) (high bool, left time.Duration) {
	p := (t + w.offset) % w.cycle()
	if p < w.highFor {
		return true, w.highFor - p
	}
	return false, w.cycle() - p
}

// runDebounce 跑防抖动场景：两种续期阈值交替先后，各 debounceRuns 组，每组用新进程。
func (e *env) runDebounce(ctx context.Context, progress func(string)) ([]debounceResult, error) {
	var out []debounceResult
	for round := 1; round <= e.cfg.debounceRuns; round++ {
		order := []bool{false, true}
		if round%2 == 0 {
			order = []bool{true, false}
		}
		for _, debounce := range order {
			r := debounceResult{debounce: debounce, round: round}
			progress(fmt.Sprintf("debounce round %d/%d, %s", round, e.cfg.debounceRuns, r.mode()))
			if err := e.runDebounceGroup(ctx, &r, progress); err != nil {
				return out, fmt.Errorf("debounce round %d (%s): %w", round, r.mode(), err)
			}
			out = append(out, r)
		}
	}
	return out, nil
}

// writeRulesVariant 把规则文件复制到 dir，debounce 为 false 时把 demo 的 item: 规则的续期阈值设成等于判热阈值。
// 其他规则和字段原样保留。返回新文件的路径。
func writeRulesVariant(src, dir string, r rule, debounce bool) (string, error) {
	b, err := os.ReadFile(src)
	if err != nil {
		return "", err
	}
	var rules []map[string]json.RawMessage
	if err := json.Unmarshal(b, &rules); err != nil {
		return "", fmt.Errorf("%s: %w", src, err)
	}
	if !debounce {
		for _, m := range rules {
			var app, prefix string
			_ = json.Unmarshal(m["app"], &app)
			_ = json.Unmarshal(m["prefix"], &prefix)
			if app == "demo" && prefix == "item:" {
				m["renew_threshold"] = json.RawMessage(strconv.FormatUint(uint64(r.Threshold), 10))
			}
		}
	}
	out, err := json.MarshalIndent(rules, "", "  ")
	if err != nil {
		return "", err
	}
	path := filepath.Join(dir, "rules-"+modeTag(debounce)+".json")
	return path, os.WriteFile(path, out, 0o644)
}

func modeTag(debounce bool) string {
	if debounce {
		return "debounce"
	}
	return "nodebounce"
}

func (e *env) runDebounceGroup(ctx context.Context, r *debounceResult, progress func(string)) error {
	if _, err := e.probe.cleanDemoKeys(ctx); err != nil {
		return fmt.Errorf("clean redis: %w", err)
	}
	rulesPath, err := writeRulesVariant(e.cfg.rulesPath, e.logDir, e.rule, r.debounce)
	if err != nil {
		return err
	}
	r.renewAt = e.rule.renewAt()
	if !r.debounce {
		r.renewAt = e.rule.Threshold
	}
	ev := *e
	ev.cfg.rulesPath = rulesPath
	stop, err := ev.startServers(ctx, true, fmt.Sprintf("debounce-%d-%s", r.round, modeTag(r.debounce)))
	if err != nil {
		return err
	}
	defer stop()
	if n, err := e.probe.othersCommands(ctx, 2*time.Second); err != nil {
		return err
	} else if n > 5 {
		return fmt.Errorf("2 秒内有 %d 条命令来自其他客户端：请关掉 Redis 图形化工具等程序后重试", n)
	}

	// 每个 key 一个协程，按自己的方波一段一段地发；各 key 的起点在周期里均匀错开，总速率大致不变。
	keys := e.cfg.debounceKeys
	perSec := 1000 / float64(e.rule.WindowMs)
	highRate := e.cfg.debounceHigh * float64(e.rule.Threshold) * perSec
	lowRate := e.cfg.debounceLow * float64(e.rule.Threshold) * perSec
	cycle := e.cfg.debounceHighFor + e.cfg.debounceLowFor
	const perKey = 4 // 每个 key 的并发请求数
	client := newHTTPClient(keys * perKey)
	defer client.CloseIdleConnections()
	recs := make([]*recorder, keys)
	var dropped atomic.Int64
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	var wg sync.WaitGroup
	start := time.Now()
	for i := range keys {
		recs[i] = newRecorder(perKey)
		w := wave{highFor: e.cfg.debounceHighFor, lowFor: e.cfg.debounceLowFor, offset: cycle * time.Duration(i) / time.Duration(keys)}
		gen := &loadGen{targets: []string{e.demoURL(0)}, client: client, workers: perKey, rec: recs[i]}
		id := debounceBase + i
		wg.Go(func() {
			for runCtx.Err() == nil {
				high, left := w.at(time.Since(start))
				rate := lowRate
				if high {
					rate = highRate
				}
				pctx, pcancel := context.WithDeadline(runCtx, time.Now().Add(left))
				_, d := gen.run(pctx, rate, func() int { return id })
				pcancel()
				dropped.Add(d)
			}
		})
	}
	var finishOnce sync.Once
	finish := func() { finishOnce.Do(func() { cancel(); wg.Wait(); r.dropped = dropped.Load() }) }
	defer finish()

	type snap struct {
		redis  int64
		demo   demoStats
		worker workerDetectorStats
	}
	snapshot := func() (s snap, err error) {
		if s.redis, err = e.probe.totalCommands(ctx); err != nil {
			return s, err
		}
		if err = e.getJSON(ctx, e.demoDebugURL(0)+"/debug/stats", &s.demo); err != nil {
			return s, err
		}
		var ws struct {
			Detector workerDetectorStats `json:"detector"`
		}
		err = e.getJSON(ctx, "http://"+e.workerDebugAddr()+"/debug/stats", &ws)
		s.worker = ws.Detector
		return s, err
	}

	// 预热一个周期：每个 key 都经过了一段高流量、被判热过一次，之后才是要比较的部分。
	progress(fmt.Sprintf("debounce: warming up for one cycle (%s)", cycle))
	if err := sleepCtx(ctx, cycle); err != nil {
		return err
	}
	s1, err := snapshot()
	if err != nil {
		return err
	}
	t1 := time.Now()
	for _, rec := range recs {
		rec.on.Store(true)
	}
	measure := cycle * time.Duration(e.cfg.debounceCycles)
	progress(fmt.Sprintf("debounce: measuring %d cycles (%s)", e.cfg.debounceCycles, measure))
	err = sleepCtx(ctx, measure)
	for _, rec := range recs {
		rec.on.Store(false)
	}
	r.window = time.Since(t1)
	if err != nil {
		return err
	}
	s2, err := snapshot()
	if err != nil {
		return err
	}
	finish()

	r.detected = s2.worker.Detected - s1.worker.Detected
	r.renewed = s2.worker.Renewed - s1.worker.Renewed
	r.renewedBelow = s2.worker.RenewedBelowThreshold - s1.worker.RenewedBelowThreshold
	r.gets = s2.demo.Requests.Get - s1.demo.Requests.Get
	r.local = s2.demo.Layers.Local - s1.demo.Layers.Local
	r.redisLayer = s2.demo.Layers.Redis - s1.demo.Layers.Redis
	r.redisCmds = s2.redis - s1.redis - 1
	for _, rec := range recs {
		r.failed += rec.failed.Load()
		r.lat = append(r.lat, rec.latencies()...)
	}
	slices.Sort(r.lat)
	return nil
}

// workerDetectorStats 是 Worker /debug/stats 里判热部分压测用到的字段。
type workerDetectorStats struct {
	Detected              uint64 `json:"detected"`
	Renewed               uint64 `json:"renewed"`
	RenewedBelowThreshold uint64 `json:"renewed_below_threshold"`
}

// writeDebounce 输出防抖动场景的每组明细和两种续期阈值的对比。
func writeDebounce(b *strings.Builder, results []debounceResult, cfg config, r rule) {
	b.WriteString("### 判热防抖动\n\n")
	cycle := cfg.debounceHighFor + cfg.debounceLowFor
	fmt.Fprintf(b, "%d 个 key，每个的访问速率在判热阈值（每 %d ms %d 次）的 %.0f%% 和 %.0f%% 之间交替：高 %s、低 %s，"+
		"各 key 的起点在周期里均匀错开。hot_ttl %d s。对比两种续期阈值：不防抖动时等于判热阈值（%d），防抖动时是 %d。"+
		"每组用新进程，预热一个周期（%s）再统计 %d 个周期；两种做法交替先后，各 %d 组。\n\n",
		cfg.debounceKeys, r.WindowMs, r.Threshold, cfg.debounceHigh*100, cfg.debounceLow*100, cfg.debounceHighFor, cfg.debounceLowFor,
		r.HotTTLMs/1000, r.Threshold, r.renewAt(), cycle, cfg.debounceCycles, cfg.debounceRuns)
	b.WriteString("| 做法 | 轮次 | 续期阈值 | 判热 | 每个 key 每周期判热 | 续期 | 其中低于判热阈值 | 读取 | 本地承担 | 读 Redis | Redis 命令/秒 | P50 (ms) | P99 (ms) | 失败 / 丢弃 | 结论 |\n")
	b.WriteString("|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|\n")
	perKeyCycle := func(x debounceResult) float64 {
		return float64(x.detected) / float64(cfg.debounceKeys*cfg.debounceCycles)
	}
	for _, x := range results {
		verdict := "有效"
		if why := x.invalid(); why != "" {
			verdict = "作废：" + why
		}
		fmt.Fprintf(b, "| %s | %d | %d | %d | %.2f | %d | %d | %d | %.1f%% | %d | %.0f | %s | %s | %d / %d | %s |\n",
			x.mode(), x.round, x.renewAt, x.detected, perKeyCycle(x), x.renewed, x.renewedBelow, x.gets, x.localShare()*100,
			x.redisLayer, x.redisRate(), ms(percentile(x.lat, 0.5)), ms(percentile(x.lat, 0.99)), x.failed, x.dropped, verdict)
	}
	b.WriteString("\n判热、续期取自 Worker 的 `/debug/stats`；“其中低于判热阈值”是续期时窗口内的次数没有达到判热阈值、靠续期阈值续上的次数。" +
		"读 Redis 是 demo-server 回源读 Redis 的次数，Redis 命令/秒还包括没命中 Redis 时查完 DB 写回的 SET。\n\n")

	var on, off []debounceResult
	for _, x := range results {
		switch {
		case x.invalid() != "":
		case x.debounce:
			on = append(on, x)
		default:
			off = append(off, x)
		}
	}
	if len(on) == 0 || len(off) == 0 {
		b.WriteString("**没有汇总：** 有一种做法没有有效的组，请重测。\n\n")
		return
	}
	med := func(xs []debounceResult, f func(debounceResult) float64) float64 {
		var v []float64
		for _, x := range xs {
			v = append(v, f(x))
		}
		return median(v)
	}
	metrics := []struct {
		name   string
		f      func(debounceResult) float64
		format string
	}{
		{"每个 key 每周期判热", perKeyCycle, "%.2f"},
		{"本地承担的读取", func(x debounceResult) float64 { return x.localShare() * 100 }, "%.1f%%"},
		{"Redis 命令/秒", debounceResult.redisRate, "%.0f"},
		{"P50 (ms)", func(x debounceResult) float64 { return float64(percentile(x.lat, 0.5)) / 1e6 }, "%.3f"},
		{"P99 (ms)", func(x debounceResult) float64 { return float64(percentile(x.lat, 0.99)) / 1e6 }, "%.3f"},
	}
	fmt.Fprintf(b, "**汇总（有效组的中位数：不防抖动 %d 组，防抖动 %d 组）**\n\n| 指标 | 不防抖动 | 防抖动 |\n|---|---|---|\n", len(off), len(on))
	for _, m := range metrics {
		fmt.Fprintf(b, "| %s | "+m.format+" | "+m.format+" |\n", m.name, med(off, m.f), med(on, m.f))
	}
	b.WriteString("\n")
}

// checkDebounce 检查方波的参数和规则配得上：高的那段要能判热，低的那段要低于判热阈值、又不低于续期阈值，
// 低的那段要不短于 hot_ttl，不防抖动时热 key 才会到期。否则两种做法的结果没有区别，测了也说明不了什么。
func checkDebounce(cfg config, r rule) error {
	switch {
	case r.renewAt() >= r.Threshold:
		return fmt.Errorf("the rule's renew_threshold (%d) equals the threshold: nothing to compare", r.renewAt())
	case cfg.debounceLow*float64(r.Threshold) < float64(r.renewAt())*1.2:
		return fmt.Errorf("-debounce-low %.2f gives %.1f per window, too close to the renew threshold %d", cfg.debounceLow, cfg.debounceLow*float64(r.Threshold), r.renewAt())
	case cfg.debounceLowFor < time.Duration(r.HotTTLMs)*time.Millisecond:
		return fmt.Errorf("-debounce-low-for %s is shorter than hot_ttl %d ms: hot keys would not expire even without debounce", cfg.debounceLowFor, r.HotTTLMs)
	}
	return nil
}
