package main

import (
	"context"
	"fmt"
	"net"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"time"
)

// failoverResult 是一次故障注入的结果。时间都从发出故障命令算起，<0 表示超时没等到。
type failoverResult struct {
	action    string // stop（优雅下线）或 kill（意外宕机）
	run       int
	cmdTook   time.Duration // 故障命令本身的耗时：docker stop 要等容器退出才返回
	removed   time.Duration // 所有 demo-server 的 SDK 都把它移出了哈希环
	recovered time.Duration // 它负责的稳定热 key 全部在其他 Worker 上重新判热
	hotKeys   int           // 它负责的稳定热 key 数
	missing   int           // 超时的时候还没有重新判热的 key 数
	rejoin    time.Duration // 从发出 start 到所有 SDK 重新连上它（含进程启动和注册）

	ok, failed int64
	dropped    int64
	lat        []int64 // 从发出故障命令到恢复（或超时）期间的请求耗时，纳秒，已排序
}

// runFault 对 failover 的目标执行 -fault-cmd，目标容器直接写在命令里。
func (e *env) runFault(ctx context.Context, action string) (time.Duration, error) {
	return e.runFaultOn(ctx, action, "")
}

// runFaultOn 执行 -fault-cmd：{action} 换成 docker 的子命令，{target} 换成容器名，按空白拆成参数执行（不经过 shell）。
func (e *env) runFaultOn(ctx context.Context, action, target string) (time.Duration, error) {
	args := strings.Fields(strings.NewReplacer("{action}", action, "{target}", target).Replace(e.cfg.faultCmd))
	start := time.Now()
	out, err := exec.CommandContext(ctx, args[0], args[1:]...).CombinedOutput()
	took := time.Since(start)
	if err != nil {
		return took, fmt.Errorf("fault command %q: %v\n%s", strings.Join(args[1:], " "), err, strings.TrimSpace(string(out)))
	}
	return took, nil
}

// faultOverhead 用 inspect 测几次故障命令本身的开销（ssh 建连、docker 客户端），取中位数。
// 同时确认命令能用、目标容器存在。
func (e *env) faultOverhead(ctx context.Context) (time.Duration, error) {
	var took []float64
	for range 3 {
		d, err := e.runFault(ctx, "inspect")
		if err != nil {
			return 0, err
		}
		took = append(took, float64(d))
	}
	return time.Duration(median(took)), nil
}

// workerDebugURL 是第 i 个外部 Worker 的调试接口（gRPC 端口加 1）。
func (e *env) workerDebugURL(i int) string {
	host, port, _ := net.SplitHostPort(e.cfg.workers[i])
	p, _ := strconv.Atoi(port)
	return "http://" + net.JoinHostPort(host, strconv.Itoa(p+1))
}

// hotKeys 读第 i 个外部 Worker 当前的热 key。
func (e *env) hotKeys(ctx context.Context, i int) (map[string]bool, error) {
	var resp struct {
		HotKeys []struct {
			Key string `json:"key"`
		} `json:"hot_keys"`
	}
	if err := e.getJSON(ctx, e.workerDebugURL(i)+"/debug/hotkeys?app="+e.rule.App, &resp); err != nil {
		return nil, err
	}
	out := make(map[string]bool, len(resp.HotKeys))
	for _, k := range resp.HotKeys {
		out[k.Key] = true
	}
	return out, nil
}

// runFailover 对最后一个 Worker 轮流执行 docker stop 和 docker kill，各 faultRuns 次。
func (e *env) runFailover(ctx context.Context, progress func(string)) ([]failoverResult, time.Duration, error) {
	overhead, err := e.faultOverhead(ctx)
	if err != nil {
		return nil, 0, err
	}
	var out []failoverResult
	for run := 1; run <= e.cfg.faultRuns; run++ {
		for _, action := range []string{"stop", "kill"} {
			progress(fmt.Sprintf("failover %d/%d: docker %s", run, e.cfg.faultRuns, action))
			r, err := e.runFailoverOnce(ctx, action, run, progress)
			if err != nil {
				return out, overhead, fmt.Errorf("failover %d (%s): %w", run, action, err)
			}
			out = append(out, r)
		}
	}
	return out, overhead, nil
}

// runFailoverOnce 起新的 demo-server，Zipf 流量预热之后对最后一个 Worker 执行 action，
// 测摘除和热 key 恢复的时间；再把它拉起来，测重新加入的时间。
func (e *env) runFailoverOnce(ctx context.Context, action string, run int, progress func(string)) (failoverResult, error) {
	r := failoverResult{action: action, run: run, removed: -1, recovered: -1, rejoin: -1}
	n := len(e.cfg.workers)
	target := n - 1
	if err := e.waitOthersCold(ctx, target, progress); err != nil {
		return r, err
	}
	stop, err := e.startServers(ctx, true, fmt.Sprintf("failover-%d-%s", run, action))
	if err != nil {
		return r, err
	}
	defer stop()
	for i := range e.cfg.instances {
		if err := e.waitConnected(ctx, i, n); err != nil {
			return r, fmt.Errorf("before fault: %w", err)
		}
	}

	rec := newRecorder(e.cfg.conc)
	client := newHTTPClient(e.cfg.conc)
	defer client.CloseIdleConnections()
	gen := &loadGen{targets: e.demoURLs(), client: client, workers: e.cfg.conc, rec: rec}
	loadCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan int64, 1)
	go func() {
		_, dropped := gen.run(loadCtx, e.cfg.rate, zipfIDs(e.cfg.seed, e.cfg.zipfS, e.cfg.ids))
		done <- dropped
	}()
	finish := func() {
		if cancel != nil {
			cancel()
			r.dropped = <-done
			cancel = nil
		}
	}
	defer finish()
	if err := sleepCtx(ctx, e.cfg.warmup); err != nil {
		return r, err
	}

	// 目标 Worker 负责的稳定热 key：期望访问次数至少是阈值的 2 倍，排除阈值附近时热时不热的 key。
	before, err := e.hotKeys(ctx, target)
	if err != nil {
		return r, err
	}
	strong := e.rule
	strong.Threshold *= 2
	solid, _ := zipfHotSet(e.cfg.ids, e.cfg.zipfS, e.cfg.rate, strong)
	var watch []string
	for k := range before {
		if id, err := strconv.Atoi(strings.TrimPrefix(k, e.rule.Prefix)); err == nil && id < solid {
			watch = append(watch, k)
		}
	}
	r.hotKeys = len(watch)

	rec.on.Store(true)
	t0 := time.Now()
	type cmdResult struct {
		took time.Duration
		err  error
	}
	cmdDone := make(chan cmdResult, 1)
	go func() {
		took, err := e.runFault(ctx, action)
		cmdDone <- cmdResult{took, err}
	}()

	removed := make([]bool, e.cfg.instances)
	deadline := t0.Add(e.cfg.faultTimeout)
	nextHot := t0
	for (r.removed < 0 || (r.recovered < 0 && len(watch) > 0)) && time.Now().Before(deadline) {
		if r.removed < 0 {
			all := true
			for i := range removed {
				if removed[i] {
					continue
				}
				var st demoStats
				if err := e.getJSON(ctx, e.demoDebugURL(i)+"/debug/stats", &st); err == nil && st.SDK != nil && st.SDK.Workers == n-1 {
					removed[i] = true
				} else {
					all = false
				}
			}
			if all {
				r.removed = time.Since(t0)
			}
		}
		if r.recovered < 0 && len(watch) > 0 && !time.Now().Before(nextHot) {
			r.missing = e.missingHot(ctx, target, watch)
			if r.missing == 0 {
				r.recovered = time.Since(t0)
			}
			nextHot = time.Now().Add(100 * time.Millisecond)
		}
		if err := sleepCtx(ctx, 20*time.Millisecond); err != nil {
			return r, err
		}
	}
	rec.on.Store(false)
	res := <-cmdDone
	r.cmdTook = res.took
	if res.err != nil {
		return r, res.err
	}

	// 拉起来，等所有 SDK 重新连上它。
	progress(fmt.Sprintf("failover %d: docker start", run))
	t1 := time.Now()
	if _, err := e.runFault(ctx, "start"); err != nil {
		return r, err
	}
	for i := range e.cfg.instances {
		for {
			var st demoStats
			if err := e.getJSON(ctx, e.demoDebugURL(i)+"/debug/stats", &st); err == nil && st.SDK != nil &&
				st.SDK.Workers == n && st.SDK.ConnectedWorkers == n {
				break
			}
			if time.Since(t1) > e.cfg.faultTimeout {
				return r, fmt.Errorf("worker did not rejoin within %s", e.cfg.faultTimeout)
			}
			if err := sleepCtx(ctx, 20*time.Millisecond); err != nil {
				return r, err
			}
		}
	}
	r.rejoin = time.Since(t1)

	finish()
	r.ok, r.failed = rec.ok.Load(), rec.failed.Load()
	r.lat = rec.latencies()
	return r, nil
}

// waitOthersCold 等其他 Worker 上的热 key 全部过期。上一次故障（或之前的压测）会让它们接管目标 Worker 的热 key，
// 这些状态要到 hot_ttl 才过期；期间它们不会重新判热，剩余有效期过半之前也不续期，看不出“恢复”的时刻。
// 两次测量之间没有流量，最多等一个 hot_ttl。
func (e *env) waitOthersCold(ctx context.Context, target int, progress func(string)) error {
	deadline := time.Now().Add(time.Duration(e.rule.HotTTLMs)*time.Millisecond + 10*time.Second)
	announced := false
	for {
		hot := 0
		for i := range e.cfg.workers {
			if i == target {
				continue
			}
			keys, err := e.hotKeys(ctx, i)
			if err != nil {
				return err
			}
			hot += len(keys)
		}
		if hot == 0 {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("other workers still have %d hot keys: is something else sending traffic?", hot)
		}
		if !announced {
			progress(fmt.Sprintf("waiting for %d hot keys on the other workers to expire (up to hot_ttl)", hot))
			announced = true
		}
		if err := sleepCtx(ctx, time.Second); err != nil {
			return err
		}
	}
}

// missingHot 返回 watch 里还没有在其他 Worker 上成为热 key 的个数。读取出错时按全部缺失算，下次再试。
func (e *env) missingHot(ctx context.Context, target int, watch []string) int {
	have := map[string]bool{}
	for i := range e.cfg.workers {
		if i == target {
			continue
		}
		keys, err := e.hotKeys(ctx, i)
		if err != nil {
			return len(watch)
		}
		for k := range keys {
			have[k] = true
		}
	}
	missing := 0
	for _, k := range watch {
		if !have[k] {
			missing++
		}
	}
	return missing
}

// writeFailover 输出故障恢复的结果：每次一行，最后按方式汇总中位数。
func writeFailover(b *strings.Builder, results []failoverResult, overhead time.Duration, cfg config) {
	b.WriteString("### 故障恢复\n\n")
	fmt.Fprintf(b, "%d 个 Worker，对最后一个轮流执行 `docker stop`（优雅下线）和 `docker kill`（意外宕机），各 %d 次；"+
		"每次先等其他 Worker 上的热 key 全部过期（从空白状态测恢复），再起新的 demo-server（%d 个），Zipf %.0f 次/秒预热 %s 后注入故障。\n\n",
		len(cfg.workers), cfg.faultRuns, cfg.instances, cfg.rate, cfg.warmup)
	fmt.Fprintf(b, "时间都从发出故障命令算起，包含命令本身的开销（ssh 建连、docker 客户端等，用 `docker inspect` 测得约 %d ms）。"+
		"摘除 = 所有 SDK 把它移出哈希环；恢复 = 它负责的稳定热 key（期望访问次数不低于阈值的 2 倍）全部在其他 Worker 上重新判热；"+
		"重新加入 = 从发出 `docker start` 到所有 SDK 重新连上它，包含进程启动和注册。请求统计从发出故障命令到恢复为止。\n\n",
		overhead.Milliseconds())
	b.WriteString("| 方式 | 次 | 命令耗时 (ms) | 摘除 (ms) | 恢复 (ms) | 稳定热 key | 重新加入 (ms) | 请求 | 失败 / 丢弃 | P99 (ms) | 最大 (ms) |\n")
	b.WriteString("|---|---|---|---|---|---|---|---|---|---|---|\n")
	for _, r := range results {
		hot := strconv.Itoa(r.hotKeys)
		if r.missing > 0 && r.recovered < 0 {
			hot += fmt.Sprintf("（%d 个超时）", r.missing)
		}
		fmt.Fprintf(b, "| %s | %d | %d | %s | %s | %s | %s | %d | %d / %d | %s | %s |\n",
			r.action, r.run, r.cmdTook.Milliseconds(), msOrTimeout(r.removed), msOrTimeout(r.recovered), hot, msOrTimeout(r.rejoin),
			r.ok+r.failed, r.failed, r.dropped, ms(percentile(r.lat, 0.99)), ms(percentile(r.lat, 1)))
	}
	b.WriteString("\n")
	for _, action := range []string{"stop", "kill"} {
		var removed, recovered []float64
		var failed int64
		for _, r := range results {
			if r.action != action {
				continue
			}
			failed += r.failed
			if r.removed >= 0 {
				removed = append(removed, float64(r.removed.Milliseconds()))
			}
			if r.recovered >= 0 {
				recovered = append(recovered, float64(r.recovered.Milliseconds()))
			}
		}
		if len(removed) == 0 && len(recovered) == 0 {
			continue
		}
		fmt.Fprintf(b, "- `docker %s`：摘除中位数 %s ms，恢复中位数 %s ms，失败请求共 %d 个\n",
			action, medianOrDash(removed), medianOrDash(recovered), failed)
	}
	b.WriteString("\n")
}

func msOrTimeout(d time.Duration) string {
	if d < 0 {
		return "超时"
	}
	return strconv.FormatInt(d.Milliseconds(), 10)
}

func medianOrDash(xs []float64) string {
	if len(xs) == 0 {
		return "–"
	}
	return strconv.FormatFloat(median(slices.Clone(xs)), 'f', 0, 64)
}
