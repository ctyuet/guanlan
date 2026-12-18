package main

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"
)

// clusterStep 是多节点验证里的一步：开头执行 action，等所有 SDK 的节点列表收敛到 want。
type clusterStep struct {
	name    string
	action  string
	targets []int // 对哪些 Worker 执行（-workers 里的下标），一条命令同时执行
	want    []int // 这一步结束后应该在哈希环上的 Worker
	shares  bool  // 收敛后统计各 Worker 的上报份额
}

// clusterResult 是一步的结果。时间都从发出命令算起，<0 表示没有观察到或者超时。
type clusterResult struct {
	name    string
	nodes   int
	cmdTook time.Duration
	// removed 是所有 SDK 都把目标移出哈希环的时刻（滚动重启时目标随后又会加入，只在这期间能看到）。
	removed   time.Duration
	converged time.Duration // 所有 SDK 的节点列表都等于 want、并且全部连上

	ok, failed, dropped int64
	lat                 []int64
	// minShare、maxShare 是收敛后 -cluster-window 内各 Worker 计入窗口的 key 数占总数的比例，没统计时为 0。
	minShare, maxShare float64
}

// clusterSteps 返回多节点验证的步骤：从 2 个扩到全部，逐个滚动重启，同时 kill 最后 3 个，再拉起来。
func clusterSteps(n int) []clusterStep {
	all := make([]int, n)
	for i := range all {
		all[i] = i
	}
	steps := []clusterStep{{name: fmt.Sprintf("扩容 2 → %d", n), action: "start", targets: all[2:], want: all, shares: true}}
	for i := range n {
		steps = append(steps, clusterStep{name: fmt.Sprintf("滚动重启 %d/%d", i+1, n), action: "restart", targets: []int{i}, want: all})
	}
	return append(steps,
		clusterStep{name: "同时 kill 3 个", action: "kill", targets: all[n-3:], want: all[:n-3], shares: true},
		clusterStep{name: "拉起这 3 个", action: "start", targets: all[n-3:], want: all, shares: true},
	)
}

// runCluster 先停掉除前 2 个以外的 Worker，起一组 demo-server，在持续的 Zipf 流量下依次执行 clusterSteps。
func (e *env) runCluster(ctx context.Context, progress func(string)) ([]clusterResult, error) {
	n := len(e.cfg.workers)
	if _, err := e.runFaultOn(ctx, "inspect", strings.Join(e.cfg.workerContainers, " ")); err != nil {
		return nil, err
	}
	progress(fmt.Sprintf("cluster: stopping workers 3..%d, starting the first 2", n))
	if _, err := e.runFaultOn(ctx, "stop", e.containers(seq(2, n))); err != nil {
		return nil, err
	}
	if _, err := e.runFaultOn(ctx, "start", e.containers([]int{0, 1})); err != nil {
		return nil, err
	}
	stop, err := e.startServers(ctx, true, "cluster")
	if err != nil {
		return nil, err
	}
	defer stop()
	for i := range e.cfg.instances {
		if err := e.waitConnected(ctx, i, 2); err != nil {
			return nil, err
		}
	}

	progress(fmt.Sprintf("cluster: warming up for %s", e.cfg.warmup))
	warm, cancelWarm := context.WithTimeout(ctx, e.cfg.warmup)
	gen := &loadGen{targets: e.demoURLs(), client: newHTTPClient(e.cfg.conc), workers: e.cfg.conc}
	gen.run(warm, e.cfg.rate, zipfIDs(e.cfg.seed, e.cfg.zipfS, e.cfg.ids))
	cancelWarm()
	gen.client.CloseIdleConnections()
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	var out []clusterResult
	for _, s := range clusterSteps(n) {
		progress("cluster: " + s.name)
		r, err := e.runClusterStep(ctx, s)
		out = append(out, r)
		if err != nil {
			return out, fmt.Errorf("%s: %w", s.name, err)
		}
	}
	return out, nil
}

// runClusterStep 先开流量，再执行这一步的命令，期间每 100ms 读一次所有 demo-server 的 SDK 状态，
// 收敛后（需要的话）统计上报份额，然后停下流量。
func (e *env) runClusterStep(ctx context.Context, s clusterStep) (r clusterResult, err error) {
	r = clusterResult{name: s.name, nodes: len(s.want), removed: -1, converged: -1}
	want := e.addrs(s.want)
	targets := e.addrs(s.targets)

	rec := newRecorder(e.cfg.conc)
	rec.on.Store(true)
	client := newHTTPClient(e.cfg.conc)
	defer client.CloseIdleConnections()
	gen := &loadGen{targets: e.demoURLs(), client: client, workers: e.cfg.conc, rec: rec}
	loadCtx, cancel := context.WithCancel(ctx)
	loadDone := make(chan int64, 1)
	go func() {
		_, dropped := gen.run(loadCtx, e.cfg.rate, zipfIDs(e.cfg.seed, e.cfg.zipfS, e.cfg.ids))
		loadDone <- dropped
	}()
	defer func() {
		cancel()
		r.dropped = <-loadDone
		r.ok, r.failed = rec.ok.Load(), rec.failed.Load()
		r.lat = rec.latencies()
	}()

	type cmdResult struct {
		took time.Duration
		err  error
	}
	cmd := make(chan cmdResult, 1)
	t0 := time.Now()
	go func() {
		took, err := e.runFaultOn(ctx, s.action, e.containers(s.targets))
		cmd <- cmdResult{took, err}
	}()
	cmdDone := false
	defer func() {
		if !cmdDone {
			<-cmd // 不留下还在运行的命令
		}
	}()
	for r.converged < 0 && time.Since(t0) < e.cfg.faultTimeout {
		if err := sleepCtx(ctx, 100*time.Millisecond); err != nil {
			return r, err
		}
		if !cmdDone {
			select {
			case c := <-cmd:
				cmdDone, r.cmdTook = true, c.took
				if c.err != nil {
					return r, c.err
				}
			default:
			}
		}
		allRemoved, allConverged := true, cmdDone
		for i := range e.cfg.instances {
			var st demoStats
			if err := e.getJSON(ctx, e.demoDebugURL(i)+"/debug/stats", &st); err != nil || st.SDK == nil {
				allRemoved, allConverged = false, false
				continue
			}
			nodes, connected := st.SDK.nodes()
			for _, t := range targets {
				if slices.Contains(nodes, t) {
					allRemoved = false
				}
			}
			if !slices.Equal(nodes, want) || !connected {
				allConverged = false
			}
		}
		if allRemoved && r.removed < 0 && s.action != "start" {
			r.removed = time.Since(t0)
		}
		if allConverged {
			r.converged = time.Since(t0)
		}
	}
	if !cmdDone {
		c := <-cmd
		cmdDone, r.cmdTook = true, c.took
		if c.err != nil {
			return r, c.err
		}
	}

	if s.shares && r.converged >= 0 {
		r.minShare, r.maxShare, err = e.reportShares(ctx, s.want)
		return r, err
	}
	return r, sleepCtx(ctx, time.Second) // 让下一步从稳定状态开始
}

// reportShares 统计 -cluster-window 内各 Worker 计入窗口的 key 数，返回占总数比例的最小值和最大值。
func (e *env) reportShares(ctx context.Context, workers []int) (minShare, maxShare float64, err error) {
	read := func() ([]uint64, error) {
		out := make([]uint64, len(workers))
		for j, i := range workers {
			var st struct {
				Detector struct {
					CountedKeys uint64 `json:"counted_keys"`
				} `json:"detector"`
			}
			if err := e.getJSON(ctx, e.workerDebugURL(i)+"/debug/stats", &st); err != nil {
				return nil, err
			}
			out[j] = st.Detector.CountedKeys
		}
		return out, nil
	}
	before, err := read()
	if err != nil {
		return 0, 0, err
	}
	if err := sleepCtx(ctx, e.cfg.clusterWindow); err != nil {
		return 0, 0, err
	}
	after, err := read()
	if err != nil {
		return 0, 0, err
	}
	return shareRange(before, after)
}

// shareRange 返回每个 Worker 的增量占总增量的比例中最小和最大的。
func shareRange(before, after []uint64) (minShare, maxShare float64, err error) {
	var total uint64
	for j := range after {
		total += after[j] - before[j]
	}
	if total == 0 {
		return 0, 0, fmt.Errorf("no keys were counted in the window")
	}
	minShare = 1
	for j := range after {
		s := float64(after[j]-before[j]) / float64(total)
		minShare, maxShare = min(minShare, s), max(maxShare, s)
	}
	return minShare, maxShare, nil
}

// addrs 返回下标对应的 Worker 地址，排好序，和 SDK 统计里的顺序一致。
func (e *env) addrs(idx []int) []string {
	out := make([]string, len(idx))
	for j, i := range idx {
		out[j] = e.cfg.workers[i]
	}
	slices.Sort(out)
	return out
}

// containers 返回下标对应的容器名，用空格连起来，替换 -fault-cmd 里的 {target}：一条 docker 命令同时作用于它们。
func (e *env) containers(idx []int) string {
	names := make([]string, len(idx))
	for j, i := range idx {
		names[j] = e.cfg.workerContainers[i]
	}
	return strings.Join(names, " ")
}

func seq(from, to int) []int {
	var out []int
	for i := from; i < to; i++ {
		out = append(out, i)
	}
	return out
}

// writeCluster 输出多节点验证的结果。
func writeCluster(b *strings.Builder, results []clusterResult, cfg config) {
	n := len(cfg.workers)
	b.WriteString("### 多节点验证\n\n")
	fmt.Fprintf(b, "%d 个 Worker（虚拟机里不绑核，只验证正确性，不测吞吐）、%d 个 demo-server，Zipf %.0f 次/秒的流量不间断。"+
		"先只开 2 个 Worker，然后依次：扩到 %d 个；逐个 `docker restart`（优雅下线再启动）；同时 `docker kill` 最后 3 个；再把它们拉起来。\n\n",
		n, cfg.instances, cfg.rate, n)
	b.WriteString("时间从发出 docker 命令算起，包含命令本身的开销（ssh、docker 客户端，重启还包括 Worker 优雅下线的约 1 秒等待）。" +
		"摘除 = 所有 SDK 都把目标移出了哈希环；收敛 = 所有 SDK 的节点列表都等于预期、彼此一致，并且全部连上，每 100ms 采样一次。")
	fmt.Fprintf(b, "上报份额是收敛后 %s 内，各 Worker 计入窗口的 key 数占总数的比例，理想值是节点数分之一。\n\n", cfg.clusterWindow)
	b.WriteString("| 步骤 | 节点数 | 命令耗时 (ms) | 摘除 (ms) | 收敛 (ms) | 请求 | 失败 / 丢弃 | P99 (ms) | 最大 (ms) | 上报份额（最少～最多） |\n")
	b.WriteString("|---|---|---|---|---|---|---|---|---|---|\n")
	var failed int64
	converged := true
	for _, r := range results {
		share := "–"
		if r.maxShare > 0 {
			share = fmt.Sprintf("%.1f%%～%.1f%%（理想 %.1f%%）", 100*r.minShare, 100*r.maxShare, 100/float64(r.nodes))
		}
		removed := "–"
		if r.removed >= 0 {
			removed = msOrTimeout(r.removed)
		}
		fmt.Fprintf(b, "| %s | %d | %d | %s | %s | %d | %d / %d | %s | %s | %s |\n",
			r.name, r.nodes, r.cmdTook.Milliseconds(), removed, msOrTimeout(r.converged), r.ok+r.failed, r.failed, r.dropped,
			ms(percentile(r.lat, 0.99)), ms(percentile(r.lat, 1)), share)
		failed += r.failed
		converged = converged && r.converged >= 0
	}
	fmt.Fprintf(b, "\n共 %d 步，失败请求 %d 个；", len(results), failed)
	if converged {
		b.WriteString("每一步所有 SDK 的节点列表都收敛到了一致。\n\n")
	} else {
		b.WriteString("有的步骤在超时前没有收敛，见上表。\n\n")
	}
}
