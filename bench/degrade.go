package main

import (
	"context"
	"fmt"
	"strings"
	"time"
)

// faultStep 是一条 docker 命令：对 target 容器执行 action。
type faultStep struct{ action, target string }

// degradeFault 是 degrade 场景里的一种故障：down 注入，up 恢复。
type degradeFault struct {
	name     string
	down, up []faultStep
}

// degradePhase 是一种故障里的一个阶段（故障前、故障中、恢复）的统计。
type degradePhase struct {
	name    string
	cmdTook time.Duration // 这个阶段开头执行的命令的总耗时
	// recovered 是从发出恢复命令到所有 SDK 重新看到并连上全部 Worker 的时间，只在恢复阶段有意义；<0 表示阶段结束时还没恢复。
	recovered time.Duration

	ok, failed, dropped int64
	lat                 []int64 // 成功请求的耗时，纳秒，已排序
	seconds             float64
	redisCmds           int64  // 这段时间 Redis 处理的命令数
	gets, localHits     uint64 // 所有 demo-server 合计
	droppedKeys         uint64 // 所有 SDK 合计：没有可用 Worker，或与归属 Worker 断开而没有上报的 key 数
	minWorkers          int    // 采样到的最少的哈希环节点数（所有 SDK 里最少的）
	minConnected        int    // 采样到的最少的已连接 Worker 数
	maxDownMs           int64  // 采样到的最长连续不可达时长
}

type degradeResult struct {
	fault  string
	phases []degradePhase
}

// degradeFaults 返回要依次注入的故障：停 etcd、kill 全部 Worker、冻结最后一个 Worker。
func (e *env) degradeFaults() []degradeFault {
	var kill, start []faultStep
	for _, c := range e.cfg.workerContainers {
		kill = append(kill, faultStep{"kill", c})
		start = append(start, faultStep{"start", c})
	}
	last := e.cfg.workerContainers[len(e.cfg.workerContainers)-1]
	return []degradeFault{
		{name: "etcd 停止", down: []faultStep{{"stop", e.cfg.etcdContainer}}, up: []faultStep{{"start", e.cfg.etcdContainer}}},
		{name: "全部 Worker 宕机", down: kill, up: start},
		{name: "一个 Worker 冻结", down: []faultStep{{"pause", last}}, up: []faultStep{{"unpause", last}}},
	}
}

// runDegrade 起一组 demo-server，在持续的 Zipf 流量下依次注入各种故障。每种故障分三个阶段，各统计 -degrade-phase：
// 故障前、故障中（开头注入故障）、恢复（开头撤销故障）。两种故障之间等 SDK 重新连上全部 Worker。
func (e *env) runDegrade(ctx context.Context, progress func(string)) ([]degradeResult, error) {
	for _, c := range append([]string{e.cfg.etcdContainer}, e.cfg.workerContainers...) {
		if _, err := e.runFaultOn(ctx, "inspect", c); err != nil {
			return nil, err
		}
	}
	n := len(e.cfg.workers)
	stop, err := e.startServers(ctx, true, "degrade")
	if err != nil {
		return nil, err
	}
	defer stop()
	for i := range e.cfg.instances {
		if err := e.waitConnected(ctx, i, n); err != nil {
			return nil, err
		}
	}
	progress(fmt.Sprintf("degrade: warming up for %s", e.cfg.warmup))
	if _, err := e.degradeRun(ctx, "预热", nil, false, e.cfg.warmup); err != nil {
		return nil, err
	}

	var out []degradeResult
	for _, f := range e.degradeFaults() {
		r := degradeResult{fault: f.name}
		for _, ph := range []struct {
			name    string
			steps   []faultStep
			recover bool
		}{{"故障前", nil, false}, {"故障中", f.down, false}, {"恢复", f.up, true}} {
			progress(fmt.Sprintf("degrade: %s, %s", f.name, ph.name))
			p, err := e.degradeRun(ctx, ph.name, ph.steps, ph.recover, e.cfg.degradePhase)
			r.phases = append(r.phases, p)
			if err != nil {
				out = append(out, r)
				return out, fmt.Errorf("%s, %s: %w", f.name, ph.name, err)
			}
		}
		out = append(out, r)
		for i := range e.cfg.instances {
			if err := e.waitConnected(ctx, i, n); err != nil {
				return out, fmt.Errorf("after %s: %w", f.name, err)
			}
		}
	}
	return out, nil
}

// degradeRun 施加 d 时长的流量，开头执行 steps，期间每 200ms 采样一次所有 demo-server 的 SDK 状态。
func (e *env) degradeRun(ctx context.Context, name string, steps []faultStep, recover bool, d time.Duration) (degradePhase, error) {
	p := degradePhase{name: name, recovered: -1, minWorkers: -1, minConnected: -1}
	n := len(e.cfg.workers)
	before, err := e.allDemoStats(ctx)
	if err != nil {
		return p, err
	}
	cmdsBefore, err := e.probe.totalCommands(ctx)
	if err != nil {
		return p, err
	}

	rec := newRecorder(e.cfg.conc)
	rec.on.Store(true)
	client := newHTTPClient(e.cfg.conc)
	defer client.CloseIdleConnections()
	gen := &loadGen{targets: e.demoURLs(), client: client, workers: e.cfg.conc, rec: rec}
	loadCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan int64, 1)
	t0 := time.Now()
	go func() {
		_, dropped := gen.run(loadCtx, e.cfg.rate, zipfIDs(e.cfg.seed, e.cfg.zipfS, e.cfg.ids))
		done <- dropped
	}()

	cmdErr := make(chan error, 1)
	cmdDone := len(steps) == 0
	go func() {
		for _, s := range steps {
			took, err := e.runFaultOn(ctx, s.action, s.target)
			p.cmdTook += took
			if err != nil {
				cmdErr <- err
				return
			}
		}
		cmdErr <- nil
	}()
	if cmdDone {
		<-cmdErr
	}

	var sampleErr error
	for time.Since(t0) < d {
		if err := sleepCtx(ctx, 200*time.Millisecond); err != nil {
			cancel()
			<-done
			return p, err
		}
		if !cmdDone {
			select {
			case err := <-cmdErr:
				if err != nil {
					cancel()
					<-done
					return p, err
				}
				cmdDone = true
			default:
			}
		}
		all := true
		for i := range e.cfg.instances {
			var st demoStats
			if err := e.getJSON(ctx, e.demoDebugURL(i)+"/debug/stats", &st); err != nil || st.SDK == nil {
				sampleErr, all = err, false
				continue
			}
			p.minWorkers = minOrFirst(p.minWorkers, st.SDK.Workers)
			p.minConnected = minOrFirst(p.minConnected, st.SDK.ConnectedWorkers)
			p.maxDownMs = max(p.maxDownMs, st.SDK.LongestDownMs)
			if st.SDK.Workers != n || st.SDK.ConnectedWorkers != n {
				all = false
			}
		}
		if recover && cmdDone && all && p.recovered < 0 {
			p.recovered = time.Since(t0)
		}
	}
	cancel()
	p.dropped = <-done
	p.seconds = time.Since(t0).Seconds()
	if !cmdDone {
		if err := <-cmdErr; err != nil {
			return p, err
		}
	}
	if p.minWorkers < 0 {
		return p, fmt.Errorf("could not read any demo-server stats: %v", sampleErr)
	}

	after, err := e.allDemoStats(ctx)
	if err != nil {
		return p, err
	}
	cmdsAfter, err := e.probe.totalCommands(ctx)
	if err != nil {
		return p, err
	}
	p.ok, p.failed = rec.ok.Load(), rec.failed.Load()
	p.lat = rec.latencies()
	p.redisCmds = cmdsAfter - cmdsBefore
	p.gets = after.Requests.Get - before.Requests.Get
	p.localHits = after.Layers.Local - before.Layers.Local
	p.droppedKeys = after.SDK.DroppedKeys - before.SDK.DroppedKeys
	return p, nil
}

func minOrFirst(cur, v int) int {
	if cur < 0 {
		return v
	}
	return min(cur, v)
}

// writeDegrade 输出降级场景的结果：每种故障三行。
func writeDegrade(b *strings.Builder, results []degradeResult, cfg config) {
	b.WriteString("### 降级\n\n")
	fmt.Fprintf(b, "%d 个 Worker、%d 个 demo-server，Zipf %.0f 次/秒的流量不间断，依次注入三种故障："+
		"`docker stop` etcd；`docker kill` 全部 Worker；`docker pause` 冻结最后一个 Worker（进程还在、连接不断，但不再处理任何请求）。"+
		"每种故障分三段，各 %s：故障前、故障中（开头注入）、恢复（开头撤销）。\n\n",
		len(cfg.workers), cfg.instances, cfg.rate, cfg.degradePhase)
	b.WriteString("请求失败指 demo-server 返回非 200 或者超时（5 秒）；丢弃指压测器的并发排满、没有发出的请求。" +
		"节点数和已连接数取所有 SDK 里最少的，不可达时长取最长的，每 200ms 采样一次。" +
		"恢复耗时从发出恢复命令算起，到所有 SDK 重新看到并连上全部 Worker 为止，包含命令本身的开销。\n\n")
	b.WriteString("| 故障 | 阶段 | 请求 | 失败 / 丢弃 | P50 (ms) | P99 (ms) | 最大 (ms) | 本地命中 | Redis 命令/秒 | 节点 / 已连接（最少） | 最长不可达 (ms) | 未上报的 key | 恢复耗时 (ms) |\n")
	b.WriteString("|---|---|---|---|---|---|---|---|---|---|---|---|---|\n")
	for _, r := range results {
		for _, p := range r.phases {
			hit := "–"
			if p.gets > 0 {
				hit = fmt.Sprintf("%.1f%%", 100*float64(p.localHits)/float64(p.gets))
			}
			rec := ""
			if p.name == "恢复" {
				rec = msOrTimeout(p.recovered)
			}
			fmt.Fprintf(b, "| %s | %s | %d | %d / %d | %s | %s | %s | %s | %.0f | %d / %d | %d | %d | %s |\n",
				r.fault, p.name, p.ok+p.failed, p.failed, p.dropped,
				ms(percentile(p.lat, 0.5)), ms(percentile(p.lat, 0.99)), ms(percentile(p.lat, 1)),
				hit, float64(p.redisCmds)/p.seconds, p.minWorkers, p.minConnected, p.maxDownMs, p.droppedKeys, rec)
		}
	}
	b.WriteString("\n")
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
