package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestLoadGenRoundRobin(t *testing.T) {
	var hits [3]atomic.Int64
	var urls []string
	for i := range hits {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hits[i].Add(1)
			w.Write([]byte(`{}`))
		}))
		defer srv.Close()
		urls = append(urls, srv.URL)
	}
	g := &loadGen{targets: urls, client: newHTTPClient(8), workers: 8}
	ctx, cancel := context.WithTimeout(context.Background(), 600*time.Millisecond)
	defer cancel()
	sent, dropped := g.run(ctx, 1000, func() int { return 1 })
	if dropped != 0 || sent < 500 {
		t.Fatalf("sent %d, dropped %d", sent, dropped)
	}
	for i := range hits {
		// 按请求轮流：每个 demo-server 收到的请求数最多差 1。
		if n := hits[i].Load(); n < sent/3 || n > sent/3+1 {
			t.Fatalf("server %d got %d of %d requests", i, n, sent)
		}
	}
}

func TestDemoStatsAdd(t *testing.T) {
	stats := func(get, local uint64, hot, workers int) demoStats {
		var s demoStats
		s.Requests.Get, s.Layers.Local = get, local
		s.SDK = &sdkStats{HotKeys: hot, LocalMisses: get - local, Workers: workers, ConnectedWorkers: workers,
			LongestDownMs: int64(10 * workers), DroppedKeys: get}
		return s
	}
	var sum demoStats
	a := stats(100, 60, 5, 2)
	sum.add(a)
	sum.add(stats(200, 150, 7, 1))
	if sum.Requests.Get != 300 || sum.Layers.Local != 210 || sum.SDK.LocalMisses != 90 {
		t.Fatalf("sum = %+v, sdk %+v", sum, *sum.SDK)
	}
	if sum.SDK.HotKeys != 7 || sum.SDK.Workers != 1 || sum.SDK.ConnectedWorkers != 1 || sum.SDK.LongestDownMs != 20 || sum.SDK.DroppedKeys != 300 {
		t.Fatalf("hot keys should be the max and workers the min: %+v", *sum.SDK)
	}
	if a.SDK.LocalMisses != 40 {
		t.Fatal("add modified its argument")
	}
}

func TestParseClusterFlags(t *testing.T) {
	c, err := parseFlags([]string{"-etcd", "10.0.0.5:2379", "-instances", "3", "-scenario", "compare"})
	if err != nil || c.instances != 3 {
		t.Fatalf("compare with 3 instances: %+v, %v", c, err)
	}
	c, err = parseFlags([]string{"-etcd", "10.0.0.5:2379"})
	if err != nil || !c.includes("compare") || !c.includes("detect") || c.includes("full") || c.includes("failover") {
		t.Fatalf("-etcd with all should run compare and detect only: %v", err)
	}
	failover := []string{"-scenario", "failover", "-etcd", "10.0.0.5:2379", "-workers", "10.0.0.5:7700,10.0.0.5:7710",
		"-fault-cmd", "ssh host docker {action} guanlan-worker-2", "-instances", "3"}
	c, err = parseFlags(failover)
	if err != nil || len(c.workers) != 2 || !c.includes("failover") || c.includes("compare") {
		t.Fatalf("failover: %+v, %v", c, err)
	}
	if got := (&env{cfg: c}).workerDebugURL(1); got != "http://10.0.0.5:7711" {
		t.Fatalf("workerDebugURL = %s", got)
	}
	for _, args := range [][]string{
		{"-instances", "2"},                               // all 不支持多个 demo-server
		{"-instances", "0", "-scenario", "compare"},       // 至少一个
		{"-etcd", "10.0.0.5:2379", "-scenario", "full"},   // full 要本机的 Worker
		{"-etcd", "10.0.0.5:2379", "-scenario", "memory"}, // memory 也是
		failover[:4], // 缺 -workers
		append(failover[:6:6], "-fault-cmd", "docker stop x"), // 没有 {action}
		append(failover[:6:6], "-fault-cmd", "x {action}", "-workers", "nohost"),
		{"-scenario", "failover", "-workers", "a:1,b:2", "-fault-cmd", "x {action}"}, // 缺 -etcd
	} {
		if _, err := parseFlags(args); err == nil {
			t.Errorf("parseFlags(%q) accepted invalid flags", args)
		}
	}
}

func TestWriteFailover(t *testing.T) {
	cfg := config{workers: []string{"a:1", "b:2"}, faultRuns: 1, instances: 3, rate: 3000, warmup: 30 * time.Second}
	results := []failoverResult{
		{action: "stop", run: 1, cmdTook: 1800 * time.Millisecond, removed: 320 * time.Millisecond, recovered: 1400 * time.Millisecond,
			hotKeys: 12, rejoin: 900 * time.Millisecond, ok: 9000, lat: []int64{1e6, 2e6, 5e6}},
		{action: "kill", run: 1, cmdTook: 300 * time.Millisecond, removed: 5100 * time.Millisecond, recovered: -1,
			hotKeys: 12, missing: 2, rejoin: 950 * time.Millisecond, ok: 30000, failed: 3, lat: []int64{1e6, 3e6}},
	}
	var b strings.Builder
	writeFailover(&b, results, 250*time.Millisecond, cfg)
	out := b.String()
	for _, want := range []string{
		"约 250 ms",
		"| stop | 1 | 1800 | 320 | 1400 | 12 | 900 | 9000 | 0 / 0 | 5.000 | 5.000 |",
		"| kill | 1 | 300 | 5100 | 超时 | 12（2 个超时） | 950 | 30003 | 3 / 0 |",
		"`docker stop`：摘除中位数 320 ms，恢复中位数 1400 ms，失败请求共 0 个",
		"`docker kill`：摘除中位数 5100 ms，恢复中位数 – ms，失败请求共 3 个",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("report misses %q:\n%s", want, out)
		}
	}
}

func TestParseFlagsDegrade(t *testing.T) {
	degrade := []string{"-scenario", "degrade", "-etcd", "10.0.0.5:2379", "-workers", "10.0.0.5:7700,10.0.0.5:7710",
		"-fault-cmd", "ssh host docker {action} {target}", "-instances", "3"}
	c, err := parseFlags(degrade)
	if err != nil || !c.includes("degrade") || c.includes("failover") || c.etcdContainer != "guanlan-etcd" ||
		len(c.workerContainers) != 2 || c.degradePhase != 20*time.Second {
		t.Fatalf("degrade: %+v, %v", c, err)
	}
	if c, _ := parseFlags(nil); c.includes("degrade") {
		t.Fatal("-scenario all should not include degrade")
	}
	faults := (&env{cfg: c}).degradeFaults()
	if len(faults) != 3 || len(faults[1].down) != 2 || faults[1].down[1] != (faultStep{"kill", "guanlan-worker-2"}) ||
		faults[2].down[0] != (faultStep{"pause", "guanlan-worker-2"}) {
		t.Fatalf("faults = %+v", faults)
	}
	for _, args := range [][]string{
		append(slices.Clone(degrade), "-fault-cmd", "ssh host docker {action} guanlan-etcd"), // 没有 {target}
		append(slices.Clone(degrade), "-worker-containers", "only-one"),                      // 和 -workers 对不上
		append(slices.Clone(degrade), "-degrade-phase", "0s"),
		degrade[:2], // 缺 -etcd 和 -workers
	} {
		if _, err := parseFlags(args); err == nil {
			t.Errorf("parseFlags(%q) accepted invalid flags", args)
		}
	}
}

func TestWriteDegrade(t *testing.T) {
	cfg := config{workers: []string{"a:1", "b:2"}, instances: 3, rate: 3000, degradePhase: 20 * time.Second}
	results := []degradeResult{{fault: "全部 Worker 宕机", phases: []degradePhase{
		{name: "故障中", recovered: -1, ok: 60000, lat: []int64{1e6, 2e6}, seconds: 20, redisCmds: 40000,
			gets: 60000, localHits: 30000, droppedKeys: 1234, minWorkers: 0, minConnected: 0, maxDownMs: 5100},
		{name: "恢复", recovered: 1500 * time.Millisecond, ok: 60000, failed: 1, lat: []int64{1e6}, seconds: 20,
			minWorkers: 0, minConnected: 0, maxDownMs: 300},
	}}}
	var b strings.Builder
	writeDegrade(&b, results, cfg)
	out := b.String()
	for _, want := range []string{
		"| 全部 Worker 宕机 | 故障中 | 60000 | 0 / 0 | 1.000 | 2.000 | 2.000 | 50.0% | 2000 | 0 / 0 | 5100 | 1234 |  |",
		"| 全部 Worker 宕机 | 恢复 | 60001 | 1 / 0 | 1.000 | 1.000 | 1.000 | – | 0 | 0 / 0 | 300 | 0 | 1500 |",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("report missing %q:\n%s", want, out)
		}
	}
}

func TestClusterSteps(t *testing.T) {
	steps := clusterSteps(8)
	if len(steps) != 11 {
		t.Fatalf("%d steps, want scale-up, 8 restarts, kill and restart", len(steps))
	}
	if s := steps[0]; s.action != "start" || !slices.Equal(s.targets, []int{2, 3, 4, 5, 6, 7}) || len(s.want) != 8 || !s.shares {
		t.Fatalf("scale-up step = %+v", s)
	}
	if s := steps[4]; s.action != "restart" || !slices.Equal(s.targets, []int{3}) || len(s.want) != 8 || s.shares {
		t.Fatalf("restart step = %+v", s)
	}
	if s := steps[9]; s.action != "kill" || !slices.Equal(s.targets, []int{5, 6, 7}) || !slices.Equal(s.want, []int{0, 1, 2, 3, 4}) {
		t.Fatalf("kill step = %+v", s)
	}
	if s := steps[10]; s.action != "start" || !slices.Equal(s.targets, []int{5, 6, 7}) || len(s.want) != 8 {
		t.Fatalf("last step = %+v", s)
	}

	e := &env{cfg: config{workers: []string{"h:7710", "h:7700", "h:7720"}, workerContainers: []string{"w1", "w2", "w3"}}}
	if got := e.addrs([]int{0, 1}); !slices.Equal(got, []string{"h:7700", "h:7710"}) {
		t.Fatalf("addrs = %v, want sorted", got)
	}
	if got := e.containers([]int{2, 0}); got != "w3 w1" {
		t.Fatalf("containers = %q", got)
	}
}

func TestShareRange(t *testing.T) {
	lo, hi, err := shareRange([]uint64{100, 200, 300}, []uint64{300, 500, 800})
	if err != nil || lo != 0.2 || hi != 0.5 {
		t.Fatalf("shareRange = %v, %v, %v; want 0.2 and 0.5", lo, hi, err)
	}
	if _, _, err := shareRange([]uint64{1, 2}, []uint64{1, 2}); err == nil {
		t.Fatal("shareRange accepted an empty window")
	}
}

func TestSDKStatsNodes(t *testing.T) {
	var s sdkStats
	if err := json.Unmarshal([]byte(`{"worker_conns":[{"addr":"b:2","connected":true},{"addr":"a:1","connected":false}]}`), &s); err != nil {
		t.Fatal(err)
	}
	nodes, connected := s.nodes()
	if !slices.Equal(nodes, []string{"a:1", "b:2"}) || connected {
		t.Fatalf("nodes = %v, connected %v", nodes, connected)
	}
}

func TestParseFlagsCluster(t *testing.T) {
	var workers, containers []string
	for i := range 8 {
		workers = append(workers, fmt.Sprintf("10.0.0.5:%d", 7700+10*i))
		containers = append(containers, fmt.Sprintf("guanlan-worker-%d", i+1))
	}
	args := []string{"-scenario", "cluster", "-etcd", "10.0.0.5:2379", "-workers", strings.Join(workers, ","),
		"-worker-containers", strings.Join(containers, ","), "-fault-cmd", "ssh host docker {action} {target}", "-instances", "3"}
	c, err := parseFlags(args)
	if err != nil || !c.includes("cluster") || c.includes("degrade") || c.clusterWindow != 10*time.Second {
		t.Fatalf("cluster: %+v, %v", c, err)
	}
	if c, _ := parseFlags(nil); c.includes("cluster") {
		t.Fatal("-scenario all should not include cluster")
	}
	for _, bad := range [][]string{
		append(slices.Clone(args), "-workers", "a:1,b:2,c:3,d:4", "-worker-containers", "w1,w2,w3,w4"), // 不到 5 个
		append(slices.Clone(args), "-worker-containers", "w1,w2"),
		append(slices.Clone(args), "-fault-cmd", "ssh host docker {action} x"),
		append(slices.Clone(args), "-cluster-window", "0s"),
	} {
		if _, err := parseFlags(bad); err == nil {
			t.Errorf("parseFlags(%q) accepted invalid flags", bad)
		}
	}
}

func TestWriteCluster(t *testing.T) {
	cfg := config{workers: make([]string, 8), instances: 3, rate: 3000, clusterWindow: 10 * time.Second}
	results := []clusterResult{
		{name: "扩容 2 → 8", nodes: 8, cmdTook: 900 * time.Millisecond, removed: -1, converged: 1500 * time.Millisecond,
			ok: 40000, lat: []int64{1e6, 2e6}, minShare: 0.11, maxShare: 0.14},
		{name: "滚动重启 1/8", nodes: 8, cmdTook: 2500 * time.Millisecond, removed: 300 * time.Millisecond, converged: 3200 * time.Millisecond,
			ok: 12000, failed: 1, lat: []int64{1e6}},
		{name: "同时 kill 3 个", nodes: 5, cmdTook: 400 * time.Millisecond, removed: 5200 * time.Millisecond, converged: -1, ok: 1},
	}
	var b strings.Builder
	writeCluster(&b, results, cfg)
	out := b.String()
	for _, want := range []string{
		"| 扩容 2 → 8 | 8 | 900 | – | 1500 | 40000 | 0 / 0 | 2.000 | 2.000 | 11.0%～14.0%（理想 12.5%） |",
		"| 滚动重启 1/8 | 8 | 2500 | 300 | 3200 | 12001 | 1 / 0 | 1.000 | 1.000 | – |",
		"| 同时 kill 3 个 | 5 | 400 | 5200 | 超时 |",
		"共 3 步，失败请求 1 个；有的步骤在超时前没有收敛",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("report missing %q:\n%s", want, out)
		}
	}
}
