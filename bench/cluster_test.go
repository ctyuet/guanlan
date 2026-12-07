package main

import (
	"context"
	"net/http"
	"net/http/httptest"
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
		s.SDK = &struct {
			HotKeys     int    `json:"hot_keys"`
			Entries     int    `json:"entries"`
			LocalHits   uint64 `json:"local_hits"`
			LocalMisses uint64 `json:"local_misses"`
			Evictions   uint64 `json:"evictions"`
			Rejections  uint64 `json:"rejections"`
			Expired     uint64 `json:"expired"`

			Workers          int `json:"workers"`
			ConnectedWorkers int `json:"connected_workers"`
		}{HotKeys: hot, LocalMisses: get - local, Workers: workers, ConnectedWorkers: workers}
		return s
	}
	var sum demoStats
	a := stats(100, 60, 5, 2)
	sum.add(a)
	sum.add(stats(200, 150, 7, 1))
	if sum.Requests.Get != 300 || sum.Layers.Local != 210 || sum.SDK.LocalMisses != 90 {
		t.Fatalf("sum = %+v, sdk %+v", sum, *sum.SDK)
	}
	if sum.SDK.HotKeys != 7 || sum.SDK.Workers != 1 || sum.SDK.ConnectedWorkers != 1 {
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
