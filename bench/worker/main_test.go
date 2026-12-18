package main

import (
	"context"
	"net"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	guanlanpb "github.com/ctyuet/guanlan/api/proto"
	"github.com/ctyuet/guanlan/internal/registry"
	"github.com/ctyuet/guanlan/internal/worker"
	"google.golang.org/grpc"
)

// startWorker 在进程内起一个真实的 Worker，返回 gRPC 地址和调试接口地址。
// 阈值设得足够高，不限速时也不会判热：测的是吞吐，机器快的时候 1000 个 key 每个每秒也能超过几千次。
// sweep 大于 0 时按这个间隔回收空闲窗口。
func startWorker(t *testing.T, sweep ...time.Duration) (addr, debug string) {
	t.Helper()
	det := worker.NewDetector([]registry.Rule{{App: "demo", Prefix: "item:", WindowMs: 1000, Threshold: 1 << 30, HotTTLMs: 60000, ValueTTLMs: 10000}}, nil)
	srv := worker.NewServer(worker.Config{Handler: det})
	det.SetBroadcast(srv.Broadcast)
	if len(sweep) > 0 {
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		go det.RunSweeper(ctx, sweep[0])
	}
	gs := grpc.NewServer(worker.ServerOptions()...)
	guanlanpb.RegisterGuanlanServer(gs, srv)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go gs.Serve(lis)
	dlis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	hs := &http.Server{Handler: worker.DebugHandler(srv, det, worker.DebugOptions{Version: "test"})}
	go hs.Serve(dlis)
	t.Cleanup(func() {
		hs.Close()
		gs.Stop()
		srv.Close()
	})
	return lis.Addr().String(), dlis.Addr().String()
}

// testConfig 解析参数，再把调试地址换成测试里 Worker 的实际地址（随机端口，不是 gRPC 端口加 1）。
func testConfig(t *testing.T, workers [][2]string, args ...string) config {
	t.Helper()
	var addrs []string
	for _, w := range workers {
		addrs = append(addrs, w[0])
	}
	cfg, err := parseFlags(append([]string{"-workers", strings.Join(addrs, ",")}, args...))
	if err != nil {
		t.Fatal(err)
	}
	for i, w := range workers {
		cfg.debugAddrs[i] = w[1]
	}
	return cfg
}

func TestRunTwoWorkers(t *testing.T) {
	a, da := startWorker(t)
	b, db := startWorker(t)
	cfg := testConfig(t, [][2]string{{a, da}, {b, db}},
		"-keys", "1000", "-sdks", "2", "-interval", "100ms", "-batch", "100",
		"-rates", "20000,0", "-warmup", "200ms", "-step", "500ms")
	report, err := run(context.Background(), cfg, func(string) {})
	if err != nil {
		t.Fatalf("run: %v\n%s", err, report)
	}
	for _, want := range []string{"Worker 1：版本 `test`", "Worker 2 处理", "| 2.0 万 |", "| 不限速 |"} {
		if !strings.Contains(report, want) {
			t.Errorf("report misses %q:\n%s", want, report)
		}
	}
	if strings.Contains(report, "注意") {
		t.Errorf("unexpected note:\n%s", report)
	}
}

func TestMeasureStepSplitsLoad(t *testing.T) {
	a, da := startWorker(t)
	b, db := startWorker(t)
	cfg := testConfig(t, [][2]string{{a, da}, {b, db}},
		"-keys", "2000", "-sdks", "2", "-interval", "100ms", "-warmup", "100ms", "-step", "500ms")
	ctx := context.Background()
	l, err := newLoad(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer l.close()
	nodes := []*node{{addr: a, debugURL: "http://" + da + "/debug/stats"}, {addr: b, debugURL: "http://" + db + "/debug/stats"}}
	s, err := measureStep(ctx, &http.Client{Timeout: time.Second}, nodes, l, 10_000, cfg)
	if err != nil {
		t.Fatal(err)
	}
	// 10000 条/秒统计 0.5 秒：大约 5000 条，两个 Worker 各一部分，加起来和发出的一致。
	if s.sent < 3000 || s.sent > 7000 {
		t.Fatalf("sent %d in %s, want about 5000", s.sent, s.elapsed)
	}
	var total uint64
	for i, n := range s.nodes {
		if n.reported == 0 || float64(n.counted) < float64(n.reported)*0.9 {
			t.Fatalf("worker %d: %+v", i+1, n)
		}
		total += n.reported
	}
	if diff := int64(total) - int64(s.sent); diff < -2000 || diff > 2000 {
		t.Fatalf("workers processed %d, sent %d", total, s.sent)
	}
}

func TestParseFlags(t *testing.T) {
	if _, err := parseFlags(nil); err == nil {
		t.Fatal("missing -workers accepted")
	}
	if _, err := parseFlags([]string{"-workers", "nohost"}); err == nil {
		t.Fatal("address without port accepted")
	}
	if _, err := parseFlags([]string{"-workers", "127.0.0.1:7700", "-rates", "1000,x"}); err == nil {
		t.Fatal("bad rate accepted")
	}
	c, err := parseFlags([]string{"-workers", " 127.0.0.1:7700, ,127.0.0.1:7710 "})
	if err != nil {
		t.Fatal(err)
	}
	if len(c.workers) != 2 || len(c.rates) != 5 || c.rates[4] != 0 {
		t.Fatalf("config = %+v", c)
	}
	if c.debugAddrs[1] != "127.0.0.1:7711" {
		t.Fatalf("debug addrs = %v", c.debugAddrs)
	}
}

// TestRunReclaim 检查 -reclaim：停止施压后窗口滑空、被回收，报告里有施压前后的窗口数和堆。
func TestRunReclaim(t *testing.T) {
	a, da := startWorker(t, 100*time.Millisecond)
	cfg := testConfig(t, [][2]string{{a, da}},
		"-keys", "2000", "-sdks", "1", "-interval", "100ms", "-batch", "500",
		"-rates", "20000", "-warmup", "0s", "-step", "500ms", "-reclaim", "2500ms")
	report, err := run(context.Background(), cfg, func(string) {})
	if err != nil {
		t.Fatalf("run: %v\n%s", err, report)
	}
	if !strings.Contains(report, "### 停止施压之后") {
		t.Fatalf("no reclaim section:\n%s", report)
	}
	// 施压前 0 个窗口；停止时约 2000 个；窗口长 1 秒，回收间隔 100ms，观察结束时应该清空。
	row := report[strings.Index(report, "| 1 | 0 / "):]
	row = row[:strings.Index(row, "\n")]
	cells := strings.Split(row, "|")
	if len(cells) < 9 || !strings.HasPrefix(strings.TrimSpace(cells[4]), "0 / ") || strings.Contains(cells[5], "没有") {
		t.Fatalf("reclaim row = %q, want windows back to 0 within the observation", row)
	}
	if n, _ := strconv.Atoi(strings.Fields(cells[3])[0]); n < 1000 {
		t.Fatalf("windows when stopped = %d, want about 2000: %q", n, row)
	}
}

func TestParseHeapAlloc(t *testing.T) {
	n, err := parseHeapAlloc(strings.NewReader("heap profile: 1: 2 [3: 4] @ heap/1048576\n# runtime.MemStats\n# Alloc = 123\n# HeapAlloc = 4567\n"))
	if err != nil || n != 4567 {
		t.Fatalf("parseHeapAlloc = %d, %v", n, err)
	}
	if _, err := parseHeapAlloc(strings.NewReader("nothing")); err == nil {
		t.Fatal("missing HeapAlloc accepted")
	}
}
