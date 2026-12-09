package main

import (
	"context"
	"net"
	"strings"
	"testing"

	guanlanpb "github.com/ctyuet/guanlan/api/proto"
	"github.com/ctyuet/guanlan/internal/registry"
	"github.com/ctyuet/guanlan/internal/worker"
	"google.golang.org/grpc"
)

// startWorker 在进程内起一个真实的 Worker，返回 gRPC 地址。
func startWorker(t *testing.T) string {
	t.Helper()
	det := worker.NewDetector([]registry.Rule{{App: "demo", Prefix: "item:", WindowMs: 1000, Threshold: 1 << 30, HotTTLMs: 60000, ValueTTLMs: 10000}}, nil)
	srv := worker.NewServer(worker.Config{Handler: det})
	det.SetBroadcast(srv.Broadcast)
	gs := grpc.NewServer(worker.ServerOptions()...)
	guanlanpb.RegisterGuanlanServer(gs, srv)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go gs.Serve(lis)
	t.Cleanup(func() {
		gs.Stop()
		srv.Close()
	})
	return lis.Addr().String()
}

func TestRunTwoWorkers(t *testing.T) {
	a, b := startWorker(t), startWorker(t)
	cfg, err := parseFlags([]string{"-workers", a + "," + b, "-instances", "3", "-runs", "20", "-interval", "1ms",
		"-rates", "0,20000", "-keys", "1000", "-warmup", "200ms"})
	if err != nil {
		t.Fatal(err)
	}
	report, err := run(context.Background(), cfg, func(string) {})
	if err != nil {
		t.Fatalf("run: %v\n%s", err, report)
	}
	for _, want := range []string{"2 个 Worker", "3 个 SDK 实例", "| 不上报 |", "| 2.0 万 |", "| 0 / 60 |"} {
		if !strings.Contains(report, want) {
			t.Errorf("report misses %q:\n%s", want, report)
		}
	}
	if strings.Contains(report, "注意") {
		t.Errorf("unexpected note:\n%s", report)
	}
}

func TestParseFlags(t *testing.T) {
	for _, args := range [][]string{
		{},
		{"-workers", "w:1", "-instances", "1"},
		{"-workers", "w:1", "-prefix", "item"},
		{"-workers", "w:1", "-rates", "1,x"},
		{"-workers", "w:1", "-runs", "0"},
	} {
		if _, err := parseFlags(args); err == nil {
			t.Errorf("parseFlags(%q) succeeded", args)
		}
	}
	cfg, err := parseFlags([]string{"-workers", " w:1 , w:2 "})
	if err != nil || len(cfg.workers) != 2 || cfg.workers[1] != "w:2" || len(cfg.rates) != 3 {
		t.Fatalf("parseFlags = %+v, %v", cfg, err)
	}
}
