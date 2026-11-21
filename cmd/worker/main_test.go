package main

import (
	"context"
	"log/slog"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	guanlanpb "github.com/ctyuet/guanlan/api/proto"
)

// TestShutdownWithOpenStreams 验证有双向流存在时，Worker 能在远小于超时时间内关闭。
// 只调用 GracefulStop 的话，双向流不会自己结束，这里会一直等到 shutdownTimeout。
func TestShutdownWithOpenStreams(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	const shutdownTimeout = 5 * time.Second
	runErr := make(chan error, 1)
	go func() { runErr <- run(ctx, slog.New(slog.DiscardHandler), lis, nil, shutdownTimeout) }()

	cc, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer cc.Close()
	streamCtx, cancelStream := context.WithCancel(context.Background())
	defer cancelStream()
	stream, err := guanlanpb.NewGuanlanClient(cc).Channel(streamCtx, grpc.WaitForReady(true))
	if err != nil {
		t.Fatal(err)
	}
	hello := &guanlanpb.ClientMessage{Body: &guanlanpb.ClientMessage_Hello{Hello: &guanlanpb.Hello{App: "demo", InstanceId: "i1"}}}
	if err := stream.Send(hello); err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond) // 让 Worker 登记这条连接

	start := time.Now()
	stop()
	select {
	case err := <-runErr:
		if err != nil {
			t.Fatalf("run returned %v", err)
		}
	case <-time.After(shutdownTimeout):
		t.Fatal("worker did not stop before the shutdown timeout")
	}
	if took := time.Since(start); took > time.Second {
		t.Fatalf("shutdown took %v, want well under %v", took, shutdownTimeout)
	}
	if _, err := stream.Recv(); status.Code(err) != codes.Unavailable {
		t.Fatalf("stream ended with %v, want Unavailable", err)
	}
}
