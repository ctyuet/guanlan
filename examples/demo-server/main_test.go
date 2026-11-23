package main

import (
	"context"
	"net"
	"strings"
	"testing"
	"time"
)

// TestRunFailsFastWithoutRedis：Redis 不可用时 run 在启动阶段就返回错误，不会带着坏掉的 Redis 开始服务。
func TestRunFailsFastWithoutRedis(t *testing.T) {
	// 一个接受连接后立刻关闭的“Redis”：客户端马上读到连接断开，不用等连接超时。
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { lis.Close() })
	go func() {
		for {
			c, err := lis.Accept()
			if err != nil {
				return
			}
			c.Close()
		}
	}()

	cfg, err := parseFlags([]string{"-redis", lis.Addr().String(), "-guanlan", "off", "-addr", "127.0.0.1:0", "-debug-addr", ""})
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	err = run(context.Background(), discardLogger, cfg)
	if err == nil || !strings.Contains(err.Error(), "connect redis") {
		t.Fatalf("run = %v, want a redis connection error", err)
	}
	if took := time.Since(start); took > 4*time.Second {
		t.Fatalf("run took %v to give up on redis, want under the 3s ping timeout", took)
	}
}
