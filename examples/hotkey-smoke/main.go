// Command hotkey-smoke 以固定速率访问一个 key，测量它多久之后被判为热 key。
//
// 先启动 Worker，再运行：
//
//	go run ./cmd/worker -rules examples/rules.json
//	go -C examples run ./hotkey-smoke -worker 127.0.0.1:7700 -key item:42 -rate 5000
//
// 判热用时 = 达到规则阈值所需的时间 + 最多一个上报周期（默认 500ms）+ 推送耗时。
// 以阈值 500 次/秒、速率 5000 次/秒为例，预期在 100～600ms 之间。
package main

import (
	"flag"
	"log/slog"
	"os"
	"time"

	"github.com/ctyuet/guanlan"
)

func main() {
	addr := flag.String("worker", "127.0.0.1:7700", "Worker 地址")
	app := flag.String("app", "demo", "应用名，需要和规则里的 app 一致")
	key := flag.String("key", "item:42", "要访问的 key，需要匹配某条规则的前缀")
	rate := flag.Int("rate", 5000, "每秒访问次数")
	timeout := flag.Duration("timeout", 5*time.Second, "等待判热的最长时间")
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	c, err := guanlan.NewClient(guanlan.WithApp(*app), guanlan.WithWorkers(*addr), guanlan.WithLogger(logger))
	if err != nil {
		logger.Error("create client", "err", err)
		os.Exit(1)
	}
	defer c.Close()

	// 先等连接建好，否则最开始的计数会因为还没连上而被丢弃，测出来的时间偏长。
	time.Sleep(time.Second)

	const tick = time.Millisecond
	perTick := max(*rate/1000, 1)
	t := time.NewTicker(tick)
	defer t.Stop()

	start := time.Now()
	deadline := start.Add(*timeout)
	sent := 0
	for range t.C {
		if c.IsHot(*key) {
			logger.Info("key is hot", "key", *key, "after", time.Since(start).Round(time.Millisecond), "reports_sent", sent)
			return
		}
		if time.Now().After(deadline) {
			logger.Error("key did not become hot", "key", *key, "timeout", *timeout, "reports_sent", sent)
			c.Close()
			os.Exit(1)
		}
		for range perTick {
			c.Report(*key)
		}
		sent += perTick
	}
}
