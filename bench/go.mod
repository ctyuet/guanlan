// 压测器单独成一个模块，它的依赖（Redis 客户端等）不进 SDK 的 go.mod。
// 端到端压测器（本目录）只通过 HTTP 和 Redis 协议与 Worker、demo-server 交互，不引用观澜的代码；
// Worker 吞吐压测器（worker/）要冒充 SDK，所以引用了协议和一致性哈希的代码；
// 失效广播压测器（invalidate/）直接使用 SDK。
module github.com/ctyuet/guanlan/bench

go 1.25.5

require (
	github.com/ctyuet/guanlan v0.0.0-00010101000000-000000000000
	github.com/redis/go-redis/v9 v9.22.0
	google.golang.org/grpc v1.84.0
)

require (
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	go.uber.org/atomic v1.11.0 // indirect
	golang.org/x/net v0.57.0 // indirect
	golang.org/x/sync v0.22.0 // indirect
	golang.org/x/sys v0.47.0 // indirect
	golang.org/x/text v0.40.0 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20260706201446-f0a921348800 // indirect
	google.golang.org/protobuf v1.36.12 // indirect
)

replace github.com/ctyuet/guanlan => ../
