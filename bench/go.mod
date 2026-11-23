// 压测器单独成一个模块，它的依赖（Redis 客户端等）不进 SDK 的 go.mod。
// 它只通过 HTTP 和 Redis 协议与 Worker、demo-server 交互，不引用观澜的代码。
module github.com/ctyuet/guanlan/bench

go 1.25.5

require github.com/redis/go-redis/v9 v9.22.0

require (
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	go.uber.org/atomic v1.11.0 // indirect
	golang.org/x/sys v0.30.0 // indirect
)
