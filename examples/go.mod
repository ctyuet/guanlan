// 示例程序单独成一个模块，让 SDK 的 go.mod 只包含 SDK 自己需要的依赖：
// 演示服务用到的 Redis 客户端等不会出现在引用观澜的项目的依赖里。
module github.com/ctyuet/guanlan/examples

go 1.25.5

require (
	github.com/ctyuet/guanlan v0.0.0-00010101000000-000000000000
	github.com/redis/go-redis/v9 v9.22.0
	go.uber.org/goleak v1.3.0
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

// 始终使用同一仓库里的 SDK 源码。
replace github.com/ctyuet/guanlan => ../
