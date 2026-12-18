# 观澜（Guanlan）

[![CI](https://github.com/ctyuet/guanlan/actions/workflows/ci.yml/badge.svg)](https://github.com/ctyuet/guanlan/actions/workflows/ci.yml)

Go 语言的热点 key 探测与本地缓存中间件：实时发现突然变热的 key，把它们缓存在业务进程本地，挡住打向单个 Redis 分片的流量。

Redis 集群按 key 分片，同一个 key 的请求总是落在同一个节点上。一件爆款商品、一条热搜，就能把某一个分片打满，加机器也分摊不了。观澜让每个业务实例把访问计数批量上报给 Worker，Worker 汇总所有实例的计数、按滑动窗口判热，再把热 key 推送回所有实例；之后这些 key 由各实例的本地缓存直接返回。

## 压测结论

| 场景 | 结果 |
|---|---|
| Redis 请求量：1 万个 id，Zipf 分布（s=1.1），3000 次/秒，判热阈值 30 次/秒（总流量的 1%），开关观澜对照 | **下降 47.0%**。按 Zipf 公式，应该被判热的 key 占流量 41.7%；实测本地缓存承担了 47.6% 的读取 |
| 接口延迟（同上） | P50 降低 65.8%，P99 降低 18.6% |
| 判热延迟：冷门 key 突然以 5000 次/秒访问，测 100 次 | P50 256 ms，P99 480 ms。几毫秒就达到阈值（30 次），主要时间花在等下一次上报（每 500 ms 一次） |
| 缓存满时出现新热点：50 个位置被刚过阈值的 key 占满，一个 key 暴涨 | 判热后 **7.5～9.4 ms** 进入本地缓存；“满了一律拒绝”的做法要等 0～10 s，期间每秒 700 多次回源打到 Redis |
| 内存稳定性：每分钟换一批热点，持续 30 分钟 | 本地条目数始终不超过上限，热 key 不累积，演示服务的堆在后半段没有增长 |
| 多 Worker、多实例（v0.3）：2 个 Worker 由 etcd 发现，3 个演示服务轮流接收请求，其余同第一行 | Redis 请求量**下降 47.6%**，和单 Worker、单实例一致 |
| Worker 故障（v0.3）：压测中途对其中一个 Worker 执行 `docker stop` / `docker kill`，各 5 次 | **0 个请求失败**；优雅下线 0.58 s 被所有实例摘除，意外宕机 4.7 s（等租约过期），都含约 0.5 s 的命令开销；拉起后 1 s 内重新加入 |
| Worker 吞吐（v0.3）：模拟 SDK 直接上报，每个 Worker 限 1 个核 | 单个 Worker 每秒处理约 190 万条上报；2 个是 1 个的 1.76 倍，没到 2 倍是因为宿主机忙的核越多单核越慢，对照实验见 benchmark.md |
| 失效广播（v0.4）：2 个 Worker、3 个实例，一个实例更新数据后调用 `Invalidate` | 其他实例 P50 0.78 ms、P99 1.4 ms 删除本地副本；每个实例每秒上报 40 万次时 P99 约 40 ms；3 遍都没有丢失通知 |
| 降级（v0.4）：压测中依次停 etcd、kill 全部 Worker、冻结一个 Worker，各 20 s，3 遍 | **0 个请求失败**，延迟不变；etcd 停止时节点列表不变；恢复后 0.6～2.0 s 全部重新连上（含约 0.5 s 的命令开销） |
| 多节点（v0.4）：8 个 Worker，扩容、逐个滚动重启、同时 kill 3 个再拉起 | 11 步全部收敛，约 18.5 万个请求 **0 失败**；滚动重启时 0.6～0.7 s 被所有实例摘除 |
| 判热防抖动（v0.4）：20 个 key 的访问速率在阈值的 120% 和 70% 之间交替 | 本地承担的读取从 70.4% 升到 **99.6%**，Redis 命令/秒从 144 降到 2；不防抖动时每个 key 每个周期都要到期、重新判热一次 |
| Worker 内存（v0.4）：100 万个 key 上报后停止 | 窗口全部回收，Worker 的堆（GC 之后）从约 325 MB 回到 1.4～3.0 MB |

所有数字都在一台开发机上测得。v0.2：Worker、演示服务和压测器跑在开发机上，Redis 跑在本机的虚拟机里（2 个 vCPU）；v0.3、v0.4：Redis、etcd 和 Worker 用 docker compose 跑在虚拟机里（6 个 vCPU，每个 Worker 独占 1 个；多节点验证时另外 6 个 Worker 不绑核），演示服务和端到端压测器在开发机上，Worker 吞吐和失效广播压测器在虚拟机里。比例比绝对值更有意义；延迟受环境影响较大，P50 的降幅比热 key 的流量占比大，推测有一部分来自 Redis 压力减轻后自己变快。测法、原始报告和逐条解读见 [docs/benchmark.md](docs/benchmark.md)。

## 工作原理

```mermaid
flowchart LR
    subgraph app["业务实例 × N"]
        sdk["观澜 SDK<br/>访问计数 · 热 key 集合 · 本地缓存"]
    end
    w["Worker<br/>滑动窗口判热"]
    src[("Redis / DB")]
    sdk -- "① 每 500 ms 批量上报计数" --> w
    w -- "② 推送热 key" --> sdk
    sdk -- "③ 非热 key，或本地没有时回源" --> src
```

1. 业务通过 `GetOrLoad` 读取数据。SDK 先在内存里给这个 key 计数，不访问网络，开销几十纳秒。
2. 后台协程每 500 ms 把计数批量上报给 Worker；key 按一致性哈希分配到 Worker，所有实例对同一个 key 选中同一个节点。
3. Worker 用滑动窗口汇总所有实例的计数，达到规则阈值就判热，推送给同一应用的所有实例。之后热度只要不低于续期阈值（默认是判热阈值的一半）就续期，热度在阈值附近起伏的 key 不会反复进出；热度消退后到期移除。
4. 热 key 由本地缓存返回。本地值有独立的有效期（`value_ttl`），到期后经 singleflight 回源一次，同一时刻同一个 key 只有一个请求回源。非热 key 直接回源，不占本地内存。
5. 本地缓存有容量上限。满了以后按热度采样淘汰：新 key 的热度至少是被淘汰者的两倍才替换，突然暴涨的 key 几毫秒内就能进来。

设计细节、一致性模型和取舍见 [docs/design.md](docs/design.md)。

## 快速开始

需要 Go 1.25.5 或更高版本。演示服务和压测器还需要一个 Redis，可以用 Docker 起一个：

```bash
docker run -d --name guanlan-redis -p 6379:6379 redis:7-alpine
```

### 1. 启动 Worker

```bash
go run ./cmd/worker -rules examples/rules.json
```

[examples/rules.json](examples/rules.json) 里只有一条规则：应用 `demo` 下前缀为 `item:` 的 key，1 秒内被访问 500 次就判热，热 key 状态有效 60 秒，本地值有效 10 秒；判热之后，1 秒内还有 250 次就续期（`renew_threshold`，省略时取判热阈值的一半）。没有匹配任何规则的 key 不参与统计。

### 2. 在代码里使用

```go
client, err := guanlan.NewClient(
	guanlan.WithApp("demo"),
	guanlan.WithWorkers("127.0.0.1:7700"),
)
if err != nil {
	return err
}
defer client.Close()

// 每种需要缓存的数据建一个 Cache，共用同一个 Client。命名空间作为 key 的前缀（item:42），规则按前缀匹配。
items := guanlan.NewCache[Item](client, "item", guanlan.WithCapacity(5000))

item, err := items.GetOrLoad(ctx, "42", func(ctx context.Context) (Item, error) {
	return loadFromRedisOrDB(ctx, 42) // 原有的读取逻辑
})

items.Invalidate("42") // 数据更新之后调用：删除本实例的本地副本，并经 Worker 广播给其他实例
```

从 `GetOrLoad` 拿到的值被所有调用方共享，只能读。需要自己控制缓存逻辑时，可以只用 `client.Report(key)` 和 `client.IsHot(key)`。`client.Stats()` 返回上报、命中、回源、淘汰等计数，以及到每个 Worker 的连接状态：连不上多久了、因此有多少 key 没有上报。

部署多个 Worker 时，用 etcd 发现它们：把 `WithWorkers` 换成 `guanlan.WithDiscovery(etcd.NewDiscovery(etcdCli))`（`github.com/ctyuet/guanlan/etcd`），Worker 启动时加 `-etcd` 参数注册自己。Worker 增减时 SDK 自动重建哈希环，不需要重启业务服务。

规则也可以放在 etcd 里：Worker 把 `-rules` 换成 `-rules-from-etcd`，每个应用的规则是一个 key，改了立即生效，不用重启 Worker：

```bash
etcdctl put /guanlan/rules/demo '[{"prefix":"item:","window_ms":1000,"threshold":500,"hot_ttl_ms":60000,"value_ttl_ms":10000}]'
```

### 3. 看效果

猛打一个 key，看它多久被判热：

```bash
go -C examples run ./hotkey-smoke -key item:42 -rate 5000
```

演示服务：一个商品详情接口，读取依次经过本地缓存、Redis、模拟数据库，`-guanlan off` 是关闭观澜的对照组：

```bash
go -C examples run ./demo-server -redis 127.0.0.1:6379 -worker 127.0.0.1:7700
curl http://127.0.0.1:8080/item/42
curl http://127.0.0.1:8081/debug/stats   # 各层承担的读取次数、SDK 计数
```

压测器会自己编译并启动 Worker 和演示服务，按固定速率施加流量，输出 markdown 报告。下面是缩短时长的快速版，正式测量的参数见 [docs/benchmark.md](docs/benchmark.md)：

```bash
go -C bench run . -redis 127.0.0.1:6379 -scenario compare -runs 1 -warmup 10s -duration 20s
```

压测器会删除演示服务写进 Redis 的数据（只删 `guanlan-demo:item:*`），并检查测量期间有没有别的客户端在访问这个 Redis。有失败或丢弃请求的组会标为作废、不计入汇总；单机环境偶尔会有一组因为短暂的停顿作废，重跑即可。`examples/` 和 `bench/` 是单独的 Go 模块，所以用 `go -C` 运行。

## 当前状态

v0.4，一致性、集中配置与降级：数据更新后经 Worker 广播失效通知，判热规则放在 etcd 里集中管理，etcd 或 Worker 出故障时不影响业务读取。部署说明见 [deploy/worker](deploy/worker/README.md)。

- **已实现：** 访问计数聚合与批量上报、一致性哈希路由、滑动窗口判热、推送与续期、判热防抖动、新连接全量下发、断线重连；本地缓存（容量上限、值的独立有效期、按热度采样淘汰、过期清理）、`GetOrLoad` 与 singleflight；失效广播与禁写窗口；etcd 服务发现（`WithDiscovery` 加 `etcd` 子包）、Worker 注册与续约前自检、优雅下线；etcd 里的判热规则；etcd、Worker 故障时的降级，以及 Worker 不可达的统计；Worker 回收空闲窗口；`Stats()`、事件钩子、Worker 调试接口；演示服务、端到端压测器、Worker 吞吐压测器和失效广播压测器。
- **还没做：** 性能优化（v0.5）；判热召回率与误判率的测量；按字节限制本地缓存容量；Prometheus 指标（v1.0）。完整列表见 [design.md 第 8 节](docs/design.md#8-实现状态)。
- **适用范围：** 能容忍秒级不一致的读多写少数据，例如商品详情、文章内容、配置。`Invalidate` 能把不一致缩短到毫秒级，但它是尽力而为的，丢了就要等本地值到期（`value_ttl`）。库存、余额这类必须强一致的数据不要放进本地缓存。

## 开发

```bash
make test   # go test -race，覆盖 SDK、examples、bench 三个模块；-race 需要 gcc（Windows 上用 MinGW-w64）
make vet
make proto  # 修改 api/proto/guanlan.proto 之后重新生成代码，需要 protoc
make build-linux  # 交叉编译 Linux 版 Worker 到 dist/，版本号（git describe）写进程序
```

`etcd/` 子包的测试要连真实的 etcd：设置环境变量 `GUANLAN_ETCD`（例如 `127.0.0.1:2379`，多个地址用逗号分隔）后才会运行，没有设置时跳过。测试只读写 `/guanlan-test/` 下的 key，结束时删除。

## 致谢

观澜是我一边学一边做出来的。热 key 怎么发现、发现之后怎么挡住流量，这些问题早有前辈认真想过，观澜的很多设计都受到了他们的启发。下面这些项目，有的给了我思路，有的直接撑起了观澜的地基，在这里认真地向前辈们说一声谢谢 (｡•ᴗ•｡)♡

* [jd-platform-opensource / hotkey](https://gitee.com/jd-platform-opensource/hotkey)
* [sohutv / hotcaffeine](https://github.com/sohutv/hotcaffeine)
* [redis / redis](https://github.com/redis/redis)
* [grpc / grpc-go](https://github.com/grpc/grpc-go)
* [protocolbuffers / protobuf-go](https://github.com/protocolbuffers/protobuf-go)
* [golang / sync](https://github.com/golang/sync)
* [redis / go-redis](https://github.com/redis/go-redis)
* [uber-go / goleak](https://github.com/uber-go/goleak)

观澜还很稚嫩，有想得不周全的地方，欢迎大家指出来。如果有一天它也能帮到谁，那这份源自开源的善意，便有了新的回响 ✨

## 许可证

[MIT](LICENSE)

## 点个 ⭐ 吧 ٩(◕‿◕｡)۶

如果观澜帮到了你，或者你觉得这个小东西还挺好玩，请顺手点个 ⭐ 吧～ 每一颗 ⭐ 都是作者继续折腾下去的动力！

发现了 bug、有奇思妙想，或者只是想聊聊热 key，都欢迎来 Issue 里坐坐 (●'◡'●)
