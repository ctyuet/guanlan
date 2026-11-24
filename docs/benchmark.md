# Guanlan（观澜）性能数据

本文档记录观澜的性能测量方法和各版本的数据。所有数字都来自同一台开发机，只有在同一环境、同一次测量里互相比较才有意义；换一台机器，绝对值会变。

## 测量规范

**微基准**（SDK 和 Worker 内部操作的单次开销，不含网络）：

- 命令：`go test -run '^$' -bench . -benchmem -count=5`，每项跑 5 遍，取中位数，同时给出最小值和最大值。
- 每组数据注明对应的 commit、机器配置和 Go 版本。
- 优化前后的对比必须在同一台机器上、紧挨着测量。

**端到端压测**（`bench/`，v0.2 起）：

- 拓扑：压测器、demo-server、Worker 跑在开发机上；Redis 跑在同一台机器上的虚拟机里，demo-server 直接连虚拟机的内网地址。压测器从仓库源码编译 Worker 和 demo-server，每组都启动新进程。
- 流量：1 万个 id，按 Zipf 分布（s=1.1）访问，id 越小越热；按固定速率发送（开环，不等上一个请求返回）；随机种子固定，同样的参数产生同样的请求序列。
- 对照：每组预热 30 秒后统计 60 秒；共 3 轮，每轮开、关观澜各一组，轮与轮之间交换先后，结果取中位数。每组开始前删除 demo-server 写进 Redis 的数据，各组从同样的状态开始。
- Redis 请求量：统计窗口前后各读一次 `INFO stats` 的 `total_commands_processed`，相减并扣掉压测器自己的命令；再和 demo-server 的分层计数（每次回源一个 GET，查了 DB 的再加一个 SET）交叉核对。
- 延迟：压测器记录每个请求从发出到收到响应的耗时。Windows 上 Go 自带的时钟每 0.5～1 毫秒才前进一次，量不出亚毫秒的请求，所以改用 QueryPerformanceCounter（实测分辨率约 0.3 微秒）。
- 作废规则：有失败或丢弃（压测器没跟上设定速率）的组，以及计数核对差值过大（超过 50 条且超过总数的 1%）的组作废，不计入中位数。
- 判热延迟：在 3000 次/秒的后台流量之上，从最冷的 10% 的 id 里挑一个，以 5000 次/秒突发访问，计时从第一个请求发出到 demo-server 的 SDK 收到判热推送（取自它的事件记录）；所有进程在同一台机器上，共用一个时钟。换 20 个 id 重复。
- 测量期间不运行其他访问这个 Redis 的程序；压测器在每组开始前观察 2 秒，发现其他客户端的命令就中止。
- 只比较同一次测量里的开、关两组。绝对值受机器和虚拟机配置影响，比例更稳定。

## 测量环境

| 项目 | 值 |
|---|---|
| CPU | AMD Ryzen 7 5800H，8 核 16 线程 |
| 系统 | Windows |
| Go | 1.25.5，`GOMAXPROCS=16`（默认值） |
| 说明 | 频率没有固定，不同时间测得的数字会有小幅波动 |
| 端到端：Redis | 7.4.11（Docker，默认配置，开启 RDB 自动保存），运行在本机的虚拟机里，2 个 vCPU；空闲时开发机到它的往返约 0.6 ms |
| 端到端：计时 | QueryPerformanceCounter |

## v0.1 基线

commit `004260c`。这是 `Report` 第一版实现的数据，作为 v0.5 性能优化的起点。

| 基准 | 场景 | ns/op（中位数） | 范围 | B/op | allocs/op |
|---|---|---|---|---|---|
| `BenchmarkReport` | 16 个协程并发上报同一个 key：热点场景，所有协程竞争同一个分片的锁 | 54.3 | 53.5–55.5 | 0 | 0 |
| `BenchmarkReportManyKeys` | 16 个协程并发上报 1024 个 key（均匀访问），竞争分散到 64 个分片 | 15.6 | 15.0–16.3 | 0 | 0 |
| `BenchmarkGet`（hashring） | 在 3 个节点的环上查找 key 的归属 | 44.8 | 44.2–45.1 | 0 | 0 |

**解读**

- 业务热路径上的 `Report` 没有内存分配，单次开销在几十纳秒的量级。
- 热点 key 比分散访问慢约 3.5 倍：同一个 key 总是落在同一个分片上，16 个协程争同一把锁。热点正是观澜要处理的场景，所以这是 v0.5 的重点优化对象，改动之前先用 pprof 确认瓶颈。
- 哈希环查找只在后台上报协程里调用，每个上报周期对每个不同的 key 查一次，不在业务路径上。

**复现**

```bash
git checkout 004260c
go test -run '^$' -bench . -benchmem -count=5 ./ ./internal/hashring/
```

**原始输出**

```
goos: windows
goarch: amd64
pkg: github.com/ctyuet/guanlan
cpu: AMD Ryzen 7 5800H with Radeon Graphics
BenchmarkReport-16            	22111093	        54.28 ns/op	       0 B/op	       0 allocs/op
BenchmarkReport-16            	22451391	        54.27 ns/op	       0 B/op	       0 allocs/op
BenchmarkReport-16            	22063851	        55.49 ns/op	       0 B/op	       0 allocs/op
BenchmarkReport-16            	22002925	        54.55 ns/op	       0 B/op	       0 allocs/op
BenchmarkReport-16            	22231608	        53.45 ns/op	       0 B/op	       0 allocs/op
BenchmarkReportManyKeys-16    	80087562	        15.59 ns/op	       0 B/op	       0 allocs/op
BenchmarkReportManyKeys-16    	71202672	        15.49 ns/op	       0 B/op	       0 allocs/op
BenchmarkReportManyKeys-16    	75748489	        16.05 ns/op	       0 B/op	       0 allocs/op
BenchmarkReportManyKeys-16    	80252527	        16.29 ns/op	       0 B/op	       0 allocs/op
BenchmarkReportManyKeys-16    	79200079	        15.04 ns/op	       0 B/op	       0 allocs/op
pkg: github.com/ctyuet/guanlan/internal/hashring
BenchmarkGet-16    	26250393	        44.46 ns/op	       0 B/op	       0 allocs/op
BenchmarkGet-16    	26852004	        44.78 ns/op	       0 B/op	       0 allocs/op
BenchmarkGet-16    	32494258	        45.08 ns/op	       0 B/op	       0 allocs/op
BenchmarkGet-16    	29904603	        45.00 ns/op	       0 B/op	       0 allocs/op
BenchmarkGet-16    	24785911	        44.21 ns/op	       0 B/op	       0 allocs/op
```

## v0.1 完成：判热链路

commit `a0e3c01`。

### 判热延迟（初步）

规则 `item:`：窗口 1 秒，阈值 500。从开始猛打一个 key，到 SDK 的 `IsHot` 返回 true 的时间。

| 测法 | 样本 | 结果 |
|---|---|---|
| 自动测试 `TestHotKeyDetectedWithinOneSecond`（内存连接，约 5 万次/秒） | 1 次 | 491 ms |
| `examples/hotkey-smoke`，真实 TCP，Worker 在同一台机器上，5000 次/秒 | 5 个 key | 501–502 ms |

**解读**

- 判热延迟 = 达到阈值所需的时间 + 等下一次上报（0～500ms）+ 推送。以 5000 次/秒、阈值 500 为例，达到阈值只要约 100ms，推送不到 1ms，大头是等上报周期。
- 这组结果都在 500ms 左右，接近最坏情况：`hotkey-smoke` 在创建 Client 之后正好等 1 秒才开始访问，起点总是刚好落在一次上报之后，每次都要等满一个周期。
- 没有匹配规则的 key（`user:1`）上报了 9950 次，没有被判热。
- 这只是初步数据。v0.2 用压测工具换 20 个 key、随机起点重复测量，按 P50 / P99 报告。

### 微基准

| 基准 | 场景 | 中位数 | 范围 | B/op | allocs/op |
|---|---|---|---|---|---|
| `BenchmarkIsHot` | 16 个协程并发查询同一个热 key | 30.1 ns/op | 29.6–30.2 | 0 | 0 |
| `BenchmarkAdd`（window） | 单协程，滑动窗口记一次访问 | 21.8 ns/op | 18.1–22.4 | 0 | 0 |
| `BenchmarkDetectorOnReport`（worker） | 单协程，每次处理一批 1000 个 key 的上报 | 73.6 ns/key | 62.6–75.4 | 16–19（每批） | 0 |
| `BenchmarkDetectorOnReportParallel`（worker） | 16 个协程并发上报同一批 1000 个 key | 18.0 ns/key | 17.4–18.2 | 4（每批） | 0 |

**解读**

- `IsHot` 在业务热路径上，30ns 左右、没有分配，主要开销是读锁和取当前时间。
- Worker 的判热计算：单协程每秒约 1360 万个 key，16 个协程并发约 5500 万个 key。规则阈值设得极高，测的是计数、记入窗口的稳态开销，不含判热推送。
- 这个数字只包括判热计算，不含 gRPC 接收和 protobuf 解码，所以不是 Worker 的实际吞吐，也不能和京东 hotkey、HotCaffeine 公布的端到端数字比较。Worker 的实际吞吐在 v0.3 用专门的压测器测量。

### 同一次测量里的复测

这次顺带重跑了基线里的三项：`BenchmarkReport` 72.1 ns/op、`BenchmarkReportManyKeys` 17.9 ns/op、`BenchmarkGet` 55.2 ns/op，都比基线慢，可这三段代码从基线到现在都没有改过。

为了排除代码退步，在同一次测量里把基线 commit `004260c` 和当时的代码（即 `a0e3c01`）交替各跑两轮：

| | `BenchmarkReport` | `BenchmarkReportManyKeys` |
|---|---|---|
| 基线 `004260c` | 57.4–69.4 ns/op | 17.3–18.0 ns/op |
| `a0e3c01` | 59.0–68.6 ns/op | 17.6–20.0 ns/op |

两边一致，差异来自机器状态（CPU 频率没有固定，测量之前又连续跑了很久的测试）。这也是测量规范要求“优化前后的对比必须紧挨着测量”的原因：不同时间测得的数字不能直接比较。

**复现**

```bash
git checkout a0e3c01
go test -run '^$' -bench . -benchmem -count=5 ./ ./internal/window/ ./internal/hashring/ ./internal/worker/
go run ./cmd/worker -rules examples/rules.json
go run ./examples/hotkey-smoke -worker 127.0.0.1:7700 -key item:42 -rate 5000
```

**原始输出**

```
goos: windows
goarch: amd64
pkg: github.com/ctyuet/guanlan
cpu: AMD Ryzen 7 5800H with Radeon Graphics
BenchmarkIsHot-16             	38236165	        30.17 ns/op	       0 B/op	       0 allocs/op
BenchmarkIsHot-16             	38898397	        30.11 ns/op	       0 B/op	       0 allocs/op
BenchmarkIsHot-16             	39973616	        30.12 ns/op	       0 B/op	       0 allocs/op
BenchmarkIsHot-16             	39743916	        29.76 ns/op	       0 B/op	       0 allocs/op
BenchmarkIsHot-16             	39520484	        29.56 ns/op	       0 B/op	       0 allocs/op
BenchmarkReport-16            	17064506	        72.31 ns/op	       0 B/op	       0 allocs/op
BenchmarkReport-16            	16611709	        71.13 ns/op	       0 B/op	       0 allocs/op
BenchmarkReport-16            	17088661	        72.26 ns/op	       0 B/op	       0 allocs/op
BenchmarkReport-16            	16635889	        71.37 ns/op	       0 B/op	       0 allocs/op
BenchmarkReport-16            	16893294	        72.14 ns/op	       0 B/op	       0 allocs/op
BenchmarkReportManyKeys-16    	65483238	        18.23 ns/op	       0 B/op	       0 allocs/op
BenchmarkReportManyKeys-16    	64722126	        17.41 ns/op	       0 B/op	       0 allocs/op
BenchmarkReportManyKeys-16    	63516595	        17.66 ns/op	       0 B/op	       0 allocs/op
BenchmarkReportManyKeys-16    	61829535	        17.90 ns/op	       0 B/op	       0 allocs/op
BenchmarkReportManyKeys-16    	66326558	        18.54 ns/op	       0 B/op	       0 allocs/op
pkg: github.com/ctyuet/guanlan/internal/window
BenchmarkAdd-16    	76557465	        18.14 ns/op	       0 B/op	       0 allocs/op
BenchmarkAdd-16    	81106288	        20.77 ns/op	       0 B/op	       0 allocs/op
BenchmarkAdd-16    	70850380	        22.38 ns/op	       0 B/op	       0 allocs/op
BenchmarkAdd-16    	56790216	        22.10 ns/op	       0 B/op	       0 allocs/op
BenchmarkAdd-16    	61522686	        21.76 ns/op	       0 B/op	       0 allocs/op
pkg: github.com/ctyuet/guanlan/internal/hashring
BenchmarkGet-16    	28823150	        48.41 ns/op	       0 B/op	       0 allocs/op
BenchmarkGet-16    	25352290	        48.49 ns/op	       0 B/op	       0 allocs/op
BenchmarkGet-16    	28717270	        55.19 ns/op	       0 B/op	       0 allocs/op
BenchmarkGet-16    	20913573	        57.91 ns/op	       0 B/op	       0 allocs/op
BenchmarkGet-16    	20528470	        57.67 ns/op	       0 B/op	       0 allocs/op
pkg: github.com/ctyuet/guanlan/internal/worker
BenchmarkDetectorOnReport-16            	   19327	     62586 ns/op	        62.59 ns/key	      16 B/op	       0 allocs/op
BenchmarkDetectorOnReport-16            	   17961	     73640 ns/op	        73.64 ns/key	      16 B/op	       0 allocs/op
BenchmarkDetectorOnReport-16            	   16056	     74484 ns/op	        74.48 ns/key	      19 B/op	       0 allocs/op
BenchmarkDetectorOnReport-16            	   16238	     72810 ns/op	        72.81 ns/key	      19 B/op	       0 allocs/op
BenchmarkDetectorOnReport-16            	   16192	     75348 ns/op	        75.35 ns/key	      19 B/op	       0 allocs/op
BenchmarkDetectorOnReportParallel-16    	   69673	     18191 ns/op	        18.19 ns/key	       4 B/op	       0 allocs/op
BenchmarkDetectorOnReportParallel-16    	   67269	     17946 ns/op	        17.95 ns/key	       4 B/op	       0 allocs/op
BenchmarkDetectorOnReportParallel-16    	   69373	     17417 ns/op	        17.42 ns/key	       4 B/op	       0 allocs/op
BenchmarkDetectorOnReportParallel-16    	   68022	     18007 ns/op	        18.01 ns/key	       4 B/op	       0 allocs/op
BenchmarkDetectorOnReportParallel-16    	   68181	     18017 ns/op	        18.02 ns/key	       4 B/op	       0 allocs/op
```

## v0.2：本地缓存的端到端效果

2026-11-23 测量。被测代码 commit `0da48a2`，压测器 commit `a9df24f`（只改了压测器自己的统计和报告，被测代码相同）。

参数：固定 3000 次/秒；规则窗口 1 秒、阈值 30 次（总流量的 1%）、hot_ttl 60 秒、value_ttl 10 秒；模拟 DB 每次查询 5 ms；本地缓存容量 1 万条。

### Redis 请求量与接口延迟

3 轮的中位数，6 组全部有效。

| 指标 | 关闭观澜 | 开启观澜 | 变化 |
|---|---|---|---|
| Redis 命令/秒 | 3039 | 1611 | **−47.0%** |
| P50 | 2.275 ms | 0.778 ms | −65.8% |
| P90 | 3.737 ms | 1.472 ms | −60.6% |
| P99 | 8.652 ms | 7.044 ms | −18.6% |
| 本地承担的读取 | – | 47.6% | |
| 热 key 本地命中率 | – | 99.85% | |

### 判热延迟

| 次数 | P50 | P90 | 最大 | 最小 | 超时 |
|---|---|---|---|---|---|
| 20 | 248 ms | 447 ms | 472 ms | 39 ms | 0 |

**解读**

- **Redis 请求量下降 47.0%。** 按 Zipf 公式，一个窗口内期望访问次数达到阈值的 id 有 11 个，占流量 41.7%；实测热 key 有 20 个。访问量在阈值附近的 id 会随机波动，偶尔一个窗口超过阈值就被判热，并保持 60 秒，所以实际的热 key 比按期望值算的多。实测本地承担了 47.6% 的读取，和 47.0% 吻合。下降比例取决于阈值和流量分布：阈值越低、分布越陡，下降越多。这里阈值取总流量的 1%，没有为了数字去调参数。
- **热 key 本地命中率 99.85%。** 没命中的主要是本地值每 10 秒一次的到期刷新（value_ttl），以及刚判热、第一次写入本地之前的读取。
- **P50 降低 65.8%，比本地承担的比例大。** 一方面将近一半的读取不再访问 Redis；另一方面，剩下仍然访问 Redis 的请求也变快了。开启观澜时 P90 落在访问 Redis 的请求上，只有 1.47 ms，而关闭时是 3.74 ms；空闲时到 Redis 的往返只有 0.6 ms。推测是 Redis 所在的虚拟机只有 2 个 vCPU，负载越高单个请求越慢，Redis 压力减半之后它自己也快了。所以这个幅度带有环境因素，换到资源充足的 Redis 上会变小。
- **P99 只降低 18.6%。** 尾部主要是需要查 DB 的请求（模拟 DB 5 ms，加上写回 Redis），这部分开不开观澜都一样。
- **判热延迟 P50 248 ms，最大 472 ms，没有超时。** 以 5000 次/秒的速率，几毫秒就能达到阈值，之后要等下一次上报（每 500 ms 一次）。20 次的起点散布在上报周期的不同位置，结果分布在 39～472 ms。样本只有 20 个，P99 就等于最大值；补测 100 次的结果见下文。
- **没有干扰。** 6 组的计数核对都在 −2～+35 条之间（每组约 18 万条命令），测量期间没有其他客户端访问 Redis。
- **可以复现。** 同一天稍早用同样参数完整测过一次：Redis 命令数完全相同（开启 1611 条/秒、关闭 3039 条/秒），各项延迟的中位数相差不到 0.1 ms。那次第 1 轮的关闭组中途出现一次约 270 ms 的停顿，丢弃了 706 个请求。压测器随后改为自动把这样的组作废、不计入汇总（`a9df24f`），本节数据来自改完之后的重测。停顿原因没有查明，不像是 Redis 自动存盘：从 Redis 启动到那次测量结束，它共自动存盘 14 次（其中包括一次约 1 分钟的试运行），最近一次 fork 只用了 1.6 ms，而只有这一组出现停顿。

**复现**

```bash
git checkout a9df24f
go -C bench run . -redis <Redis 地址>
```

**原始报告**

```text
## 端到端压测 2026-11-23

- commit：`0da48a2`（压测器本身有未提交的改动，被测代码就是这个 commit）；windows/amd64，16 个逻辑 CPU，go1.25.5；计时：QueryPerformanceCounter
- Redis 7.4.11，在虚拟机里；压测机到 Redis 的往返（PING 500 次）P50 0.592 ms，P99 0.866 ms
- 流量：10000 个 id，Zipf s=1.1，固定 3000 次/秒（开环），随机种子 1；压测器最大并发 64
- 对照：每组预热 30s、统计 1m0s，3 轮，每轮开关各一组、交替先后；每组用新进程，开始前清空演示数据
- 规则：窗口 1000 ms，阈值 30 次（总流量的 1.0%），hot_ttl 60 s，value_ttl 10 s；模拟 DB 延迟 5ms；本地缓存容量 10000
- 按 Zipf 公式，一个窗口内期望访问次数达到阈值的 id 有 11 个，占总流量 41.7%：开启观澜后 Redis 请求量的下降比例应该接近这个值

### Redis 请求量与接口延迟

| 观澜 | 轮次 | 实际速率（次/秒） | Redis 命令/秒 | 每个请求的 Redis 命令 | 热 key 数 | 本地承担 | 热 key 命中率 | P50 (ms) | P90 (ms) | P99 (ms) | 最大 (ms) | 失败 / 丢弃 | 计数核对 | 结论 |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| off | 1 | 3000 | 3039 | 1.013 | – | – | – | 2.244 | 3.688 | 8.589 | 15.408 | 0 / 0 | +5 | 有效 |
| on | 1 | 3000 | 1611 | 0.537 | 20 | 47.6% | 99.85% | 0.734 | 1.448 | 7.027 | 18.546 | 0 / 0 | -2 | 有效 |
| on | 2 | 3000 | 1619 | 0.540 | 20 | 47.3% | 99.85% | 0.798 | 1.567 | 7.129 | 11.164 | 0 / 0 | -2 | 有效 |
| off | 2 | 3000 | 3040 | 1.013 | – | – | – | 2.275 | 3.737 | 8.714 | 23.397 | 0 / 0 | +35 | 有效 |
| off | 3 | 3000 | 3039 | 1.013 | – | – | – | 2.281 | 3.759 | 8.652 | 19.154 | 0 / 0 | +4 | 有效 |
| on | 3 | 3000 | 1610 | 0.537 | 21 | 47.6% | 99.85% | 0.778 | 1.472 | 7.044 | 11.613 | 0 / 0 | +0 | 有效 |

计数核对 = Redis 统计的命令数 − 按 demo-server 计数推算的命令数。差值来自新建连接的握手命令（每条连接 3 条），以及两次读取计数之间相差的几毫秒，相对窗口内几万条命令可以忽略。标了 ⚠ 的组差值过大，可能有别的客户端在访问 Redis。

一组有失败或丢弃的请求（压测器没跟上设定速率，流量和其他组不同），或者计数核对差值过大，就作废，不计入汇总。

**汇总（有效组的中位数：关闭观澜 3 组，开启观澜 3 组）**

| 指标 | 关闭观澜 | 开启观澜 | 变化 |
|---|---|---|---|
| Redis 命令/秒 | 3039 | 1611 | -47.0% |
| 每个请求的 Redis 命令 | 1.013 | 0.537 | -47.0% |
| P50 (ms) | 2.275 | 0.778 | -65.8% |
| P90 (ms) | 3.737 | 1.472 | -60.6% |
| P99 (ms) | 8.652 | 7.044 | -18.6% |
| 热 key 数（窗口结束时） | – | 20 | |
| 本地承担的读取 | – | 47.6% | |
| 热 key 本地命中率 | – | 99.85% | |

本地承担的读取 = 本地命中数 ÷ 全部读取，决定 Redis 少处理多少请求；热 key 本地命中率 = 本地命中数 ÷ 热 key 的读取，未命中的是本地值到期刷新、刚判热还没写入本地时的读取（singleflight 合并后等待结果的也算未命中）。

### 判热延迟

后台流量：Zipf 3000 次/秒。每次挑一个原本很冷的 id，以 5000 次/秒突发访问，计时从第一个请求发出到 demo-server 的 SDK 收到判热推送。

| 次数 | P50 (ms) | P90 (ms) | P99 (ms) | 最小 (ms) | 最大 (ms) | 超时（3 秒） |
|---|---|---|---|---|---|---|
| 20 | 248.153 | 447.088 | 472.391 | 39.450 | 472.391 | 0 |

样本只有 20 个，按最近秩法 P99 就是最大值；要得到独立于最大值的 P99，至少需要 100 次。

每次（ms，按测量顺序）：429、392、433、449、231、326、105、259、413、61、248、39、226、85、447、241、102、130、472、285
```

### 判热延迟：补测 100 次

被测代码 commit `7d138cb`（从 `0da48a2` 之后只改了压测器和文档，被测代码相同）。参数和上面相同，只跑判热场景：

```bash
git checkout 7d138cb
go -C bench run . -redis <Redis 地址> -scenario detect -detect-runs 100
```

| 次数 | P50 | P90 | P99 | 最小 | 最大 | 超时 |
|---|---|---|---|---|---|---|
| 100 | 256 ms | 439 ms | 480 ms | 9 ms | 490 ms | 0 |

**解读**

- 判热延迟 = 达到阈值的时间 + 等下一次上报 + 推送。以 5000 次/秒的速率，约 6 ms 就达到阈值 30；SDK 每 500 ms 上报一次，突发的起点在上报周期里是随机的，所以要等 0～500 ms；推送不到 1 ms。按这个模型，延迟大致均匀分布在 6～506 ms，P50 约 256 ms、P90 约 456 ms、P99 约 501 ms。实测和模型吻合，P50 正好是 256 ms。
- 判热延迟的上限由上报周期决定，不是“毫秒级探测”。要更快，可以缩短上报周期，代价是上报次数成比例增加。
- 前 20 次里有 19 次和上面 20 次的测量相差在 11 ms 以内：每次间隔的随机抖动用的是固定种子，突发起点在上报周期里的位置每次测量都差不多。100 次的起点覆盖了整个周期，结果分布在 9～490 ms。
- 报告开头的“对照”“按 Zipf 公式”两行是对照实验的参数，这次只跑了判热场景，与本节无关。

**原始报告**

```text
## 端到端压测 2026-11-23

- commit：`7d138cb`；windows/amd64，16 个逻辑 CPU，go1.25.5；计时：QueryPerformanceCounter
- Redis 7.4.11，在虚拟机里；压测机到 Redis 的往返（PING 500 次）P50 0.514 ms，P99 0.851 ms
- 流量：10000 个 id，Zipf s=1.1，固定 3000 次/秒（开环），随机种子 1；压测器最大并发 64
- 对照：每组预热 30s、统计 1m0s，3 轮，每轮开关各一组、交替先后；每组用新进程，开始前清空演示数据
- 规则：窗口 1000 ms，阈值 30 次（总流量的 1.0%），hot_ttl 60 s，value_ttl 10 s；模拟 DB 延迟 5ms；本地缓存容量 10000
- 按 Zipf 公式，一个窗口内期望访问次数达到阈值的 id 有 11 个，占总流量 41.7%：开启观澜后 Redis 请求量的下降比例应该接近这个值

### 判热延迟

后台流量：Zipf 3000 次/秒。每次挑一个原本很冷的 id，以 5000 次/秒突发访问，计时从第一个请求发出到 demo-server 的 SDK 收到判热推送。

| 次数 | P50 (ms) | P90 (ms) | P99 (ms) | 最小 (ms) | 最大 (ms) | 超时（3 秒） |
|---|---|---|---|---|---|---|
| 100 | 256.335 | 439.346 | 479.987 | 9.057 | 490.142 | 0 |

每次（ms，按测量顺序）：425、394、423、460、232、393、100、262、414、59、247、41、221、79、448、236、104、125、466、282、140、252、444、365、172、380、102、53、453、287、398、439、329、374、405、280、396、19、351、147、386、183、54、249、40、383、480、399、439、224、209、419、65、167、237、256、111、89、418、28、210、188、440、222、75、466、404、490、207、400、242、191、9、193、89、319、194、395、328、24、293、410、88、422、27、31、386、441、286、385、298、10、330、43、39、262、425、59、423、23
```
