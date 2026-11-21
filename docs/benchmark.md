# Guanlan（观澜）性能数据

本文档记录观澜的性能测量方法和各版本的数据。所有数字都来自同一台开发机，只有在同一环境、同一次测量里互相比较才有意义；换一台机器，绝对值会变。

## 测量规范

**微基准**（SDK 和 Worker 内部操作的单次开销，不含网络）：

- 命令：`go test -run '^$' -bench . -benchmem -count=5`，每项跑 5 遍，取中位数，同时给出最小值和最大值。
- 每组数据注明对应的 commit、机器配置和 Go 版本。
- 优化前后的对比必须在同一台机器上、紧挨着测量。

端到端压测（Redis 请求量下降比例、接口 P99、判热延迟等）从 v0.2 开始，届时补充流量模型和测法。

## 测量环境

| 项目 | 值 |
|---|---|
| CPU | AMD Ryzen 7 5800H，8 核 16 线程 |
| 系统 | Windows |
| Go | 1.25.5，`GOMAXPROCS=16`（默认值） |
| 说明 | 频率没有固定，不同时间测得的数字会有小幅波动 |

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
