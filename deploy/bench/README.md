# 开发测试环境

压测和故障注入用的环境：一台 Linux 主机上用 docker compose 运行 Redis、etcd 和 Worker，`docs/benchmark.md` 里 v0.3 起的数据都在这里测得。部署到生产请看 [deploy/worker](../worker/README.md)。

和生产部署的区别：

- Redis、etcd 也在 compose 里，单节点，不持久化，用完即弃；
- 每个 Worker 用 `cpuset` 独占一个核，测吞吐时互不干扰；
- Worker 不自动重启，`docker stop` / `docker kill` 之后什么时候拉起由压测决定；
- 调试接口监听所有网卡，方便从压测机查看。不要把这台主机暴露在公网上。

端口：Redis 6379，etcd 2379，Worker 从 7700 开始，每个占两个端口（gRPC 和调试接口，如 7700/7701、7710/7711）。

`docker-compose.yml` 里有 2 个 Worker。多节点验证用 `docker-compose.cluster.yml` 再加 6 个（7720～7770），这 6 个不绑核，每个最多 1 核：`docker compose -f docker-compose.yml -f docker-compose.cluster.yml up -d`。

## 启动

需要 4 核以上、装好 Docker 和 compose 插件的 Linux 主机。CPU 不够时改各服务的 `cpuset`。

1. 在仓库根目录编译：`make build-linux`。
2. 把 `docker-compose.yml`、`.env.example`（复制成 `.env`，填 `HOST_IP`）、`dist/guanlan-worker`（`chmod +x`）和 `rules.json`（如 `bench/rules.json`）放到主机的同一个目录。
3. 启动并检查：

   ```bash
   docker compose config
   docker compose up -d
   docker compose ps
   ```

## 检查

```bash
curl -s http://<HOST_IP>:7701/debug/stats
```

`registration.registered` 是 `true`，`registration.self_check.failures` 是 0，`runtime.gomaxprocs` 是 1。

SDK 一侧用演示服务看（在仓库根目录运行）：

```bash
go -C examples run ./demo-server -redis <HOST_IP>:6379 -etcd <HOST_IP>:2379
curl -s http://127.0.0.1:8081/debug/stats    # workers 和 connected_workers 等于运行中的 Worker 数
```

## 故障注入

```bash
docker stop guanlan-worker-2    # 优雅下线：先撤销注册，SDK 约 1 秒后摘除
docker kill guanlan-worker-2    # 宕机：租约过期（默认 5 秒）后摘除
docker start guanlan-worker-2   # 重新注册
```

## 压测

在压测机的仓库根目录运行，报告保存在 `bench/results/`。

```bash
# Worker 吞吐：模拟多个 SDK 直接上报，逐级加速，先测 1 个 Worker，再测 2 个
go -C bench run ./worker -workers <HOST_IP>:7700
go -C bench run ./worker -workers <HOST_IP>:7700,<HOST_IP>:7710

# 端到端对照：3 个 demo-server，SDK 通过 etcd 发现 Worker
go -C bench run . -redis <HOST_IP>:6379 -etcd <HOST_IP>:2379 -instances 3 -scenario compare

# 故障恢复：对最后一个 Worker 轮流 docker stop / docker kill，测摘除、热 key 恢复和重新加入的时间
go -C bench run . -redis <HOST_IP>:6379 -etcd <HOST_IP>:2379 -instances 3 -scenario failover \
  -workers <HOST_IP>:7700,<HOST_IP>:7710 -fault-cmd "ssh <主机> docker {action} guanlan-worker-2"

# 降级：不间断的流量下依次停 etcd、kill 全部 Worker、冻结一个 Worker，看请求是否受影响
go -C bench run . -redis <HOST_IP>:6379 -etcd <HOST_IP>:2379 -instances 3 -scenario degrade \
  -workers <HOST_IP>:7700,<HOST_IP>:7710 -fault-cmd "ssh <主机> docker {action} {target}"

# 多节点验证：8 个 Worker（先用 docker-compose.cluster.yml 起齐），从 2 个扩到 8 个、逐个滚动重启、同时 kill 3 个再拉起
go -C bench run . -redis <HOST_IP>:6379 -etcd <HOST_IP>:2379 -instances 3 -scenario cluster \
  -workers <HOST_IP>:7700,<HOST_IP>:7710,<HOST_IP>:7720,<HOST_IP>:7730,<HOST_IP>:7740,<HOST_IP>:7750,<HOST_IP>:7760,<HOST_IP>:7770 \
  -worker-containers guanlan-worker-1,guanlan-worker-2,guanlan-worker-3,guanlan-worker-4,guanlan-worker-5,guanlan-worker-6,guanlan-worker-7,guanlan-worker-8 \
  -fault-cmd "ssh <主机> docker {action} {target}"

# 判热防抖动：20 个 key 的访问速率在判热阈值上下交替，对比续期阈值等于判热阈值和默认续期阈值；
# 用本机的 Worker（不加 -etcd），只用到这里的 Redis，按默认参数约 25 分钟
go -C bench run . -redis <HOST_IP>:6379 -scenario debounce

# 失效广播延迟：同一进程里 3 个 SDK 实例轮流 Invalidate，逐级加上后台上报
go -C bench run ./invalidate -workers <HOST_IP>:7700,<HOST_IP>:7710
```

- **吞吐压测器和失效延迟压测器最好在这台主机上运行**，绑在不和 Worker 抢的核上：跨机器（包括宿主机到虚拟机）时，网络往往比单个 Worker 先到上限。交叉编译后拷过去：`GOOS=linux go -C bench build -o ../dist/bench-worker ./worker`，再 `taskset -c 0,1 ./bench-worker -workers 127.0.0.1:7700`。失效延迟压测器同理（`./invalidate`），它测的是亚毫秒级的延迟，Windows 上时钟精度不够。
- 吞吐压测停下后，Worker 在十几秒内回收留下的窗口；对比不同版本时仍然建议每次用 `docker compose restart` 重启 Worker，从同样的状态开始。
- 窗口回收：`taskset -c 0,1 ./bench-worker -workers 127.0.0.1:7700 -keys 1000000 -rates 400000 -reclaim 30s`，施压结束后继续观察 30 秒，报告里有停止时和观察结束时的窗口数、GC 之后的堆，以及回收耗时和单个分片的持锁时间。
- 故障注入要从压测机对这台主机执行 docker 命令，上面的例子用免密 ssh。每次注入前，压测器会等其他 Worker 上的热 key 全部过期（最多一个 hot_ttl），所以每次要多等一会儿。

## 换版本

重新编译，替换主机上的 `guanlan-worker`，再 `docker compose restart`（只重启 Worker 时写上服务名）。改动没提交时版本号带 `-dirty`。
