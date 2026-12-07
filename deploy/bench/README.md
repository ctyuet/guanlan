# 开发测试环境

压测和故障注入用的环境：一台 Linux 主机上用 docker compose 运行 Redis、etcd 和 Worker，`docs/benchmark.md` 里 v0.3 起的数据都在这里测得。部署到生产请看 [deploy/worker](../worker/README.md)。

和生产部署的区别：

- Redis、etcd 也在 compose 里，单节点，不持久化，用完即弃；
- 每个 Worker 用 `cpuset` 独占一个核，测吞吐时互不干扰；
- Worker 不自动重启，`docker stop` / `docker kill` 之后什么时候拉起由压测决定；
- 调试接口监听所有网卡，方便从压测机查看。不要把这台主机暴露在公网上。

端口：Redis 6379，etcd 2379，Worker 从 7700 开始，每个占两个端口（gRPC 和调试接口，如 7700/7701、7710/7711）。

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

## 换版本

重新编译，替换主机上的 `guanlan-worker`，再 `docker compose restart`（只重启 Worker 时写上服务名）。改动没提交时版本号带 `-dirty`。
