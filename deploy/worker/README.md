# 部署 Worker

每台机器运行一个 Worker。Worker 启动后把自己注册到 etcd（带租约），SDK 通过 etcd 发现所有 Worker；Worker 增减时，SDK 自动重建哈希环，不需要重启业务服务。要几个 Worker，就在几台机器上各部署一份。

需要：

- 已有的 etcd（生产环境建议 3 个节点）；
- 每台 Worker 机器上装好 Docker 和 compose 插件；
- 编译 Worker 的机器上装好 Go 1.25+ 和 make（可以是任意系统）。

## 部署

1. 在仓库根目录编译 Linux 版 Worker，版本号（`git describe`）会写进程序：

   ```bash
   make build-linux    # 产物在 dist/guanlan-worker；ARM 机器用 make build-linux LINUX_ARCH=arm64
   ```

2. 在 Worker 机器上建一个目录，放入：

   ```
   guanlan-worker/
   ├── docker-compose.yml   # 本目录的
   ├── .env                 # 从本目录的 .env.example 复制，填好 ETCD_ENDPOINTS 和 HOST_IP
   ├── guanlan-worker       # 第 1 步的 dist/guanlan-worker，需要可执行权限（chmod +x）
   └── rules.json           # 判热规则，格式见 examples/rules.json；所有 Worker 用同一份
   ```

3. 启动：

   ```bash
   docker compose config    # 检查配置，打印替换变量之后的结果
   docker compose up -d
   docker compose logs      # 应该有 worker starting version=... 和 etcd: registered
   ```

   放行 Worker 的 gRPC 端口（默认 7700），业务服务要能连上它。

## 业务服务接入

SDK 用 etcd 发现 Worker（`github.com/ctyuet/guanlan/etcd`）：

```go
cli, err := clientv3.New(clientv3.Config{Endpoints: []string{"etcd-1:2379", "etcd-2:2379", "etcd-3:2379"}})
// ...
client, err := guanlan.NewClient(
	guanlan.WithApp("demo"),
	guanlan.WithDiscovery(etcd.NewDiscovery(cli)),
)
```

## 检查

在 Worker 机器上：

```bash
curl -s http://127.0.0.1:7701/debug/stats
```

`registration.registered` 是 `true`，`registration.self_check.failures` 是 0。Worker 每次续约前会自检，自检不通过就不续约，卡住的 Worker 会在租约过期后被摘除，恢复后自动重新注册。

## 下线与升级

- `docker compose stop`：先撤销注册，等 SDK 切换到其他 Worker，再关闭。不需要等租约过期。
- 升级：重新编译，替换 `guanlan-worker`，再 `docker compose restart`。多台机器逐台进行，每次只动一台。

## 注意

- **所有 Worker 必须使用同一份规则。** key 按哈希分到不同的 Worker，规则不同的话，同一类 key 的判热标准会因为落在哪台 Worker 上而不同。
- **调试接口默认只允许本机访问**，因为里面有 pprof。需要从别的机器查看时设置 `DEBUG_ADDR`，并且只在内网开放。
- 同一台机器上试用多个 Worker：复制两份目录，`.env` 里分别设置不同的 `WORKER_PORT`、`DEBUG_ADDR` 和 `CONTAINER_NAME`，再在各自目录里用 `docker compose -p <名字> up -d` 启动。
