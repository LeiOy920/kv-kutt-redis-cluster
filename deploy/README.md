# T1 本机实验环境（一键 3 主 3 从集群与双 Kutt 底座）

在仓库根目录用 PowerShell 和 Docker Compose 运行。首次复制样例，在已忽略的 `deploy/.env` 中分别替换四个 `change-me-*` 值。三个 Redis 密码独立可选。管理脚本与两端应用须使用相同的实验令牌。仅在隔离实验机上启用实验模式。

```powershell
Copy-Item -LiteralPath deploy/.env.example -Destination deploy/.env
docker compose -f deploy/docker-compose.yml config --quiet
docker compose -f deploy/docker-compose.yml up -d --build
docker compose -f deploy/docker-compose.yml ps -a
docker compose -f deploy/docker-compose.yml logs cluster-init db-migrate
```

等两个一次性任务退出码为 0，A/B 均 healthy 后检查。Git Bash 或 Linux 在仓库根目录执行 `sh deploy/healthcheck.sh --apps`。仅检查底座时去掉 `--apps`。Windows 安装 Git for Windows 后也可在 PowerShell 运行以下命令。

```powershell
$gitRoot = (Get-Item (Get-Command git.exe).Source).Directory.Parent.FullName
& "$gitRoot\bin\sh.exe" deploy/healthcheck.sh --apps
docker compose -f deploy/docker-compose.yml exec redis-1 redis-cli cluster info
docker compose -f deploy/docker-compose.yml exec redis-1 redis-cli cluster nodes
```

- A、B 仅发布到 `127.0.0.1:3001` 和 `127.0.0.1:3002`，容器内端口为 3000。共用 PostgreSQL 16 的 `sql`，迁移只由 `db-migrate` 执行。应用以 SQL 启动，按 T1 的完整配置协议切换到 single 或 cluster。两端的 `/app/results` 对应宿主机 `results/`。
- 独立的 Redis 7.2 服务 `queue-redis:6379` 供 Bull 和 T4（本地缓存）跨实例通知使用，T4 另开订阅连接。单机映射仅用 `single:6379`。全部 Redis 和 SQL 只在 Compose 网络内可达。资源上限按每个容器设置，单机与每个集群节点共用同档配额。正式跑分要记录实际镜像、配额和宿主资源。
- 六个集群节点固定为 `172.29.88.11` 至 `.16`，动态地址分配在上半段。若网段冲突，首次启动前设置未占用的 `KV_SUBNET_PREFIX`（前三段），保留卷重启时保持不变。集群配置独立落卷，映射关闭 AOF 与定时 RDB。初始化检查六份节点视图，允许重启收敛，发现残缺会保留卷并报错。先核对节点日志、地址、槽和复制关系，勿清空共享数据。
- 停止用 `docker compose -f deploy/docker-compose.yml down`，保留具名卷。重启用 `docker compose -f deploy/docker-compose.yml up -d`。修改代码后加 `--build`。更换 SQL 数据集时同步隔离 Redis，避免复用旧版本下限。

## 槽位与指标

在应用容器内调用 `createCluster({config,deps})`。连接读取 `KV_CLUSTER_NODES`、`KV_CLUSTER_PASSWORD`。T3（动态副本）可反复查询相同键，或在拓扑调整后调用 `await cluster.refreshSlots()`。下列三个键来自公共槽表样例，初始分片预期依次为 m3、m2、m1，可用 `redis-cli cluster keyslot <键>` 交叉核对。

```powershell
docker compose -f deploy/docker-compose.yml exec -T app-a node -e "const c=require('../kv-opt/cluster').createCluster(); (async()=>{try{for(const k of ['link:default:abc','copy:1:0:link:default:abc','copy:1:2:link:default:abc']) console.log(k,await c.getSlotOwner(k),await c.getSlotOwner(k))}finally{await c.close()}})()"
```

按首槽顺序命名 m1 至 m3，每个原生从节点 rN 对应 mN。两端所见均为节点总量，取一端即可。映射读取（含未命中）每次执行一次 HMGET，按命令计数差除以采样秒数。缺统计、首次采样、计数回退或连接变化时 QPS 为 null。已有基线且计数不变时为 0。断连节点保留行，healthy 为 false，QPS 和内存均为 null。隔离实验期间不要对这组 Redis 运行其他 HMGET。

## E1 纯 KV 读压测（`code/kv-opt/cluster/bench.js`）

为每组准备独立的 `results/<runId>/plan.json`，可先复制以下 E1 C 组样例。B 组改用新 runId、`group=B` 和 `config.store=single`。同一轮保持种子、流量、用户数和时长一致。均匀流量用 `traffic=uniform`。

```json
{
  "runId": "local-E1-C-r1", "experiment": "E1", "group": "C", "repeat": 1, "layer": "kv",
  "mode": "local", "seed": 42, "datasetSize": 10000, "users": 100, "readPct": 100,
  "traffic": "zipf", "alpha": 1.2, "warmupSec": 15, "durationSec": 60,
  "instances": ["http://127.0.0.1:3001", "http://127.0.0.1:3002"],
  "config": {
    "revision": 0, "store": "cluster", "detector": "off", "replicas": "off",
    "fixedKeys": [], "fixedCount": 0, "route": "roundRobin", "cache": "off",
    "capacity": 1000, "invalidation": "hybrid", "ttlMs": 3000
  }
}
```

在底座和应用镜像就绪后，从宿主机仓库根目录执行。计划与输出通过已有结果卷传入，容器直接访问 Redis。

```powershell
docker compose -f deploy/docker-compose.yml run --rm --no-deps -T -w /app app-a node code/kv-opt/cluster/bench.js --plan results/local-E1-C-r1/plan.json --out results/local-E1-C-r1
```

默认预填缺失的合成数据，追加 `--seed-kv` 强制写入。专用物理键 `bench:<runId>:{link:default:k000001}` 与原键同槽，隔离业务数据。仅压测键使用预热加正式时长再加 120 秒的有效期，版本保护再延长 120 秒，防止默认 75 秒实验跨过业务 TTL。不要与 HTTP 或节点计数实验同时运行。

正式阶段按计划种子重新开始 Mulberry32 序列。按 `operations.csv` 的 seq 排序可核对发起顺序。各组实际吞吐不同，相同种子保证相同长度的序列前缀一致。摘要中的 SHA-256 对每个正式逻辑键加 LF 后按发起顺序计算。成功 QPS 按正式秒数计算，P99 取正确读耗时的第 ceil(0.99n) 项。任一正式错误标记 failed，准备或预热失败标记 incomplete，均非零退出。已有 CSV 或 summary.json 时拒写。失败保留现场，换运行编号复测。

模块离线自测在 `code/kv-opt/cluster` 执行 `npm.cmd ci`、`npm.cmd test`。
