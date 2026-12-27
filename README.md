# 分布式 KV 短链接系统（基于 Kutt v3.2.7 与 Redis Cluster）

本项目围绕高并发短链接场景的热点倾斜问题，基于 [Kutt v3.2.7](https://github.com/thedevs-network/kutt/tree/v3.2.7)（上游提交 `d29825d2eed1db60df30443a092d3dcf3c551901`，[MIT](code/kutt/LICENSE)）与 3 主 3 从 Redis Cluster 构建实验平台，研究应用层**热点检测**、**动态逻辑副本与读路由**、**本地缓存与跨实例失效**三项优化的吞吐、P99 延迟、内存与一致性权衡。

## 分工与目录所有权（T1 平台总控 + T2–T4 算法小组）

| 编号 | 人数与定位 | 专属目录 | 开发分支 | 状态 |
|---|---|---|---|---|
| **T1** | 1 人（平台底座、监控大屏与压测） | 根目录、`code/kutt/`、`code/contracts/`、`deploy/`、`code/kv-opt/cluster/`、`code/dashboard/`、`tests/`、`交付物/` | `main` | ✅ 平台已验收就绪 |
| **T2** | 2 人小组 · 热点检测与 E3 离线评测 | `code/kv-opt/hot-detector/` | `feat/hot-detector` | 待接入 |
| **T3** | 2 人小组 · 动态逻辑副本与读路由 | `code/kv-opt/replica-router/` | `feat/replica-router` | 待接入 |
| **T4** | 2 人小组 · 本地缓存、跨实例失效与 E6 | `code/kv-opt/local-cache/` | `feat/local-cache` | 待接入 |
| **T5** | 全员 · 正式 E1–E8 跑分汇总、Word、PPT 与答辩 | `交付物/`（实验原始输出放 `results/`，已忽略） | — | 待执行 |

> 仅修改本小组专属目录，完整项目文档、小组任务书与最新进度均在本仓库 `docs/` 目录中维护：
> - 进度与交接：[docs/00-进度与交接.md](docs/00-进度与交接.md)
> - 分工与排期：[docs/03-分工与排期.md](docs/03-分工与排期.md)（任务书：[T1](docs/成员任务书/T1-平台底座与压测.md)｜[T2 热点检测](docs/成员任务书/T2-热点检测小组.md)｜[T3 动态副本](docs/成员任务书/T3-动态副本小组.md)｜[T4 本地缓存](docs/成员任务书/T4-本地缓存小组.md)）
> - 开发协作与接口规范：[docs/06-统一开发与协作指南.md](docs/06-统一开发与协作指南.md)｜[docs/07-模块接口详细规范.md](docs/07-模块接口详细规范.md)｜[docs/08-实验执行细则.md](docs/08-实验执行细则.md)
>
> 设置 `KV_USE_REAL_MODULES=1` 后，Kutt 主干会自动加载 `code/kv-opt/*` 与 `code/dashboard/` 中的真实实现，尚未交付的算法模块自动回落到 `code/contracts/stubs/` 模拟实现。

## 快速启动

### 1. 一键启动 3 主 3 从 Redis Cluster 与双 Kutt 实例

首次运行前复制 `deploy/.env.example` 为本机 `deploy/.env`（已忽略，切勿提交）并替换占位凭据，详见 [deploy/README.md](deploy/README.md)：

```powershell
Copy-Item -LiteralPath deploy/.env.example -Destination deploy/.env
docker compose -f deploy/docker-compose.yml up -d --build
docker compose -f deploy/docker-compose.yml ps -a
```

- **Kutt 实例 A**：`http://127.0.0.1:3001`（`KV_INSTANCE_ID=A`，`NODE_APP_INSTANCE=0`）
- **Kutt 实例 B**：`http://127.0.0.1:3002`（`KV_INSTANCE_ID=B`，`NODE_APP_INSTANCE=1`）
- 停止环境：`docker compose -f deploy/docker-compose.yml down`（保留数据卷；清库重建加 `-v`）

### 2. 启动 Kutt 风格监控与策略控制面板

在 `code/dashboard/` 下启动（支持实时监控双实例与 6 节点负载、策略热切换与单端失败自动回滚、以及 5 帧 Mock 演示）：

```powershell
Set-Location code/dashboard
npm.cmd ci
# 终端一（可选，提供 5 帧 Mock 演示数据，端口 3101）
npm.cmd run mock
# 终端二（面板与同源代理，端口 3100；KV_ADMIN_TOKEN 须与 deploy/.env 一致）
$env:KV_ADMIN_TOKEN = '<同 deploy/.env>'
npm.cmd start
```

打开 `http://127.0.0.1:3100`，右上角可在“真实双实例”与“模拟数据 Mock”间切换。

### 3. 运行压测编排与自动出图（Python 3.11）

详细参数与指标口径见 [tests/README.md](tests/README.md)：

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r tests/requirements.txt
.\.venv\Scripts\python.exe tests/scripts/run.py --experiment all --mode formal --seed 42 --dry-run

# 针对运行中的双实例环境执行烟测与出图（需在当前终端配置管理凭据与实验令牌）
$env:KV_EXPERIMENT_MODE = '1'
.\.venv\Scripts\python.exe tests/scripts/run.py --experiment smoke --mode local --seed 42
.\.venv\Scripts\python.exe tests/scripts/plot.py --manifest "results/<批次号>/manifest.json"
```

## 各模块离线自测命令

Windows PowerShell 若禁止 `npm.ps1`，统一使用 `npm.cmd`：

```powershell
# 契约与内存模拟模块（39 项）
npm.cmd --prefix code/contracts ci; npm.cmd --prefix code/contracts test
# Kutt 事务版本、三层解析与双实例控制回归（28 项）
node --test code/kutt/test/*.test.js
# Redis Cluster 访问层、节点指标与 E1 纯 KV 压测（15 项）
npm.cmd --prefix code/kv-opt/cluster ci; npm.cmd --prefix code/kv-opt/cluster test
# 监控 API、自动回滚与面板代理（23 项）
npm.cmd --prefix code/dashboard ci; npm.cmd --prefix code/dashboard test
# Locust 压测编排与自动出图（17 项）
.\.venv\Scripts\python.exe -m unittest discover -s tests -p "test_*.py"
```

## 实验适配器 `code/contracts/bench.js`（供 T4 E6 与 T1 编排调用）

宿主机进程需设置与容器一致的 `KV_EXPERIMENT_MODE=1`、`KV_ADMIN_TOKEN`、`KV_INTERNAL_TOKEN`，并提供测试账号的 `KV_API_KEY`（或 `KV_ADMIN_EMAIL` 与 `KV_ADMIN_PASSWORD`）：

```powershell
node code/contracts/bench.js --plan plan.json --op seed --limit 100
node code/contracts/bench.js --plan plan.json --op reset
node code/contracts/bench.js --plan plan.json --op check
node code/contracts/bench.js --plan plan.json --op start-run
node code/contracts/bench.js --plan plan.json --op mutate --input req.json
node code/contracts/bench.js --plan plan.json --op stop-run
```

CommonJS 可从 `code/contracts/bench.js` 直接导入 `seed`、`reset`、`check`、`mutate`、`armDrop`、`startRun`、`stopRun`。T4 编写 E6 脚本时先调 `armDrop({ instances, instanceId: "B", eventId })`，再用同一 `eventId` 调 `mutate({ ...request, instances })`，写入返回从 `X-KV-Commit` 解码并校验的提交事件。

## 容器构建与算法小组真机联调提示

- `code/kutt/Dockerfile.kv` 从仓库根目录构建（`docker build -f code/kutt/Dockerfile.kv -t kv-kutt:local .`），会自动为 `code/kv-opt/*` 和 `code/dashboard` 下存在 `package-lock.json` 的模块执行 `npm ci --omit=dev`。
- T2、T3、T4 在各自目录完成代码与离线单测后，只需在本机执行 `docker compose -f deploy/docker-compose.yml up -d --build` 重建应用镜像，即可在真实 3 主 3 从集群与 `http://127.0.0.1:3100` 监控大屏中验证真实效果。
- 更换 PostgreSQL 业务库时须同步清理或隔离外部 Redis 实例，避免旧版本下限阻塞新库回填。
