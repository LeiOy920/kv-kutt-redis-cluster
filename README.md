# 分布式 KV 短链接系统（基于 Kutt v3.2.7 与 Redis Cluster）

本项目围绕高并发短链接场景的热点倾斜问题，基于 [Kutt v3.2.7](https://github.com/thedevs-network/kutt/tree/v3.2.7)（上游提交 `d29825d2eed1db60df30443a092d3dcf3c551901`，[MIT](code/kutt/LICENSE)）与 3 主 3 从 Redis Cluster 构建实验平台，研究应用层**热点检测**、**动态逻辑副本与读路由**、**本地缓存与跨实例失效**三项优化的吞吐、P99 延迟、内存与一致性权衡。

## 一、目录结构与分工（代码和文档同库同步）

| 编号 | 人数与定位 | 专属目录 | 开发分支 | 状态 |
|---|---|---|---|---|
| **T1** | 1 人（平台底座、监控大屏与压测） | 根目录、`code/kutt/`、`code/contracts/`、`deploy/`、`code/kv-opt/cluster/`、`code/dashboard/`、`tests/`、`交付物/` | `main` | ✅ 平台已验收就绪 |
| **T2** | 2 人小组 · 热点检测与 E3 离线评测 | `code/kv-opt/hot-detector/` | `feat/hot-detector` | 待接入 |
| **T3** | 2 人小组 · 动态逻辑副本与读路由 | `code/kv-opt/replica-router/` | `feat/replica-router` | 待接入 |
| **T4** | 2 人小组 · 本地缓存、跨实例失效与 E6 | `code/kv-opt/local-cache/` | `feat/local-cache` | 待接入 |
| **T5** | 全员 · 正式 E1–E8 跑分汇总、Word、PPT 与答辩 | `交付物/`（实验原始输出放 `results/`，已忽略） | — | 待执行 |

**文档导航（全部在 `docs/` 中随代码同步）**：
- 进度与交接：[docs/00-进度与交接.md](docs/00-进度与交接.md)｜变更日志：[docs/05-变更日志.md](docs/05-变更日志.md)
- 分工与排期：[docs/03-分工与排期.md](docs/03-分工与排期.md)
- 小组任务书：[T1 平台底座](docs/成员任务书/T1-平台底座与压测.md)｜[T2 热点检测](docs/成员任务书/T2-热点检测小组.md)｜[T3 动态副本](docs/成员任务书/T3-动态副本小组.md)｜[T4 本地缓存](docs/成员任务书/T4-本地缓存小组.md)
- 开发协作与接口规范：[docs/06-统一开发与协作指南.md](docs/06-统一开发与协作指南.md)｜[docs/07-模块接口详细规范.md](docs/07-模块接口详细规范.md)｜[docs/08-实验执行细则.md](docs/08-实验执行细则.md)

> 设置 `KV_USE_REAL_MODULES=1` 后，Kutt 主干会自动加载 `code/kv-opt/*` 与 `code/dashboard/` 中的真实实现，尚未交付的算法模块自动回落到 `code/contracts/stubs/` 模拟实现。

---

## 二、算法小组开工指南（5 步上手）

1. **拉代码并切本小组分支**

```powershell
git clone https://github.com/LeiOy920/kv-kutt-redis-cluster.git
Set-Location kv-kutt-redis-cluster
# 按所属小组切换分支（三选一）：
git switch -c feat/hot-detector    # T2 热点检测
git switch -c feat/replica-router  # T3 动态逻辑副本与读路由
git switch -c feat/local-cache     # T4 本地缓存与一致性
```

2. **先看任务书与参考样板，不用猜接口**
   - 阅读 `docs/成员任务书/` 中本小组的任务书，以及 [docs/07-模块接口详细规范.md](docs/07-模块接口详细规范.md)（写 E3/E6 脚本另看 [docs/08-实验执行细则.md](docs/08-实验执行细则.md)）。
   - `code/contracts/stubs/` 下已放置三份可运行的简化参考桩（[hot-detector.js](code/contracts/stubs/hot-detector.js)、[replica-router.js](code/contracts/stubs/replica-router.js)、[local-cache.js](code/contracts/stubs/local-cache.js)），打开对应文件即可直接确认函数名、参数与返回值格式。

3. **在专属目录写代码与离线自测（无需先装 Docker）**
   - 在本小组目录内建好 `package.json` 与 `package-lock.json`（Node.js 22 或 24，CommonJS，使用内置 `node --test`），跑通：

```powershell
npm.cmd ci
npm.cmd test
# Mac / Linux 直接用 npm ci && npm test；Windows PowerShell 若拦截 npm.ps1 则统一用 npm.cmd
```

4. **真机集群与监控面板联调（建议提交前跑一遍）**
   - 复制 `deploy/.env.example` 为本机 `deploy/.env` 并替换占位凭据，执行 `docker compose -f deploy/docker-compose.yml up -d --build`（`code/kutt/Dockerfile.kv` 会自动安装 `code/kv-opt/*` 下含 `package-lock.json` 的依赖）。
   - 启动 `code/dashboard/` 面板后打开 `http://127.0.0.1:3100`，即可在真实 3 主 3 从集群上热切换策略，直观验证热点排行、跨主分流与 L1 命中率变化；T2 跑 E3、T4 跑 E6 可直接用 `tests/scripts/run.py` 与 `plot.py` 验证自动出图。

5. **使用 AI 工具辅助开发**
   - 打开本仓库后，直接让 AI 先读取根目录的 [AGENTS.md](AGENTS.md)——它会自动引导 AI 阅读 `docs/agent.md`、`docs/00-进度与交接.md`、`docs/07-模块接口详细规范.md` 与对应任务书，无需手动复制大段背景。

---

## 三、代码提交与文档同步规范

1. **目录隔离**：只提交本小组专属目录代码，不要修改其他小组目录或平台公共文件；如发现公共接口问题，先在群里反馈，由 T1 统一调整契约。
2. **禁止提交敏感与大文件**：严禁提交真实密码、令牌、`deploy/.env` 或 `results/` 下的原始压测数据（`.gitignore` 已忽略，提交前用 `git status` 确认）。
3. **推送分支前先同步 `main` 并重跑单测**：

```powershell
git fetch origin
git merge origin/main
# 在本小组目录重跑 npm.cmd test 确认通过后提交并推送：
git add -- code/kv-opt/<本组目录>
git diff --cached --check
git commit -m "T2/T3/T4 简述本次改动"
git push -u origin <本组分支名>
```

4. **文档怎么同步**：
   - 写完代码、通过单测或联调后，可在同一次提交中顺手更新 [docs/00-进度与交接.md](docs/00-进度与交接.md)（更新本组状态与证据）并在 [docs/05-变更日志.md](docs/05-变更日志.md) 顶部追加简要记录（日期、小组、变更文件、测试命令与结果）。
   - 若担心改 `docs/` 引发合并冲突，也可以直接把简短的联调回执（分支名、提交号、测试命令与结果、未决问题）发群里，合并分支时统一同步进 `docs/`。
   - 每次拉新代码执行 `git pull origin main`，即可同时获取最新平台代码和最新项目文档。

---

## 四、平台快速启动（本地全栈）

### 1. 一键启动 3 主 3 从 Redis Cluster 与双 Kutt 实例

首次运行前复制 `deploy/.env.example` 为本机 `deploy/.env` 并替换占位凭据，详见 [deploy/README.md](deploy/README.md)：

```powershell
Copy-Item -LiteralPath deploy/.env.example -Destination deploy/.env
docker compose -f deploy/docker-compose.yml up -d --build
docker compose -f deploy/docker-compose.yml ps -a
```

- **Kutt 实例 A**：`http://127.0.0.1:3001`（`KV_INSTANCE_ID=A`，`NODE_APP_INSTANCE=0`）
- **Kutt 实例 B**：`http://127.0.0.1:3002`（`KV_INSTANCE_ID=B`，`NODE_APP_INSTANCE=1`）
- 停止环境：`docker compose -f deploy/docker-compose.yml down`（保留数据卷；清库重建加 `-v`）
- 更换 PostgreSQL 业务库时须同步清理或隔离外部 Redis 实例，避免旧版本下限阻塞新库回填。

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

---

## 五、全仓离线自测命令与实验适配器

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

### 实验适配器 `code/contracts/bench.js`（供 T4 E6 与 T1 编排调用）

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
