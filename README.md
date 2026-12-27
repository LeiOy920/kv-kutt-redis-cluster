# 分布式 KV 短链接项目

T1 维护根目录、`code/contracts/` 和 [Kutt v3.2.7](https://github.com/thedevs-network/kutt/tree/v3.2.7)（提交 `d29825d2eed1db60df30443a092d3dcf3c551901`，[MIT](code/kutt/LICENSE)）。

- T2 维护 `deploy/` 与 `code/kv-opt/cluster/`。T3、T4、T5 分别维护 `code/kv-opt/` 下的 `hot-detector/`、`replica-router/`、`local-cache/`。
- T6 维护 `code/dashboard/`，T7 维护 `tests/`。本机实验输出放入 `results/`，最终提交材料放入 `交付物/`。

在开发根目录用 Node.js 22 或 24 快速自测契约和内存模拟模块，无需 Docker。

```powershell
Set-Location code/contracts
npm.cmd ci
npm.cmd test
```

协作与联调请查阅项目记录包中的《06-统一开发与协作指南》。本机记录入口见 [AGENTS.md](AGENTS.md)。

## T2 双实例启动

在开发根目录运行。以下命令假设 Docker 网络 `kv-net` 已有 PostgreSQL 16 服务 `postgres` 和两个独立的 Redis 7.2 服务 `queue-redis`、`single-redis`。在仓库外准备 `$env:KV_ENV_FILE` 指向的 Docker 环境文件，每行一个 `NAME=value`。

- 设置 `DB_CLIENT=pg`、`DB_HOST=postgres`、`DB_NAME`、`DB_USER`、`DB_PASSWORD`、`JWT_SECRET`，两端共享同一数据库和签名密钥。
- 设置 `REDIS_ENABLED=true`、`REDIS_HOST=queue-redis`、`KV_SINGLE_REDIS_HOST=single-redis`，有密码时分别设置 `REDIS_PASSWORD` 和 `KV_SINGLE_REDIS_PASSWORD`。更换业务库时同步更换隔离的 Redis 实例，旧库残留的映射和版本下限会干扰新库。实验 reset 不删除外部 Redis 版本下限。
- 仅在隔离实验网络设置 `KV_EXPERIMENT_MODE=1`、`KV_ADMIN_TOKEN`、`KV_INTERNAL_TOKEN`，推荐以 `KV_STORE=sql` 启动。设置 `KV_USE_REAL_MODULES=1` 加载镜像中已有的 T2–T6 模块，模块变动后重新构建。双端配置了 `KV_PEER_URL` 时，缺少共享 Cluster 适配器的 cluster 读取会回源 SQL，计入 fallback，不能用于 Cluster 跑分。

```powershell
docker build -f code/kutt/Dockerfile.kv -t kv-kutt .
docker run --rm --network kv-net --env-file "$env:KV_ENV_FILE" kv-kutt npm run migrate
docker run -d --name app-a --network kv-net --env-file "$env:KV_ENV_FILE" -p 127.0.0.1:3001:3000 -e KV_INSTANCE_ID=A -e NODE_APP_INSTANCE=0 -e KV_PEER_URL=http://app-b:3000 kv-kutt
docker run -d --name app-b --network kv-net --env-file "$env:KV_ENV_FILE" -p 127.0.0.1:3002:3000 -e KV_INSTANCE_ID=B -e NODE_APP_INSTANCE=1 -e KV_PEER_URL=http://app-a:3000 kv-kutt
```

迁移成功后再启动 A/B，默认入口为 `node server/server.js --production`。要保存实验文件，在两条启动命令的镜像名前都加 `--mount "type=bind,source=$PWD\results,target=/app/results"`。结束时运行 `docker stop app-a app-b`。

## T5 / T7 实验入口

宿主机进程设置相同的 `KV_EXPERIMENT_MODE=1`、`KV_ADMIN_TOKEN`、`KV_INTERNAL_TOKEN`。导入和写操作使用专用测试账号的 `KV_API_KEY`，未提供时用 `KV_ADMIN_EMAIL` 和 `KV_ADMIN_PASSWORD` 登录。凭据不写入计划或请求文件。仅运行可信计划，`instances` 按 A、B 顺序列出实例地址。

```powershell
node code/contracts/bench.js --plan plan.json --op seed --limit 100
node code/contracts/bench.js --plan plan.json --op reset
node code/contracts/bench.js --plan plan.json --op check
node code/contracts/bench.js --plan plan.json --op start-run
node code/contracts/bench.js --plan plan.json --op mutate --input req.json
node code/contracts/bench.js --plan plan.json --op stop-run
```

每次运行使用新 `runId`，计划需包含 `experiment` 和 `instances`，可参考 [E6 样例](code/contracts/fixtures/plan-e6.json)。`seed` 默认使用计划中的 `datasetSize` 和 `targetPrefix`，只处理当前账号默认域的合成短码。写请求示例如下。

```json
{"instanceId":"A","op":"update","key":"link:default:k000001","target":"https://example.org/v2/k000001","eventId":"E6-42"}
```

CommonJS 可从 `code/contracts/bench.js` 导入 `seed(plan)`、`reset(plan)`、`check(plan)`、`startRun(plan)`、`stopRun(plan)`。E6 先调用 `armDrop({instances,instanceId:"B",eventId})`，再用同一事件号调用 `mutate({...request,instances})`。写入返回解码后的提交事件。若提交头缺失或不匹配，先核对业务数据再决定是否重试。回滚时对两端分别读取当前 revision，PUT 完整配置并设置 `store=sql`、`detector=replicas=cache=off`，复读配置后用原始样本运行 check。
