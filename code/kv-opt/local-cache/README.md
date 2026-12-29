# T4 本地缓存、跨实例失效与 E6 一致性实验

本模块实现进程内 L1 短链映射缓存（`policies.js`）、基于 `queue-redis` 的跨实例失效通知与重连换代（`invalidation.js`）以及两实例一致性评测脚本（`e6.js`），导出契约工厂 `createCache({ config, deps })`。

## 离线自测与复现命令

从仓库根目录执行（仅需 Node.js 22 或 24，无需 Docker）：

```powershell
npm.cmd --prefix code/kv-opt/local-cache ci
npm.cmd --prefix code/kv-opt/local-cache test
```

在已启动双实例 Compose 集群（`KV_EXPERIMENT_MODE=1`、`KV_USE_REAL_MODULES=1`）并配置相同管理令牌后，可执行 E6 实验编排与自动出图：

```powershell
$batch = 't4-local-' + (Get-Date -Format 'yyyyMMdd-HHmmss')
.\.venv\Scripts\python.exe tests/scripts/run.py --experiment E6 --mode local --repeat 1 --seed 42 --batch-id $batch
.\.venv\Scripts\python.exe tests/scripts/plot.py --manifest "results/$batch/manifest.json"
```

也可以在双实例已导入合成数据并切换至与计划一致的配置后，针对单份 E6 计划直接调用 `e6.js`（脚本执行前会自动校验 A/B 实际 `/api/kv-config` 及实例 B 的 `totals.l1Hits` 预热命中）：

```powershell
node code/kv-opt/local-cache/e6.js --plan code/contracts/fixtures/plan-e6.json --out "results/$batch-single"
```

## 核心策略与一致性机制

| 维度 | 模式 | 行为说明 |
| --- | --- | --- |
| L1 缓存策略 | `off` / `lru` / `lfu` / `hot` | 默认容量 1,000 条/实例；`lfu` 同频严格按 LRU 淘汰；`hot` 仅准入 `level >= 1`（满时按 LRU 淘汰）；淘汰前优先清理已过期项且不计入 `evictions` |
| 防旧与安全约束 | 按键版本下限 + 公开有效校验 | 按逻辑键记录已知最高 `version`，拒绝慢读旧版本回填并累加 `staleRejected`；严禁缓存已封禁（`banned`）或密码保护（`password`）链接；出入参均做 `structuredClone` 深拷贝隔离 |
| 跨实例失效 | `ttl` / `pubsub` / `hybrid` | `ttl` 靠普通 `ttlMs`（默认 3,000 ms）过期；`pubsub` 不设普通 L1 TTL，靠 `queue-redis` 通道 `kv:invalidate:v1` 独立发布/订阅连接广播失效；`hybrid` 广播加 TTL 兜底。全部模式均强制遵守业务过期时间 `expiresAt` |
| 断线重连换代 | `generation()` | 订阅断线及重订阅未恢复期间立即清空缓存并暂停 L1 读写；重订阅失败时记录告警并指数退避自动重试，订阅恢复后清空缓存并递增 `generation()`，配合主干拦截跨越重连的在途回填 |

## E6 评测口径

- 执行前先校验实例 A/B 的 `/api/kv-config` 与 `plan.config` 一致；默认选取合成短码 `k000002`（避免前序 `bench check` 对 `k000001` 的探活影响实例 B 的初始 L1 剩余寿命），并通过实例 B `/api/kv-metrics` 的 `totals.l1Hits` 增量确认 L1 真实命中。
- `loss === "drop"` 时先预分配合法 `eventId` 并调 `bench.armDrop` 在实例 B 挂载单次丢包，再在实例 B 预热旧值并校验命中。
- 实例 B 从提交前开始按 `pollMs`（默认 50 ms）不跟随跳转轮询，实例 A 调用 `bench.mutate` 改址并从 `X-KV-Commit` 获取精确 `committedAt` 与新版本号，提交后持续观察 `observationMs`（默认 10,000 ms）。
- 严格仅保留 `(committedAt, committedAt + observationMs]` 观察窗口内发起的样本（窗口内无有效样本直接判定 `failed` 并以非零退出码报错），输出 `reads.csv` 与 `summary.json`。若观察窗口末尾最后一个样本仍为旧读（如 `pubsub + drop`），自动设置 `unrecovered: true` 并在 `limitations` 记录 `"截至观察结束未恢复"`。
