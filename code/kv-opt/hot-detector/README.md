# T2 短链接热点检测

Kutt 在每次访问时调用 `observe`，定时调用 `tick`。检测器按实例在内存中计数，无运行时依赖。只有 `tick` 会发出 `enter`、`change` 和 `exit`。副本和 L1 由各自模块管理。

## 离线复现

从仓库根目录执行。单测只需 Node.js 22 或 24。回放和绘图使用主仓库已装好 `tests/requirements.txt` 的 Python 3.11 环境。

```powershell
npm.cmd --prefix code/kv-opt/hot-detector ci
npm.cmd --prefix code/kv-opt/hot-detector test
$batch = 't2-local-' + (Get-Date -Format 'yyyyMMdd-HHmmss')
.\.venv\Scripts\python.exe tests/scripts/run.py --experiment E3 --mode local --seed 42 --batch-id $batch
.\.venv\Scripts\python.exe tests/scripts/plot.py --manifest "results/$batch/manifest.json"
```

默认依次使用种子 42、43、44，每轮轮换三组顺序。只做一次验收时给 `run.py` 加 `--repeat 1`。也可直接验证标准输入。

```powershell
node code/kv-opt/hot-detector/e3.js --plan code/contracts/fixtures/plan-e3.json --out "results/$batch-fixture"
```

每次使用新的输出目录。批次目录包含 `charts/E3.png`、`summary_table.csv` 和失败清单。每次运行的同级子目录包含 `trace.csv`、`events.csv`、`summary.json`。主仓库编排的同种子轨迹保存在 `results/.e3-traces/`，复用前校验内容，在每份摘要里记录 SHA-256。外部指定的轨迹存在时只读校验，缺失时在本次输出目录生成。

## 窗口和判定

| 策略 | 计数方式 | 有效判定间隔 |
| --- | --- | --- |
| `fixed` | 绝对时间对齐的 10 秒非重叠窗口，保留新旧两个窗口以隔离边界请求 | 10 秒 |
| `sliding` | 10 个完整的 1 秒桶，每键维护合计，滑出时扣减 | 1 秒 |
| `cms` | 10 个 4 行、每行 2,048 列的计数矩阵，先按行跨桶求和，再取各行最小值 | 1 秒 |
| `off` | 不保留状态 | 无 |

滑窗和 CMS 另留当前尚未结束的一秒。即使新请求早于定时器到达，结算也只覆盖已经结束的区间。CMS 同时保留待结算的上一秒候选名单，下一次结算后释放。重复结算和跨桶时钟回退不触发新事件。向前跳时按实际时间淘汰过期桶，单次调用只算一次有效判定。无流量时调用方仍需按秒调用 `tick`。

速率一律为最近窗口计数除以 10。达到 10 或 30 次/秒分别升至一级或二级。低于 24 连续两次时从二级降到一级，低于 8 连续两次时直接退出，等于降级阈值会中断相应的连续计数。`getTopK(n)` 按速率降序、键名升序展示，默认 10 条。`snapshot()` 返回全部已确认热点。

CMS 每秒使用 32 位无符号饱和计数，另用 64 位浮点数组维护行合计。固定哈希初值见 [cms.js](cms.js) 和每份摘要的 `settings.cms.hashSeeds`。256 个候选名用于发现新热点，已确认的热点即使被替换也继续追踪到退出。候选数限制并非整个进程的内存上限。

## E3 口径

每个算法独立进程回放 120 秒、每秒 100 次访问。X 在 [20, 60) 秒、Y 在 [60, 100) 秒各占 40 次/秒。其余请求连续轮转给 1,000 个背景键，种子只控制轮转起点。

- 第 `t` 秒末的真值取刚结束的区间 `[t-1, t)`。例如 60 秒结算的真值仍为 X，61 秒结算才是 Y。等级大于 0 视作预测为热。
- 逐秒记录 X、Y 以及所有额外预测热点和退出事件。只省略无事件、无预测的背景负例。精确率和召回率使用全部预测，分别为 TP/(TP+FP) 和 TP/(TP+FN)。`samples` 是逐键逐秒记录数，`requests` 是原始请求数。
- 发现延迟从真实热点开始计至首次进入，退出延迟从真实热点结束计至退出，两个区间分别计算后取均值。缺失事件标为 `null` 并注明限制。峰值 RSS 含 Node.js、轨迹和回放开销。
- 补充边界实验执行 `node --test code/kv-opt/hot-detector/test/capacity.test.js`，观察同时晋级超过候选容量、冷键接近阈值时的误差。该组独立于 E3。

## 双实例只读联调

使用独立的本地实验环境。按[协作指南](../../../docs/06-统一开发与协作指南.md)设置实验凭据，重建 Compose 镜像，确认 `KV_USE_REAL_MODULES=1`，然后启动真实监控面板。先用平台的 `smoke` 或 `bench.js --op seed` 准备默认合成链接 `k000001` 至 `k000003`。目标应为 `https://example.org/v1/<短码>`。

在面板上把两端同步为 `store=cluster`、`detector=sliding`、`replicas=off`、`cache=off`。停止其他流量，等待旧窗口清空。每种算法单独切换、单独运行一次。

```powershell
$env:KV_EXPERIMENT_MODE = '1'
node code/kv-opt/hot-detector/live.js --out ("results/t2-ab-" + (Get-Date -Format 'yyyyMMdd-HHmmss'))
```

脚本只访问本机 3001、3002、3100，核对 302 和 Location，不跟随跳转。第一阶段向两端分别为键 1 发送 16、40 次/秒，第二阶段换为键 3 的 40、16 次/秒。键 2 始终各收 6 次/秒，随后全部停流。固定窗口每阶段 20 秒，另观察 32 秒。滑窗和 CMS 每阶段 12 秒，另观察 13 秒。

预期等级峰值依键 1、2、3 排列为 A 的 `[1,0,2]`、B 的 `[2,0,1]` 和面板的 `[2,0,2]`。平台按键取两端最高等级，键 2 的两端计数不会相加判热。检查 `frames.jsonl` 和 `summary.json`，最终三键均应为零，双端读取数应与发流一致且无故障回退。任何断言失败都会以非零状态退出。

## 本地联调回执

2026-12-27，T2 向 T1 交接。基准 `origin/main@c9a74d3`，分支 `feat/hot-detector`，运行代码 `06e2626`。仅修改 `code/kv-opt/hot-detector/`。以上命令对应的验证结果如下，原始输出留在本机 `results/`。

| E3 组别 | 精确率 | 召回率 | 发现延迟 | 退出延迟 | 峰值 RSS |
| --- | ---: | ---: | ---: | ---: | ---: |
| A 固定窗口 | 62.00% | 77.50% | 10 秒 | 20 秒 | 45.98 MiB |
| B 滑动窗口 | 80.85% | 95.00% | 3 秒 | 10 秒 | 46.21 MiB |
| C CMS | 80.85% | 95.00% | 3 秒 | 10 秒 | 47.97 MiB |

- `t2-e3-1227` 为 Node.js 22.24.0 本地三轮中位数。9 次回放均通过。每轮各组使用相同输入，每次 12,000 个请求，产生 240 条记录。X 的真实热点时段为第 20 至 60 秒，滑窗和 CMS 在第 23 秒进入、第 70 秒退出，固定窗口在第 30 秒进入、第 80 秒退出。
- T2 在 Node.js 22 和 24 上各通过 32 项测试。补充容量测试中，300 个键同时达到晋级阈值，滑窗识别 300 个，CMS 识别 256 个。1,000 个键各访问 99 次时，滑窗误报 0 个，CMS 误报 14 个。此结果仅对应测试中的键、种子和矩阵尺寸。
- `t2-ab-final-{fixed,sliding,cms}-20261227` 使用独立 Linux 虚拟机中的真实 Compose 集群。11 个常驻容器健康，两个初始化任务退出码均为 0。合计 5,984 次跳转地址正确，149 帧记录符合升降级预期，故障回退为 0。另用 `t2-platform-1227` 验证平台 smoke，数据准备和配置检查期间，宿主机的 Node.js 客户端每个实例限用一个连接，仅对连接被拒的 GET 请求开启重试。Locust 使用平台默认参数。
- 本地结论支持后续先用滑动窗口做对照。T1 合入后仍需在统一跑分机复测，正式报告以对应批次为准。E3 不测 HTTP 吞吐量、P99 或实际分流收益。
