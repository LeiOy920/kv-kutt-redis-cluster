# T1 短链负载实验与自动出图（E1–E8）

从仓库根目录用 Windows PowerShell 5.1 执行。需要 Python 3.11、Git、Node.js 22 或更新版本。单元测试在临时目录启动回环 HTTP 服务、真实 Locust 和 Node 子进程，不需要 Docker 或管理凭据。

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\python.exe --version
.\.venv\Scripts\python.exe -m pip install -r tests/requirements.txt
.\.venv\Scripts\python.exe -m unittest discover -s tests -p "test_*.py"
.\.venv\Scripts\python.exe tests/scripts/run.py --experiment all --mode formal --seed 42 --dry-run
```

## 在隔离的实验环境执行

先按 [部署说明](../deploy/README.md) 配置本机 `deploy/.env`、启动 Compose 并确认 A/B 健康。容器要开启实验模式和真实模块，结果卷挂到 `/app/results`。只使用独立测试域和测试账号。导入和改址会写入该账号的默认域合成短码 `k000001` 到 `k010000`。运行中请勿在面板改配或并行跑其他组。

宿主机环境需要与容器一致的 `KV_ADMIN_TOKEN`、`KV_INTERNAL_TOKEN`，另需 Kutt 的 `KV_API_KEY` 或 `KV_ADMIN_EMAIL` 与 `KV_ADMIN_PASSWORD`。Compose 的环境文件不会自动设置宿主机变量。凭据只通过当前进程环境提供，勿放入计划、命令参数或版本库。可设 `KV_OPERATOR` 记录负责人。

```powershell
$env:KV_EXPERIMENT_MODE = '1'
.\.venv\Scripts\python.exe tests/scripts/run.py --experiment smoke --mode local --seed 42
.\.venv\Scripts\python.exe tests/scripts/run.py --experiment all --mode formal --seed 42
.\.venv\Scripts\python.exe tests/scripts/plot.py --manifest "results/<批次号>/manifest.json"
```

替换最后一条命令的路径为运行结束时打印的 Manifest 路径。smoke 单独出图，100 条、2 并发、预热 2 秒、正式 10 秒，含 A 改址、A/B 核对和改回。先核查 smoke 的状态、跳转错误和 SQL 恢复，再跑正式批次。

```powershell
.\.venv\Scripts\python.exe tests/scripts/run.py --experiment E4 --group B --repeat 2 --mode formal --seed 42
.\.venv\Scripts\python.exe tests/scripts/run.py --experiment E1 --e1-layer kv --mode formal --seed 42
.\.venv\Scripts\python.exe tests/scripts/run.py --experiment E3 --mode local --repeat 1 --seed 42
```

- `--repeat 2` 只跑第二轮，种子为 43。默认各组 3 轮并轮换顺序。E1 默认 `--e1-layer both`，可选 `http` 或 `kv`。E6 单组同时跑 normal 和 drop。单组复测缺同批同轮 A 时，E4 额外内存和 E8 增量留空。
- 默认随机分配新批次号，可用 `--batch-id` 指定未使用的编号。已存在的目录拒绝写入。dry-run 只打印计划。失败后查看 `failed_runs.csv`、各运行的 `summary.json`、`run.log` 和 `locust.log`，用新批次复测。回滚失败、误跳转或 SQL 恢复失败时，先检查两端配置和依赖，禁止继续沿用该状态。
- 全量 96 次，含 69 次 HTTP/KV、18 次一致性观察和 9 次离线评测。预热及观察共 5355 秒，约 89 分 15 秒，另计数据导入、启动、离线计算与出图。每次 HTTP 额外预留 4 秒启动。建议先预留 2–3 小时。CSV 按每条约 60–90 字节估算，HTTP 63 次每秒 5000 条、KV 6 次每秒 50000 条约 2.2–3.3 GB，另留日志、指标和图表空间，建议起步 5 GB。实际用量随吞吐增加。

## 数据与口径

每个 `results/<runId>/` 保留 plan、meta、summary 及原始文件。meta 记录提交、命令、主机和 Compose 声明的镜像及资源限制，获取失败标 unavailable。正式跑分前另核实实际容器配额和镜像版本。批次目录含清单、失败清单、按运行号引用的 Markdown/CSV 表和 PNG。出图按清单验证计划、状态、原始文件与运行编号。零条有效运行时非零退出。图上圆点为单轮值，横线为中位数，n 为有效轮数，页脚列各轮原始样本数。图中内存用 MiB，表中保留字节。

- HTTP 与 KV 使用相同的 Mulberry32 和逆累积分布，从正式起点重启序列。meta 的 SHA-256 为初始分布前 10000 个逻辑键逐个追加 LF 的参考摘要，E7 切换按实际发起时刻计算。E1 KV 由 Compose 在应用网络运行集群层的 `code/kv-opt/cluster/bench.js`，保留完整操作序列摘要和 `operations.csv`。
- Locust 单进程按发起顺序交替访问 A/B，统一 Host，禁止跟随重定向。仅正式窗口内发起且状态 302、Location 完全相符的读计入成功 QPS 和 P99。P99 取排序第 ceil(0.99n) 项，错误率为失败数除以尝试数。Locust 控制台含预热，正式数据以 `requests.csv` 为准。扩展计划可设 `readPct`，同键写串行调用 T1 mutate，写入和重叠读单列在 `mixed.csv`。
- 每秒保留 A/B 快照，节点只取一份。首尾累计计数作差，任一中间快照的 since 变化、采集缺段或至少 3 个样点主机或 Locust CPU 达到 95% 时标为 incomplete。三主读 QPS 按节点求时间均值后算总体标准差除以均值。E4 汇总 A/B 的首键成功副本读除以首键成功集群读，额外内存按结束时三主之和减同轮 A。
- E4/E7 由 T1 开关正式记录并导出两端 events，E4 另需 sources。E7 开始前在容器查槽并保存 `slots.json`，同主时用 `--swap-addresses k005001 k009001` 换成已选定的异主短码，三轮保持一致。换热后最忙节点占比连续 3 秒不高于前 5 秒均值的 1.1 倍，取首秒为恢复时刻。未观察到的事件留空。
- E3 仅调用 `code/kv-opt/hot-detector/e3.js`，无需容器。E6 调用 `code/kv-opt/local-cache/e6.js`。两个入口均接受 `--plan <文件> --out <目录>`，要求退出 0、同一运行标识的 passed summary 及非空 events.csv 或 reads.csv。绘图读取 E3 的 precision、recall、detectDelayMs、exitDelayMs、peakRssBytes 和 E6 的 staleRatio、maxStaleMs、unrecovered。未恢复仅说明观察结束时仍旧读，不能推断真实上限。脚本或正式策略模块缺失会报告失败，测试中的假数据仅在临时目录使用。
