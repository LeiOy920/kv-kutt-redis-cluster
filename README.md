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
