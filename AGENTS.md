# KV 项目协作入口

本仓库统一存放短链接分布式 KV 优化系统的源码、部署配置、监控面板、压测工具与项目文档。

- 每次进入项目先读 [docs/agent.md](docs/agent.md) 和 [docs/00-进度与交接.md](docs/00-进度与交接.md)，再按任务查阅 [docs/03-分工与排期.md](docs/03-分工与排期.md)、[docs/07-模块接口详细规范.md](docs/07-模块接口详细规范.md) 与 [docs/成员任务书/](docs/成员任务书/)。
- 目录所有权、启动方式与离线自测命令见 [README.md](README.md)。
- 仅在所属任务目录内修改代码；禁止提交 `.env`、真实密码、令牌或 `results/` 原始输出。
- 改动代码后须运行对应模块自动化测试，并按 [docs/agent.md](docs/agent.md) 同步更新 `docs/` 中的进度与变更日志。
