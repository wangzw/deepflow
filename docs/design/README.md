# deepflow

deepflow 是一个自动推进软件开发工作的服务。用户把设计写进仓库，在对话里提出需求；服务把它拆成任务和单元，派 agent 实施和评审，经合并列车把改动落到目标分支，并对照完成标准验收。流程由程序执行，agent 只承担需要推理的步骤。

## 索引

- [架构](architecture.md)：全系统的结构、跨切面设计和架构不变量
- [术语表](../glossary.md)：项目约定的术语，各类文档共用
- [引用](../references.md)：文档引用的公开外部来源

### 模块

| 模块 | 文档 |
|---|---|
| `flow` | [flow](modules/design-flow.md) |
| `agent` | [agent](modules/design-agent.md) |
| `train` | [train](modules/design-train.md) |
| `exec` | [exec](modules/design-exec.md) |
| `ledger` | [ledger](modules/design-ledger.md) |
| `external` | [external](modules/design-external.md) |
| `reconcile` | [reconcile](modules/design-reconcile.md) |
| `intake` | [intake](modules/design-intake.md) |
| `dashboard` | [dashboard](modules/design-dashboard.md) |
| `stats` | [stats](modules/design-stats.md) |
| `telemetry` | [telemetry](modules/design-telemetry.md) |
| `host` | [host](modules/design-host.md) |
