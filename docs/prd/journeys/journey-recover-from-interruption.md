# 登录失效或服务中断之后接着做

## 参与者

用户，同时是部署者，对全部[项目](../../glossary.md)有全部权限。

## 前置条件

几个[单元](../../glossary.md)正在实施，有的单元在等[落地](../../glossary.md)。

## 步骤

1. GitHub 的登录失效，用户在 [Dashboard](../../glossary.md) 上看到系统已[停止派发](../../glossary.md)，要重新登录。
2. 用户在主机上重新登录，不做别的操作，看到工作自动接着做。
3. 主机重启，服务随之启动。
4. 用户打开 Dashboard，看到各单元从原来的进展接着推进。

## 结果

没有工作从头重做。GitHub 上没有重复的 issue，GitHub 的延迟造成的重复除外。这段时间停下的工作不算作任何单元的失败，agent 执行的命令因取不到 GitHub 的令牌而失败的除外。

## 覆盖的需求

| 步骤 | 要求 |
|---|---|
| 登录失效 | [REQ-operation-007](../features/prd-operation.md)、[REQ-operation-022](../features/prd-operation.md)、[REQ-dashboard-005](../features/prd-dashboard.md)、[REQ-dashboard-011](../features/prd-dashboard.md) |
| 重新登录 | [REQ-operation-006](../features/prd-operation.md)、[REQ-operation-020](../features/prd-operation.md)、[REQ-operation-021](../features/prd-operation.md)、[REQ-dashboard-011](../features/prd-dashboard.md) |
| 主机重启 | [REQ-operation-014](../features/prd-operation.md)、[REQ-operation-016](../features/prd-operation.md)、[REQ-operation-025](../features/prd-operation.md) |
| 看到各单元接着推进 | [REQ-operation-014](../features/prd-operation.md)、[REQ-operation-016](../features/prd-operation.md)、[REQ-dashboard-011](../features/prd-dashboard.md) |

## 端到端测试

未实现
