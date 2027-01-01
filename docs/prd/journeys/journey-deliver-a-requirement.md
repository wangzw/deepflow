# 从登记项目到需求做完

## 参与者

用户，对全部[项目](../../glossary.md)有全部权限。

## 前置条件

主机上已经登录 GitHub 和 Claude Code，设计文档已经在仓库里。所选的[需求](../../glossary.md)能拆出这样的[任务](../../glossary.md)：属于任务主题的[单元](../../glossary.md)不止一个。

## 步骤

1. 用户在[对话](../../glossary.md)里给出仓库的目录，登记项目。
2. 用户说明要实现哪份设计，提出需求，并预先给出所需对外动作的[授权](../../glossary.md)。[助理会话](../../glossary.md)复述授权的内容，用户确认之后登记。
3. 用户在 [Dashboard](../../glossary.md) 上看到需求拆成的单元和各自的进展。
4. Dashboard 上出现一条[待定事项](../../glossary.md)，用户在对话里答复，相关的工作接着做。
5. 用户看到各单元通过[评审](../../glossary.md)和检查，先后[落地](../../glossary.md)。
6. Dashboard 标明需求已做完。

## 结果

改动都在[目标分支](../../glossary.md)上，对应的 issue 已关闭，完成标准逐条达到。用户在 Dashboard 上能看到这个需求的各任务和单元用了多少 token。

## 覆盖的需求

| 步骤 | 要求 |
|---|---|
| 登记项目 | [REQ-operation-001](../features/prd-operation.md)、[REQ-operation-002](../features/prd-operation.md)、[REQ-control-001](../features/prd-control.md) |
| 提出需求和给出授权 | [REQ-delivery-002](../features/prd-delivery.md)、[REQ-control-001](../features/prd-control.md)、[REQ-control-013](../features/prd-control.md)、[REQ-control-024](../features/prd-control.md) |
| 看到单元和进展 | [REQ-delivery-004](../features/prd-delivery.md)、[REQ-delivery-020](../features/prd-delivery.md)、[REQ-dashboard-001](../features/prd-dashboard.md)、[REQ-dashboard-011](../features/prd-dashboard.md) |
| 答复待定事项 | [REQ-control-001](../features/prd-control.md)、[REQ-control-011](../features/prd-control.md)、[REQ-control-027](../features/prd-control.md)、[REQ-dashboard-002](../features/prd-dashboard.md) |
| 各单元先后落地 | [REQ-delivery-008](../features/prd-delivery.md)、[REQ-delivery-009](../features/prd-delivery.md)、[REQ-delivery-023](../features/prd-delivery.md)、[REQ-delivery-024](../features/prd-delivery.md)、[REQ-dashboard-011](../features/prd-dashboard.md) |
| 需求做完 | [REQ-delivery-004](../features/prd-delivery.md)、[REQ-delivery-012](../features/prd-delivery.md)、[REQ-delivery-015](../features/prd-delivery.md)、[REQ-delivery-031](../features/prd-delivery.md)、[REQ-dashboard-001](../features/prd-dashboard.md)、[REQ-dashboard-013](../features/prd-dashboard.md) |

## 端到端测试

未实现
