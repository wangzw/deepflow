# 中途纠正进行中的工作

## 参与者

用户，对全部[项目](../../glossary.md)有全部权限。

## 前置条件

一个[需求](../../glossary.md)正在进行，它的[单元](../../glossary.md)有的已经[落地](../../glossary.md)，有的正在实施，有的在等落地。

## 步骤

1. 用户发现一个在等落地的单元做法不对，在[对话](../../glossary.md)里[暂停](../../glossary.md)它。
2. 用户在 [Dashboard](../../glossary.md) 上看到这个单元停着，挡住了后面的改动，以及挡了多久、后面有几个在等。
3. 用户在对话里说明应当怎样改，这些话带到负责的 agent，[计划](../../glossary.md)随之修改。
4. 用户恢复这个单元，工作按新计划接着做，重新[评审](../../glossary.md)之后落地。
5. 用户决定不做另一个单元。[助理会话](../../glossary.md)复述要[撤销](../../glossary.md)的是哪个单元，用户同意之后，这个单元撤销。

## 结果

落地的是改过的做法。撤销的单元没有改动进入[目标分支](../../glossary.md)，先前已经落地的不受影响。

## 备选路径

用户同意撤销时，要撤销的单元正在落地，撤销没有生效。用户在 Dashboard 上看到撤销没有生效。

## 覆盖的需求

| 步骤 | 要求 |
|---|---|
| 暂停单元 | [REQ-control-005](../features/prd-control.md) |
| 看到单元挡住的改动 | [REQ-dashboard-004](../features/prd-dashboard.md) |
| 说明怎样改 | [REQ-control-004](../features/prd-control.md)、[REQ-delivery-021](../features/prd-delivery.md) |
| 恢复单元 | [REQ-control-006](../features/prd-control.md)、[REQ-delivery-008](../features/prd-delivery.md)、[REQ-delivery-021](../features/prd-delivery.md)、[REQ-delivery-023](../features/prd-delivery.md)、[REQ-delivery-024](../features/prd-delivery.md) |
| 撤销另一个单元 | [REQ-control-008](../features/prd-control.md)、[REQ-control-021](../features/prd-control.md)、[REQ-control-022](../features/prd-control.md) |
| 撤销没有生效 | [REQ-dashboard-009](../features/prd-dashboard.md) |

## 端到端测试

未实现
