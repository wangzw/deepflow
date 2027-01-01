# 架构决策记录

这里的每条记录写一个决策：有哪些方案，各自的利弊，为什么选其中一个而不选另外的，以及接受的代价。只有各方案各有利弊、理由在设计文档和代码里看不出来，而且丢了会影响后续开发的决策才写记录；理由显然的，只在设计文档里写结论。

决策用到的术语见[术语表](../glossary.md)，外部来源见[引用](../references.md)。

## 账

| 决策 |
|---|
| [推导的值不保存，读时从账上的记录得出](adr-derive-state-on-read.md) |

## 单元之间的先后

| 决策 |
|---|
| [依赖写明等到对方的哪一步](adr-dependency-by-step.md) |
| [搁置的单元在合并列车上只挡住普通的单元](adr-held-unit-blocks-train.md) |

## 会话

| 决策 |
|---|
| [对外动作由会话对照授权判定](adr-session-judged-authorization.md) |
| [分级停下运行中的会话：先发消息，再中断，最后 SIGTERM](adr-session-stop-method.md) |

## 凭证

| 决策 |
|---|
| [凭证交给 speed 的凭据模块管理，Claude Code 的登录除外](adr-credential-module.md) |
| [凭证的值在启动命令之前取出，放进启动请求的环境](adr-credential-value-at-launch.md) |

## 服务的访问边界

| 决策 |
|---|
| [浏览器用的接口只开在回环地址的监听上](adr-browser-listener-loopback.md) |
| [会话的调用凭运行的令牌认出，租户按 speed 支持的装配取得](adr-run-token.md) |
