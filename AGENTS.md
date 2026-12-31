# PeachNet 开发入口

这是供引擎和上层应用复用的独立 Rust 网络库。PeachCore 是引擎与编辑器，当前主工程尚未依赖或调用 PeachNet。通用传输、预测校正、历史查询和实体同步属于本库；具体业务规则由接入方提供。示例中的移动、建造和开火仅为验证载荷，不是游戏交付需求。先看 [README](README.md) 了解会话边界、检查命令和数据含义。

本地可嵌套在 `PeachCore/PeachNet/`，仍保留独立 `.git`、远端和 Cargo 工作区，由父仓库本地忽略。父仓库查询不会自动覆盖此处；提交、推送和云端验证均在本仓库执行。

| 任务 | 修改入口 | 首要证据 |
| --- | --- | --- |
| 握手、快照、事件、限速区块 | [Session](src/session.rs) 和 [QUIC](src/quic.rs) | [会话测试](tests/session.rs) 的慢流、读取上限与超时回归，probe.json |
| KCP 定时器、重传 | [KcpLane](src/kcp_lane.rs) | [丢包回放](tests/replay.rs)、arena.json 的 impaired_loopback |
| 移动校正、断线重连 | [客户端](src/prediction.rs) 和 [服务端](src/authority.rs) | [权威校正测试](tests/authority.rs)、[多连接模拟](examples/arena.rs) |
| 历史场景查询 | [History](src/history.rs) | [目标与移动掩体测试](tests/authority.rs) |
| 实体同步和建造 | [Replicator](src/replication.rs) 和 [CommandCursor](src/ordering.rs) | [同步测试](tests/replication.rs)、[双人争用测试](tests/sandbox.rs)、replication.json 窗口对照 |
| 弱网复现 | [虚拟链路](src/simulation.rs) 和 [本机传输](src/quic/impaired.rs) | [虚拟回放](examples/arena/weak.rs)、[报告检查](tools/check_arena.py) |
| 批量差量与共享预算 | [同步](src/replication.rs) 和 [带宽](src/bandwidth.rs) | [批量回归](tests/replication.rs)、[并发区块回归](tests/bandwidth.rs)、scheduling.json |

## 一次改动如何验证

1. 先核对当前分支和已有改动，保留无关工作。为要改的行为增加一个能说明失败原因的测试。修改协议字段时同步检查握手版本、长度限制和两端解码。
2. 由当前 Agent 独立完成。只允许本地编译 TypeScript。Rust 格式、编译、测试和 Clippy 都通过 [PeachNet 工作流](.github/workflows/network.yml) 运行。提交前执行 `git diff --check` 和 `git diff --cached --check`。完成改动要提交并推送。
3. 推送到 `feat/**` 后，用 `gh run list --commit <完整提交号>` 选择本次运行，用 `gh run view <运行号> --log-failed` 查失败。若格式检查有差异，下载同一提交的 `rustfmt` 产物，审查 `rustfmt.patch`，先用 `git apply --check` 验证再应用。重新提交、推送并核对最终提交的结果。
4. 下载同一次运行的两份 `probe-*` 产物，核对 JSON 中的提交号、运行平台、连接数、每人输入数和确认数。真人、公网、长时间负载、设备实测各自需要单独的证据。报告失败用例时附上模式、种子、首个异常步和原始日志位置。
