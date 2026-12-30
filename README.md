# PeachNet

面向多人 FPS 与开放世界沙盒的 Rust 网络库。首个接入目标是 [PeachCore](https://github.com/VoxelSpring/PeachCore)。当前版本能在一条经过 TLS 验证的 QUIC 连接上同时收发位置快照、可靠事件和限速地形区块，支持切换事件传输方案。

**0.1 实验版**　默认使用 QUIC。启用 `kcp` 特性后，可以让双方在建连时选择 KCP over QUIC Datagram。两种模式复用快照、区块、QUIC 加密与拥塞控制。游戏账户认证、服务器命中判定和存档持久化由上层实现。

## 按数据选择接口

| 数据 | Session 接口 | 交付语义 |
| --- | --- | --- |
| 位置、朝向等独立快照 | `send_snapshot` / `recv_snapshot` | 1–1024 字节。Datagram 尽力投递，每个方向只保留最新的一个模拟步。相同或更早的步号会被丢弃 |
| 关键动作与确认 | `send_event` / `recv_event` | 1–1024 字节。默认每条事件单独开单向流。实验模式用一条有序 KCP 会话，丢失的早期事件会延后同通道的后续事件 |
| 地形、蓝图 | `send_chunk` / `recv_chunk` | 1 字节至 4 MiB。独立双向流的发送半边，低优先级。每次调用单独限速，并发请求需分摊总预算 |

## 最小示例

下面的测试用一对本机 IPv4 端点，新建临时证书并验证服务端身份。双方要并发执行握手，协议版本、模式和 KCP 会话号必须匹配。

```rust
use peach_net::{Mode, Session, quic::localhost_pair};

#[tokio::main(flavor = "current_thread")]
async fn main() -> std::io::Result<()> {
    let pair = localhost_pair().await?;
    let mode = Mode::Quic;
    let (client, server) = tokio::try_join!(
        Session::open(pair.client.clone(), mode),
        Session::open(pair.server.clone(), mode),
    )?;
    client.send_event(b"place:1").await?;
    assert_eq!(server.recv_event().await?, b"place:1");
    server.send_event(b"received:1").await?;
    assert_eq!(client.recv_event().await?, b"received:1");
    Ok(())
}
```

跨进程接入时，调用方先通过 Quinn 创建端点并验证证书，保留端点的生命周期，然后把专用的 `quinn::Connection` 交给 `Session::open`。连接须支持至少 1101 字节的 Datagram。启用实验通道时，两端把模式改为 `Mode::Kcp { conv: 42 }`。会话号只用来区分会话。

### 如何避免重连后重复扣材料

`send_event` 返回只说明本端接收了发送请求。游戏为每个玩家和世界保存一个 [CommandCursor](src/ordering.rs)，命令编号从 1 开始。收到下一个连续编号时，在同一个事务中记录编号和建造结果，提交成功后回复确认。重复命令直接回复已提交编号，遇到缺号就请求从缺口重放。重新连接后用 `CommandCursor::resume` 恢复游标。若只在内存中保留游标，进程崩溃后的去重没有保障。

## 怎样复现测量

[GitHub Actions](https://github.com/VoxelSpring/PeachNet/actions/workflows/network.yml) 在 Windows 与 Linux 上分别运行默认模式、KCP 模式、Clippy 和优化版探针，并在独立任务中交叉检查 Android ARM64 库。Android 检查不含设备测试。云端产物 `probe-Windows` 和 `probe-Linux` 各含一份 `probe.json`。

[对照探针](examples/probe.rs) 用相同序号和固定种子，按 60 Hz 发送 120 次模拟开火事件并由服务端回送，同时向客户端发送位置快照。两种模式各测两遍，一遍没有区块，一遍并发传输 128 KiB 区块，限速 128 KiB/s。

- `shot_ack` 是从客户端提交事件到收到回送的往返耗时。它不包含游戏判定或显示延迟。
- `snapshot_age` 记录本机同一时钟上从发送到读取快照的时长。比较分位数时也要看实际收到的样本数。
- `chunk_completion_us` 与 `shots_during_chunk` 验证区块完成时间及其和开火的重叠程度。
- 报告另含进程 CPU 时间、两端 UDP 发送字节、平台和提交号。计时从握手完成后开始，包含收尾窗口。所有带 `_us` 后缀的值都以微秒计。

**结果边界**　上述四组在本机回环运行。另有[固定种子弱网回放](tests/replay.rs)，对 KCP 分段双向施加 40 ± 25 毫秒单向延迟、10% 丢包概率、10% 重复概率和每秒 64 KiB 上限，核对 120 个事件的顺序、去重和确认。该测试没有模拟整条 QUIC 连接，公网和移动网络上的两种模式仍需对照验证。

## 源码导航

- [会话与快照](src/session.rs) · [QUIC 流和证书配置](src/quic.rs) · [KCP 驱动](src/kcp_lane.rs)
- [虚拟链路](src/simulation.rs) · [重连、握手和混合传输测试](tests/session.rs) · [云端工作流](.github/workflows/network.yml)

会话释放时会关闭连接，应先等待关键业务确认。取消正在接收的区块可能丢弃该份内容。KCP 通道有积压上限和死链检测，长时间运行的服务应在单次会话满 24 天前轮换连接并恢复业务状态。
