# PeachNet

PeachNet 是供引擎和上层应用复用的 **Rust 网络库**。首个接入目标是 [PeachCore 引擎](https://github.com/VoxelSpring/PeachCore)。当前版本能在一条经过 TLS 验证的 QUIC 连接上同时收发状态快照、可靠事件和限速区块数据，支持切换事件传输方案，并提供输入预测与权威校正、历史场景查询和按可见区域同步实体的通用接口。

## 与 PeachCore 的关系

PeachCore 提供引擎及编辑器，PeachNet 独立维护网络能力。两者都不交付具体游戏。FPS 移动、建造和开火等描述用于说明接口用途；[60 Hz 无窗口模拟](examples/arena.rs)及测试中的规则只是验证载荷，不是引擎必须内置的玩法。

本地目录可为 `PeachCore/PeachNet/`，保留独立 `.git` 与远端 `VoxelSpring/PeachNet`，由 PeachCore 的本地忽略规则排除，不是父仓库子模块或 Cargo 成员。当前 PeachCore 主工程尚未依赖或调用此库；接入状态以两个仓库的 Cargo 清单和调用代码为准。独立检出时也可使用其他目录。

**0.1 实验版**　默认使用 QUIC。启用 `kcp` 特性后，可以让双方在建连时选择 KCP over QUIC Datagram。两种模式复用快照、区块、QUIC 加密与拥塞控制。账户认证、业务规则及持久化事务由接入方实现；库提供网络传输和状态一致性机制。

## 按数据选择接口

| 数据 | Session 接口 | 交付语义 |
| --- | --- | --- |
| 位置、朝向等独立快照 | `send_snapshot` / `recv_snapshot` | 1–1024 字节。Datagram 尽力投递，每个方向只保留最新的一个模拟步。相同或更早的步号会被丢弃 |
| 关键动作与确认 | `send_event` / `recv_event` | 1–1024 字节。默认每条事件单独开单向流。实验模式用一条有序 KCP 会话，丢失的早期事件会延后同通道的后续事件 |
| 地形、蓝图 | `send_chunk` / `recv_chunk` | 1 字节至 4 MiB。独立双向流的发送半边，低优先级。保留单次限速，可配置会话共享总预算与并发上限 |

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

默认模式同时读取最多 16 条 QUIC 事件流，一条未完整到达的事件不会挡住其他读取槽内的事件或快照。`Session::open_with_config` 接受 `SessionConfig`，可设置 1–128 个读取槽及非零读取超时，默认 5 秒。超时从接受流开始计算，覆盖长度头、正文与 FIN；坏帧或超时会关闭会话，并通过 `driver_error()` 保留本地原因。事件队列保持 128 条上限，消费不足时施加背压。所有槽都被慢流占用时，新流等待空槽或会话超时。该设置只改变 QUIC 事件读取，不改变 KCP 通道的有序语义。

### 区块共享预算

`SessionConfig::chunk_budget` 可设为 `Some(ChunkBudget { bytes_per_second: 65536, concurrent_transfers: 2 })`，将本会话所有区块的载荷准入速率合计限制为每秒 64 KiB，最多同时打开两个区块发送流。速率必须非零，并发上限为 1–64。默认 `None` 保留原有单次限速，`send_chunk` 的每次调用速率限制仍同时生效。低层 `quic::send_chunk` 没有会话上下文，继续只限制自身。

共享调度按小段排队，不积攒空闲额度，也不在慢调度后补发积欠额度。取消会释放发送名额；已经排定的小段额度可能浪费，但不会返还后被重复使用。事件和快照走独立路径。`chunk_stats()` 提供已准入载荷字节、当前及峰值并发数。此预算不是 UDP 线上字节或远端确认速率：QUIC 协议开销和重传另计，等待流控的每个活跃传输最多可持有一小段已准入数据，实际发送仍由 QUIC 拥塞控制决定。

共享预算按约 31ms 的载荷分段、每段最多 16 KiB，减少粗粒度计时器对短等待的反复取整损失；它不为事件或快照添加这段等待。未开启共享预算时保留原来的累计截止时间调度。

## 输入预测、权威校正与历史查询

客户端用 [Prediction](src/prediction.rs) 立即模拟输入。每个发送步用不同的快照步号重发尚未确认的连续输入，直到服务端返回累计确认。双方事先约定每条输入的固定字节数。每包用 8 字节存大端起始编号，余下 1016 字节优先装最早的输入。建议把窗口设置在一包可容纳的范围内。窗口满时暂停预测或重新同步，不能跳过缺号。一个方向的快照只有一个最新值，多类状态需要合包。

下面演示两次移动。服务器判定第一次移动碰到了障碍，客户端用权威位置覆盖本地位置，随后重放第二次移动。

```rust
use peach_net::{
    authority::{Authority, Checkpoint, Decision},
    prediction::{Prediction, decode_inputs},
    Outcome,
};

let initial = Checkpoint { tick: 0, ack: 0, state: 0_i32 };
let mut player = Authority::new(initial.clone());
let lease = player.connect();
let mut client = Prediction::new(initial, 64, |x, &dx: &u8| *x += i32::from(dx));
client.predict(3).unwrap();
client.predict(2).unwrap();
assert_eq!(*client.state(), 5);

let packet = client.encode_pending(|&dx| [dx]).unwrap().unwrap();
let (id, &[dx]) = decode_inputs::<1>(&packet).unwrap().next().unwrap();
let result = player.step(&lease, 7, id, |x| Ok::<_, ()>(*x + i32::from(dx.min(1))));
assert_eq!(result, Ok(Decision::Command(Outcome::Applied)));
client.reconcile(player.checkpoint().clone()).unwrap();
assert_eq!(*client.state(), 3);
assert_eq!(client.pending().next(), Some((2, &2)));
```

- 每个已认证玩家在每个世界持有一个 [Authority](src/authority.rs)。服务器决定模拟步、验证输入值和允许排队的编号范围。每个模拟步最多应用一个新编号。新连接取得的 `Lease` 使旧连接失效。保存或恢复检查点时一起处理步号、确认号和状态。预测函数只做可重复的状态演算，单次业务副作用、音效和永久写入另行处理。
- 固定步循环可以用 `Session::try_recv_event` 和 `try_recv_snapshot` 轮询各玩家。一次只消费一个事件或最新快照。`Ok(None)` 表示暂时没有数据。接收任务意外退出时可用 `driver_error()` 查看本地原因。
- 每步将目标和可移动掩体一起写入 [History](src/history.rs)。接入方按服务器时钟校验查询时刻和回溯上限。`rewind(now, view)` 只返回指定步的完整场景，未来、过期、缺帧分别报错。具体空间查询和业务裁决通过上层实现，库不内置射速或伤害规则。

## 实体差量同步与可见区域

每个观察者保留一个 [Replicator](src/replication.rs) 和一个客户端 `Replica`。服务端传入有权限查看的候选实体和立方体范围 `Interest`。位置仅用来筛选，客户端需要的坐标要包含在实体内容中。`prepare` 产生一批新增、替换和删除，客户端 `apply` 成功后回传序号，服务端 `acknowledge` 才推进基线。离开范围或删除时发出删除记录。

- 通过可靠事件发送。每批预算 19–1024 字节，含 8 字节批号，每项另有 8 字节实体编号与 2 字节长度，零长度表示删除。超出预算的大对象走区块接口。若业务层添加消息头，需相应减小预算。
- `Replicator::new` 与 `Replica::default` 保留一次等待一批确认的行为，`prepare` 在有待确认批次时返回最早一批原始字节。高延迟链路可在两端分别使用 `Replicator::with_window(budget, window)` 与 `Replica::with_window(window)`，窗口为 1–64 批；接收窗口须不小于发送窗口。
- 窗口模式用 `prepare_next` 连续生成新批次，达到窗口上限或没有变化时返回 `None`，用 `in_flight()` 区分。差量相对于已排队状态生成，接收方缓存乱序批次，仅发布连续前缀并回传累计确认；同编号、不同内容的未发布批次会被拒绝。`acknowledge` 可一次释放多批，过期或超出已排队前缀的确认被忽略。
- `prepare_window` 一次扫描候选集与已知实体，然后填满可用窗口，返回仅含本次新批次的迭代器；原来的 `prepare_next` 保留。候选集、兴趣范围和状态在一次调用内保持一致，非法实体或序号耗尽不会发布半个窗口。待确认重发仍使用 `pending()`。批量生成减少重复扫描，大世界仍应先做区域筛选。
- 丢失确认或重连后，使用 `pending()` 按原字节重发尚未确认的批次。`prepare_next` 自身不负责重发定时器；发送被取消或失败时也要保留这些待发字节。两端保留同一份同步进度，或共同清空后从头开始。窗口配置是本地配置，协议版本和批次字段保持不变。
- 分区索引、每秒带宽分配和权限变化由接入方管理。大世界应先按区域筛选候选集，避免逐观察者遍历整个世界。权限或状态域重置时须清空双方同步上下文，避免继续重发旧批次。

### 重连后的命令去重

`send_event` 返回只说明本端接收了发送请求。接入方为每个用户和状态域保存一个 [CommandCursor](src/ordering.rs)，命令编号从 1 开始。收到下一个连续编号时，在同一个事务中记录编号和建造结果，提交成功后回复确认。重复命令直接回复已提交编号，遇到缺号就请求从缺口重放。重新连接后用 `CommandCursor::resume` 恢复游标。若只在内存中保留游标，进程崩溃后的去重没有保障。

[双人建造测试](tests/sandbox.rs) 让两个连接争用一个格子。成功的一方在确认前断开，重新连接后重复提交并恢复实体同步。测试核对世界只增加一个格子，只有成功的一方消耗材料。

## 怎样复现测量

[GitHub Actions](https://github.com/VoxelSpring/PeachNet/actions/workflows/network.yml) 在 Windows 与 Linux 上分别运行默认模式、KCP 模式、Clippy 和优化版探针，并在独立任务中交叉检查 Android ARM64 库。Android 检查不含设备测试。云端产物 `probe-Windows` 和 `probe-Linux` 各含 `probe.json`、`arena.json`、`replication.json` 和 `scheduling.json`。仓库的 [Agent 开发入口](AGENTS.md) 列出了按提交检查和下载的步骤。

### 扫描成本与共享调度

云端执行 `cargo run --locked --release --example scheduling`。纯 CPU 对照在 4096、16384 个候选实体和 16 个观察者下，分别比较逐批扫描与整窗扫描；预热初始同步后，运行三轮每轮约 1% 实体变更。两组使用相同 16 字节载荷、256 字节批预算与 64 批窗口，核对发出批数、字节数及全部观察者状态。`generation_ns` 只计生成与复制待发批次的墙钟时间，接收应用和初始化不计入，不表示网络延迟。

同一探针还在真实 QUIC 回环连接并发传输四个 16 KiB 区块，对比每调用 64 KiB/s 与共享总额 64 KiB/s、并发上限 2，同时核对 12 组可靠事件及快照。共享组的发送时间应满足总额限制；延长总耗时是限制总流量的预期行为。虚拟时钟单测另验证空闲不积攒额度、取消不返还额度及名额释放。

### 实体同步窗口对照

云端执行 `cargo run --locked --release --example replication`，在真实 QUIC 回环链路双向各加 50ms 延迟，比较窗口 1 与 16。两组都同步 128 个实体，每实体 64 字节，每批预算 256 字节，核对 43 批累计确认、完整实体内容、最大在途批数及载荷总量。`replication.json` 记录两组耗时；检查脚本不把依赖调度的耗时比值用作通过阈值。此测量不模拟丢包或公网；乱序、缺批、重连重发和错误确认另由[同步回归](tests/replication.rs)覆盖。

### 多连接权威模拟基准

云端执行 `cargo run --locked --release --example arena --features kcp`。每个客户端以 60 Hz 产生 120 次一维移动，第 30 次遇到只有服务端可见的障碍。每组独立核验预期终点、服务器位置、客户端位置和全部确认。每平台有 15 组，两个平台的报告由[检查脚本](tools/check_arena.py)自动比对。

| 网络 | 每组客户端 | 比较内容 |
| --- | --- | --- |
| `ipv4_loopback` | 16、128 | 一个进程、共享服务器端点、每人独立 QUIC 连接。逐条 QUIC 事件、逐条 KCP over QUIC 事件、Datagram 重复携带未确认输入三种方案 |
| `impaired_loopback` | 16 | 相同三种方案。握手完成后在[两端之间](src/quic/impaired.rs)对实际加密数据包双向施加 50 ± 10 毫秒单向延迟和 5% 丢包概率。固定随机种子，操作系统调度和分包会改变每次结果 |
| `virtual_datagrams` | 16、128 | [纯虚拟输入与状态包](examples/arena/weak.rs)，无 QUIC 连接。基础 RTT 与丢包率分别为 80 毫秒和 2%、100 毫秒和 5%、150 毫秒和 5%。每方向抖动 ±18 毫秒、重复率 5%、上限 64 KiB/s。除 CPU 时间外各字段须跨平台一致 |

`checks.input_ack_us` 从输入产生计到客户端读到覆盖这条输入的累计确认，包含排队和等待模拟步。`first_divergence_tick` 是首次出现预期移动与权威结算差异的服务端步号。`recovery_us` 从服务端拒绝那次移动计到客户端完成校正。`server_step_us` 只计服务器轮询、运算和快照入队，`tick_lateness_us` 另计实际开始相对计划时刻的偏差。进程 CPU 时间包括双方和链路模拟。虚拟包使用虚拟时间，只统计应用载荷。

这些是约两秒输入加收尾时间的短测。尚未覆盖真实地图、全员相互可见时的广播、长局、真人、公网及移动设备。

### 单连接可靠事件与区块传输

[对照探针](examples/probe.rs) 用相同序号和固定种子，按 60 Hz 发送 120 次模拟开火事件并由服务端回送，同时向客户端发送位置快照。两种模式各测两遍，一遍没有区块，一遍并发传输 128 KiB 区块，限速 128 KiB/s。

- `shot_ack` 是从客户端提交事件到收到回送的往返耗时。它不包含上层业务判定或显示延迟。
- `snapshot_age` 记录本机同一时钟上从发送到读取快照的时长。比较分位数时也要看实际收到的样本数。
- `chunk_completion_us` 与 `shots_during_chunk` 验证区块完成时间及其和开火的重叠程度。
- 报告另含进程 CPU 时间、两端 UDP 发送字节、平台和提交号。计时从握手完成后开始，包含收尾窗口。所有带 `_us` 后缀的值都以微秒计。

**结果边界**　上述四组在本机回环运行。另有[固定种子弱网回放](tests/replay.rs)，对 KCP 分段双向施加 40 ± 25 毫秒单向延迟、10% 丢包概率、10% 重复概率和每秒 64 KiB 上限，核对 120 个事件的顺序、去重和确认。该测试没有模拟整条 QUIC 连接，公网和移动网络上的两种模式仍需对照验证。

## 源码导航

- [会话与快照](src/session.rs) · [QUIC 流和证书配置](src/quic.rs) · [KCP 驱动](src/kcp_lane.rs)
- [虚拟链路](src/simulation.rs) · [重连、握手和混合传输测试](tests/session.rs) · [云端工作流](.github/workflows/network.yml)

会话释放时会关闭连接，应先等待关键业务确认。取消正在接收的区块可能丢弃该份内容。KCP 通道有积压上限和死链检测，长时间运行的服务应在单次会话满 24 天前轮换连接并恢复业务状态。
