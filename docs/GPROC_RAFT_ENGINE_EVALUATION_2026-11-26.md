# GPROC 自主管理全局名称的 Raft 选型评估

2026-11-26 · 评估对象为 owner 提供的两个本地 checkout 及其最新正式发行版

**建议用 OpenRaft 实现 GPROC 的全局名称和资源仲裁。** 一个 Raft 组复制目录状态，按日志顺序应用独占名字的申请、释放和接管。调用方取得端点后，可以通过 Kameo 向目标 actor 发送消息。

本轮推荐的原型基线是已检查并运行的 OpenRaft 提交 `5ded220b5cebc1aef353845dfef28056490159e2`。正式依赖应锁到包含下文落盘修复、并通过 GPROC 持久化验收的版本。对 GPROC 这种低频控制服务，选择的依据是强读、提交确认、成员变更和快照要由谁正确接线，两库的性能高低未在本轮测量。

## 1. 两个库分别交付什么

| 对 GPROC 的影响 | TiKV raft-rs | Databend OpenRaft |
| --- | --- | --- |
| 核对基线 | 本地 `master@ad13f3d9`，比正式版 `raft 0.7.0` 多 29 个提交。正式版 2023-03-07 发布，本地主线仍有 2026 年的修复。[正式发行](https://github.com/tikv/raft-rs/releases/tag/v0.7.0) | 本地 `main@5ded220b`，比正式版 `openraft 0.10.1` 多 138 个提交。0.10.1 于 2026-11-19 发布，声明 Rust 1.88。本次验证使用 Rust 1.99.1。[正式发行](https://github.com/databendlabs/openraft/releases/tag/v0.10.1) |
| 写一条认领命令 | 调用者驱动 `RawNode::tick/step/propose`，消费 `Ready/LightReady`，区分可立即发送的消息与持久化后才能发送的消息，保存日志与 HardState，应用已提交条目并关联客户端回执。单次 `propose` 返回不能当成认领成功。[RawNode](https://docs.rs/raft/0.7.0/raft/raw_node/struct.RawNode.html) | `Raft` 驱动选举、复制、提交和应用流程。`client_write` 可以取得状态机对该命令的结果。GPROC 编写认领规则、错误分类和重试去重，在应用结果明确后返回持有权。[客户端 API](https://docs.rs/openraft/0.10.1/openraft/raft/struct.Raft.html) |
| 查询当前持有者 | `ReadOnlyOption::Safe` 支持多数派确认。应用发 ReadIndex、按上下文匹配 `ReadState`，并等自己的状态机应用到相应位置后读取。[只读协议](https://github.com/tikv/raft-rs/blob/v0.7.0/src/read_only.rs) | 首版建议 leader 侧调用 `ensure_linearizable(ReadPolicy::ReadIndex)`，通过后读本地已应用状态。普通本地读取可用于明确标注的诊断视图。隔离旧 leader 对这两种读的差异已经在本机验证。[读协议](https://github.com/databendlabs/openraft/blob/v0.10.1/openraft/src/docs/protocol/read.md) |
| 新增或更换投票节点 | 支持 learner、`ConfChangeV2` 和联合配置。应用组织 catch-up、提议、应用配置变化以及管理请求完成条件。 | 有 `add_learner`、`change_membership` 等上层流程。应用负责 peer 身份、受信地址、管理权限和部署顺序。业务服务上线只改目录数据。 |
| 网络、存储与恢复 | GPROC 需要提供网络、时钟驱动、持久存储与状态机执行循环。这种控制力适合已经掌管日志调度和磁盘批写的宿主，TiKV 是实际使用者。[项目说明](https://github.com/tikv/raft-rs) | GPROC 仍须提供 `RaftNetworkFactory/RaftNetworkV2`、入站 RPC、`RaftLogStorage`、`RaftStateMachine`、快照存取和本地磁盘。OpenRaft 管理这些组件间的协议推进。Databend 元数据服务与本需求有相近的运行形态。[官方接线示例](https://github.com/databendlabs/openraft/blob/5ded220b5cebc1aef353845dfef28056490159e2/examples/raft-kv-memstore/README.md) · [项目说明](https://github.com/databendlabs/openraft) |

两者都能实现全局名称唯一。选择 raft-rs 时，GPROC 同时成为一个 Raft 执行器的维护者，尤其要自行保证崩溃前后的落盘、发包、应用和回执顺序。选择 OpenRaft 后，项目工作主要落在资源所有权状态机、可靠的存储适配和会话管理上。现阶段更需要后者。若以后确实出现多个 Raft 组共享专用 IO 调度的需求，raft-rs 的低层接口值得重新评估。

## 2. 实际验证

从两个干净的本地 checkout 创建隔离副本，用同一 Rust 工具链和 nextest 执行定向用例。正式 tag 与用户 checkout 分开记录。所有节点监听回环地址。

| 核验对象 | 结果与边界 |
| --- | --- |
| raft-rs 本地 `ad13f3d9` | 失去多数派后 leader 降为 follower、`ReadOnlyOption::Safe` 两个上游协议用例均通过。使用其内存测试网络。[用例源码](https://github.com/tikv/raft-rs/blob/ad13f3d90780f53aea2488c6a4b76c0d334bf136/harness/tests/integration_cases/test_raft.rs) |
| raft-rs 正式版 `0.7.0` | 同两项用例通过。第一次在 Apple Silicon 上使用系统 `protoc 34.0`，正式版默认 codec 的旧构建依赖拒绝该版本，编译阶段退出。临时指定官方 `protoc 3.21.12` 后重跑通过。本地主线用系统编译器即通过。 |
| OpenRaft 正式版 `0.10.1` 与本地 `5ded220b` | 两个版本各通过两项用例。其一，隔离的旧 leader 可以读到旧本地值，强读拒绝返回它。其二，日志已提交而状态机尚未应用时，强读等待该条目生效。[用例源码](https://github.com/databendlabs/openraft/blob/5ded220b5cebc1aef353845dfef28056490159e2/examples/raft-kv-memstore/src/read_guarantees_test.rs) |
| OpenRaft 本地提交的磁盘 WAL 示例 | `restart_rebuilds_state_machine_from_wal` 通过。单节点正常关闭并重新打开原目录，空内存状态机通过回放恢复已写值。此例关闭快照、保留全部日志，尚未验证断电或快照压缩后的恢复。[WAL 示例与边界](https://github.com/databendlabs/openraft/blob/5ded220b5cebc1aef353845dfef28056490159e2/examples/raft-kv-log-wal-sm-mem/README.md) |

### 三个独立进程争同一个名字

另外运行本地 OpenRaft 提交的 `raft-kv-memstore` 原样例，启动三个 OS 进程，以 HTTP 加入两个 learner，再转为三投票者。用预置键模拟独占资源。示例的 CAS 只支持已有键，因此先写入空闲值 `vacant`。这验证了原子条件写与换主后的持有者一致性，使用的是内存存储。[状态机的 CAS 实现](https://github.com/databendlabs/openraft/blob/5ded220b5cebc1aef353845dfef28056490159e2/examples/sm-mem/src/lib.rs)

| 操作 | 实际观察 |
| --- | --- |
| 两个客户端同时携带空闲版本 6，分别认领为 A、B | A 得到版本 7，B 收到条件不匹配的空结果。强读返回 A。 |
| 强制终止 leader 进程 1，等待剩余两节点重新选举 | 节点 3 当选。其强读仍返回 A、版本 7。**Raft leader 换了，资源持有者没有换。** |
| 使用版本 7 正常释放，再让 B 按新的空闲版本认领 | B 得到版本 11。随后模拟 A 的延迟释放，继续携带版本 7，状态机拒绝覆盖。再次强读仍是 B、版本 11。 |
| 再终止一台投票者，只留下 1/3，尝试新的条件写 | 客户端等待 3 秒后超时，没有得到成功回执。此时客户端只能记为结果未知。实验在这一观测点结束，这次写的最终结果未经验证。 |

OpenRaft 的实验覆盖原生 KV 示例中的条件写和换主。raft-rs 的实测范围是上游内存协议测试。会话过期和 Kameo 传输属于 GPROC 的后续验收。

## 3. 名字、会话与物理资源的合同

1. **独占名字由复制状态机授予。** `AcquireAll` 是一条日志命令。状态机应用时检查整组名字，再一次性授予或返回 `NameInUse`。两个竞争请求都可能进入已提交日志，只有在相应状态上满足条件的一方得到业务成功。实际库要支持名字初次出现时的原子创建。用持久的请求身份去重，回复丢失后以同一身份重取结果。同一组名可登记多个成员。
2. **一次授予有独立的所有权代次。** 可采用本集群历史中该次成功授予的日志 index 作为 `fence`。释放、摘流、端点更新须匹配名字、会话和授予代次。正常换 leader 不改变代次，同一 leader 任期内多次重新授予则产生不同代次。`BootId + EndpointId` 继续解决进程或 actor 重启后的旧引用误投。`fence` 用来识别同一资源先后两任持有者。
3. **GPROC 定义进程会话、续租、主动释放与有条件回收。** 按进程续租。leader 观察逾期后提议 `ExpireIf(session, last_renew_revision)`，在应用时再核对会话和续租记录。续租已先提交时，迟到的回收命令失效。新 leader 对继承的会话给足一个观察窗。各副本按同一日志判定，状态机内不读各自的墙钟。客户端无法在本地安全期限内确认续租就关闭依赖独占权的受理门。
4. **目录独占与实际写入分别确认。** 网络分区时旧进程可能仍在运行。新持有者在资源的权威写入端原子激活新 fence，后续写入由该资源校验代次。需要对账的在途副作用由应用按原请求身份核对。
5. **读与观察采用不同接口。** `whereis` 在需要确认现任持有者时走 ReadIndex 并等待本地应用。`watch` 推送已应用修订，断线或游标落后于日志压缩点时重取快照。失去多数派期间，管理面可以显示带修订号的最后已知状态，新的权威读写返回不可确认。应用消息由调用方用适用的传输协议发送。

本地主线另外提供了针对整个 Raft 日志末位的 `WriteOption::expect_last_log_id`，0.10.1 正式版没有这项 API。如果用它实现每个名字的认领，其他不相关名字的日志写入也会使条件失效。GPROC 应在业务状态机里比较具体名字的持有者与代次。[主线条件写语义](https://github.com/databendlabs/openraft/blob/5ded220b5cebc1aef353845dfef28056490159e2/openraft/src/raft/message/write_option.rs)

## 4. 节点部署与 Kameo

**投票节点和业务节点分开管理。** 建议一个目录组有三个稳定 voter，各自使用独占的本地持久卷，分置三个故障域。三节点需要两个组成多数。应用进程作为普通目录客户端启停。应用节点进出更新 GPROC 的资源状态，投票成员只在实际拓扑维护时通过 learner 追平、成员变更流程调整。单机开发可选一个 voter，同机三个进程只提供进程级故障隔离。[Raft 多数派与成员变更](https://raft.github.io/raft.pdf)

Rust 库可提供可嵌入的目录节点与客户端。首次建群使用固定的集群身份、受信 seed 地址、持久节点 ID 和显式初始化。同一业务资源绑定到同一个仲裁集群。重启从原盘恢复，临时找不到其余节点时不能自行另建同名集群。Raft peer 间的投票、日志复制和快照 RPC 应可凭配置和成员记录建连，避免出现必须先 `whereis` 才能启动 `whereis` 的环。业务侧仍可按名称取得序列化的 Kameo 远程引用，然后直连 actor。[已有 Kameo 接入设计](GPROC_RUST_LIBRARY_DESIGN_AND_IMPLEMENTATION_PLAN_2026-11-26.md)

## 5. 版本决定与实施门槛

OpenRaft 本地主线在正式版之后修复了两处对目录恢复有直接影响的时序。其一，初始化返回成功之前等待初始成员日志刷盘。其二，follower 跳过已被本地日志覆盖的快照时，要等相应日志刷盘再确认，后续提交还补齐了这条路径的 IO 进度推进。两处都关系到“已经对外确认的状态能否从磁盘恢复”。因此原型固定上述实测提交，正式版本选择以包含这些修复为条件。对外发布 Rust 包时再选择包含修复的正式版本或经过验证且可分发的固定依赖。[初始化落盘修复](https://github.com/databendlabs/openraft/commit/c9a9937bc2b77d2f0a3ad580a19e65262763bb5c) · [快照确认修复](https://github.com/databendlabs/openraft/commit/18ee3d1f852b6980be76ddc4ce3ceedc275ec209) · [IO 进度修复](https://github.com/databendlabs/openraft/commit/748e45575e93976e380cf31072d4175a595bb581)

进入 GPROC 实现后，优先验证三个实际合同。

- **目录合同。** 用真实 `AcquireAll` 争抢原先不存在的名字和一组名字，观察单一赢家与失败方零部分占用。故意丢掉成功回包、切换 leader 后按原请求重试，应获得同一次授予。
- **会话及资源合同。** 隔离旧持有者而保留多数派，使续租、过期、重新认领、迟到释放相互交错。检查旧代次在目录和示例资源的写入端均被拒绝。
- **磁盘合同。** 每 voter 保存投票、日志、快照及成员配置。状态机恢复须重建 `last_applied`、名字与组、授予代次、续租和必要的去重结果。用选定磁盘后端验证强杀重启、快照安装中断、日志压缩及全组重启后的持有者与 fence。由旧备份另建集群涉及新的历史边界，须隔离旧写者并让下游显式接受新集群，防止 fence 倒退。

本轮已完成引擎选型、两套源码和发行版核对、定向用例和三进程争名验证。GPROC 协议、生产磁盘后端与 Kameo 跨进程调用尚待实施验收。
