# GPROC 独立 Rust 库详细设计与实施计划

2026-11-26 · 独立库实施设计

**GPROC 用 OpenRaft 仲裁全局名称与资源所有权。** Rust 应用可以声明独占资源或加入服务组，按名查找当前持有者，并观察成员变化。GPROC 将目录和会话状态持久化到各投票节点的本地 RocksDB。需要远程 actor 调用的应用可启用 Kameo 适配器，查询目标端点后直接发送消息。进程间共享数据由拟新增的可选 `cache` feature 提供。

**已验证的基线。** 选型实验在 OpenRaft `5ded220b5cebc1aef353845dfef28056490159e2` 上用三个独立进程验证了同一版本争名、leader 更换后归属保留、旧版本释放遭拒，以及只剩一个 voter 时写入未获成功确认。另验证了单节点 WAL 正常关闭后的回放。实验使用上游 KV 示例。下文区分目录现有接口与拟新增的缓存协议。上述实验的证据范围限于引擎选型。[选型与原始观测](GPROC_RAFT_ENGINE_EVALUATION_2026-11-26.md)

## 1. 独立交付与依赖方向

GPROC 作为 `rgproc` 独立 Cargo 包交付，自行管理版本、测试、示例和发布。资源键、端点和消息由调用方定义。默认客户端、目录节点和 Kameo 适配器已有源码入口。本次计划增加面向任意授权数据集的进程缓存。

| 构建方式 | 交付内容 | 使用方 |
| --- | --- | --- |
| 默认库 | `DirectoryClient`、`Registration`、强类型身份、端点、读写和观察协议。通过经过认证的 HTTPS 连接任一 seed，按 leader 提示路由。 | 业务进程和管理工具。客户端可用 Tokio 独立运行。 |
| `server` feature | 可嵌入的 `DirectoryNode`、OpenRaft、确定性状态机、本地持久存储与 Raft RPC。薄二进制 `gprocd` 调用相同库入口。 | 常驻目录节点。目录客户端可按应用的发布周期独立启停。 |
| `kameo-remote` feature | `KameoBridge`、Kameo 原生远程引用的导出与还原、目标实例检查。它与 `server` 可独立启用。 | 需要跨节点调用 actor 的应用。Kameo 进程内普通消息沿用本地 `ActorRef`。 |
| `cache` feature（拟新增） | 嵌入应用进程的本地内存表、分片路由、全量副本、数据快照及变更收发。可单独启用，可与 `kameo-remote` 组合。 | 业务无关的缓存组件。各节点进程持有自己的内存，普通消费者使用默认目录客户端仍可独立构建。 |

包内以 `client.rs`、`registration.rs` 和独立的身份类型作为消费入口。`server/state_machine/` 放命令与状态转移，`server/storage/` 和 `server/network/` 对接 OpenRaft，`kameo_remote/` 只承载 Kameo 适配，`src/bin/gprocd.rs` 只做部署装配。应用负责资源命名、权限、业务消息和写入端的代次校验。独立库的示例使用通用资源和消息。拟新增 `src/cache.rs` 和 `src/cache/` 管理数据视图、放置策略、数据源协议及同步。值与变化记录走缓存的数据通道，目录 voter 的 RocksDB 保存 OpenRaft 日志、目录状态与目录快照。

原型固定上述 OpenRaft 提交，正式发布选择包含初始化日志刷盘、跳过快照确认及 IO 进度修复、且可重复构建的发行依赖。Kameo 适配以 `0.22.2` 的公开接口为基线。库公开接口暴露 GPROC 语义，OpenRaft 具体错误、日志格式和 RocksDB 句柄留在服务实现内。[初始化修复](https://github.com/databendlabs/openraft/commit/c9a9937bc2b77d2f0a3ad580a19e65262763bb5c) · [快照确认修复](https://github.com/databendlabs/openraft/commit/18ee3d1f852b6980be76ddc4ce3ceedc275ec209) · [IO 进度修复](https://github.com/databendlabs/openraft/commit/748e45575e93976e380cf31072d4175a595bb581)

过渡期曾用独立源码包保留 OpenRaft 的 Git 提交。自 2026-11-30 起，发行包固定到 crates.io 的 OpenRaft `0.10.2`，其上游标签对应提交 `949610b8add14d9509fcdfa52089da21144272d4`，包含上述三项修复。正式发布验收从 Cargo 生成的标准 `.crate` 解包执行。 [打包入口](../README.md) · [上游标签](https://github.com/databendlabs/openraft/tree/v0.10.2)

## 2. 谁拥有名字，谁可以执行

| 类型 | 含义与作用域 |
| --- | --- |
| `ClusterId`、`NodeId` | `ClusterId` 在建群时铸造，客户端、voter 与受保护资源固定接受的集群身份。`NodeId` 是持久投票节点身份，随其本地卷恢复。业务进程的启停不改变 Raft 成员配置。 |
| `ResourceName`、`Claim` | 名字是双方约定的资源键，例如 `example.archive.writer`。首次成功认领确定 `Exclusive` 或 `Group` 模式。独占名同时最多有一个持有者，组允许多个会话各发布自己的成员。名字模式随快照保存。 |
| `BootId`、`SessionId` | 每次启动或 `exec` 生成随机 `BootId`。目录在 `Open` 首次生效时用该条提交的位置铸造本集群内不复用的 `SessionId`，绑定经认证的主体和 BootId。一次业务进程启动可用一个会话认领多个名字。 |
| `GrantFence` | 每个独占资源的授予凭据含集群身份、资源名和成功 `AcquireAll` 的日志 index。同一命令取得多项资源时可共用 index。换 Raft leader 保留原 fence，释放后重新授予一定产生更大的 index。 |
| `EndpointId`、`Target` | 每个对外 actor 在自己的 `on_start` 铸造新 EndpointId。`Target = (BootId, EndpointId)` 标识接收实例。进程内受监督重启可只替换端点，继续使用同一资源授予。 |
| `Revision` | 这份目录视图已应用到的日志 index，连同 ClusterId 用于观察和重连。普通续租会推进日志位置，资源的 GrantFence 仍取最初授予的那一条。 |

**认领和受理有两个时点。** `AcquireAll` 提交并应用后，全部认领进入 `Starting`，持有者才可激活资源写入代次、执行本域启动对账。必要子树和监听就绪后发布 `Ready`，才进入正常路由。`Suspend` 将受影响的名字退回 Starting 并保留授予。`Drain` 撤销路由、仍持有资源并允许在途工作收尾。提交 `Close` 或条件过期后资源才可再次授予。应用的 `Lost` 是本地受理门的终态，可能早于多数派确认释放。

A、B 同时申请 `example.archive.writer` 时，两条命令都可能被复制、提交。状态机按同一顺序应用，第一条若满足条件则写入 A 的所有权并返回 fence，第二条返回 `NameInUse`。检查与写入同属一次状态机变更。B 即使通过 Kameo 发现了 A，或者观察到 A 失联，也须等有效释放或过期，再通过一次新的认领取得所有权。

纯资源同样适用。例如归档程序可独占 `example.archive.writer`，在目标存储激活 fence 后以空端点集 Ready。管理者可以查到写者，申请者能区分“已有写者”和“此资源没有 RPC 端点”。这个用例由默认客户端完成。

## 3. 复制状态机与 API

状态机保存已应用位置、Raft 成员配置、集群租约策略、名字模式、活跃会话，以及每个名字的成员、阶段、授予代次和端点槽。会话保留最近一次已应用的命令序号、请求指纹、业务回执及最后获确认的续租 revision。应用命令时只消费日志携带的数据，所有副本得出相同结果。随机 UUID 在提交前生成，网络、时钟读数和外部业务动作留在状态机之外。

| 入口或命令 | 约定 |
| --- | --- |
| `register(boot, claims) → Registration` | SDK 先 `Open(boot)`，再对该 SessionId 发一条 `AcquireAll(claims)`。重复 Open 对同一主体的同一活跃 boot 返回已有会话，Open 本身只建立空会话。AcquireAll 在暂存结果中验证整组名字及模式，全部成功才一次写入。冲突返回具名错误，失败方持有零个新资源。注册回执含每个独占名的 fence。 |
| `ready(offers)`、`suspend(names)` | 验证会话、成员身份、独占 fence 及阶段。批量发布必要端点与 Ready 作为一条命令生效。若任一无效则整批拒绝。 |
| `replace_endpoint(name, slot, expected_id, replacement)` | 添加时检查槽为空，替换或撤销时比较当前 EndpointId，同时验证成员与授予。迟到的旧退出回报返回 `StaleTarget`，无法摘掉新端点。每槽保存协议标识与有界、可验证的寻址描述。 |
| `Renew(session)`、`ExpireIf(session, expected_renew_revision)` | 续租提交并应用才算成功，重复命令复用原续租回执。过期提议在应用时再次核对相同会话和续租 revision。仅命中时才回收整个会话的名字、组成员及其端点。 |
| `drain()`、`close(self)` | 本地先停止新受理，Drain 提交后从可路由集合移除。在途工作收尾期间继续续租。Close 按同一会话释放全部名字。重试关闭已结束的指定会话可报告 `AlreadyClosed`。 |
| `whereis(name)`、`members(group)` | 分别返回一个独占名字的就绪持有者或全部就绪组成员。成功的空结果、错误的名字模式、集群不可确认是三种不同结果。返回数据包括修订位置、端点及适用的授予代次。查名无就绪成员时，可用强读的 inspect 分辨名字缺席或持有者尚在 Starting。 |
| `inspect()`、`watch(name)`、`ownership().lost()` | inspect 可见 Starting、Ready、Draining 和最近确认修订。watch 先给快照，再给变化后的快照。lost 可由进程入口和本地受理门共同观察，一次触发，后创建的观察者也能看到终态。 |

**重试与响应丢失。** `Registration` 是唯一的会话命令发送者，用同一串行驱动协调续租、发布与退出。命令身份为 `(SessionId, seq)`，同一时刻最多一项待确认。当前序号及相同请求内容重放原结果，复用序号却改变内容、旧序号、跳号分别拒绝。成功和确定的业务拒绝均随状态保存。遇到 leader 转发、断连或超时，在截止时间内重新解析 leader，重发同一命令身份。未知结果不能生成新的 grant 或业务启动。驱动和重试均设时限，业务 handler 不占用会话驱动。

同一进程中的每个集群与 `BootId` 只允许一个注册驱动。重复调用在发送 `Open` 前返回 `RegistrationInUse`，多个调用者可克隆已有 `Registration` 共享驱动与受理门。

服务端将经过认证的命令送入 `Raft::client_write`，从应用回执取 `Granted`、`NameInUse` 等业务结果。RPC 已收包或 leader 已追加到本地，两者都不足以开始业务。每个会话的成功认领集合固定。同一集合再次确认返回既有 fence，变更职责须关闭后另开会话。Draining 对本会话是单向收尾，任何 Ready 都不能把它恢复为可接单。[OpenRaft 客户端写接口](https://docs.rs/openraft/0.10.1/openraft/raft/struct.Raft.html#method.client_write)

客户端分别返回确定拒绝（例如 `NameInUse`、`NameModeConflict`、`StaleFence`）、无法取得权威读结果（`Unavailable`）、已发送而执行结果未知（`Indeterminate`）和本地所有权终结（`Lost`）。已确认的争名失败若要再次竞争，须发起新的尝试。未知写入仍使用原会话和原序号，超过会话可恢复窗口后报告失权并转领域对账。

过期后任何携带旧 SessionId 的变更都失效。新的 Open 只能得到新会话，旧 Acquire 不会为其领权。因调用方取消或丢失注册回执，可能留有已授予、尚在 Starting 的成员。SDK 停止续租，能够确认原会话时尽力关闭，否则由已提交的过期命令清理。调用方只在收到有效授予后启动业务。`Drop` 不构成全局释放回执。

普通资源写者的拟议调用如下。示例的 `archive` 是使用方自己的存储，`serve_while_owned` 在启动和工作期间都观察本地安全期限与失权信号。正常停机先停止本地接单，再摘流、等待在途任务并显式关闭。

```rust
let directory = DirectoryClient::connect(cluster_id, seeds, identity).await?;
let resource = ResourceName::parse("example.archive.writer")?;
let mut registration = directory.register(boot, [Claim::exclusive(&resource)]).await?;
let grant = registration.grant(&resource)?.to_owned();
archive.activate_fence(&grant).await?;
registration.ready([Offer::resource(&resource)]).await?;
archive.serve_while_owned(registration.ownership(), &grant).await?;
```

### 会话故障与多数派

- **权威续租。** leader 只对已应用的 Open/Renew 建立本地单调计时。超过观察窗口才提议 ExpireIf。新 leader 取得多数派并追平已提交状态后，对继承的会话重新给足一个完整窗口。若更新的续租先应用，旧回收提议条件失配。换主或停摆可以延迟回收，不能提前改写持有者。每一批业务名字只需其进程的一份续租。
- **本地停权。** 客户端用已确认续租的**首次发送时刻**加本地安全窗口计算截止时间。窗口短于服务端观察窗，为超时、调度和时钟偏差留余量。重试同一续租或收到重复回包均不能重置首次发送时刻。首次授予也须有仍在窗口内的已确认会话。新受理及实际产生副作用前都检查本地单调时钟，进程从暂停中恢复时同样检查。到期、明确被回收或发现集群身份变化即关闭本地门，迟到的旧成功回复不能重新开门。
- **上线参数。** 例如首轮试验用服务端 15 秒观察窗、客户端每 3 秒续租、9 秒本地受理窗。观察窗在集群初始化时一致确定，客户端从已确认的策略取值。数值是待实测的部署选择。慢网和连续换主下优先允许暂时无人接单。跨系统写入正确性另由下游 fence 保证。
- **组成员。** 失权会撤销原目录 Target。纯组成员若提供自带并发保护的无状态 HTTP 入口，可依该入口自己的健康和授权合同继续服务，后台显式建立新会话并发布新 EndpointId。混合进程中任何必须独占的职责都遵循本地停权规则。

### 强读与观察

权威查询在 leader 使用 `ensure_linearizable(ReadPolicy::ReadIndex)`，等待读屏障生效，再在同一状态读视图中取得记录和 applied revision。少数派可以展示标记为陈旧的最后观察，新的权威查询返回 `Unavailable` 或超时。目录中的 Ready 表示已经提交的受理状态，实际拨号失败单独返回传输错误。[OpenRaft 读合同](https://github.com/databendlabs/openraft/blob/5ded220b5cebc1aef353845dfef28056490159e2/openraft/src/docs/protocol/read.md)

`whereis_with_revision` 和 `members_with_revision` 返回该次权威查询的集群、修订和值，成功的空结果也带修订。

watch 服务先订阅节点的 apply 通知，再取权威初始快照。发生并发变更时，按修订合并并重读。观察事件给出 ClusterId、applied revision 和当前集合，慢消费者可跳过中间视图。断线、leader 更换或游标落后于已压缩日志时先报告可见性中断，再在新 leader 上重取完整快照。同一集群只向前交付，不能把少数派旧缓存或断线解释成“现在无人持有”。业务需要可靠完成时使用自己的持久记录及对账。

## 4. 目录节点、网络与磁盘

**一个集群、一条历史。** 正式部署使用三个有独立持久卷的 voter，承受一台主机故障时应跨三个故障域。两个投票者在线可提交，单机开发可显式配置一个 voter。应用进程作为目录客户端注册和退出，更新服务登记。增减 voter 是受认证的管理操作，先加入 learner、追平再调用 `change_membership`。

**启动。** 初次部署固化 ClusterId、节点 ID、受信 seed 与各 voter 地址。在指定空节点执行一次显式 bootstrap，其他节点监听并接受复制。`initialize` 本地返回后还要等待首届 leader、多数派确认和目录状态可强读，才开放业务仲裁。普通重启使用原卷恢复，无多数派时继续寻找已配置的成员。旧备份无法证明保留全部已确认历史时，隔离旧写者，按新集群身份做显式灾备交接，并在下游重新绑定。同一名字不能同时接受两套集群历史。[OpenRaft 建群实现说明](https://github.com/databendlabs/openraft/blob/5ded220b5cebc1aef353845dfef28056490159e2/openraft/src/docs/cluster_control/cluster-formation.md)

**两条网络。** 目录节点实现 `RaftNetworkFactory/RaftNetworkV2` 与对应入站服务，使用专用内网 HTTPS 通道承载投票、追加日志、分段传输和安装快照。对等连接从静态 seed 或已提交的成员地址建立，建群不依赖业务名字查找。客户端 RPC 经另一监听面提供注册、查名和 watch。跟随 leader 重定向时核对集群身份。认证身份绑定会话，独占角色、组注册和 voter 管理按授权区分。Kameo swarm 单独传输业务消息，依据受信 peer 密钥鉴别节点。

拟议部署入口为 `gprocd serve --config voter-a.toml`，每台各配 `node_id`、`data_dir`、`raft_listen`、`client_listen`、集群身份以及受信节点证书。首次启动指定的管理客户端执行 `gprocd bootstrap --config bootstrap.toml`，经管理 RPC 将同一份初始投票配置交给一个已经监听的空节点。后续启动始终走 serve 恢复原卷。普通业务实例只需客户端 seeds、目标集群身份及其访问凭据。

**首版磁盘选择。** 每个 voter 独占本地数据目录，采用 RocksDB。复用 OpenRaft 官方 `log-rocks` 与 `sm-rocks` 示例的日志、写批和 checkpoint 组织方式，将 KV 示例的 apply 换成目录命令。确定可发布的依赖或固定引入必要的上游实现，保留许可与出处。原型验证过的内存例及正常关闭 WAL 回放仅作为行为参照。[官方 RocksDB 装配](https://github.com/databendlabs/openraft/blob/5ded220b5cebc1aef353845dfef28056490159e2/examples/raft-kv-rocksdb/src/lib.rs) · [状态机与 checkpoint](https://github.com/databendlabs/openraft/blob/5ded220b5cebc1aef353845dfef28056490159e2/examples/sm-rocks/src/state_machine.rs)

- `RaftLogStorage` 按引擎合同保存 vote、日志、截断/清理位置及所需提交元数据，串行化相关 IO，在真实持久化后才调用 flush 回调。对写入、恢复或校验错误显式报告并停止该节点的仲裁服务。
- `RaftStateMachine::apply` 在同一持久写批内提交领域变更、幂等回执、last_applied 和适用的最后成员配置。批内后一个条目能看到前一个条目的效果。写成功后才回复应用结果，恢复只回放尚未应用的已提交条目。
- 快照从同一已应用位置捕获会话、续租、名字、组、端点、fence、去重回执和成员配置。分段接收写暂存目录，校验完整性、ClusterId 和日志位置，再原子激活新 checkpoint，随后按 OpenRaft 规则压缩日志。安装中断从原有效状态恢复，既有 grant index 不倒退。

## 5. Kameo 本地监督与远程寻址

业务名字由 GPROC 查一次，调用随后在 Kameo 节点间直接传输。应用持有本地 Kameo 监督树，选择需要跨进程调用的 actor 进行导出。资源所有权、actor 的本次激活、业务消息的确认点分别由 GrantFence、Target 和 handler 回执表达。

```mermaid
sequenceDiagram
    participant A as 服务节点
    participant D as GPROC 目录
    participant C as 客户端
    A->>D: AcquireAll 申请独占服务名
    D-->>A: 多数提交并应用，返回 fence
    A->>A: 初始化资源并启动服务 actor
    A->>D: Ready 发布 Target 和远程引用
    C->>D: whereis 查询服务端点
    D-->>C: 返回就绪端点
    C->>A: Kameo ask，携带 Target 和 request_id
    A-->>C: 返回 handler 的业务回执
```

1. **初始化。** 应用用 Kameo `remote::Behaviour` 构建 libp2p swarm，成功执行一次 `try_init_global()`，持续驱动网络事件并确认本端监听。部署使用持久 peer 密钥、受信 peer 和可达 multiaddr。目录服务本身可以在 Kameo 尚未启动时选举、恢复和服务客户端。
2. **发布。** Manager 持有 gateway 的强引用并等待 `wait_for_startup_with_result`。gateway 在每次激活时生成 EndpointId，不能复用监督工厂参数中的旧值。适配器对本地引用调用 `into_remote_ref().await`，用 MessagePack 和上游 serde 编码原生 `RemoteActorRef<A>`。将 `A::REMOTE_ID`、允许的 peer、地址和引用字节放入本次端点描述，随 Ready 或有前置条件的端点替换命令提交。初次按此方式登记时，Kameo 的远程入站注册表只保存弱引用。[导出与 serde](https://github.com/tqwewe/kameo/blob/v0.22.2/src/actor/actor_ref.rs) · [自定义 swarm](https://github.com/tqwewe/kameo/blob/v0.22.2/examples/custom_swarm.rs)
3. **调用。** `KameoBridge::resolve::<A>` 核对槽协议、actor 类型、边界和 peer 身份，按上游 serde 还原远程引用，校验引用所含 peer 与广告、认证连接一致。应用连接或复用该 peer，再调用 `ask` 或 `tell`。同一全局名字无需在 DHT 再裁决一次。双方共享明确的 `RemoteActor`、`#[remote_message]` 处理器及序列化合同。
4. **接收与重启。** handler 在受理前核对 Target、当前本地受理门、需要的 fence 和主体权限。原生远程引用只编码 actor ID，peer 密钥复用和监督重启都有旧引用误投的机会。旧实例的退出通知只能撤回匹配的 EndpointId。Manager 串行处理发布与撤下。仅 gateway 重启时可保留原 grant。丢失会话时先关本地受理再恢复，监督重启不能绕过门禁。[ActorId](https://github.com/tqwewe/kameo/blob/v0.22.2/src/actor/id.rs) · [监督重启次序修复](https://github.com/tqwewe/kameo/commit/1b6bffb6d0fdc05492349c08cd3727621a810ed7)
5. **回复。** `tell` 成功表示接收邮箱接纳，`ask` 成功只表示收到 handler 约定的回复。发送后超时可能已经执行，业务调用用原 request_id 查询或幂等重试。同一节点上的调用仍可使用本地门户和 `ctx.forward`。一个 actor 的网络断连本身不会向另一个节点授予资源。[远程收发实现](https://github.com/tqwewe/kameo/blob/v0.22.2/src/remote/_internal.rs)

调用侧示意，`whereis`、`bridge` 及业务消息为拟议接口。目录结果含 ClusterId、BootId、槽的 EndpointId 和适用 fence。

```rust
let member = directory.whereis(&service_name).await?.ok_or(ServiceUnavailable)?;
let route = bridge.resolve::<ServiceActor>(&member, "rpc")?;
connections.ensure_peer(&route.peer, &route.addresses).await?;
let message = ServiceRequest { target: route.target, request_id };
let receipt = route.actor.ask(&message).await?;
```

Kameo 0.22.2 的 `remote` feature 会改变其本地注册和查询接口。同一 Cargo 构建图中的依赖共享 feature。使用适配器的应用需要验证其本地名字调用与远程功能在同一构建中正常工作。独立双进程示例使用 Kameo 的公开接口，替换 gateway 时等待旧实例的关停结果。[feature 条件编译](https://github.com/tqwewe/kameo/blob/v0.22.2/src/lib.rs) · [注册接口](https://github.com/tqwewe/kameo/blob/v0.22.2/src/actor/actor_ref.rs#L130-L187)

示例用 `SignedMessage` 将业务负载签名后交给 Kameo。签名覆盖消息标识和带有 Target、fence 与请求身份的负载。接收方按配置把验签通过的 peer 映射到主体，再执行受理检查。回执查询和控制请求采用同样的身份绑定。

## 6. 可选 `cache` 模块的进程内缓存与跨节点共享

**需要新增的是缓存的数据读写、路由和复制。** 现有 `DirectoryClient::whereis/members/watch` 能找到当前持有者、组成员及其端点，`Registration::grant/ownership` 提供授予代次与本地受理门，`KameoBridge::resolve` 能还原远程 actor 引用。目录 watch 交付名字视图，允许合并观察结果。逐条键值、删除记录、数据快照和可重放的变更批由新的缓存组件处理。缓存命中、填充和淘汰都在数据通道完成，首版可以直接复用现有目录命令。[已有构建特性](../Cargo.toml) · [目录客户端](../src/client/directory_client.rs#L144) · [目录观察事件](../src/client/watch_event.rs) · [注册句柄](../src/registration/registration.rs) · [Kameo 端点](../src/kameo_remote/kameo_bridge.rs#L91)

### 6.1 同一套内存读取，三种放置方式

配置单位是**数据集**。调用方给出命名空间、访问范围、键和值的编码、放置模式、容量和数据源。库可以处理任意授权数据集。每个应用进程嵌入一个 `CacheRuntime`，同一数据集的多个调用者共享本进程的一张表。L1 和复制式 L2 使用相同的本地读路径，差别是缓存变更的传播范围。

**本地缓存首版采用 Rust 标准库。** 每个数据集用 `HashMap` 保存键值，用一把 `std::sync::RwLock` 保护表及其已应用的数据游标，同进程的句柄通过 `Arc` 共享该视图。`get` 持读锁查表，取到值的共享句柄后释放锁。复制式 L2 在一次写锁内应用同一批增改删并推进游标，多键一致读在同一读锁内完成。全量快照在锁外构建并追平，再持写锁替换完整视图，旧表在锁外释放。网络收发和解码也在锁外进行。

| 拟议 `CacheMode` | 值的放置与读取 | 一次增、改、删的作用范围 |
| --- | --- | --- |
| `Local`（L1） | 直接查本进程的内存表，应用可按需加载，也可装入全部数据。 | 本地缓存操作只作用于这个进程。 |
| `Sharded`（L2） | 按键找到逻辑分片。本进程持有该分片时本地读，其他进程直连持有者。 | 由相应分片处理读缓存和填充，权威写入按该数据集的写入合同提交。 |
| `Replicated`（L2） | 在该数据集的授权集群内，**每个节点进程的内存里都有全部键和值**。同一机器上的两个节点进程各有一份。就绪后普通读直接查自己的表，网络和 IPC 请求数均为零。 | 任一获授权进程均可提交变更，源端排序后将新增、修改和删除传播到全部副本。 |

例如 A 和 B 在同一台主机上，A 更新字典中的一个键。选择 Local 时只有 A 的缓存变。选择 Replicated 时 A、B 都应用这次变更，此后各自就地读。复制态的数据集用这一张表同时提供本地读取，不再为相同键值维护第二份 L1。全量的范围由声明的数据集及其授权边界确定。一个键若声明保存正文，副本须持有正文后才算完整。

### 6.2 面向使用方和数据源的合同

以下为拟议 API。现有目录客户端可以独立构建，启用 `cache` 的进程可独立于 `server` 使用。唯一 actor 适配仍为 Kameo。

| 入口 | 合同 |
| --- | --- |
| `CacheRuntime::attach(spec, source) → DatasetCache` | 根据 Local、Sharded 或 Replicated 装配。Local 可只用本地内存。集群模式核对授权、数据集身份、编码和放置配置。同一进程重复打开相同配置时复用已有视图。 |
| `get(key)`、`wait_applied(cursor, deadline)` | Local 和就绪的 Replicated 普通读只访问进程内存。分片模式在目标分片属于其他进程时向属主查询。完整副本可回答“在本修订缺少该键”。未装载、追赶失败、无权限、按需缓存未命中分别反馈。写后读可先等待本地应用到指定游标，超时按调用方策略报错或显式读权威源。 |
| `put/delete` | Local 的缓存写就地生效。集群变更带原请求身份送到数据集权威写入路径。成功回执带数据游标，指明是纯缓存写者已采纳还是持久后端已提交。超时后按原请求身份查询或幂等重试。源端确认与所有进程追平是两个独立的完成条件。 |
| 回源与 `DatasetSource` | 按需缓存可只接 `load(key)` 回源函数。全量复制的源须提供 `open_snapshot()`（一致全量视图和游标）、`changes_after(cursor)`（可补读的有序变更批）及 `head()`（已提交位置）。同一事务的多键变化作为一个完整批提供。持久数据从同一提交边界产生变更，覆盖所有合法写方。 |
| `status()` | 返回本进程对该数据集的初始化、追赶、就绪或中断状态，以及已应用数据游标。调用方可以按数据集判断是否开放本地读取。 |

**三个标识各管一件事。** 目录 `Revision` 给名字视图排序，`GrantFence` 证明谁取得了资源授予。`DataCursor` 由数据源提供，标识同一数据集、同一份历史中的提交位置。源重启后能证明历史连续即可续读。从头重建的源建立新的历史身份，旧游标触发重新装载。一次缓存变更批携带前置游标和结果游标。接收者据此前后关系判断连续性，允许权威存储的位置本来就不连续编号。[目录修订](../src/id/revision.rs) · [授予代次](../src/resource/grant_fence.rs)

集群写者通过约定的独占源名发布端点。任何获授权的进程都可以调用 `put/delete`，写入由该端点受理或转给权威存储。数据接收方核对数据集、源端 Target 和历史身份。源端失权后停止受理依赖该权力的写入。外部持久资源按自己的事务激活并核对新的 fence。应用取得的是只读本地视图，通过缓存 API 或接入同源提交日志的写入口产生可传播的修改。

缓存宿主在装载和监听完成后，用一个批量命令发布所持名字的 `data` 槽并置为 Ready。停止时只撤回本次激活的槽，撤回最后一个槽时名字回到 Starting。源端已确认的写回执独立于视图追赶结果。便捷写入遇到不确定结果会返回原 `ChangeRequest`，调用方可用 `submit` 重试。调用方自行取消或设置等待期限时，可在调用前建立并保留该请求。

`rgproc::cache` 负责通用的发送端与接收端，以及一个保留有界变更窗口的内存源，供纯缓存用途和独立示例使用。每个集群数据集有一条权威写入路径，条件写在源端原子校验预期修订，成功后产生变更批。若内存源丢失全部状态且无重建材料，调用端收到数据集不可用，显式重新初始化后使用新历史身份。需要持久确认时，由外部存储适配器实现数据源和写入合同。Redis（L3）可作共享回源缓存，数据库、文件或对象存储（L4）可作持久权威，具体客户端和事务归使用方。目录 voter 本地的 RocksDB 专用于目录状态。

### 6.3 分片发现与故障接管

1. 每个数据集约定稳定的键编码、哈希规则和正数逻辑分片数。首版取规范键字节的 SHA-256 前八字节按大端解释，再对分片数取模。同一键在各进程上得到相同分片。分片映射到约定的独占资源名和端点，部署变更分片布局时须显式重建路由和缓存。
2. 在进程的初始 claims 中声明需要持有的源或分片属主名，多个逻辑分片可归同一属主服务。现有 `AcquireAll` 上限为每会话 64 个名字，已有持有者只能确认同一集合。把缓存宿主的名字与应用的其他 claims 一次规划，数据键只在缓存数据面出现。分片转移时等待原授予释放或过期，由带有新 claims 集合的会话认领。[现有批量认领约束](../src/server/state_machine/acquisition.rs#L20)
3. 客户端用 `whereis` 取得目标，可复用路由。端点变化或旧 Target 遭拒时重新解析。同键并发未命中由属主合并回源。接管者激活新 fence 后再做需要独占权的写入，在缓存冷启动时按策略从已授权的下层重建。数据源已经更新而旧填充迟到时，按数据游标拒绝旧结果，防止覆盖新值或复活已删除的键。跨分片的原子业务写交给能提供该事务的数据源。

### 6.4 全量复制与进程内就绪

1. **每进程加入。** 配置为全集群复制的数据集，由授权集群的每一个应用进程启动本地副本。进程通过目录发现有权的源和数据端点，主动订阅。首版数据端点以经过认证的 HTTPS 服务分片读写、快照分页和有界变更流，复用 TLS、端点身份与 Target 校验。请求和数据流按数据集的授权范围校验。若发布副本的目录组，只在该进程完成装载后宣告其可读。普通读直接访问本地视图。
2. **无缺口启动。** 源给出修订 `R` 的一致快照，以及能从 `R` 之后续读的变更位置。在本进程暂存表中完整装入快照，同时保留或订阅装载期间的所有变更。取一个确定的已提交屏障 `H`，从 `R` 按序补到 `H`，再一次性发布完整视图和已应用游标。装载中的半张表不可作为本地查询结果。
3. **持续复制。** 每批增改删一起应用，读者只能看到该批之前或之后的完整视图。重复批幂等，旧游标不倒退。传输对象引用时，取回并校验声明的完整值后才推进游标。删除随变更传播，清除旧值。有全局含义的到期按数据源约定传达。不能用逐键失效后懒加载来冒充整集副本。
4. **断线与容量。** 断线时标记失去连续确认。只有调用方允许旧读时才返回带游标的上一份完整视图。重连从已应用游标续读，若变更已压缩、历史身份变化、缺批无法补齐或快照传输中断，则重新拉取一致快照并原子切换。慢副本使用有界缓冲和回源，独立追赶。完整集合超出内存预算时报告容量错误、撤销该数据集的就绪状态。就绪的全量副本必须保留其全部值。

本地就绪表示“已完整应用到该游标”。需要读到自己的刚提交写时使用 `wait_applied`，要求此刻权威最新时由数据源确认。对授权范围发生变化的数据集，进程撤销相应读取资格并清理副本。要求即时确认授权时由权威端检查。目录连接中断或复制源重启各自报告实际影响。每进程内存按数据集的解码后大小核算，并为快照构建和切换的峰值留出容量。

`get_stale` 在同一个读锁中返回值和视图游标。变更批无法完整装入预算时保留上一份完整视图并撤销就绪。默认 Local 内存源在提交前检查当前数据的解码容量。

## 7. 实施批次与验收

| 批次                | 实现与依赖                                                          | 可观察的完成条件                                                                                                                                                       |
| ----------------- | -------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| G1 · 独立包与状态机      | 建独立 Rust 包，定义命令、状态、回执及纯 apply。默认客户端、server、kameo-remote 的特性分开。 | 用 workspace 外的普通 Rust 程序消费打包产物。默认客户端独立于服务端存储和 Kameo。用确定性 fixture 验证未登记名字的首次创建、组共存、模式冲突、整组认领失败零占用、重放原回执、旧会话和旧 fence 遭拒。                                         |
| G2 · 持久 voter 与组网 | 实现日志、状态机、快照、受信 Raft RPC 和薄 `gprocd`，接入真实 OpenRaft。G2 依赖 G1。    | 三个独立 OS 进程，各有独占卷。两客户端同时认领只有一项业务成功。授予后杀 leader 并从新 leader 强读相同持有者。回包丢失按原命令重取同一 fence。少数派无法确认新授予。测试首次成员日志刷盘故障、快照安装中断、日志压缩及全组重启，逐项核对 last_applied、成员、fence 和去重结果。 |
| G3 · 会话、读取与观察     | 接通续租驱动、ExpireIf、接纳门、正常摘流、ReadIndex 与带 revision 的 watch。依赖 G2。  | 人为交错续租、换 leader、过期、接管、旧释放。隔离 A 后 B 获授新代次，模拟下游写入端拒绝 A。监听断线时压缩日志，重连所得集合与强读一致。目录不可达、名字不存在、实例正在启动分别可见。                                                             |
| G4 · Kameo 适配器    | 独立示例进程分别发布与解析原生引用，同一份显式消息合同直接 ask。依赖 G2/G3。                    | 两进程有不同 peer 和 BootId。进程复用同一 peer 密钥重启、仅 gateway 重启、旧退出迟到，新 Target 可调用，旧 Target 产生零业务副作用。类型与 peer 错配、拨号不通和已发送但回复丢失分别可诊断。                                        |

G1–G4 是目录与 Kameo 适配的验收范围。新增缓存单独按 G5–G7 交付。

| 新增批次 | 实现与依赖 | 可观察的完成条件 |
| --- | --- | --- |
| G5 · 进程内缓存与数据合同 | 增加可选 `cache`、`src/cache/` 及数据集、三种模式、数据游标和变更批类型。先交付 §6.1 的共享内存表、Local 模式、权限隔离、有界内存源与外部源接口。 | 独立消费者仅启用 `cache` 即可构建。A、B 是同机不同 OS 进程，Local 下 A 的增改删只影响 A。并发句柄共享同一张表，多键一致读取得同一修订的值与游标。验证条件写冲突、原请求重试、数据源确认与持久回执的区别。 |
| G6 · 分片缓存 | 在 G5 与 G3 上实现稳定键路由、端点发布、分片读写、冷分片恢复及失权处理。 | 同一批键在各进程算得同一组分片。属主本地读、非属主直接访问正确端点。杀掉属主后重新认领，旧 Target 与旧 fence 被拒。迟到的回填不能覆盖新值或撤销删除。 |
| G7 · 全量进程副本 | 在 G5 与 G3 上实现快照、可续读数据流、后台追赶、原子切换和最低修订等待。与 G6 共用本地表和数据通道，两种放置策略可分别验收。 | 至少三个同机独立 OS 进程各装入**全部键值**。任一进程提交增改删，追到同一游标后逐键和值一致。覆盖装载中写入、事务内多键变更、重复/乱序/漏批、断线补读、游标过期后重装、进程重启、容量不足。对就绪副本逐进程验证普通命中和已知缺键的读调用均产生 **0 次网络及 IPC 请求**，后台同步流量另计。 |

交付时记录构建 feature、版本、进程身份和数据集游标。G5–G7 另测本地读尾延迟、远程分片读取、每进程内存与装载峰值、传播延迟和补齐时间。数据集解码大小为 `D`、节点进程数为 `N` 时，全量模式的常驻值约占 `N × D`，尚需计入结构开销与重装峰值。本次修订是实现计划，缓存功能、多进程行为和性能数据尚待实现验证。
