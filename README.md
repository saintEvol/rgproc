# rgproc

GPROC 用 OpenRaft 仲裁全局名称与资源所有权。默认特性提供目录客户端。可独立启用 `server`、`kameo-remote` 和 `cache`。

## 运行中逐名认领与释放

当前工作树在 `9fac3c5` 上增加了 `DirectoryClient::register_dynamic`、`DynamicRegistration` 和 `NameOwnership`。调用 `claim` 获取独立准入句柄，用原始 `Hold` 发布、暂停或释放该代。一个名字的释放不关闭同一会话里的其他名字。普通 `register` 与 `AcquireAll` 的固定集合语义保持不变。

详见[动态会话协议、接管顺序和复核](docs/incremental-claims.md)。清单版本仍是 0.2.0。使用新命令前，所有投票进程、学习者和相关客户端都必须包含本扩展，不能用旧版同名二进制替代。

## 权威查询的读屏障

当前工作树为 `whereis`、`members` 和 `inspect` 增加单监听器合并。多个读请求只有在本轮 `ReadIndex` 发起前登记，才能共用同一次多数派确认。开始确认后到达的请求进入下一批。每个请求仍单独从状态机读取自己的值和版本。这里没有缓存已有的成功结论，也没有放宽 `inspect` 的陈旧标记。

代码在 [lookup_barrier.rs](src/server/client_api/lookup_barrier.rs)。同一批最多 64 个请求，使用一次调度让出收集同行请求。该优化保持投票、租约、写日志和会话命令不变。可用 `cargo test --release --locked --features server --lib lookup_barrier` 验证。仅在诊断时启用 `RUST_LOG=warn,rgproc::server::client_api::lookup_barrier=debug`，读取 `rgproc_lookup_batch` 记录的每批登记数。

## 发行包

用 Rust 1.94.1 或更新版本运行 `cargo package --locked --features server`，生成并验证 `target/package/rgproc-0.2.0.crate`。清单固定 crates.io 的 OpenRaft `0.10.2`，其中包含首次成员日志刷盘、跳过快照的确认及日志 I/O 进度三项修复。

验收时在新目录解包，再从包内运行 `cargo nextest run --locked --features server`。首次构建由 Cargo 获取锁定依赖，缓存齐全时可加 `--offline`。

如需源码归档，用 Python 3.11 或更新版本运行 `python3 scripts/package-source.py`，生成 `target/package/rgproc-0.2.0-source.tar.gz`。归档保留同一份清单和锁文件。

## 使用接口

- 要保留空的目录查名结果及其版本，使用 `whereis_with_revision` 或 `members_with_revision`。
- `DatasetCache::get_stale` 返回含 `value` 和 `cursor` 的 `StaleRead`。从 `CacheError::Indeterminate` 取出原请求，用 `submit` 重试。
- 数据源确认写入后即可取得回执。需要从本地视图读到该次写入时，先用回执游标调用 `wait_applied`。
- Kameo 示例的服务配置用 `caller_peer` 指定 `caller` 对应的 peer。使用签名消息的发送方和接收方需要采用同一消息合同。
- `SwarmConfig::request_timeout` 是一次请求在线上至多占用的时长，呼叫方与接收方同一含义，缺省 10 秒（`SwarmConfig::DEFAULT_REQUEST_TIMEOUT`）。呼叫方经 `reply_timeout` 约定等待更久时，两侧 swarm 的该值都须不短于这个等待：否则请求先在传输层被截断，较晚的回包丢失，呼叫方只能按原请求 ID 查结果。

缓存宿主使用新增的批量目录命令发布与撤回端点。部署时，运行这些命令的宿主和 directory voter 使用同一版本。

## 按名认领许可

在主体能力位之外，目录保存一张许可表：被点名的主体只能认领精确授予它的 `(名字, 模式)`。部署方用 admin 能力经 `/v1/admin/claim-permissions` 按主体整体替换许可，SDK 入口是 `AdminClient::claim_permissions` 与 `AdminClient::set_claim_permissions`。

- `AcquireAll` 在同一 Raft 状态机内按已生效的许可校验整批：一项越权，整批以 `ClaimNotPermitted` 拒绝，不占任何名字。同名错模式同样算越权。
- 许可随状态持久化，随快照恢复，换主不丢。它不追溯已持有的名字：变更在用主体的许可前，部署方先摘流、释放或隔离原持有者。
- 替换带版本比较（`expected_revision` 为调用方读到的位置）：迟到的变更以 `StalePermissions` 拒绝且不生效；同一请求重发返回当前状态。空列表表示该主体什么也不能认领。
- 许可表未点名的主体维持原能力位校验，共用同一目录的多个部署各自只管自己的主体。

## 会话持有者绑定

每次启动在进程内生成一把临时 Ed25519 签名密钥，`Open` 提交其公钥，目录把 `(主体, 启动, 会话, 公钥)` 一并绑定。此后该会话的每条命令和续租都带 `HolderProof`，状态机在应用日志时逐条验签。

- 同一 `(主体, 启动)` 换公钥以 `HolderMismatch` 拒绝。复用同一部署证书的其他启动无法更换公钥、续租、发命令或关闭会话（`ProofInvalid`）。证明校验先于任何记录：冒充者失败后，序号仍留给合法持有者。
- `whereis`、`members` 与 `inspect` 返回持有者的 `principal`、`boot`、`session`、`phase`、`holder`（公钥）与 `fence`。资源端用 `HolderChallenge::mint` 发一次性挑战，持有者以 `Registration::prove_activation` 应答，资源端以 `verify_activation` 对照确认视图验签：重放、另一主体、旧启动、已摘流、陈旧视图、未绑定与错误签名均在存储屏障之前被拒绝。
- SDK 每个启动每集群保留一把密钥，重试的 `Open` 沿用原绑定。节点若未绑定公钥就开会话，SDK 以 `Protocol` 错误失败，不留下无法证明的会话。
- 升级：0.1.0 写下的会话记录与日志条目可直接读取。未绑定的旧会话按原样受理，直到同一启动的重复 `Open` 呈现公钥完成绑定。0.1.0 的 voter 与客户端不认识 `holder`/`proof`，所有 voter 与客户端须一同升级到 0.2.0。

[设计与实施计划](docs/GPROC_RUST_LIBRARY_DESIGN_AND_IMPLEMENTATION_PLAN_2026-11-26.md)
