# GPROC Rust 库实现交付记录

> 本记录保留 2026-11-29 18:47 验收时的实现和当时的限制。后续设计复核已修改租约恢复、会话驱动、watch、Kameo 鉴权与缓存合同。当前的源码包、调用接口与部署边界见 [README](../README.md)。

日期：2026-11-27；2026-11-28 增补第二天的完成度审计与目录侧审查（第 8.2 节），同日晚到 11-29 凌晨增补第 14–17 轮审查、计划 §3“本地先停止新受理”的补全及其后的修复（第 8.2.3 节），2026-11-29 增补第 18–40 轮审查及其修复（第 8.2.3 节）与终止条件的更改，验证数字于 2026-11-29 18:47 对最终代码重跑。依据：[GPROC_RUST_LIBRARY_DESIGN_AND_IMPLEMENTATION_PLAN_2026-11-26.md](GPROC_RUST_LIBRARY_DESIGN_AND_IMPLEMENTATION_PLAN_2026-11-26.md)（下称“计划”）。分支：`gproc-implementation`，所有改动在工作区中，未提交。

本记录只写实际运行得到的数字和结论。读命令是从一个 `zsh` 里一段一段抄下来的，行首的 `$ ` 提示符是后加的，不是命令的一部分。测量机器同时跑着别的重负载，所有时间数字只表示量级。

## 1. 结论

- 计划第 7 节的 G1–G7 七个批次都已实现，每一项“可观察的完成条件”都有对应的测试，见第 5 节。
- 8 种特性组合下 `cargo clippy --all-targets` 零警告、零发现，各组合的测试全部通过（2026-11-29 18:47 对最终代码）；11-29 凌晨对当时的代码另跑过 `cargo check --all-targets`，零警告。见第 3 节。
- 打包产物在 workspace 之外被两个普通程序消费，分别只用默认特性、只用 `cache` 特性，见第 4 节。
- 实现后做了 11 轮独立的只读审查（每轮一至两个审查者），范围是进程内缓存与数据通道，逐轮修复、回归，见第 8.1 节。
- 2026-11-28 对照计划全文做了一次完成度审计，并对目录侧（G1–G4：状态机、Raft 节点、客户端 API、管理面、目录客户端、会话驱动、watch、Kameo swarm）又做了六轮独立审查（第 12–17 轮），见第 8.2 节。审计找到 5 个缺陷，测试撞见 1 个，六轮审查找到 9 个（第 12–17 轮依次 4、2、1、1、1、0），按计划 §3 补全 `drain()` / `close()` 与为它补测试时又发现 5 个；另有 38 项风险和若干备注：缺陷全部修复并有测试；风险全部处理，其中没有确定性测试的几项在第 9.4 节逐条列出。其中有三个值得单独说明：
  - 增减 voter 此前根本走不通（状态机不回复成员日志的提议者），计划第 4 节的这一条只有代码、没有任何测试；
  - 第二轮审查发现，G2 的“回包丢失按原命令重取同一 fence”的两条测试此前是空过的（测试代理从未真正扣住应答）；现在代理按 TLS 记录头区分请求与应答，并用变异检查证明这两条测试确实依赖“重放原回执”；
  - 第二轮审查还发现，我在第一轮修复里引入了一个缺陷（Kameo swarm 重试启动后不是全局 swarm），已改正。
- 2026-11-28 晚，对第 13 轮修复做了第 14 轮独立审查：服务端没有缺陷，3 项风险、8 条备注；客户端 1 个缺陷、2 项风险、6 条备注，全部处理。同时补上计划 §3 的一条要求——`drain()` 与 `close(self)` 要“本地先停止新受理”，此前两者都没有做到：`drain()` 只在目录应用之后才关本地闸门，`close()` 在途时本地闸门一直开到租约到期，期间名字可能已被释放并被别的会话接管。为这些改动补测试时又撞见三个缺陷：没有任何节点接手的命令白白消耗了序号，此后该会话的每条命令都被拒为 `SequenceGap`；learner 还没被集群提交就被报成“已加入”；重发的 `add_learner` 在成员变更仍在提交时被拒。全部修复。对这批修复又做了第 15 轮独立审查：服务端没有缺陷（2 项风险、7 条备注）；客户端 1 个缺陷（**是我在补全 §3 时引入的**：`drain()` 调用两次时，后一次没人接手会把已经排空的会话的本地闸门重新打开）、3 项风险、7 条备注。全部处理。随后只针对第 15 轮的修复做了第 16 轮审查：服务端没有缺陷，但指出我第 15 轮给 `change_voters` 加的重试循环有两个风险（`change_membership` 总会等到变更提交，两步的变更被超时丢在半路会让集群停在联合配置里）；客户端 1 个缺陷（**同样是我在第 15 轮修复里引入的**：watch 的 `answered` 只在快照时清零，有了视图之后就再也报不出 `ClusterMismatch`）、1 项风险（多线程运行时下第二次 `drain()` 的竞态）。全部处理。再针对第 16 轮的修复做了第 17 轮审查：**两边都没有缺陷**，只剩低风险（遗留行为或需要多线程竞态、特殊地址才触发）和备注。此后不再把风险当作“已知限制”保留（例外是第 33 轮的双驱动风险：两个驱动在会话的定义之外，保留并在 9.2 说明）：三项曾被保留的风险（两步成员变更停在联合配置、多线程运行时下第二次 `drain()` 的窗口、`bootstrap` 冲突检查看到联合配置的并集）已消除，再对第 17 轮之后的全部改动做第 18 轮及以后的审查，循环到某轮不再报告任何问题为止，见第 8.2 节。第 18–37 轮见 8.2.3：20 轮里找到 6 个缺陷（第 20、22、23、33、35 轮，第 35 轮两个），其中 5 个出在我自己前一轮的修复上（没生效或引入了新问题）；第 36–40 轮在代码与测试上没有缺陷与风险（第 38–40 轮只有记录与注释上的缺陷，依次 14、5、3 处，都已处理）；审查循环按用户的决定在第 40 轮之后结束，最终状态的验证范围见 8.2.3 末尾。第 37 轮之后，终止条件改为“某轮在代码和文档对行为的陈述上都不报告缺陷与风险；纯措辞精度的备注照修，不再因此要求一轮全新的审查”（用户决定）。
- 每一处修复都做了变异检查：把修复还原，确认对应的测试会失败。第 12 轮之后共 141 条，最终代码上全部检出，见第 3.1 节。
- 第 9 节列出与计划的偏差、已知限制和没有验证到的部分。

## 2. 构建与版本

### 2.1 工具链与机器

| 项 | 值 |
| --- | --- |
| rustc | 1.97.1（8bab26f4f 2026-07-14） |
| cargo | 1.97.1（c980f4866 2026-06-30） |
| cargo-nextest | 0.9.146 |
| 操作系统 | macOS 27.2.1，arm64 |
| 处理器 / 内存 | Apple M5 Pro，18 核，64 GiB |

### 2.2 包

| 项 | 值 |
| --- | --- |
| 包名 / 版本 | `rgproc` 0.1.0，edition 2024 |
| `rust-version` | 1.94.1。实测：全部特性在 1.94.1 上构建通过；默认特性与 `cache` 单独也能在 1.88 上构建，`server` 不能（固定的 OpenRaft 提交在 1.88 上编译失败） |
| 特性 | `server`、`kameo-remote`、`cache`，默认不开任何特性 |
| 产物 | `target/package/rgproc-0.1.0.crate`，535 个文件，2.1 MiB，压缩后 529.3 KiB（2026-11-29 18:46 对最终代码重新打包） |

关键依赖（`Cargo.lock`）：openraft 0.10.1（固定到 git 提交 `5ded220b5cebc1aef353845dfef28056490159e2`）、rocksdb 0.22.0、kameo 0.22.2、libp2p 0.56.0、tokio 1.54.1、hyper 1.13.0、hyper-util 0.1.21、reqwest 0.12.28、rustls 0.23.46、tokio-rustls 0.26.6、rmp-serde 1.3.1。

## 3. 验证结果

完整的一遍对 8 种特性组合各跑：

```sh
cargo check --locked --offline --all-targets [--features …]
cargo clippy --locked --offline --all-targets [--features …]
cargo nextest run --locked --offline [--features …]
```

| 特性 | check 警告 | clippy 发现 | 测试 |
| --- | --- | --- | --- |
| （默认） | 0 | 0 | 94 / 94 |
| `server` | 0 | 0 | 219 / 219 |
| `server,kameo-remote` | 0 | 0 | 251 / 251 |
| `cache` | 0 | 0 | 196 / 196 |
| `server,cache` | 0 | 0 | 344 / 344 |
| `kameo-remote,cache` | 0 | 0 | 203 / 203 |
| `kameo-remote` | 0 | 0 | 101 / 101 |
| `server,kameo-remote,cache` | 0 | 0 | 376 / 376 |

这张表是 2026-11-29 18:47 对最终代码跑出来的（机器 1 分钟负载 4–10；11-29 凌晨对当时的代码也跑过一遍，组合与结果的形式相同、数字更小）。这一次每个组合只跑了 `cargo clippy --all-targets` 与测试：clippy 的输出里没有任何警告与错误，`cargo check` 的警告若非零也会出现在其中。`cargo fmt --check` 没有差异。负载高时有一部分测试会因超时失败，见 9.3。

全特性下的 376 个测试 = 182 个 crate 内单元测试 + 194 个集成测试。crate 内的 182 个中 40 个在 vendored 的 `src/server/storage/dir_transfer/`，其余 142 个分布在 cache 的表格、副本循环、数据通道、监听器，以及目录侧的日志存储、状态机存储、租约表、回收的判断、租约策略、网络层（快照传输的停滞判定与应答时限）、受理闸门、会话驱动、seed 与地址校验、Kameo 拨号等模块。2026-11-27 的基线是 226 个，之后新增 150 个。

布局约定（按 `.agents/skills/octopus-rust-development/SKILL.md`）的检查结果：`src/` 下没有 `mod.rs`；每个文件最多一个具名类型（脚本数到两个的五处：三处是 serde 实现里的辅助类型——`DataCursor` 的 `Visitor`、`LeasePolicy` 反序列化里的 `Said`、`validated.rs` 宏里的 `Visitor`；一处是函数内部的两个私有类型（`snapshot_load.rs`）；一处是测试文件里的帮助类型（`client/watch/tests.rs`））。超过 500 行的文件只有一个：`src/server/storage/directory_state_machine.rs`（511 行），其中 68 行是它自己的测试；其次是 `src/client/watch.rs`（454 行）。`src/registration/session_driver.rs` 当天一度到 568 行，先把“节点的应答对这个命令意味着什么”（`answered.rs`）、无人持有时的关闭（`unattended_close.rs`）、在途项自己的尝试（`inflight.rs`）、排空的记账（`drains.rs`）、为 `settle` 保留的结果（`remembered.rs`）、结束原因（`session_end.rs`）拆出去；第 18 轮之后加上排空请求的计数与收回，又超过 500 行，于是按“`foo.rs` + `foo/`”把“在途项的结果意味着什么”放进子模块 `session_driver/outcome.rs`（父文件 400 行、子文件约 270 行），子模块读得到驱动的私有状态，只有驱动循环要调用的两个方法是 `pub(super)`。它的单元测试放在 `outcome/tests.rs`（帮助函数）与 `outcome/tests/{drains,unknown,turns,closing}.rs`；其中 `closing` 与进程内的假节点（`client/fake_node.rs`）同在一个特性条件下，因为 tokio-rustls 只随 `server` 与 `cache` 特性进来（第 34 轮漏了这个条件，默认特性下的单元测试一度编译不过，第 35 轮发现）。`src/client/watch.rs` 的单元测试同样放在 `client/watch/tests.rs`，与 `data_service/tests.rs` 的做法一样。`src/server/client_api/admin_api.rs` 当天一度到 528 行，已按它本来的分工拆成 `admin_api.rs`、`bootstrap_api.rs`、`admin_reply.rs`；`tests/all/directory/winding_down.rs` 第 35 轮超过 500 行，两条“无人持有”的测试移到 `nobody_holds.rs`。Vendored 的 `src/server/storage/dir_transfer/` 保持上游原样（1525 行；其中 `writer.rs` 与 `writer/writer_test.rs` 合计 695 行，没有一个文件超过 500 行），没有按本库的布局重排。

### 3.1 变异检查

对第二天的每一处修复，把它单独还原成修复前的样子，跑对应的测试，确认测试失败，再恢复。变异的条目随修复增加，第 12 轮之后共 141 条，2026-11-29 在最终代码上全部检出、0 条未检出、0 条没能应用（18:40 那一遍是 140 条，第 40 轮加了 M150）（“检出”= 对应测试在变异后失败）。表里曾有过而清单里没有的编号：M44 钉住的那一行在 watch 的空档逻辑改写后不复存在，同一件事现在由 M62 钉住；M66 在早先的一次运行里没有被检出，此后从清单里去掉，没有再跑过。其中有还原后没有任何测试会失败的等价变异，从清单和表里去掉，一条是去掉 `watch` 在新流开始时把 `served` 置假的那一行，没有任何测试会失败——按现在的不变量，一条服务过视图的流结束时，要么在 `view_may_be_lost` 里把这个标记取走，要么在 `stream_broke` 里宣布中断（`interruption_delivered` 为真），残留的真值永远与“已宣布”同时出现，`view_may_be_lost` 不会因此开新空档；这一行留作防御。M90（“leader 追加就算做”）单独改一处时已被第 19 轮加的“汇报是否看到提交”检查挡住，所以它同时改状态与汇报两处。其中三次检出本身说明问题：M09 第一次没有检出，原因是测试给出的时间窗比客户端一次尝试的超时还宽，测试已改成不依赖短超时的写法；M29、M30 证明两条丢应答测试现在确实依赖“重放原回执”和“应答被扣住”。

| 变异（把修复还原成……） | 对应的测试 |
| --- | --- |
| M01 批量认领只看第一条的能力 | `authorization::every_claim_of_a_batch_needs_a_capability_the_principal_holds` |
| M02a `bootstrap` 不看被拒绝的租约策略；M02b 报请求里的 voter 而不是实际的 | `bootstrap::a_cluster_that_exists_is_formed_again_only_as_it_is` |
| M03 成员日志不回复提议者；M04 `status.voters` 含 learner | `membership::a_voter_joins_as_a_learner_that_caught_up_before_it_counts_and_leaves_the_same_way` |
| M05 `change-voters --voters` 只收一个 id | `deployment::gprocd_forms_a_cluster_and_changes_its_voters_through_the_node_it_is_told` |
| M06 宿主装载前就发布 | `replicated::hosting::a_host_publishes_its_data_service_only_once_its_view_is_loaded` |
| M07 打开被放弃时不撤回 | `cache::hosting::an_opening_given_up_while_it_publishes_takes_back_what_it_published` |
| M08 结果未知的命令在连不上节点时被放弃 | `outcomes::a_command_a_node_took_without_answering_is_held_until_it_settles` |
| M09 无人持有时闸门不立刻关；M27 续租抢占在途的 `Close` | `nobody_holds::the_gate_of_a_registration_nobody_holds_closes_at_once`、`winding_down::a_close_under_way_is_not_overtaken_by_a_renew` |
| M28 重发的 `Close` 被当成被回收 | `registration::answered::` 的单元测试；`winding_down::a_close_under_way_is_not_overtaken_by_a_renew` |
| M10 一个错误集群的 seed 就终止请求 | `identity::a_seed_of_another_cluster_is_left_for_the_next_one` |
| M11 静默的 watch 流一直等；M12 watch 的期限从创建算起；M13 视图不说明集群 | `watching::` 的两条、`sessions::a_watch_recovers_after_a_leader_change…` |
| M14 同一 peer 的第二个等待者挤掉第一个；M15 监听确认前就取 Kameo 注册表 | `kameo::swarm::whoever_asks_for_a_peer_waits_for_that_peers_own_attempt`；`kameo::swarm::` 另两条 |
| M16 一个复制请求不按字节设界 | `rocks_log_store::` 的两条单元测试 |
| M17 漏掉观察后保留过期的租约表 | `lease_table::what_the_leader_keeps_follows_the_state_once_an_observation_was_missed` |
| M18 租约策略读回时不校验 | `lease_policy::a_window_too_short_is_refused_as_it_is_built_and_as_it_is_read` |
| M19 应用另一集群的日志 | `directory_state_machine::the_log_of_another_cluster_is_refused_as_it_is_applied` |
| M20 加 learner 无时限；M31 加 learner 只给客户端默认的时间 | `membership::a_learner_that_does_not_catch_up_in_time_is_said_to_be_behind` |
| M21 同一证书配置两个主体被接受；M22 不信任任何 voter 也能打开 | `directory::node::a_node_refuses_to_open_on_a_configuration_that_cannot_work` |
| M23 节点停掉时回“未受理”；M24 任意 leader 提示都跟随 | `forwarding::`、`leader_router::` 的单元测试 |
| M25 开始后停住的传输不被放弃 | `snapshot_body::` 的单元测试 |
| M26 任何文本都当地址；M32 带路径、用户或反斜杠的地址也当地址 | `host_port::` 的单元测试 |
| M29 重发的命令不重放原回执；M30 应答没被扣住 | `three_processes::` 的丢应答测试（M29 三条、M30 两条） |
| M33 请求 `drain()` 后本地闸门照旧放行；M34 没人接手的 drain 不恢复受理；M35 没人接手的命令消耗序号 | `winding_down::a_drain_stops_admission_at_once_and_one_no_node_took_changes_nothing`；M33 另有 `sessions::drain_withdraws_routing_and_keeps_the_grant_until_close` |
| M36 请求 `close()` 后本地会话照旧 | `winding_down::a_close_ends_the_session_here_before_the_directory_hears_of_it`、`a_close_under_way_is_not_overtaken_by_a_renew` |
| M37 没人接手的 close 被放弃 | `winding_down::a_close_ends_the_session_here_before_the_directory_hears_of_it` |
| M38 没成不了的 drain 把已关闭的闸门打开；M39 排空中的闸门关不上 | `registration::gate::` 的单元测试 |
| M40 被拒的 watch 答成非帧的回复；M41 watch 对另一集群的 seed 反复重试 | `identity::a_watch_leaves_a_node_of_another_cluster_for_the_next_one` |
| M42 watch 连不上节点时不报遇到过的集群 | `identity::a_watch_that_met_another_cluster_and_no_node_of_its_own_says_so` |
| M43 忘记本集群节点的应答 | `identity::a_watch_that_also_reached_its_own_cluster_does_not_blame_another` |
| M46 learner 在集群提交之前就算数；M48 成员变更仍在提交时重发的 `add_learner` 被拒；M52 花完了时间的节点被立刻再问一遍 | `membership::a_learner_is_not_said_to_be_added_while_the_cluster_cannot_commit_it` |
| M47 还没有成员配置的节点被当成“空集群”；M53 代理该扣下的请求到了 voter | `bootstrap::a_node_that_granted_a_vote_and_knows_no_membership_sends_a_bootstrap_on` |
| M49 没开始的传输按空闲时间放弃；M50 大快照的应答不多等 | `snapshot_body::` 的单元测试 |
| M54 后来者拉长所有等待者的时间；M55 挂住的地址占满调用者的全部时间 | `pending_dial::` 的两条单元测试；`kameo::swarm::an_address_that_hangs_does_not_stand_for_the_peer` |
| M56 重发的命令被再应用一次 | `outcomes::a_command_whose_reply_was_lost_is_answered_from_the_record_and_not_applied_again` |
| M58 无人持有时的关闭不跟随目录给的序号 | `nobody_holds::the_close_of_a_session_nobody_holds_follows_the_number_the_directory_expects` |
| M59 集群已持有的 voter 不算“已加入”；M65 被移除的 voter 保留为 learner | `membership::a_learner_is_not_said_to_be_added_while_the_cluster_cannot_commit_it`；`membership::a_voter_joins_as_a_learner…` |
| M61 最后一个地址也被按 3 秒放弃 | `pending_dial::a_last_address_has_the_whole_time_of_the_callers` |
| M62 watch 的空档按此前的应答判断（取代 M44） | `identity::a_watch_that_lost_its_view_and_met_another_cluster_says_so` |
| M63 带括号的主机不检查是不是 IPv6 地址；M64 IPv4 地址怎么写都算；M93 punycode 标签当名字；M94 空标签放过；M103 以数字开头的标签当数字；M104 标签两端的连字符放过；M105 标签不限长；M106 名字不限长；M107 光秃秃的 `0x` 不当数字 | `host_port::` 的三条单元测试 |
| M67 leader 先走；M68 要走的 voter 先于要来的；M88 不先探测就决定谁在 | `server::client_api::members::` 的单元测试；`voters::a_change_of_several_voters…`、`a_shrink_while_voters_are_gone…`、`a_learner_that_stopped_is_not_made_a_voter` |
| M69 闸门锁内不问“是否都收到了”；M70 交出之前被放弃的请求仍计数；M80 为被放弃的请求保持的闸门永不打开；M81 被放弃的请求打开另有排空在途的闸门；M82 驱动不被告知收回的请求 | `registration::gate::`、`registration::drains::`、`registration::drain_intents::` 的单元测试；`winding_down::a_drain_given_up_before_the_driver_had_room_for_it_opens_the_gate_again` |
| M57 没成不了的 drain 打开未决或已排空会话的闸门；M74 另一条排空排队时不保持闸门关闭；M108 答成 `Protocol` 的排空被忘记；M109 被拒绝的排空不决定会话是否已排空；M111 被拒绝的排空不打开闸门；M110 结果未知的命令被别的节点拒绝时被放弃 | `registration::drains::`、`registration::session_driver::outcome::tests::` 的单元测试；M57 另有 `winding_down::a_drain_that_comes_to_nothing_after_the_session_was_drained_opens_no_gate` |
| M71 结果未知时连耐心等待的调用者也被告知；M72 未知命令的结果无限保留；M96 每一轮都给在途项新的尝试；M97 没有尝试的在途项立刻有结果；M98 过了受理窗的续租确认仍打开闸门；M99 后来的结束原因覆盖先前的；M100 排队的命令没人应答；M112 后来的丢失覆盖先前的 | `registration::pending_command::`、`remembered::`、`inflight::`、`renew_attempt::`、`session_end::`、`queued::`、`gate::` 的单元测试 |
| M89 leader 不先问谁在；M90 leader 追加就算做（状态与汇报两处一起改，见上） | `voters::a_learner_that_stopped_is_not_made_a_voter`、`a_change_whose_last_entry_cannot_commit_is_not_reported_as_made` |
| M91 已宣布的中断之后流结束又开一个空档；M92 没服务过视图的流结束也算空档；M101 提前结束时点名最后遇到的集群；M102 最后一次连接失败盖过节点给过的原因；M45 本集群答过话之后仍以 `ClusterMismatch` 结束 | `client::watch::tests::` 的单元测试（M45 另有 `identity::a_watch_that_also_reached_its_own_cluster_does_not_blame_another`） |
| M95 构造不出的请求算“可能已发送” | `client::transport::` 的单元测试 |
| M83 没人等待的尝试留在那里；M84 失败的尝试仍占着地址 | `kameo::swarm::an_attempt_nobody_waits_for_any_more_is_stopped`、`an_address_whose_attempt_failed_is_asked_for_again_at_once` |
| M85 地址有在途尝试时仍去问；M86 一个在途尝试算作该 peer 每个地址的；M87 已结束的尝试仍算在途 | `kameo_remote::swarm::pending_dial::`、`attempts::` 的单元测试 |
| M113 在探测提交之前的汇报上决定下一步（只钉住判断本身，调用处是否用它没有测试） | `server::client_api::voters_report::` 的单元测试 |
| M114 不受信任的 peer 拿到处理函数；M117 不受信任的 peer 先握手再被拒绝 | `kameo_remote::swarm::guarded::` 的单元测试 |
| M115 被每个节点拒绝的未知命令永远保留 | `registration::session_driver::outcome::tests::` 的单元测试 |
| M116 连接分到整次尝试的时间 | `client::client_timings::`、`client::transport::` 的单元测试 |
| M118 被拒绝的编号命令再去问同一个节点；M119 发起放不满一次尝试的尝试 | `client::exchange::` 的单元测试（进程内的 HTTPS 节点） |
| M120 一串拒绝穿过续租继续计数；M121 别的结果不结束这一串 | `registration::refusals::`、`registration::session_driver::outcome::tests::` 的单元测试 |
| M122 慢尝试不伸长到客户端给一次尝试的时间；M123 慢调用不留停顿的时间 | `client::admin_client::` 的单元测试 |
| M124 慢调用的时限不给转发的跳数留时间；M125 不给不应答的 seed 留时间；M128 不给记住的 leader 留时间 | `client::admin_client::` 的单元测试；M124、M125 另有 `client::exchange::`（经过 `run`） |
| M126 点名的 leader 连不上被算作试过一个 seed；M127 连续连不上的 seed 永不放弃 | `client::exchange::tests::hops::`（经过 `run`） |
| M129 watch 到期时不说最后静默的节点，而说更早的连接失败 | `client::watch::tests::` 的单元测试 |
| M130 重复的 `Open` 返回已开的会话而什么都不观察；M131 重复的 `Open` 不重置续租的轮次 | `state_machine::cluster::a_repeated_open…`；M130 另有 `directory::registering::a_registration_made_again_after_its_reply_was_lost…` |
| M132 续租截断尝试时不把命令标成结果未知；M133 没有尝试的命令停车时也被标成结果未知；M135 第一个调用者还没被告知时加入者就被告知；M136 等待的加入者也被当场告知 | `registration::pending_command::` 的单元测试；M132 另有 `registration::session_driver::outcome::tests::`（M133 只在单元测试里：驱动里被停车的命令要么已经有尝试、要么已是结果未知） |
| M134 加入结果未知的命令时不告知 | `registration::session_driver::outcome::tests::unknown::` 的单元测试 |
| M140 重复的 `Open` 移动租约却不告知 leader | `state_machine::cluster::a_repeated_open…`；另有 `directory::registering::a_session_whose_open…` |
| M137 到期的续租不先于等待的命令；M138 队首的 `Close` 不拦住到期的续租；M141 排在别的命令后面的 `Close` 也拦住到期的续租；M139 先听计时器、丢掉手里的答案 | `registration::session_driver::outcome::tests::turns::` 的单元测试；M142 不先取已到达的请求、M143 会话不归它的登记也关会话，在 `outcome::tests::closing::`（在进程内的假节点上跑真正的驱动） |
| M144 交出的登记不说会话归它（`OwnsSession` 不发）；M147 被拒的登记不说会话归它；M148 因序号错误被拒的登记也说会话归它 | `directory::nobody_holds::the_close_of_a_session_nobody_holds…`；`directory::registering::a_start_whose_registration…`、`…a_registration_made_again_for_a_live_start…` |
| M145 回收有了定论却没打中算作没有定论；M146 打不中时也按原样重新登记 | `server::node::reclaim::`、`server::node::lease_table::` 的单元测试 |
| M149 后来一次以“可能被接手”结束的尝试覆盖第一个原因 | `registration::pending_command::` 的单元测试 |
| M150 续租移动了会话的版本之后仍然回收 | `state_machine::lease::reclamation_hits_only_while_the_renew_revision_still_matches` |

## 4. 打包与 workspace 外的消费

```sh
$ cargo package --allow-dirty --offline
    Packaged 535 files, 2.1MiB (529.3KiB compressed)
```

把 `rgproc-0.1.0.crate` 解包到 `/tmp/rgproc-consumers/unpacked/`，在 workspace 之外建两个普通程序，用路径依赖引用解包后的包：

| 消费程序 | 依赖 | 输出 |
| --- | --- | --- |
| `default-consumer` | `rgproc = { path = "../unpacked/rgproc-0.1.0" }` | `default features: 1 claim(s), 1 offer(s), cluster ClusterId(06423fe7-7c1c-4364-b2e8-44b0f0cdcde8), whereis -> Err(Unavailable(Unreachable))` |
| `cache-only-consumer` | `rgproc = { path = …, default-features = false, features = ["cache"] }` | `cache feature alone: phase Ready, cursor Some(DataCursor { history: HistoryId(a9e2bb72-64b4-476c-8e15-64643d997ce7), position: 3 }), 11 bytes, keys apple = Some(b"4"), pear = Some(b"2")` |

两个程序都重新编译了 `rgproc v0.1.0`（输出里有 `Compiling rgproc v0.1.0 (/private/tmp/rgproc-consumers/unpacked/rgproc-0.1.0)`）。在两个消费工程里 `cargo tree -e normal`（`cache` 那个加 `--features rgproc/cache`）对 `openraft|rocksdb|kameo|libp2p` 的计数都是 0：默认客户端和单独的 `cache` 都不依赖服务端存储与 Kameo。

打包时的一个警告：清单没有 documentation、homepage、repository 字段。

## 5. 验收对照（计划第 7 节）

测试名省略模块前缀。标 ★ 的是用真实 `gprocd` / `cache_node` 子进程的测试。

### G1 · 独立包与状态机

| 完成条件 | 证据 |
| --- | --- |
| workspace 外的普通程序消费打包产物 | 第 4 节的两个消费程序 |
| 默认客户端独立于服务端存储和 Kameo | 第 4 节的 `cargo tree` |
| 未登记名字的首次创建 | `the_first_claim_of_an_absent_name_creates_it_with_the_grant_at_that_position` |
| 组共存 | `group_members_coexist_and_each_claims_once_per_session` |
| 模式冲突 | 同上：对组名字的独占认领被拒，已有名字保持首次认领的模式 |
| 整组认领失败零占用 | `a_batch_fails_whole_when_one_name_is_taken`、`a_malformed_batch_is_refused_without_creating_anything` |
| 重放原回执 | `a_resend_of_the_same_command_replays_the_original_grant_and_changes_nothing`、`a_determinate_refusal_is_kept_and_replayed_like_a_success` |
| 旧会话和旧 fence 遭拒 | `a_stale_fence_is_refused_and_cannot_publish_the_current_holder`、`a_command_of_a_closed_session_is_refused_as_already_closed`、`a_session_of_another_start_is_another_session_and_its_close_leaves_the_holder_untouched` |

另有 `state_machine::sequencing::the_same_log_gives_the_same_state_and_replies_on_every_replica` 核对各副本重放同一日志得到同一状态与回执。

### G2 · 持久 voter 与组网

多数在 `tests/all/directory/three_processes.rs`，都是真实的 `gprocd` 进程、各有独占卷：三个经 `Cluster::start(3, …, Mode::Processes)`；三个先 `Cluster::prepare(3, …, Mode::Processes)` 改配置再 `start_every_voter` + `form`（两条整组重启、快照安装中断）；`a_failed_flush_of_the_first_membership_stops_the_voter…` 只起一个进程（`prepare(1, …)`）。两客户端争名的测试在 `directory::arbitration.rs`。测试：

| 完成条件 | 证据 |
| --- | --- |
| 真实的 `gprocd` 进程，各有独占卷 | ★ 三个测试经 `Cluster::start(3, …, Mode::Processes)`，三个先 `Cluster::prepare(3, …, Mode::Processes)` 改配置再启动，一个只起一个进程 |
| 两客户端同时认领只有一项业务成功 | `directory::arbitration::one_of_two_claims_of_the_same_name_wins_and_only_the_winner_is_routable`；少数派：`a_minority_cannot_confirm_a_new_grant` |
| 授予后杀 leader，从新 leader 强读相同持有者 | `killing_the_leader_keeps_the_holder_and_its_grant_readable_from_the_new_leader` |
| 回包丢失按原命令重取同一 fence | `a_lost_reply_is_answered_with_the_original_grant_under_the_same_command_identity` |
| 首次成员日志刷盘故障 | `a_failed_flush_of_the_first_membership_stops_the_voter_instead_of_reporting_success` |
| 快照安装中断 | `an_interrupted_snapshot_installation_recovers_into_the_state_the_cluster_committed` |
| 日志压缩 | `a_group_that_compacted_its_log_restarts_with_the_same_state_and_replies`（每 5 条日志做一次快照，之后全组重启） |
| 全组重启 | `a_lost_reply_is_answered_from_the_stored_reply_after_the_whole_group_restarted` |
| 逐项核对 last_applied、成员、fence 和去重结果 | 两条全组重启的测试都断言 `await_applied_everywhere(…)`、三个 voter 的成员表、同一 fence、同一会话下只有一个成员 |

### G3 · 会话、读取与观察

| 完成条件 | 证据 |
| --- | --- |
| 换 leader 不影响授予 | `directory::sessions::a_leader_change_neither_moves_the_grant_nor_ends_the_ownership` |
| 隔离 A 后 B 获授新代次，下游拒绝 A | `an_isolated_holder_stops_admitting_work_before_the_next_holder_is_granted`（接任者的 fence 序号更大，旧持有者的本地闸门先拒绝） |
| drain 与旧释放 | `drain_withdraws_routing_and_keeps_the_grant_until_close`、`state_machine::lease::drain_withdraws_routing_keeps_the_grant_and_still_renews`、`state_machine::publication::a_late_exit_report_cannot_withdraw_or_replace_the_newer_activation` |
| 续租 | `state_machine::lease::a_duplicate_renew_replays_its_receipt_and_does_not_extend_the_lease`、`reclamation_hits_only_while_the_renew_revision_still_matches` |
| 断线时压缩日志，重连所得集合与强读一致 | `a_watch_recovers_after_a_leader_change_with_a_snapshot_that_matches_a_strong_read`（每 5 条日志做一次快照） |
| 目录不可达、名字不存在、实例正在启动分别可见 | `an_unavailable_directory_an_absent_name_and_a_starting_instance_are_three_different_results` |

### G4 · Kameo 适配器

`tests/all/kameo/`：`two_processes.rs` 的 5 个测试覆盖两进程不同 peer 与 BootId、只换 gateway、gateway 崩溃后受监督重启、同 peer 密钥重启是新 Boot 而旧 Target 无副作用、类型错配 / 拨不通 / 回复丢失分别可诊断；`admission.rs` 的 4 个测试覆盖本地闸门；`bridge.rs` 的 6 个测试覆盖解析时的核对。另有示例进程 `examples/kameo_service` 与 `examples/kameo_caller`。

### G5 · 进程内缓存与数据合同

| 完成条件 | 证据 |
| --- | --- |
| 独立消费者仅启用 `cache` 即可构建 | 第 4 节 |
| A、B 同机不同 OS 进程，Local 下 A 的增改删只影响 A | ★ `cache::os_processes::a_local_dataset_of_one_os_process_is_not_seen_by_another` |
| 并发句柄共享同一张表 | `cache::local::holding::handles_of_one_dataset_share_one_view`、`a_dataset_attached_by_many_callers_at_once_is_opened_once` |
| 多键一致读取得同一修订的值与游标 | `a_read_of_several_keys_sees_one_revision` |
| 条件写冲突 | `cache::local::changing::a_conditional_change_conflicts_when_the_key_moved` |
| 原请求重试 | `a_request_sent_again_under_its_id_changes_nothing`、`cache::memory_source::a_change_is_committed_once_and_a_retry_gets_the_receipt_of_the_first` |
| 数据源确认与持久回执的区别 | `a_change_a_persistent_backend_committed_says_so` |

### G6 · 分片缓存

| 完成条件 | 证据 |
| --- | --- |
| 同一批键在各进程算得同一组分片 | `cache::sharded::the_same_keys_land_in_the_same_shards_wherever_they_are_placed` |
| 属主本地读，非属主直接访问正确端点 | `an_owner_reads_and_changes_its_shards_here_and_another_process_does_so_there` |
| 杀掉属主后重新认领，旧 Target 与旧 fence 被拒 | `an_owner_that_lost_its_name_stops_serving_and_the_next_owner_refuses_its_activation`；★ `shards_are_owned_by_one_os_process_and_read_by_another_until_the_owner_is_killed` |
| 迟到的回填不能覆盖新值或撤销删除 | `a_backfill_that_arrives_late_does_not_overwrite_a_change_or_bring_a_removed_key_back` |
| 冷分片恢复、失权处理 | `a_cold_shard_is_filled_again_from_the_store_by_its_new_owner`、`a_process_that_may_not_change_the_dataset_is_refused_by_the_owner` |

### G7 · 全量进程副本

| 完成条件 | 证据 |
| --- | --- |
| 至少三个同机独立 OS 进程各装入全部键值 | ★ `three_os_processes_each_hold_every_key_and_value`（100 000 个键） |
| 任一进程提交增改删，追到同一游标后逐键一致 | `cache::replicated::holding::every_process_holds_every_key_and_a_change_from_any_of_them_reaches_all`；★ 同上测试 |
| 装载中写入 | `replicated::loading::changes_made_while_a_view_loads_are_in_it_once_it_is_ready` |
| 事务内多键变更 | `a_change_of_several_keys_is_seen_whole_or_not_at_all` |
| 重复 / 乱序 / 漏批 | `replicated::continuity::a_change_that_comes_again_changes_nothing`、`a_change_that_a_view_misses_does_not_make_it_skip_ahead` |
| 断线补读 | `a_view_that_lost_its_source_says_so_until_a_source_is_back` |
| 游标过期后重装 | `replicated::loading::a_view_that_hears_its_changes_are_no_longer_kept_is_loaded_again` |
| 进程重启 | ★ `cache::os_processes::three_os_processes_each_hold_every_key_and_value` 里重启一个副本进程后重新装入并与宿主一致 |
| 容量不足 | `replicated::limits::a_dataset_past_the_capacity_of_a_process_loses_readiness_there` 等 5 个 |
| 就绪副本的普通命中与已知缺键读产生 0 次网络及 IPC 请求 | `reads_of_a_ready_view_send_nothing_on_the_data_channel`（三个视图各读命中与缺键，发送与接收计数不变）；★ 同一个测试对每个进程断言 2000 次命中 + 2000 次缺键前后 `traffic.read`、`traffic.write`、`received.calls` 不变 |
| 打开被取消或失败时撤回已发布的端点 | `cache::hosting::an_opening_given_up_while_it_publishes_takes_back_what_it_published`（第二个分片名还没问时放弃，第一个名字上的端点被收回，两个名字随后能重新托管） |

### 补充证据（2026-11-28）

这些是计划正文里提出、此前只有代码没有测试的要求。测试名省略模块前缀。

| 计划里的要求 | 证据 |
| --- | --- |
| 持有独占名与注册进组分别授权（§4） | `authorization::a_principal_claims_only_what_its_capabilities_allow`、`every_claim_of_a_batch_needs_a_capability_the_principal_holds` |
| voter 的增减是受认证的管理操作：先加 learner、追平，再换成员配置（§4） | `authorization::only_a_principal_with_the_admin_capability_manages_the_cluster`；`membership::a_voter_joins_as_a_learner_that_caught_up_before_it_counts_and_leaves_the_same_way`（四个 `gprocd` 进程：未加 learner 不能成为 voter、追平后才成为 voter、四个里去掉两个（新加入的与第一个）后剩两人不能确认授予、移除后同样两人能确认）；`membership::a_learner_that_does_not_catch_up_in_time_is_said_to_be_behind`；`membership::a_learner_is_not_said_to_be_added_while_the_cluster_cannot_commit_it`（两个 voter 停掉、leader 没有法定人数：learner 条目被复制却没被提交，答 `Unavailable(Timeout)`；voter 回来后再问才是已加入） |
| 建群只建一次（§4）；重复同一配置被接受 | `bootstrap::a_cluster_that_exists_is_formed_again_only_as_it_is`（另一种租约窗口、另一组 voter 各自被拒并说明原因）；`bootstrap::a_node_that_granted_a_vote_and_knows_no_membership_sends_a_bootstrap_on`（投过票、还没收到成员配置的节点不报与“空集群”冲突） |
| `gprocd bootstrap / add-learner / change-voters`（§4） | `deployment::gprocd_forms_a_cluster_and_changes_its_voters_through_the_node_it_is_told`（真实二进制，配置文件与部署写的一样；第二次建群被拒后集群不变） |
| 跟随 leader 提示时核对集群身份（§4） | `identity::a_node_of_another_cluster_is_not_taken_for_the_expected_one`、`a_seed_of_another_cluster_is_left_for_the_next_one`；watch 的四条：`a_watch_leaves_a_node_of_another_cluster_for_the_next_one`、`a_watch_that_met_another_cluster_and_no_node_of_its_own_says_so`、`a_watch_that_lost_its_view_and_met_another_cluster_says_so`、`a_watch_that_also_reached_its_own_cluster_does_not_blame_another` |
| 每会话最多认领 64 个名字（§6.3） | `state_machine::acquisition::a_batch_of_more_names_than_one_acquire_all_may_hold_is_refused_whole` |
| 节点打开时拒绝不能工作的配置 | `node::a_node_refuses_to_open_on_a_configuration_that_cannot_work` |
| 正常停机先停止本地受理（§3） | `nobody_holds::the_gate_of_a_registration_nobody_holds_closes_at_once`、`winding_down::a_close_under_way_is_not_overtaken_by_a_renew` |
| `drain()`、`close(self)`“本地先停止新受理，Drain 提交后从可路由集合移除；在途工作收尾期间继续续租”（§3） | `winding_down::a_drain_stops_admission_at_once_and_one_no_node_took_changes_nothing`（只轮询一次 `drain()`、目录此时不可达：闸门立刻拒绝，名字仍 Ready 且仍路由；没人接手时闸门恢复、目录毫不知情、序号没被消耗）；`a_close_ends_the_session_here_before_the_directory_hears_of_it`；`a_close_no_node_can_take_ends_with_the_lease`；`sessions::drain_withdraws_routing_and_keeps_the_grant_until_close`（Drain 应用后拒绝新工作、一个窗口内持续续租、`Ready` 被拒） |
| 未知结果不能产生新的命令；按原请求身份查询；重发按原身份、从第一次应用的记录里答复（§3） | `outcomes::a_command_a_node_took_without_answering_is_held_until_it_settles`；`outcomes::a_command_whose_reply_was_lost_is_answered_from_the_record_and_not_applied_again`（命令是“往空槽里放端点”，再应用一次必然被拒为 `StaleTarget`，所以得到的成功只能来自记录） |
| 大条目能被复制到每个 voter | `replication::a_voter_that_was_away_catches_up_on_a_backlog_of_large_commands`；`rocks_log_store::` 的两条单元测试 |
| watch 断线先报中断再重取快照；连接半开时不能永久挂着 | `watching::a_watch_whose_node_falls_silent_is_taken_for_broken_and_asks_again`、`a_watch_counts_its_time_only_once_it_is_asked` |
| Kameo：每个 peer 的拨号各自等待；启动失败可重试；运行着的 swarm 是全局的；挂住的地址不占满整次拨号 | `kameo::swarm::` 的九条；`pending_dial::` 的四条单元测试 |

## 6. 进程身份、数据集游标与测量（G5–G7）

本节的数字取自 2026-11-27 的代码。此后缓存侧的代码改动有三处——宿主先装完整个视图再发布（M06）、被放弃的启动收回它已启动的东西（M07）、请求体超时的共享实现——都没有重测本节的数字。

来自对当时的代码单独运行 OS 进程测试的输出：

```sh
$ cargo nextest run --locked --offline --features server,cache --no-capture -E 'test(os_processes)'
     Summary [ 11.938s] 3 tests run: 3 passed
```

运行时机器负载（1 分钟）7.9 → 8.1。

### 6.1 进程身份

| 角色 | pid | BootId | SessionId | 模式 | 持有的分片 | attach 耗时 |
| --- | --- | --- | --- | --- | --- | --- |
| 分片属主 | 52924 | `27aa418a-9be6-4177-8933-04b5a1b7662e` | `db83b7fe-cc7e-4e00-0000-000000000003` | sharded | 0, 1, 2, 3 | 16.1 ms |
| 分片非属主 | 52927 | `c0ba1906-5f37-4035-ae9f-23f3be8963a8` | 无（不开会话） | sharded | 无 | 0.50 ms |
| 属主被杀后的接任者 | 52968 | `db67fbe1-df62-4218-a9c7-8e6a4db391f0` | `db83b7fe-cc7e-4e00-0000-000000000037` | sharded | 0, 1, 2, 3 | 16.0 ms |
| 全量副本的宿主 | 52970 | `f50a750b-379d-483a-aa80-7948c7dc03f2` | `d82ff745-2dcf-48a4-0000-000000000003` | replicated | 无 | 10.9 ms |
| 副本进程二 | 53124 | `8a150ff9-e124-441a-95d0-b86dca867a92` | 无 | replicated | 无 | 0.57 ms |
| 副本进程三 | 53873 | `9bbcd85e-277d-4ddb-952c-58fe1145849a` | 无 | replicated | 无 | 0.61 ms |
| 重启后的副本进程 | 56596 | `b79b3e4c-1f37-4a3b-b2b4-a1b85f9b3cdb` | 无 | replicated | 无 | 0.61 ms |

每个进程的 BootId 都不同；接任者沿用同一个目录会话（SessionId 前缀相同，序号 3 → 37）。

### 6.2 数据集游标

全量副本的数据集 `example.prices` 装入 100 000 个键后，三个进程都在游标 `66199f86-bdf9-48f0-884b-3f1f5e021846/1563`（历史 ID / 位置）。

### 6.3 测量

| 项 | 结果 |
| --- | --- |
| 本地读，命中（每进程 2000 次） | p50 0.334 / 0.375 / 0.417 µs，p99 0.375 / 0.459 / 0.542 µs，p999 0.46 / 0.50 / 0.63 µs，最大 3.3 / 3.5 / 8.3 µs（副本二 / 副本三 / 宿主） |
| 本地读，已知缺键（每进程 2000 次） | p50 0.375 / 0.375 / 0.500 µs，p99 0.50 / 0.50 / 0.63 µs，p999 0.58 / 7.7 / 0.79 µs，最大 1.7 / 25.7 / 2.4 µs（副本二 / 副本三 / 宿主） |
| 远程分片读（非属主读属主，2000 次） | p50 121 µs；p99 285 µs；p999 400 µs；最大 424 µs |
| 属主本地读（对照，2000 次） | p50 1.46 µs；p99 1.88 µs；p999 9.3 µs；最大 11.0 µs |
| 传播延迟（宿主提交到副本应用，100 次） | p50 1.52 ms；p99 2.03 ms；最大 2.07 ms |
| 补齐时间（100 000 键 × 100 字节值，解码后 11.1 MB） | 513 ms 与 531 ms（两个副本进程） |
| 宿主常驻内存 | 空 16.1 MB → 装入后 78.5 MB → 第一个副本装载后 108.1 MB → 峰值 113.9 MB |
| 副本常驻内存 | 峰值 54.5 MB 与 55.2 MB |

同一天更早的两次低负载运行（负载约 6–7.5）量级相同：本地读命中 p50 0.33–0.46 µs、p99 0.42–2.33 µs，补齐 0.49–0.86 s，传播 p50 1.5–2.1 ms，远程分片读 p99 0.18–0.58 ms。尾部（p999、最大值）随机器上其他负载波动，中位数稳定。

远程分片读比属主本地读慢约两个量级（一次 TLS 连接上的 HTTPS 往返），这是计划里分片模式“向属主查询”的预期结果。

## 7. 实现要点

- 目录（G1–G4）：`src/protocol/`、`src/id/`、`src/resource/`、`src/registration/`、`src/client/`、`src/endpoint/`、`src/tls/`；`server` 特性下的 `src/server/`（OpenRaft 节点、RocksDB 日志与快照、Raft RPC、客户端 API、watch、snapshot 与分段传输）和 `src/bin/gprocd/`；`kameo-remote` 特性下的 `src/kameo_remote/`；`src/https/` 是目录监听器与数据通道共用的 TLS 连接、请求体读取与连接归属。
- 缓存（G5–G7）：`src/cache/`。进程内一张表（`table/`，一把读写锁保护键与游标，另有一个“视图代数”计数器，视图重开或整体替换时递增，迟到的填充据此被丢弃）；`DatasetSource`、`KeyLoader`、`Snapshot` 三个外部源接口，`MemorySource` 是带界变更窗口的内存源；三种放置方式共用同一条本地读路径；`channel/` 是数据通道（HTTPS + MessagePack，`/v1/data/read|write|sync`，按用途限制请求体 1 MiB / 16 MiB、回复 64 MiB、一次最多 65 536 个键，快照分页与有界变更流）；`replica/` 是后台跟随任务；`shard_layout.rs` 按 SHA-256 前八字节取模。
- 示例：`examples/cache_node`（测试用的子进程，也是可直接运行的示例）、`examples/kameo_service`、`examples/kameo_caller`。
- 规模（2026-11-29 18:47，最终代码）：`src/` 31 626 行（不含 vendored 1 525 行），`tests/` 14 437 行，`examples/` 2 483 行；`src/` 375 个文件，`tests/` 100 个文件。

## 8. 审查轮次

### 8.1 进程内缓存与数据通道（2026-11-27，第 1–11 轮）

每轮都是独立的只读审查（不改代码、不构建），范围分别是进程内核心与跨进程通道，审完即修、补测试、全量回归。每轮修复都做过变异检查：把修复临时还原，确认对应测试会失败。

| 轮 | 范围 | 发现 | 处理 |
| --- | --- | --- | --- |
| 1–2 | 完整性对照计划、正确性 | 若干与计划的出入和竞态 | 全部修复 |
| 3 | 第二轮新改代码 | 表的代数纪律、单飞守卫、通道的资源上限等 | 全部修复 |
| 4 | 第三轮新改代码 | 无高概率缺陷；两个窄竞态仍可能从被清空的视图答出 `Ok(None)`；一条副本循环路径反复重载超容量数据集；若干风险项 | 全部修复（填充在同一把锁内定值；读之前先记视图代数；`Full(seen)` 只对“看过装不下的那个视图”短路；监听上限按监听器传参） |
| 5 | 第四轮新改代码 | 无严重问题；一个窄触发的缺陷（变更回复只数键值字节，极端情况下超过通道上限）；宿主释放快照时没有调用 `done()`；单个调用方可占满快照名额等 | 全部修复；另有一个先前的缺陷在本轮被发现并修复：Local/Sharded 视图被取走后若重新装载暂时失败，会永久停在 `Disconnected` |
| 6 | 第五轮新改代码 | 无严重问题；一个缺陷：编码体积上界对含 ≥0x80 字节的键估少（键在 MessagePack 里是整数数组，这样的字节占 2 字节） | 全部修复，并补了“视图重新装得下后立刻恢复跟随” |
| 7 | 第六轮新改代码 | 无 BUG、死锁、竞争或无界资源；若干低风险项与注释问题 | 全部修复 |
| 8 | 第七轮的小改动 | 无 BUG、死锁、有后果的竞争或无界资源；一个判断项：视图在等源回答期间被取走又重新装载后，旧的失败会被说到的新的视图上；一个测试不够严 | 已修：`catch_up` 与跟随任务按“视图代数”判断；快照在读测试改严 |
| 9 | 第八轮的小改动 | 无严重问题；`catch_up` 在“源回答为空”的分支漏了比较；跟随任务里游标与代数不是作为一对读的；回执返回时变更不一定已在重新装载后的视图里 | 已修：每条出口都比较；就绪的新视图再补读一次；先读代数再读游标 |
| 10 | 第九轮的小改动 | 无 BUG、死锁或无界资源；代数的比较与 `apply` 不在同一步（两个锁之间可能被整体替换）；三个小问题 | 已修：比较挪进 `apply` 与 `refresh` 的写锁内（`apply_as`、`refresh_as`）；第二次替换后回调用方可按原 id 重发 |
| 11 | 第十轮的小改动 | 无 BUG、死锁、有后果的竞争或无界资源；一个低风险判断项：`apply` 报错之后、把失败说到视图上之前，还有几条指令的窗口没有按视图代数把关；两个小问题（两处多余的 `refresh()`，新单元测试的第三个断言不可能失败） | 已修：失败与中断只在视图仍是那一个时才说（`say`、`clear` 带视图代数）；删掉多余的 `refresh()`；测试改严 |

#### 8.1.1 保留的判断项

各轮审查者明确标为“判断项”而非缺陷、并且没有改动的：

- Store 填充的就绪视图不会主动吸收外部写入的变化，直到本进程下一次提交（按需缓存读的是自己的提交）。
- `catch_up` 在持续的外部写入速率下没有迭代上限（每次都要读到空）。
- 宿主放走快照时对每个快照依次 `await done()`，这段时间计入触发它的那个请求的 15 s 预算；crate 内的源 `done()` 是空操作，外部源的 `done()` 若很慢才会体现。
- 传输错误后调用方遗忘链路，下一轮多一次 `whereis`。
- 快照固定数按宿主 16、按调用方 8，没有按主体细分。

### 8.2 目录侧的审计与审查（2026-11-28 – 11-29）

第 1–11 轮的范围是缓存。目录侧（G1–G4）只在早期被看过完整性，所以第二天先做了一次完成度审计，再对它做了六轮独立审查（第 12–17 轮），并按计划 §3 补全了 `drain()` / `close()` 的本地受理；此后对每一轮之后的全部改动继续审查到第 40 轮。每轮都是审完即修、补测试，修复做过变异检查（第 3.1 节），最后对全部代码重跑了第 3 节的矩阵。下表第 18 轮以后最新的在前。

| 轮 | 做了什么 | 发现 | 处理 |
| --- | --- | --- | --- |
| 审计 | 对照计划全文与实际的测试清单（238 个），逐条找验收表之外的要求的证据；重点看此前没有测试的面 | 5 个缺陷，都在管理面与成员变更 | 全部修复 |
| 测试撞见 | 全矩阵在负载 20 下 `drain_withdraws_routing_and_keeps_the_grant_until_close` 失败；带日志反复复现（约八分之一） | 续租定时器到点时，驱动把在途的 `Close` 停到一边先发续租；续租到达时会话已关闭，目录答“会话已关闭”，驱动据此宣布 `Revoked`。一次成功的关闭被报成“所有权被收回” | 在途的 `Close` 不再被续租抢占；目录对自己重发的 `Close` 答“会话已关闭”按关闭成功处理；`winding_down::a_close_under_way_is_not_overtaken_by_a_renew`（当时在 `outcomes.rs`） |
| 12 | 两份并行的独立只读审查：服务端（状态机、存储、节点、网络、客户端 API）与客户端（目录客户端、会话驱动、watch、TLS、Kameo） | 服务端 1 个缺陷（复制请求沿用 1 MiB 上限）、7 项风险；客户端 3 个缺陷（未知命令被答成 `Unavailable`、`ensure_peer` 挤掉等待者、`settle` 丢结果）、6 项风险 | 全部处理。按设计保留的一项：Kameo 的主体授权检查的是消息里声明的主体，主体与 peer 密钥的绑定由部署负责（Kameo 的原生远程调用不向 handler 提供发送方的 peer） |
| 13 | 对第 12 轮修复的独立只读审查，同样分服务端与客户端 | 服务端 1 个缺陷（快照上传仍被客户端级读超时封顶在 10 秒）、3 项风险；客户端 1 个缺陷（**我在第 12 轮修复里引入**：重试启动的 swarm 不是 Kameo 的全局 swarm，引用绑到已死的通道上）、5 项风险，其中一项是两条丢应答测试空过 | 全部处理 |
| 14 | 对第 13 轮修复的独立只读审查，同样分服务端与客户端 | 服务端没有缺陷；3 项风险（leader 没有法定人数时 `add_learner` 把未提交的 learner 报成“已加入”或“落后”；快照传输的停滞判定按 3 MiB 一帧计时，慢于约 450 KiB/s 的链路会被误判为停止接收；刚投过票、还没收到成员配置的节点对 `bootstrap` 答 `BootstrapConflict { voters: [] }`）、8 条备注（多半是测试缺口）；客户端 1 个缺陷（watch 遇到另一集群的节点时，节点答的是普通 JSON 而不是帧，客户端拿不到集群身份，重试到操作超时后答 `Unavailable`）、2 项风险（后来者无界延长同一 peer 的拨号期限；一个挂住的地址占满整次拨号，后面的地址永远轮不到）、6 条备注（测试缺口） | 全部处理，见 8.2.3 |
| §3 补全 | 对照计划 §3 的 `drain()`、`close(self)` 一行：“本地先停止新受理，Drain 提交后从可路由集合移除” | 两个缺陷：`drain()` 只在目录应用之后才关本地闸门，不是“先”；`close()` 在途且回包丢失时本地闸门一直开到租约到期（计划首轮 15 秒的观察窗下是 9 秒），期间名字可能已被释放并被别的会话接管。另外 `close()` 可能返回 `Indeterminate`，而注册句柄已被消耗，无处查询 | 已修：两者都从调用那一刻起停止本地受理；`close()` 等到目录给出定论或租约到期。`winding_down::` 的测试 |
| 补测撞见 | 为上面的改动与第 14 轮的条目补测试 | 三个缺陷：没有任何节点接手的命令白白消耗了序号，此后该会话的每条命令都被拒为 `SequenceGap`（目录只要有一次暂时不可达，会话就废了）；learner 还没被集群提交就被报成“已加入”（与第 14 轮服务端的第一项风险是同一处）；重发的 `add_learner` 在成员变更仍在提交时被拒为 `MembershipRefused`，与“管理请求幂等、回包丢了重发即可”不符 | 已修。`winding_down::`、`membership::` 的测试，见 8.2.3 |
| 15 | 对第 14 轮修复与 §3 补全的独立只读审查，同样分服务端与客户端 | 服务端没有缺陷；2 项风险（对已经是 voter 的节点再调 `add_learner` 会等满 10 秒答 `Unavailable{Timeout}`——这是第 14 轮把 learner 改成“以已提交的成员配置为准”时带出来的；单 voter 建群的同一瞬间，并发的另一个 `bootstrap` 可能读到滞后一轮的 metrics，跳过 voter 比对把别的租约策略写进去）、7 条备注（快照链路下限的注释算少了一半、第一帧等待时间的依据写错、`change_voters` 没有“提交中就等一等”的重试等）；客户端 1 个缺陷（`drain()` 调用两次，后一次没人接手时把已经排空的会话的闸门恢复成放行——§3 补全里引入的）、3 项风险（无人持有时的关闭带 `next_seq`，前一条命令没被任何节点接手时被拒为 `SequenceGap`；命令队列满时调用方取消 `drain()` / `close()` 会留下“闸门已改、命令没发”；watch 提前判 `ClusterMismatch` 时没看本集群的节点是否答过话）、7 条备注（“更早的尝试可能被接手”的守卫对读和管理请求是多余的回退；`::1:7000`、`host:+443` 这类地址能过校验却构不成 URL；只有一个地址的 peer 只等 3 秒等） | 全部处理，见 8.2.3 |
| 16 | 只对第 15 轮修复的独立只读审查，同样分服务端与客户端 | 服务端没有缺陷；2 项风险（都在我第 15 轮给 `change_voters` 加的重试循环里：`change_membership` 的第二个参数是 `retain` 而不是“是否阻塞”，它总会等到变更提交并应用；两步的成员变更由调用方的 future 驱动，我加的 2 秒超时会在第一步之后把它丢掉，集群停在联合配置里直到下一次 `change_voters`。循环在期限过后还可能再递交一次变更）、9 条备注（`UncommittedLeaderLog` 仍是定论；`bootstrap` 等汇报是按时间等的，直接读 Raft 状态更准；若干注释的数字；被移除的 voter 是 `retain=false`、完全离开等）；客户端 1 个缺陷（**我在第 15 轮修复里引入的**：`answered` 只在快照时清零，而心跳帧、中断帧都会把它置真，于是 watch 有了视图之后再也报不出 `ClusterMismatch`，只能等操作超时后答 `Unavailable`）、1 项风险（多线程运行时下，第二次 `drain()` 的“改闸门”与“入队”之间驱动可能正好恢复闸门，之后 Drain 被应用而闸门开着）、6 条备注（第 15 轮改成“先排队再改闸门”，队列满时闸门会一直开着，方向反了；畸形的带括号 IPv6 仍能过校验等） | 全部处理，见 8.2.3 |
| 17 | 只对第 16 轮修复的独立只读审查，同样分服务端与客户端 | **两边都没有缺陷。** 服务端 2 项风险（都是遗留行为：客户端在两步成员变更之间断开时，集群停在联合配置里——`gprocd` 用的客户端单次尝试只有 2 秒；第二步撞上别的成员条目时 OpenRaft 答 `PreconditionFailed`，被当作定论拒绝，而联合条目已经提交）、5 条备注；客户端 2 项低风险（多线程运行时下第二次 `drain()` 仍有一个“已发布、未入队”的窗口；形似 IPv4 的地址会被 URL 库按八进制等读法连到别的机器）、8 条备注（空档清零还漏一条路径、连接失败会覆盖节点给过的原因、若干注释与测试缺口） | 全部处理，见 8.2.3。这一轮没有缺陷；按当时“审查不再提出任何问题”的终止条件还不能停，见下一行与 8.2.3 |
| 消除保留项 | 不再把审查指出的风险留作“已知限制” | 三项：`change_voters` 一次改多个 voter 会经联合配置，调用在两步之间被放弃就停在那里；多线程运行时下第二次 `drain()` 在“已改闸门、未入队”之间驱动可能恢复闸门；`bootstrap` 的冲突检查在联合配置进行中看到的是并集 | 已消除：`change_voters` 改为从当前成员配置出发一次收敛一个 voter（单条日志、直接生效，不再产生联合配置；幂等，中断后重发即续做）；`drain()` 先记一笔“请求了排空”再改闸门，驱动在闸门锁内读这个计数决定能否恢复，没交给驱动的请求由守卫收回；联合配置不再出现，并集随之消失 |
| 40 | 对第 39 轮之后改动（记录与注释）的独立只读审查，两名评审：整份记录；第 35–39 轮的代码注释 | **代码与测试没有缺陷，也没有风险。** 文档上的缺陷 5 处：记录里一处过期的轮数（引言说“审查到第 38 轮”，表已到第 39 轮）与两处指向计划里错误小节号的引用；注释里三句把“移动会话的那次应用所发布的效果”说成在答复回收的那一步发布（其实多半在更早的一步，结论不变但陈述不对）；一条状态机测试把 `opened_at` 写死成 2，而夹具的日志位置从 0 数起，于是“回收没打中”那一步有没有续租都通过。若干措辞（一条测试名说过头、夹具文档里“从一数起”、几处说明） | 全部处理，见 8.2.3 |
| 39 | 对第 38 轮之后改动（记录与注释）的独立只读审查，两名评审：整份记录；第 35–38 轮的代码注释 | **代码与测试没有缺陷，也没有风险。** 文档上的缺陷 6 处：记录里两处关于审查过程的自相矛盾（第 17 轮一行说“到此收敛”、结论里说不再保留任何风险）、一处窗口范围与测试不符、一处因小节改名而悬空的引用（四处）、一处计数与自己的列表不符，以及状态机测试里一句描述了已不存在的执行顺序的注释。另有一项经核对属实：§6 之后缓存侧代码改动的范围说得过窄。若干措辞（重复的两段、变异表里重复的两行、悬空的“见下”、过期的名字与“当时”的数字等） | 全部处理，见 8.2.3 |
| 38 | 对第 37 轮之后全部改动与最终数字的独立只读审查，两名评审：代码与测试；文档 | 代码与测试：**没有缺陷，也没有风险**，按新标准干净；6 条措辞备注。文档：没有代码缺陷或代码风险，但记录里有 14 处缺陷——两处对测试的陈述不实（G2“每个测试都 `Cluster::start(3, …)`”、“补充证据”小节里“去掉一个剩三人”）、四处引用不到的测试路径或名字、八处（九个数字）与代码或实测矛盾的数字（§7 规模、§4 打包输出、布局说明三处、变异表编号 142 对清单 140、“补充证据”小节的两条计数、9.3 的窗口范围）；1 项风险（M30 对应的测试数）；若干措辞 | 全部处理，见 8.2.3 |
| 37 | 对第 36 轮之后全部改动的独立只读审查，两名评审：测试与代码；文档 | **两名评审都没有找到代码缺陷。** 评审 A 确认：暂停时钟上的“答案在手”测试确定、在还原顺序时失败；`Draining` 的排除可证明走不到；重试循环只接受合法的瞬时错误。1 项风险：关闭测试的余量——关闭对每个 seed 各问一次、间隔一次停顿，三个都连不上就放弃，第一个回来的 voter 是它第三个问的，对第一个 voter 重启的容忍只有约 2 秒，注释还把它说成一个操作的时间。文档上的缺陷：记录里一个过期的测试名、变异表两行与代码矛盾且重复、占位符没填、测试计数过期、第 35 轮标题粘在上一段、8.2 表的行序、8.1 下一张指错了表；两行注释与代码不符（`unattended_close` 的模块说明、关闭测试的时间说明）；若干措辞（“认领是会话的第一条命令”、“落后四个间隔以上”、首次授予的有效期说成“一个窗口”等） | 全部处理，见 8.2.3 |
| 36 | 对第 35 轮之后全部改动的独立只读审查，两名评审：驱动与登记；集成测试与文档 | **两名评审都没有找到代码缺陷。** 评审 A 逐条列出目录对认领（第一个序号）可能给出的每一种拒绝，证明“非序号错误的拒绝说明这个会话上没有任何登记拿到过名字”，`OwnsSession` 不会丢、不会重复、不会与放手相撞。两人各自独立指出同一项风险：暂停时钟上的“答案在手”测试仍依赖 tokio 调度器未经承诺的轮询顺序。另两项风险：重写后的关闭测试三次尝试里只有一次能遇上在监听的 voter；被拒后重试的循环把 `Lost(Revoked)` 当成失败。文档上的缺陷：记录 9.1 的一句、`register` 文档的两处、一处注释与记录里“三次尝试都落在 voter 回来之后”不属实；若干备注（走不到的 `Draining` 排除、`is_fault_of_the_numbers` 没有单元测试、几处措辞） | 全部处理，见 8.2.3 |
| 35 | 对第 34 轮之后全部改动的独立只读审查，两名评审：驱动与登记；租约回收、集成测试、测试工具与文档 | 两名评审找到同一个缺陷（**第 34 轮引入**）：用假节点的驱动测试放在没有特性条件的模块里，而假节点与 `DirectoryClient::over` 只在 `server` / `cache` 特性下存在，默认特性与 `kameo-remote` 单独的单元测试目标编译不过——第 34 轮只跑了全特性。评审 A 另找到 1 个缺陷（**第 34 轮引入**）：“被拒的登记什么都不关”范围过宽：第一次登记因 `NameInUse` 被拒后，它的会话留着、拒绝记录在第一个序号下，同一启动再次 `register` 拿到同一个会话并重放那条拒绝，争名失败后用同一启动重试永远失败（此前被拒的登记会关掉会话，重试得到新会话）。2 项风险：同一启动、同样认领的第二个登记经重放得到 `Granted`，放手其中任何一个都会关掉会话（早就有的双驱动情形）；重写后的关闭测试依赖 voter 在约 100 毫秒内回来。若干备注（`told_unknown` 的两处措辞不实；“答案在手”的测试依赖 tokio 对过期计时器的首次 poll；回收打不中时的说明对同一批里的移动不成立；双驱动的说明有两处不紧；代理注释的计数差一；`register` 文档“同一启动可立刻重试”只对相同认领成立；状态机测试的残留措辞与一处没有钉住的应答；假节点的两个小问题） | 全部处理，见 8.2.3 |
| 34 | 对第 33 轮之后全部改动的独立只读审查，两名评审：会话驱动；租约回收、集成测试与文档 | 本轮改动没有缺陷，每处修复都被确认有测试钉住、还原即失败。3 项风险：一个早就有的（第 15 轮引入）——被拒或在认领途中被取消的 `register`，其驱动转为无人持有后无条件关闭会话：同一启动的第二次登记被拒时会关掉第一个登记的会话，取消后立刻重试时重试可能拿到一个随即被收回的登记；`launch()` 对“排在别的命令后面的 `Close`”与 `on_wake()` 的规则不一致（那条命令被启动后立刻截断、标成“可能被接手”）；还在请求通道里、没被取走的 `Close` 在选下一项时看不到。2 项窄的风险：两条登记的集成测试在“`Open` 从没到达 leader”时会空过；leader 的条件式回收打不中时用过期的版本把会话重新登记。另有若干备注（`told_unknown` 的措辞说过头；三处测试缺口；`reaching_nobody` 开真实连接；`outcome/tests.rs` 超过 500 行；“重复的续租重放第一次的回执”与代码不符；双驱动的说明只写了轻的那一面；代理文档的记录计数；`open` 文档、记录里两处措辞） | 全部处理，见 8.2.3 |
| 33 | 对第 32 轮之后全部改动的独立只读审查 | 1 个缺陷（**第 32 轮的修复引入**：续租截断在途命令的尝试时，当场告诉不等待的调用者 `Indeterminate`；而续租先于命令是会话的常态，每个到期的续租都会截断在途的命令，于是把例行的一次截断变成调用者的失败——缓存宿主启动时发布名字的那条命令就是这样让宿主启动以 `AttachError::Publish` 失败的，此前它会等续租确认后重发并拿到真正的结果）；1 项风险（第 32 轮把续租的轮次重置之后：一个会话有两个驱动时，旧驱动迟到的一轮被应用为更高的轮次，新驱动的轮次从此都被当作重复、什么也不延长，而客户端把它们当作确认）；4 条备注（五处文档说“已应用过的轮次”而没有写“自上一次 `Open` 起”；“由以命令可能被接手结束的那次交换告知”在续租截断与后来加入这两条路径上不成立，后来加入者被告知的原因是写死的 `Timeout`；`launch()` 在续租到期时先启动排队的命令，下一轮立刻被截断并标成“可能被接手”，而 biased select 先听计时器、把手里已有的答案丢掉；集成测试注释里的时间说过头） | 全部处理，见 8.2.3。风险保留为已知限制（一个会话只有一个驱动，见 9.2）。核对变异结果时另发现 M130 自第 32 轮起只是半个还原、集成测试已杀不死它：已改正，并补了一条集成测试 |
| 32 | 对第 31 轮之后全部改动的独立只读审查 | 第 31 轮的服务端修改被确认正确；1 项窄的风险（早就有：已经续租过的会话被同一启动的新驱动重新 `Open` 时，新驱动的头几轮续租被当作重复、什么也不延长，而客户端把它们都当作确认——与第 31 轮同一形状，只是窗口从重新 `Open` 起算）、4 条备注（集成测试杀死变异的余量只有 50 毫秒、注释里的时间说过头；五处文档仍说只有续租会移动租约；`register` 文档说窗口“从发出起算”而目录从应用起算、一处注释与文档不一致；“不等待的调用者立刻被告知”在续租截断尝试、以及后来加入一条结果未知的命令这两条路径上不成立） | 全部处理，见 8.2.3 |
| 31 | 对第 30 轮之后全部改动的独立只读审查 | 1 项风险（早就有的行为，由刚改写的 `register` 文档引出：`Open` 的回包丢失后应用重试，目录对重复的 `Open` 返回已开的会话但不重新开始租约窗口，而客户端把受理窗和首次续租锚定在这次调用的发出时刻——重试落在窗口后 1/5 之后时，目录会在客户端首次续租之前回收会话，客户端本地仍认为持有、名字已被释放）、4 条备注（都是文档精度） | 全部处理，见 8.2.3 |
| 30 | 对第 29 轮之后全部改动的独立只读审查 | 没有缺陷，也没有风险；3 条备注，都是文档的精度（`register` 文档说“原因只描述最后一次失败的连接”，而交换优先给节点最后说的原因；`Unreachable` 的文档说会话的命令“以 `Indeterminate` 结束”，而等待的调用者（`close`、`settle`、首次认领）听到的是命令的结局；`waiter.rs` 一处早就有的注释对 `close` 与 `settle` 不成立） | 全部处理，见 8.2.3 |
| 29 | 对第 28 轮之后全部改动的独立只读审查 | 没有缺陷，也没有风险；5 条备注，4 条是文档与注释的精度（`change_voters` 文档里“最后试的节点没连上”的条件不精确；`Unreachable` 的文档对 watch 不成立——watch 最后报的原因可能来自更早的一次连接失败，之后它连上过节点；“是否被接手另行说明”对 `register` 不成立，它一律答 `Unavailable`；`outcome.rs` 一处注释说过头了），1 条是帮助函数里残留的全路径 | 全部处理，见 8.2.3 |
| 28 | 对第 27 轮之后全部改动的独立只读审查 | 没有代码缺陷，也没有风险；3 条备注（`UnavailableReason::Unreachable` 的文档说“没有发出可能被接手的东西”，但原因描述的是最后一次尝试，更早的尝试可能已被接手；`change_voters` 文档里“条目提交不了”那一段的原因少了 `Unreachable`；新的转发 seed 帮助函数没有用到两个旧测试上） | 全部处理，见 8.2.3 |
| 27 | 对第 26 轮之后全部改动的独立只读审查 | 没有代码缺陷；2 项风险（慢调用的预算没算“上一次记住的 leader 先被问到而连不上”的一跳，约 2 秒，leader 刚死时的第一次调用因此少一次尝试；第 26 轮改出的新结局——“被连上的 seed 反复点名一个连不上的 leader，交换跑到期限为止”——没有写在该写的地方，`UnavailableReason::Unreachable` 的文档“没有 seed 连得上”在这条路径上不成立）、5 条备注（“立刻结束”的原因不总是 `Unreachable`；两处注释不再准确；规则的两一半只有一半有测试；目标与“是否点名”分两次加锁读取；测试文件超过 500 行、重复的 import、一处注释） | 全部处理，见 8.2.3 |
| 26 | 对第 25 轮之后全部改动的独立只读审查 | 没有代码缺陷；1 项风险（`change_voters` 的公开文档承诺得比 `run` 做到的多：单 seed 的客户端在 leader 的第一次尝试失败后，seed 的主机也通了的话“连续连不上”的规则立刻结束调用；一次转发到不接手的节点会让不应答的 seed 被访问超过预算算的次数；被连上却不吭声的 seed 用掉一次完整的尝试）、4 条备注（测试里“连不上”的节点从不计数；预算的两个 `run` 测试留下邻近的变异；记录里时长写错；一个早就有的行为：点名的 leader 连不上被算作“试过一个 seed”） | 全部处理，见 8.2.3 |
| 25 | 对第 24 轮之后全部改动的独立只读审查 | 1 项风险（两次 leader 尝试之间若有一个 seed 的主机不通，连接超时加停顿吃掉了预算，leader 只得到一次完整的尝试，结局的原因还成了 `Unreachable`——而移除一个已死的 voter 正是这个命令常见的用法）、2 条备注（再多一次转发要第四次停顿，只能靠那 1 秒的余量；经过 `run` 的测试没有钉住第三次停顿，注释也不对）。第 23 轮的修复（拒绝的时间在续租时暂停）与其余文档被确认正确 | 全部处理，见 8.2.3 |
| 24 | 对第 23 轮之后全部改动的独立只读审查 | 1 项风险（管理调用的预算只留了一次停顿、没留转发的跳数：多 seed 的客户端里 leader 的尝试失败后路由转到下一个 seed、它再转发一次，`retry_pause` 较长时 leader 只得到一次完整的尝试；新加的单元测试只是复述公式，没有经过 `run`）、3 条备注（五处公开文档没说拒绝的时间“只在命令在途时计”；`Unresolved` 的来由少列一条；`add_learner` 的文档没写它的 `Unavailable` 结局）。上一轮的修复（拒绝的时间在续租时暂停）被确认正确、完整、有测试 | 全部处理，见 8.2.3 |
| 23 | 对第 22 轮之后全部改动的独立只读审查 | 服务端与客户端合为一份：1 个缺陷（**第 21 轮的修复引入**：续租时把拒绝的计数清零，而续租每 `observe_window/5` 一次，计数永远到不了一次操作的时间，`LostReason::Refused` 在通常的租约窗口下根本到不了，五处文档说的与代码相反）、2 项风险（`retry_pause` 设成 1 秒以上的客户端只得到一次慢尝试；`attempt_timeout` 设成 30 秒以上的客户端在调试构建里撞上 `debug_assert`，在发布构建里把连不上误判为“可能已发送”）、3 条备注（“放得下整次尝试”的测试没有钉住“第一次总是发起”；`Unresolved` 的文档把来由列成穷尽；`MembershipRefused` 的文档少了 `add_learner` 的地址拒绝） | 全部处理，见 8.2.3 |
| 22 | 对第 21 轮之后全部改动的独立只读审查，同样分服务端与客户端 | 服务端没有缺陷；1 项风险（文档说 `change_voters` 给两次 30 秒的尝试，而按第 21 轮“放得下整次尝试才发起”的规则，第一次用满 30 秒后剩下的 29.95 秒不够第二次，调用在约 30 秒就放弃）、4 条备注（旧探测条目的注释没删；测试注释里的界说反了；两处措辞；`MembershipRefused` 的文档没写建群的用法）。客户端 1 个缺陷（同一件事）、2 项风险（“放得下整次尝试”的测试后半段用累计计数，断言偏弱；续租停车时清零拒绝计数的那一行没有测试）、若干备注（哑监听器在对端关闭后空转；“去问下一个节点”说得过满；三处文档略偏；“整次尝试”的规则相对 `attempt` 参数，而连接超时固化在客户端里，留有隐患） | 全部处理，见 8.2.3 |
| 21 | 对第 20 轮之后全部改动的独立只读审查，同样分服务端与客户端 | 服务端没有缺陷；1 项低风险（条目计数在走的阶段只看留下来的 voter 的最大值，leader 刚把自己移除并亲自答复时它们可能都还没应用最后一条，于是数出 3）、6 条备注（我写的“从两个 voter 到五个 voter 一次替换是直接的一步”算错了，实际经过联合配置；`MembershipRefused` 的文档说“什么都没做”，而同一次调用里更早的步骤可能已提交；`NodeStatus.voters` 的“最多超前一条”不成立；`change_voters` 的公开文档把结局说得太死；探测条目在第二次读状态里选节点，并发调用可能把刚移除的节点加回成 learner；记录里有旧测试名）。客户端没有缺陷；2 项风险（被操作的剩余时间截短的那次尝试里挂住的连接仍被归为“可能已发送”——leader 不可达时最后一次尝试正是如此；“被拒绝就换一个节点”的轮换加在了不经过的分支上，结果未知的命令被拒绝时其实一直问同一个节点）、若干备注（拒绝的计数在续租期间还在走；四处文档不准确；`warn!` 会反复打出；一个测试文件超长） | 全部处理，见 8.2.3 |
| 20 | 对第 19 轮之后全部改动的独立只读审查，同样分服务端与客户端 | 服务端没有缺陷；1 项低风险（新加的条目计数测试里，`await_voters` 等的是生效中的成员配置、`applied` 读的是已应用的位置，一个 follower 可能在两者之间被读到而少数一条）、6 条备注（`change_voters` 的公开文档仍没写拒绝与超时；条目下限区分不了“探测 + 一次联合替换”；测试名里的“leader 最后走”没有断言；快照新旧的检查与“探测用任意节点”没有能失败它的测试；一处单元测试注释不对；`AdminReply` 两个变体的文档只说了一半）。客户端 1 个缺陷（**第 19 轮的修复没有生效**：请求的总超时与连接超时相等，而请求的计时器先启动，于是挂住的连接总是被请求的超时切断，仍被归为“可能已发送”）、1 项风险（结果未知的命令被每个节点都在写日志之前拒绝时永远留在在途，耐心的等待者永远听不到答复）、5 条备注（四处文档仍说“答成 `Protocol` 之后不再重开”，与代码和测试相反；新的 swarm 测试去掉 `Guarded` 也能过；驱动测试用了目录不会给排空的拒绝；`Guarded` 对出站的待握手连接不设防、驱动里保留的检查不可达；`0X` 前缀没有测试） | 全部处理，见 8.2.3 |
| 19 | 对第 18 轮之后全部改动的独立只读审查，同样分服务端与客户端 | 服务端没有缺陷；2 项风险（“谁还在”的 metrics 快照可能写于探测条目提交之前：多线程运行时下，处理线程可能在 Raft 核心答复“已提交”之后、写下 metrics 之前读到旧快照，停掉的 learner 会被当成追平、收缩会卡死；探测条目假定 leader 在已提交的配置里，leader 刚把自己移除后的约 150 毫秒内会答 500）、若干测试缺口与不准确的注释、两条已知限制的表述不准确。客户端没有缺陷；3 项风险（被放弃的排空请求会打开一条因为 `Protocol` 而保持排空的闸门；结果未知的命令被另一个节点拒绝时被当成“没人接手”；不受信任的入站连接在被断开之前处理函数可能已经跑过——Kameo 的消息处理只看消息里声明的主体）、5 条备注（连接阶段的超时被归为“可能已发送”；两处文档夸大了闸门重开的条件；`watch.rs` 超长；`is_host_port` 与真正的解析器两个方向都不一致） | 全部处理，见 8.2.3 |
| 18 | 对第 17 轮之后全部改动的独立只读审查，同样分服务端与客户端 | 服务端没有缺陷；2 项风险（`change_voters` 以 leader 追加的配置判断“到位”，未提交的变更会被报成已做；按 id 顺序移除 voter，在已经掉了一些 voter 的集群里会先把还在的那个移走，此后没有法定人数）、13 条备注（`change_voters` 一次只改一个 voter 的设计要点要写进文档等）。客户端没有缺陷；4 项风险（服务过视图的流自己结束时重新开一个已经宣布过的空档；`is_host_port` 放过 IPv4 的十六进制、八进制与简写写法、尾点和 punycode 标签；构造不出请求的错误被归为“可能已发送”；`drain()` 在交给驱动之前被放弃，闸门留在排空态直到租约到期）、11 条备注（`drain()` 各种结果对闸门的影响要写进文档、四个小模块没有单元测试、一处 `SeqCst`、Drain 被应用时再置一次排空已是死代码等） | 全部处理，见 8.2.3 |

#### 8.2.1 审计找到的缺陷

| 缺陷 | 后果 | 证据 |
| --- | --- | --- |
| `AcquireAll` 的能力校验只看第一条 claim | 只有 `Group` 能力的主体把组认领放在前面，就能拿到独占名 | `authorization::every_claim_of_a_batch_needs_a_capability_the_principal_holds` |
| `bootstrap` 不看应用结果，已初始化时直接回成功 | 换 voter 列表或租约窗口重复建群都报成功；`BootstrapConflict` 从未产生；后来又发现被拒绝的 `bootstrap` 可能先把租约窗口固定下来 | `bootstrap::a_cluster_that_exists_is_formed_again_only_as_it_is` |
| 状态机对成员日志丢弃提议者的应答通道 | 每次成员变更都失败，`add_learner` / `change_voters` 实际不可用 | `membership::a_voter_joins_as_a_learner…`、`deployment::…` |
| `status.voters` 把 learner 算进去 | 节点状态报错成员 | 同上 |
| `gprocd change-voters --voters 1 2 3` 被 clap 拒绝 | 部署入口按帮助文案的写法用不了 | `deployment::gprocd_forms_a_cluster…` |

#### 8.2.2 第 12、13 轮的处理一览

服务端：

- 复制请求按字节设界（日志存储的 `limited_get_log_entries`：多个条目合计不超过 1 MiB，单个条目独占一个请求），Raft 监听器的上限相应调到能收下任何一个客户端监听器接受的条目。
- 租约表在漏掉观察后从状态整体重取；非 leader 不再重取；读不到策略时监督任务退出而不是空转。
- `add_learner` 最多等 10 秒，并以 leader 的复制记录核实 learner 是否追平；追不上答 `LearnerBehind`。客户端为这一请求单独给足时间（默认的单次 2 秒不够）。
- Raft core 的任务结束时 `serve()` 与租约监督任务都退出，不再空转。
- `LeasePolicy` 的窗口改为私有字段，构造与读回时都校验。
- 快照上传：帧停止移动或应答迟迟不来时按空闲超时放弃，不再有总时限；接收方按每次读计空闲时间。
- 应用日志时核对集群身份；节点被丢弃时关闭 Raft；打开时拒绝重复的主体指纹和空的受信 voter 列表；voter 的地址在进入成员配置前校验。
- 两个监听器有连接上限；请求体必须在 30 秒内到齐；接受失败后的退避不再拖住关停。
- 节点停掉时对写请求回“结果未知”而不是“未受理”。
- watch 每秒发一个心跳帧；先订阅领导权再取第一个快照。

客户端：

- 结果未知的命令在任何情况下都不被答成 `Unavailable`；被续租打断的在途命令也算未知。
- `Registration::settle(seq)` 按序号查询，等到的结果是确定的；驱动自己落定之后结果仍保留给后来询问的调用者（最多 64 个）。
- 无人持有注册时本地闸门立刻关闭。
- watch：流静默超过三个心跳（且不短于操作超时）按断线处理；期限从第一次轮询算起，拿到快照后清零；转发后先停顿；节点属于另一个集群时换下一个 seed；事件携带 ClusterId。
- 服务另一个集群的 seed 被跳过，全是错的才立刻报 `ClusterMismatch`；leader 提示必须是裸的 `host:port`，否则不跟随；禁用 HTTP 重定向；构不成 URL 的地址不发请求。
- Kameo swarm：每个 peer 一个拨号，所有等待者一起等结果；不同 peer 并行；启动失败可以重试，取 Kameo 全局注册表是启动里最后一个会失败的步骤；第二个 swarm 被拒而第一个不受影响；旧拨号迟到的失败不影响同一 peer 的新拨号；监听在通配地址上又没给对外地址时报错；端点描述过长时说明原因。

#### 8.2.3 第 14 轮及其后的处理一览

服务端：

- `add_learner` 以集群**已提交**的成员配置为准：learner 的条目被提交才算 learner，`LearnerAdded` 与 `LearnerBehind` 都按它判断；leader 没有法定人数、提交不了时答 `Unavailable{Timeout}`。请求到来时若成员变更仍在提交（例如上一次请求的回包丢了），等它结束再重发，而不是拒为 `MembershipRefused`。Raft 的 metrics 结束时区分“节点被停掉”与“没打招呼就结束”，前者不再记 error 日志。
- `bootstrap`：节点投过票但还没收到成员配置时，成员集合为空不等于“集群是空的”，请求照常写下发往 leader；最后答复的 voter 列表在读屏障之后重新读取；两个 `bootstrap` 同时初始化同一个节点时，输家按“已初始化”继续。
- 快照传输：帧从 OpenRaft 默认的 3 MiB 改为 256 KiB，因为停滞判定按帧计时；第一帧之前给两倍的空闲时间（建立连接加握手的时间，再加一个空闲时间；此前从创建请求起算只有 7.5 秒，建立连接本身就可能用掉大半）；最后一帧之后的应答等待按已取走的字节伸缩（不低于空闲时间，按 4 MiB/s 的下限给），接收方还在装载大快照时不再被报成失败而整个重传。
- watch：被拒的 watch（另一集群、请求体读不出或解不出）答一帧 `WatchFrame::Refused`，带节点所在的集群。
- `is_host_port` 的单元测试补上 `user@host:port`、`?`、`#` 等用例（此前删掉 `@` 那条规则也没有测试会失败）。

客户端：

- `drain()`：调用时立刻让本地闸门进入 `Draining`（`admit()` 答 `ClientError::Draining`，`loss()` 仍是 `None`），然后才发命令。目录明确没接手（`Refused`，或没有任何节点收到）时闸门恢复到原来的截止时间；一旦应用就不再恢复；在途期间会话被关闭的话，drain 落空也不会把已关闭的闸门打开。
- `close(self)`：调用时立刻把本地闸门置为 `Lost(Closed)`（计划 §2：“应用的 `Lost` 是本地受理门的终态，可能早于多数派确认释放”）；调用等到目录答复或租约到期，没有任何节点接手时也继续重发，不再返回 `Unavailable` 或无处查询的 `Indeterminate`；目录一直不可达时在本地受理窗内结束，调用者听到 `Lost(LeaseExpired)`。
- 没有任何节点接手的命令把序号归还，下一条命令沿用。更早的尝试可能已被接手、之后节点又拒绝的，按结果未知处理，不当作定论。
- 节点答 `Unavailable{Timeout}`（只有 `add_learner` 会这样答，表示它已为该请求花完了时间）时，客户端不再立刻重问。
- watch：帧属于另一集群时记下集群并换 seed；连着每个 seed 都是另一集群时立刻以 `ClusterMismatch` 结束（此前重试到操作超时后答 `Unavailable`）；时间用完时的判断对“连不上”与“连上了但没视图”一致；每段空档只看这段空档里的应答；本集群节点的应答打断“另一集群”的连排。
- Kameo 拨号：每个调用者从自己发起起等 10 秒，后来者不延长先来者的等待；每个地址最多 3 秒，挂住的地址被放弃后试下一个，它迟到的失败不影响接替它的尝试；没人等待的拨号被丢弃。
- `node_url` 只接受 `host:port`（此前带路径的地址也能构成 URL，请求会被发往别处）；seed 的校验独立成 `seeds_of`，两者都有单元测试。

测试：

- 测试代理新增“从第 n 个请求起不让任何请求到达 voter”（跨连接计数），用来构造“投过票、没有成员配置”的节点；每条连接上 voter 的第一个应用数据记录（TLS 1.3 的会话票据）不再可能被当成应答。
- 丢应答的测试多了一条“命令是往空槽里放端点”的：再应用一次必然被拒为 `StaleTarget`，所以重发后得到的成功只能来自第一次应用的记录（第 13 轮备注指出，`AcquireAll` 重发的两条测试本身证明不了这一点）。
- 新增 12 条集成测试、8 条单元测试；drain 与 close 的测试从 `outcomes.rs` 分到 `winding_down.rs`。

第 15 轮的处理：

- 本地闸门：驱动记住“目录已排空这个会话”；一条 drain 没被任何节点接手时，只有在此前没有排空过、也没有另一条 drain 在排队的情况下才恢复受理。`drain()` 与 `close()` 先在命令队列里占到位置，再改闸门：调用方在队列满时取消，什么都不留。
- 无人持有时的关闭：目录答 `SequenceGap` 时按它给的序号重发，答 `SequenceReused` 时用下一个序号重发，最多四次、共用一个时限。`nobody_holds::the_close_of_a_session_nobody_holds_follows_the_number_the_directory_expects`（一条命令已发出却没有任何节点接手，最后一句柄放手；voter 回来后名字随即释放，而不是等租约过期。第 34 轮把前提改成确定性的：三个 voter 都停掉，命令以 `settle` 探测到已在途之后才放手，再把 voter 启动回来）。
- “更早的尝试可能已被接手、之后的节点又拒绝”按未知处理的守卫只作用于会话命令（`exchange_command_until`）；读与管理请求照旧把拒绝当定论。
- watch 提前以 `ClusterMismatch` 结束的条件加上“本集群的节点没有答过话”；期限只在一处判断（下一次连接之前），不再有两条路径。
- Kameo 拨号：只有当地址队列里还有别的地址时，当前地址才有自己的 3 秒；最后一个地址用调用者的全部时间；后来者带来新地址时，正在尝试的地址从那一刻起计时。
- 地址校验收严：端口只能是十进制数字，IPv6 必须带方括号，主机名只允许字母、数字和 `-._~`；`::1:7000`、`host:+443`、`host:443:443` 这类地址在建客户端时就被拒为 `InvalidSeed`，而不是被归为“可能已发送”。
- `add_learner`：节点只要在已提交的成员配置里就算“已加入”，不论它是 learner 还是早已是 voter；重跑加入流程不会等满 10 秒后报超时。`membership::a_learner_is_not_said_to_be_added_while_the_cluster_cannot_commit_it` 的结尾对已是 voter 的节点再问一次。
- `bootstrap`：已初始化的节点若汇报的成员集合为空，先等它最多 250 毫秒再判定（第 16 轮改为直接读 Raft 状态，见下）。
- `change_voters`：成员变更仍在提交时最多等 2 秒再重发（第 16 轮去掉了套在变更上的超时，见下）。
- 修正两处注释里的数字：快照链路下限约 85 KiB/s（发送方缓冲约 400 KiB 加最多两帧，空闲时间内要送出约 650 KiB；3 MiB 的默认帧是约 450 KiB/s；任何帧大小都不能把下限压到约 55 KiB/s 以下）；第一帧的等待是“建立连接的时间加一个空闲时间”，客户端给连接的时间是快照超时（空闲时间的 4/3），两倍的空闲时间足够。

第 16 轮的处理：

- watch 的空档从中断那一刻起算：`interrupt()` 把 `answered`、`elsewhere` 与连排计数一并清零，中断帧本身和此前的 heartbeat 都不算空档里的应答。`a_watch_that_lost_its_view_and_met_another_cluster_says_so` 改为先等一个 heartbeat 再断线（此前它靠时序才通过）。
- 多线程运行时下第二次 `drain()` 的窗口：先按“Drain 被应用时再置一次排空”补，第 18 轮之后改为“先计数、在闸门锁内读计数”，那一处再置排空随之删去（见下文“第 18 轮之后”）。
- `drain()` / `close()` 改回“先改闸门、再等队列位”：拒绝受理是安全的一侧。队列满时取消调用留下的“本地已停止受理、命令没发”，第 18 轮之后由驱动自己收回（见下文）。
- 带括号的主机必须能解析为 IPv6 地址（`[:::]:7000` 这类被拒）。`node_url` 里再解析一遍 URL 的那一行，在 `is_host_port` 与解析器对齐之后删去。非 ASCII 的域名要先转成 punycoded 形式，IPv6 不能带 zone。
- `change_voters`：只对“Raft 此刻拒收、什么都没写”的两种情形（成员变更提交中、新 leader 还没提交自己的空条目）最多等 2 秒再重发；被接受的变更一定等到结束，不再套超时。`add_learner` 的重试同样覆盖后一种情形。
- `bootstrap` 的 voter 集合改为直接读 Raft 状态（`with_raft_state`），不再依赖可能滞后一轮的 metrics，第 15 轮加的 250 毫秒等待随之去掉。
- `retain=false` 是有意的：被移除的 voter 完全离开成员配置，不保留为 learner。
- 修正 `stalled` 的注释与测试注释、`UnavailableReason::Timeout` 的文档（节点也会发它）。

第 17 轮的处理：

- `change_voters` 的客户端单次尝试从 2 秒改为与 `add_learner` 相同的 30 秒：两步的成员变更不再被 `gprocd` 在 2 秒处切断。
- 第二步撞上别的成员条目时的 `PreconditionFailed`，与“提交中”“新 leader 未提交”一样按“此刻不对、什么都没写”处理，等一等再重发，从集群现在的位置把变更做完。
- `is_host_port`：末段是数字的主机必须能按点分十进制解析为 IPv4 地址（`010.0.0.1`、`127.1`、`2130706433` 被拒）。
- watch：空档的清零补到“服务过视图的那条流自己结束”的路径（节点答 `Unavailable` 后关流）；只有承载过视图的流结束才算空档开始；连接失败不再覆盖本集群节点给过的原因。`a_watch_that_lost_its_view_and_met_another_cluster_says_so` 改成空档里恰好只问到一个另一集群的节点。
- 测试钉住 `retain=false`：被移除的 voter 再次成为 voter 需要先加为 learner（`membership::a_voter_joins_as_a_learner…`）。
- 注释：`stalled` 给第一帧的余量是空闲时间的三分之二；`Timeout` 的文档改为节点实际发它的情形。
- `admin_api.rs` 拆成 `admin_api.rs`（learner 与 voter）、`bootstrap_api.rs`（建群）、`admin_reply.rs`（管理面的应答）。

**审查循环的收敛。** 目录侧第 12–19 轮的缺陷数依次是 4、2、1、1、1、0、0、0（服务端 1、1、0、0、0、0、0、0；客户端 3、1、1、1、1、0、0、0）。第 13、15、16 轮客户端的缺陷都是我上一轮的修复引入的。第 17 轮两边没有缺陷，但仍有风险与备注；目标要求的终止条件是审查不再提出任何问题，所以没有把风险留作“已知限制”，而是继续消除、再审（第 18 轮及以后），各轮的结论见上表。第 37 轮之后，终止条件改为“某轮在代码和文档对行为的陈述上都不报告缺陷与风险；纯措辞精度的备注照修，不再因此要求一轮全新的审查”（用户决定）。

第 17 轮之后（消除保留项）：

- `change_voters`：从当前成员配置出发，一次只改一个 voter——要来的先成为 voter，要走的再离开，处理请求的 leader 最后离开（顺序由 `members.rs` 的单元测试钉住）；每一步是一条直接生效的日志，集群任何时候都在普通的成员配置里。OpenRaft 的规则是“一步的变更能否直接追加，取决于新旧两个配置的法定人数是否相交”，增减一个 voter 总是相交，所以不再进入联合配置。命令幂等：重发时从集群现在的状态接着做。要成为 voter 的节点必须已是成员（learner 或 voter），否则答 `NotALearner`。`members.rs` 里的规则有单元测试；`voters::a_change_of_several_voters_is_made_one_entry_for_each`（第 20 轮改名并从 `membership.rs` 拆到 `voters.rs`）用五个 voter 走完“来三个、重发、一次移除三个且 leader 在其中、剩两个照常工作”。
- 第二次 `drain()` 的窗口：`drain()` 先把“请求了排空”计数加一，再改闸门，再把命令交给驱动；驱动在**闸门的锁内**读计数，只有它收到的 drain 请求数等于被请求的数时才允许恢复闸门。于是要么驱动看见这个请求（不恢复，等这个 drain 自己决定），要么驱动在持有者改闸门之前就恢复了（随后那次改闸门把门关上）。没来得及交给驱动的请求（调用在队列满时被取消）由守卫收回，不留幽灵。`drain_intents.rs`、`drain_intent.rs`、`drains.rs` 各有单元测试。
- 驱动由此拆出几个各有职责的小类型：`Drains`（排空的记账）、`Remembered`（为 `settle` 保留的结果，最新的 64 个）、`SessionEnd`（驱动结束会话的原因，`ended()` 优先读它）、`PendingCommand::outcome_unknown`、`Queued::resolve`、`RenewAttempt::confirmed`、`inflight::outcome_of`；`session_driver.rs` 从 562 行回到 509 行。
- 其余：管理请求在期限过后不再向 Raft 递交；watch 的提前结束与到期时一致，都报遇到的第一个集群；带括号的 IPv6、形似 IPv4 的主机按 URL 库的读法校验；去掉了多余的 URL 解析。

第 18 轮之后（消除保留项，第 18 轮与第 19 轮的处理）：

服务端：

- `change_voters` 一次只收敛一个 voter，从**已提交**的成员配置出发（`with_raft_state` 读 `membership_state.committed()`，`effective()` 只用来判断有没有在途的成员日志）：每步一条直接生效的日志，集群不再进入联合配置；在途的成员日志先等它提交；成功的答复只从已提交的状态产生。判断“哪一步”的逻辑在 `members.rs`（`Members::next_step`），单元测试钉住每条规则。
- 先写一条什么也不改的探测条目（`ChangeMembers::AddNodes`，不添加任何节点——不点名任何节点，所以不要求 leader 在哪个配置里，也不会把另一个调用正在移除的节点加回来），用探测之后的 metrics 判断谁还在：前一刻还确认过、之后停掉的 voter 否则会被当成还在。
- 要来的 voter 先成为 voter，每个必须已经是成员（否则 `NotALearner`，什么也不做）并且已追平（否则最多等 10 秒再答 `LearnerBehind`）；要走的 voter 一个一个走，不在的先走，leader 最后走。
- 第 19 轮：metrics 快照里的 `committed_membership_config.log_id()` 必须与状态里的已提交成员配置一致，否则隔 50 毫秒再看——“谁还在”不能来自探测条目提交之前的快照。`CaughtUp::of` 改为接受两个值，有了单元测试；加了 `gprocd` 进程模式的测试 `a_learner_that_stopped_is_not_made_a_voter_by_a_node_of_its_own_process`。
- 第 19 轮：探测条目不再要求 leader 在已提交配置里（leader 刚移除自己后仍在位约 150 毫秒）。测试加强：一次改动占的日志条目数（来两个 voter 占 3 条、走三个占 4 条，一次全部替换会少于此）、收缩测试钉住 leader、learner 在等待期间回来会被升为 voter、向 follower 发出的变更由 leader 完成。`add_learner` 与 `change_voters` 在客户端各给 30 秒一次、共两次的尝试。
- 快照传输的第一帧给“连接时间 + 空闲时间”（从请求发出起算）。

客户端：

- `drain()` 先记一笔“请求了排空”（`DrainIntents`）再改闸门；驱动在闸门锁内读这个计数，决定一次落空的排空能否恢复受理；没交给驱动的请求由守卫收回并通知驱动（`Notify`），驱动把为它保持排空的闸门重新打开——除非已有排空被应用、另有排空在途或排队、或还有请求没收到。`winding_down::a_drain_given_up_before_the_driver_had_room_for_it_opens_the_gate_again` 在没有这个分支时 4 秒内失败。
- 第 19 轮：`Drains` 加“未决”标记。一条排空被答成 `Protocol`（应答不成体统，会话是否已排空未知）之后，没有节点接手的排空和被放弃的请求都不再打开闸门，只有目录明确拒绝（`Rejected`）或应用（`Drained`）才决定它。`drain()`、`GateState::Draining`、`ClientError::Draining`、`Ownership::admit` 的文档都改成“每条排空都定为‘没人接手’或‘被拒绝’、没有一条被应用或答成 `Protocol`”才重开。
- 结果未知的命令被另一个节点在写日志之前拒绝时保留在途（它的序号与调用者都不动）；`session_driver/outcome/tests.rs` 里当时 5 个驱动级单元测试（现在是 `outcome/tests/drains.rs` 的 4 个）覆盖排空的每一种结果（没人接手、被拒绝、答成 `Protocol`、结果未知、两条排空）。
- watch：空档按空档期间得到的应答来判断（`gap_begins()`），节点给过的原因（`pending_reason`）优先于最后一次连接失败；每条 seed 连续都是另一集群时提前答 `ClusterMismatch`，前提是空档里没有本集群的节点答过话，并且点名遇到的第一个集群。当时单元测试 11 个（`client/watch/tests.rs`，用一个按流的讲法喂帧的 `Story`）。
- `is_host_port` 与真正的解析器（`url` 2.5.9、`rustls-pki-types` 1.16）对齐：主机名只许字母、数字、`-`、`.`、`_`；没有空标签、punycode 标签、连字符在标签两端的标签；标签不超过 63、名字不超过 253 个字符；最后一段是数字（一串数字，或 `0x` 加十六进制数字）时主机必须是不带前导零的点分十进制 IPv4——只是以数字开头的标签（`1node`）是名字。带括号的主机必须是合法的 IPv6 地址，不能带 zone。用一个临时程序对这两个库核对过：规则接受的每个名字，两个库都读成同一个主机与端口。
- `Transport::failure`：构造不出请求的错误（`is_builder()`）与连接失败一样算“没发出”；客户端加 `connect_timeout`（等于一次尝试的时间），连接阶段超时同样算“没发出”，不再让一个不通的主机把排空变成 `Indeterminate`。
- Kameo：libp2p 没有中止单个拨号的接口，也不给拨号设超时，所以驱动记下每一条在途的连接尝试（`Attempts`）：同一地址同一时间只问一次，后来的拨号等待已有的尝试；没人等待的拨号与用尽地址的拨号把该 peer 的尝试停掉（`disconnect_peer_id`，只中止该 peer 的出站尝试）。不受信任的 peer 在连接建立时就被拒绝（`Guarded`，包在 Kameo 的行为外面，入站与出站都拒），任何处理函数都不会为它建立——此前驱动要到收到“连接已建立”事件之后才断开它，期间它随连接一起发来的消息可能已被处理。`kameo::trust::a_peer_that_is_not_trusted_is_refused_before_anything_of_it_runs`、`an_attempt_nobody_waits_for_any_more_is_stopped`、`an_address_whose_attempt_failed_is_asked_for_again_at_once`。

第 20 轮的处理：

服务端：

- “汇报是否看到了提交”的判断（`settled`）与“探测条目重加哪个节点”（`probe_node`）抽成两个纯函数（`voters_report.rs`），各有了单元测试；竞态本身离线造不出来。
- 条目计数的测试改为从两个 voter 的集群出发，来三个、走三个：一次一个 voter 是探测加三条，共 4 条；一次替换整个集合要经过联合配置，两条，连同探测最多 3 条（OpenRaft 的规则是“一方需要的票数 + 另一方需要的票数 > 两者共有的 voter 数”，`{1,2}` 与 `{1..5}`、`{1..5}` 与两个 voter 都不满足，所以不能直接追加）。计数之前先 `await_leader()`，再等计数的 voter 应用到全部 voter（离开的也在内）开始等待时已应用的位置（`await_applied`），不再可能被“先报告了新配置、后应用”的 follower 少数一条。测试改名为 `a_change_of_several_voters_is_made_one_entry_for_each`：leader 最后走的顺序由 `members.rs` 的单元测试钉住，集成测试里没有能失败它的断言。
- `NodeStatus.voters` 的文档改为“该节点上生效中的成员配置”（状态接口读的是 `metrics.membership_config`，可能超前于它应用到的位置）；`AdminReply::NotALearner` 与 `MembershipRefused` 的文档写全；`change_voters` 的公开文档列出三种拒绝、两次 30 秒的尝试与 `Unavailable(Timeout)` 的结局。
- `change_voters` 的测试拆到 `tests/all/directory/voters.rs`，帮助函数（`applied_of`、`await_voters`、`await_applied`）放进 `tests/all/support/voters.rs`。

客户端：

- 连接超时改为“一次尝试的时间减去 50 毫秒，且不少于其一半”（`ClientTimings::connect_timeout`）：连接的计时器一定先于请求的计时器到期，挂住的连接被归为“没发出”。`transport::a_connection_that_never_completes_its_handshake_means_nothing_was_sent` 对一个只接受连接、不应答握手的监听器断言这一点，把提前量去掉时它失败（实测）。被操作的剩余时间截短的那次尝试（短于连接分到的时间）仍被保守地归为“可能已发送”。
- 结果未知的命令被节点在写日志之前拒绝时，下一次尝试换一个节点（`exchange` 在 `Refused` 上轮换）；每一个节点都这样拒绝、持续超过一次操作的时间（默认 10 秒）时，会话以 `LostReason::Refused` 结束，所有等待者都听到原因（此前会永远等下去）。
- 四处文档改成“答成 `Protocol` 的排空把问题留到之后的某条排空被目录明确拒绝为止”；`drain()` 的结果清单补上 `Refused` 与 `ClusterMismatch`，并写明 `Protocol` 的那条排空的序号已经用掉。
- `Guarded` 在 `handle_pending_outbound_connection` 就拒绝已知不受信任的 peer（不做握手），并有了两个不碰全局注册表的单元测试；驱动里不可达的第二次检查删去。
- 驱动测试里被拒绝的排空改用 `SequenceGap`（目录给排空的拒绝只会是序号一类的）；`0X7f000001:443` 有了断言。

第 21 轮的处理：

服务端：

- 探测条目改为 `AddNodes` 一个空集：不添加任何节点，不再有第二次读状态，也不会把另一个并发调用正在移除的节点加回来；`probe_node` 随之删去。
- 条目计数在走的阶段先 `await_leader()`，再以全部 voter（离开的也在内）的最大值等计数的 voter；注释改正（一次替换整个集合经过联合配置；leader 先走时计数会更高而不是更低）。
- 文档：`MembershipRefused` 说“没有再做什么，同一次调用里更早步骤已提交的保持已做”；`NodeStatus.voters` 说“可能超前于已应用的位置”；`change_voters` 的公开文档说结局的原因取节点最后给的或 `Timeout`、已提交的部分保持（第一条就是提交不了的那条时什么都没做）。

客户端：

- 交换只在放得下整次尝试时才发起下一次尝试（第一次总是发起）：被剩余时间截短、无法区分“连不上”与“可能已接手”的尝试不再出现，操作最多提前一次尝试的时间结束。`exchange::` 有了两个对着进程内 HTTPS 节点的单元测试（`client/exchange/tests.rs`）。
- 编号命令在写日志之前被拒绝时，`Refused` 的两个分支都轮换到下一个节点（此前只加在了 `submitted` 的分支上，而结果未知的命令走的是另一个分支）。
- 一条命令为续租停车时，拒绝的计数清零。
- 文档：`Ownership` 的关闭原因里有 `Refused`；`close()` 写明被拒绝的若是关闭本身则不会再问目录；`connect_timeout` 写明只对放得下整次尝试的尝试成立；驱动模块文档写出未知命令的第三种结局。
- `Guarded` 对出站拨号的拒绝改为 `debug` 级别；`watch_on` 对哑监听器的单元测试；驱动测试断言 `end` 与 `ended`；不受信任 peer 的集成测试移到 `tests/all/kameo/trust.rs`。

第 22 轮的处理：

- 管理调用（`add_learner`、`change_voters`）的时限按客户端自己的 timings 推导：两次慢尝试、它们之间的停顿，再加 1 秒（默认 timings 下是 61 秒；第 24、25 轮起给转发的跳数和不应答的 seed 也留了时间，单 seed 是 63.2 秒，三个 seed 最坏 71.2 秒）：第一次尝试用满 30 秒、停顿之后，第二次仍有整段时间；一次慢尝试不短于客户端给一次尝试的时间（第 23 轮改的，见下）；单元测试对几种 timings 钉住这个关系。`exchange_attempts` 加了 `debug_assert`（一次尝试必须长于连接分到的时间）。
- “放得下整次尝试”的测试后半段换用一个新节点，断言至少两次；续租停车时清零拒绝计数有了单元测试（`a_renew_that_parks_an_unknown_command_ends_the_row_of_refusals`，第 23 轮改名为 `…_makes_the_row_of_refusals_stand_still`）。
- 哑监听器在对端关闭后退出读循环（此前在 `Ok(0)` 上空转）。
- 措辞与文档：“下一次尝试从下一个 seed 开始”；`Unresolved` 的两种来由；`connect_timeout` 只对第一次被截到不超过连接时间的尝试归为“可能已发送”；驱动模块文档写出会话以任何方式结束都停止重发；删去旧探测条目的注释；测试注释改为“只限定下界”与“离开的 voter 在被移除的那条之后什么都收不到”；`MembershipRefused` 的文档补上建群的用法。
- 变异 M31 重新对准（`add_learner` 的慢尝试），M120 新增。

第 23 轮的处理：

- 拒绝的时间只在命令在途时计（`registration/refusals.rs`）：续租把命令停车时这段时间**暂停**而不是清零——停车前的时间留着，停车的时间不算，再次开始后接着累加；命令的任何别的结果结束这一串。有两个用暂停时钟的单元测试，驱动层的测试改为断言“停车前的时间留着、再次拒绝后接着算、累计超过预算时会话结束”。
- 管理调用的预算从客户端的 timings 推导：一次慢尝试是“30 秒”与“客户端给一次尝试的时间”中较长者（于是总长于连接分到的时间，`debug_assert` 对任何 timings 都成立）；调用的时限是两次尝试、它们之间的停顿，再加 1 秒。单元测试对 100 毫秒 / 2 秒 / 40 秒的尝试时间与 50 毫秒 / 2 秒的停顿各验一遍。
- `Unresolved` 的文档改为“本集群没有节点作答”并列出来由；`MembershipRefused` 的文档补上 `add_learner` 对不成地址的拒绝；“放得下整次尝试”的测试加了第三段（只剩 200 毫秒时仍然发起第一次）。
- 变异 M115、M120、M31 重新对准，M121–M123 新增。

第 24 轮的处理：

- 慢调用的时限给两次尝试和三次停顿留出时间（`slow_call_ends`：每次 leader 的尝试之前可能有一个转发的 seed，之后各有一次停顿）；默认 timings 下是 61.15 秒。`exchange::` 加了一个经过 `run` 的测试：一个只转发的 seed、一个不吭声的 leader、600 毫秒的停顿、100 毫秒的尝试，leader 被问到两次（`a_slow_call_reaches_the_leader_twice_through_a_seed_that_forwards`，当时约 3 秒）。管理调用文档里的“两次尝试”加上“无论路上有哪些 seed 转发”。
- 五处文档写明拒绝的时间“只在命令在途时计，续租停车的时间不算”；`Unresolved` 的来由补上“本集群的节点答过话之后，连续几个 seed 都是另一集群”；`add_learner` 的文档写上“集群在那段时间里没有提交 learner 时调用以 `Unavailable(Timeout)` 结束”；`MembershipRefused` 里“不成地址的地址”改为引用 `VoterEndpoint::check`。
- 变异 M123 重新对准，M124 新增。

第 25 轮的处理：

- 慢调用的时限把“每个 leader 尝试之前，其余每个 seed 都可能先被问到而不应答”也算了进去（`slow_call_ends`：两次尝试 + 四次停顿 + (2×(seed 数 − 1) + 1)×(连接时间 + 停顿) + 1 秒——多出的一项是上一次调用记住的 leader，它先被问到、也可能连不上（第 27 轮加的）；默认 timings 下单 seed 是 63.2 秒，三个 seed 最坏 71.2 秒）。`change_voters` 的文档写上“路上的 seed 转发或不应答都算在调用的时间里”，结局的原因补上 `Unreachable`。
- 经过 `run` 的测试改为 300 毫秒的尝试（留 250 毫秒给连接），注释改正；另加一个“先是一个握手完不成的 seed、再是转发的 seed、再是不吭声的 leader”的测试（`a_slow_call_reaches_the_leader_twice_though_a_seed_does_not_answer`，当时约 5.6 秒），没有给不应答的 seed 留时间时它失败。
- 变异 M123、M124 重新对准，M125 新增。

第 26 轮的处理：

- `change_voters` 的公开文档只承诺代码保证的：两次尝试在“路上的情形是调用所计算的那些”时都是 leader 的——每次尝试之前其余每个 seed 各被问到一次，转发或连不上；被连上却不吭声的 seed 自己用掉两次尝试中的一次（它可能已接手请求）；一次不点名 leader 的应答多花一次停顿，调用给一次留了时间，更多的只能从 1 秒的余量里出；连续每个 seed 都连不上时调用立刻以 `Unavailable(Unreachable)` 结束，一次尝试之后或一次都没有。
- 一个节点点名的 leader 连不上，不再算作“试过一个 seed”（此前单 seed 的客户端记得一个已经不通的 leader 时，下一次调用在第一跳就放弃，活的 seed 根本没被问到）：`LeaderRouter::hinted()`（第 27 轮并入 `next_hop()`），`exchange::` 里对点名 leader 的那一跳不计入连不上的连续计数；`a_leader_a_node_named_that_is_not_reached_is_no_seed_tried` 经过 `run` 钉住它。
- 测试里“连不上”的节点改为计数它放进的连接（之前从不计数，断言空过）。
- 经过 `run` 的两个预算测试只杀死点名的变异，邻近的变异（少一次停顿、少一次不应答的 seed、没有余量）在 250 毫秒的连接时间里仍能通过：连接时间小于 1 秒的余量，所以这些只能由复述公式的单元测试把住；记在 9.4。
- 变异 M126 新增。

第 27 轮的处理：

- 慢调用的预算多算一项：上一次调用记住的 leader 先被问到、也可能连不上（一次连接时间加停顿）。文档写明一直连不上的 leader 每被点名一次就花掉这段时间，预算不为此兜底——它可能只得到一次尝试或一次都没有。
- 第 26 轮改出的新结局写进该写的地方：`exchange.rs` 的注释、`change_voters` 的文档（seed 被连上而它点名的 leader 连不上时，问到时间用完为止，以 `Unavailable(Unreachable)` 结束；“立刻结束”时的原因也可能是节点先前给的）、`UnavailableReason::Unreachable` 的文档（“没有 seed 连得上，或者 seed 点名的节点连不上”）。
- `LeaderRouter::next_hop()` 在同一把锁里给出下一个目标与它是不是点名的 leader（此前两次加锁读取，多线程运行时下可能错位）；两处注释改正（“连续连不上的 seed；点名的 leader 连不上则清零”“从点名它的那个 seed 之后按顺序试”）。
- 测试：`client/exchange/tests.rs` 拆出 `tests/hops.rs`（点名 leader 连不上、连续连不上的 seed 立刻结束、记住的 leader 不占 seed 的名额）与 `tests/slow_calls.rs`（两个预算测试）；点名的 leader 那条测试断言结局是 `Unreachable`；去掉了重复的 import 与不再准确的 `Node` 注释。
- 变异 M127、M128 新增；M124 改由单元测试与经过 `run` 的测试一起把守（预算里多了记住的 leader 一项之后，经过 `run` 的转发测试在“只留一次停顿”下仍能通过）。

第 28 轮的处理：

- `UnavailableReason::Unreachable` 的文档改为描述最后一次失败的尝试：“没有节点在最后失败的那次尝试里被连上：没有 seed，或者 seed 点名的 leader；那次尝试里什么都没发出，更早的尝试是否可能被接手另行说明”。
- `change_voters` 文档里“条目提交不了”那一段的原因补上 `Unreachable`。
- 转发 seed 的帮助函数 `forwarding_to` 移到 `client/exchange/tests.rs`，`hops.rs` 与 `slow_calls.rs` 都用它。

第 29 轮的处理：

- 文档与注释：`change_voters` 里改为“最后没作答的节点没连上”；`UnavailableReason::Unreachable` 改为“最后一次失败的连接里没有节点被连上……是否被接手另行说明：会话的命令在可能被接手时以 `ClientError::Indeterminate` 结束”；`register` 的文档写明它对可能已被接手的 `Open` 也答 `Unavailable`（重发 `Open` 返回同一个会话，开放的会话不持有名字，没有损失）；`outcome.rs` 的注释改为“这次交换里没有节点接手命令”；帮助函数用短类型名。
- watch：服务过视图的流断掉或静默时，把最后一次失败记为 `Timeout`（一个节点被连上了，它的流没了），到期时不再报更早那次连接失败的 `Unreachable`；`a_node_that_was_reached_and_fell_silent_is_what_the_watch_says_at_the_end` 钉住它（变异 M129）。

第 30 轮的处理（只有文档）：

- `register` 的文档：原因是“本集群的节点最后说的，否则是最后一次连接失败的原因”，它不说明 `Open` 是否被接手。
- `UnavailableReason::Unreachable` 的文档：“节点可能接手了会话的命令、而交换没有答完就结束时，不等待的调用者听到 `Indeterminate`，等待的听到它的结局”。
- `waiter.rs` 的注释写明 `close` 与 `settle` 的调用者也等待，以及为什么。

第 31 轮的处理：

- 服务端：同一个主体、同一次进程启动的重复 `Open` 返回已开的会话，并且**像续租一样重新观察它**（`renew_revision` 移到这条日志的位置，效果是 `SessionChanged` 与 `LeaseObserved`）。此前它“什么也不改”，租约窗口只从第一次 `Open` 起算；而客户端把本地受理窗与首次续租锚定在它那次调用的第一次发出，重试落在窗口后 1/5 之后时，目录在客户端首次续租之前回收会话，本地闸门却还开着。状态机的测试改为断言这两个效果与 `renew_revision`（`a_repeated_open_for_the_same_start_returns_the_open_session_and_observes_it_anew`）。
- 集成测试 `directory::registering::a_registration_made_again_after_its_reply_was_lost_keeps_what_it_claims`：第一个客户端经代理登记，代理扣下每条连接上的第一个回包，4.2 到 4.6 秒之间调用以 `Unavailable` 结束（只有放得下整次尝试的才会发起，所以不会早于 4.2 秒；没有尝试跑得过调用的时间，所以不会晚于 4.6 秒；尝试的次数随每次尝试的开销而定——第 33 轮更正了此处与下一行的数字）；同一 `boot` 再登记一次并报告 ready；再过 2.3 秒（已越过从第一次 `Open` 起算的 5 秒窗口和客户端的首次续租）会话仍被持有、名字仍路由到它。变异 M130（重复的 `Open` 什么都不观察）让状态机测试与这条集成测试都失败。集成测试杀死它靠的是时间：第二次 `Open` 在 4.6 秒之前应用，距目录在 5 秒（自第一次 `Open` 起）提议回收至少 400 毫秒；客户端的首次续租不早于 5.2 秒，目录若没有重新观察，回收会赶在它之前（余量至少 200 毫秒，没有开销时约半秒——第 33 轮更正）。
- 文档：`register` 的文档补上第三种原因“到期前没有答复”与“重复的 `Open` 重新观察会话，窗口从这次调用起算”；`open_session`、`pending_command.rs`、`client_error.rs`、`unavailable_reason.rs`、`waiter.rs` 的措辞按备注改正（“可能接手”而不是“接手”；不等待的调用者由“以命令可能被接手结束的那次交换”告知；`settle` 与 `close` 的调用者等待的原因）。

第 32 轮的处理：

- 重复的 `Open` 也把续租的轮次重置为第一轮之前（`renew_round = BEFORE_FIRST`）：`Open` 是一个新的驱动接手会话，之前那个驱动的轮次对它没有意义；不重置的话，新驱动的头几轮续租会被当作重复、什么也不延长，而客户端把它们都当作确认。状态机测试加了“两次续租之后重复 `Open`，第一轮续租再次生效”。
- 集成测试的第一次调用放宽到 4.6 秒，调用在 4.2 到 4.6 秒之间放弃（尝试的次数随每次尝试的开销而定，开销不超过 16 毫秒时才是十次），注释与记录按实际时间改写（第 33 轮更正了这里的数字）。
- 文档：`SessionChanged`、`ExpiryMiss::RenewAdvanced`、`Lease::reclaim`、`Command::Open` 都写上“或重复的 `Open`”；`register` 的文档改为“目录应用这次调用的 `Open` 之时起，会话被观察一个完整的窗口”，`open_session` 里“不报告为结果未知”的注释与之一致。
- 驱动：续租截断一次尝试时，命令的结果成为未知，不等待的调用者**当场**被告知 `Indeterminate`（此前只在后来一次尝试以“可能已接手”结束时才被告知）；后来加入一条结果未知的命令的调用者，不等待的也当场被告知。两个单元测试钉住（`a_renew_that_cuts_the_attempt_of_a_command_tells_its_caller_the_outcome_is_unknown`、`a_caller_that_joins_a_command_whose_outcome_is_unknown_is_told_so_at_once`）。
- 变异 M130 重新对准，M131–M133 新增。（这次对准出了错，第 33 轮才发现：M130 只替换了 `return` 那一段，`renew_revision` 的移动留了下来，成了半个还原；从这一轮起集成测试在它之下就能通过，而脚本把“任一测试失败”记为检出。见下一节。）

第 33 轮的处理：

- 驱动：续租截断在途命令的尝试时，只把命令标成“结果未知”（有过尝试在途时；停着等重试的命令没有尝试，不标），**不告诉任何调用者**——第 32 轮的“当场告知”撤回。命令在续租确认后重发，它的结局照原来的规则告知：一次尝试以“可能被接手”结束时才告诉不等待的调用者。一个会话里续租先于命令是常态，每个到期的续租都会截断在途的命令；当场告知会把例行的顺序变成调用者的失败（缓存宿主启动时发布名字的那条命令就是这样失败的）。`PendingCommand::attempt_cut`。
- 后来加入一条结果未知的命令的调用者：第一个调用者已被告知时，不等待的加入者当场被告知，原因就是第一个调用者听到的那个（此前写死为 `Timeout`）；第一个调用者还没被告知时（续租截断），加入者也不被告知，与第一个调用者一起等。`PendingCommand::joined`。
- `launch()`：续租到期时先启动续租，排在后面的命令等续租确认后再发。此前先启动命令，下一轮立刻被截断，并被标成“可能被接手”，而那次尝试什么都没发出。队首是 `Close` 时不启动续租：它先发，与“在途的 `Close` 不被续租抢占”一致——否则已被目录回收的会话会让 `close()` 听到 `Lost(Revoked)`，而不是它本要做的关闭（这一轮写的是“队列里有 `Close` 就不启动”，范围过宽，第 34 轮改为只看队首）。
- select 的顺序：在途项的结果先于计时器被听到，续租到点时手里已有的答案被使用，不再为了重发而丢掉。tokio 对已经过去的时刻在注册时就判为到期，所以“答案与计时器在同一轮就绪”可以在测试里确定地造出来：`an_answer_in_hand_as_the_renew_falls_due_is_used_before_the_renew`。
- 测试：`PendingCommand` 的两条单元测试（截断只标记、不告知，没有尝试时不标记；后来加入者被告知的是第一个调用者听到的）；驱动测试 `a_renew_that_cuts_the_attempt_of_a_command_tells_its_caller_nothing_yet`（替换第 32 轮的那条）、`a_renew_that_is_due_is_started_before_the_command_that_waits`、`a_close_that_waits_is_sent_before_a_renew_that_is_due`（第 34 轮改名为 `a_close_that_is_next_to_be_sent_is_sent_before_a_renew_that_is_due`）。全特性 365 个测试全部通过（第 33 轮当时的数字）。
- 核对变异结果时发现 M130 自第 32 轮起只是半个还原：效果不发了，`renew_revision` 却照样移动。半个还原下，leader 的租约表还握着第一次 `Open` 的版本，到期时提议的条件式回收打不中（状态里的版本已经变了），此后每秒重试也都打不中，会话一直活着，所以第 31 轮写的“集成测试在 M130 之下失败”自第 32 轮起不再成立。改正：M130 重新对准为完整的还原（版本不动、效果不发），由状态机测试与第 31 轮的集成测试杀死；半个还原另记为 M140。它对应的真实后果是：从未被应答的 `Open` 留下的会话（没有驱动去续租它）永远回收不掉。为此新增集成测试 `directory::registering::a_session_whose_open_was_never_answered_is_reclaimed_a_window_after_the_last_open`：第一次登记经代理丢回包后放弃，过一个窗口再用同一启动登记，得到的是新会话（id 铸在比此时已应用位置更靠后的日志位置上），而不是原来那个。它杀死 M140，在真实代码上通过（回收发生在最后一次 `Open` 之后约 5 秒）。
- 文档：`lease.rs`、`Command::Renew`、`RenewRound`、`SessionState::renew_round` 与状态机测试的注释都写明轮次“自上一次 `Open` 起”才算重复；`waiter.rs` 与 `UnavailableReason::Unreachable` 改为“命令的一次尝试以它可能被接手结束时告知，续租截断一次尝试不告知”；`drain()` 的文档把“节点接手了排空”改为“节点可能接手了排空”；集成测试的注释按实际时间改写（放弃的时刻在 4.2 到 4.6 秒之间；第二次 `Open` 距 5 秒的回收至少 400 毫秒；首次续租不早于 5.2 秒，没有开销时与回收相差半秒）。
- 风险（两个驱动）保留为已知限制：`open` 的文档写明“一个会话只有一个驱动”，目录不为驱动记账；说明见 9.2。
- 变异 M130 重新对准（完整还原），M132、M133 重新对准，M134–M140 新增。本轮改动涉及的文件上的 42 条旧条目与新条目重跑，全部检出。

第 34 轮的处理：

- **只有交到应用手里的登记才在无人持有时关闭会话。** 此前 `Registration::acquire` 在 `AcquireAll` 被拒或调用被取消时丢开发送端，驱动转为无人持有后无条件发 `Close`。同一启动的第二次登记被拒（`StaleSequence` / `SequenceReused`）时，这个 `Close` 关掉的是第一个登记的会话；取消 `register` 后立刻重试时，它与重试相撞，重试可能得到一个随即被收回的登记。现在 `acquire` 只在名字被授予、返回之前通过请求通道告诉驱动 `Held`（返回前没有等待点，取消的调用发不出它）；驱动只对收到过 `Held` 的登记关闭会话（`closes_on_its_own`）。被拒的登记、在认领途中被放弃的登记什么都不关：会话留给目录的过期回收，同一启动的再次登记可以接管它。与计划 §3 的偏离见 9.1，留下的限制见 9.2。
- `launch()` 只看队首是不是 `Close`：排在别的命令后面的 `Close` 不拦住到期的续租，与 `on_wake()` 的规则一致（此前那条命令被启动后立刻截断并标成“可能被接手”）。
- 驱动循环每一轮在启动任何东西之前，先把通道里已到达的请求取进来（`take_requests`）：到达的 `Close` 在选下一项时已被看到；持有者放手也先被看到，不再多发一次续租。`take_requests` 在断开时交出已排队的请求之后才说无人持有。
- leader 的租约监督：回收的提议有了定论却没打中（`ExpiryNotApplicable`）时，不再用旧版本把会话重新登记——那次移动的效果是在应答之前发出的、还在来路上，由它重新观察；只有没有定论的提议才按原样重新登记。判断独立成 `Reclaim`（`server/node/reclaim.rs`），`LeaseTable::after_reclaim` 有单元测试。
- `on_wake` 用 `match`，在途的若是续租会放回去；模块文档写明“结果先于计时器被听到”，到期时手里已有的答案照常交给调用者。
- 集成测试 `directory::registering`：两条已有测试断言第一次调用以 `Unavailable(Timeout)` 结束（只有“`Open` 被接手而没被应答”才会这样，连接根本失败时不会空过）；新增 `a_registration_made_again_for_a_live_start_and_refused_leaves_the_first_whole`（同一启动的第二次登记被拒为 `StaleSequence` 之后，第一个登记过了下一次续租仍持有名字）。
- 测试工具：进程内的 HTTPS 假节点从交换测试里抽成共享的 `client/fake_node.rs`，看得到请求体；`DirectoryClient::over` 供测试用假节点构造客户端；`reaching_nobody()` 不再开连接（种子不是地址，也不走代理）。`outcome/tests.rs`（580 行）拆成 `tests.rs`（帮助函数）与 `tests/{drains,unknown,turns}.rs`。
- 新的驱动测试（`turns.rs`）：在假节点上跑真正的驱动——交出的登记在无人持有时节点收到 `Close`，没交出的收不到；到达的 `Close` 先于到期的续租被发出；“手里的答案先于续租被使用”改用打开的通道，听到答复后再放手。另加：队列 `[命令, Close]` 不拦续租；告知→截断→加入；`Settle` 一条为续租停车的命令；`closes_on_its_own` 的三种状态。
- 文档：`told_unknown` 的说明改为“一次尝试以它可能被接手结束时的原因”（它说的是尝试，不是有没有人被通知）；`open` 的文档写全双驱动的后果（旧驱动的下一轮例行续租就会成为更高的轮次；两者都在时新驱动的轮次什么也不延长；旧驱动停下后，新驱动的计数越过它停下的那一轮才重新延长；目录在最后一次有效的续租之后五个间隔回收）；重复的续租“以生效中的续租作答”而不是“重放第一次的回执”（`lease.rs`、`Command::Renew`、`RenewRound`）；代理的文档按实际的记录计数改写；状态机测试里一句有歧义的注释删去；`register` 的文档写明认领途中放弃的调用不关任何会话、可以立刻以同一启动重试；§9.1 里一句“因此”所归的原因改正。
- 变异 M137、M138 重新对准，M141–M146 新增，M09 的锚点随 `closes_on_its_own` 改名而更新。本轮改动涉及的文件上的 52 条全部检出。
- 核对变异时发现 M58（无人持有时的关闭不跟随目录给出的序号）一度未被检出，原因是行为变好了：此前持有者放手前一刻排进通道的命令会先被驱动取出、在下一轮被发出并占掉序号，驱动才发现无人持有；现在循环顶部先取请求，同一次调用里就发现通道已断，那条命令从未发出，关闭用的正是目录期待的序号。跟随序号的路径仍然存在——命令已发出、却没有任何节点记下它——于是 `the_close_of_a_session_nobody_holds_follows_the_number_the_directory_expects` 改为确定性地制造这个前提：三个 voter 都停掉，命令以 `settle` 探测到已在途（等待它而不是答“没有待定的命令”）之后才放手，再把 voter 启动回来（第 36 轮起三个都回来，关闭的重试间隔 1 秒）。M58 重新被它杀死；M144（不说会话归它，当时叫 `Held`）也是它杀死的。

第 35 轮的处理：

- 用假节点的三条驱动测试移到 `outcome/tests/closing.rs`，与假节点同一个特性条件；共享的帮助函数上移到 `outcome/tests.rs`。默认特性与 `kameo-remote` 单独的单元测试目标重新能编译，三个特性组合的测试都重跑（第 34 轮只跑了全特性，没有发现）。
- **“归这个登记的会话”取代“交出的登记”**：`DriverRequest::Held` 改为 `OwnsSession`，在两种情况下发出——登记交到应用手里；登记的认领被拒，且拒绝不是序号上的错误（认领是每个登记发出的第一条命令，非序号错误的拒绝只会在会话还没应用过任何命令时产生；对 `Draining` 的多余排除第 36 轮去掉，它在这个序号上到不了）。后一种拒绝说明没有任何登记在这个会话上拿到过名字，留着会话只会把拒绝重放给同一启动的下一次登记；被拒的登记因此照旧关闭自己开的会话，争名失败后同一启动可以重试。因序号错误被拒（会话曾被驱动过，可能是另一个登记的）与在认领途中被放弃的登记仍然什么都不关。集成测试 `directory::registering::a_start_whose_registration_was_refused_registers_again_once_the_name_is_free`（第一次因 `NameInUse` 被拒，名字释放后同一启动再登记得到名字）。这条测试先失败了一次：发 `OwnsSession` 的代码起初写在 `acquire` 里走不到的分支（驱动把拒绝结算成 `Err(Rejected)`），改到实际命中的分支后才通过。
- `register` 的文档写明：“同一启动立刻重试”只对相同的认领成立；别的认领会被拒为序号重用，这样的会话活到整整一个窗口内没有该启动的登记为止，换认领要换启动。9.2 相应改写，并写明两个驱动中的任何一个放手都会关掉会话。
- 重写后的关闭测试（跟随目录给出的序号）把持有者的重试间隔放宽，不依赖 voter 在约 100 毫秒内开始监听（第 35 轮先放宽到 500 毫秒；第 36 轮评审指出这样三次尝试里只有一次能遇上在监听的 voter，改为 1 秒并让三个 voter 都回来）。
- “答案在手先于续租被使用”的测试改在暂停的时钟上做：计时器先自己触发，再由测试结束这次尝试，不依赖 tokio 对过期计时器首次 poll 的行为。
- `told_unknown` 保留第一个原因（`get_or_insert`），`attempt_cut` 的注释照实（截断让它保持原样）。
- 文档：回收打不中时的说明改为“效果在这次调用返回之前就已发出、还在等着被消费”；双驱动的说明收紧（旧驱动的轮次从越过对方的那一轮起算更高；落后四个间隔以上就会在目录释放名字后继续受理）；`unattended_close` 的注释补上 `SequenceReused` 时用下一个序号；代理的注释按实际的记录计数改写（voter 的第一个加密记录是它的握手，票据紧随其后）；登记测试帮助函数的注释写明 `Timeout` 这个原因本身不证明 leader 提交了 `Open`。
- 状态机测试补上“比生效中的续租更旧的轮次，以生效中的续租作答”（`state_machine::lease`、`cluster`）。假节点：去掉一个走不到的分支，连接被重置时结束该连接而不是 panic。
- `tests/all/directory/winding_down.rs` 超过 500 行：两条“无人持有”的测试（闸门立刻关闭、关闭跟随目录给出的序号）移到新的 `tests/all/directory/nobody_holds.rs`，`winding_down.rs` 当时回到 413 行。
- 变异 M142–M144 的锚点随 `OwnsSession` 改名而更新，M147–M149 新增；M09、M58、M144 的过滤器随测试移到 `nobody_holds` 而更新。本轮改动涉及的文件上的 58 条全部检出。

第 36 轮的处理（没有代码缺陷，只有测试与文档）：

- “答案在手先于续租被使用”的测试去掉对调度器顺序的依赖：先手动 poll 驱动一次（续租的计时器被登记、尝试被等待），推进时钟让计时器自己触发，再发出答案，之后才把驱动交给调度器——它的下一轮两个分支都已就绪，由 biased 的顺序决定。
- 关闭测试：重试间隔改为 1 秒，三个 voter 都启动回来。此前 500 毫秒的间隔下，关闭的三次尝试分别落在尚未开始重启的 voter、从未重启的 voter、唯一在监听的 voter 上，只有最后一次能成功；第 37 轮评审算出这样余量仍只有约 2 秒：关闭对每个 seed 各问一次、间隔一次停顿，三个都连不上就放弃，而第一个回来的 voter 是它第三个问的。第 37 轮改为 2 秒（见下）。
- 被拒后重试的循环接受 `Lost(Revoked)`：被拒会话的关闭恰好落在重试的认领之下时，这是合法的一步。
- 去掉 `acquire` 里对 `Draining` 的排除：认领是每个登记发出的第一条命令，非序号错误的拒绝只会在会话还没应用过任何命令时产生，`Draining` 在这个序号上到不了；文档里“非序号错误的拒绝”与代码一致了。`Rejection::is_fault_of_the_numbers` 有了单元测试，说明改为“这个序号不是会话期待的下一个”。
- `register` 的文档按实际写：同一启动、同样认领的再次登记“以第一次认领得到的结果作答；若目录从未应用它，则以在这个会话上第一次认领会得到的结果作答”；被拒登记的会话“在关闭被应用之后”这个启动才能再登记，在此之前重试会得到同一条拒绝（别的认领则是序号重用），关闭恰好落在重试之下时听到 `Revoked`；被目录拒绝（`ClientError::Rejected`）指的是这一种。
- 记录：9.1 里“只有交到应用手里的登记才关闭会话”改正；9.2 里别的认领得到的是 `SequenceReused` 还是 `StaleSequence` 按会话是否又发过命令区分；`open` 文档里“落后四个间隔以上”改为“超过四个”；第 35 轮的小节标题改成与前几轮一样的写法，第 34 轮关于 M58 的一条移回第 34 轮。
- 变异 M147、M148 的锚点随 `Draining` 排除的去掉而更新。

第 37 轮的处理（没有代码缺陷）：

- 关闭测试（跟随目录给出的序号）：重试间隔改为 2 秒，放手后关闭的尝试落在第 0、2、4、6、8 秒，对第一个 voter 重启的容忍约 4 秒；注释按实际的顺序写（先问第二个 voter，第一个回来的是它第三个问的）；放手前先断言名字确实由持有者的会话持有，“被释放”因此不再是孤零零的一个 `None`。
- “答案在手”的测试：让时钟越过续租时刻的那一步，从 `advance` 改为测试自己的 `sleep`——tokio 文档承诺运行时无事可做时自动推进时钟，`advance` 会不会触发计时器只是 1.54.1 的实现性质。注释写明第一次手动 poll 登记的是测试任务自己的唤醒器，这个做法不能再依赖那一轮里的唤醒。
- `Rejection::is_fault_of_the_numbers` 改为不带回退分支的 `match`：以后每加一个拒绝都要先归类才编译得过；单元测试补上两个变体。
- 注释与说明：`unattended_close` 的模块说明写全（交到应用手里的、或被直接拒绝的登记）；`acquire` 里“认领是每个登记发出的第一条命令，非序号错误的拒绝只会在会话还没应用过任何命令时产生”；`closes_on_its_own` 说的是“会话没有以别的方式结束”；首次授予的本地有效期写明是受理窗（观察窗的五分之三）；`register` 文档一处断行合并。
- 记录：过期的测试名、变异表（去掉重复的一行，改正 M133、M134、M137–M143 对应的测试）、第 35 轮标题前后的空行、8.2 表的行序（第 18 轮移到降序块的末尾）、8.1 下那段指向 8.2 的表、第 34 轮一行里没有处理条目支撑的两项、9.2 的“超过四个间隔”。
- 最终代码上的验证（2026-11-29 18:47，第 38 轮的注释改动之后重跑，结果与 17:31 那一遍相同）：140 条变异全部检出；8 个特性组合 clippy 零警告、测试全部通过（默认 94、`server` 219、`server,kameo-remote` 251、`cache` 196、`server,cache` 344、`kameo-remote,cache` 203、`kameo-remote` 101、全特性 376）；打包产物在 workspace 之外被两个消费程序跑通。
- **终止条件自此改变（用户决定）**：某轮在代码和文档对行为的陈述上都不报告缺陷与风险；纯措辞精度的备注照修，不再因此要求一轮全新的审查。

第 38 轮的处理（没有代码缺陷与风险，只有文档）：

- 记录：G2 的陈述改为按实际的启动方式分述；“补充证据”小节里那条测试去掉的是两个 voter；四处过期的测试路径或名字改正（`voters::a_change_of_several_voters…`、`winding_down::a_close_under_way…`、`kameo::trust::…`、`…_makes_the_row_of_refusals_stand_still`）；§7 的规模、§4 的打包输出、布局说明里的三处（68 行测试、vendored 里没有超过 500 行的文件、第五处具名类型在 `validated.rs` 的宏里）按实测改；变异表去掉 M44（由 M62 取代）与 M66（早先未检出、此后从清单去掉），表里的编号与清单的 140 条对上并写明来龙去脉；“补充证据”小节的两条计数、9.3 的窗口范围按现状改。
- 记录里的措辞：管理调用时限的说明补上“记住的 leader 连不上的一跳”；“默认 9 秒”改为“计划首轮 15 秒观察窗下是 9 秒”；两处“当时”的计数标明是当时；`LeaderRouter::hinted()`、`drain_waiting` 标明后来并入或改名；“审查循环”一段与“第 17 轮之后”的四条从 8.1（缓存）移到 8.2.3；`### 5.1` 改为不编号的小节。
- M30 的过滤器加宽到全部丢应答的测试：结果不变，仍是两条测试失败（评审说的第三处断言在其中一条的后半段），记录里“两条”属实。
- 代码注释（两位评审的措辞备注）：关闭测试的说明补上“届时须已知 leader”与“趁没有续租到期时请求”；`unattended_close` 的“被直接拒绝”改为“因非序号错误被拒”，`MOST_SENDS` 的说明改准；`acquire` 里“同一启动、同样认领”；`owns_session`、驱动收尾处的注释；租约监督里效果与应答的先后（同一步里发布）；`register` 文档里“从第一次发出的时刻起，取在发出之前”。

第 39 轮的处理（没有代码缺陷与风险，只有文档）：

- 记录：第 17 轮一行不再说“到此收敛”；结论里写明双驱动风险是“不再保留风险”的例外；9.3 的窗口范围按测试实际所用（1–30 秒）改写；因小节改名而悬空的四处引用改指“补充证据”小节；第 34 轮一行里“3 项窄的风险”改为 2 项；§6 之后缓存侧的代码改动列全（M06、M07、请求体超时）。
- 记录里的措辞：8.2 的引言写明审查做到第 38 轮、下表第 18 轮以后最新的在前；9.4 里两段的缩进改正；变异表去掉重复的两行（M57、M45 各并回一行）；等价变异的说明改准；`a_registration_made_again…` 写全；“重启类测试都断言”限定为两条全组重启的测试；两处时长标明“当时”；重复的两段审查循环说明并为一段；`kameo::trust::` 去掉多余的括注；单元测试的分布里“租约监督”改为“租约表、回收的判断”。
- 注释（评审的 1 处缺陷与 6 条措辞）：状态机测试里那句注释按测试实际的顺序改写（第二轮续租直接生效，之后的第一轮是比生效中更旧的轮次），残留的变量名一并改掉；`take_requests` 的说明；回收判断里效果与应答的先后（同一步里、紧随应答发布）；两处 `LONG_ASK` 的说明（只有无人持有的关闭才一定等满这段时间）；`open` 文档末句；`unknown.rs` 一处注释；三处“那次尝试什么都没发出”改为“尝试至多刚刚开始”。
- 评审提出的 M47 一项是提问时漏给了编号清单，清单里有 M47，表里那一行无误。

第 40 轮的处理（没有代码缺陷与风险，只有文档与一条测试的前提）：

- 状态机测试 `reclamation_hits_only_while_the_renew_revision_still_matches`：`opened_at` 改为打开会话那一刻的实际位置（夹具的日志位置从 0 数起：配置 0、`Open` 1、认领 2、续租 3），此前写死的 2 是租约从未停留过的位置，“回收没打中”那一步有没有续租都通过；现在它确实依赖那次续租。夹具文档里“从一数起”改为“从零数起”。测试 `a_session_of_another_start_cannot_renew_or_command_this_one` 说的是它没做的事，改名为 `a_session_of_another_start_is_another_session_and_its_close_leaves_the_holder_untouched`。
- 回收打不中时的三句说明（`Reclaim::Missed`、它的测试、`reclaim_expired`）改为准确的表述：移动会话的那次应用在答复回收之前就发布了效果——多半在更早的一步，两者恰好同一批应用时才在答复的同一步里紧随其后；监督任务读到它们之前手里已有这个答复，结论不变。
- 测试真正依赖那次续租之后，为“回收时不再核对版本”补了一条变异（M150：把 `expire` 里的版本比较去掉），这条测试杀死它；清单因此是 141 条。
- 其余措辞：`registering.rs` 一处原因说的是起作用的那个（会话已越过那个序号）；`fake_node.rs`、`SessionDriver::new`（“构造”而不是“启动”）、`lease_table.rs` 测试里的两处说明。
- 记录：8.2 引言的轮数；两处引用改为计划 §2 与 §4；两行验收条目并为一行；若干措辞（“八处（九个数字）”、“完整的一遍”、一条测试名、“当时 413 行”）。

**审查循环的结束（用户的决定）。** 第 38、39、40 轮在代码与测试上都没有缺陷与风险，每轮剩下的只是记录与注释里的过期引用、数字和措辞，都已处理。第 41 轮（只审文档）进行中时，用户要求结束。最终状态的验证范围：最后一次完整验证链在 2026-11-29 18:47 对当时的代码运行（变异 140 条全部检出、8 个特性组合 clippy 零警告、测试全部通过、打包与两个消费程序跑通）；此后只改了注释、一条测试的前提（`opened_at`）、一条测试名，并新增变异 M150。这些改动之后重新验证过：fmt 干净、141 条变异的锚点全部匹配、M150 检出、clippy 与 rustdoc 干净、全特性测试 376/376；没有再跑完整的变异清单，也没有重跑其余七个特性组合。

## 9. 偏差、已知限制、未验证

### 9.1 与计划的偏差

- `gprocd` 的入口在 `src/bin/gprocd/main.rs`（清单里 `[[bin]] path`），不是计划里提到的 `src/bin/gprocd.rs`；`src/server/client_api.rs` 等同样按“`foo.rs` + `foo/`”拆分。这是布局规则的要求，功能不变。
- `CacheRuntime::attach`、`DatasetCache` 与计划 §6.2 的拟议 API 一致；另加了 `get_many`、`get_stale`、`cursor_of`、`wait_ready`、`entries`。
- 错误类型多了 `CacheError::TooLarge` 与 `SourceError::TooLarge`：变更数超过 65 536，或编码后超过 16 MiB 的请求在提交处就被拒绝，不发、不计流量。
- OpenRaft 固定在 git 提交上，同时声明了 `version = "0.10.1"` 以便打包；打包产物里 `server` 特性会回退到 crates.io 的 0.10.1 正式版，不包含该提交里的三处修复（首次成员日志刷盘、快照安装确认、日志 I/O 进度）。仓库内构建用的是提交版本。
- 清单没有 repository、documentation、readme 字段；`license` 写的是 `MIT OR Apache-2.0`，需要确认。
- 2026-11-28 对外接口的变化（都来自审计与审查的修复）：
  - `Registration::settle` 改为 `settle(seq)`，按命令的序号查询结果；
  - `WatchEvent::Snapshot` / `Changed` 带 `cluster`；watch 协议多了一个心跳帧 `WatchFrame::KeepAlive`；
  - `AdminReply` 多了 `AnotherLeasePolicy` 与 `LearnerBehind`；`CommandReply` 多了 `NoCommand`；`BridgeError` 多了 `TooLarge`；`NodeError` 多了 `PrincipalTwice` 与 `NoTrustedVoters`；
  - `LeasePolicy` 的窗口改为私有字段，用 `observe_window()` 读；
  - 删掉了两个从未产生的拒绝变体 `Refusal::UnknownPrincipal` 与 `Refusal::NotConfigured`（前者不可能发生：监听器只信任已配置的主体的证书；后者由状态机的 `Rejection::NotConfigured` 承担）；
  - `VoterEndpoint::check` 校验 voter 的两个地址；`SwarmConfig` 拒绝“监听在通配地址上又没给对外地址”；
  - 目录节点的两个监听器有连接上限（客户端 1024、Raft 256），请求体必须在 30 秒内到齐；加 learner 时节点最多等 10 秒，客户端为这一请求给 30 秒一次的完整尝试（客户端自己给一次尝试的时间更长时取那个），整个调用是两次尝试、四次停顿、其余 seed 不应答的时间（连接时间加停顿，每个 leader 尝试之前各一次），加上一次调用记住的 leader 连不上的一跳（连接时间加停顿），再加 1 秒（默认单 seed 63.2 秒）；第 17 轮之后 `change_voters` 也是；
  - `ClientError` 多了 `Draining`（`drain()` 之后 `Ownership::admit()` 的答复）；`WatchFrame` 多了 `Refused`（被拒的 watch 以一帧作答）；
  - `Registration::close(self)` 从调用起本地会话即告结束（`ownership().lost()` 立刻给 `Closed`），调用本身等到目录给出定论或租约到期；`drain()` 从调用起拒绝新工作，没有节点接手时恢复；
  - `add_learner`：节点被集群提交后才算加入；成员变更仍在提交时等它结束再重发；没有法定人数时答 `Unavailable(Timeout)`，客户端收到后不再重问；
  - 快照传输的帧固定为 256 KiB（OpenRaft 的 `snapshot_max_chunk_size`）；
  - 第 15 轮之后：`add_learner` 对集群已持有的节点（包括早已是 voter 的）答 `LearnerAdded`；`change_voters` 与 `add_learner` 在“成员变更提交中”“新 leader 还没提交自己的空条目”这两种拒收上最多等 2 秒（`add_learner` 是其 10 秒预算的一部分）再重发，其余拒绝照旧是定论；seed 与地址的校验更严（端口只能是数字、带括号的主机必须是合法的 IPv6 地址）；Kameo 拨号里最后一个地址用调用者的全部时间。
- 2026-11-29 对外接口与行为的变化（第 18、19 轮）：
  - `change_voters` 一次只改一个 voter，每步一条直接生效的日志，集群不再进入联合配置；调用可能被答 `NotALearner`（要来的 voter 还不是成员，什么也不做）、`LearnerBehind`（要来的 learner 10 秒内没追平，此刻之前已做的步骤保持已做）、`MembershipRefused`（别的拒绝，或节点给的 2 秒内等不到可写的时刻）。客户端为它给 30 秒一次的完整尝试（客户端自己给一次尝试的时间更长时取那个），整个调用是两次尝试、四次停顿、其余 seed 不应答的时间，加上一次调用记住的 leader 连不上的一跳，再加 1 秒（默认单 seed 63.2 秒）；条目提交不了时处理方一直等，客户端默认单 seed 约 63 秒后答 `Unavailable`（原因为节点最后给的、`Timeout` 或 `Unreachable`），此时变更可能已做了一部分，再发一次即续做。
  - `Registration::drain()` 的各种结果对本地受理的意义写进了文档：`Unavailable`（没有节点接手）与 `Rejected` 恢复受理；`Indeterminate` 保持排空并重发，直到 `settle()`；`Protocol` 保持排空，此后的排空只有被目录应用或明确拒绝才改变它；调用在交给驱动之前被放弃时，驱动自己把闸门重新打开。
  - 同一个主体、同一次启动的重复 `Open` 像续租一样重新开始租约窗口（此前只从第一次 `Open` 起算），续租的轮次也从第一轮重新开始（`Open` 是一个新的驱动接手会话；回包丢失的流程里没有过驱动，重置对它不起作用，起作用的是窗口重新开始，重置只为“已被驱动过”的会话）；回包丢失后重试 `register` 的应用因此不会在目录回收之后仍被本地受理。
  - 主机名的规则更严也更准：只许字母、数字、`-`、`.`、`_`，没有空标签、punycode、连字符在两端的标签，标签不超过 63、名字不超过 253 个字符；最后一段是数字时主机必须是不带前导零的点分十进制 IPv4；带括号的主机必须是合法的 IPv6 地址且不能带 zone。`1node:7000`、`node1:443` 这类名字被接受（第 18 轮的写法会拒绝它们）。
  - 客户端给连接阶段设了上限（一次尝试的时间减 50 毫秒，不少于其一半）：连接超时算“没发出”。
  - `LostReason` 多了 `Refused`：一条节点可能已经接手的命令，被每个节点都在写日志之前拒绝、在途的时间累计超过一次操作的时间，会话以此结束。
  - 交换的第一次尝试总是发起，之后的尝试只在放得下整次尝试时发起（操作因此可能提前不到一次尝试的时间结束）；被节点在写日志之前拒绝的编号命令，下一次尝试从下一个 seed 开始；一个节点点名的 leader 连不上不再算作“试过一个 seed”：连得上的 seed 继续被问、它继续点名那个 leader，直到所剩时间放不下一次尝试，交换以 `Unavailable(Unreachable)` 结束（此前在 leader 的第一次尝试失败后立刻放弃）；若每个 seed 连续都连不上，交换仍立刻结束。
  - Kameo：不受信任的 peer 在连接建立时即被拒绝（此前是驱动收到“连接已建立”后再断开）；同一个地址同一时间只有一条连接尝试，没人等待的拨号会停掉它的尝试。
- 第 34 轮起，**一个在认领途中被放弃的 `register`、或一个因序号上的错误被拒的 `register`，不再关闭会话**（因别的理由被拒的登记照旧关闭自己开的会话，第 35 轮更正）。计划 §3 写的是“因调用方取消或丢失注册回执……SDK 停止续租，能够确认原会话时尽力关闭，否则由已提交的过期命令清理”。偏离的原因：那个会话可能已被同一启动的另一次登记接管（取消后立刻重试就会这样），关它关掉的是接管的那个登记；此前同一启动的第二次登记被拒时，正是这样关掉了第一个登记的会话。现在只有交到应用手里的登记、以及因序号以外的理由被拒的登记，才在无人持有时关闭会话；其余的留给目录的过期命令清理。

### 9.2 已知限制

本节的各条保留至今；它们的保留未经用户逐条确认。

- 不能说“何时变化”的外部数据源靠轮询（2 ms 起，最长 50 ms 一次）。`MemorySource` 和数据通道另一端的宿主都能说，所以 crate 内的路径不轮询。
- 一个数据服务最多同时服务 256 个连接，另有最多 256 个握手中的连接；每个跟随的进程大约占 1 个连接。监听地址默认是回环地址的空闲端口。
- 服务端空闲的 keep-alive 连接最多保持 30 秒；客户端连接池每个主机最多留 1 个空闲连接、5 秒后关闭。写出一个大回复而对端 30 秒不读取时连接被断开。
- 快照固定：宿主同时最多 16 个，每个调用方最多 8 个，空闲 60 秒后驱逐；正在读页的快照不会被驱逐。
- 请求的体积上界按 `ChangeRequest` 本身计，而通道限制的是包着一层 `DataRequest` 的请求体，两者相差一两百字节；落在这条缝里的请求本地能提交、发往另一进程时被拒绝为 `TooLarge`。对跟随者无影响（它们收到的是更小的变更批编码）。
- 被取走的视图若重新装载时被取消（调用方放弃），装载中的快照只在空闲驱逐时释放，不会调用 `done()`；宿主侧未被应答的快照页请求同样只解除固定。
- 分片的放置信息写在端点地址里，受目录端点地址 4096 字节的限制；会话最多认领 64 个名字，正常使用碰不到。
- `cursor_of` 对从 Store 填充进来的键返回 `None`（视图无法定位它）。
- 内存源为每个删除的键留一个墓碑，做快照时在锁内复制全部键。
- 每个 `RemoteDataset` 各有一个 `reqwest` 客户端。
- 单次快照页里的一个条目总是整体发送，所以一个超过 64 MiB 的值会让跟随者取不下包含它的页；现在提交处已经拒绝这样的变更，只有绕过提交直接写入外部源才会出现。
- 目录侧一条很大的命令（600–800 KB，十几个名字各带十几个 4 KB 的端点地址）在本机上提交要 0.4 秒左右，负载高时 1 秒以上：时间花在状态机的纯转移、把名字记录重新编码成 JSON 和一次同步写上，不在复制上（一次 1 MiB 以内的复制请求约 50 毫秒）。没有为此优化；目录的常规用法里端点地址很短。
- 一个复制请求最多带 1 MiB 的条目（单个条目可以独占一个请求，上限是客户端监听器接受的请求大小加封套）。
- 一次改多个 voter 是一步步做的，每步一条直接生效的日志，集群从不在联合配置里。请求在两步之间被放弃（进程被杀、节点停止服务、客户端的最后一次尝试也被切断——单次尝试 30 秒）时，集群停在做了一部分的普通配置里；命令幂等，再发一次就接着做完。被移除的 voter 完全离开成员配置，不保留为 learner；它多半收不到移除自己的那条日志（leader 追加移除时就关掉到它的复制流），会一直作为候选人预选而不被接受（预选开关是开着的，不会扰乱选举），要由运维停掉。这是 Raft 单成员变更的固有性质。
- 再次 `add_learner` 时给同一个节点换地址不生效：OpenRaft 保留成员配置里已有的节点信息，重加只是追加一条什么也不改的成员日志（旧地址还能通就答已加入，否则等满 10 秒答落后）。这是本接口的选择，不是 OpenRaft 做不到：固定到的提交里有 `ChangeMembers::SetNodes` 能替换节点信息，这里没有提供更新地址的入口。
- 并发两个目标不同的 `change_voters` 会交错进行：各自从已提交的配置出发、幂等，最后完成的那个决定结果。其中一个可能被答 `NotALearner`——另一个调用在它要把某节点升为 voter 之前，已把该节点整个移除。重发即收敛。
- `change_voters` 的处理方对提交不了的条目一直等（客户端默认单 seed 约 63 秒后放弃，答 `Unavailable`，原因为节点最后给的、`Timeout` 或 `Unreachable`，已追加的条目留在日志里，下次调用从新的探测开始）。因此提交耗时超过约 20 秒的集群里，`LearnerBehind` 到不了客户端：每次调用都要先等自己的探测条目提交，再加 10 秒的追平时间。
- `bootstrap` 的冲突检查读的是生效中的成员配置：联合配置已不再出现，但一条成员日志提交之前，生效中的配置可能与已提交的不同。
- Kameo 适配器里 handler 的主体授权（`authorize`）检查的是消息里声明的主体：Kameo 的原生远程调用不向 handler 提供发送方的 peer，主体与 peer 密钥的绑定要由部署保证（每个主体一把密钥，并按 peer 限制可调用的 actor）。
- 快照在断电时的持久性沿用上游 `sm-rocks` 的世代目录做法，这里只保证进程崩溃后的一致性，没有验证断电。
- 快照传输按帧判断接收方是否停止接收：发送方把约 400 KiB 的缓冲填满（最多两帧）后才继续取帧，所以一个空闲时间（`install_snapshot_timeout` 的四分之三，默认 7.5 秒）内要送出约 650 KiB，慢于约 85 KiB/s 的链路装不完快照；换任何帧大小都不能把下限压到约 55 KiB/s 以下。最后一帧之后给接收方的应答时间不低于空闲时间，大快照按 4 MiB/s 伸缩；这段时间从最后一帧进入发送缓冲起算，且假定接收方至少以 4 MiB/s 收下并装载。
- Kameo 拨号：每个调用者从发起起最多等 10 秒；后面还有地址等着时，当前地址最多 3 秒，最后一个地址用调用者的全部时间。libp2p 没有中止单个拨号的接口，也不给拨号设超时：一个地址同一时间只由一条连接尝试去问，后来的拨号等待已有的尝试（它剩下的时间可能比一次新尝试短，失败后再按顺序试下一个地址）；对端连上之后，到它其他地址的尝试无法单独中止，会自行结束（连上成为多余连接，或失败）；没人等待的拨号与用尽地址的拨号会把该 peer 的尝试一并停掉。
- `drain()` 被答成 `Protocol`（节点给出的应答不是对排空的应答）时，会话是否已排空未知，闸门保持排空，直到之后的某条排空被目录应用或明确拒绝，或会话关闭。
- watch 等第一个视图或恢复视图的时间上限是“操作超时 + 一次尝试的时间”：期限只在一次尝试开始或失败时检查，在途的那次尝试不会被期限切断。
- 主机名里 punycode（`xn--`）、带 zone 的 IPv6、以数字结尾却不是点分十进制 IPv4 的名字都被拒绝；`example.com.`（尾点）也拒绝，虽然有的解析器接受它。
- 一个会话只有一个驱动：打开它的那次进程启动。同一主体、同一次启动的第二次 `register` 得到同一个会话：认领相同则重放 `Granted`，于是有两个驱动——哪一个放手都会关掉会话，另一个在下一次续租听到 `Revoked`（这在会话的定义之外，目录也不为驱动记账）；只发过认领而认领不同则被拒为 `SequenceReused`，之后又发过别的命令则被拒为 `StaleSequence`——因序号错误被拒的登记什么都不关，第一个登记不受影响（第 34 轮）。两个驱动都在时，旧驱动的下一轮例行续租（一个间隔之内）就会成为更高的轮次，此后新驱动的轮次什么也不延长，而客户端把它们当作确认；旧驱动停下后，新驱动的计数要越过它停下的那一轮才重新延长，而目录在最后一次有效的续租之后五个间隔回收会话——落后超过四个间隔的话，名字已被释放而新驱动本地仍在受理，直到它的一条命令或一次续租听到 `Revoked`。让 `Opened` 带回下一个轮次能使两个驱动的轮次不相撞，但那改变线上格式，而两个驱动本身就在会话的定义之外，所以没有做（第 33 轮的风险，保留）。
- `register` 在认领途中被放弃，而它的 `AcquireAll` 其实已被应用时，名字留在那个会话里直到租约到期（自目录最后一次观察该会话起一个窗口），SDK 不去关它：同一启动、同样认领的再次登记接管那个会话；别的认领会被拒为序号重用，而每次重试的重复 `Open` 都让会话再活一个窗口，所以换认领要换一个启动，或等一个窗口不试。交到应用手里的登记被放手时照旧尽快关闭；因 `NameInUse` 这类理由被拒的登记关闭自己开的会话。
- `close(self)` 在目录不可达时阻塞到本地受理窗结束（计划首轮 15 秒观察窗下是 9 秒）才返回 `Lost(LeaseExpired)`；需要更快返回的调用方自己加超时。`Close` 在途之后才有这个上界；它排在别的命令后面时不受限，目录若一直确认续租却永不落定命令，就一直等。目录不可达时每 `retry_pause` 重发一次（默认约每秒 20 次），直到受理窗结束。

### 9.3 测试对机器负载敏感

一部分测试依赖真实时间：目录测试里会话的租约窗口从 1 秒到 30 秒（`sessions.rs` 用 1–5 秒；第 12 轮之后新增的测试从 5 秒（`authorization.rs`、`bootstrap.rs`、`identity.rs`、`node.rs`、`watching.rs`、`registering.rs` 等）到 30 秒（`outcomes.rs`、`replication.rs`、`winding_down.rs` 的大部分））、嵌入式 voter 的选举超时是 150–300 ms；缓存的多进程测试给进程 5 秒的租约窗口、给视图 10 秒的就绪期限。这些值是为了让测试快。在这台被别的重负载占满的机器上（18 核），负载 14–32 时全套并行跑 CPU 不够，第一天有两次全量矩阵各有 1–4 个这样的测试失败（租约被目录按规则回收、`gprocd` 二十秒内没走到故障点、子进程起得慢）；同样的测试在同样的负载下单独重跑都通过。第二天的全矩阵是在负载 7–15 下跑的，8 种组合全部通过；当晚每改一轮就把全矩阵重跑一遍（负载 2–10，共四遍，数字相同），11-29 凌晨对当时代码的那一遍负载 4–5，8 种组合全部通过；2026-11-29 18:47 对最终代码的那一遍负载 4–10，8 种组合也全部通过。跑这套测试需要一个有空闲 CPU 的机器；要重跑时，失败的若是 `directory::` 或 `cache::os_processes::` 下与租约、超时有关的测试，先单独重跑它再判断。

第二天的测试里，`drain_withdraws_routing_and_keeps_the_grant_until_close` 在负载下约八分之一的机会失败，查到底不是负载本身：是一个真实的缺陷（在途的 `Close` 被续租抢占，第 8.2 节），已修。它休眠一个完整的租约窗口，窗口只有 5 秒，负载很高时仍可能被目录按规则回收。

### 9.4 没有验证到的部分

- 只在一台机器上测过（回环地址）。跨机器部署、真实的磁盘故障、网络分区没有测；“杀掉进程”用的是本机的子进程。
- 外部数据源适配器（实现 `DatasetSource` 的真实持久后端）没有；测试里的适配器都是进程内的替身。
- Kameo 适配器只按 G4 的范围验证，没有和真实的业务 actor 一起跑过。
- 打包产物的 `server` 特性没有单独构建过（消费工程只用了默认特性与 `cache`）。
- 第二天的修复里，下面这些只有代码审读，没有确定性的测试（触发条件无法在测试里可靠地制造）：
  - Raft core 的任务崩溃后 `serve()` 与租约监督任务退出（无法注入 core 的 panic）；
  - 监听器的连接上限、请求体的 30 秒超时、接受失败后的退避不拖住关停；
  - 租约监督任务在漏掉观察后重取（需要落后 4096 批以上）；
  - 被续租打断的在途命令被标为结果未知：标记本身在第 33 轮之后有了单元测试（`attempt_cut`），“续租恰好到点，随后重发又连不上节点”的集成交错仍无法可靠地制造；
  - watch 在节点不发中断帧就结束流时不会被过期的期限终止；快照上传不再有总时限（结构上如此，单元测试只覆盖了看门狗）；
  - `add_learner` 对“追平”的核实本身（本机上追平在毫秒内完成，测试只能证明 10 秒的上限），以及节点不再是 leader 时把请求转走；
  - `bootstrap` 先比对 voter 再写租约策略的顺序（被拒绝的请求不会固定租约窗口）；
  - Kameo swarm 的驱动以任何方式结束时 `is_running` 变为假。
- 当晚的修复里，下面这些同样只有代码审读或单元测试，没有确定性的集成测试：
  - drain 在途期间会话被关闭，之后 drain 落空不重开闸门（`Gate::resume` 只作用于 `Draining`，有单元测试；集成层面无法可靠地制造这个交错）；
  - `exchange_attempts` 里“更早的尝试可能已接手、之后的节点又拒绝”按未知处理的守卫，以及 `Refused` 之后归还序号：没有任何 API 路径能在会话中途产生 `Refused`；
  - 快照帧大小（256 KiB）、停滞时钟从第一帧起算、应答等待按字节伸缩：没有慢链路可测；客户端级读超时若回到快照客户端，也没有测试能发现；
  - 两个 `bootstrap` 同时初始化同一节点时输家的处理（毫秒窗口）；
  - `add_learner` 里 Raft metrics 结束的分支；
  - 测试代理跳过会话票据记录：实测 reqwest 总是等票据到了才发请求，这个交错没有出现过；
  - Kameo swarm 启动后一直不确认监听的超时路径（`NotListening`）：libp2p 的 TCP 传输同步绑定端口，端口被占时当场失败，这条路径造不出来；
  - 第 15 轮的修复里，下面这些同样只有审读或单元测试：
    - 两条 drain 同时在途、前一条没人接手时闸门不恢复（`waiting_for(&SessionCommand::Drain)`，当时叫 `drain_waiting`；只有顺序调用的那条有集成测试）；
    - 第二次 `drain()` 与驱动恢复闸门之间的多线程竞态：已由“先计数、在闸门锁内读计数”消除，计数与守卫的逻辑有单元测试，但交错本身无法在测试里可靠地制造（测试都跑在单线程运行时上）；
    - watch 提前判 `ClusterMismatch` 时“本集群节点答过话”的条件（需要 leader 提示指向另一集群的节点才能触发）；
    - `change_voters` / `add_learner` 对“提交中”“新 leader 未提交”两种拒收的等待重试（需要变更恰好在两次尝试之间提交）；`bootstrap` 直接读 Raft 状态后并发建群的交错（不再依赖时间）；同一个 watch 路径上请求体解不出时的 `Refused{Malformed}` 帧；
    - 快照链路下限（约 85 KiB/s）、应答时间里仍在途的字节与 4 MiB/s 的假定：没有慢链路可测；
  - 第 16、17 轮与消除保留项的修复里：`change_voters` 对“提交中”“新 leader 未提交”的重试循环（2 秒的上界、每次调用前检查、只对这两种拒收重试）——需要变更恰好在两次尝试之间提交，没有测试；并发两个目标不同的 `change_voters` 交错时的最终状态（各自幂等，重发即收敛；没有测试）。watch 的空档清零与“连接失败不覆盖节点给过的原因”在第 18 轮之后有了单元测试；多线程运行时下第二次 `drain()` 的窗口在第 18 轮之后由计数与闸门锁消除，被放弃的请求有集成测试；`node_url` 里再解析一遍 URL 的那一行已删去。
  - 第 18、19 轮的修复里，下面这些只有代码审读、单元测试或不能确定复现的集成测试：
    - metrics 快照新旧的检查（第 19 轮服务端第一项风险）：判断本身有了单元测试（`voters_report.rs`），调用处是否使用它没有测试；竞态窗口是 Raft 核心答复“已提交”到下一轮开头写下 metrics 之间（同一轮里可能还在等 I/O），进程模式的测试 `a_learner_that_stopped_is_not_made_a_voter_by_a_node_of_its_own_process` 跑在生产的多线程调度下，但即使没有这个检查也多半通过，不能确定复现；
    - 探测条目不再点名节点，所以 leader 刚移除自己后约 150 毫秒的窗口不再有专门的问题；窗口本身没有测试；
    - 出站拨号被 `Guarded` 在握手前拒绝时驱动的记账（`Attempts`）与等待者的收尾：只有审读；
    - 被操作的剩余时间截短的那次尝试里挂住的连接（短于连接分到的时间）：仍归为“可能已发送”，保守；完整的尝试有了确定性的单元测试；
    - `Attempts` 在 `ConnectionEstablished` 时的记账，以及对端连上又断开之后“沿用仍在途的尝试”的路径：一个进程里起不了第二个 Kameo swarm（全局注册表只能取一次），没有集成测试；拨号在 `swarm.dial` 立刻出错时的推进、对端已连上时 `stop` 不动它的连接，同样只有审读；
    - 不受信任的 peer 被拒绝：`Guarded` 的两个单元测试直接断言入站与出站的连接都拿不到处理函数；
    - `drain()` 在交给驱动之后被放弃：由代码顺序保证（`permit.send` 之后紧接着 `handed_over()`，中间没有等待点），守卫的语义有单元测试，没有集成测试；
    - `Registration::ended()` 优先取驱动记下的原因（`SessionEnd` 本身有单元测试）；
    - `watch` 里新流开始时把 `served` 置假：`Story` 直接喂帧，不经过 `poll_next`；去掉它没有任何测试失败（见 3.1 的等价变异）。
    - 慢调用预算的两个经过 `run` 的测试只杀死点名的变异；邻近的变异（少一次停顿、少一次不应答的 seed、去掉余量）在测试用的 250 毫秒连接时间下仍能通过——连接时间小于 1 秒的余量——只能由复述公式的单元测试（`client::admin_client::`）把住；生产里连接时间 1.95 秒，这些变异在那里会让 leader 少一次尝试。
- 第 33–37 轮的修复里，下面这些只有代码审读或单元测试：
  - `register` 在认领途中被取消后立刻重试：集成层面无法确定地制造这个交错。“没交出的登记不关会话”由驱动级测试（假节点上跑真正的驱动）钉住，“交出的登记不说会话归它”由集成测试（关闭跟随目录给出的序号）钉住；
  - 回收的提议有了定论却没打中（`Reclaim::Missed`）在真实代码上的路径：只有单元测试钉住判断与租约表；提议等待期间发生领导权更替时跳过了 `resync`，靠缓冲的效果保持一致，是审读的结论；
  - 关闭测试（跟随目录给出的序号）的时间余量：对第一个 voter 重启的容忍约 4 秒；“答案在手”的测试依赖 tokio 文档承诺的自动推进时钟。
- 大命令的提交延迟（9.2）没有优化，也没有做性能测量。
