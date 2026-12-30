# 运行中的单名授予与释放

本工作树在 `role-based-cluster@9fac3c5` 基础上扩展协议。旧接口 `DirectoryClient::register` 的初始原子集合合同保持不变。动态客户端仍只有一个驱动、一个续租时钟和一条命令序列。部署方应先统一升级所有 voter、learner 及动态客户端。旧程序不能解析新增的命令及回复，也不能安全回放含有它们的日志。当前没有混合版本滚动升级或降级协议。

## 使用

```rust
let members = ResourceName::parse("shop.workers")?;
let shard = ResourceName::parse("shop.inventory.4")?;
let live = directory.register_dynamic(
    BootId::mint(), [Claim::group_member(&members)]
).await?;
let member = live.grant(&members).await?;
live.ready(member.hold(), Offer::resource(&members)).await?;

let gate = live.claim(Claim::exclusive(&shard)).await?;
gate.admit()?;
let hold = gate.hold().clone();
// 在业务存储激活 hold.fence，重建这一代的执行树，核对未决记录。
live.ready(&hold, Offer::with_endpoints(&shard, [endpoint])).await?;

// 先停业务入口，暂时保留授权供在途工作收尾。
live.suspend(&hold).await?;
// 等待在途工作、确认最后刷写并停止旧执行树后，释放这一代。
live.release(&hold).await?;
assert!(gate.admit().is_err());
member.admit()?;
```

初始集合至少含一个名字。常用做法是以组成员身份加入，再逐片获得独占权。组成员与独占权需要对应的 `group`、`exclusive` 能力以及目录中的名字许可。每个会话同时最多持有 64 个名字，组名也占一个名额。释放最后一个名字会保留会话，允许再次申请。`close` 结束会话并使全部准入句柄失效。

## 一致性边界

- `ClaimOne { claim }` 在状态机中检查名字模式、现有持有者、授权以及同时持有上限。新授权以本条日志位置产生 `GrantFence`，初始状态为 `Starting`。同一会话确认同一名字和模式时保留原代次、就绪状态与端点。
- `ReleaseOne { hold }` 校验会话和完整授权，只移除对应成员。最后一个成员退出后删除该名字。原持有者再次获得同名授权时，旧释放、旧发布和旧证明都不能作用于新代。
- 每次有效变更只产生对应名字的变化事件。命令继续走签名、序号和内容指纹去重。相同序号、相同内容的重发复用已存答复。迟到的旧序号不能覆盖新状态。权限拒绝和模式冲突均不修改其他授权。
- `DynamicRegistration::claim` 和 `release` 的本地更新由独立任务与串行驱动完成。发出请求后取消等待不会跳过本地授权更新。驱动在答复不确定时按原序号求证，直到结果确定或会话丢失。持有映射在等待期间串行变更，已有的 `NameOwnership::admit` 无需等待映射锁。
- `suspend` 只撤销目录路由，允许已经接纳的工作刷写。应用必须在此之前关闭本地业务入口。`release` 在发命令前永久关闭该代的所有本地句柄。发送失败后可以用原始 `Hold` 重试释放，此时 `holds` 仍可能列出已退休的名字。必须调用 `admit` 判定可用性。
- `ownership` 反映整个会话。每条写入路径还应检查 `NameOwnership`，并在业务写事务中原子核对本地持久授权。目录不能撤销已经发出的 SQL。RGPROC 负责裁决持有关系，应用负责数据恢复、迁移节流和流量分配。
- `inspect` 的 `Authority::Stale` 只能作为诊断材料。缺少路由、连接失败和成员集合变化都不能替代成功的独占认领。

## 复核

```sh
cargo test --locked --features server --test all incremental -- --test-threads=2
cargo nextest run --locked --features server,kameo-remote
cargo build --locked --features server --bin gprocd
```

[状态机测试](../tests/all/state_machine/incremental.rs)覆盖旧代释放、同序号重发、名字授权、上限、整会话排空及共享成员。这里的[三投票节点测试](../tests/all/directory/incremental.rs)覆盖同时认领、清空后再申请、按名准入、拒绝未授权能力和故意丢失答复后取消等待。Kameo 的网络实例有进程级约束，完整集合用 nextest 隔离测试进程。
