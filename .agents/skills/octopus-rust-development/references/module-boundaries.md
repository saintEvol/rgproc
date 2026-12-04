# 让类型与职责成为独立修改单元

## 判断边界

默认一个具名生产 struct/enum 一个文件，不限定 actor。类型自己的定义、impl、序列化转换及私有辅助函数共同构成该文件的职责。问“这个类型应落在哪个领域目录”，而不是“现有文件还塞不塞得下”。出现下列情况时优先拆分：

- 一个文件并列定义多个领域 struct/enum、DTO、消息或 actor。
- 一次修改需要穿过大量无关 handler、工具、SQL 或验证规则。
- 持久化访问、领域决策、协议解析、用户文本混成同一个执行流程。
- 不同测试群分别服务互不相关的业务能力。

启动参数、消息、状态分别是具名类型，也默认独立文件；“与某 actor 相关”不等于必须挤进它的实现文件。多个类型属于同一能力时，用 `foo.rs` + `foo/` 组织，而不是合并源码文件。`foo.rs` 只负责子模块声明与必要导出；子文件承载具体类型和职责，禁止新增 `mod.rs`。函数内部短小临时类型可就地定义，不以此为模块级类型聚集开口。

enum 不按变体拆文件，struct 不按字段拆文件；类型与其 impl 留在一起。大型实现仍按消息处理职责或纯服务继续划分，不把逻辑集中搬到另一个巨大 `helpers.rs`。没有必要为每个一行私有辅助函数建立文件。

## 结构示例

以下是目标组织方式的示例，不是已经存在的目录。小类型直接使用一个文件；需要一组类型和实现的能力使用同名入口文件与目录：

```text
src/
  workflow.rs                     声明 api/actors/execution/publish 与必要导出
  workflow/
    api.rs                        门户，封装 lookup/ask
    actors.rs                     声明各 actor 子模块，提供装配所需导出
    actors/
      delivery.rs                 声明 delivery 的子模块和导出
      delivery/
        delivery_actor.rs         OrchDeliveryActor 及其 impl
        delivery_args.rs          启动参数类型（存在时）
        delivery_tick.rs          tick 消息类型及其相关实现
      recovery.rs                 其他 actor 同样按实际类型拆分
      recovery/
      executor.rs
      executor/
    execution.rs                  声明以下三个子模块和必要导出
    execution/
      turn_launch.rs              TurnLaunch
      turn_outcome.rs             TurnOutcome
      turn_launcher.rs            TurnLauncher trait
    publish.rs                    声明发布能力子模块与必要导出
    publish/
      validation.rs
      acceptance.rs
```

`octopus_core` 的领域类型同样使用 `orchestration.rs` + `orchestration/{task_lifecycle,node_kind,workflow_kind,...}.rs`，由 `orchestration.rs` 声明和导出。不要把“共用类型放 core”误读成“所有共用类型放 core 的一个文件”。

例如 `workflow/execution.rs` 可写：

```rust
mod turn_launch;
mod turn_outcome;
mod turn_launcher;

pub(crate) use turn_launch::TurnLaunch;
pub(crate) use turn_outcome::TurnOutcome;
pub(crate) use turn_launcher::TurnLauncher;
```

可见性按真实消费者收紧；示例不要求公开所有类型。Rust 自动从同名目录解析这些子模块，无需 `#[path]` 或 `include!` 绕路。改造旧目录时将模块入口一起迁到具名文件，不能同时保留 `foo.rs` 与 `foo/mod.rs`。

把定义分文件只解决组织问题。若独立业务实例的状态仍集中在全局执行器，仍需按 [Actor 所有权](actor-ownership.md) 判断运行架构；任务和在线用户都适用。

## 拆分时保留清晰依赖

- 先定所属域与入口，再移动定义和调用；依赖从编排指向纯规则与存储端口，避免子模块互相回调形成隐性环。
- 优先私有或 `pub(super)`，跨 crate 的必要接口才 `pub`。不要把所有字段公开来让拆分通过编译。
- 模块 re-export 用于组织正常的 API 边界，不是旧实现兼容层；不必为了分文件让所有调用方知道内部目录路径。清晰的导出可以把局部修改限制在所属类型和实际受影响调用点。
- 组合根和父 Manager 可通过所需装配接口创建/监督 actor；业务调用默认使用门户，高频持有 ActorRef 的条件见 Actor 所有权参考。不要把装配导出当作普遍绕过层级边界的理由。
- 共用类型按语义归属存放。只有确实跨域共用的值类型才进入 core，不用 `common.rs` 或 core 做垃圾桶。
- 保留规范格式与有用注释。生成文件、fixture 的体积单独判断，不能用它们替手写业务巨文件辩护。
- 测试按行为与模块归属组织；本仓集成测试放 `tests/all/` 并在入口登记，避免顶层 `.rs` 被忽略或增加链接二进制。

## 对现有大文件的处理

局部改动时，选择本次涉及的具名类型及其完整实现作为拆分单位；不要仅搬出几行薄包装，让实际业务仍堆在旧文件。若边界天然牵涉多处，同步调整调用链，不保留双轨兼容层。新增类型优先新文件，已有聚集方式不能成为继续追加的理由。

只有用户要求系统性重构时才展开全仓拆分。无需为没有涉及的大文件建立缺陷台账、豁免清单或计划仪式。

布局依据见 [Rust Edition Guide：No more mod.rs](https://doc.rust-lang.org/edition-guide/rust-2018/path-changes.html#no-more-modrs)。本项目选择具名入口文件与同名目录；不使用 `mod.rs` 是项目约定，不是声称 Rust 已删除对它的支持。
