# Actor：分层监督与业务实例所有权

## 通用原则与监督树

以运行期的功能域和业务实例划分 actor。天然具有独立生命周期的逻辑实例拥有专属 actor，独立管理状态、接收命令、完成/停止及恢复；workflow 任务、在线用户、连接和 engine 都是这条原则的应用。

```text
Application                         应用总根、总监督者
  ├─ WorkflowManager                管理和监督任务树
  │    ├─ TaskActor(TaskId A)        自己的阶段状态机
  │    └─ TaskActor(TaskId B)        自己的阶段状态机
  ├─ UserManager                    管理和监督在线用户树
  │    ├─ UserActor(UserId A)        该用户的状态与操作协调
  │    └─ UserActor(UserId B)        该用户的状态与操作协调
  └─ XxxManager                     其他功能域
       └─ InstanceActor(Id) × N
```

这是项目目标职责示意，不是对现有类名或已实现拓扑的声明。每个有运行期 actor 树的功能域有 Manager；纯类型、算法、序列化等源码模块不因“模块”二字强加 Manager。子树有真实独立的生命周期/失败域时可再设子监督层，避免扁平化成一个巨型 Manager。

`Application` 监督各功能 Manager，处理应用启动/停止与域级故障；Manager 负责本域实例的工厂、监控、监督、路由、容量和全局协调。它们不承接每个实例的完整业务执行。**监督树表达生命周期归属，消息路由可直接到实例，也可由统一门面使用 forward 委托给 worker。** 门面转发与广播选型见 [Actor 通信组件](actor-messaging.md)。

Manager 和实例 actor 定义在所属域 crate；`runtime` 是组合根，装配 Application、Manager 的依赖和跨域端口。Manager 在域内创建并监督子 actor，不必为普通域内创建额外造一层 runtime 工厂 trait。跨域依赖成环时才使用调用方域定义、runtime 实现的端口。

## 每个实例一个所有者

| 实例 | 身份与状态所有权 | 生命周期要点 |
| --- | --- | --- |
| 工作流任务 | `TaskId`；阶段推进、控制命令、安排作业、收取结果 | 需要执行协调时激活；完成或无需驻留时释放，持久状态支持恢复 |
| 在线用户 | `UserId`；用户级状态、操作协调与连接集合 | 多设备/标签页汇入同一用户 actor；上线创建/激活，离线按明确策略回收 |
| 连接/会话 | 自身连接或会话 ID；只拥有连接级状态 | 生命周期需要独立管理时可建子 actor，不复制用户级状态权威 |
| 作业 attempt | `JobId` / `AttemptId`；一次有 fence 的执行 | 需要独立监督/取消时建 worker actor，其余可用所属 actor 管控的工作任务 |
| engine/订阅实例 | 对应领域的实例 ID；实例生命周期与命令协调 | 不替代既有框架已经拥有的内部调度 |

同一逻辑实例同时只有一个有效的运行期状态所有者。角色、模型配置等可跨实例共享，不能据此把不同任务或用户的可变状态集中到一个角色 actor。也不要仅把函数冠以 Actor 名称，实际状态仍由共享 map/Mutex 和旁路共同修改。

用户操作通过用户 actor 协调，账户、订单或任务自己的领域状态仍由各自 actor/领域事务维护；用户 actor 不能成为复制所有领域状态的巨型对象。跨用户或全局操作由相应 Manager 协调，不绕过实例所有者直接改其状态。临时在线状态无需强行持久化；需恢复的业务状态沿用数据库权威。actor 释放不等同于业务任务关闭，仍遵守 settled/closed 的现行语义。

## 实例间并发，实例内有序

- 默认消息处理循环依次处理该 actor 收到的消息，状态变更在这条路径完成；不同 actor 可并发。无需为单一所有者的内部状态额外复制一套共享锁式协调。
- 普通异步 I/O、异步服务调用可以直接在 handler 中 await，完成前置阶段后再推进下一阶段，这是正常的实例内串行执行。等待期间该 actor 暂不处理下一条消息，其他 actor 仍可运行；不因操作耗时长就强制移到后台。
- 如果该实例在执行期间还需要及时处理取消、查询等控制消息，再将长工作交给受控 worker/任务。actor 记录必要的进行中状态，接收结果后按需要核验阶段或执行代次，再推进下一阶段；后台工作不能绕过它修改其拥有的状态。
- CPU 密集计算和同步阻塞 I/O 与异步等待不同：应使用已有 engine 执行线程、有界阻塞执行设施等，避免长时间占住 Tokio 异步执行线程。把同步计算包装进 async 函数不会使它自动让出线程。
- 多个发送者的实际入队顺序不自动满足业务前置关系。需要防止越阶段、旧结果覆盖或重复执行时，检查当前阶段、执行代次或序号；这些机制按实际问题选择，不为所有消息统一添加版本/序号。
- 后台工作与所属实例关联，具有取消、退出回收和完成回传；旧代工作不因 actor 重建而获得写回资格。已开始的 `spawn_blocking` 不会因 abort 句柄强制停止，须协作取消；必要时使用可终止的进程边界。
- 避免 A 的 handler 等待 B、B 又等待 A 的同步 ask 环；采用无环调用关系或完成消息。改成名字查找不会消除这种死锁。

## 寻址：默认名字注册与 lookup

寻址回答“现在向哪个实例发送”。`register/lookup` 维护名字与 ActorRef 的对应，lookup 本身不发消息，也不承担消息处理确认。

- 用平台实例 ID 生成注册名，名称构造函数单源；不以标题、角色名或昵称替代身份。门户在使用时 lookup，使普通调用方不必长期持有目标 ActorRef。
- Manager 负责实例唯一激活与退出；注册冲突、名字缺席要明确处理，不静默假装实例存在。
- 有明确高频数据路径或性能测量依据时，可直接持有 ActorRef。在实现处简述原因及引用的有效范围、替换/失效后的获取路径即可，不建立审批台账。缓存留在恰当的 actor/域层，不让 web 持有 actor 句柄。
- 区分监督重启与终止后重新创建。本项目 Kameo 0.22.2 的 `supervision::new_factory` 在监督重启中复用 ActorId 和 mailbox；不能照搬 Erlang 新 PID 的行为，宣称每次重启都让旧 ActorRef 的发送通道失效。完整重新 spawn 则会创建新实例，按名获取可避免调用方一直绑定旧实例。升级时核对锁定版本的这些语义。
- 父子监督关联、actor 自身以及框架广播组件内部的订阅引用按其原生 API 管理；它们与普通业务调用方长期缓存目标引用是不同用途。订阅的建立、取消与实例替换由相应生命周期负责。

## 通信：按确认需求选择 tell / ask

| 方式 | Kameo 0.22.2 本地语义 | 选择依据 |
| --- | --- | --- |
| `tell(msg).send().await` | 等待发送/入队结果，不等待 handler 回复；有界邮箱满时可能等待容量 | 不需要处理应答的单向通知 |
| `ask(msg).send().await` | 先发送，再等待 handler 或委托回复路径返回结果；失败以 SendError 返回 | 需要确认处理、受理或取得结果 |

- Erlang 的 `cast/call` 对应单向通知/请求应答；但 `gen_server:cast` 可忽略目标不存在而返回 ok，不能把这点套到会返回发送错误并支持背压的 Kameo 本地 tell。
- `ask` 的成功回复确认协议承诺的处理已发生。若返回的是 `Accepted`，确认的是受理；若 API 承诺完成，应完成后再回复。选择 ask 后必须等待并检查应答，不能发完就把操作标为成功。
- `mailbox_timeout` 与 `reply_timeout` 是不同等待。ask 超时表示调用方未在期限内取得回复，不会自动撤回已入队消息或取消处理；重试副作用遵循已有幂等/查询协议。
- 默认 handler 返回的错误经 ask 传给请求方；tell 没有回复接收方，其 handler 的未处理错误会进入 actor 的 `on_panic` 路径，默认会停止并触发相应监督策略。预期的业务拒绝采用明确回复/结果协议，不用吞错日志掩盖它，也不应被误判成基础设施崩溃。
- 确定需要把工作移出消息循环后，优先使用 Kameo 原生 `ctx.pipe` 把结果作为消息交回自己，或按语义使用 `ctx.pipe_with` / `ctx.spawn`；普通异步等待可直接在 handler 内完成，不强制使用这些机制。不要重造一套 actor 调度器。`ctx.spawn` 可委托 ask 的回复，但不使后续状态变更自动串行；这些后台 future 不因 actor 停止就自动取消，生命周期必须由所属实例管理。
- 普通进程内处理确认优先由 ask 的应答协议表达。只有业务确实要求跨进程重启恢复/持久副作用时，才沿用已有持久事件、幂等和对账；不要给所有消息强加落库流程。现有终局主链的持久可靠性要求继续生效。

## 监督、失败与资源边界

- 用 `supervise` / `supervise_with` 建立父子监督；普通 `link` / `spawn_link` 是对等死亡关联，不提供同样的自动重启。独立实例采用 `OneForOne`，真正共享失败域或启动依赖时才选择 `OneForAll` / `RestForOne`。
- 明确选择 `Permanent` / `Transient` / `Never`。任务正常完成、用户下线不应因误用 Permanent 自动复活；业务失败与 actor 故障分别处理。
- 父 actor 退出时，其负责的子树和关联后台工作有明确的停止/回收规则；重启受次数和窗口限制，不留下孤儿或重启风暴。核心启动失败仍按 AGENTS.md fail-fast。
- Kameo 的 `restart_limit` 与 OTP supervisor 的 restart intensity 不能逐字视为相同：前者按子 actor 限制重启，OTP 超出监督者强度时会停止其子树并退出该 supervisor。需要域级升级故障时按实际框架行为设计，不假定它会自动发生。
- 监督树保证运行期所有权，不替代持久恢复。进程重启、重复激活、旧 worker 回执继续使用现有事务、lease/fence、幂等键；对账触发唤醒/恢复，不另外维护竞争的状态机。
- 限制活跃工作、mailbox 和待调度积压，声明过载时的等待/拒绝语义，配置遵循数据库权威。每实例一个 actor 不是无界创建工作或独占线程的许可。
- Kameo 管应用组织与生命周期；Nautilus 管策略回调和 engine 内部事件。复用框架能力，不重复造监督器或调度循环。

## 按变化选择验证

只验证本次触及的语义：不同实例互不阻塞；同实例阶段不会越序；同用户多端操作汇入唯一所有者；取消后晚到结果被拒；父停止清理子树；实例替换后路由恢复；重复命令不重复副作用；容量限制不丢命令。使用离线可控 worker 与同步信号，不用真网、烧核循环或定时猜测证明并发。

查 API 时以 Cargo.lock 锁定版本为准。创建本准则时项目使用 Kameo 0.22.2；参考其 [Actor 消息与生命周期](https://docs.rs/kameo/0.22.2/kameo/actor/trait.Actor.html)、[监督树](https://docs.rs/kameo/0.22.2/kameo/supervision/index.html)、[ActorRef 注册与查找](https://docs.rs/kameo/0.22.2/kameo/actor/struct.ActorRef.html)。Erlang/OTP 参考 [监督原则](https://www.erlang.org/doc/system/sup_princ.html)及 [gen_server 的 call/cast](https://www.erlang.org/doc/apps/stdlib/gen_server.html)。阻塞任务取消限制见 [Tokio 文档](https://docs.rs/tokio/latest/tokio/task/fn.spawn_blocking.html)。本项目的 Application/Manager 命名与默认名字路由是架构约定，不是所有 actor 框架必须采用的形式。
