# Actor 门面转发与通用通信组件

按通信形态选择框架机制：定向请求用 ask/tell，透明门面用 forward，一对多事件分发选广播组件。先检查 Cargo.lock 对应源码；本参考核对版本为 Kameo 0.22.2、kameo_actors 0.8.1。

## 统一 actor 门面 → worker：优先 forward

```text
调用者 ── ask ──> FacadeActor ── forward ──> WorkerActor
调用者 <──────────── 原始回复通道 ─────────── WorkerActor
```

- 门面提供稳定入口，完成权限/参数校验、实例定位及必要的创建，再用 `ctx.forward(&worker, msg).await` 委托。业务工作及实例状态属于 worker；Manager 也可兼任门面，具体职责决定是否需要独立门面类型。
- 门面 handler 的 Reply 使用 `ForwardedReply<消息类型, WorkerReply>`。框架把 ask 的原始回复通道交给 worker；输入是 tell 时按 tell 转发。返回 ForwardedReply，不自行伪造完成回复，也不丢弃转发结果。
- forward 等待的是发送/邮箱容量，不等待 worker 的业务回复。门面可继续接收其他消息；不能把 `worker.ask(msg).await` 等完再返回当作同等的透明转发。
- 门面对外回复契约应与被转发请求一致。需要汇总多个 worker、转换回复或执行后续编排时，使用明确的协调状态与委托回复机制，不强套透明 forward；长工作仍回到所属 actor 管理。
- 背压需有明确语义：`ctx.forward` 遇满邮箱会等待；需立即返回过载时用 `ctx.try_forward` 并保留错误路径。不要在异步 handler 使用 `blocking_forward`。
- worker 的定位仍默认按名字 lookup，明确高频路径才缓存引用。外部消费者只依赖门面契约，不需要知道 worker 类型、数量和放置方式。
- forward 传递回复通道，不把 worker 的状态迁到门面。不同实例路由到不同 worker 可并发；同实例仍定位同一状态所有者，不能随机分散到无状态关联的 worker。

本仓可参考 `crates/octopus_ai/src/agent.rs` 中 `AgentActor` 的 `Message<AiChat>` 实现：解析会话子 actor 后调用 `ctx.forward`。只参考该机制，文件聚集、引用缓存及其他既有结构仍按现行准则判断。

## 广播/发布订阅：按路由维度选现成组件

| 需求 | kameo_actors 组件 | 路由语义 |
| --- | --- | --- |
| 一个事件类型向监听者广播，可加条件过滤 | `pubsub::PubSub<M>` | `Subscribe` / `SubscribeFilter`，发布给符合过滤条件的订阅者 |
| 多类事件按 Rust 消息类型分发 | `message_bus::MessageBus` | 以类型注册 `Recipient<M>`，`Publish<M>` 发给该类型订阅者 |
| 显式主题、层级 topic、glob 订阅 | `broker::Broker<M>` | 按 topic 与订阅 pattern 匹配 |
| 确实需要 exchange、queue、binding 等路由概念 | `message_queue::MessageQueue` | direct/topic/fanout/headers 等交换路由；先核实所需队列语义 |

- 生产者发布领域事件，消费方自行订阅。不要为已有同等能力维护自制订阅表、逐个发送循环或字符串/JSON 万能事件总线。
- 消息继续采用领域 struct/enum。MessageBus 利用 Rust 类型区分消息；Broker 的 topic 是路由键，按协议集中构造，不能让领域闭集退化成散落的字符串判断。
- 框架内部使用 ActorRef/Recipient 保存订阅是原生订阅协议。业务方通过门户找到总线并注册；无需为了“默认名字寻址”重写框架内部实现。
- 订阅生命周期归消费方或负责装配的 Manager：明确何时建立/撤销、总线或订阅者重建后如何恢复。注册表名字与广播订阅是两种不同关系，重新注册名字不自动等于重新订阅。
- 总线按所属功能挂入已有监督树；跨域共用时明确负责它的 Manager。无需为了事件通知建立又一棵独立生命周期树。

## 显式选择 DeliveryStrategy

PubSub、MessageBus 和 Broker 的投递策略影响容量等待、丢弃与后台任务行为。按业务需求选择，不因为枚举有默认值就无意接受默认 `BestEffort`。

| 策略 | 0.8.1 行为 | 设计时明确 |
| --- | --- | --- |
| `Guaranteed` | 等待订阅者邮箱接纳；慢订阅者可拖住广播 actor | 是否允许背压传到发布路径 |
| `BestEffort` | 立即尝试发送，邮箱满可跳过该次投递 | 消息是否允许丢失、是否有适当补读方式 |
| `TimedDelivery(duration)` | 对各订阅者等待容量，单次发送有时限 | 是逐订阅者时限，不是整轮总时限 |
| `Spawned` | 分离后台任务执行投递，广播处理可先返回 | 积压任务资源与并发投递顺序 |
| `SpawnedWithTimeout(duration)` | 后台投递且每次发送有时限 | 超时后的业务语义及资源上限 |

`Guaranteed` 在这里是投递等待策略，具体发送仍是 tell，不表示所有订阅者的业务处理已完成。`ask(Publish(...))` 得到的是广播 actor 对发布请求的回复，不是所有订阅者处理结果的聚合。需要消费端确认时选择明确的应答/聚合协议，不根据策略名称推断额外保证。确需持久恢复的业务继续使用既有持久机制，不给普通通知强加落库。

本仓 `crates/octopus_web/src/backfill_bus.rs` 已使用 `PubSub<BackfillProgressEvent>` 和 `BestEffort`，是组件用法的参考；其现有装配位置、句柄暴露等不自动成为架构范式。

## 其他现成 actor 也应先盘点

- `pool::ActorPool`：固定 worker 池分发工作与池内广播。适用于可分配的工作；不能替代按用户/任务 ID 唯一归属的有状态实例。
- `scheduler::Scheduler`：延时/周期消息发送；先核对调度取消与目标生命周期，不重复写通用定时分发器。
- `future::FutureActor`：以一个 future 作为执行行为；需要这种生命周期包装时先评估现有实现。

依赖复用不是强迫所有场景使用最复杂组件。选择满足实际语义的现成机制；只有确认框架缺能力后才自造，并在实现处简述理由，不另建登记系统。

API 参考：[Context::forward](https://docs.rs/kameo/0.22.2/kameo/message/struct.Context.html#method.forward)。kameo_actors 的组件与 DeliveryStrategy 以项目本地锁定 0.8.1 源码的 `src/lib.rs`、`pubsub.rs`、`message_bus.rs`、`broker.rs` 为准；不要用未核实的新版本行为替代。
