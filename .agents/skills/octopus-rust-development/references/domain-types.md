# 用 Rust 类型保留领域语义

本文件关注类型选择；文件组织同时遵循 [模块边界](module-boundaries.md)：struct、enum、ID newtype、DTO 与消息默认各自落文件，按领域目录导出，不把类型化重构变成新的巨大 `types.rs`。

## 先判断值的性质

| 性质 | 表达 | 本项目示例 |
| --- | --- | --- |
| 平台控制的封闭词表 | `enum` | `TaskLifecycle`、`NodeKind`、`WorkflowKind`、job 结果 |
| 不同身份空间 | 不同 newtype | `TaskId(Uuid)`、`JobId(Uuid)`、`AttemptId(Uuid)`；名称仅示意 |
| 受约束的开放值 | 校验后的 newtype | 注册键、摘要、外部符号、带单位的时长 |
| 互斥形态及其字段 | 带数据的 `enum` | 执行中持有 attempt，完成时持有 outcome |
| 已知结构的载荷 | `struct` | 命令、领域事件、冻结执行规格 |
| 自由文本或真正开放数据 | `String` / 明确扩展字段 | 用户目标、说明、外部原始载荷 |

不要把“强类型”解释成“把所有字符串都换成枚举”。平台支持的闭集与用户动态注册集合不同，不能靠 enum 限制动态能力。

## 同一类型贯穿业务链

如果某节点已经是 `NodeKind`，内部接口就接收 `NodeKind`：

```rust
// 反例：丢失已有类型约束，再次手工维护字符串词表。
fn required_skills(workflow: &str, node: &str) { /* ... */ }

// 方向示意；返回类型按实际领域接口决定。
fn required_skills(workflow: WorkflowKind, node: NodeKind) { /* ... */ }
```

- 业务分支直接 match enum；对必须覆盖完整闭集的决策列出各变体，不用 `_ => 成功/默认态` 吞掉新增项。确实处理“任意其余项”的逻辑可以使用通配，不能机械禁掉所有 `_`。
- `type TaskId = String` 或所有 ID 都裸传 `Uuid` 不能区分身份空间。newtype 字段按边界收紧，解析负责格式检查，实体存在性/归属仍由领域或存储边界验证。
- 封闭且需要调用方决策的错误原因也用类型；具体诊断信息可携带 String。不要为了控制重试/失败分类去匹配报错文字。
- 多个布尔开关或彼此排斥的 `Option` 若能组成非法状态，考虑带载荷枚举。不要对简单流程强上泛型 typestate 框架。

## 协议边界与持久化

```text
HTTP / 工具 JSON / PG 列
    → 明确解析与校验
    → 领域类型 → 门户 → 消息 → 领域服务
    → 明确序列化
    → 外部协议 / 持久化
```

- 数据库 `TEXT`、JSON 字符串是编码选择，不要求领域 API 使用 String。已有 enum 的 ORM/serde 映射优先直接复用。
- `as_str` / `FromStr` / `TryFrom` / serde 转换集中在类型或边界。沿调用链保留类型，不出现 `enum → String → 字符串判断 → enum`。
- 已知 JSON 载荷尽早解析；不要在执行深处反复 `value["status"].as_str()`。真正开放的嵌套配置可以保留，但需声明其边界与校验责任。
- 未知闭集值要明确错误；不使用 `serde(other)`、`unwrap_or_default()` 等把非法状态解释成合法状态。`serde(default)` 只表达语义上可缺省字段，不用于读取旧版本数据。
- Rust 枚举、数据库约束、工具 schema、UI 编码若共享合同，优先从一个权威类型派生；无法派生时明确映射并验证对应关系。不要引入多个平行枚举维护同一词表。
- 不兼容合同变更按现行开发期零兼容规则处理；不自行增加旧值别名、解码回退或双写。真实数据删除的执行范围另按用户授权，skill 本身不授权批量清库。

## 评审线索

检查本次新增/改变字段与调用点，而非把全仓 String 当成违规：`status/kind/node/outcome/reason_class` 等闭集含义字段、字符串 match、类型化后又转字符串的函数签名、已知 payload 的 Value 下标分支、不同 ID 参数的可互换性。

编译器负责类型匹配；离线测试集中在非法输入、序列化合同、状态转移与真实边界映射。不要给每个 getter 或枚举变体添加仪式测试。
