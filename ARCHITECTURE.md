# Wakeflow：Always-on Agent 系统架构方案

> 技术路线：**Python + DeepAgents + DeepSeek Flash + PostgreSQL**  
> 文档状态：M1 已实现，21 项测试通过；真实 DeepSeek 联调待配置 API Key  
> 更新日期：2026-12-21

## 1. 目标与范围

本方案实现 Claude《Building always-on agents》描述的核心运行模型：

```text
事件发生
→ 启动或恢复 DeepAgents/LangGraph 会话
→ 执行一次短暂 Run
→ 保存会话、任务进度和长期记忆
→ 输出结果或等待用户审批
→ 休眠
```

“Always-on”指 Agent 的逻辑身份和状态长期存在，不代表 Python 进程或模型调用永不停止。

### 1.1 第一版只保留两类外部输入

1. **用户消息**：通过本地 Typer CLI 写入。
2. **后台任务结果**：由系统自己的 Task Worker 执行完成后写入。

此外保留一种系统内部事件：**Timer 到期事件**。它不是新的外部消息渠道，只是 Scheduler 到时间后向 Inbox 写入的内部事件。

### 1.2 明确不做

- 不使用 Claude Managed Agents。
- 不接入 Anthropic API。
- 不做 Webhook、IM、邮件、GitHub 等外部渠道。
- 不做多租户和复杂权限体系。
- 不做 DeepSeek Super-agent 文章中的 Router/Worker 多 Agent 架构。
- 不把 DeepAgents Subagent 当作可靠的持久后台任务队列。
- 不开放任意 Shell、任意 Python 代码执行或任意外部写操作。
- 不引入 Redis、Kafka、Celery、Kubernetes、FastAPI；当前规模不需要。

---

## 2. 核心技术决策

### 2.1 总体原则

> **PostgreSQL 保存系统真相，Python 实现状态机，DeepAgents 执行 Agent Loop，DeepSeek Flash 负责模型推理。**

### 2.2 DeepAgents 与应用控制面的职责划分

| 能力 | 负责组件 | 说明 |
|---|---|---|
| Agent Loop、工具调用、上下文组织 | DeepAgents | 使用 `create_deep_agent` 构建 |
| 模型调用 | `ChatDeepSeek` | 模型 ID 使用 `deepseek-flash` |
| 单线程会话状态与断点 | LangGraph Checkpointer | 使用 PostgreSQL 持久化 |
| 跨线程长期记忆 | DeepAgents `StoreBackend` | 使用持久化 LangGraph Store |
| 工作区文件 | `FilesystemBackend` | 使用受限制的本地持久化目录 |
| 用户消息与后台结果队列 | 应用自己的 Inbox | DeepAgents 不替代应用事件队列 |
| 后台任务执行、重试与恢复 | 应用自己的 Task Worker | 使用 `background_tasks` 表 |
| Follow-up 与周期任务 | 应用自己的 Scheduler | Timer 到期后写 Inbox |
| 用户通知 | 应用自己的 Outbox | CLI 主动读取，不做外部推送 |
| 工具审批 | DeepAgents HITL + 应用 Approval | 通过原 `thread_id` 恢复 |

### 2.3 三种持久化状态不能混为一谈

1. **应用表**：Inbox、Run、Task、Timer、Approval、Outbox，是系统控制面事实源。
2. **Checkpointer**：保存某个 LangGraph `thread_id` 的图状态和会话断点。
3. **StoreBackend**：保存跨线程长期记忆，例如用户偏好和长期指示。

Checkpointer 不等于 Inbox，Store 也不等于后台任务队列。

---

## 3. 总体架构

```text
                         ┌──────────────────────┐
                         │      Typer CLI       │
                         │                      │
                         │ say / chat           │
                         │ approve / reject     │
                         │ tasks / notices      │
                         └──────────┬───────────┘
                                    │ 用户消息
                                    ▼
┌──────────────────────────────────────────────────────────┐
│                       PostgreSQL                         │
│                                                          │
│  app schema                                              │
│  ├─ inbox_events       ├─ runs          ├─ timers        │
│  ├─ background_tasks   ├─ approvals     ├─ outbox        │
│  ├─ threads            └─ audit_log                       │
│                                                          │
│  langgraph schema                                        │
│  ├─ checkpoints / checkpoint writes                      │
│  └─ long-term store                                      │
└───────────────┬───────────────────┬──────────────────────┘
                │                   │
                │ Inbox Event       │ Task Result Event
                ▼                   │
       ┌─────────────────┐          │
       │   Run Worker    │          │
       │                 │          │
       │ Inbox 租约       │          │
       │ 批量取事件       │          │
       │ 恢复 thread_id  │          │
       │ 执行/恢复 Agent │          │
       └────────┬────────┘          │
                │                   │
                ▼                   │
┌──────────────────────────────────────────────┐
│              DeepAgents Agent                │
│                                              │
│  ChatDeepSeek(model="deepseek-flash")        │
│  Checkpointer / Store / CompositeBackend     │
│  Filesystem Tools / Custom Tools / HITL      │
└───────┬───────────────────┬──────────────────┘
        │                   │
        │ start task        │ notify_user / schedule_followup
        ▼                   ▼
┌─────────────────┐   ┌─────────────────────────┐
│ background_tasks│   │ Outbox / Timer / Approval│
└────────┬────────┘   └────────────┬────────────┘
         │                         │
         ▼                         │
┌─────────────────┐                │
│   Task Worker   │                │
│                 │                │
│ 执行已注册任务   │                │
│ 保存结果与产物   │                │
│ 写入 task_result│────────────────┘
└─────────────────┘        写回 Inbox

       ┌─────────────────┐
       │    Scheduler    │
       │                 │
       │ Timer → Inbox   │
       │ 租约/失败对账    │
       └─────────────────┘

用户通过 `wakeflow notices` 或 `wakeflow chat` 读取 Outbox。
```

### 3.1 部署形态

一个 Python 代码仓库，三类常驻进程：

| 进程 | 职责 |
|---|---|
| `run-worker` | 消费 Inbox，调用和恢复 DeepAgents Agent |
| `task-worker` | 执行持久化后台任务，写回任务结果 |
| `scheduler` | 触发 Timer，并兼做第一版 Reconciler |

CLI 是按需启动的第四个入口，不需要 FastAPI 服务。

---

## 4. DeepAgents Agent 设计

### 4.1 模型

使用 LangChain 官方 DeepSeek 集成：

```python
from langchain_deepseek import ChatDeepSeek

model = ChatDeepSeek(
    model="deepseek-flash",
    max_retries=2,
)
```

API Key 通过 `DEEPSEEK_API_KEY` 注入，不写入代码、数据库、Memory 或工作区文件。

`deepseek-flash` 是当前 DeepSeek 官方 API 模型标识。实现时应锁定一组经过兼容性测试的 `deepagents`、`langchain`、`langgraph` 和 `langchain-deepseek` 版本，避免框架升级造成隐性行为变化。

### 4.2 Agent 配置

| 配置 | 选择 |
|---|---|
| Agent Factory | `create_deep_agent` |
| `model` | 上述 `ChatDeepSeek` 实例 |
| `checkpointer` | PostgreSQL 持久化 Checkpointer |
| `store` | PostgreSQL 持久化 LangGraph Store |
| `backend` | `CompositeBackend` |
| `memory` | `/memories/AGENTS.md` |
| `interrupt_on` | 只为敏感工具开启 |
| 自定义工具 | 后台任务、Timer、用户通知、任务查询 |
| Planning | 多步骤任务确有需要时启用 `TodoListMiddleware` |
| Subagent | 第一版不用于持久后台任务 |

### 4.3 Backend 布局

```text
CompositeBackend
├── default: StateBackend
│   └── 当前 thread 的草稿、临时文件、offloaded tool results
│
├── /memories/: StoreBackend
│   └── 跨 thread 的长期记忆
│
└── /workspace/: FilesystemBackend
    └── 持久化工作区、后台任务产物
```

约束：

- `FilesystemBackend` 使用绝对路径，例如 `/srv/wakeflow/workspace`。
- 必须设置 `virtual_mode=True`，将文件访问限制在指定根目录。
- 不使用 `LocalShellBackend` 执行宿主任意命令。
- Memory namespace 使用稳定的 Agent/User 标识，不能使用 `thread_id`，否则不同会话无法共享长期记忆。
- 第一版只有单个本地用户，可以使用固定 namespace，例如 `("wakeflow", "local-user")`。

### 4.4 自定义工具

第一版只提供少量语义明确的工具：

| 工具 | 行为 | 返回 |
|---|---|---|
| `start_background_task` | 校验任务类型和参数，写入 `background_tasks` | 立即返回 `task_id` |
| `get_background_task` | 查询任务状态和结果摘要 | 当前状态 |
| `schedule_followup` | 创建一次性或周期性 Timer | `timer_id` |
| `notify_user` | 写入 Outbox，不直接操作外部渠道 | `notice_id` |
| `get_recent_notices` | 查询近期已经通知用户的内容 | 通知摘要 |

后台任务只能调用应用注册表中的函数，模型不能提交任意 Python 源码供 Task Worker 执行。

### 4.5 为什么不直接使用 DeepAgents Async Subagent

DeepAgents 的 Async Subagent 支持非阻塞启动、查询、更新和取消任务，但官方文档没有给出应用所需的数据库重试、进程崩溃恢复、结果至少一次投递和副作用幂等保证；部分父 Agent 唤醒能力还依赖 Agent Server。

因此：

- 短生命周期的上下文委派可以在以后使用 Subagent。
- **必须跨进程重启恢复的后台任务，一律走应用自己的 `background_tasks + Task Worker + Inbox`。**

---

## 5. 事件模型

所有事件使用统一 Envelope，Payload 随类型变化。

### 5.1 用户消息

```json
{
  "event_type": "user_message",
  "source": "cli",
  "source_event_id": "client-generated-uuid",
  "conversation_id": "local-main",
  "payload": {
    "kind": "text",
    "text": "帮我分析这个目录，并在完成后提醒我"
  }
}
```

用户审批仍属于用户输入，不新增外部消息来源：

```json
{
  "event_type": "user_message",
  "source": "cli",
  "source_event_id": "client-generated-uuid",
  "conversation_id": "local-main",
  "payload": {
    "kind": "approval_decision",
    "approval_id": "appr_...",
    "decision": "approve"
  }
}
```

### 5.2 后台任务结果

```json
{
  "event_type": "task_result",
  "source": "task-worker",
  "source_event_id": "task_01...",
  "conversation_id": "local-main",
  "payload": {
    "task_id": "task_01...",
    "status": "succeeded",
    "summary": "分析完成，共发现 3 项需要关注的问题。",
    "result_ref": "/workspace/tasks/task_01.../result.json"
  }
}
```

失败任务使用同一事件类型，`status` 为 `failed`，Payload 包含可安全交给模型的错误摘要。

### 5.3 Timer 到期

```json
{
  "event_type": "timer_due",
  "source": "scheduler",
  "source_event_id": "timer_01...:2026-12-17T12:00:00Z",
  "conversation_id": "local-main",
  "payload": {
    "timer_id": "timer_01...",
    "scheduled_for": "2026-12-17T12:00:00Z"
  }
}
```

### 5.4 去重键

- CLI 用户消息：`source + source_event_id` 唯一。
- 后台任务终态结果：`event_type + task_id` 唯一。
- Timer 单次触发：`timer_id + scheduled_for` 唯一。

---

## 6. 数据模型

应用表与 LangGraph 自己维护的表可以共用一个 PostgreSQL 实例，但应放在不同 schema。应用代码不直接修改 LangGraph 内部表。

### 6.1 `inboxes`

第一版可以只有一行，表示本地用户的唯一 Inbox。

关键字段：

- `id`
- `conversation_id`
- `langgraph_thread_id`
- `lease_owner`
- `lease_expires_at`
- `created_at`

同一个 Inbox 同时只允许一个有效 Run Worker 租约，从而避免同一 `thread_id` 被并发调用。

### 6.2 `inbox_events`

关键字段：

- `id`
- `inbox_id`
- `event_type`
- `source`
- `source_event_id`
- `payload JSONB`
- `status`
- `available_at`
- `attempts`
- `last_error`
- `created_at`
- `processed_at`

状态：

```text
pending → processing → done
                  ├─→ retry_scheduled
                  └─→ dead_letter
```

### 6.3 `runs`

一次 Run 表示一次短暂的 DeepAgents 执行，不是永久进程。

关键字段：

- `id`
- `inbox_id`
- `langgraph_thread_id`
- `status`
- `outcome`
- `started_at`
- `finished_at`
- `error`
- `trace_id`

状态：

```text
claimed → running → completed
                 ├─→ retry_scheduled
                 └─→ failed
```

`outcome` 可以是：

- `completed`
- `no_output`
- `waiting_approval`
- `background_task_started`

等待审批时本次 Run 结束，DeepAgents 的暂停状态由 Checkpointer 保存。

### 6.4 `background_tasks`

关键字段：

- `id`
- `inbox_id`
- `langgraph_thread_id`
- `kind`
- `input JSONB`
- `status`
- `idempotency_key`
- `lease_owner`
- `lease_expires_at`
- `available_at`
- `attempts`
- `max_attempts`
- `result_summary`
- `result_ref`
- `last_error`
- `created_at`
- `finished_at`

状态：

```text
pending → running → succeeded
                ├─→ retry_scheduled
                ├─→ failed
                └─→ cancelled
```

### 6.5 `timers`

关键字段：

- `id`
- `inbox_id`
- `langgraph_thread_id`
- `timer_type`: `followup` 或 `schedule`
- `scheduled_for`
- `recurrence`
- `payload JSONB`
- `status`

所有数据库时间使用 `timestamptz`，应用内部统一使用 UTC。

### 6.6 `approvals`

关键字段：

- `id`
- `run_id`
- `langgraph_thread_id`
- `action_requests JSONB`
- `review_configs JSONB`
- `status`
- `decision`
- `expires_at`
- `decided_at`

必须保存 DeepAgents interrupt 中的原始 `action_requests` 和 `review_configs`，恢复时按原顺序提供 decisions。

### 6.7 `outbox_messages`

关键字段：

- `id`
- `inbox_id`
- `run_id`
- `kind`
- `content`
- `dedupe_key`
- `status`
- `created_at`
- `read_at`

第一版没有外部 Dispatcher。CLI 读取后将通知标记为已读。

### 6.8 `audit_log`

记录：

- Event 接收与状态变化；
- Run 启动与结束；
- 工具审批与执行；
- 后台任务启动与终态；
- Timer 触发；
- Outbox 创建与读取；
- 崩溃恢复与人工操作。

Audit Log 只追加，不作为可随意修改的业务状态表。

---

## 7. 核心工作流程

### 7.1 用户消息 Run

```text
wakeflow say "..."
        │
        ▼
CLI 生成 client_request_id
        │
        ▼
事务写入 inbox_events，并立即返回 event_id
        │
        ▼
Run Worker 获取 Inbox 租约
        │
        ▼
按顺序拉取一批 pending 事件
        │
        ▼
读取 inbox 对应的 langgraph_thread_id
        │
        ▼
使用该 thread_id 调用 DeepAgents Agent
        │
        ├─ 普通回复 → notify_user → Outbox
        ├─ 启动后台任务 → background_tasks → Run 结束
        ├─ 创建跟进 → timers → Run 结束
        └─ 敏感工具 → interrupt → approvals → Run 结束
        │
        ▼
更新 Run 和 Event 状态，释放租约
```

Run 结束后，DeepAgents 会话通过 Checkpointer 保留，Python Worker 不必保持模型调用或内存状态。

### 7.2 后台任务全双工流程

```text
Agent 调用 start_background_task
        │
        ▼
数据库写入 background_tasks
        │
        ▼
工具立即返回 task_id，Agent 本次 Run 可以结束
        │
        ▼
Task Worker 获取任务租约并执行
        │
        ├─ 成功：保存结果摘要和 result_ref
        └─ 失败：按策略重试或进入 failed
        │
        ▼
同一事务中：
  1. 更新任务终态
  2. 向 Inbox 写入 task_result
        │
        ▼
Run Worker 消费结果，恢复原 langgraph_thread_id
        │
        ▼
Agent 根据结果继续工作，必要时 notify_user
```

后台任务运行期间，Run Worker 可以接受新的用户消息，因此用户不必等待任务完成。

### 7.3 查询进行中的任务

当用户询问“任务怎么样了”时，不必等待终态事件。Agent 通过 `get_background_task` 读取结构化任务表，而不是依赖模型记忆猜测状态。

`background_tasks` 是任务状态事实源；Memory 只保存无法从该表重新获得的长期上下文。

### 7.4 Timer 流程

```text
Scheduler 查询 scheduled_for <= now() 的 Timer
        │
        ▼
同一事务中：
  1. 标记一次性 Timer 已触发，或推进周期 Timer 的下一次时间
  2. 写入 timer_due Inbox Event
        │
        ▼
Run Worker 恢复原 thread_id 并执行
```

Scheduler 可以有多副本，但数据库唯一约束必须保证同一 Timer 同一次到期只生成一个事件。

### 7.5 Human-in-the-loop

敏感工具通过 DeepAgents `interrupt_on` 暂停。

```text
Agent 返回 __interrupt__
        │
        ▼
Run Worker 保存 action_requests / review_configs
创建 approvals 和 Outbox 审批请求
        │
        ▼
本次 Run 结束，系统重启也不会丢失暂停现场
        │
        ▼
用户执行 wakeflow approve <approval_id>
        │
        ▼
CLI 写入 approval_decision 用户事件
        │
        ▼
Run Worker 使用同一个 thread_id
通过 Command(resume={"decisions": ...}) 恢复
```

支持的决定：

- `approve`：按原参数执行。
- `edit`：修改参数后执行。
- `reject`：不执行，并向 Agent 返回明确拒绝原因。
- `respond`：由用户直接提供工具结果，只适用于 `ask_user` 一类工具。

审批必须绑定具体工具调用和参数，不能变成对整个 Session 的永久授权。

### 7.6 用户通知

第一版不做实时推送：

- `wakeflow chat`：写入用户消息后等待并轮询新 Outbox。
- `wakeflow notices`：主动查看未读通知。
- `wakeflow notices --follow`：持续轮询本地 Outbox。

CLI 退出不会影响 Agent、后台任务或 Timer。

---

## 8. 并发、崩溃恢复与幂等

### 8.1 并发边界

- 同一 Inbox：同时最多一个 Agent Run。
- 同一 LangGraph `thread_id`：不并发调用。
- 不同后台任务：可以由多个 Task Worker 并行执行。
- 用户消息和后台任务结果：在 Run 期间继续进入 Inbox，下一次批量处理。
- 取消和高优先级用户消息：后续可增加优先级，但不能破坏同一 Thread 的事件顺序。

### 8.2 租约恢复

Run Worker 和 Task Worker 都使用带过期时间的数据库租约：

- 执行期间定期续租。
- 进程崩溃后租约自然过期。
- 其他 Worker 接管前，先读取数据库和 Checkpointer 进行对账。
- 不能仅因原进程消失就从头盲目重放所有副作用。

### 8.3 不承诺全局 Exactly Once

PostgreSQL、DeepSeek API、DeepAgents 工具和本地文件系统之间没有统一事务。

系统目标是：

> **至少一次处理 + 唯一约束 + 幂等工具 + 崩溃后对账。**

Checkpointer 可以恢复图状态，但不能自动保证外部副作用只发生一次。

### 8.4 后台任务幂等

每个后台任务必须满足以下至少一项：

1. 天然只读，可安全重试。
2. 使用 `idempotency_key` 检测已经完成的工作。
3. 结果写入采用确定性路径，重复执行覆盖同一逻辑产物。
4. 执行前后查询任务与产物状态，避免重复副作用。

对于“已执行完成但尚未提交数据库状态”的崩溃窗口，恢复逻辑必须先检查产物，再决定是否重跑。

### 8.5 大结果处理

- Inbox 和 Task 表只保存摘要及引用。
- 大结果写入 `/workspace/tasks/<task_id>/`。
- `result_ref` 指向持久化文件。
- 对模型可见的错误和结果摘要设置长度上限，避免一次结果注入耗尽上下文。

---

## 9. Memory 与上下文设计

### 9.1 建议目录

```text
/memories/
├── AGENTS.md
├── index.md
├── notes/
│   └── <topic>.md
└── progress/
    └── <topic>.md

/workspace/
└── tasks/
    └── <task_id>/
        └── result.json
```

### 9.2 信息放置原则

| 信息 | 事实源 |
|---|---|
| 当前会话的完整对话与工具过程 | LangGraph Checkpointer |
| 用户原始消息和系统事件 | `inbox_events` |
| 后台任务状态、重试次数和结果位置 | `background_tasks` |
| 已发送和未读用户通知 | `outbox_messages` |
| 用户长期指示、偏好、纠正 | `/memories/` |
| 大体积任务结果 | `/workspace/tasks/` |

不把所有信息都复制到 Memory：

- 任务状态可从 `background_tasks` 查询，不重复维护一份完整副本。
- 已通知内容可从 Outbox 查询，只在 Memory 中保存必要的长期摘要。
- 可从文件或外部系统重新获取的信息，保存引用即可。
- Memory 中不保存 API Key、Token 或其他凭据。

### 9.3 记忆写入安全

- 默认只有当前本地用户的独立 namespace。
- 处理不可信文本时，不允许其直接覆盖长期指示。
- 重要长期规则的修改可以要求审批。
- 同一 Memory 文件的并发写入可能出现 last-write-wins，因此第一版通过单 Inbox Run 串行化 Agent 写入。
- 后台 Task Worker 不直接修改 Memory，只写任务结果，由后续 Agent Run 决定是否提炼长期信息。

---

## 10. 安全边界

第一版虽然是本地单用户系统，仍保留以下边界：

1. DeepSeek API Key 只通过环境变量或本地 Secret Manager 注入 Run Worker。
2. Task Worker 默认不需要模型 API Key。
3. 不开放任意 Shell 和任意 Python 执行。
4. 后台任务采用**任务类型注册表 + Pydantic 参数校验**。
5. 工作区使用绝对根目录和 `virtual_mode=True`。
6. 删除、覆盖重要文件、启动具有副作用的任务时使用 `interrupt_on`。
7. 只读任务可以自动执行；高风险任务必须审批。
8. 所有工具输入、审批决定和执行结果写入 Audit Log。
9. 模型不可信输入与系统控制指令在事件结构中明确区分。
10. 不将数据库中的内部错误、堆栈和 Secret 原样注入模型上下文。

---

## 11. 推荐代码结构

```text
Wakeflow/
├── src/wakeflow/
│   ├── agent/
│   │   ├── factory.py          # create_deep_agent
│   │   ├── model.py            # ChatDeepSeek 配置
│   │   ├── backends.py         # CompositeBackend 与 Memory 规范
│   │   └── tools.py            # notify_user
│   ├── application/
│   │   └── run_coordinator.py  # Agent Run 与通知回退
│   ├── domain/
│   │   ├── events.py
│   │   └── runs.py
│   ├── infrastructure/
│   │   ├── db/
│   │   │   ├── models.py
│   │   │   ├── inboxes.py      # Event 去重、Inbox 租约与恢复
│   │   │   ├── runs.py
│   │   │   └── notices.py
│   │   ├── langgraph/
│   │   │   └── resources.py    # Checkpointer、Store、Memory 初始化
│   │   └── observability.py
│   ├── workers/
│   │   └── run_worker.py
│   └── cli.py                  # Typer CLI
├── migrations/
├── tests/
│   ├── unit/
│   └── integration/
├── data/workspace/             # 本地持久工作区
├── pyproject.toml
├── uv.lock
├── alembic.ini
└── compose.yaml
```

---

## 12. 技术依赖

| 类别 | 依赖 |
|---|---|
| Agent | `deepagents` |
| 模型集成 | `langchain-deepseek` |
| 图执行与恢复 | `langgraph` |
| PostgreSQL Checkpointer | LangGraph PostgreSQL Checkpointer 实现 |
| PostgreSQL Store | LangGraph PostgreSQL Store 实现 |
| CLI | Typer |
| 数据校验 | Pydantic |
| ORM | SQLAlchemy 2 |
| PostgreSQL Driver | `asyncpg` |
| 数据库迁移 | Alembic |
| 测试 | pytest、pytest-asyncio、testcontainers |
| 本地部署 | Docker Compose |
| 日志 | Python structured logging；OpenTelemetry 可后续增加 |

第一版不使用 LangSmith Managed Agents，也不要求 Agent Server。

---

## 13. CLI 草案

```bash
# 发送消息，立即返回 event_id
wakeflow say "帮我分析当前项目，完成后提醒我"

# 发送消息后等待通知；Ctrl-C 不影响后台运行
wakeflow chat

# 查看未读通知
wakeflow notices

# 持续查看通知
wakeflow notices --follow

# 查看后台任务
wakeflow tasks
wakeflow task show <task_id>

# 审批
wakeflow approve <approval_id>
wakeflow reject <approval_id> --reason "不要执行该操作"

# 查看运行状态
wakeflow runs
wakeflow run show <run_id>

# 启动各进程
wakeflow run-worker
wakeflow task-worker
wakeflow scheduler
```

CLI 只负责写输入和读取状态，不在 CLI 进程内直接执行 Agent Loop。

---

## 14. 分阶段实施

### M1：用户消息与持久会话闭环

实现：

- PostgreSQL 与 Alembic。
- Inbox、Run、Outbox。
- Typer `say/chat/notices`。
- Run Worker 和单 Inbox 租约。
- DeepAgents + `deepseek-flash`。
- PostgreSQL Checkpointer。
- CompositeBackend、Memory 与 Workspace。
- `notify_user` 工具。

验收：

- CLI 写入消息后，Run Worker 能处理并生成通知。
- 关闭并重启所有 Python 进程后，仍能恢复原会话。
- 重复提交同一个 `client_request_id` 不会重复执行。

### M2：后台任务与 Timer

实现：

- `background_tasks` 和 Task Worker。
- 任务类型注册表。
- `start_background_task/get_background_task`。
- 任务结果写回 Inbox。
- `timers`、Scheduler 和 `schedule_followup`。
- 任务与 Timer 的租约、重试和去重。

验收：

- 后台任务启动后，用户可立即继续发送其他消息。
- 任务完成后，结果能唤醒原来的 LangGraph Thread。
- Task Worker 崩溃后，任务能够接管恢复。
- 同一任务终态结果不会重复唤醒 Agent。
- Scheduler 重启不会丢失或重复触发 Timer。

### M3：审批、恢复与质量保障

实现：

- `interrupt_on` 和 Approval。
- `approve/reject/edit/respond`。
- Reconciler。
- Audit Log 与结构化日志。
- 崩溃恢复测试集。
- 通知频率与任务完成质量 Evals。

验收：

- 审批等待期间重启系统，仍能正确恢复。
- 拒绝的工具调用不会执行。
- 工具已经产生结果但本地未提交时，不会对同一副作用盲目重放。
- 大结果不会直接挤爆模型上下文。

### M4：确有需求后再扩展

- 多 Conversation 与独立 Inbox。
- 简单本地 Web UI 或 FastAPI。
- 更多后台任务类型。
- DeepAgents Async Subagent 用于非关键任务委派。
- 独立 Tool Gateway 和沙箱。
- 外部渠道适配器。

---

## 15. 必做测试

### 15.1 事件与 Run

1. 同一用户消息提交三次，只生成一个有效 Event。
2. 同一 Inbox 的多个 Run Worker 不会并发调用同一 `thread_id`。
3. Run 中途到达的新消息不会丢失，并在后续 Run 中处理。
4. Run Worker 崩溃后，租约到期可被接管。
5. DeepSeek API 超时与限流会进入有上限的重试，而不是形成死循环。

### 15.2 后台任务

1. `start_background_task` 立即返回，不阻塞下一次用户消息。
2. Task Worker 重启后任务可恢复。
3. 任务完成与 `task_result` 写入在同一数据库事务中提交。
4. 同一任务成功结果只生成一个终态事件。
5. 结果写回原来的 `langgraph_thread_id`。
6. 大结果只把摘要和引用交给模型。
7. 任务重试不会产生重复外部副作用。

### 15.3 Timer 与审批

1. 多 Scheduler 副本不会重复触发同一 Timer。
2. 周期 Timer 能正确推进下一次执行时间。
3. 审批暂停后重启系统，仍能恢复。
4. 多个 `action_requests` 按原顺序提供 decisions。
5. 被拒绝或已过期的审批不能执行工具。

### 15.4 Memory 与工作区

1. 新 Thread 能读取同一用户 namespace 下的长期记忆。
2. 不同 Thread 的 Checkpointer 会话状态保持隔离。
3. 工作区路径不能逃逸指定根目录。
4. Task Worker 不能直接修改长期 Memory。
5. Secret 不出现在事件、Memory、通知和工作区产物中。

---

## 16. 可观测性指标

所有日志尽量携带：

```text
event_id / run_id / langgraph_thread_id / task_id / approval_id / notice_id
```

第一版至少统计：

- Inbox 待处理事件数和最老事件等待时间。
- Run 成功率、耗时、重试和失败原因。
- 后台任务队列深度、执行耗时和恢复次数。
- Timer 触发延迟。
- 审批等待时间。
- Outbox 未读通知数。
- DeepSeek 调用错误、重试和 token 使用量。
- 工具调用次数、审批率和失败率。

---

## 17. 方案结论

这条技术路线可行，而且比使用完整托管平台更容易看清系统内部状态：

- **DeepAgents** 提供 Agent Harness、工具、文件系统、Checkpointer 集成和 HITL。
- **DeepSeek Flash** 通过 `ChatDeepSeek` 接入，模型 ID 为 `deepseek-flash`。
- **PostgreSQL** 同时承载应用控制面、LangGraph Checkpointer 和长期 Store。
- **用户消息与后台任务结果**足以验证 Always-on Agent 最关键的两条路径：按需唤醒和任务完成后主动唤醒。
- **Typer CLI + Run Worker + Task Worker + Scheduler** 就足以形成第一版完整系统。

实现时最重要的不是 Agent Prompt，而是：

> **单 Thread 串行、后台任务幂等、事件去重、租约恢复、审批现场保存，以及任务完成结果可靠写回 Inbox。**

---

## 18. 参考资料

- [DeepAgents Overview](https://docs.langchain.com/oss/python/deepagents/overview)
- [DeepAgents Customization](https://docs.langchain.com/oss/python/deepagents/customization)
- [DeepAgents Backends](https://docs.langchain.com/oss/python/deepagents/backends)
- [DeepAgents Long-term Memory](https://docs.langchain.com/oss/python/deepagents/long-term-memory)
- [DeepAgents Human-in-the-loop](https://docs.langchain.com/oss/python/deepagents/human-in-the-loop)
- [DeepAgents Subagents](https://docs.langchain.com/oss/python/deepagents/subagents)
- [DeepAgents Async Subagents](https://docs.langchain.com/oss/python/deepagents/async-subagents)
- [LangGraph Durable Execution](https://docs.langchain.com/oss/python/langgraph/durable-execution)
- [LangGraph Persistence](https://docs.langchain.com/oss/python/langgraph/persistence)
- [LangChain DeepSeek Integration](https://docs.langchain.com/oss/python/integrations/chat/deepseek)
- [DeepSeek V4.1 Flash 官方公告](https://api-docs.deepseek.com/zh-cn/news/news260910/)
- [DeepSeek API 更新日志](https://api-docs.deepseek.com/zh-cn/updates/)
- [Claude: Building always-on agents](https://claude.com/resources/articles/building-always-on-agents)
