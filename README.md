# aicoder

一个"AI Coder Agent"的骨架项目。

## 30 秒试用（无认证、无外部依赖）

```bash
go run ./cmd/server
# 打开 http://localhost:8080
```

浏览器里会看到一个单页 Review UI：

- 左栏：提交任务表单（Repo / 任务类型 / 标题 / Prompt / 提交人）
- 中栏：任务列表，可按状态过滤
- 右栏：选中任务的 Plan、事件流（SSE 实时推送）、审批操作按钮

默认 `-store=mem`，Plan/Apply 由 `internal/demoexec` 模拟，Pipeline 由
`internal/pipeline.DemoPipeline` 驱动——**不需要 Claude Code、git、glab**。
任务会自动跑通 `queued → planning → plan_ready`，点 Approve 后会继续走
`applying → self_testing → mr_creating → done`，便于整个团队先感受流程。

从"试用二进制"升级到"真运行时"只需要两个 flag：

```bash
# 真 AI CLI（需本机有 claude / cursor-agent）
go run ./cmd/server \
  -executor=cli \
  -cli-bin=/usr/local/bin/claude \
  -cli-plan-args="--print,--output-format=stream-json" \
  -cli-apply-args="--print,--output-format=stream-json"

# 真 Git Pipeline（需 git + glab 在 PATH）
go run ./cmd/server \
  -pipeline=git \
  -repo-dir=/path/to/your/repo \
  -worktree-root=/tmp/aicoder-worktrees \
  -test-cmd="go test ./..." \
  -mr-remote=origin
```

两个开关正交：可以只上真 CLI 不开 MR、或者反过来；内部通过
`internal/worktree.Manager` 把 Executor 的改动和 Pipeline 的 `go test + glab mr
create` 共享同一棵 per-task 的 git worktree。生产部署必须在前面加鉴权；
`cmd/server` 本身刻意**无认证**只为"拉人试用"。

其他常用 flag：

```
-addr               HTTP 监听地址 (默认 :8080)
-store              mem | sqlite (默认 mem)
-dsn                SQLite DSN (当 -store=sqlite)
-no-ui              不挂载内嵌 UI，API-only
-no-worker          只跑 API + Janitor，不拉任务

-executor           demo | cli (默认 demo)
-cli-bin            claude/cursor-agent 可执行路径 (-executor=cli 时必填)
-cli-plan-args      计划阶段 CLI 参数，逗号分隔
-cli-apply-args     应用阶段 CLI 参数，逗号分隔
-plan-deadline      计划阶段超时 (默认 5m)
-apply-deadline     应用阶段超时 (默认 10m)
-demo-fail-every N  demoexec 每 N 个 plan 注入一次失败

-pipeline           demo | git (默认 demo)
-repo-dir           源仓库根目录 (-pipeline=git 时必填)
-worktree-root      per-task worktree 的父目录 (默认 $TMPDIR)
-test-cmd           self test 命令 (默认 "go test ./...")
-mr-target          MR 目标分支 (默认等于 task.BaseRef)
-mr-remote          push 的 remote 名 (默认 origin)
-mr-author/-mr-email commit 作者身份

-log-level          debug | info | warn | error
```

## 仓库结构

本仓库目前包含十一个核心组件：

1. **`internal/plan`** — Plan / ApplyResult 的 Go struct + JSON Schema + 解析器 +
   语义校验器。这是 Plan/Apply 两阶段之间的结构化契约。
2. **`internal/runner`** — 最小可跑的 `CLIRunner`。负责以子进程方式执行
   Claude Code / cursor-agent 等 AI CLI，解析 stream-json 输出，实施超时、
   进程组清理、预算护栏。
3. **`internal/guard`** — 契约守卫链：把"AI 不能 DROP 表"、"AI 不能改接口名"、
   "apply 不能超出 plan 范围"这些硬规则编码成 Guard 组合。
4. **`internal/task`** — 编排层：状态机 + Store + Service + Worker。把 Runner
   组织成一个事件驱动的服务，带事件日志、乐观锁、心跳、审批流。内置两种
   Store：`MemStore`（单机 / 测试）和 `SQLStore`（MySQL 生产 / SQLite 测试）。
5. **`internal/executor`** — 把以上四块缝起来的胶水：真实的 `CLIPlanExecutor` /
   `CLIApplyExecutor` 实现，用 runner 跑 CLI、用 plan 解析、用 guard 守住。
6. **`internal/janitor`** — 心跳守护：周期扫描 `planning / applying` 状态下
   心跳超时的任务，通过 `Service.PlanErr / ApplyErr` 把它们落到 `failed`，
   避免 Worker 崩溃后任务卡死。
7. **`internal/eventbus`** — 进程内 pub/sub：Service 每成功一次 CAS 转换就
   fan-out 一个 `TaskEvent`，HTTP SSE 和未来的异步消费者订阅观察。非阻塞，
   慢订阅者自己丢消息不拖垮主路径。
8. **`internal/httpapi`** — 薄 REST + SSE 门面：标准库 `http.ServeMux` 路由，
   把 Service 方法包成 `/api/tasks/*`；`GET /api/events/stream` 和
   `GET /api/tasks/{id}/stream` 暴露实时事件流，带 15s 心跳保活和 `?replay=1`
   断连重放。也可通过 `WithUI(fs.FS)` 直接挂一个单页 UI。
9. **`internal/demoexec`** — 假 Plan/Apply Executor，产出的 JSON 走真实的
   `plan.SchemaCompiler` + `guard` 链做自检，**零外部依赖**，专门支持"拉人
   试用"场景。生产环境不要启用。
10. **`internal/worktree`** — per-task worktree 生命周期管理：`FakeManager`
    在普通目录里模拟（给 demo / 测试用），`GitManager` 用 `git worktree add`
    真正创建隔离的工作区。Executor 和 Pipeline 共享同一个 Manager，从而
    Apply 阶段的文件改动能留给后续 `self_testing / mr_creating` 使用。
11. **`internal/pipeline`** — 后置流水线：接 `apply_ok → self_testing →
    mr_creating → done`。`DemoPipeline` 零依赖，`GitPipeline` 真正跑
    `go test ./...` + `git commit/push` + `glab mr create`，全部通过可注入的
    shell runner，便于单元测试。`Runner` 在 `New()` 中同步订阅 bus，避免
    与 Service 的 publish 发生竞态。

外加：

- **`cmd/runner-demo`** — 单任务、无队列、无 DB 的命令行 demo（驱动 runner + plan）。
- **`cmd/server`** — 单二进制可启动 demo：HTTP + SSE + Worker + Janitor + 内嵌
  Review UI，signal-driven graceful shutdown。默认无认证、用 demoexec，面向试用。
- **`web/ui`** — 单页 Review UI（vanilla JS，无外部 CDN），通过 `go:embed` 打进二进制。

## 为什么先只做这两块

上层（状态机、DB、队列、MR 集成、Web Review）可以换技术栈、换架构，但下面这两个
组件的契约和实现直接决定了产品的质量下限：

- 如果 Plan JSON 无法稳定解析和校验，两阶段审批等于形同虚设；
- 如果 Runner 对超时/取消/进程组处理不到位，生产环境会漏僵尸进程和泄漏磁盘。

所以先把这两块打扎实、有测试覆盖，再往上搭状态机和编排服务。

## 目录

```
.
├── cmd/runner-demo/          # 单任务命令行 demo
├── internal/plan/            # Plan / ApplyResult 契约
│   ├── types.go              # Go 结构体
│   ├── schema.go             # 嵌入的 JSON Schema
│   ├── parser.go             # 解析 + schema 校验
│   ├── validator.go          # 业务语义校验（路径安全、BREAKING 守卫等）
│   ├── parser_test.go
│   └── testdata/             # 正反例样本
├── internal/runner/          # CLI executor
│   ├── event.go              # 事件 + Sink + MemorySink
│   ├── budget.go             # 预算护栏
│   ├── stream.go             # stream-json 解析
│   ├── runner.go             # CLIRunner（exec.CommandContext + pgid + WaitDelay）
│   ├── *_test.go
│   └── testdata/fake_cli.sh  # 不依赖外部 CLI 的假 Claude Code
├── internal/guard/           # 契约守卫链
│   ├── types.go              # Severity / Violation / Report / Guard 接口
│   ├── chain.go              # Chain：按顺序跑全套 guard 并聚合 Report
│   ├── naming.go             # Plan-phase：文件名 snake_case 规则
│   ├── ddl.go                # Plan-phase：DROP/RENAME/NOT NULL+NO DEFAULT 黑名单
│   ├── changed_files.go      # Apply-phase：actual diff ⊆ planned files
│   └── guard_test.go
├── internal/task/            # 编排层
│   ├── types.go              # Task / TaskEvent / TaskState / Event 类型
│   ├── statemachine.go       # 纯函数状态机（Next / CanTransition）
│   ├── store.go              # Store 接口
│   ├── store_mem.go          # 内存实现（乐观锁 + 事件日志）
│   ├── store_sql.go          # database/sql 实现：CAS UPDATE、事务、time 适配
│   ├── schema.go             # MySQL / SQLite DDL 常量 + EnsureSchema
│   ├── service.go            # 对外 API（Submit/Approve/Reject/Revise/Cancel/...）
│   ├── executor.go           # PlanExecutor / ApplyExecutor 抽象
│   ├── worker.go             # 拉取 + 心跳 + panic 恢复
│   └── *_test.go             # MemStore + SQLStore 两套契约测试（含 CAS 竞争 / 跨实例持久化）
├── internal/executor/        # Runner + Plan + Guard 的聚合层
│   ├── types.go              # Config / PromptBuilder / ChangedFilesProvider / RunFunc hook
│   ├── prompts.go            # DefaultPrompts（plan + apply）
│   ├── plan_executor.go      # CLIPlanExecutor：shell → parse → plan guard
│   ├── apply_executor.go     # CLIApplyExecutor：shell → parse → apply guard，OOS 分类
│   └── executor_test.go      # fakeRun + Service/Worker 端到端打通
├── internal/janitor/         # 心跳守护
│   ├── janitor.go            # Sweeper：Sweep(one round) / Run(ticker loop)
│   └── janitor_test.go       # 过期/未过期、grace period、与 Worker 并发竞速
├── internal/eventbus/        # 进程内 pub/sub
│   ├── bus.go                # Bus + Subscription + 非阻塞 fan-out + Filter
│   └── bus_test.go           # fanout / filter / overflow drop / 并发竞态
├── internal/httpapi/         # REST + SSE 门面
│   ├── server.go             # Server + 路由 + 错误码映射 + WithUI 挂载 SPA
│   ├── dto.go                # taskDTO / eventDTO（API 与 domain 解耦）
│   ├── sse.go                # SSE handler（心跳 / replay / 断连清理）
│   └── server_test.go        # httptest 端到端：REST happy/error path + SSE 实时流
├── internal/demoexec/        # 假 Executor：产出合 schema + guard 的 Plan / Apply
│   ├── demoexec.go           # PlanExecutor / ApplyExecutor，支持 FailEveryN
│   └── demoexec_test.go      # 输出过真实 ParsePlan + Chain；测 FailEveryN / ctx 取消
├── cmd/server/               # 单二进制 demo server
│   ├── main.go               # flags + wiring + graceful shutdown + demoFinalizer
│   └── smoke_test.go         # 真实监听 + /healthz + / + 全流程 HTTP 烟雾测试
└── web/ui/                   # 内嵌 Review UI
    ├── embed.go              # //go:embed 暴露为 fs.FS
    ├── index.html            # 三栏布局：提单 / 列表 / 详情
    ├── style.css
    └── app.js                # fetch + EventSource 单页应用，无外部 CDN
```

## 开发

```bash
go test ./...
```

所有测试均不依赖外部 CLI（通过 bundle 的 `fake_cli.sh` 验证端到端行为）。

## 使用 demo

Demo 有两种模式：

### 1. 对接真正的 Claude Code（需要本机安装 `claude`）

```bash
go run ./cmd/runner-demo \
  -bin claude \
  -args "-p,-,--output-format,stream-json,--permission-mode,plan" \
  -prompt-file ./my-prompt.md \
  -cwd ./worktree \
  -deadline 10m \
  -max-input-tokens 200000 \
  -parse-plan
```

`-parse-plan` 会用 `internal/plan` 解析最终 assistant 消息里的 JSON，并按
schema + 业务规则校验——如果不合规会直接拒掉，而不是假装成功。

### 2. 无外部依赖的假 CLI（冒烟用）

```bash
go run ./cmd/runner-demo -demo ok
go run ./cmd/runner-demo -demo "slow 0.2" -deadline 1s    # 验证优雅退出
go run ./cmd/runner-demo -demo child -deadline 1s         # 验证进程组清理
```

## 关键设计要点

### Plan 作为契约，不是"意图"

`internal/plan.PlanJSONSchema` 是硬契约：Plan 输出必须是结构化 JSON，包含明确的
`files_to_change`、`proto_changes.compat`、`estimated_tokens` 等字段。语义层
进一步拒绝：

- 绝对路径 / `../` 路径
- `BREAKING` 但没有 `detail`
- `base_crud` 却没有 `files_to_change`
- Plan 与 Apply token 估算明显失真

这样 Apply 阶段就可以放心把 Plan 当合同办事。

### Runner 的进程生命周期

- `Setpgid=true` + `Cancel: kill(-pid, SIGTERM)` + `WaitDelay`：
  SIGTERM 先给整个进程组，5s 内不退再 SIGKILL。不留僵尸。
- stdout 用 `bufio.Scanner`，buffer 放大到 16 MiB 以容纳 tool_result 大块输出。
- stderr 独立 goroutine 抽到 ring-tail buffer，不阻塞 stdout 也不爆内存。
- **parseStream 不主动响应 ctx.Done()**：进程死了 stdout 自然 EOF，
  这样 CLI 在被 SIGTERM 之后打印的最后一条事件（如 SIGTERM ACK、final usage）
  也能被采集到，便于审计。
- Budget 超限直接 `cancelCause(ErrBudgetExceeded)`，错误原因被 `context.Cause`
  携带，`Run` 的返回值能精准告诉调用方是谁杀了谁。

### 非流式的事情也不要放在 Runner 里

Runner 有意不管：状态机、DB、重试、resume、KB 注入。这些都在上层。上层往 Runner
喂的只有"这次要怎么跑"，拿到的只有"这次跑出来的事件流和最终用量"——非常好替换、
好测试。

## 编排层 (`internal/task`)

### 状态机

```
created ─enqueue─► queued ─worker_pick─► planning ─┬─plan_ok─► plan_ready ─┬─approve─► approved ─worker_pick─► applying
                                                    │                        ├─reject──► rejected (terminal)
                                                    │                        └─revise──► revising ─plan_ok─► plan_ready
                                                    └─plan_err──► failed (terminal)
applying ─┬─apply_ok───────────► self_testing ─┬─test_pass─► mr_creating ─mr_ok─► done (terminal)
           │                                    └─test_fail─► applying (self-heal)
           ├─apply_out_of_scope─► plan_ready    # 核心保险丝：超出 Plan 范围回退
           └─apply_err──────────► failed
任意非终态 ─cancel─► cancelled (terminal)
```

- `Next(state, event)` 是纯函数，无副作用，易于独立测试。
- Revise 有硬上限（`MaxRevisions = 5`），防 reviewer ↔ agent 死循环烧钱。
- 终态一经进入不可退出。

### 乐观锁 + 事件日志

`Store.Transition` 是唯一的写入原语：

- 每次状态变更都 CAS 检查 `StateVersion`；失败返回 `ErrStateVersionMismatch`。
- Service 层自动重试 3 次，解决正常并发竞争；仍失败向上抛。
- 每次变更 append 一条 `TaskEvent`（from/to/event/actor/payload/at），形成完整审计链。

`MemStore` 适合单进程 / 测试；生产部署用 `SQLStore` 即可：

```go
db, _ := sql.Open("mysql", dsn)               // go-sql-driver/mysql，DSN 需要 parseTime=true
_ = task.EnsureSchema(ctx, db, task.SchemaMySQL) // 或用自己的迁移工具
store := task.NewSQLStore(db)
svc := task.NewService(store)
```

`SQLStore` 的核心是把 CAS 落进一条 `UPDATE ... WHERE id=? AND state_version=?`，
事务里 SELECT → UPDATE → INSERT task_events → COMMIT；`RowsAffected==0` 自动转
`ErrStateVersionMismatch`。测试用 `modernc.org/sqlite` 跑同一套契约（见
`store_sql_test.go`），包含并发 CAS 竞速、跨 `*sql.DB` 实例的持久化验证。

### Service 对外 API

```go
svc := task.NewService(store)

// 用户提交需求
tk, _ := svc.Submit(ctx, task.SubmitInput{
    Repo: "devops-service", BaseRef: "master",
    Kind: "base_crud", Title: "add contract_archive",
    Prompt: "…", Actor: "user:alice",
})

// Review 动作
svc.Approve(ctx, tk.ID, "user:lead", "LGTM")
svc.Reject (ctx, tk.ID, "user:lead", "方案不合理")
svc.Revise (ctx, tk.ID, "user:lead", "把 proto 拆成两个 RPC")
svc.Cancel (ctx, tk.ID, "user:admin", "优先级变更")
```

Worker 侧回调（通常自动由 `task.Worker` 发出）：

```go
svc.PlanOK, svc.PlanErr,
svc.ApplyOK, svc.ApplyOutOfScope, svc.ApplyErr,
svc.TestPass, svc.TestFail, svc.MROK
```

### Worker

```go
plan := task.PlanExecutorFunc(func(ctx context.Context, t *task.Task) (task.PlanOutcome, error) {
    // TODO: 在这里调用 runner.Run(...) 执行 claude-code，并把最终 assistant JSON
    // 过一遍 plan.ParsePlan 校验后返回。
    return task.PlanOutcome{PlanJSON: validatedBytes, SessionID: sid}, nil
})
apply := task.ApplyExecutorFunc(func(ctx context.Context, t *task.Task) (task.ApplyOutcome, error) {
    // TODO: apply 阶段，基于 t.PlanJSON 驱动 runner；失败用 error，发现超范围用
    // ApplyOutcome{Status: task.ApplyOutOfScope, Reason: "…"}。
    return task.ApplyOutcome{Status: task.ApplyOK, ResultJSON: resultBytes}, nil
})

w := task.NewWorker("worker-01", svc, store, plan, apply,
    task.WithPollInterval(500*time.Millisecond),
    task.WithHeartbeatInterval(5*time.Second),
)
_ = w.Run(ctx) // 直到 ctx 被 cancel
```

行为要点：

- **Pick 安全**：多 Worker 竞争同一任务时，Service 的 CAS 保证只有一个赢家；
  输家直接跳过去看下一个。
- **心跳**：`HeartbeatAt` 按间隔刷新；守护进程（未在本包内）可扫无心跳任务
  并转 failed。
- **Panic 隔离**：Executor 里的 panic 被 `safeRunPlan/safeRunApply` 捕获，转为
  错误记录到事件日志，不让一个任务的 bug 把整个 Worker 拉下水。
- **Apply 有三种终局**：`ApplyOK` / `ApplyOutOfScope` / `error`。Out-of-scope
  是契约健康指标，不是失败。

## 契约守卫链 (`internal/guard`)

Guard 是一个 `(ctx, Input) → []Violation` 的小接口。`Input` 里同时携带 `Plan`、
`ApplyResult`、`ChangedFiles` 三类证据，所以一条 Chain 里可以混跑"plan 阶段守卫"
和"apply 阶段守卫"，无需两套类型。

- **严重度分级**：`SeverityError` 阻断流转，`SeverityWarn` 只进事件日志。
- **Chain 不短路**：即使某个 guard 已经报 Error，后面的 guard 仍会跑完，
  Reviewer 能一次性看到完整清单。
- **`ctx` 被取消时跳出**：避免长跑的 guard 把 worker 阻塞。

目前内置三个 guard（都是示例级，生产环境要继续扩充）：

| Guard | 阶段 | 作用 |
| --- | --- | --- |
| `NamingGuard` | plan | `.go / .proto` 文件必须 snake_case，camelCase 和 `-` 直接拒 |
| `DDLSafetyGuard` | plan | 黑名单 `DROP TABLE / DROP COLUMN / RENAME / ALTER ADD NOT NULL NO DEFAULT` |
| `ChangedFilesGuard` | apply | `git diff` 得到的实际改动必须 ⊆ `Plan.files_to_change`，超出直接判 out_of_scope |

`ChangedFilesGuard.IsOutOfScope(report)` 是 executor 用来选 `EvtApplyOutScope`
还是 `EvtApplyErr` 的依据——"超范围"在状态机里是保险丝，不是失败。

## Plan/Apply 的真实接入 (`internal/executor`)

`internal/executor` 是把 runner / plan / guard 缝起来的胶水：

```go
schemas, _ := plan.NewSchemaCompiler()
cfg := executor.Config{
    Bin:        "/usr/local/bin/claude-code",
    PlanArgs:   []string{"-p", "-", "--output-format", "stream-json", "--permission-mode", "plan"},
    ApplyArgs:  []string{"-p", "-", "--output-format", "stream-json"},
    Worktree:   "/var/task-worktrees/t-42",
    Prompts:    executor.DefaultPrompts{},
    Schemas:    schemas,
    SessionGen: func(id string) string { return uuid.NewString() },

    PlanChain:  guard.NewChain(guard.NamingGuard{}, guard.DDLSafetyGuard{}),
    ApplyChain: guard.NewChain(guard.ChangedFilesGuard{}),
    ChangedFiles: executor.ChangedFilesFunc(func(ctx context.Context, cwd string) ([]string, error) {
        // 生产实现：`git -C cwd diff --name-only <base>`
        return runGitDiff(ctx, cwd)
    }),

    PlanDeadline:  10 * time.Minute,
    ApplyDeadline: 20 * time.Minute,
    PlanBudget:    runner.BudgetLimits{MaxTotal: 200_000},
    ApplyBudget:   runner.BudgetLimits{MaxTotal: 600_000},
}

pe, _ := executor.NewCLIPlanExecutor(cfg)
ae, _ := executor.NewCLIApplyExecutor(cfg)

w := task.NewWorker("worker-01", svc, store, pe, ae,
    task.WithPollInterval(500*time.Millisecond),
    task.WithHeartbeatInterval(5*time.Second),
)
_ = w.Run(ctx)
```

关键细节：

- **PlanJSON 存原始字节**：executor 存 `ExtractLastJSONBlock` 的原始 JSON，
  而不是 `json.Marshal` 回来的序列化结果，保持下游签名/哈希稳定。
- **Run hook 可注入**：`Config.Run` 默认是 `runner.Run`，测试里直接塞 fake
  就能完全 bypass 子进程，`executor_test.go` 就这么跑端到端路径。
- **Agent 自陈 out-of-scope 信任，ok 要验**：agent 自己报 `status=out_of_scope`
  直接接受；报 `ok` 还要通过 `ApplyChain`——这是 AI 审计 AI 的最低防线。
- **guard 失败的 Report 是错误的 payload**：失败时回 `*GuardError`，
  `errors.Is(err, executor.ErrGuardBlocked)` 成立，上层能拿到结构化报告直接入库。

## 心跳守护 (`internal/janitor`)

Worker 会在 `planning / applying` 状态中按 `HeartbeatInterval` 持续刷新
`Task.HeartbeatAt`；Worker 崩了心跳就断了。Janitor 周期性扫这两个状态，
把最后一次心跳（或没心跳时的 `UpdatedAt`）超过阈值的任务走正常的
`Service.PlanErr / ApplyErr` 路径失败掉——失败进事件日志，不是偷偷改数据。

```go
sweeper := janitor.NewSweeper(svc, store,
    janitor.WithTimeout(30*time.Second),    // ≈ 3× worker heartbeat interval
    janitor.WithInterval(10*time.Second),   // 扫描频率 ≈ timeout / 3
    janitor.WithActor("system:janitor"),
)
go sweeper.Run(ctx)
```

行为要点：

- **首次心跳宽限**：刚进入 `planning` 还没来得及心跳的任务，grace period
  按 `UpdatedAt` 算，避免 CLI 启动慢被误杀。
- **与 Worker 的竞速**：Janitor 和 Worker 真撞上时靠 Service 的 CAS 裁决；
  谁赢谁的状态生效，输家收到 `ErrStateVersionMismatch` / `ErrIllegalTransition`
  直接放弃，不会出现"一任务两终态"。
- **单轮错误不炸 loop**：`Sweep` 返回 error 只记日志，下一个 tick 继续跑。

## 事件总线 + HTTP / SSE (`internal/eventbus` + `internal/httpapi`)

### 事件总线

`eventbus.Bus` 是一个进程内 pub/sub：

- `Service` 通过 `task.WithPublisher(bus.Publish)` 注入；每次 CAS 成功后都会
  把新生成的 `TaskEvent` 同步投递到 bus。
- **Publish 非阻塞**：任意订阅者 ch 写满，事件被丢弃并记 `DroppedCount`，
  一个慢 SSE 客户端不能把主业务的 transition latency 拖长。
- **并发安全靠锁序**：Publish 持 RLock 覆盖整段 send；`Subscription.Close`
  通过 remove() 取 WLock，按 Go 的 rwmutex 语义会等所有 Publish 释放 RLock，
  因此永远不会发生 "send on closed channel"。
- **不持久化**：需要重放的消费者自己调 `Service.ListEvents` 拿历史 + 再订阅。
  事件日志在 Store 里，bus 只负责 fan-out。

### REST API

标准库 `http.ServeMux` 的 1.22 方法+路径模式，错误码统一由 `writeServiceError`
映射：

| Method | Path | 说明 |
| --- | --- | --- |
| `POST` | `/api/tasks` | `Submit`，body = `{repo, base_ref, kind, title, prompt, actor, metadata}` |
| `GET`  | `/api/tasks?state=queued&state=planning` | `ListByState`，state 可多选 |
| `GET`  | `/api/tasks/{id}` | `Get` |
| `GET`  | `/api/tasks/{id}/events` | 审计事件（`ListEvents`） |
| `POST` | `/api/tasks/{id}/approve` | `{actor, comments}` |
| `POST` | `/api/tasks/{id}/reject` | `{actor, reason}` |
| `POST` | `/api/tasks/{id}/revise` | `{actor, feedback}` |
| `POST` | `/api/tasks/{id}/cancel` | `{actor, reason}` |
| `GET`  | `/api/tasks/{id}/stream` | SSE，仅此任务事件；`?replay=1` 先回放历史 |
| `GET`  | `/api/events/stream` | SSE，全局事件流 |
| `GET`  | `/healthz` | 存活探针 |

错误码约定：

- `ErrTaskNotFound` → `404 not_found`
- `ErrIllegalTransition / ErrStateVersionMismatch / ErrRevisionLimit / ErrTerminal / ErrDuplicateTask` → `409 conflict`
- 请求体 JSON 非法 / 未知字段 / 缺 `actor` → `400 bad_request`
- 其他 → `500 internal`

### SSE 要点

- `Content-Type: text/event-stream`，`X-Accel-Buffering: no` 关掉 nginx 缓冲。
- 每 15s 发一个 comment 帧 `: ping <ts>\n\n` 保活，避免被 L7 代理闲置断开。
- 订阅**先于**可选的 replay：先 `bus.Subscribe()`，再 `svc.ListEvents()`，
  这样回放期间发生的新事件不会掉。
- 客户端断开（`r.Context().Done()`）或 bus 关闭（`sub.C()` 关）时清理。
- 传给客户端的数据就是 `eventDTO` 的 JSON；格式：

    ```
    id: 42
    event: task_event
    data: {"id":42,"task_id":"t-1","from":"queued","to":"planning", ...}

    ```

### 拼一个最小服务

```go
store := task.NewMemStore()
bus := eventbus.New()
svc := task.NewService(store, task.WithPublisher(eventbus.PublisherFunc(bus)))
sweeper := janitor.NewSweeper(svc, store)
api := httpapi.New(svc, bus, httpapi.WithUI(ui.FS()))

go sweeper.Run(ctx)
_ = http.ListenAndServe(":8080", api.Handler())
```

（完整的装配、signal-driven graceful shutdown、Worker + Janitor 协同，
见 `cmd/server/main.go` ~200 行。）

HTTP 层就是几乎 transparent 的翻译层——body 解码 → `Service` 方法 → DTO 回写。
业务规则都在 `Service` 和 `guard` 里，不在这。

## 后续可补的上层

- **MR / Git 集成**：`self_testing → mr_creating → done` 目前是占位的，需要
  接入 `git worktree` 创建、`make test`、`glab mr create`。
- **MCP Server**：`kb_search`、`proto_lint`、`error_code_lookup` 作为公司级知识工具。
- **更多守卫**：`buf breaking`（proto 接口兼容性）、`go vet` / `go build`
  （apply 后自检）、`gosec`（安全扫描），都按相同 `Guard` 接口挂进 Chain 即可。
- **鉴权 / 租户**：目前 REST 全开；生产环境得加 API key / OIDC，Service 层
  按 `actor` 做 RBAC。
- **SSE Last-Event-ID**：目前不解析客户端的 `Last-Event-ID`，重连后从零开始
  订阅；当需要"断点续传"时补上按 ID 重放即可。
