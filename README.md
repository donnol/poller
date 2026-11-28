# poller

一个基于 Go 泛型实现的通用游标轮询库，通过接口解耦游标存储，支持事务原子提交与 CAS 乐观锁，适用于需要**不漏数据、允许重复但由业务保证幂等**的轮询场景。

## 特性

- **Go 泛型支持**：支持任意业务数据类型 `T` 及可比较游标类型 `C comparable`（支持单字段游标及复合结构体游标）。
- **存储解耦**：通过 `CursorStore[C]` 接口对接 MySQL、PostgreSQL、Redis、Etcd 等存储。
- **at-least-once + 游标原子提交**：通过 `TxManager` 将业务处理与游标更新绑定在同一个本地事务中；未提供事务时游标仍会单独提交，因此存在重复处理的可能。
- **多实例并发安全**：游标更新内置 CAS 乐观锁参数 `prev *C`；冲突发生在 `Process` 之后，重复处理由 `Processor.Process` 的幂等性兜底。
- **提交粒度可选**：支持 `CommitPerItem`（逐条提交）与 `CommitPerBatch`（整批提交）。
- **游标异常保护**：在执行任何业务处理前统一校验整批游标不重复（`ErrCursorNotAdvanced`），并拦截 `Fetcher` 超量返回（`ErrBatchTooLarge`）。注意：未配置 `Less` 时做批内唯一性检查（含不回到当前起始游标），能拦住重复和批内回环，但**拦不住跨元素单调回退**（如 5 → 3）；需要完整的乱序保护必须配置 `Less`。
- **严格递增校验**：配置 `Less func(a, b C) bool` 后按严格全序校验游标递增（含首次拉取），可同时拦截回退与重复；基础类型游标可用 `NewOrdered` 自动填充 `<`，结构体游标需自行提供 `Less`。
- **毒消息隔离与死信支持**：`SkipOnFailure func(ctx context.Context, rec Record[T, C], err error) bool` 可在单条记录永久失败时跳过并推进游标（默认关闭，跳过会在事务提交后以 `ErrRecordSkipped` 包装并通过 `OnError` 上报）。在 `CommitPerItem` 下会先回滚失败事务，再开启干净的新事务供回调原子写入死信表并推进游标。
- **panic 隔离**：`Processor.Process` 内的 panic 会被 recover 成 `*PanicError`（匹配 `ErrProcessorPanic` 并保留原 error 链与独立 `Stack`），走与返回 error 相同的路径，不会带崩轮询 goroutine；`OnError` / `OnConflict` / `SkipOnFailure` 回调自身的 panic 同样被隔离（`SkipOnFailure` 与 `OnConflict` 的 panic 匹配 `ErrCallbackPanic`，`SkipOnFailure` panic 视为拒绝跳过并回滚重试）。
- **单次轮询超时**：可选 `PollTimeout` 为单次 `Load + Fetch + Process + Save` 加上限（需下游实现配合响应 `ctx`），避免一次卡死的下游查询让整个轮询无声停摆；超时按普通错误退避重试，且不会被 `SkipOnFailure` 误判为毒消息。
- **指数抖动退避与可观测性**：连续 CAS 冲突与连续普通错误均按指数增长并叠加 `[d/2, d)` 随机抖动（第 n 次退避的基准为 `base * 2^(n-1)`，首次不超过 base；若本轮已有部分成功推进则重置连续计数），避免多实例同步空转或惊群；提供 `OnConflict` 回调及 `FetcherFunc`/`ProcessorFunc` 适配器。
- **满批节流**：可选 `FullBatchInterval` 在拉满 `BatchSize` 的连续轮询之间插入间隔，避免持续积压时无休眠紧循环打满存储（默认 0 为立即拉取下一批）。

## 使用约束

- `Processor.Process` **必须幂等**：CAS 冲突是在 `Process` 执行之后才被发现的，而且默认的 `TxManager` 是空实现。即使注入真实事务，HTTP/MQ/邮件等外部副作用也无法随本地事务回滚，同一条记录可能被处理多次。
- **多实例 CAS 是安全兜底而非水平扩容手段**：多个实例共享同一游标会产生重复 `Process` 与回滚开销，适合滚动发布/主备切换期间的并发保护；水平扩展请按业务分片拆分为多个独立 `Poller` 或配合租约选主。
- 若要求业务副作用与游标严格原子生效，需要提供覆盖全部副作用的 `TxManager`，且这些副作用必须支持回滚。
- `TxManager.WithinTx` 必须**原样返回或用 `%w` 包装** `fn` 的错误，且 `txCtx` 必须携带事务句柄。否则轮询器无法通过 `errors.Is` 识别 `ErrCursorConflict`，会把正常的多实例争用误判为故障并退避。
- `Fetcher.Fetch` 必须严格遵守 `limit`，返回条数超过 `BatchSize` 会直接报 `ErrBatchTooLarge`，不会静默截断；且返回的记录游标必须严格大于请求的 `cursor`（含首次拉取时的 `InitialCursor`）。
- **默认（不配置 `SkipOnFailure`）时毒消息会让整个 Poller 停摆**：单条记录永久失败会一直原地退避重试，游标永不前进，后续数据全部积压。生产环境建议配合死信表配置 `SkipOnFailure`，或显式接受「一条脏数据阻塞整个分区、等待人工介入」的语义。
- `SkipOnFailure` 返回 `true` 意味着该条数据被**永久丢弃**：
  - 在 `CommitPerItem` 下，失败的 `Process` 事务会先回滚，随后在干净的新事务中调用 `SkipOnFailure(txCtx, rec, err)` 并推进游标，可直接用 `txCtx` 原子写入死信表；
  - 在 `CommitPerBatch` 下，回调运行在整批事务内，无法自动回滚该条 `Process` 已产生的部分写入（PostgreSQL 下也需在 `Process` 内自行使用 `SAVEPOINT`），需要脏写自动回滚请使用 `CommitPerItem`；
  - 父 `ctx` 或事务 `txCtx` 已取消时不会触发 `SkipOnFailure`，防止停机取消或超时误丢数据。
- `Run` 在 `ctx` 结束时固定返回 `nil`（保留 `error` 签名以便适配 `errgroup` 等生命周期框架）；需要区分取消原因请检查 `ctx.Err()`。
- `CommitMode` 零值即 `CommitPerItem`（逐条提交）；未显式设置时默认逐条提交。
- `Poller` 实例不是并发安全的：同一实例的 `Run` 不应被多个 goroutine 并发调用；需要并发消费请分别 `New` 多个实例（配合 CAS 乐观锁兜底）或按业务分片拆分。

## 错误处理路径

| 错误类型 | Run 的行为 | 触发回调 |
| --- | --- | --- |
| `ErrCursorConflict`（多实例争用） | 指数 + 抖动微退避后重试（`ConflictBackoff`，第 n 次为 `base*2^(n-1)`，最高 64 倍；若本轮已有推进则重置计数） | `OnConflict`（不调用 `OnError`；其 panic 以 `ErrCallbackPanic` 降级上报到 `OnError`） |
| `SkipOnFailure` 判定可跳过 | `CommitPerItem` 先回滚脏写再新事务推进游标；`CommitPerBatch` 同事务推进 | 事务提交后以 `ErrRecordSkipped` 包装并调用 `OnError`（直接调 `PollOnce` 也会触发） |
| `SkipOnFailure` 自身 panic | 视为拒绝跳过：回滚并原地重试 | panic 以 `*PanicError`（匹配 `ErrCallbackPanic`）交 `OnError` |
| 单次轮询超时（`PollTimeout`） | 回滚未提交部分，按普通错误退避重试；不触发跳过 | `OnError` |
| 其他错误（含 `*PanicError`） | 指数 + 抖动退避后重试（`ErrorBackoff`，上限 `MaxErrorBackoff`；若本轮已有推进则重置计数） | `OnError` |

## 安装

```bash
go get github.com/donnol/poller@latest
```

## 快速开始

参见 poller_test.go 中的完整示例：

```bash
TestPoller_FaultRecovery_NoLossNoDuplicate：故障恢复与事务回滚
TestPoller_ConcurrentInstances_OptimisticLock：多实例并发 CAS 乐观锁
TestPoller_SolutionA_TimeDelayWindow_NoCommitGap：时间延迟窗口 + (CreatedAt, ID) 复合游标防并发事务空洞
```

## 时间延迟窗口 + 复合游标 落地 SQL 参考

在真实数据库（MySQL / PostgreSQL）中实现时，建议：

> created_at 由数据库服务端生成（如 DEFAULT CURRENT_TIMESTAMP(6)），避免多台应用服务器时钟偏移。
>
> 建立联合索引：INDEX idx_created_id (created_at, id)。
>
> 延迟窗口 safetyDelay（如 5 秒）需严格大于数据库最大事务执行耗时。超过该阈值的事务仍可能在窗口外提交并留下永久空洞；如需彻底消除，应改用 CDC/binlog 或在业务事务内落事件表。
>

Fetcher 查询 SQL 写法（使用行值比较 `(created_at, id) > (?, ?)` 以在 MySQL 8+ / PostgreSQL 中更好命中联合索引范围扫描）：

MySQL：

```sql
SELECT id, created_at, payload
FROM order_events
WHERE created_at <= NOW(6) - INTERVAL 5 SECOND
  AND (created_at, id) > (?, ?)
ORDER BY created_at ASC, id ASC
LIMIT ?;
```

PostgreSQL：

```sql
SELECT id, created_at, payload
FROM order_events
WHERE created_at <= now() - INTERVAL '5 seconds'
  AND (created_at, id) > (?, ?)
ORDER BY created_at ASC, id ASC
LIMIT ?;
```
