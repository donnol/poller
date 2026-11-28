package poller

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"runtime/debug"
	"time"
)

var (
	// ErrCursorNotFound 当存储中尚未初始化游标时返回此错误
	ErrCursorNotFound = errors.New("poller: cursor not found")
	// ErrCursorConflict 当并发更新游标发生版本/值冲突时返回此错误（乐观锁失败）
	ErrCursorConflict = errors.New("poller: cursor conflict")
	// ErrCursorNotAdvanced 当 Fetcher 返回的记录游标未严格递增（相同、回退或未大于起始游标）时返回此错误
	ErrCursorNotAdvanced = errors.New("poller: cursor did not advance")
	// ErrBatchTooLarge 当 Fetcher 返回的条数超过请求的 limit（Config.BatchSize）时返回此错误
	ErrBatchTooLarge = errors.New("poller: fetcher returned more records than batch size")
	// ErrProcessorPanic 当 Processor.Process 发生 panic 并被轮询器 recover 时，
	// 返回的 *PanicError 会匹配此哨兵错误（可通过 errors.Is 判断）
	ErrProcessorPanic = errors.New("poller: processor panic")
	// ErrCallbackPanic 当用户回调（SkipOnFailure / OnConflict）发生 panic 并被轮询器 recover 时，
	// 返回的 *PanicError 会匹配此哨兵错误（可通过 errors.Is 判断）
	ErrCallbackPanic = errors.New("poller: callback panic")
	// ErrRecordSkipped 当失败记录被 SkipOnFailure 判定跳过并成功推进游标后，
	// 上报给 OnError 的错误会包装此哨兵错误，便于区分「已跳过并推进」与「失败阻塞重试」
	ErrRecordSkipped = errors.New("poller: record skipped")
)

// PanicError 封装被 recover 的 panic 信息（Processor.Process 与 SkipOnFailure/OnConflict 回调）。
// Stack 单独保存而不拼入 Error()，避免冗长堆栈污染日志摘要或死信字段；
// 若 panic 值本身实现了 error，通过 Unwrap 保留原始错误链并同时匹配对应哨兵错误
// （ErrProcessorPanic 或 ErrCallbackPanic）。
type PanicError struct {
	Value    any
	Stack    []byte
	sentinel error
}

func (e *PanicError) sentinelErr() error {
	if e.sentinel != nil {
		return e.sentinel
	}
	return ErrProcessorPanic
}

func (e *PanicError) Error() string {
	return fmt.Sprintf("%s: %v", e.sentinelErr(), e.Value)
}

func (e *PanicError) Unwrap() []error {
	s := e.sentinelErr()
	if err, ok := e.Value.(error); ok {
		return []error{s, err}
	}
	return []error{s}
}

// CommitMode 定义游标提交与事务粒度
type CommitMode int

const (
	// CommitPerItem 逐条处理并提交游标：某条失败不会影响前面已成功的记录，重跑时从失败条开始
	CommitPerItem CommitMode = iota
	// CommitPerBatch 整批在同一个事务中处理并提交最后一条游标：吞吐量更高，任一条失败则整批回滚
	CommitPerBatch
)

// Record 包装业务数据及其对应的游标
// T: 业务数据类型, C: 可比较的游标类型（如 int64, string, 由基础类型组成的复合结构体等）
type Record[T any, C comparable] struct {
	Data   T
	Cursor C
}

// CursorStore 游标存储接口（解耦 MySQL / Redis / Etcd / 内存等存储介质）
type CursorStore[C comparable] interface {
	// Load 读取当前游标。如果是首次运行尚未保存过，必须返回 ErrCursorNotFound。
	Load(ctx context.Context) (C, error)

	// Save 持久化新游标。
	// prev 为 nil 表示首次初始化插入（类似 INSERT / SETNX）；
	// prev 非 nil 时，实现方应校验当前存储中的游标是否等于 *prev（CAS 乐观锁），
	// 若不一致则返回 ErrCursorConflict，从而避免多实例并发重复处理。
	Save(ctx context.Context, prev *C, next C) error
}

// Fetcher 数据拉取接口
type Fetcher[T any, C comparable] interface {
	// Fetch 拉取游标严格大于 cursor 的数据，并按游标严格递增排序返回。
	//
	// 契约（违反会导致静默漏数或死循环，轮询器无法代为发现）：
	//  1. 返回的记录游标必须严格递增（可配置 Config.Less 校验）；回退/重复会被 ErrCursorNotAdvanced 拦截。
	//  2. 必须保证「游标空间连续」——即不得跳过尚未提交、稍后才可见的记录。
	//     游标轮询只能感知「已经见到过的最大游标」，无法察觉中间空洞（gap）：
	//     一旦把游标推进到 5，之后才提交的 3/4 会被永久跳过，且不会被任何校验拦下。
	//     请通过延迟窗口、复合游标、CDC/binlog 或事务内落事件表等方式在 Fetcher 层保证可见性。
	//  3. 返回条数不得超过 limit（超过会报 ErrBatchTooLarge，不会静默截断）。
	Fetch(ctx context.Context, cursor C, limit int) ([]Record[T, C], error)
}

// FetcherFunc 将函数适配为 Fetcher 接口
type FetcherFunc[T any, C comparable] func(ctx context.Context, cursor C, limit int) ([]Record[T, C], error)

func (f FetcherFunc[T, C]) Fetch(ctx context.Context, cursor C, limit int) ([]Record[T, C], error) {
	return f(ctx, cursor, limit)
}

// Processor 业务处理接口
type Processor[T any] interface {
	// Process 处理单条业务数据。如果配置了 TxManager，此处的 ctx 会携带事务上下文。
	// CAS 冲突发生在 Process 之后，且默认 TxManager 不提供事务，因此实现必须幂等。
	//
	// Process 内的 panic 会被轮询器 recover 并转为 *PanicError（匹配 ErrProcessorPanic），
	// 进入与返回 error 相同的处理路径：交由 Config.SkipOnFailure 判断是否跳过，
	// 否则上报 Config.OnError 并退避重试。
	Process(ctx context.Context, item T) error
}

// ProcessorFunc 将函数适配为 Processor 接口
type ProcessorFunc[T any] func(ctx context.Context, item T) error

func (f ProcessorFunc[T]) Process(ctx context.Context, item T) error {
	return f(ctx, item)
}

// TxManager 事务管理器接口（用于实现 Process 与 CursorStore.Save 的原子性）
type TxManager interface {
	// WithinTx 在同一个事务中执行 fn 并负责提交/回滚。
	//
	// 实现必须遵守以下约束：
	//  1. fn 返回 nil 时提交；返回非 nil 错误时必须回滚。
	//  2. 必须把 fn 返回的错误原样返回，或使用 %w 包装后返回。
	//     禁止用 %v 打印、或替换成自造错误（如 ErrTxRollback），
	//     否则轮询器无法通过 errors.Is 识别 ErrCursorConflict / ErrCursorNotAdvanced，
	//     会把 CAS 冲突与游标异常误判为普通故障，从而触发退避甚至会永久停滞。
	//  3. txCtx 必须携带事务句柄（如 sql.Tx / gorm 的 *gorm.DB），
	//     不得丢弃或替换，否则 CursorStore.Save 会落到事务外执行，原子性失效。
	//  4. 若 fn 内出现非业务 panic（例如存储层 panic），必须先回滚再继续向上抛出。
	WithinTx(ctx context.Context, fn func(txCtx context.Context) error) error
}

type noopTxManager struct{}

func (noopTxManager) WithinTx(ctx context.Context, fn func(txCtx context.Context) error) error {
	return fn(ctx)
}

// Config 轮询器配置
type Config[T any, C comparable] struct {
	InitialCursor C
	BatchSize     int
	PollInterval  time.Duration

	// FullBatchInterval 可选：上一轮拉满 BatchSize 时的额外间隔，默认 0 表示立即拉取下一批。
	// 数据源持续有积压且每批都拉满时，0 会退化为无休眠的紧循环，可能持续打满存储/CPU；
	// 设为正值可在满批之间插入节流，给下游留出喘息。
	FullBatchInterval time.Duration

	// ErrorBackoff 发生普通错误后的基础退避，默认 2s。
	// 第 n 次连续错误的实际退避落在 [d/2, d)，其中 d = min(ErrorBackoff * 2^(n-1), MaxErrorBackoff)。
	ErrorBackoff time.Duration

	// MaxErrorBackoff 可选：连续错误指数退避的上限，默认 32 * ErrorBackoff。
	MaxErrorBackoff time.Duration

	// PollTimeout 可选：单次 PollOnce（Load + Fetch + Process + Save）的超时，默认 0 表示不额外限制。
	// 设置后 PollOnce 会派生出带超时的子 ctx，避免单次慢查询/卡死的 Process 让轮询完全停摆。
	// 超时按普通错误处理（走 ErrorBackoff 退避重试），且不会被 SkipOnFailure 判为毒消息，
	// 防止把偶发慢请求误判成永久失败而丢数。
	// 注意：CommitPerItem 下已提交的条目不受影响；CommitPerBatch 下整批回滚。
	PollTimeout time.Duration

	// CommitMode 提交粒度；零值即 CommitPerItem（逐条提交），未显式设置时默认逐条提交。
	CommitMode CommitMode
	TxManager  TxManager

	// OnError 普通错误与跳过事件的上报回调（在轮询 goroutine 内同步调用）。
	// 跳过事件会使用 ErrRecordSkipped 包装原始原因（可通过 errors.Is 区分「已跳过并推进」与「失败阻塞重试」），
	// 且在跳过事务提交成功后立即触发（即使直接调用 PollOnce 也会触发）；
	// 非跳过错误仅由 Run 在捕获 PollOnce 错误时触发。
	// 回调自身 panic 会被隔离并吞掉（此时已无处上报），不会打崩轮询循环；
	// 回调内的重活建议自行转交异步处理，避免拖慢轮询节奏。
	OnError func(err error)

	// OnConflict 可选：发生 CAS 冲突（ErrCursorConflict）时的通知回调，
	// 便于埋点监控多实例争用情况；CAS 冲突不会触发 OnError。
	// 回调自身 panic 会以 *PanicError（匹配 ErrCallbackPanic）降级上报到 OnError。
	OnConflict func(err error)

	// ConflictBackoff 可选：CAS 冲突后的基础退避，默认 5ms。
	// 第 n 次连续冲突的实际退避落在 [d/2, d)，其中 d = ConflictBackoff * 2^(n-1)（最多放大 64 倍），
	// 避免多实例在同一游标上同步重试造成空转与惊群。
	ConflictBackoff time.Duration

	// SkipOnFailure 可选：Process 返回错误（含 panic 被 recover 后的 *PanicError）时，
	// 由该回调决定是否放弃当前记录并继续推进游标。
	// 当父 ctx 或事务 txCtx 已取消（含 PollTimeout 到期）时不会调用该回调，避免停机取消或超时被误判为毒消息而丢数。
	// 回调自身 panic 时视为「拒绝跳过」：本次事务回滚，panic 以 *PanicError（匹配 ErrCallbackPanic）上报 OnError 并重试。
	//
	// 回调接收的 ctx 为事务上下文（txCtx），rec 为失败记录，err 为包装后的失败原因：
	//  - CommitPerItem 下，轮询器会先回滚失败的 Process 事务（清除半成品脏写），
	//    再开启干净的新事务调用 SkipOnFailure 并推进游标，因此回调内可直接用 ctx 原子写入死信表；
	//    若写入死信失败可返回 false，轮询器会回滚并保留该条待后续重试。
	//  - CommitPerBatch 下，回调运行在整批事务内，无法自动回滚单条 Process 已产生的部分写入；
	//    若需要单条跳过时的脏写回滚，请使用 CommitPerItem（或在 Process 内自行维护 SAVEPOINT）。
	//
	// 返回 true 表示跳过：游标会在同一事务内推进到该记录，提交成功后以 ErrRecordSkipped 包装并通过 OnError 上报一次；
	// 返回 false 表示按失败处理，本条/本批回滚并停止。
	SkipOnFailure func(ctx context.Context, rec Record[T, C], err error) bool

	// Less 可选：定义游标顺序，返回 a < b。
	// 提供后会校验 Fetcher 返回的游标严格递增（含首次拉取），可拦截回退与重复；
	// 未提供时退化为批内唯一性检查（含不回到当前起始游标），兼容任意 comparable 类型（含不透明游标与结构体）。
	Less func(a, b C) bool
}

// Poller 泛型游标轮询器
type Poller[T any, C comparable] struct {
	store     CursorStore[C]
	fetcher   Fetcher[T, C]
	processor Processor[T]
	cfg       Config[T, C]
}

// New 创建轮询器实例
func New[T any, C comparable](
	store CursorStore[C],
	fetcher Fetcher[T, C],
	processor Processor[T],
	cfg Config[T, C],
) (*Poller[T, C], error) {
	if store == nil || fetcher == nil || processor == nil {
		return nil, errors.New("poller: store, fetcher and processor must not be nil")
	}
	if cfg.CommitMode != CommitPerItem && cfg.CommitMode != CommitPerBatch {
		return nil, fmt.Errorf("poller: invalid commit mode: %d", cfg.CommitMode)
	}
	if cfg.PollTimeout < 0 {
		return nil, fmt.Errorf("poller: poll timeout must not be negative: %v", cfg.PollTimeout)
	}
	if cfg.FullBatchInterval < 0 {
		return nil, fmt.Errorf("poller: full batch interval must not be negative: %v", cfg.FullBatchInterval)
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 100
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = time.Second
	}
	if cfg.ErrorBackoff <= 0 {
		cfg.ErrorBackoff = 2 * time.Second
	}
	if cfg.MaxErrorBackoff <= 0 {
		cfg.MaxErrorBackoff = cappedShift(cfg.ErrorBackoff, 5)
	} else if cfg.MaxErrorBackoff < cfg.ErrorBackoff {
		cfg.MaxErrorBackoff = cfg.ErrorBackoff
	}
	if cfg.ConflictBackoff <= 0 {
		cfg.ConflictBackoff = 5 * time.Millisecond
	}
	if cfg.TxManager == nil {
		cfg.TxManager = noopTxManager{}
	}
	if cfg.OnError == nil {
		cfg.OnError = func(error) {}
	}
	if cfg.OnConflict == nil {
		cfg.OnConflict = func(error) {}
	}

	return &Poller[T, C]{
		store:     store,
		fetcher:   fetcher,
		processor: processor,
		cfg:       cfg,
	}, nil
}

// NewOrdered 为 C 满足 cmp.Ordered 的场景提供便利构造函数，自动填充 Less。
// 若 cfg.Less 已设置，则保留调用方自定义的顺序。
func NewOrdered[T any, C cmp.Ordered](
	store CursorStore[C],
	fetcher Fetcher[T, C],
	processor Processor[T],
	cfg Config[T, C],
) (*Poller[T, C], error) {
	if cfg.Less == nil {
		cfg.Less = func(a, b C) bool { return a < b }
	}
	return New(store, fetcher, processor, cfg)
}

// validateBatchCursors 在执行任何业务处理前统一校验整批游标严格推进，
// 避免 CommitPerItem 遇到乱序批次时先提交较大游标导致中间记录永久丢失。
// 提供 Less 时按严格全序校验；未提供 Less 时校验批内游标互异且不回到 currentCursor，
// 防止回环批次（如 current=10 时返回 [11, 10]）在 CommitPerBatch 下陷入死循环。
func (p *Poller[T, C]) validateBatchCursors(currentCursor C, records []Record[T, C]) error {
	if p.cfg.Less != nil {
		prev := currentCursor
		for _, rec := range records {
			if !p.cfg.Less(prev, rec.Cursor) {
				return fmt.Errorf("%w: %v", ErrCursorNotAdvanced, rec.Cursor)
			}
			prev = rec.Cursor
		}
		return nil
	}

	seen := make(map[C]struct{}, len(records)+1)
	seen[currentCursor] = struct{}{}
	for _, rec := range records {
		if _, dup := seen[rec.Cursor]; dup {
			return fmt.Errorf("%w: %v", ErrCursorNotAdvanced, rec.Cursor)
		}
		seen[rec.Cursor] = struct{}{}
	}
	return nil
}

// Run 启动持续轮询，直到 ctx 被取消。
// ctx 结束属于正常退出，固定返回 nil（保留 error 返回签名以便直接适配 errgroup 等生命周期管理器）；
// 需要区分取消原因请检查 ctx.Err()。
func (p *Poller[T, C]) Run(ctx context.Context) error {
	var conflicts uint
	var consecutiveErrors uint

	for {
		if ctx.Err() != nil {
			return nil
		}

		processed, err := p.PollOnce(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			// 本轮已有实质推进（如 CommitPerItem 提交部分记录后在后续条目失败/冲突/超时），
			// 先重置连续计数，避免持续推进的轮询器退避指数膨胀到上限。
			if processed > 0 {
				conflicts = 0
				consecutiveErrors = 0
			}
			if errors.Is(err, ErrCursorConflict) {
				// 多实例争用属于正常情况：通知 OnConflict（不上报 OnError），
				// 指数 + 抖动微退避后重新加载游标重试，避免同步空转打满存储。
				conflicts++
				consecutiveErrors = 0
				p.notifyConflict(err)
				if err := sleepCtx(ctx, conflictBackoff(conflicts, p.cfg.ConflictBackoff)); err != nil {
					return nil
				}
				continue
			}
			consecutiveErrors++
			conflicts = 0
			p.notifyError(err)
			if err := sleepCtx(ctx, errorBackoff(consecutiveErrors, p.cfg.ErrorBackoff, p.cfg.MaxErrorBackoff)); err != nil {
				return nil
			}
			continue
		}

		conflicts = 0
		consecutiveErrors = 0

		// 拉满批次说明可能还有积压；默认立即拉取下一批（可用 FullBatchInterval 节流），
		// 否则休眠 PollInterval。
		if processed < p.cfg.BatchSize {
			if err := sleepCtx(ctx, p.cfg.PollInterval); err != nil {
				return nil
			}
		} else if p.cfg.FullBatchInterval > 0 {
			if err := sleepCtx(ctx, p.cfg.FullBatchInterval); err != nil {
				return nil
			}
		}
	}
}

// cappedShift 安全计算 base << shift，溢出时封顶为 math.MaxInt64 而非回绕。
func cappedShift(base time.Duration, shift uint) time.Duration {
	if base <= 0 {
		return base
	}
	if shift >= 63 || base > time.Duration(math.MaxInt64)>>shift {
		return time.Duration(math.MaxInt64)
	}
	return base << shift
}

// jitterBackoff 在 [d/2, d) 内对退避时长做随机抖动。
func jitterBackoff(d time.Duration) time.Duration {
	half := d / 2
	if half <= 0 {
		return d
	}
	return half + time.Duration(rand.Int64N(int64(half)))
}

// conflictBackoff 计算第 attempt 次（从 1 开始）连续冲突时的退避时长：
// 实际退避落在 [d/2, d)，其中 d = base * 2^(attempt-1)，最多放大 2^6 倍，
// 首次冲突的退避因此不超过 base，避免多实例在同一个失败点同步重试。
func conflictBackoff(attempt uint, base time.Duration) time.Duration {
	const maxShift = 6
	if attempt == 0 {
		attempt = 1
	}
	if attempt > maxShift+1 {
		attempt = maxShift + 1
	}
	return jitterBackoff(cappedShift(base, attempt-1))
}

// errorBackoff 计算第 attempt 次（从 1 开始）连续错误时的退避时长：
// 实际退避落在 [d/2, d)，其中 d = min(base * 2^(attempt-1), maxBackoff)。
func errorBackoff(attempt uint, base, maxBackoff time.Duration) time.Duration {
	if attempt == 0 {
		attempt = 1
	}
	d := cappedShift(base, attempt-1)
	if maxBackoff > 0 && d > maxBackoff {
		d = maxBackoff
	}
	return jitterBackoff(d)
}

// PollOnce 执行单次拉取与处理。
// 返回值为本次实际推进游标的记录条数（含按 SkipOnFailure 跳过的条目）。
// 若配置了 Config.PollTimeout，本次调用会在其派生的子 ctx 下执行。
func (p *Poller[T, C]) PollOnce(ctx context.Context) (int, error) {
	if p.cfg.PollTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, p.cfg.PollTimeout)
		defer cancel()
	}

	currentCursor, err := p.store.Load(ctx)
	hasCursor := true
	if err != nil {
		if errors.Is(err, ErrCursorNotFound) {
			currentCursor = p.cfg.InitialCursor
			hasCursor = false
		} else {
			return 0, fmt.Errorf("load cursor failed: %w", err)
		}
	}

	records, err := p.fetcher.Fetch(ctx, currentCursor, p.cfg.BatchSize)
	if err != nil {
		return 0, fmt.Errorf("fetch records failed: %w", err)
	}
	if len(records) > p.cfg.BatchSize {
		return 0, fmt.Errorf("%w: limit=%d, got=%d", ErrBatchTooLarge, p.cfg.BatchSize, len(records))
	}
	if len(records) == 0 {
		return 0, nil
	}
	if err := p.validateBatchCursors(currentCursor, records); err != nil {
		return 0, err
	}

	switch p.cfg.CommitMode {
	case CommitPerBatch:
		return p.processBatch(ctx, currentCursor, hasCursor, records)
	default:
		return p.processPerItem(ctx, currentCursor, hasCursor, records)
	}
}

func (p *Poller[T, C]) processPerItem(
	ctx context.Context,
	currentCursor C,
	hasCursor bool,
	records []Record[T, C],
) (int, error) {
	processed := 0
	for _, rec := range records {
		if err := ctx.Err(); err != nil {
			return processed, err
		}

		var prevPtr *C
		if hasCursor {
			prevCopy := currentCursor
			prevPtr = &prevCopy
		}

		var processErr error
		var txCanceled bool
		err := p.cfg.TxManager.WithinTx(ctx, func(txCtx context.Context) error {
			// 每次进入回调重置状态，兼容内部会自动重试 fn 的 TxManager 实现
			processErr = nil
			txCanceled = false
			if err := txCtx.Err(); err != nil {
				return err
			}
			if perr := p.safeProcess(txCtx, rec.Data); perr != nil {
				txCanceled = txCtx.Err() != nil
				// 始终回滚失败的 Process 事务，避免提交执行到一半的脏数据
				processErr = fmt.Errorf("process item (cursor=%v) failed: %w", rec.Cursor, perr)
				return processErr
			}
			if serr := p.store.Save(txCtx, prevPtr, rec.Cursor); serr != nil {
				return fmt.Errorf("save cursor (cursor=%v) failed: %w", rec.Cursor, serr)
			}
			return nil
		})
		if err != nil {
			// 未配置 SkipOnFailure、非 Process 错误（如 Save/Commit 失败或重试前 BeginTx 失败）或 ctx/txCtx 已取消（含 PollTimeout 到期）时，
			// 直接返回，避免开启多余的空事务或把停机取消/超时误判为毒消息而丢数。
			if p.cfg.SkipOnFailure == nil || processErr == nil || !errors.Is(err, processErr) || txCanceled || ctx.Err() != nil {
				return processed, err
			}

			// 开启干净的新事务：供 SkipOnFailure 原子写入死信表并推进游标
			skipErr := p.cfg.TxManager.WithinTx(ctx, func(txCtx context.Context) error {
				if err := txCtx.Err(); err != nil {
					return err
				}
				skip, skipPanic := p.safeSkip(txCtx, rec, processErr)
				if skipPanic != nil {
					// 回调 panic：放弃本次跳过并回滚，交由上层按普通错误上报重试
					return skipPanic
				}
				if !skip {
					return processErr
				}
				if serr := p.store.Save(txCtx, prevPtr, rec.Cursor); serr != nil {
					return fmt.Errorf("save cursor (cursor=%v) for skipped item failed: %w", rec.Cursor, serr)
				}
				return nil
			})
			if skipErr != nil {
				return processed, skipErr
			}
			// 跳过是显式丢弃数据，事务提交成功后必须让调用方可见
			p.notifyError(fmt.Errorf("%w: %w", ErrRecordSkipped, processErr))
		}

		currentCursor = rec.Cursor
		hasCursor = true
		processed++
	}
	return processed, nil
}

func (p *Poller[T, C]) processBatch(
	ctx context.Context,
	currentCursor C,
	hasCursor bool,
	records []Record[T, C],
) (int, error) {
	var prevPtr *C
	if hasCursor {
		prevCopy := currentCursor
		prevPtr = &prevCopy
	}
	lastCursor := records[len(records)-1].Cursor

	var skipped []error
	err := p.cfg.TxManager.WithinTx(ctx, func(txCtx context.Context) error {
		// 每次进入回调清空 skipped，兼容内部会自动重试 fn 的 TxManager 实现
		skipped = skipped[:0]
		for _, rec := range records {
			if err := txCtx.Err(); err != nil {
				return err
			}
			perr := p.safeProcess(txCtx, rec.Data)
			if perr == nil {
				continue
			}
			wrapped := fmt.Errorf("process batch item (cursor=%v) failed: %w", rec.Cursor, perr)
			if txCtx.Err() != nil || ctx.Err() != nil {
				// 取消/超时不算毒消息，直接回滚
				return wrapped
			}
			skip, skipPanic := p.safeSkip(txCtx, rec, wrapped)
			if skipPanic != nil {
				return skipPanic
			}
			if !skip {
				return wrapped
			}
			skipped = append(skipped, wrapped)
		}
		if err := p.store.Save(txCtx, prevPtr, lastCursor); err != nil {
			return fmt.Errorf("save batch cursor (cursor=%v) failed: %w", lastCursor, err)
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	// 提交成功后再上报被跳过的条目，避免回滚后误报
	for _, err := range skipped {
		p.notifyError(fmt.Errorf("%w: %w", ErrRecordSkipped, err))
	}
	return len(records), nil
}

// safeProcess 调用 Processor.Process，并把 panic 收敛为 *PanicError（匹配 ErrProcessorPanic），
// 让 panic 走与返回 error 相同的处理路径（SkipOnFailure / OnError / 退避重试），
// 避免单条脏数据带崩整个轮询 goroutine。
func (p *Poller[T, C]) safeProcess(ctx context.Context, item T) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = newPanicError(ErrProcessorPanic, r)
		}
	}()
	return p.processor.Process(ctx, item)
}

// safeSkip 以 panic 隔离方式调用 SkipOnFailure。
// 第二个返回值非 nil 表示回调发生 panic（匹配 ErrCallbackPanic）：调用方必须放弃本次跳过并回滚，
// 交由上层（Run）按普通错误上报并退避重试，而不是静默推进游标丢数。
func (p *Poller[T, C]) safeSkip(ctx context.Context, rec Record[T, C], cause error) (skip bool, panicErr error) {
	if p.cfg.SkipOnFailure == nil {
		return false, nil
	}
	defer func() {
		if r := recover(); r != nil {
			panicErr = fmt.Errorf("SkipOnFailure: %w", newPanicError(ErrCallbackPanic, r))
		}
	}()
	return p.cfg.SkipOnFailure(ctx, rec, cause), nil
}

// newPanicError 把 recover 到的 panic 值包装成 *PanicError，并记录当前堆栈。
func newPanicError(sentinel error, r any) *PanicError {
	return &PanicError{Value: r, Stack: debug.Stack(), sentinel: sentinel}
}

// notifyError 调用 OnError 并隔离其 panic：回调缺陷不应打崩轮询 goroutine。
// OnError 自身 panic 时已无处上报，只能吞掉。
func (p *Poller[T, C]) notifyError(err error) {
	notifyCallback(nil, "", p.cfg.OnError, err)
}

// notifyConflict 调用 OnConflict，panic 时以 ErrCallbackPanic 降级上报到 OnError。
func (p *Poller[T, C]) notifyConflict(err error) {
	notifyCallback(p.cfg.OnError, "OnConflict", p.cfg.OnConflict, err)
}

// notifyCallback 以 panic 隔离方式调用用户回调；
// fallback 非 nil 时用于上报回调自身 panic 的信息。
func notifyCallback(fallback func(error), name string, cb func(error), err error) {
	defer func() {
		if r := recover(); r != nil {
			reportCallbackPanic(fallback, name, r)
		}
	}()
	cb(err)
}

// reportCallbackPanic 上报回调 panic。fallback 自身也可能 panic，
// 此时无法再上报，只能吞掉以避免进程崩溃。
func reportCallbackPanic(fallback func(error), name string, r any) {
	if fallback == nil {
		return
	}
	defer func() { _ = recover() }()
	pe := newPanicError(ErrCallbackPanic, r)
	if name != "" {
		fallback(fmt.Errorf("%s: %w", name, pe))
		return
	}
	fallback(pe)
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
