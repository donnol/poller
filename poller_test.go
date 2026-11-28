package poller

import (
	"context"
	"errors"
	"math"
	"reflect"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// ==================== 通用泛型事务 DB Mock ====================

type txKey struct{}

type fakeTx[C comparable] struct {
	cursorSet   bool
	cursorVal   C
	processedID []int64
	deadLetters []int64
}

// FakeDB 同时实现 TxManager 和 CursorStore[C]
// 受益于 C comparable，可直接用于 int64、TimeIDCursor 等任意游标类型
type FakeDB[C comparable] struct {
	mu          sync.Mutex
	hasCursor   bool
	cursor      C
	processedID []int64
	deadLetters []int64
}

func (db *FakeDB[C]) WithinTx(ctx context.Context, fn func(txCtx context.Context) error) error {
	db.mu.Lock()
	defer db.mu.Unlock()

	tx := &fakeTx[C]{}
	txCtx := context.WithValue(ctx, txKey{}, tx)

	if err := fn(txCtx); err != nil {
		// 事务回滚：丢弃 tx 中的所有变更
		return err
	}

	// 事务提交：业务数据、死信记录与游标原子生效
	if tx.cursorSet {
		db.hasCursor = true
		db.cursor = tx.cursorVal
	}
	db.processedID = append(db.processedID, tx.processedID...)
	db.deadLetters = append(db.deadLetters, tx.deadLetters...)
	return nil
}

func (db *FakeDB[C]) Load(ctx context.Context) (C, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	if !db.hasCursor {
		var zero C
		return zero, ErrCursorNotFound
	}
	return db.cursor, nil
}

func (db *FakeDB[C]) Save(ctx context.Context, prev *C, next C) error {
	tx, inTx := ctx.Value(txKey{}).(*fakeTx[C])
	if !inTx {
		db.mu.Lock()
		defer db.mu.Unlock()
	}

	// CAS 乐观锁校验
	if prev == nil {
		if db.hasCursor {
			return ErrCursorConflict
		}
	} else {
		if !db.hasCursor || db.cursor != *prev {
			return ErrCursorConflict
		}
	}

	if inTx {
		tx.cursorSet = true
		tx.cursorVal = next
		return nil
	}
	db.hasCursor = true
	db.cursor = next
	return nil
}

func (db *FakeDB[C]) AppendBusinessRecord(ctx context.Context, id int64) {
	if tx, ok := ctx.Value(txKey{}).(*fakeTx[C]); ok {
		tx.processedID = append(tx.processedID, id)
		return
	}
	db.mu.Lock()
	defer db.mu.Unlock()
	db.processedID = append(db.processedID, id)
}

func (db *FakeDB[C]) AppendDeadLetter(ctx context.Context, id int64) {
	if tx, ok := ctx.Value(txKey{}).(*fakeTx[C]); ok {
		tx.deadLetters = append(tx.deadLetters, id)
		return
	}
	db.mu.Lock()
	defer db.mu.Unlock()
	db.deadLetters = append(db.deadLetters, id)
}

func (db *FakeDB[C]) Snapshot() (C, []int64) {
	db.mu.Lock()
	defer db.mu.Unlock()
	ids := make([]int64, len(db.processedID))
	copy(ids, db.processedID)
	return db.cursor, ids
}

func (db *FakeDB[C]) DeadLetters() []int64 {
	db.mu.Lock()
	defer db.mu.Unlock()
	dlq := make([]int64, len(db.deadLetters))
	copy(dlq, db.deadLetters)
	return dlq
}

// ==================== 测试 1：故障恢复（不漏、不重） ====================

type orderEvent struct {
	ID     int64
	Amount int
}

type sliceFetcher struct {
	events []orderEvent
}

func (f *sliceFetcher) Fetch(_ context.Context, cursor int64, limit int) ([]Record[orderEvent, int64], error) {
	var res []Record[orderEvent, int64]
	for _, ev := range f.events {
		if ev.ID > cursor {
			res = append(res, Record[orderEvent, int64]{
				Data:   ev,
				Cursor: ev.ID,
			})
			if len(res) == limit {
				break
			}
		}
	}
	return res, nil
}

type faultInjectProcessor struct {
	db         *FakeDB[int64]
	failOnceID int64
	failed     atomic.Bool
}

func (p *faultInjectProcessor) Process(ctx context.Context, item orderEvent) error {
	if item.ID == p.failOnceID && p.failed.CompareAndSwap(false, true) {
		return errors.New("simulated downstream failure")
	}
	p.db.AppendBusinessRecord(ctx, item.ID)
	return nil
}

func TestPoller_FaultRecovery_NoLossNoDuplicate(t *testing.T) {
	modes := []struct {
		name string
		mode CommitMode
	}{
		{"CommitPerItem", CommitPerItem},
		{"CommitPerBatch", CommitPerBatch},
	}

	for _, tc := range modes {
		t.Run(tc.name, func(t *testing.T) {
			db := &FakeDB[int64]{}
			fetcher := &sliceFetcher{
				events: []orderEvent{
					{ID: 1, Amount: 100},
					{ID: 2, Amount: 200},
					{ID: 3, Amount: 300}, // 首次处理将失败
					{ID: 4, Amount: 400},
					{ID: 5, Amount: 500},
				},
			}
			processor := &faultInjectProcessor{db: db, failOnceID: 3}

			var errCount atomic.Int32
			p, err := New(db, fetcher, processor, Config[orderEvent, int64]{
				InitialCursor: 0,
				BatchSize:     3,
				PollInterval:  10 * time.Millisecond,
				ErrorBackoff:  10 * time.Millisecond,
				CommitMode:    tc.mode,
				TxManager:     db,
				OnError: func(err error) {
					errCount.Add(1)
					t.Logf("[%s] expected transient error: %v", tc.name, err)
				},
			})
			if err != nil {
				t.Fatalf("New failed: %v", err)
			}

			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()

			// 所有 5 条落库后立即取消，避免依赖固定墙钟等待
			go func() {
				ticker := time.NewTicker(2 * time.Millisecond)
				defer ticker.Stop()
				for {
					select {
					case <-ctx.Done():
						return
					case <-ticker.C:
						if cursor, _ := db.Snapshot(); cursor == 5 {
							cancel()
							return
						}
					}
				}
			}()

			if err := p.Run(ctx); err != nil {
				t.Fatalf("Run should return nil after ctx done, got: %v", err)
			}

			if errCount.Load() != 1 {
				t.Fatalf("expected exactly 1 transient error, got %d", errCount.Load())
			}

			cursor, gotIDs := db.Snapshot()
			wantIDs := []int64{1, 2, 3, 4, 5}
			if cursor != 5 {
				t.Fatalf("expected cursor=5, got %d", cursor)
			}
			if !reflect.DeepEqual(gotIDs, wantIDs) {
				t.Fatalf("expected processed IDs %v, got %v", wantIDs, gotIDs)
			}
		})
	}
}

// ==================== 测试 2：多实例并发轮询（CAS 防重复） ====================

func TestPoller_ConcurrentInstances_OptimisticLock(t *testing.T) {
	db := &FakeDB[int64]{}
	events := make([]orderEvent, 50)
	for i := range events {
		events[i] = orderEvent{ID: int64(i + 1), Amount: (i + 1) * 10}
	}
	fetcher := &sliceFetcher{events: events}

	var conflicts atomic.Int32
	newInstance := func() *Poller[orderEvent, int64] {
		proc := &faultInjectProcessor{db: db, failOnceID: -1}
		p, err := New(db, fetcher, proc, Config[orderEvent, int64]{
			InitialCursor:   0,
			BatchSize:       5,
			PollInterval:    2 * time.Millisecond,
			ErrorBackoff:    2 * time.Millisecond,
			ConflictBackoff: time.Millisecond,
			CommitMode:      CommitPerItem,
			TxManager:       db,
			OnConflict:      func(error) { conflicts.Add(1) },
		})
		if err != nil {
			t.Fatalf("New failed: %v", err)
		}
		return p
	}

	// 启动 3 个轮询器实例并发消费同一数据源
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	go func() {
		ticker := time.NewTicker(2 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if cursor, _ := db.Snapshot(); cursor == 50 {
					cancel()
					return
				}
			}
		}
	}()

	var wg sync.WaitGroup
	for i := 0; i < 3; i++ {
		p := newInstance()
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = p.Run(ctx)
		}()
	}
	wg.Wait()
	t.Logf("concurrent instances completed with %d CAS conflicts", conflicts.Load())

	cursor, gotIDs := db.Snapshot()
	if cursor != 50 {
		t.Fatalf("expected cursor=50, got %d", cursor)
	}
	if len(gotIDs) != 50 {
		t.Fatalf("expected 50 processed records, got %d (%v)", len(gotIDs), gotIDs)
	}
	for i, id := range gotIDs {
		if id != int64(i+1) {
			t.Fatalf("mismatch at index %d: expected %d, got %d", i, i+1, id)
		}
	}
}

// ==================== 测试 3：方案 A（时间延迟窗口 + 复合游标防空洞漏数） ====================

// TimeIDCursor 复合游标：(CreatedAtNano, ID)
// 使用 int64 而非 time.Time，保证 comparable 比较精确无副作用
type TimeIDCursor struct {
	CreatedAtNano int64
	ID            int64
}

type timedEvent struct {
	ID        int64
	CreatedAt time.Time
	Committed bool // 模拟数据库 MVCC 事务提交可见性
}

// DelayedWindowFetcher 实现方案 A：
// 1. 只查询 CreatedAt <= now() - safetyDelay 的已提交记录；
// 2. 按 (CreatedAt, ID) 复合游标严格递增拉取。
type DelayedWindowFetcher struct {
	mu          sync.Mutex
	events      []*timedEvent
	safetyDelay time.Duration
	now         func() time.Time
}

func (f *DelayedWindowFetcher) Fetch(_ context.Context, cursor TimeIDCursor, limit int) ([]Record[timedEvent, TimeIDCursor], error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	watermarkNano := f.now().Add(-f.safetyDelay).UnixNano()

	var matched []timedEvent
	for _, ev := range f.events {
		if !ev.Committed {
			continue // 未提交事务对查询不可见
		}
		evNano := ev.CreatedAt.UnixNano()
		if evNano > watermarkNano {
			continue // 尚未落入安全延迟窗口，暂不拉取，防止并发长事务产生空洞
		}
		// 对应 SQL: WHERE (created_at, id) > (?, ?)
		if evNano > cursor.CreatedAtNano || (evNano == cursor.CreatedAtNano && ev.ID > cursor.ID) {
			matched = append(matched, *ev)
		}
	}

	// 对应 SQL: ORDER BY created_at ASC, id ASC
	sort.Slice(matched, func(i, j int) bool {
		ti, tj := matched[i].CreatedAt.UnixNano(), matched[j].CreatedAt.UnixNano()
		if ti != tj {
			return ti < tj
		}
		return matched[i].ID < matched[j].ID
	})

	if len(matched) > limit {
		matched = matched[:limit]
	}

	res := make([]Record[timedEvent, TimeIDCursor], 0, len(matched))
	for _, ev := range matched {
		res = append(res, Record[timedEvent, TimeIDCursor]{
			Data: ev,
			Cursor: TimeIDCursor{
				CreatedAtNano: ev.CreatedAt.UnixNano(),
				ID:            ev.ID,
			},
		})
	}
	return res, nil
}

type timedEventProcessor struct {
	db *FakeDB[TimeIDCursor]
}

func (p *timedEventProcessor) Process(ctx context.Context, item timedEvent) error {
	p.db.AppendBusinessRecord(ctx, item.ID)
	return nil
}

func TestPoller_SolutionA_TimeDelayWindow_NoCommitGap(t *testing.T) {
	baseTime := time.Date(2025, 1, 1, 10, 0, 0, 0, time.UTC)
	currentTime := baseTime
	safetyDelay := 5 * time.Second

	// 模拟并发事务场景：
	// - Tx1 (ID=100, t=0s) 先开启，但耗时 2 秒才提交（长事务）
	// - Tx2 (ID=101, t=100ms) 后开启，立即提交
	// - Tx3/Tx4 (ID=102, 103, 同为 t=200ms) 验证同时间戳下的 ID 复合游标不漏数
	tx1 := &timedEvent{ID: 100, CreatedAt: baseTime, Committed: false}
	tx2 := &timedEvent{ID: 101, CreatedAt: baseTime.Add(100 * time.Millisecond), Committed: true}
	tx3 := &timedEvent{ID: 102, CreatedAt: baseTime.Add(200 * time.Millisecond), Committed: true}
	tx4 := &timedEvent{ID: 103, CreatedAt: baseTime.Add(200 * time.Millisecond), Committed: true}

	fetcher := &DelayedWindowFetcher{
		events:      []*timedEvent{tx1, tx2, tx3, tx4},
		safetyDelay: safetyDelay,
		now:         func() time.Time { return currentTime },
	}
	db := &FakeDB[TimeIDCursor]{}
	proc := &timedEventProcessor{db: db}

	p, err := New(db, fetcher, proc, Config[timedEvent, TimeIDCursor]{
		InitialCursor: TimeIDCursor{CreatedAtNano: 0, ID: 0},
		BatchSize:     2, // 故意设为 2，让同时间戳的 102 和 103 跨批次拉取
		TxManager:     db,
		CommitMode:    CommitPerItem,
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	ctx := context.Background()

	// Step 1: t = 1s (安全水位 = -4s)。此时 Tx2 已提交、Tx1 未提交。
	// 若无安全窗口，游标会直接跳到 101 导致 100 永久丢失；有了安全窗口，本轮应拉取 0 条。
	currentTime = baseTime.Add(1 * time.Second)
	n, err := p.PollOnce(ctx)
	if err != nil || n != 0 {
		t.Fatalf("t=1s: expected 0 records, got n=%d, err=%v", n, err)
	}

	// Step 2: t = 2s，长事务 Tx1(ID=100) 终于提交。此时仍在 5s 安全窗口内。
	currentTime = baseTime.Add(2 * time.Second)
	tx1.Committed = true
	n, err = p.PollOnce(ctx)
	if err != nil || n != 0 {
		t.Fatalf("t=2s: expected 0 records, got n=%d, err=%v", n, err)
	}

	// Step 3: t = 5.05s (安全水位 = +50ms)。只有 Tx1(ID=100, t=0s) 进入安全窗口。
	currentTime = baseTime.Add(5*time.Second + 50*time.Millisecond)
	n, err = p.PollOnce(ctx)
	if err != nil || n != 1 {
		t.Fatalf("t=5.05s: expected 1 record (ID=100), got n=%d, err=%v", n, err)
	}

	// Step 4: t = 6s (安全水位 = +1s)。Tx2(101)、Tx3(102)、Tx4(103) 均进入安全窗口。
	// 因为 BatchSize=2，本轮拉取 101 和 102（102 和 103 时间戳完全相同，验证跨批次不丢 103）。
	currentTime = baseTime.Add(6 * time.Second)
	n, err = p.PollOnce(ctx)
	if err != nil || n != 2 {
		t.Fatalf("t=6s (batch 1): expected 2 records (101, 102), got n=%d, err=%v", n, err)
	}

	// Step 5: 继续拉取剩余的 103
	n, err = p.PollOnce(ctx)
	if err != nil || n != 1 {
		t.Fatalf("t=6s (batch 2): expected 1 record (103), got n=%d, err=%v", n, err)
	}

	// Step 6: 再拉取一次，应无数据且不重复
	n, err = p.PollOnce(ctx)
	if err != nil || n != 0 {
		t.Fatalf("t=6s (batch 3): expected 0 records, got n=%d, err=%v", n, err)
	}

	_, gotIDs := db.Snapshot()
	wantIDs := []int64{100, 101, 102, 103}
	if !reflect.DeepEqual(gotIDs, wantIDs) {
		t.Fatalf("expected processed IDs %v, got %v", wantIDs, gotIDs)
	}
}

// ==================== 测试 4：游标停滞保护（comparable 收益） ====================

type buggyFetcher struct{}

func (buggyFetcher) Fetch(_ context.Context, cursor int64, _ int) ([]Record[orderEvent, int64], error) {
	// 模拟 SQL 误写为 >= cursor，返回了与当前游标相同的记录
	return []Record[orderEvent, int64]{
		{Data: orderEvent{ID: cursor}, Cursor: cursor},
	}, nil
}

func TestPoller_CursorNotAdvancedGuard(t *testing.T) {
	t.Run("stored cursor", func(t *testing.T) {
		db := &FakeDB[int64]{hasCursor: true, cursor: 10}
		proc := &faultInjectProcessor{db: db, failOnceID: -1}

		p, err := New(db, buggyFetcher{}, proc, Config[orderEvent, int64]{
			TxManager: db,
		})
		if err != nil {
			t.Fatalf("New failed: %v", err)
		}

		_, err = p.PollOnce(context.Background())
		if !errors.Is(err, ErrCursorNotAdvanced) {
			t.Fatalf("expected ErrCursorNotAdvanced, got %v", err)
		}
	})

	t.Run("first fetch without Less rejects equal InitialCursor", func(t *testing.T) {
		db := &FakeDB[int64]{}
		proc := &faultInjectProcessor{db: db, failOnceID: -1}

		p, err := New(db, buggyFetcher{}, proc, Config[orderEvent, int64]{
			InitialCursor: 10,
			TxManager:     db,
		})
		if err != nil {
			t.Fatalf("New failed: %v", err)
		}

		_, err = p.PollOnce(context.Background())
		if !errors.Is(err, ErrCursorNotAdvanced) {
			t.Fatalf("expected ErrCursorNotAdvanced on first fetch without Less, got %v", err)
		}
		if _, ids := db.Snapshot(); len(ids) != 0 {
			t.Fatalf("expected no processed records, got %v", ids)
		}
	})

	t.Run("without Less rejects cycle back to current cursor", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			mode CommitMode
		}{
			{"CommitPerItem", CommitPerItem},
			{"CommitPerBatch", CommitPerBatch},
		} {
			t.Run(tc.name, func(t *testing.T) {
				db := &FakeDB[int64]{hasCursor: true, cursor: 10}
				cyclicFetcher := FetcherFunc[orderEvent, int64](func(_ context.Context, _ int64, _ int) ([]Record[orderEvent, int64], error) {
					return []Record[orderEvent, int64]{
						{Data: orderEvent{ID: 11}, Cursor: 11},
						{Data: orderEvent{ID: 10}, Cursor: 10}, // 回到 currentCursor，相邻检查会漏过
					}, nil
				})
				p, err := New(db, cyclicFetcher, &faultInjectProcessor{db: db, failOnceID: -1}, Config[orderEvent, int64]{
					BatchSize:  5,
					CommitMode: tc.mode,
					TxManager:  db,
				})
				if err != nil {
					t.Fatalf("New failed: %v", err)
				}

				_, err = p.PollOnce(context.Background())
				if !errors.Is(err, ErrCursorNotAdvanced) {
					t.Fatalf("expected ErrCursorNotAdvanced for cyclic batch, got %v", err)
				}
				cursor, ids := db.Snapshot()
				if cursor != 10 || len(ids) != 0 {
					t.Fatalf("cyclic batch must not commit anything, got cursor=%d ids=%v", cursor, ids)
				}
			})
		}
	})

	t.Run("without Less rejects intra-batch duplicate", func(t *testing.T) {
		db := &FakeDB[int64]{hasCursor: true, cursor: 10}
		dupFetcher := FetcherFunc[orderEvent, int64](func(_ context.Context, _ int64, _ int) ([]Record[orderEvent, int64], error) {
			return []Record[orderEvent, int64]{
				{Data: orderEvent{ID: 11}, Cursor: 11},
				{Data: orderEvent{ID: 12}, Cursor: 12},
				{Data: orderEvent{ID: 11}, Cursor: 11}, // 批内非相邻重复
			}, nil
		})
		p, err := New(db, dupFetcher, &faultInjectProcessor{db: db, failOnceID: -1}, Config[orderEvent, int64]{
			BatchSize:  5,
			CommitMode: CommitPerBatch,
			TxManager:  db,
		})
		if err != nil {
			t.Fatalf("New failed: %v", err)
		}

		_, err = p.PollOnce(context.Background())
		if !errors.Is(err, ErrCursorNotAdvanced) {
			t.Fatalf("expected ErrCursorNotAdvanced for intra-batch duplicate, got %v", err)
		}
		if _, ids := db.Snapshot(); len(ids) != 0 {
			t.Fatalf("expected no processed records, got %v", ids)
		}
	})
}

// ==================== 测试 5：CAS 冲突路径与 OnConflict ====================

// conflictOnceStore 在首次 Save 时注入一次 CAS 冲突，用于验证冲突处理路径
type conflictOnceStore struct {
	*FakeDB[int64]
	conflicted atomic.Bool
}

func (s *conflictOnceStore) Save(ctx context.Context, prev *int64, next int64) error {
	if s.conflicted.CompareAndSwap(false, true) {
		return ErrCursorConflict
	}
	return s.FakeDB.Save(ctx, prev, next)
}

func TestPoller_CursorConflict_PollOnceRollsBack(t *testing.T) {
	db := &FakeDB[int64]{hasCursor: true, cursor: 10}
	store := &conflictOnceStore{FakeDB: db}
	fetcher := &sliceFetcher{events: []orderEvent{{ID: 11}}}
	proc := &faultInjectProcessor{db: db, failOnceID: -1}

	p, err := New(store, fetcher, proc, Config[orderEvent, int64]{
		BatchSize:  1,
		TxManager:  db,
		CommitMode: CommitPerItem,
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	_, err = p.PollOnce(context.Background())
	if !errors.Is(err, ErrCursorConflict) {
		t.Fatalf("expected ErrCursorConflict, got %v", err)
	}
	cursor, ids := db.Snapshot()
	if cursor != 10 || len(ids) != 0 {
		t.Fatalf("expected rollback to cursor=10 with no processed records, got cursor=%d ids=%v", cursor, ids)
	}
}

func TestPoller_CursorConflict_RetriesWithOnConflictOnly(t *testing.T) {
	for _, tc := range []struct {
		name string
		mode CommitMode
	}{
		{"CommitPerItem", CommitPerItem},
		{"CommitPerBatch", CommitPerBatch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := &FakeDB[int64]{}
			store := &conflictOnceStore{FakeDB: db}
			fetcher := &sliceFetcher{events: []orderEvent{{ID: 1}, {ID: 2}, {ID: 3}}}
			proc := &faultInjectProcessor{db: db, failOnceID: -1}

			var onErrorCalls, onConflictCalls atomic.Int32
			p, err := New(store, fetcher, proc, Config[orderEvent, int64]{
				BatchSize:    3,
				PollInterval: time.Second,
				ErrorBackoff: time.Second,
				CommitMode:   tc.mode,
				TxManager:    db,
				OnError:      func(error) { onErrorCalls.Add(1) },
				OnConflict:   func(error) { onConflictCalls.Add(1) },
			})
			if err != nil {
				t.Fatalf("New failed: %v", err)
			}

			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()

			go func() {
				ticker := time.NewTicker(2 * time.Millisecond)
				defer ticker.Stop()
				for {
					select {
					case <-ctx.Done():
						return
					case <-ticker.C:
						if cursor, _ := db.Snapshot(); cursor == 3 {
							cancel()
							return
						}
					}
				}
			}()

			if err := p.Run(ctx); err != nil {
				t.Fatalf("Run should return nil after ctx done, got: %v", err)
			}
			if got := onErrorCalls.Load(); got != 0 {
				t.Fatalf("CAS conflict should not call OnError, got %d calls", got)
			}
			if got := onConflictCalls.Load(); got != 1 {
				t.Fatalf("expected OnConflict called once, got %d", got)
			}

			cursor, ids := db.Snapshot()
			if cursor != 3 || !reflect.DeepEqual(ids, []int64{1, 2, 3}) {
				t.Fatalf("expected cursor=3 and ids=[1 2 3] after conflict retry, got cursor=%d ids=%v", cursor, ids)
			}
		})
	}
}

// ==================== 测试 6：严格递增校验（Less） ====================

type outOfOrderFetcher struct{}

func (outOfOrderFetcher) Fetch(_ context.Context, _ int64, _ int) ([]Record[orderEvent, int64], error) {
	return []Record[orderEvent, int64]{
		{Data: orderEvent{ID: 5}, Cursor: 5},
		{Data: orderEvent{ID: 3}, Cursor: 3}, // 回退
	}, nil
}

func TestPoller_NewOrdered_DetectsCursorRegression(t *testing.T) {
	for _, tc := range []struct {
		name string
		mode CommitMode
	}{
		{"CommitPerItem", CommitPerItem},
		{"CommitPerBatch", CommitPerBatch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := &FakeDB[int64]{hasCursor: true, cursor: 1}
			proc := &faultInjectProcessor{db: db, failOnceID: -1}
			p, err := NewOrdered[orderEvent, int64](db, outOfOrderFetcher{}, proc, Config[orderEvent, int64]{
				TxManager:  db,
				CommitMode: tc.mode,
			})
			if err != nil {
				t.Fatalf("NewOrdered failed: %v", err)
			}

			_, err = p.PollOnce(context.Background())
			if !errors.Is(err, ErrCursorNotAdvanced) {
				t.Fatalf("expected ErrCursorNotAdvanced, got %v", err)
			}
			// 两种提交模式均应在执行前整批拒绝，不会提前提交 5 导致 3 丢失
			cursor, ids := db.Snapshot()
			if cursor != 1 || len(ids) != 0 {
				t.Fatalf("expected cursor=1 ids=0, got cursor=%d ids=%v", cursor, ids)
			}
		})
	}
}

type equalInitialFetcher struct{}

func (equalInitialFetcher) Fetch(_ context.Context, cursor int64, _ int) ([]Record[orderEvent, int64], error) {
	return []Record[orderEvent, int64]{
		{Data: orderEvent{ID: cursor}, Cursor: cursor},
	}, nil
}

func TestPoller_LessGuard_FirstFetch(t *testing.T) {
	db := &FakeDB[int64]{}
	proc := &faultInjectProcessor{db: db, failOnceID: -1}
	p, err := NewOrdered[orderEvent, int64](db, equalInitialFetcher{}, proc, Config[orderEvent, int64]{
		InitialCursor: 10,
		TxManager:     db,
	})
	if err != nil {
		t.Fatalf("NewOrdered failed: %v", err)
	}

	_, err = p.PollOnce(context.Background())
	if !errors.Is(err, ErrCursorNotAdvanced) {
		t.Fatalf("expected ErrCursorNotAdvanced, got %v", err)
	}
	_, ids := db.Snapshot()
	if len(ids) != 0 {
		t.Fatalf("expected no processed records, got %v", ids)
	}
}

type pairCursor struct {
	At int64
	ID int64
}

type pairFetcher struct {
	records []Record[orderEvent, pairCursor]
}

func (f *pairFetcher) Fetch(_ context.Context, _ pairCursor, _ int) ([]Record[orderEvent, pairCursor], error) {
	return f.records, nil
}

type pairProcessor struct {
	db *FakeDB[pairCursor]
}

func (p *pairProcessor) Process(ctx context.Context, item orderEvent) error {
	p.db.AppendBusinessRecord(ctx, item.ID)
	return nil
}

func TestPoller_CustomLess_StructCursor(t *testing.T) {
	less := func(a, b pairCursor) bool {
		if a.At != b.At {
			return a.At < b.At
		}
		return a.ID < b.ID
	}

	t.Run("reject regression", func(t *testing.T) {
		db := &FakeDB[pairCursor]{hasCursor: true, cursor: pairCursor{At: 0}}
		fetcher := &pairFetcher{records: []Record[orderEvent, pairCursor]{
			{Data: orderEvent{ID: 2}, Cursor: pairCursor{At: 2}},
			{Data: orderEvent{ID: 1}, Cursor: pairCursor{At: 1}},
		}}
		p, err := New(db, fetcher, &pairProcessor{db: db}, Config[orderEvent, pairCursor]{
			Less:       less,
			TxManager:  db,
			CommitMode: CommitPerBatch,
		})
		if err != nil {
			t.Fatalf("New failed: %v", err)
		}

		_, err = p.PollOnce(context.Background())
		if !errors.Is(err, ErrCursorNotAdvanced) {
			t.Fatalf("expected ErrCursorNotAdvanced, got %v", err)
		}
		_, ids := db.Snapshot()
		if len(ids) != 0 {
			t.Fatalf("expected no processed records, got %v", ids)
		}
	})

	t.Run("accept strictly increasing", func(t *testing.T) {
		db := &FakeDB[pairCursor]{}
		fetcher := &pairFetcher{records: []Record[orderEvent, pairCursor]{
			{Data: orderEvent{ID: 1}, Cursor: pairCursor{At: 1, ID: 1}},
			{Data: orderEvent{ID: 2}, Cursor: pairCursor{At: 1, ID: 2}},
		}}
		p, err := New(db, fetcher, &pairProcessor{db: db}, Config[orderEvent, pairCursor]{
			Less:       less,
			TxManager:  db,
			CommitMode: CommitPerBatch,
		})
		if err != nil {
			t.Fatalf("New failed: %v", err)
		}

		n, err := p.PollOnce(context.Background())
		if err != nil || n != 2 {
			t.Fatalf("expected 2 records, got n=%d err=%v", n, err)
		}
		cursor, ids := db.Snapshot()
		wantCursor := pairCursor{At: 1, ID: 2}
		if cursor != wantCursor || !reflect.DeepEqual(ids, []int64{1, 2}) {
			t.Fatalf("expected cursor=%v ids=[1 2], got cursor=%v ids=%v", wantCursor, cursor, ids)
		}
	})
}

// ==================== 测试 7：SkipOnFailure 跳过毒消息、回滚脏写与死信原子落库 ====================

// poisonProcessor 对指定 ID 恒定失败，模拟脏数据导致的重试不可恢复
type poisonProcessor struct {
	db                *FakeDB[int64]
	poison            int64
	writeBeforeFailID int64 // 若命中则先写入半成品脏数据再返回错误
}

func (p *poisonProcessor) Process(ctx context.Context, item orderEvent) error {
	if item.ID == p.writeBeforeFailID {
		p.db.AppendBusinessRecord(ctx, item.ID)
		return errors.New("partial write then fail")
	}
	if item.ID == p.poison {
		return errors.New("poison payload")
	}
	p.db.AppendBusinessRecord(ctx, item.ID)
	return nil
}

func TestPoller_SkipOnFailure_SkipsPoisonRecord(t *testing.T) {
	for _, tc := range []struct {
		name string
		mode CommitMode
	}{
		{"CommitPerItem", CommitPerItem},
		{"CommitPerBatch", CommitPerBatch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := &FakeDB[int64]{}
			fetcher := &sliceFetcher{events: []orderEvent{
				{ID: 1}, {ID: 2}, {ID: 3}, {ID: 4}, {ID: 5},
			}}
			proc := &poisonProcessor{db: db, poison: 3}

			var skipCalls, onErrorCalls atomic.Int32
			var lastErr error
			p, err := New(db, fetcher, proc, Config[orderEvent, int64]{
				BatchSize:  5,
				CommitMode: tc.mode,
				TxManager:  db,
				SkipOnFailure: func(txCtx context.Context, rec Record[orderEvent, int64], err error) bool {
					skipCalls.Add(1)
					if rec.Data.ID != 3 || rec.Cursor != 3 {
						t.Errorf("unexpected skipped record: %+v", rec)
					}
					db.AppendDeadLetter(txCtx, rec.Data.ID)
					return true
				},
				OnError: func(err error) {
					onErrorCalls.Add(1)
					lastErr = err
				},
			})
			if err != nil {
				t.Fatalf("New failed: %v", err)
			}

			n, err := p.PollOnce(context.Background())
			if err != nil {
				t.Fatalf("unexpected error after skip: %v", err)
			}
			if n != 5 {
				t.Fatalf("expected 5 advanced records, got %d", n)
			}

			cursor, ids := db.Snapshot()
			if cursor != 5 {
				t.Fatalf("expected cursor=5 after skip, got %d", cursor)
			}
			if !reflect.DeepEqual(ids, []int64{1, 2, 4, 5}) {
				t.Fatalf("expected processed IDs [1 2 4 5], got %v", ids)
			}
			if dlq := db.DeadLetters(); !reflect.DeepEqual(dlq, []int64{3}) {
				t.Fatalf("expected dead letter [3], got %v", dlq)
			}
			if skipCalls.Load() != 1 {
				t.Fatalf("expected SkipOnFailure called once, got %d", skipCalls.Load())
			}
			if onErrorCalls.Load() != 1 {
				t.Fatalf("expected skipped item reported to OnError once, got %d", onErrorCalls.Load())
			}
			if !errors.Is(lastErr, ErrRecordSkipped) {
				t.Fatalf("expected OnError to receive ErrRecordSkipped, got %v", lastErr)
			}
			if !strings.Contains(lastErr.Error(), "poison payload") {
				t.Fatalf("expected skipped error to preserve cause, got %v", lastErr)
			}
		})
	}
}

func TestPoller_SkipOnFailure_PerItemRollsBackDirtyWritesBeforeSkipTx(t *testing.T) {
	db := &FakeDB[int64]{}
	fetcher := &sliceFetcher{events: []orderEvent{{ID: 1}, {ID: 2}, {ID: 3}}}
	// ID=2 先写脏数据再失败，CommitPerItem 跳过时必须先回滚脏写，再在新事务里写死信并推进游标
	proc := &poisonProcessor{db: db, writeBeforeFailID: 2}

	p, err := New(db, fetcher, proc, Config[orderEvent, int64]{
		BatchSize:  3,
		CommitMode: CommitPerItem,
		TxManager:  db,
		SkipOnFailure: func(txCtx context.Context, rec Record[orderEvent, int64], _ error) bool {
			db.AppendDeadLetter(txCtx, rec.Data.ID)
			return true
		},
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	n, err := p.PollOnce(context.Background())
	if err != nil || n != 3 {
		t.Fatalf("expected 3 advanced records, got n=%d err=%v", n, err)
	}

	cursor, ids := db.Snapshot()
	if cursor != 3 {
		t.Fatalf("expected cursor=3, got %d", cursor)
	}
	// ID=2 的半成品写入已被回滚，不应出现在业务表中
	if !reflect.DeepEqual(ids, []int64{1, 3}) {
		t.Fatalf("dirty write from failed item 2 must be rolled back, got ids=%v", ids)
	}
	if dlq := db.DeadLetters(); !reflect.DeepEqual(dlq, []int64{2}) {
		t.Fatalf("expected dead letter [2], got %v", dlq)
	}
}

func TestPoller_SkipOnFailure_RollsBackDLQOnSaveConflict(t *testing.T) {
	db := &FakeDB[int64]{}
	store := &conflictOnceStore{FakeDB: db}
	fetcher := &sliceFetcher{events: []orderEvent{{ID: 1}}}
	proc := &poisonProcessor{db: db, poison: 1}

	var onErrorCalls atomic.Int32
	p, err := New(store, fetcher, proc, Config[orderEvent, int64]{
		BatchSize:  1,
		CommitMode: CommitPerItem,
		TxManager:  db,
		SkipOnFailure: func(txCtx context.Context, rec Record[orderEvent, int64], _ error) bool {
			db.AppendDeadLetter(txCtx, rec.Data.ID)
			return true
		},
		OnError: func(error) { onErrorCalls.Add(1) },
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	_, err = p.PollOnce(context.Background())
	if !errors.Is(err, ErrCursorConflict) {
		t.Fatalf("expected ErrCursorConflict, got %v", err)
	}
	if dlq := db.DeadLetters(); len(dlq) != 0 {
		t.Fatalf("DLQ write should roll back on CAS conflict, got %v", dlq)
	}
	if onErrorCalls.Load() != 0 {
		t.Fatalf("OnError should not be called when skip tx rolled back, got %d", onErrorCalls.Load())
	}
}

func TestPoller_SkipOnFailure_BatchRollbackSuppressesOnError(t *testing.T) {
	db := &FakeDB[int64]{}
	fetcher := &sliceFetcher{events: []orderEvent{{ID: 1}, {ID: 2}, {ID: 3}}}
	proc := ProcessorFunc[orderEvent](func(ctx context.Context, item orderEvent) error {
		switch item.ID {
		case 1:
			return errors.New("skippable error")
		case 2:
			return errors.New("fatal error")
		default:
			db.AppendBusinessRecord(ctx, item.ID)
			return nil
		}
	})

	var onErrorCalls atomic.Int32
	p, err := New(db, fetcher, proc, Config[orderEvent, int64]{
		BatchSize:  3,
		CommitMode: CommitPerBatch,
		TxManager:  db,
		SkipOnFailure: func(txCtx context.Context, rec Record[orderEvent, int64], _ error) bool {
			if rec.Data.ID == 1 {
				db.AppendDeadLetter(txCtx, rec.Data.ID)
				return true
			}
			return false
		},
		OnError: func(error) { onErrorCalls.Add(1) },
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	n, err := p.PollOnce(context.Background())
	if err == nil || n != 0 {
		t.Fatalf("expected batch failure with n=0, got n=%d err=%v", n, err)
	}
	if onErrorCalls.Load() != 0 {
		t.Fatalf("rolled-back batch must not report skipped items to OnError, got %d", onErrorCalls.Load())
	}
	if dlq := db.DeadLetters(); len(dlq) != 0 {
		t.Fatalf("rolled-back batch must roll back DLQ writes, got %v", dlq)
	}
}

func TestPoller_SkipOnFailure_NotCalledWhenContextCanceled(t *testing.T) {
	for _, tc := range []struct {
		name string
		mode CommitMode
	}{
		{"CommitPerItem", CommitPerItem},
		{"CommitPerBatch", CommitPerBatch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := &FakeDB[int64]{}
			fetcher := &sliceFetcher{events: []orderEvent{{ID: 1}, {ID: 2}, {ID: 3}}}
			ctx, cancel := context.WithCancel(context.Background())

			var processedCalls, skipCalls atomic.Int32
			proc := ProcessorFunc[orderEvent](func(_ context.Context, item orderEvent) error {
				processedCalls.Add(1)
				if item.ID == 1 {
					cancel()
					return ctx.Err()
				}
				return nil
			})

			p, err := New(db, fetcher, proc, Config[orderEvent, int64]{
				BatchSize:  3,
				CommitMode: tc.mode,
				TxManager:  db,
				SkipOnFailure: func(_ context.Context, _ Record[orderEvent, int64], _ error) bool {
					skipCalls.Add(1)
					return true
				},
			})
			if err != nil {
				t.Fatalf("New failed: %v", err)
			}

			_, err = p.PollOnce(ctx)
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("expected context.Canceled, got %v", err)
			}
			if skipCalls.Load() != 0 {
				t.Fatalf("SkipOnFailure must not be called when ctx is canceled, got %d", skipCalls.Load())
			}
			if processedCalls.Load() != 1 {
				t.Fatalf("should stop immediately on ctx cancel, got %d process calls", processedCalls.Load())
			}
			cursor, ids := db.Snapshot()
			if cursor != 0 || len(ids) != 0 {
				t.Fatalf("expected nothing committed on cancel, got cursor=%d ids=%v", cursor, ids)
			}
		})
	}
}

func TestPoller_SkipOnFailure_DeclinedStopsAtPoisonRecord(t *testing.T) {
	db := &FakeDB[int64]{}
	fetcher := &sliceFetcher{events: []orderEvent{{ID: 1}, {ID: 2}, {ID: 3}}}
	proc := &poisonProcessor{db: db, poison: 3}

	p, err := New(db, fetcher, proc, Config[orderEvent, int64]{
		BatchSize:     3,
		TxManager:     db,
		SkipOnFailure: func(_ context.Context, _ Record[orderEvent, int64], _ error) bool { return false },
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	n, err := p.PollOnce(context.Background())
	if err == nil {
		t.Fatal("expected error when skip is declined")
	}
	if n != 2 {
		t.Fatalf("expected 2 records committed before failure, got %d", n)
	}
	cursor, ids := db.Snapshot()
	if cursor != 2 || !reflect.DeepEqual(ids, []int64{1, 2}) {
		t.Fatalf("expected cursor=2 ids=[1 2], got cursor=%d ids=%v", cursor, ids)
	}
}

// ==================== 测试 8：Process panic 被 recover 为 *PanicError ====================

type panicProcessor struct {
	db   *FakeDB[int64]
	id   int64
	val  any
	once atomic.Bool
}

func (p *panicProcessor) Process(ctx context.Context, item orderEvent) error {
	if item.ID == p.id && p.once.CompareAndSwap(false, true) {
		if p.val != nil {
			panic(p.val)
		}
		panic("boom")
	}
	p.db.AppendBusinessRecord(ctx, item.ID)
	return nil
}

func TestPoller_ProcessPanicRecovered(t *testing.T) {
	sentinel := errors.New("root panic cause")

	for _, tc := range []struct {
		name             string
		mode             CommitMode
		panicVal         any
		wantCursorBefore int64
		wantIDsBefore    []int64
		wantRetryCount   int
	}{
		{"CommitPerItem_string", CommitPerItem, "boom", 1, []int64{1}, 2},
		{"CommitPerBatch_error", CommitPerBatch, sentinel, 0, []int64{}, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := &FakeDB[int64]{}
			fetcher := &sliceFetcher{events: []orderEvent{{ID: 1}, {ID: 2}, {ID: 3}}}
			proc := &panicProcessor{db: db, id: 2, val: tc.panicVal}

			p, err := New(db, fetcher, proc, Config[orderEvent, int64]{
				BatchSize:  3,
				CommitMode: tc.mode,
				TxManager:  db,
			})
			if err != nil {
				t.Fatalf("New failed: %v", err)
			}

			_, err = p.PollOnce(context.Background())
			if !errors.Is(err, ErrProcessorPanic) {
				t.Fatalf("expected ErrProcessorPanic, got %v", err)
			}
			var pe *PanicError
			if !errors.As(err, &pe) {
				t.Fatalf("expected *PanicError, got %T", err)
			}
			if len(pe.Stack) == 0 {
				t.Fatal("expected non-empty stack trace in PanicError")
			}
			if strings.Contains(pe.Error(), "goroutine ") {
				t.Fatalf("PanicError.Error() should stay concise without raw stack dump: %s", pe.Error())
			}
			if errVal, ok := tc.panicVal.(error); ok && !errors.Is(err, errVal) {
				t.Fatalf("PanicError should preserve wrapped panic error %v", errVal)
			}

			cursor, ids := db.Snapshot()
			if cursor != tc.wantCursorBefore || !reflect.DeepEqual(ids, tc.wantIDsBefore) {
				t.Fatalf("panic should not advance cursor past failed item, got cursor=%d ids=%v", cursor, ids)
			}

			// panic 只发生一次，重试后应正常推进
			n, err := p.PollOnce(context.Background())
			if err != nil || n != tc.wantRetryCount {
				t.Fatalf("expected retry to succeed with %d records, got n=%d err=%v", tc.wantRetryCount, n, err)
			}
			cursor, ids = db.Snapshot()
			if cursor != 3 || !reflect.DeepEqual(ids, []int64{1, 2, 3}) {
				t.Fatalf("expected cursor=3 ids=[1 2 3], got cursor=%d ids=%v", cursor, ids)
			}
		})
	}
}

func TestPoller_ProcessPanicCanBeSkipped(t *testing.T) {
	for _, tc := range []struct {
		name string
		mode CommitMode
	}{
		{"CommitPerItem", CommitPerItem},
		{"CommitPerBatch", CommitPerBatch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := &FakeDB[int64]{}
			fetcher := &sliceFetcher{events: []orderEvent{{ID: 1}, {ID: 2}}}
			proc := &panicProcessor{db: db, id: 1}

			p, err := New(db, fetcher, proc, Config[orderEvent, int64]{
				BatchSize:  2,
				CommitMode: tc.mode,
				TxManager:  db,
				SkipOnFailure: func(_ context.Context, _ Record[orderEvent, int64], err error) bool {
					return errors.Is(err, ErrProcessorPanic)
				},
			})
			if err != nil {
				t.Fatalf("New failed: %v", err)
			}

			n, err := p.PollOnce(context.Background())
			if err != nil || n != 2 {
				t.Fatalf("expected panic to be skipped, got n=%d err=%v", n, err)
			}
			cursor, ids := db.Snapshot()
			if cursor != 2 || !reflect.DeepEqual(ids, []int64{2}) {
				t.Fatalf("expected cursor=2 ids=[2], got cursor=%d ids=%v", cursor, ids)
			}
		})
	}
}

// ==================== 测试 9：Fetcher 超量返回被拦截 ====================

type overloadFetcher struct {
	n int
}

func (f overloadFetcher) Fetch(_ context.Context, _ int64, _ int) ([]Record[orderEvent, int64], error) {
	res := make([]Record[orderEvent, int64], 0, f.n)
	for i := 0; i < f.n; i++ {
		id := int64(i + 1)
		res = append(res, Record[orderEvent, int64]{Data: orderEvent{ID: id}, Cursor: id})
	}
	return res, nil
}

func TestPoller_RejectsOversizedBatch(t *testing.T) {
	db := &FakeDB[int64]{}
	proc := &faultInjectProcessor{db: db, failOnceID: -1}
	p, err := New(db, overloadFetcher{n: 5}, proc, Config[orderEvent, int64]{
		BatchSize: 3,
		TxManager: db,
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	_, err = p.PollOnce(context.Background())
	if !errors.Is(err, ErrBatchTooLarge) {
		t.Fatalf("expected ErrBatchTooLarge, got %v", err)
	}
	if _, ids := db.Snapshot(); len(ids) != 0 {
		t.Fatalf("expected nothing processed, got %v", ids)
	}
}

// ==================== 测试 10：Run 的取消语义与退避计算 ====================

func TestPoller_RunReturnsNilOnCancel(t *testing.T) {
	db := &FakeDB[int64]{}
	proc := &faultInjectProcessor{db: db, failOnceID: -1}
	p, err := New(db, &sliceFetcher{}, proc, Config[orderEvent, int64]{
		PollInterval: 5 * time.Millisecond,
		TxManager:    db,
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- p.Run(ctx) }()

	time.Sleep(20 * time.Millisecond)
	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run should return nil on cancel, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Run did not exit after cancel")
	}
}

func TestConflictBackoff_GrowsJittersAndCapsOverflow(t *testing.T) {
	base := 4 * time.Millisecond

	// 第 n 次冲突：实际退避落在 [base*2^(n-1)/2, base*2^(n-1))，
	// 首次冲突（n=1）绝不超过 base，避免一开始就翻倍。
	prevUpper := time.Duration(0)
	for attempt := uint(1); attempt <= 6; attempt++ {
		upper := base << (attempt - 1)
		if upper <= prevUpper {
			t.Fatalf("attempt %d should grow, upper=%v prev=%v", attempt, upper, prevUpper)
		}
		prevUpper = upper
		for i := 0; i < 200; i++ {
			got := conflictBackoff(attempt, base)
			if got < upper/2 || got >= upper {
				t.Fatalf("attempt %d: backoff %v out of [%v, %v)", attempt, got, upper/2, upper)
			}
		}
	}

	// 超过上限后封顶在 base<<6，不再继续增长
	for i := 0; i < 200; i++ {
		if got := conflictBackoff(50, base); got < (base<<6)/2 || got >= base<<6 {
			t.Fatalf("attempt 50 should be capped in [%v, %v), got %v", (base<<6)/2, base<<6, got)
		}
	}

	// 大 base 移位溢出时（包括移位多次本会绕回正数的情况）应封顶到 [MaxInt64/2, MaxInt64)
	hugeBase := time.Duration(math.MaxInt64 / 3)
	for attempt := uint(3); attempt <= 7; attempt++ {
		got := conflictBackoff(attempt, hugeBase)
		if got < time.Duration(math.MaxInt64)/2 || got <= 0 {
			t.Fatalf("attempt %d with hugeBase should cap without wraparound, got %v", attempt, got)
		}
	}
}

func TestErrorBackoff_GrowsAndRespectsMax(t *testing.T) {
	base := 10 * time.Millisecond
	maxB := 50 * time.Millisecond

	// 第 1 次错误：d = base，抖动后落在 [base/2, base)
	for i := 0; i < 200; i++ {
		got := errorBackoff(1, base, maxB)
		if got < base/2 || got >= base {
			t.Fatalf("attempt 1 should be in [%v, %v), got %v", base/2, base, got)
		}
	}

	// 第 2 次错误：d = 2*base
	for i := 0; i < 200; i++ {
		got := errorBackoff(2, base, maxB)
		if got < base || got >= 2*base {
			t.Fatalf("attempt 2 should be in [%v, %v), got %v", base, 2*base, got)
		}
	}

	// 超过上限后封顶在 maxB
	for i := 0; i < 200; i++ {
		got := errorBackoff(10, base, maxB)
		if got < maxB/2 || got >= maxB {
			t.Fatalf("attempt 10 should be capped in [%v, %v), got %v", maxB/2, maxB, got)
		}
	}
}

// ==================== 测试 11：构造校验、错误传播与默认 noopTxManager ====================

type errStore struct {
	loadErr error
}

func (s errStore) Load(context.Context) (int64, error)       { return 0, s.loadErr }
func (s errStore) Save(context.Context, *int64, int64) error { return nil }

type errFetcher struct {
	fetchErr error
}

func (f errFetcher) Fetch(context.Context, int64, int) ([]Record[orderEvent, int64], error) {
	return nil, f.fetchErr
}

func TestNew_ValidationAndDefaults(t *testing.T) {
	db := &FakeDB[int64]{}
	fetcher := &sliceFetcher{}
	proc := &faultInjectProcessor{db: db, failOnceID: -1}

	if _, err := New[orderEvent, int64](nil, fetcher, proc, Config[orderEvent, int64]{}); err == nil {
		t.Fatal("expected error for nil store")
	}
	if _, err := New[orderEvent, int64](db, nil, proc, Config[orderEvent, int64]{}); err == nil {
		t.Fatal("expected error for nil fetcher")
	}
	if _, err := New[orderEvent, int64](db, fetcher, nil, Config[orderEvent, int64]{}); err == nil {
		t.Fatal("expected error for nil processor")
	}
	if _, err := New(db, fetcher, proc, Config[orderEvent, int64]{CommitMode: CommitMode(99)}); err == nil {
		t.Fatal("expected error for invalid CommitMode")
	}
	if _, err := New(db, fetcher, proc, Config[orderEvent, int64]{PollTimeout: -time.Second}); err == nil {
		t.Fatal("expected error for negative PollTimeout")
	}
	if _, err := New(db, fetcher, proc, Config[orderEvent, int64]{FullBatchInterval: -time.Second}); err == nil {
		t.Fatal("expected error for negative FullBatchInterval")
	}

	p, err := New(db, fetcher, proc, Config[orderEvent, int64]{
		ErrorBackoff:    100 * time.Millisecond,
		MaxErrorBackoff: 10 * time.Millisecond, // 小于 ErrorBackoff 时应纠正为 ErrorBackoff
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	if p.cfg.BatchSize != 100 || p.cfg.PollInterval != time.Second || p.cfg.MaxErrorBackoff != 100*time.Millisecond {
		t.Fatalf("unexpected defaults: %+v", p.cfg)
	}

	// NewOrdered 应保留自定义 Less
	customCalled := false
	pOrd, err := NewOrdered(db, fetcher, proc, Config[orderEvent, int64]{
		Less: func(a, b int64) bool {
			customCalled = true
			return a < b
		},
	})
	if err != nil {
		t.Fatalf("NewOrdered failed: %v", err)
	}
	if err := pOrd.validateBatchCursors(1, []Record[orderEvent, int64]{{Cursor: 2}}); err != nil {
		t.Fatalf("validateBatchCursors failed: %v", err)
	}
	if !customCalled {
		t.Fatal("NewOrdered should preserve custom Less")
	}
}

func TestPoller_LoadFetchErrorsAndNoopTxManager(t *testing.T) {
	t.Run("load error propagates", func(t *testing.T) {
		want := errors.New("db down")
		p, err := New(errStore{loadErr: want}, &sliceFetcher{}, ProcessorFunc[orderEvent](func(context.Context, orderEvent) error {
			return nil
		}), Config[orderEvent, int64]{})
		if err != nil {
			t.Fatalf("New failed: %v", err)
		}
		if _, err := p.PollOnce(context.Background()); !errors.Is(err, want) {
			t.Fatalf("expected load error %v, got %v", want, err)
		}
	})

	t.Run("fetch error propagates", func(t *testing.T) {
		want := errors.New("query timeout")
		db := &FakeDB[int64]{}
		p, err := New(db, errFetcher{fetchErr: want}, ProcessorFunc[orderEvent](func(context.Context, orderEvent) error {
			return nil
		}), Config[orderEvent, int64]{})
		if err != nil {
			t.Fatalf("New failed: %v", err)
		}
		if _, err := p.PollOnce(context.Background()); !errors.Is(err, want) {
			t.Fatalf("expected fetch error %v, got %v", want, err)
		}
	})

	t.Run("works with default noopTxManager", func(t *testing.T) {
		db := &FakeDB[int64]{}
		fetcher := &sliceFetcher{events: []orderEvent{{ID: 1}, {ID: 2}}}
		proc := &faultInjectProcessor{db: db, failOnceID: -1}
		p, err := New(db, fetcher, proc, Config[orderEvent, int64]{BatchSize: 2})
		if err != nil {
			t.Fatalf("New failed: %v", err)
		}
		n, err := p.PollOnce(context.Background())
		if err != nil || n != 2 {
			t.Fatalf("expected 2 records with noopTxManager, got n=%d err=%v", n, err)
		}
		cursor, ids := db.Snapshot()
		if cursor != 2 || !reflect.DeepEqual(ids, []int64{1, 2}) {
			t.Fatalf("expected cursor=2 ids=[1 2], got cursor=%d ids=%v", cursor, ids)
		}
	})
}

// ==================== 测试 12：PollTimeout 限流与回调 panic 隔离 ====================

// blockingFetcher 永久阻塞直到 ctx 结束，模拟卡死的下游查询
type blockingFetcher struct{}

func (blockingFetcher) Fetch(ctx context.Context, _ int64, _ int) ([]Record[orderEvent, int64], error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestPoller_PollTimeout_BoundsStuckFetch(t *testing.T) {
	db := &FakeDB[int64]{}
	var skipCalls atomic.Int32

	p, err := New[orderEvent, int64](db, blockingFetcher{}, &faultInjectProcessor{db: db, failOnceID: -1}, Config[orderEvent, int64]{
		PollTimeout: 20 * time.Millisecond,
		TxManager:   db,
		SkipOnFailure: func(context.Context, Record[orderEvent, int64], error) bool {
			skipCalls.Add(1)
			return true
		},
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	start := time.Now()
	_, err = p.PollOnce(context.Background())
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded, got %v", err)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("PollOnce should be bounded by PollTimeout, took %v", elapsed)
	}
	if skipCalls.Load() != 0 {
		t.Fatalf("timeout must not be treated as poison, got %d skip calls", skipCalls.Load())
	}
}

func TestPoller_PollTimeout_DoesNotSkipStuckProcess(t *testing.T) {
	db := &FakeDB[int64]{}
	fetcher := &sliceFetcher{events: []orderEvent{{ID: 1}, {ID: 2}}}
	proc := ProcessorFunc[orderEvent](func(ctx context.Context, item orderEvent) error {
		if item.ID == 1 {
			<-ctx.Done()
			return ctx.Err()
		}
		db.AppendBusinessRecord(ctx, item.ID)
		return nil
	})

	var skipCalls atomic.Int32
	p, err := New(db, fetcher, proc, Config[orderEvent, int64]{
		BatchSize:   2,
		CommitMode:  CommitPerItem,
		TxManager:   db,
		PollTimeout: 20 * time.Millisecond,
		SkipOnFailure: func(context.Context, Record[orderEvent, int64], error) bool {
			skipCalls.Add(1)
			return true
		},
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	n, err := p.PollOnce(context.Background())
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded, got %v", err)
	}
	if n != 0 {
		t.Fatalf("expected no committed record on timeout, got %d", n)
	}
	if skipCalls.Load() != 0 {
		t.Fatalf("stuck Process must not be skipped as poison, got %d skip calls", skipCalls.Load())
	}
	cursor, ids := db.Snapshot()
	if cursor != 0 || len(ids) != 0 {
		t.Fatalf("expected nothing committed, got cursor=%d ids=%v", cursor, ids)
	}
}

func TestPoller_OnErrorCallbackPanicIsolated(t *testing.T) {
	db := &FakeDB[int64]{}
	fetcher := &sliceFetcher{events: []orderEvent{{ID: 1}}}
	proc := ProcessorFunc[orderEvent](func(context.Context, orderEvent) error {
		return errors.New("downstream down")
	})

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	var calls atomic.Int32
	p, err := New(db, fetcher, proc, Config[orderEvent, int64]{
		BatchSize:    1,
		PollInterval: time.Millisecond,
		ErrorBackoff: time.Millisecond,
		TxManager:    db,
		OnError: func(error) {
			if calls.Add(1) >= 2 {
				cancel()
			}
			panic("onerror boom")
		},
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	// 回调 panic 不应打崩轮询 goroutine：Run 应继续执行到第二次回调并正常返回
	if err := p.Run(ctx); err != nil {
		t.Fatalf("Run should survive panicking OnError, got %v", err)
	}
	if calls.Load() < 2 {
		t.Fatalf("expected OnError to be invoked at least twice after panic, got %d", calls.Load())
	}
	cursor, ids := db.Snapshot()
	if cursor != 0 || len(ids) != 0 {
		t.Fatalf("expected nothing committed, got cursor=%d ids=%v", cursor, ids)
	}
}

func TestPoller_OnConflictCallbackPanicFallsBackToOnError(t *testing.T) {
	db := &FakeDB[int64]{hasCursor: true, cursor: 10}
	store := &conflictOnceStore{FakeDB: db}
	fetcher := &sliceFetcher{events: []orderEvent{{ID: 11}}}
	proc := &faultInjectProcessor{db: db, failOnceID: -1}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	var fallback atomic.Int32
	var fallbackErr error
	p, err := New(store, fetcher, proc, Config[orderEvent, int64]{
		BatchSize:       1,
		PollInterval:    time.Millisecond,
		ConflictBackoff: time.Millisecond,
		CommitMode:      CommitPerItem,
		TxManager:       db,
		OnConflict:      func(error) { panic("conflict boom") },
		OnError: func(err error) {
			fallback.Add(1)
			fallbackErr = err
		},
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	go func() {
		ticker := time.NewTicker(2 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if cursor, _ := db.Snapshot(); cursor == 11 {
					cancel()
					return
				}
			}
		}
	}()

	if err := p.Run(ctx); err != nil {
		t.Fatalf("Run should survive panicking OnConflict, got %v", err)
	}
	if fallback.Load() != 1 {
		t.Fatalf("callback panic should be reported to OnError once, got %d", fallback.Load())
	}
	if !errors.Is(fallbackErr, ErrCallbackPanic) {
		t.Fatalf("expected ErrCallbackPanic, got %v", fallbackErr)
	}
	if errors.Is(fallbackErr, ErrProcessorPanic) {
		t.Fatalf("callback panic must not match ErrProcessorPanic: %v", fallbackErr)
	}
	var pe *PanicError
	if !errors.As(fallbackErr, &pe) || len(pe.Stack) == 0 {
		t.Fatalf("expected *PanicError with stack, got %v", fallbackErr)
	}
	cursor, ids := db.Snapshot()
	if cursor != 11 || !reflect.DeepEqual(ids, []int64{11}) {
		t.Fatalf("expected cursor=11 ids=[11], got cursor=%d ids=%v", cursor, ids)
	}
}

func TestPoller_SkipOnFailurePanicRollsBackAndReports(t *testing.T) {
	for _, tc := range []struct {
		name string
		mode CommitMode
	}{
		{"CommitPerItem", CommitPerItem},
		{"CommitPerBatch", CommitPerBatch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := &FakeDB[int64]{}
			fetcher := &sliceFetcher{events: []orderEvent{{ID: 1}, {ID: 2}}}
			proc := &poisonProcessor{db: db, poison: 1}

			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()

			var reported atomic.Int32
			p, err := New(db, fetcher, proc, Config[orderEvent, int64]{
				BatchSize:    2,
				ErrorBackoff: time.Millisecond,
				CommitMode:   tc.mode,
				TxManager:    db,
				SkipOnFailure: func(context.Context, Record[orderEvent, int64], error) bool {
					panic("skip boom")
				},
				OnError: func(error) {
					if reported.Add(1) >= 2 {
						cancel()
					}
				},
			})
			if err != nil {
				t.Fatalf("New failed: %v", err)
			}

			_, err = p.PollOnce(context.Background())
			if !errors.Is(err, ErrCallbackPanic) {
				t.Fatalf("expected callback panic to surface as ErrCallbackPanic, got %v", err)
			}
			if errors.Is(err, ErrProcessorPanic) {
				t.Fatalf("SkipOnFailure panic must not match ErrProcessorPanic: %v", err)
			}
			var pe *PanicError
			if !errors.As(err, &pe) || len(pe.Stack) == 0 {
				t.Fatalf("expected *PanicError with stack, got %v", err)
			}
			cursor, ids := db.Snapshot()
			if cursor != 0 || len(ids) != 0 {
				t.Fatalf("callback panic must roll back cursor and writes, got cursor=%d ids=%v", cursor, ids)
			}
			if dlq := db.DeadLetters(); len(dlq) != 0 {
				t.Fatalf("callback panic must not commit dead letters, got %v", dlq)
			}

			// 回调持续 panic 时 Run 也不应崩溃
			if err := p.Run(ctx); err != nil {
				t.Fatalf("Run should survive panicking SkipOnFailure, got %v", err)
			}
			if reported.Load() < 2 {
				t.Fatalf("expected callback panic to be reported at least twice, got %d", reported.Load())
			}
		})
	}
}

// ==================== 测试 13：回归测试（空事务、部分推进退避、重试事务、txCtx 取消） ====================

type countingTxManager struct {
	TxManager
	calls atomic.Int32
}

func (m *countingTxManager) WithinTx(ctx context.Context, fn func(txCtx context.Context) error) error {
	m.calls.Add(1)
	return m.TxManager.WithinTx(ctx, fn)
}

func TestPoller_PerItem_NoExtraTxWhenSkipOnFailureNil(t *testing.T) {
	db := &FakeDB[int64]{}
	txMgr := &countingTxManager{TxManager: db}
	wantErr := errors.New("downstream boom")

	p, err := New(db, &sliceFetcher{events: []orderEvent{{ID: 1}}}, ProcessorFunc[orderEvent](func(context.Context, orderEvent) error {
		return wantErr
	}), Config[orderEvent, int64]{
		BatchSize:  1,
		CommitMode: CommitPerItem,
		TxManager:  txMgr,
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	_, err = p.PollOnce(context.Background())
	if !errors.Is(err, wantErr) {
		t.Fatalf("expected %v, got %v", wantErr, err)
	}
	if got := txMgr.calls.Load(); got != 1 {
		t.Fatalf("expected exactly 1 WithinTx call when SkipOnFailure is nil, got %d", got)
	}
}

func TestPoller_Run_ResetsBackoffOnPartialProgress(t *testing.T) {
	db := &FakeDB[int64]{}
	events := make([]orderEvent, 8)
	for i := range events {
		events[i] = orderEvent{ID: int64(i + 1)}
	}

	// 每轮 PollOnce 消费 1 条成功、第 2 条失败（首次失败，下次成功），
	// 制造连续 7 轮「processed=1, err!=nil」的部分推进场景。
	var failedIDs sync.Map
	proc := ProcessorFunc[orderEvent](func(txCtx context.Context, item orderEvent) error {
		if item.ID >= 2 {
			if _, seen := failedIDs.LoadOrStore(item.ID, struct{}{}); !seen {
				return errors.New("transient item error")
			}
		}
		db.AppendBusinessRecord(txCtx, item.ID)
		return nil
	})

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	var errCount atomic.Int32
	p, err := New(db, &sliceFetcher{events: events}, proc, Config[orderEvent, int64]{
		BatchSize:       8,
		PollInterval:    time.Millisecond,
		ErrorBackoff:    10 * time.Millisecond,
		MaxErrorBackoff: time.Second, // 若未重置退避，7 次指数增长将耗时 ~600ms+
		CommitMode:      CommitPerItem,
		TxManager:       db,
		OnError:         func(error) { errCount.Add(1) },
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	go func() {
		ticker := time.NewTicker(2 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if cursor, _ := db.Snapshot(); cursor == 8 {
					cancel()
					return
				}
			}
		}
	}()

	start := time.Now()
	if err := p.Run(ctx); err != nil {
		t.Fatalf("Run failed: %v", err)
	}
	elapsed := time.Since(start)

	if got := errCount.Load(); got != 7 {
		t.Fatalf("expected 7 transient errors, got %d", got)
	}
	// 重置退避后 7 次退避均落在 [5ms, 10ms)，理论总耗时 < 70ms；
	// 未重置则指数退避至少需要 5+10+20+40+80+160+320 = 635ms。
	if elapsed > 300*time.Millisecond {
		t.Fatalf("backoff escalated despite partial progress: elapsed=%v", elapsed)
	}
	cursor, ids := db.Snapshot()
	if cursor != 8 || len(ids) != 8 {
		t.Fatalf("expected all 8 items processed, got cursor=%d ids=%v", cursor, ids)
	}
}

// retryingTxManager 模拟带内部重试的事务管理器（如序列化冲突自动重试）。
type retryingTxManager struct {
	inner     TxManager
	retryOnce atomic.Bool
}

func (m *retryingTxManager) WithinTx(ctx context.Context, fn func(txCtx context.Context) error) error {
	err := m.inner.WithinTx(ctx, fn)
	if err != nil && m.retryOnce.CompareAndSwap(false, true) {
		return m.inner.WithinTx(ctx, fn)
	}
	return err
}

func TestPoller_RetryingTxManager_ResetsClosureState(t *testing.T) {
	t.Run("CommitPerItem does not misclassify Save conflict as Process error", func(t *testing.T) {
		db := &FakeDB[int64]{}
		store := &conflictOnceStore{FakeDB: db}
		txMgr := &retryingTxManager{inner: db}

		var attempt atomic.Int32
		proc := ProcessorFunc[orderEvent](func(txCtx context.Context, item orderEvent) error {
			if attempt.Add(1) == 1 {
				return errors.New("first attempt process error")
			}
			db.AppendBusinessRecord(txCtx, item.ID)
			return nil
		})

		var skipCalls atomic.Int32
		p, err := New(store, &sliceFetcher{events: []orderEvent{{ID: 1}}}, proc, Config[orderEvent, int64]{
			BatchSize:  1,
			CommitMode: CommitPerItem,
			TxManager:  txMgr,
			SkipOnFailure: func(context.Context, Record[orderEvent, int64], error) bool {
				skipCalls.Add(1)
				return true
			},
		})
		if err != nil {
			t.Fatalf("New failed: %v", err)
		}

		// 第 1 次 fn: Process 失败（写 processErr）；第 2 次重试 fn: Process 成功但 Save 返回 ErrCursorConflict。
		// 必须返回 ErrCursorConflict 且不能触发 SkipOnFailure。
		_, err = p.PollOnce(context.Background())
		if !errors.Is(err, ErrCursorConflict) {
			t.Fatalf("expected ErrCursorConflict on retry attempt, got %v", err)
		}
		if skipCalls.Load() != 0 {
			t.Fatalf("stale processErr must not trigger SkipOnFailure, got %d skip calls", skipCalls.Load())
		}
	})

	t.Run("CommitPerBatch does not duplicate skipped OnError notifications", func(t *testing.T) {
		db := &FakeDB[int64]{}
		store := &conflictOnceStore{FakeDB: db} // 首次 Save 冲突触发 WithinTx 内部重试，第二次成功
		txMgr := &retryingTxManager{inner: db}

		proc := &poisonProcessor{db: db, poison: 1}
		var onErrorCalls atomic.Int32
		p, err := New(store, &sliceFetcher{events: []orderEvent{{ID: 1}, {ID: 2}}}, proc, Config[orderEvent, int64]{
			BatchSize:  2,
			CommitMode: CommitPerBatch,
			TxManager:  txMgr,
			SkipOnFailure: func(txCtx context.Context, rec Record[orderEvent, int64], _ error) bool {
				db.AppendDeadLetter(txCtx, rec.Data.ID)
				return true
			},
			OnError: func(err error) {
				if !errors.Is(err, ErrRecordSkipped) {
					t.Errorf("expected ErrRecordSkipped, got %v", err)
				}
				onErrorCalls.Add(1)
			},
		})
		if err != nil {
			t.Fatalf("New failed: %v", err)
		}

		n, err := p.PollOnce(context.Background())
		if err != nil || n != 2 {
			t.Fatalf("expected 2 records committed on retry, got n=%d err=%v", n, err)
		}
		if got := onErrorCalls.Load(); got != 1 {
			t.Fatalf("expected OnError called once after retry commit, got %d", got)
		}
		if dlq := db.DeadLetters(); !reflect.DeepEqual(dlq, []int64{1}) {
			t.Fatalf("expected single dead letter [1], got %v", dlq)
		}
	})
}

// txTimeoutManager 模拟事务管理器为单个事务附加更短的独立超时。
type txTimeoutManager struct {
	inner   TxManager
	timeout time.Duration
}

func (m *txTimeoutManager) WithinTx(ctx context.Context, fn func(txCtx context.Context) error) error {
	return m.inner.WithinTx(ctx, func(txCtx context.Context) error {
		tCtx, cancel := context.WithTimeout(txCtx, m.timeout)
		defer cancel()
		return fn(tCtx)
	})
}

func TestPoller_TxCtxCanceledDoesNotSkip(t *testing.T) {
	for _, tc := range []struct {
		name string
		mode CommitMode
	}{
		{"CommitPerItem", CommitPerItem},
		{"CommitPerBatch", CommitPerBatch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := &FakeDB[int64]{}
			txMgr := &txTimeoutManager{inner: db, timeout: 15 * time.Millisecond}
			proc := ProcessorFunc[orderEvent](func(txCtx context.Context, _ orderEvent) error {
				<-txCtx.Done()
				return txCtx.Err()
			})

			var skipCalls atomic.Int32
			p, err := New(db, &sliceFetcher{events: []orderEvent{{ID: 1}}}, proc, Config[orderEvent, int64]{
				BatchSize:  1,
				CommitMode: tc.mode,
				TxManager:  txMgr,
				SkipOnFailure: func(context.Context, Record[orderEvent, int64], error) bool {
					skipCalls.Add(1)
					return true
				},
			})
			if err != nil {
				t.Fatalf("New failed: %v", err)
			}

			_, err = p.PollOnce(context.Background())
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("expected context.DeadlineExceeded, got %v", err)
			}
			if skipCalls.Load() != 0 {
				t.Fatalf("txCtx timeout must not trigger SkipOnFailure, got %d calls", skipCalls.Load())
			}
		})
	}
}

// cancelSecondTxManager 在第 1 次事务正常运行，第 2 次事务传入已取消的 txCtx，
// 模拟跳过事务开启时 txCtx 已过期/被取消的场景。
type cancelSecondTxManager struct {
	inner TxManager
	calls atomic.Int32
}

func (m *cancelSecondTxManager) WithinTx(ctx context.Context, fn func(txCtx context.Context) error) error {
	n := m.calls.Add(1)
	if n == 2 {
		canceledCtx, cancel := context.WithCancel(ctx)
		cancel()
		return fn(canceledCtx)
	}
	return m.inner.WithinTx(ctx, fn)
}

func TestPoller_PerItem_SkipTxCanceledBeforeCallbackDoesNotSkip(t *testing.T) {
	db := &FakeDB[int64]{}
	txMgr := &cancelSecondTxManager{inner: db}
	proc := &poisonProcessor{db: db, poison: 1}

	var skipCalls atomic.Int32
	p, err := New(db, &sliceFetcher{events: []orderEvent{{ID: 1}}}, proc, Config[orderEvent, int64]{
		BatchSize:  1,
		CommitMode: CommitPerItem,
		TxManager:  txMgr,
		SkipOnFailure: func(context.Context, Record[orderEvent, int64], error) bool {
			skipCalls.Add(1)
			return true
		},
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	_, err = p.PollOnce(context.Background())
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled from canceled skip tx, got %v", err)
	}
	if skipCalls.Load() != 0 {
		t.Fatalf("SkipOnFailure must not be called when skip txCtx is already canceled, got %d calls", skipCalls.Load())
	}
	cursor, ids := db.Snapshot()
	if cursor != 0 || len(ids) != 0 {
		t.Fatalf("expected cursor=0 ids=[], got cursor=%d ids=%v", cursor, ids)
	}
}

// retryBeginFailTxManager 模拟第 1 次执行 fn 失败后，内部重试在 BeginTx 阶段失败（不再进入 fn）。
type retryBeginFailTxManager struct {
	inner    TxManager
	beginErr error
}

func (m *retryBeginFailTxManager) WithinTx(ctx context.Context, fn func(txCtx context.Context) error) error {
	if err := m.inner.WithinTx(ctx, fn); err != nil {
		return m.beginErr
	}
	return nil
}

func TestPoller_RetryingTxManager_BeginTxFailAfterProcessErrorDoesNotSkip(t *testing.T) {
	db := &FakeDB[int64]{}
	beginErr := errors.New("begin tx failed on retry")
	txMgr := &retryBeginFailTxManager{inner: db, beginErr: beginErr}
	proc := &poisonProcessor{db: db, poison: 1}

	var skipCalls atomic.Int32
	p, err := New(db, &sliceFetcher{events: []orderEvent{{ID: 1}}}, proc, Config[orderEvent, int64]{
		BatchSize:  1,
		CommitMode: CommitPerItem,
		TxManager:  txMgr,
		SkipOnFailure: func(context.Context, Record[orderEvent, int64], error) bool {
			skipCalls.Add(1)
			return true
		},
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	_, err = p.PollOnce(context.Background())
	if !errors.Is(err, beginErr) {
		t.Fatalf("expected beginErr %v, got %v", beginErr, err)
	}
	if skipCalls.Load() != 0 {
		t.Fatalf("stale processErr must not trigger SkipOnFailure when WithinTx returns unrelated error, got %d calls", skipCalls.Load())
	}
}

func TestPoller_ErrorMessagesIncludeCursor(t *testing.T) {
	for _, tc := range []struct {
		name string
		mode CommitMode
	}{
		{"CommitPerItem", CommitPerItem},
		{"CommitPerBatch", CommitPerBatch},
	} {
		t.Run(tc.name+"/process error", func(t *testing.T) {
			db := &FakeDB[int64]{}
			p, err := New(db, &sliceFetcher{events: []orderEvent{{ID: 42}}}, &poisonProcessor{db: db, poison: 42}, Config[orderEvent, int64]{
				BatchSize:  1,
				CommitMode: tc.mode,
				TxManager:  db,
			})
			if err != nil {
				t.Fatalf("New failed: %v", err)
			}
			_, err = p.PollOnce(context.Background())
			if err == nil || !strings.Contains(err.Error(), "cursor=42") {
				t.Fatalf("expected process error to include cursor=42, got %v", err)
			}
		})

		t.Run(tc.name+"/save error", func(t *testing.T) {
			db := &FakeDB[int64]{}
			store := &conflictOnceStore{FakeDB: db}
			p, err := New(store, &sliceFetcher{events: []orderEvent{{ID: 77}}}, &faultInjectProcessor{db: db, failOnceID: -1}, Config[orderEvent, int64]{
				BatchSize:  1,
				CommitMode: tc.mode,
				TxManager:  db,
			})
			if err != nil {
				t.Fatalf("New failed: %v", err)
			}
			_, err = p.PollOnce(context.Background())
			if err == nil || !strings.Contains(err.Error(), "cursor=77") {
				t.Fatalf("expected save error to include cursor=77, got %v", err)
			}
		})

		t.Run(tc.name+"/skipped error", func(t *testing.T) {
			db := &FakeDB[int64]{}
			var reported error
			p, err := New(db, &sliceFetcher{events: []orderEvent{{ID: 99}}}, &poisonProcessor{db: db, poison: 99}, Config[orderEvent, int64]{
				BatchSize:     1,
				CommitMode:    tc.mode,
				TxManager:     db,
				SkipOnFailure: func(context.Context, Record[orderEvent, int64], error) bool { return true },
				OnError:       func(err error) { reported = err },
			})
			if err != nil {
				t.Fatalf("New failed: %v", err)
			}
			if _, err := p.PollOnce(context.Background()); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if reported == nil || !errors.Is(reported, ErrRecordSkipped) || !strings.Contains(reported.Error(), "cursor=99") {
				t.Fatalf("expected ErrRecordSkipped with cursor=99, got %v", reported)
			}
		})
	}
}

func TestPoller_Run_FullBatchIntervalThrottles(t *testing.T) {
	t.Run("sleeps between full batches", func(t *testing.T) {
		db := &FakeDB[int64]{}
		events := []orderEvent{{ID: 1}, {ID: 2}, {ID: 3}, {ID: 4}}
		proc := &faultInjectProcessor{db: db, failOnceID: -1}

		p, err := New(db, &sliceFetcher{events: events}, proc, Config[orderEvent, int64]{
			BatchSize:         2,
			PollInterval:      time.Second,
			FullBatchInterval: 30 * time.Millisecond,
			TxManager:         db,
		})
		if err != nil {
			t.Fatalf("New failed: %v", err)
		}

		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()

		go func() {
			ticker := time.NewTicker(2 * time.Millisecond)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					if cursor, _ := db.Snapshot(); cursor == 4 {
						cancel()
						return
					}
				}
			}
		}()

		start := time.Now()
		if err := p.Run(ctx); err != nil {
			t.Fatalf("Run failed: %v", err)
		}
		elapsed := time.Since(start)
		// 两批满批之间至少经过 1 次 30ms 的 FullBatchInterval 节流
		if elapsed < 25*time.Millisecond {
			t.Fatalf("expected FullBatchInterval throttle (>=25ms), took %v", elapsed)
		}
		cursor, ids := db.Snapshot()
		if cursor != 4 || !reflect.DeepEqual(ids, []int64{1, 2, 3, 4}) {
			t.Fatalf("expected cursor=4 ids=[1 2 3 4], got cursor=%d ids=%v", cursor, ids)
		}
	})

	t.Run("exits promptly when canceled during FullBatchInterval", func(t *testing.T) {
		db := &FakeDB[int64]{}
		events := []orderEvent{{ID: 1}, {ID: 2}, {ID: 3}, {ID: 4}}
		proc := &faultInjectProcessor{db: db, failOnceID: -1}

		p, err := New(db, &sliceFetcher{events: events}, proc, Config[orderEvent, int64]{
			BatchSize:         2,
			PollInterval:      time.Second,
			FullBatchInterval: 5 * time.Second,
			TxManager:         db,
		})
		if err != nil {
			t.Fatalf("New failed: %v", err)
		}

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		go func() {
			ticker := time.NewTicker(2 * time.Millisecond)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					if cursor, _ := db.Snapshot(); cursor == 2 {
						cancel()
						return
					}
				}
			}
		}()

		start := time.Now()
		if err := p.Run(ctx); err != nil {
			t.Fatalf("Run should return nil on cancel, got %v", err)
		}
		if elapsed := time.Since(start); elapsed > time.Second {
			t.Fatalf("Run did not exit promptly during FullBatchInterval sleep: %v", elapsed)
		}
	})
}
