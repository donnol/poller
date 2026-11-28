package poller

import (
	"context"
	"testing"
)

// BenchmarkPollOnce 对比两种提交粒度在单批 100 条时的吞吐与分配。
// CommitPerItem 每条开启一个事务，CommitPerBatch 整批一个事务，
// 预期后者吞吐更高、分配更少（在真实存储上差距会更明显）。
func BenchmarkPollOnce(b *testing.B) {
	const batch = 100
	events := make([]orderEvent, batch)
	for i := range events {
		events[i] = orderEvent{ID: int64(i + 1)}
	}

	run := func(b *testing.B, mode CommitMode) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			db := &FakeDB[int64]{}
			p, err := New(db, &sliceFetcher{events: events}, &faultInjectProcessor{db: db, failOnceID: -1}, Config[orderEvent, int64]{
				BatchSize:  batch,
				CommitMode: mode,
				TxManager:  db,
			})
			if err != nil {
				b.Fatal(err)
			}
			if _, err := p.PollOnce(context.Background()); err != nil {
				b.Fatal(err)
			}
		}
	}

	b.Run("CommitPerItem", func(b *testing.B) { run(b, CommitPerItem) })
	b.Run("CommitPerBatch", func(b *testing.B) { run(b, CommitPerBatch) })
}
