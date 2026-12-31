package doc

import (
	"context"
	"fmt"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/testutil/memstore"
)

// BenchmarkGetFallback measures `doc get` when the state snapshot is missing
// and the document must be rebuilt from its stream: 1000 patches without a
// snapshot replay the whole history, while a `maintenance snapshot` at patch
// 990 bounds the read to the 10 txs after it (plus the snapshot).
//
// The timed loop is the use case over a memstore.Store, walk and replay
// included; blobs-read/op reports how many tx files the last read visited
// (1001 and 11). bench/gate.conf compares it, by name, with the same benchmark on main,
// so its names, the stream it builds and the timed work stay as they are;
// BenchmarkGetFallbackGit in internal/infra/gitrepo measures the same read
// through the git store.
func BenchmarkGetFallback(b *testing.B) {
	for _, tc := range []struct {
		name       string
		snapshotAt int
	}{
		{"patches=1000/no-snapshot", 0},
		{"patches=1000/snapshot-at=990", 990},
	} {
		b.Run(tc.name, func(b *testing.B) {
			store := memstore.New()
			w := memstore.NewWriter(b, store, "doc")
			w.Put(`{"n":0,"title":"benchmark document"}`)
			for i := 1; i <= 1000; i++ {
				if i == tc.snapshotAt {
					w.Snapshot(fmt.Sprintf(`{"n":%d,"title":"benchmark document"}`, i))
					continue
				}
				w.Patch(fmt.Sprintf(`[{"op":"replace","path":"/n","value":%d}]`, i))
			}
			service := newGet(store)
			ctx := context.Background()

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				store.WalkVisits = 0
				if _, err := service.Get(ctx, "users", "doc"); err != nil {
					b.Fatalf("Get: %v", err)
				}
			}
			b.ReportMetric(float64(store.WalkVisits), "blobs-read/op")
		})
	}
}
