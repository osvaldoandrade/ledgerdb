package chain_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/jsonpatch"
)

// BenchmarkRehydrate shows that the cost of reading a document is bounded by
// the distance to its newest snapshot: a 1000-patch stream with a snapshot at
// position 990 walks and loads 11 transactions (the snapshot and the 10
// patches after it) instead of 1001, and applies 10 patches instead of 1000.
//
// The timed loop builds the source (sourceFor), loads the chain lazily and
// rehydrates it with the production patcher; blobs-read/op and
// txs-replayed/op report the blobs walked and the entries loaded by the last
// iteration. bench/gate.conf compares it, by name, with the same benchmark
// on main, so its names, the stream it builds and the timed work stay as
// they are.
func BenchmarkRehydrate(b *testing.B) {
	for _, tc := range []struct {
		name       string
		snapshotAt int // -1: no snapshot
	}{
		{"patches=1000/no-snapshot", -1},
		{"patches=1000/snapshot-at=990", 990},
	} {
		b.Run(tc.name, func(b *testing.B) {
			s := buildPatchStream(b, 1000, tc.snapshotAt)
			ctx := context.Background()
			b.ReportAllocs()
			b.ResetTimer()
			var visits, replayed int
			for i := 0; i < b.N; i++ {
				src := sourceFor(s)
				entries, err := chain.Load(ctx, src, streamTestPath, dec, chain.LoadOptions{})
				if err != nil {
					b.Fatalf("Load: %v", err)
				}
				if _, err := chain.Rehydrate(ctx, entries, jsonpatch.Patcher{}); err != nil {
					b.Fatalf("Rehydrate: %v", err)
				}
				visits, replayed = src.visits, len(entries)
			}
			b.ReportMetric(float64(visits), "blobs-read/op")
			b.ReportMetric(float64(replayed), "txs-replayed/op")
		})
	}
}

// buildPatchStream writes a PUT followed by n patches, replacing patch number
// snapshotAt (1-based) by a MERGE snapshot when snapshotAt > 0. It fails tb
// when a transaction does not encode.
//
// Time: O(n) | Space: O(n), where n is the number of patches.
func buildPatchStream(tb testing.TB, n, snapshotAt int) *testStream {
	s := newTestStream(tb)
	s.put(`{"n":0,"title":"benchmark document","tags":["a","b","c"]}`)
	for i := 1; i <= n; i++ {
		if i == snapshotAt {
			s.snapshot(fmt.Sprintf(`{"n":%d,"title":"benchmark document","tags":["a","b","c"]}`, i))
			continue
		}
		s.patch(fmt.Sprintf(`[{"op":"replace","path":"/n","value":%d}]`, i))
	}
	return s
}
