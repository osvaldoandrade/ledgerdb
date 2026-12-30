package gitrepo

import (
	"context"
	"fmt"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/objstore"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/hash"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/txv3"
)

// compactionBenchWrite returns the first put of document n of the
// collection bench, as the put service builds it in the sharded layout: the
// transaction in the stream of the document, the same bytes as its state
// entry, and the requirement that the stream does not exist yet. The body
// is a JSON object of about 1 KiB.
//
// Errors: tb.Fatalf when the transaction does not encode.
//
// Time: O(x) | Space: O(x), where x is the size of the encoded transaction.
func compactionBenchWrite(tb testing.TB, n int) chain.TxWrite {
	tb.Helper()
	tx := domain.Transaction{
		TxID: fmt.Sprintf("01HCOMPACT%08d", n), Timestamp: int64(n + 1), Collection: "bench",
		DocID: fmt.Sprintf("doc-%d", n), Op: domain.TxOpPut,
		Snapshot: []byte(`{"content":"` + strings.Repeat("lorem ipsum dolor sit amet ", 38) + `"}`),
	}
	encoded, err := txv3.Encoder{}.Encode(tx)
	if err != nil {
		tb.Fatalf("encode transaction %d: %v", n, err)
	}
	sum := hash.SHA256{}.SumHex(encoded)
	return chain.TxWrite{
		StreamPath: domain.StreamPath(domain.StreamLayoutSharded, tx.Collection, tx.DocID),
		TxBytes:    encoded, TxHash: sum, Tx: tx,
		ExpectedStreamHead: chain.ExpectNoStream,
		StatePath:          domain.StatePath(domain.StreamLayoutSharded, tx.Collection, tx.DocID),
		StateTxBytes:       encoded, StateTxHash: sum, StateTx: tx,
	}
}

// BenchmarkPutTxCompaction times the write that triggers a pack compaction:
// the put that leaves a repository with objstore.CompactTriggerPacks packs
// (24), and so merges them all into one and deletes them before it returns,
// as every write of a one-shot process does when the compaction is due
// (a resident process hands the merge to a goroutine instead). It is what
// one write in 24 costs a CLI client; BenchmarkPutTxDurability times the
// other 23, and objstore.BenchmarkMergePacks the merge without the write
// and the deletions.
//
// The sub-benchmarks are the durability of that write: relaxed, where
// neither the write nor the merge flushes, and full, where the write
// flushes as BenchmarkPutTxDurability's does and the merge flushes what the
// code makes a merge flush. The benchmark times the code as it is, and
// counts no flush.
//
// Every iteration starts from a fixture built the same way, with the timer
// stopped: a new repository of a runtime of its own, in which 23 relaxed
// puts of 23 documents left 23 packs and no merge ran. The benchmark fails
// if the repository does not hold exactly 23 packs before the timed put, or
// more than one after it: it would be timing something else. It reports the
// median and the 90th percentile of the timed puts (p50-ms, p90-ms)
// besides the mean, and their allocations, which include the merge's.
// bench/gate.conf runs it (10x): the performance gate compares it with the
// base.
func BenchmarkPutTxCompaction(b *testing.B) {
	const before = objstore.CompactTriggerPacks - 1
	for _, mode := range []domain.Durability{domain.DurabilityRelaxed, domain.DurabilityFull} {
		b.Run(string(mode), func(b *testing.B) {
			ctx := context.Background()
			dir := b.TempDir()
			writes := make([]chain.TxWrite, before+1)
			for n := range writes {
				writes[n] = compactionBenchWrite(b, n)
			}
			packs := func(repo string) int {
				names, err := filepath.Glob(filepath.Join(repo, "objects", "pack", "pack-*.pack"))
				if err != nil {
					b.Fatalf("list packs: %v", err)
				}
				return len(names)
			}
			latencies := make([]time.Duration, b.N)
			b.ReportAllocs()
			b.ResetTimer()
			for i := range latencies {
				b.StopTimer()
				rt := NewRuntime()
				repo := filepath.Join(dir, fmt.Sprintf("repo-%d", i))
				seed := rt.NewStore(repo, StoreOptions{Durability: domain.DurabilityRelaxed})
				if err := seed.Init(ctx); err != nil {
					b.Fatalf("Init: %v", err)
				}
				for _, write := range writes[:before] {
					if _, err := seed.PutTx(ctx, write); err != nil {
						b.Fatalf("seed PutTx: %v", err)
					}
				}
				if n := packs(repo); n != before {
					b.Fatalf("the fixture holds %d packs, want %d", n, before)
				}
				store := rt.NewStore(repo, StoreOptions{Durability: mode})
				b.StartTimer()

				start := time.Now()
				_, err := store.PutTx(ctx, writes[before])
				latencies[i] = time.Since(start)

				b.StopTimer()
				if err != nil {
					b.Fatalf("PutTx: %v", err)
				}
				if n := packs(repo); n != 1 {
					b.Fatalf("%d packs after the put that makes %d, want the one merged pack", n, before+1)
				}
				rt.Close()
				b.StartTimer()
			}
			b.StopTimer()
			sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
			at := func(q float64) float64 {
				return float64(latencies[int(q*float64(len(latencies)-1))].Microseconds()) / 1000
			}
			b.ReportMetric(at(0.5), "p50-ms")
			b.ReportMetric(at(0.9), "p90-ms")
		})
	}
}
