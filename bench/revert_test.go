package bench

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	docapp "github.com/osvaldoandrade/ledgerdb/internal/app/doc"
	maintenanceapp "github.com/osvaldoandrade/ledgerdb/internal/app/maintenance"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo"
	"github.com/osvaldoandrade/ledgerdb/pkg/ledgerdbsdk"
)

// The stream BenchmarkRevert reverts on: one document written revertStream
// times (a put, then patches), compacted by one snapshot, then patched
// revertTail times more. Its history is long and its last snapshot is
// near: a read that stops at the snapshot touches a handful of
// transactions, and one that does not touches them all.
const (
	revertDocID  = "doc-revert"
	revertStream = 800
	revertTail   = 5
)

// revertRepo returns the packed fixture of the stream BenchmarkRevert
// reverts on, in the sharded layout, built once (packedFixture): the
// document use cases and the snapshot of process write it, with relaxed
// durability, as one commit per transaction, the snapshot included. It
// must only be read: BenchmarkRevert works on a copy.
//
// Errors: tb.Fatalf when a write fails, or the snapshot did not compact the
// one stream.
//
// Time: O(n·w) | Space: O(1) when it is built, where n is revertStream and
// w the cost of one relaxed patch; see packedFixture otherwise.
func revertRepo(tb testing.TB) string {
	tb.Helper()
	const layout = domain.StreamLayoutSharded
	key := fmt.Sprintf("revert-%s-%d", layout, revertStream)
	return packedFixture(tb, key, ledgerdbsdk.StreamLayoutSharded, revertStream+1+revertTail, func(seed string) {
		ctx := context.Background()
		repo := process.Repo(seed, gitrepo.StoreOptions{Durability: domain.DurabilityRelaxed})
		patch := repo.PatchService(layout, domain.HistoryModeAppend)
		patches := func(from, to int) {
			for j := from; j < to; j++ {
				if _, err := patch.Patch(ctx, benchCollection, revertDocID, patchOps(j)); err != nil {
					tb.Fatalf("seed patch %d: %v", j, err)
				}
			}
		}
		if _, err := repo.PutService(layout, domain.HistoryModeAppend).Put(ctx, benchCollection, revertDocID, samplePayload(0)); err != nil {
			tb.Fatalf("seed put: %v", err)
		}
		patches(1, revertStream)
		res, err := newSnapshotService(seed, domain.HistoryModeAppend).Snapshot(ctx, maintenanceapp.SnapshotOptions{Threshold: 1})
		if err != nil || res.Snapshotted != 1 {
			tb.Fatalf("snapshot the stream: %+v, %v", res, err)
		}
		patches(revertStream, revertStream+revertTail)
	})
}

// BenchmarkRevert times `doc revert` to an earlier transaction of a long
// stream with a recent snapshot (revertRepo): 800 transactions, a snapshot,
// five patches, and the revert goes back to the third newest, named by its
// id (by=tx-id) or by its hash (by=tx-hash). The use case finds the
// transaction and rebuilds the document it left from the snapshot, a few
// transactions away, so it reads a handful of transactions however long
// the history is; a revert that read the stream from its first transaction
// read 800 more here, and no benchmark of short streams saw it.
//
// The allocations are the figure to read first: they follow the
// transactions read, exactly. A revert allocates about 15,400 times here,
// and about 90,000 when it reads the whole stream (measured on this stream
// built without its snapshot). What remains of the 15,400 grows with the
// history too, by about 16 allocations per transaction of the stream: the
// put a revert ends with appends a file to the stream's tx directory, whose
// tree, one entry per transaction, is written again whole.
//
// Each sub-benchmark reverts on its own copy of the fixture, through the
// revert use case of process, as the CLI and the SDK build it; every revert
// appends one transaction, so the gate pins the iteration count
// (bench/gate.conf, 10 iterations, which leave the copy below the 24 packs
// that would make a write merge them). It reports the median latency of the
// reverts (p50-ms).
func BenchmarkRevert(b *testing.B) {
	const layout = domain.StreamLayoutSharded
	for _, by := range []string{"tx-id", "tx-hash"} {
		b.Run("by="+by, func(b *testing.B) {
			ctx := context.Background()
			repoPath := filepath.Join(b.TempDir(), "repo")
			if err := os.CopyFS(repoPath, os.DirFS(revertRepo(b))); err != nil {
				b.Fatalf("copy the fixture: %v", err)
			}
			repo := process.Repo(repoPath, gitrepo.StoreOptions{Durability: domain.DurabilityRelaxed})
			log, err := repo.LogService(layout).Log(ctx, benchCollection, revertDocID)
			if err != nil || len(log) != revertStream+1+revertTail {
				b.Fatalf("the stream has %d transactions, want %d: %v", len(log), revertStream+1+revertTail, err)
			}
			target := docapp.RevertOptions{TxID: log[2].TxID}
			if by == "tx-hash" {
				target = docapp.RevertOptions{TxHash: log[2].TxHash}
			}
			revert := repo.RevertService(layout, domain.HistoryModeAppend)

			lat := newLatency(b.N)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				lat.time(func() {
					if _, err := revert.Revert(ctx, benchCollection, revertDocID, target); err != nil {
						b.Fatalf("revert: %v", err)
					}
				})
			}
			b.StopTimer()
			lat.report(b)
		})
	}
}
