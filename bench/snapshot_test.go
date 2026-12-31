package bench

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"

	maintenanceapp "github.com/osvaldoandrade/ledgerdb/internal/app/maintenance"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo"
	"github.com/osvaldoandrade/ledgerdb/pkg/ledgerdbsdk"
)

// snapshotDocID is the single document each iteration patches to build a
// long chain that `maintenance snapshot` can then compact.
const snapshotDocID = "doc-snapshot"

// BenchmarkSnapshotCompaction measures end-to-end snapshot compaction across
// varying patch-chain depths. Each subtest pre-populates a fresh repo with a
// single doc patched depth times and then times the maintenance snapshot
// service. Seeding and the snapshot write use relaxed durability, so the
// benchmark times the chain walk and the snapshot, not device flushes. It
// reports the median latency of the snapshots (p50-ms); the performance
// gate compares depth=5 and depth=50 (bench/gate.conf), and depth=500 is
// for local runs.
//
// The SDK has no snapshot call, so the benchmark runs the use case of
// `ledgerdb maintenance snapshot` itself (newSnapshotService), and writes
// the stream through the same process, with the document use cases of the
// shared composition root. The benchmark answers issue #27, which asked for
// the varying chain depths.
//
// Why the stream is not written through an SDK client: the SDK merges packs
// on a background goroutine, so the packs the snapshot found, and whether a
// merge was still running beside it, depended on a race (the 47th of the
// 51 writes of depth=50 schedules its second merge). The writes of process
// merge inline, so every iteration, and each side of a comparison, starts
// from the same packs: 6 for depth=5 (no merge) and 5 for depth=50 (the
// merges at 24 packs leave one pack of 47 writes and four more), which the
// benchmark checks. depth=500 is checked against its own first iteration
// only: which packs a later merge takes there depends on a few bytes of
// their sizes.
func BenchmarkSnapshotCompaction(b *testing.B) {
	for _, tc := range []struct{ depth, packs int }{{5, 6}, {50, 5}, {500, 0}} {
		b.Run(fmt.Sprintf("depth=%d", tc.depth), func(b *testing.B) {
			ctx := context.Background()
			lat := newLatency(b.N)
			want := tc.packs
			b.ReportAllocs()

			for i := 0; i < b.N; i++ {
				b.StopTimer()
				repoPath := b.TempDir()
				initRepo(b, repoPath, ledgerdbsdk.StreamLayoutFlat, ledgerdbsdk.HistoryModeAppend)
				repo := process.Repo(repoPath, gitrepo.StoreOptions{Durability: domain.DurabilityRelaxed})
				put := repo.PutService(domain.StreamLayoutFlat, domain.HistoryModeAppend)
				patch := repo.PatchService(domain.StreamLayoutFlat, domain.HistoryModeAppend)
				if _, err := put.Put(ctx, benchCollection, snapshotDocID, samplePayload(0)); err != nil {
					b.Fatalf("seed put: %v", err)
				}
				for j := 1; j <= tc.depth; j++ {
					if _, err := patch.Patch(ctx, benchCollection, snapshotDocID, patchOps(j)); err != nil {
						b.Fatalf("seed patch %d: %v", j, err)
					}
				}
				packs, err := filepath.Glob(filepath.Join(repoPath, "objects", "pack", "pack-*.pack"))
				if err != nil {
					b.Fatalf("list packs: %v", err)
				}
				if want == 0 {
					want = len(packs)
				}
				if len(packs) != want {
					b.Fatalf("iteration %d starts from %d packs, want %d: the fixture is not what the others measured", i, len(packs), want)
				}

				svc := newSnapshotService(repoPath, domain.HistoryModeAppend)
				// A dry run reads the chain first, so the timed snapshot
				// starts from a handle that has read it, as it did when the
				// stream was written through a client of another process.
				if _, err := svc.Snapshot(ctx, maintenanceapp.SnapshotOptions{Threshold: 1, DryRun: true}); err != nil {
					b.Fatalf("warm the snapshot store: %v", err)
				}
				b.StartTimer()

				lat.time(func() {
					if _, err := svc.Snapshot(ctx, maintenanceapp.SnapshotOptions{Threshold: 1}); err != nil {
						b.Fatalf("snapshot: %v", err)
					}
				})
			}
			b.StopTimer()
			lat.report(b)
		})
	}
}

// newSnapshotService builds `maintenance snapshot` for the repository at
// repoPath of the given history mode from the shared composition root: a
// store of process bound to the repository, with relaxed durability, so
// the benchmark times the chain walk and the snapshot write, not a device
// flush, and the codecs of process, the ones every use case of a process is
// built with (core.Process.Codecs). The store lists, reads and writes the
// streams. The history mode is the service's, which hands it to the store
// with every snapshot it writes (chain.TxWrite.HistoryMode): a store has
// none.
//
// Why the ports are named here: the shared root has no constructor for the
// snapshot, which the SDK does not offer; the CLI's root names the same
// three ports of the one store (wire.Process.SnapshotService).
//
// Time: O(1) | Space: O(1).
func newSnapshotService(repoPath string, history domain.HistoryMode) *maintenanceapp.SnapshotService {
	store := process.Repo(repoPath, gitrepo.StoreOptions{Durability: domain.DurabilityRelaxed}).Store
	return maintenanceapp.NewSnapshotService(repoPath, maintenanceapp.SnapshotPorts{Streams: store, Read: store, Write: store, Canonicalizer: process.Codecs.Canonicalizer, Encoder: process.Codecs.Encoder, Decoder: process.Codecs.Decoder, Patcher: process.Codecs.Patcher, Clock: process.Codecs.Clock, IDs: process.Codecs.IDs}, history)
}
