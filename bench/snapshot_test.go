package bench

import (
	"context"
	"fmt"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	maintenanceapp "github.com/osvaldoandrade/ledgerdb/internal/app/maintenance"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/canonicaljson"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/hash"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/ident"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/jsonpatch"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/txv3"
	"github.com/osvaldoandrade/ledgerdb/internal/platform"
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
// Note: ledgerdbsdk does not currently expose a Snapshot method (TODO:
// promote maintenanceapp.SnapshotService to the SDK). The bench wires the
// same in-module service the CLI uses (newSnapshotService) so it can still
// run today. The benchmark answers issue #27, which asked for the varying
// chain depths.
func BenchmarkSnapshotCompaction(b *testing.B) {
	for _, depth := range []int{5, 50, 500} {
		b.Run(fmt.Sprintf("depth=%d", depth), func(b *testing.B) {
			ctx := context.Background()
			lat := newLatency(b.N)
			b.ReportAllocs()

			for i := 0; i < b.N; i++ {
				b.StopTimer()
				client, repoPath := setupRepo(b, ledgerdbsdk.StreamLayoutFlat, ledgerdbsdk.HistoryModeAppend, ledgerdbsdk.DurabilityRelaxed)

				if _, err := client.Put(ctx, benchCollection, snapshotDocID, samplePayload(0)); err != nil {
					b.Fatalf("seed put: %v", err)
				}
				for j := 1; j <= depth; j++ {
					if _, err := client.Patch(ctx, benchCollection, snapshotDocID, patchOps(j)); err != nil {
						b.Fatalf("seed patch %d: %v", j, err)
					}
				}

				svc := newSnapshotService(repoPath, domain.HistoryModeAppend)
				// The store of svc reads through gitRuntime, not through the
				// SDK's handles the client's patches warmed: a dry run opens
				// its handle and reads the chain first, so the timed snapshot
				// starts from a warm handle as it did when both shared one.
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

// newSnapshotService builds `maintenance snapshot` as the CLI's composition
// root does (wire.Process.SnapshotService), for the repository at repoPath
// of the given history mode, bound to it, on a store of gitRuntime bound to
// it with relaxed durability, so the benchmark times the chain walk and the
// snapshot write, not a device flush. The store lists, reads and writes the
// streams; the codecs are the real ones a process builds (core.NewProcess),
// with a new id generator per service, as one CLI invocation has one. The
// history mode is the service's, which hands it to the store with every
// snapshot it writes (chain.TxWrite.HistoryMode): a store has none.
//
// Why a new generator per service keeps the work of every iteration the
// same: a generator makes its entropy source, and first reads crypto/rand,
// at its first NewID, which the dry run of each iteration makes before the
// timer starts, so the timed snapshot takes its id from the buffer, as it
// did when a generator made its entropy source at construction.
//
// Time: O(1) | Space: O(1).
func newSnapshotService(repoPath string, history domain.HistoryMode) *maintenanceapp.SnapshotService {
	store := gitRuntime.NewStore(repoPath, gitrepo.StoreOptions{Durability: domain.DurabilityRelaxed})
	return maintenanceapp.NewSnapshotService(
		repoPath,
		maintenanceapp.SnapshotPorts{Streams: store, Read: store, Write: store},
		chain.Codecs{
			Canonicalizer: canonicaljson.Canonicalizer{},
			Encoder:       txv3.Encoder{},
			Decoder:       txv3.Decoder{},
			Patcher:       jsonpatch.Patcher{},
			Hasher:        hash.SHA256{},
			Clock:         platform.RealClock{},
			IDs:           ident.NewULIDGenerator(),
		},
		history,
	)
}
