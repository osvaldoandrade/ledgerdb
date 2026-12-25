package gitrepo

import (
	"context"
	"fmt"
	"path"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/app/doc"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/hash"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/jsonpatch"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/txv3"
)

// BenchmarkGetFallbackGit measures `doc get` through the git store when the
// document has no state entry and must be rebuilt from its stream: a PUT and
// 1000 patches, without and with a `maintenance snapshot` at patch 990. With
// the snapshot the walk reads 11 blobs instead of 1001, so the cost of a read
// is bounded by the distance to the newest snapshot, not by history length.
//
// The stream is committed directly as tree files (commitFiles) and read
// once before the timer starts, so the handle is warm; each op is one Get,
// and blobs-read/op reports the blobs the last one walked. bench/gate.conf
// runs it (100x): the performance gate compares it with main.
func BenchmarkGetFallbackGit(b *testing.B) {
	for _, tc := range []struct {
		name       string
		snapshotAt int
	}{
		{"patches=1000/no-snapshot", 0},
		{"patches=1000/snapshot-at=990", 990},
	} {
		b.Run(tc.name, func(b *testing.B) {
			repo := b.TempDir()
			store := NewStore()
			if err := store.Init(context.Background(), repo); err != nil {
				b.Fatalf("Init: %v", err)
			}
			commitFiles(b, repo, patchStreamFiles(b, "doc", 1000, tc.snapshotAt))

			counting := &countingStore{Store: store}
			service := doc.NewGetService(counting, txv3.Decoder{}, hash.SHA256{}, jsonpatch.Patcher{}, domain.StreamLayoutSharded)
			ctx := context.Background()
			if _, err := service.Get(ctx, repo, "users", "doc"); err != nil { // warm the handle
				b.Fatalf("Get: %v", err)
			}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				counting.visits = 0
				if _, err := service.Get(ctx, repo, "users", "doc"); err != nil {
					b.Fatalf("Get: %v", err)
				}
			}
			b.ReportMetric(float64(counting.visits), "blobs-read/op")
		})
	}
}

// patchStreamFiles encodes a PUT followed by n patches for one document (the
// patch at snapshotAt replaced by a MERGE snapshot) as tree files.
//
// The files are those of the stream of users/<docID> in the sharded layout:
// one tx/<timestamp>_<op>.txpb per transaction, each linked to the previous
// one by its ParentHash and 1 µs after it, and a HEAD naming the last. A
// snapshotAt of 0 means no snapshot. Fails the test when a transaction does
// not encode.
//
// Time: O(n·x) | Space: O(n·x), where x is the size of one transaction.
func patchStreamFiles(tb testing.TB, docID string, n, snapshotAt int) map[string][]byte {
	tb.Helper()
	stream := normalizeTreePath(domain.StreamPath(domain.StreamLayoutSharded, "users", docID))
	files := map[string][]byte{}
	parent := ""
	ts := int64(1_700_000_000_000_000_000)
	for i := 0; i <= n; i++ {
		ts += 1000
		tx := domain.Transaction{
			TxID: fmt.Sprintf("01BENCH%019d", i), Timestamp: ts, Collection: "users", DocID: docID, ParentHash: parent,
			Op: domain.TxOpPatch, Patch: []byte(fmt.Sprintf(`[{"op":"replace","path":"/n","value":%d}]`, i)),
		}
		switch i {
		case 0:
			tx.Op, tx.Patch, tx.Snapshot = domain.TxOpPut, nil, []byte(`{"n":0,"title":"benchmark document"}`)
		case snapshotAt:
			tx.Op, tx.Patch, tx.Snapshot = domain.TxOpMerge, nil, []byte(fmt.Sprintf(`{"n":%d,"title":"benchmark document"}`, i))
		}
		data, err := txv3.Encode(tx)
		if err != nil {
			tb.Fatalf("encode: %v", err)
		}
		name := fmt.Sprintf("%d_%s%s", tx.Timestamp, tx.Op, domain.TxFileExt)
		files[path.Join(stream, domain.TxDirName, name)] = data
		files[path.Join(stream, domain.StreamHeadFile)] = []byte(path.Join(domain.TxDirName, name) + "\n")
		parent = hashBytes(data)
	}
	return files
}
