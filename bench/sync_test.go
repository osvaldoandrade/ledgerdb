package bench

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/pkg/ledgerdbsdk"
)

// indexCorpusSize is the number of documents that BenchmarkIndexSync/full
// indexes from scratch.
const indexCorpusSize = 1_000

// openIndexedClient opens an SDK client on repoPath with its SQLite sidecar
// at dbPath (state mode, fast pragmas, no fetch). The caller closes it. It
// fails the benchmark with tb.Fatalf when New fails, or when OpenIndex does,
// after closing the client.
//
// Time: O(1) | Space: O(1): New reads db.yaml, and OpenIndex opens or
// creates the database.
func openIndexedClient(tb testing.TB, repoPath, dbPath string) *ledgerdbsdk.Client {
	tb.Helper()
	client, err := ledgerdbsdk.New(ledgerdbsdk.Config{
		RepoPath:     repoPath,
		AutoSync:     false,
		AutoWatch:    false,
		StreamLayout: ledgerdbsdk.StreamLayoutSharded,
		HistoryMode:  ledgerdbsdk.HistoryModeAppend,
		Durability:   ledgerdbsdk.DurabilityRelaxed,
		Index: ledgerdbsdk.IndexConfig{
			DBPath: dbPath,
			Mode:   ledgerdbsdk.IndexModeState,
			Fast:   true,
		},
	})
	if err != nil {
		tb.Fatalf("new client: %v", err)
	}
	if err := client.OpenIndex(context.Background()); err != nil {
		_ = client.Close()
		tb.Fatalf("open index: %v", err)
	}
	return client
}

// BenchmarkIndexSync measures the SQLite sidecar. "full" builds it from
// scratch for a 1,000-document repository, as after a clone or a reset.
// "incremental" brings it up to date after one write, the steady state of a
// sidecar that follows its repository. Only the syncs are timed. The
// performance gate compares both (bench/gate.conf: full at 10 iterations,
// incremental at 200), on the hot path of index sync.
func BenchmarkIndexSync(b *testing.B) {
	b.Run("full", func(b *testing.B) {
		repo := sharedRepo(b, ledgerdbsdk.StreamLayoutSharded, indexCorpusSize)
		dbDir := b.TempDir()
		ctx := context.Background()
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			b.StopTimer()
			client := openIndexedClient(b, repo, filepath.Join(dbDir, fmt.Sprintf("index-%d.db", i)))
			b.StartTimer()
			res, err := client.SyncIndex(ctx)
			b.StopTimer()
			if err != nil {
				b.Fatalf("sync: %v", err)
			}
			if res.DocsUpserted != indexCorpusSize {
				b.Fatalf("sync indexed %d documents, want %d", res.DocsUpserted, indexCorpusSize)
			}
			_ = client.Close()
			b.StartTimer()
		}
	})

	b.Run("incremental", func(b *testing.B) {
		repo := b.TempDir()
		initRepo(b, repo, ledgerdbsdk.StreamLayoutSharded, ledgerdbsdk.HistoryModeAppend)
		client := openIndexedClient(b, repo, filepath.Join(b.TempDir(), "index.db"))
		defer func() { _ = client.Close() }()
		ctx := context.Background()
		for i := 0; i < 100; i++ {
			if _, err := client.Put(ctx, benchCollection, docKey(i), samplePayload(i)); err != nil {
				b.Fatalf("seed put: %v", err)
			}
		}
		if _, err := client.SyncIndex(ctx); err != nil {
			b.Fatalf("initial sync: %v", err)
		}

		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			b.StopTimer()
			if _, err := client.Put(ctx, benchCollection, fmt.Sprintf("new-%d", i), samplePayload(i)); err != nil {
				b.Fatalf("put: %v", err)
			}
			b.StartTimer()
			if _, err := client.SyncIndex(ctx); err != nil {
				b.Fatalf("sync: %v", err)
			}
		}
	})
}
