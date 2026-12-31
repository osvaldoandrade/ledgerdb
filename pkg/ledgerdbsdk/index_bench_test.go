package ledgerdbsdk

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo"
)

// The benchmarks of the reads of the sidecar and of the making of a client:
// what a page, a row and a New cost in time, bytes and allocations. They
// use the exported API only, so the same file measures any commit.

// benchIndexClient returns a client on a new repository with its sidecar
// open, closed when the benchmark ends.
func benchIndexClient(b *testing.B) *Client {
	b.Helper()
	repo := filepath.Join(b.TempDir(), "repo")
	if err := process().Git.NewStore(repo, gitrepo.StoreOptions{Durability: domain.DurabilityRelaxed}).Init(context.Background()); err != nil {
		b.Fatalf("init repo: %v", err)
	}
	cfg := offlineTestConfig(repo)
	cfg.Durability = DurabilityRelaxed
	client, err := Open(context.Background(), cfg)
	if err != nil {
		b.Fatalf("Open: %v", err)
	}
	b.Cleanup(func() { _ = client.Close() })
	return client
}

// BenchmarkQueryPaginated reads pages of a table of 1,000 rows of four
// columns: a page of one row and one of a hundred, each as the first page
// (no cursor to read), as a page in the middle (a cursor read and one
// written) and as the last page (a cursor read, none written).
func BenchmarkQueryPaginated(b *testing.B) {
	ctx := context.Background()
	client := benchIndexClient(b)
	db, err := client.DB()
	if err != nil {
		b.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT, score REAL, body BLOB)`); err != nil {
		b.Fatal(err)
	}
	const rows = 1000
	for i := 1; i <= rows; i++ {
		if _, err := db.ExecContext(ctx, `INSERT INTO items VALUES (?, ?, ?, ?)`, i, fmt.Sprintf("item-%04d", i), float64(i)/3, []byte(`{"n":1}`)); err != nil {
			b.Fatal(err)
		}
	}
	const query = `SELECT id, name, score, body FROM items WHERE id > ? ORDER BY id`
	args := []any{0}
	for _, limit := range []int{1, 100} {
		// The cursors of the middle and of the last page, as the client
		// writes them.
		var middle, last string
		for cursor, read := "", 0; ; {
			_, next, err := client.QueryPaginated(ctx, query, args, cursor, limit)
			if err != nil {
				b.Fatal(err)
			}
			if read += limit; read == rows/2 {
				middle = next
			}
			if read == rows-limit {
				last = next
			}
			if cursor = next; next == "" {
				break
			}
		}
		for name, cursor := range map[string]string{"first": "", "middle": middle, "last": last} {
			b.Run(fmt.Sprintf("limit=%d/%s", limit, name), func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					page, _, err := client.QueryPaginated(ctx, query, args, cursor, limit)
					if err != nil || len(page) != limit {
						b.Fatalf("%d rows, %v", len(page), err)
					}
				}
			})
		}
	}
}

// BenchmarkGetIndexed reads one row of the sidecar by its key: a document
// the sidecar holds, and one it does not.
func BenchmarkGetIndexed(b *testing.B) {
	ctx := context.Background()
	client := benchIndexClient(b)
	for i := range 100 {
		if _, err := client.Put(ctx, "users", fmt.Sprintf("u%03d", i), []byte(fmt.Sprintf(`{"name":"user %d","n":%d}`, i, i))); err != nil {
			b.Fatal(err)
		}
	}
	if _, err := client.SyncIndex(ctx); err != nil {
		b.Fatal(err)
	}
	b.Run("found", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if doc, err := client.GetIndexed(ctx, "users", "u042"); err != nil || len(doc.Payload) == 0 {
				b.Fatalf("%s, %v", doc.Payload, err)
			}
		}
	})
	b.Run("missing", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, err := client.GetIndexed(ctx, "users", "nobody"); err != ErrNotFound {
				b.Fatal(err)
			}
		}
	})
}

// BenchmarkNewClose makes a client and closes it, as a program does that
// makes one per operation, on a repository with db.yaml, on one without it
// whose documents tell the format, on one that has neither, and on a path
// that holds no repository.
func BenchmarkNewClose(b *testing.B) {
	ctx := context.Background()
	repo := func(manifest, documents bool) string {
		path := filepath.Join(b.TempDir(), "repo")
		store := process().Git.NewStore(path, gitrepo.StoreOptions{Durability: domain.DurabilityRelaxed})
		if err := store.Init(ctx); err != nil {
			b.Fatalf("init repo: %v", err)
		}
		cfg := offlineTestConfig(path)
		cfg.Durability = DurabilityRelaxed
		if documents {
			client, err := New(cfg)
			if err != nil {
				b.Fatal(err)
			}
			for _, collection := range []string{"users", "orders", "items"} {
				for i := range 10 {
					if _, err := client.Put(ctx, collection, fmt.Sprintf("d%d", i), []byte(`{"a":1}`)); err != nil {
						b.Fatal(err)
					}
				}
			}
			_ = client.Close()
		}
		if manifest {
			if err := store.WriteManifest(ctx, domain.Manifest{Version: 2, Name: "bench", StreamLayout: domain.StreamLayoutSharded, HistoryMode: domain.HistoryModeAppend}); err != nil {
				b.Fatal(err)
			}
		}
		return path
	}
	for name, path := range map[string]string{
		"manifest":      repo(true, true),
		"documents":     repo(false, true),
		"empty":         repo(false, false),
		"no-repository": filepath.Join(b.TempDir(), "nothing"),
	} {
		cfg := offlineTestConfig(path)
		cfg.Index.DBPath = filepath.Join(b.TempDir(), "index.db")
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				client, err := New(cfg)
				if err != nil {
					b.Fatal(err)
				}
				if err := client.Close(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
