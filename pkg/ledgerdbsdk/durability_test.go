package ledgerdbsdk

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo"
)

// TestConfigDurabilityValidated checks that New accepts the empty durability
// and the three levels, even on a directory that is not a repository yet,
// and rejects any other value with an error wrapping
// domain.ErrInvalidDurability: a misspelt setting fails when the client is
// made, not at its first write.
func TestConfigDurabilityValidated(t *testing.T) {
	dir := t.TempDir()
	for _, value := range []Durability{"", DurabilityFull, DurabilityOrdered, DurabilityRelaxed} {
		if _, err := New(Config{RepoPath: dir, Durability: value}); err != nil {
			t.Fatalf("durability %q: %v", value, err)
		}
	}
	if _, err := New(Config{RepoPath: dir, Durability: "fast"}); !errors.Is(err, domain.ErrInvalidDurability) {
		t.Fatalf("expected ErrInvalidDurability, got %v", err)
	}
}

// TestDefaultDurabilityIsOrdered checks that sdkDurability gives an empty
// or blank setting the SDK default, ordered, which domain.ParseDurability
// accepts, and leaves an explicit level as it is. The git adapter would
// take full for an empty setting, at the cost of a device flush per write.
func TestDefaultDurabilityIsOrdered(t *testing.T) {
	if got := sdkDurability(""); got != DurabilityOrdered {
		t.Fatalf("default durability = %q, want ordered", got)
	}
	if got := sdkDurability(DurabilityFull); got != DurabilityFull {
		t.Fatalf("explicit full became %q", got)
	}
	if got, err := domain.ParseDurability(string(sdkDurability("  "))); err != nil || got != domain.DurabilityOrdered {
		t.Fatalf("blank durability parsed as %q, %v", got, err)
	}
}

// TestAWriteWhoseLastFlushFailsReturnsItsResult makes the last flush of a
// write of full durability fail for real: the directory of main can be
// written and searched but not opened, so the lock of main is created and
// renamed over the ref, and the flush of the directory that would make the
// move durable cannot open it. The write is committed, and each write of a
// document must say so: its result comes back, naming the commit main now
// holds and the transaction the document reads as, beside an error that
// says the write is committed and its durability unknown. The result used
// to be the zero PutResult, which a caller had no way to tell from a write
// that never happened.
//
// It needs a platform that flushes directories and a user the permissions
// of a directory bind: not Windows, where there is no such flush, and not
// root.
func TestAWriteWhoseLastFlushFailsReturnsItsResult(t *testing.T) {
	if runtime.GOOS == "windows" || os.Geteuid() == 0 {
		t.Skip("needs a flush of the directory of main that a permission can fail")
	}
	ctx := context.Background()
	repo := filepath.Join(t.TempDir(), "repo")
	store := process().Git.NewStore(repo, gitrepo.StoreOptions{Durability: domain.DurabilityRelaxed})
	if err := store.Init(ctx); err != nil {
		t.Fatal(err)
	}
	sdkSyncManifest(t, store)
	cfg := DefaultConfig(repo)
	cfg.AutoSync, cfg.Durability = false, DurabilityFull
	client := newFormatTestClient(t, cfg)
	created, err := client.Put(ctx, "users", "u1", []byte(`{"n":1}`))
	if err != nil {
		t.Fatalf("the put before the flush fails: %v", err)
	}

	heads := filepath.Join(repo, "refs", "heads")
	if err := os.Chmod(heads, 0o300); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(heads, 0o755) })
	committed := func(what string, result PutResult, err error) PutResult {
		t.Helper()
		if !errors.Is(err, domain.ErrDurabilityUnknown) || !strings.Contains(err.Error(), "write committed, durability unknown: ") {
			t.Fatalf("%s whose last flush failed: %v; want the error of a write that is committed with unknown durability", what, err)
		}
		if result.CommitHash == "" || result.TxHash == "" || result.TxID == "" || result.CommitHash != sdkMainHead(t, repo) {
			t.Fatalf("%s = %+v beside the error, main at %s; want the commit main holds, the hash and the id of the write", what, result, sdkMainHead(t, repo))
		}
		return result
	}
	put, err := client.Put(ctx, "users", "u1", []byte(`{"n":2}`))
	committed("Put", put, err)
	if doc, err := client.Get(ctx, "users", "u1"); err != nil || doc.TxID != put.TxID || doc.TxHash != put.TxHash || string(doc.Payload) != `{"n":2}` {
		t.Fatalf("the document after the put = %+v (%s), %v; want the transaction %s the result names", doc, doc.Payload, err, put.TxID)
	}
	patched, err := client.Patch(ctx, "users", "u1", []byte(`[{"op":"replace","path":"/n","value":3}]`))
	committed("Patch", patched, err)
	reverted, err := client.Revert(ctx, "users", "u1", RevertOptions{TxID: created.TxID})
	committed("Revert", reverted, err)
	deleted, err := client.Delete(ctx, "users", "u1")
	committed("Delete", deleted, err)
	if entries, err := client.Log(ctx, "users", "u1"); err != nil || len(entries) != 5 || entries[0].TxID != deleted.TxID {
		t.Fatalf("the log after the four writes = %d entries, %v; want the five transactions of the document, the delete first", len(entries), err)
	}

	// A write that fails before it commits still returns nothing.
	if result, err := client.Patch(ctx, "users", "missing", []byte(`[{"op":"add","path":"/a","value":1}]`)); !errors.Is(err, ErrNotFound) || result != (PutResult{}) {
		t.Fatalf("a write that failed = %+v, %v; want ErrNotFound and the zero result", result, err)
	}
}
