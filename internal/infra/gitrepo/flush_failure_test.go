package gitrepo

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/objstore"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/gittest"
)

// TestPutTxWhoseFlushFailsBeforeMainMovesIsNotCommitted fails, one at a
// time, each flush a write issues before refs/heads/main moves, through the
// flush primitives of the runtime (objstore.Ops, the seam built for it): the
// writeout of the ref lock, of the pack and of its index, the barrier that
// orders them ahead of the renames, and the writeout of the pack directory.
//
// Whichever fails, the write is not committed and says why: PutTx returns
// the error of the step wrapping the cause, never the "committed, durability
// unknown" of a flush that failed after the ref moved
// (TestRefFlushFailureIsReportedAsCommittedNotLost), nor an error a caller
// retries; main stays where it was and the document has no stream; no
// temporary file and no lock of main is left behind; and the same write,
// sent again once the device answers, is applied. A pack whose directory
// could not be written out stays in place: both its files were renamed
// before the flush, and no ref names it.
//
// The flushes after main moved are another matter: the write is committed.
// That of an ordered write, the writeout of the directory of the ref, is
// best effort and its failure is dropped; that of a full-durability write,
// the flush of the device, is the other test's. Relaxed durability asks for
// no flush, so there the write succeeds with every primitive failing.
func TestPutTxWhoseFlushFailsBeforeMainMovesIsNotCommitted(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	failed := errors.New("injected flush failure")
	// failOn returns a writeout that fails for the file whose base name has
	// prefix or suffix mark, and counts the others like the table it joins.
	failOn := func(mark string, working func(*os.File) error) func(*os.File) error {
		return func(f *os.File) error {
			if name := filepath.Base(f.Name()); strings.HasPrefix(name, mark) || strings.HasSuffix(name, mark) {
				return failed
			}
			return working(f)
		}
	}
	steps := []struct {
		name  string
		arm   func(ops *objstore.Ops) // makes one flush of ops fail
		text  string                  // how the error of PutTx starts
		packs int                     // the packs the failed write leaves in place
	}{
		{"the writeout of the ref lock", func(ops *objstore.Ops) { ops.Writeout = failOn("main.lock", ops.Writeout) }, "update main ref: sync ref lock: ", 0},
		{"the writeout of the pack", func(ops *objstore.Ops) { ops.Writeout = failOn("tmp_pack_", ops.Writeout) }, "sync pack file: ", 0},
		{"the writeout of the index", func(ops *objstore.Ops) { ops.Writeout = failOn("tmp_idx_", ops.Writeout) }, "sync pack file: ", 0},
		{"the barrier ahead of the renames", func(ops *objstore.Ops) { ops.Barrier = func(string) error { return failed } }, "flush pack: ", 0},
		{"the writeout of the pack directory", func(ops *objstore.Ops) {
			working := ops.Dir
			ops.Dir = func(dir string) error {
				if filepath.Base(dir) == "pack" {
					return failed
				}
				return working(dir)
			}
		}, "sync pack directory: ", 1},
	}
	for _, durability := range []domain.Durability{domain.DurabilityFull, domain.DurabilityOrdered} {
		for _, step := range steps {
			t.Run(string(durability)+"/"+step.name, func(t *testing.T) {
				t.Parallel()
				rt := newTestRuntime(t)
				// Nothing waits for the device: the primitives count, and
				// the one under test fails.
				counting := syncOps(&gittest.SyncCounter{})
				rt.durability = counting
				_, repo := charRepoWithDocs(t, rt, "a")
				store := rt.NewStore(repo, StoreOptions{Durability: durability})
				main := syncTestMain(t, repo)
				packs := len(gittest.PackFilesIn(t, repo, "pack-*.pack"))
				tx := putTxDoc("b", 2)
				write := buildTxWrite(t, domain.StreamPath(domain.StreamLayoutSharded, tx.Collection, tx.DocID), tx)

				step.arm(&rt.durability)
				_, err := store.PutTx(ctx, write)
				if !errors.Is(err, failed) || !strings.HasPrefix(err.Error(), step.text) {
					t.Fatalf("PutTx = %v; want %q... wrapping the failed flush", err, step.text)
				}
				for _, committed := range []error{objstore.ErrDurabilityUnknown, domain.ErrHeadChanged, domain.ErrRefChanged} {
					if errors.Is(err, committed) {
						t.Fatalf("PutTx = %v, which matches %v: the write is neither committed nor to be retried as a lost race", err, committed)
					}
				}
				if got := syncTestMain(t, repo); got != main {
					t.Fatalf("main moved to %s although a flush before it failed", got)
				}
				if head := charHead(t, store, "b"); head != "" {
					t.Fatalf("the document of the failed write has the head %q", head)
				}
				if left := gittest.StagedTempFiles(t, repo); len(left) != 0 {
					t.Fatalf("temporary files left behind: %v", left)
				}
				if _, err := os.Lstat(filepath.Join(repo, "refs", "heads", "main.lock")); !os.IsNotExist(err) {
					t.Fatalf("the lock of main after the failed write: %v; want none", err)
				}
				if got := len(gittest.PackFilesIn(t, repo, "pack-*.pack")); got != packs+step.packs {
					t.Fatalf("%d packs after the failed write, want %d", got, packs+step.packs)
				}

				// The device answers again: the write is applied, once.
				rt.durability = counting
				if _, err := store.PutTx(ctx, write); err != nil {
					t.Fatalf("the same write once the flushes work: %v", err)
				}
				if head := charHead(t, store, "b"); head != write.TxHash || charHead(t, store, "a") == "" {
					t.Fatalf("heads after the write that followed: b=%q, a=%q", head, charHead(t, store, "a"))
				}
				if got := countMainCommits(t, rt, repo); got != 2 {
					t.Fatalf("main has %d commits, want the seed and the write", got)
				}
			})
		}
	}

	// The one flush of an ordered write that comes after main moved, the
	// writeout of the directory of the ref, is best effort: the write is
	// committed, a retry would apply it twice, and the level promises no
	// more than the order of what was written.
	t.Run("ordered/the writeout of the directory of main, after it moved", func(t *testing.T) {
		t.Parallel()
		rt := newTestRuntime(t)
		rt.durability = syncOps(&gittest.SyncCounter{})
		_, repo := charRepoWithDocs(t, rt, "a")
		rt.durability.Dir = func(dir string) error {
			if filepath.Base(dir) == "heads" {
				return failed
			}
			return nil
		}
		main := syncTestMain(t, repo)
		store := rt.NewStore(repo, StoreOptions{Durability: domain.DurabilityOrdered})
		if written := charPut(t, store, "b", 2); charHead(t, store, "b") != written || syncTestMain(t, repo) == main {
			t.Fatalf("an ordered write whose last writeout failed: head %q, want %q, and main at %s", charHead(t, store, "b"), written, syncTestMain(t, repo))
		}
	})

	t.Run("relaxed", func(t *testing.T) {
		t.Parallel()
		rt := newTestRuntime(t)
		store, _ := charRepoWithDocs(t, rt, "a")
		refuse := func(string) error { return failed }
		rt.durability.Writeout = func(*os.File) error { return failed }
		rt.durability.Barrier, rt.durability.Dir, rt.durability.External, rt.durability.FullDir = refuse, refuse, refuse, refuse
		if got := charPut(t, store, "b", 2); charHead(t, store, "b") != got {
			t.Fatalf("head of the document a relaxed write wrote = %q, want %q", charHead(t, store, "b"), got)
		}
	})
}
