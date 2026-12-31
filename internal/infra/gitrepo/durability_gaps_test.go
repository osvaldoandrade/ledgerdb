package gitrepo

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/go-git/go-git/v5/plumbing"
	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/objstore"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/gittest"
)

// TestRefFlushFailureIsReportedAsCommittedNotLost fails the device flush
// that follows the move of main. In full durability, which promises that an
// acknowledged write survives a power loss, the write must not be
// acknowledged: PutTx returns an error that says the write is committed and
// its durability unknown, which matches no error a caller retries, and the
// document is there. Were the error dropped, the write would be acknowledged
// as durable. Ordered and relaxed durability promise no device flush, and
// report none that failed.
func TestRefFlushFailureIsReportedAsCommittedNotLost(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	flushFailed := errors.New("device flush failed")
	for _, durability := range []domain.Durability{domain.DurabilityFull, domain.DurabilityOrdered, domain.DurabilityRelaxed} {
		t.Run(string(durability), func(t *testing.T) {
			t.Parallel()
			rt := newTestRuntime(t)
			repo := t.TempDir()
			store := rt.NewStore(repo, StoreOptions{Durability: durability})
			if err := store.Init(ctx); err != nil {
				t.Fatal(err)
			}
			rt.durability.FullDir = func(string) error { return flushFailed }

			tx := putTxDoc("a", 1)
			write := buildTxWrite(t, domain.StreamPath(domain.StreamLayoutSharded, tx.Collection, tx.DocID), tx)
			_, err := store.PutTx(ctx, write)
			if got := charHead(t, store, "a"); got != write.TxHash {
				t.Fatalf("head of the document after the write = %q, want %q: the ref moved before the flush", got, write.TxHash)
			}
			if durability != domain.DurabilityFull {
				if err != nil {
					t.Fatalf("PutTx in %s durability, which flushes no device: %v", durability, err)
				}
				return
			}
			const prefix = "update main ref: write committed, durability unknown: the ref moved but its flush to disk failed: flush "
			if !errors.Is(err, objstore.ErrDurabilityUnknown) || !errors.Is(err, flushFailed) || !strings.HasPrefix(err.Error(), prefix) {
				t.Fatalf("PutTx whose final flush failed: %v; want errDurabilityUnknown wrapping the cause, %q...", err, prefix)
			}
			if errors.Is(err, domain.ErrRefChanged) || errors.Is(err, domain.ErrHeadChanged) {
				t.Fatalf("the error invites a retry of a write that is committed: %v", err)
			}
			// The write was applied once: sent again, it finds its own
			// transaction as the head of the stream.
			if _, err := store.PutTx(ctx, write); err != domain.ErrHeadChanged {
				t.Fatalf("the same write again: %v; want domain.ErrHeadChanged", err)
			}
			// A ref moved outside a write reports it the same way.
			err = objstore.UpdateRef(repo, objstore.RefUpdate{Name: "refs/ledgerdb/verified", Next: gittest.HashOf(1)}, rt.durability)
			if got, readErr := objstore.ReadRef(repo, "refs/ledgerdb/verified"); !errors.Is(err, objstore.ErrDurabilityUnknown) || readErr != nil || got != gittest.HashOf(1) {
				t.Fatalf("updateRefCAS whose final flush failed: %v, ref %s (%v); want errDurabilityUnknown and the ref moved", err, got, readErr)
			}
		})
	}
}

// TestAWriteWhoseLastFlushFailedReturnsWhatItCommitted checks what a write
// of full durability hands back when the flush of the device after the move
// of main fails: the write is committed, so PutTx returns its result (the
// commit main now names, the hash and the id of the transaction) beside the
// error that says its durability is unknown, and does what every committed
// write does next, the compaction of the packs when one is due. Before, the
// result was zero and the compaction skipped, as for a write that failed.
//
// The repository holds one pack fewer than a compaction needs, so the write
// under test is the one that makes it due.
func TestAWriteWhoseLastFlushFailedReturnsWhatItCommitted(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	flushFailed := errors.New("device flush failed")
	rt := newTestRuntime(t)
	counting := syncOps(&gittest.SyncCounter{})
	rt.durability = counting
	ids := make([]string, objstore.CompactTriggerPacks-1)
	for i := range ids {
		ids[i] = fmt.Sprintf("d%02d", i)
	}
	_, repo := charRepoWithDocs(t, rt, ids...)
	if got := len(gittest.PackFilesIn(t, repo, "pack-*.pack")); got != len(ids) {
		t.Fatalf("%d packs after %d writes, want one each: the next write would not make a compaction due", got, len(ids))
	}
	// Only the flush that follows the move of main fails: the merge of the
	// compaction flushes the directory of the packs.
	rt.durability.FullDir = func(dir string) error {
		if filepath.Base(dir) == "heads" {
			return flushFailed
		}
		return counting.FullDir(dir)
	}

	store := rt.NewStore(repo, StoreOptions{Durability: domain.DurabilityFull})
	tx := putTxDoc("last", 99)
	write := buildTxWrite(t, domain.StreamPath(domain.StreamLayoutSharded, tx.Collection, tx.DocID), tx)
	result, err := store.PutTx(ctx, write)
	if !errors.Is(err, objstore.ErrDurabilityUnknown) || !errors.Is(err, flushFailed) {
		t.Fatalf("PutTx whose final flush failed: %v; want ErrDurabilityUnknown wrapping the cause", err)
	}
	if want := (chain.PutResult{CommitHash: syncTestMain(t, repo).String(), TxHash: write.TxHash, TxID: tx.TxID}); result != want {
		t.Errorf("result beside the error = %+v, want what the write committed, %+v", result, want)
	}
	if got := len(gittest.PackFilesIn(t, repo, "pack-*.pack")); got >= objstore.CompactTriggerPacks {
		t.Fatalf("%d packs after the write that made a compaction due: a committed write compacts, whatever its last flush did", got)
	}
	if head := charHead(t, store, "last"); head != write.TxHash || charHead(t, store, ids[0]) == "" {
		t.Fatalf("heads after the write and its compaction: last=%q, %s=%q", head, ids[0], charHead(t, store, ids[0]))
	}
}

// TestALedgerRefWhoseFlushFailedIsReportedAsMoved checks the same case for
// a ref under refs/ledgerdb/: when the flush of the device after the move
// fails, UpdateLedgerRef answers that the ref moved, beside the error that
// says its durability is unknown, and the ref reads as the new value.
// Before, it answered false, the answer of a move that did not happen. The
// other answers stay: false without an error for a lost swap, false with
// the error for a move that failed before the ref moved.
func TestALedgerRefWhoseFlushFailedIsReportedAsMoved(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	flushFailed := errors.New("device flush failed")
	const ref = "refs/ledgerdb/verified"
	rt := newTestRuntime(t)
	rt.durability = syncOps(&gittest.SyncCounter{})
	store, repo := charRepoWithDocs(t, rt, "a", "b")
	main := syncTestMain(t, repo).String()
	first := charReadMain(t, repo).commit.ParentHashes[0].String()

	rt.durability.FullDir = func(string) error { return flushFailed }
	moved, err := store.UpdateLedgerRef(ctx, ref, "", first)
	if !moved || !errors.Is(err, objstore.ErrDurabilityUnknown) || !errors.Is(err, flushFailed) {
		t.Fatalf("UpdateLedgerRef whose final flush failed = %v, %v; want true and ErrDurabilityUnknown wrapping the cause", moved, err)
	}
	if got, err := store.ReadLedgerRef(ctx, ref); err != nil || got != first {
		t.Fatalf("the ref after the move = %q, %v; want %s", got, err, first)
	}
	if moved, err := store.UpdateLedgerRef(ctx, ref, "", main); moved || err != nil {
		t.Fatalf("UpdateLedgerRef from a value the ref no longer has = %v, %v; want false and no error", moved, err)
	}
	rt.durability.Barrier = func(string) error { return flushFailed }
	if moved, err := store.UpdateLedgerRef(ctx, ref, first, main); moved || !errors.Is(err, flushFailed) || errors.Is(err, objstore.ErrDurabilityUnknown) {
		t.Fatalf("UpdateLedgerRef whose barrier failed = %v, %v; want false and the error of the step", moved, err)
	}
	if got, err := store.ReadLedgerRef(ctx, ref); err != nil || got != first {
		t.Fatalf("the ref after the move that failed = %q, %v; want it still at %s", got, err, first)
	}
}

// TestTruncateFlushesThePlanCommitBeforeItsBranch checks the order of a
// truncate's writes: the plan commit, a loose object git wrote, is written
// out with the two directories that name it after the safety branch exists
// and before the plan branch moves to it. The commit used not to be flushed
// at all, so a power loss could leave a branch whose flushed ref named an
// object that was gone.
func TestTruncateFlushesThePlanCommitBeforeItsBranch(t *testing.T) {
	t.Parallel()
	rt := requireGit(t)
	store, repo := charRepoWithDocs(t, rt, "a")
	var log flushLog
	log.install(rt)

	execution, err := store.Truncate(context.Background(), charTruncatePlan(), "")
	if err != nil || !plumbing.IsHash(execution.PlanCommit) {
		t.Fatalf("Truncate = %+v, %v", execution, err)
	}
	// The handle names the git directory with its links resolved.
	gitDir, err := filepath.EvalSymlinks(repo)
	if err != nil {
		t.Fatal(err)
	}
	// The flushes of the objects and of the device, without the writeouts
	// and barriers of the two ref locks; the log writes every number as "*".
	var got []string
	for _, event := range log.take(gitDir) {
		if strings.HasPrefix(event, "write out object ") || strings.HasPrefix(event, "write out dir ") || strings.HasPrefix(event, "flush dir ") {
			got = append(got, event)
		}
	}
	id := regexp.MustCompile(`[0-9]+`).ReplaceAllString(execution.PlanCommit[:2]+"/"+execution.PlanCommit[2:], "*")
	const heads = "flush dir ./refs/heads"
	want := []string{
		heads, // the safety branch
		"write out object ./objects/" + id,
		"write out dir ./objects/" + strings.SplitN(id, "/", 2)[0],
		"write out dir ./objects",
		heads, // the plan branch
	}
	gittest.EqualStrings(t, "flushes of a truncate", got, want)
}
