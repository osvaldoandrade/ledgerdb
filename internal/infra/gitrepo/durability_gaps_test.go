package gitrepo

import (
	"context"
	"errors"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/go-git/go-git/v5/plumbing"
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
