package gitrepo

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	truncateapp "github.com/osvaldoandrade/ledgerdb/internal/app/truncate"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/objstore"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/gittest"
)

// sampleTruncatePlan returns a small truncate plan (one stream, one
// transaction kept and one dropped below the threshold timestamp 2), made
// fresh for each call. Truncate records a plan without carrying it out, so
// these tests check what it writes, not what the plan says.
func sampleTruncatePlan() truncateapp.TruncatePlan {
	return truncateapp.TruncatePlan{
		ThresholdTimestamp: 2,
		Streams:            []truncateapp.TruncateStreamPlan{{StreamPath: "documents/users/DOC_x", KeptTx: 1, DroppedTx: 1}},
	}
}

// TestTruncateRecordsPlanWithoutRemovingData checks what truncate does
// today: it records the plan and removes nothing. main does not move; a
// safety branch points at main; a plan branch points at a plan commit that
// keeps main's tree, has main as its only parent and says "no data removed";
// every transaction is still there; and the maintenance lock is released.
// A truncate that dropped data or moved main would lose history that only
// the safety branch could give back.
func TestTruncateRecordsPlanWithoutRemovingData(t *testing.T) {
	t.Parallel()
	testutil.RequireGitOnPath(t)
	ctx := context.Background()
	store, repoDir := newBundleTestRepo(t)
	stream, firstHash, _ := writeTx(t, ctx, store, domain.Transaction{
		TxID: "01HTRUNC1", Timestamp: 1, Collection: "users", DocID: "alice", Op: domain.TxOpPut, Snapshot: []byte(`{"v":1}`),
	})
	writeTx(t, ctx, store, domain.Transaction{
		TxID: "01HTRUNC2", Timestamp: 3, Collection: "users", DocID: "alice", Op: domain.TxOpPut,
		Snapshot: []byte(`{"v":2}`), ParentHash: firstHash,
	})
	txsBefore, err := store.LoadStreamTxs(ctx, stream)
	if err != nil {
		t.Fatal(err)
	}
	mainBefore, err := objstore.ReadRef(repoDir, plumbing.ReferenceName(mainRefName))
	if err != nil {
		t.Fatal(err)
	}

	execution, err := store.Truncate(ctx, sampleTruncatePlan(), "")
	if err != nil {
		t.Fatalf("Truncate: %v", err)
	}

	mainAfter, _ := objstore.ReadRef(repoDir, plumbing.ReferenceName(mainRefName))
	if mainAfter != mainBefore {
		t.Fatalf("truncate moved main: %s -> %s", mainBefore, mainAfter)
	}
	backup, _ := objstore.ReadRef(repoDir, plumbing.ReferenceName(execution.BackupBranch))
	if backup != mainBefore {
		t.Fatalf("safety branch %s = %s, want main %s", execution.BackupBranch, backup, mainBefore)
	}
	planRef, _ := objstore.ReadRef(repoDir, plumbing.ReferenceName(execution.NewBranch))
	if execution.PlanCommit == "" || planRef.String() != execution.PlanCommit {
		t.Fatalf("plan branch %s = %s, plan commit %q", execution.NewBranch, planRef, execution.PlanCommit)
	}

	repo, err := git.PlainOpen(repoDir)
	if err != nil {
		t.Fatal(err)
	}
	planCommit, err := repo.CommitObject(planRef)
	if err != nil {
		t.Fatal(err)
	}
	mainCommit, err := repo.CommitObject(mainBefore)
	if err != nil {
		t.Fatal(err)
	}
	if planCommit.TreeHash != mainCommit.TreeHash {
		t.Fatal("the plan commit must keep main's tree: truncate removes no data")
	}
	if len(planCommit.ParentHashes) != 1 || planCommit.ParentHashes[0] != mainBefore {
		t.Fatalf("plan commit parents = %v", planCommit.ParentHashes)
	}
	if !strings.Contains(planCommit.Message, "no data removed") {
		t.Fatalf("plan commit message is not explicit: %q", planCommit.Message)
	}

	txsAfter, err := store.LoadStreamTxs(ctx, stream)
	if err != nil || len(txsAfter) != len(txsBefore) || len(txsAfter) != 2 {
		t.Fatalf("transactions changed: before %d after %d (%v)", len(txsBefore), len(txsAfter), err)
	}

	lock, err := objstore.LockRepoExclusive(ctx, repoDir, 0)
	if err != nil {
		t.Fatalf("truncate must release the maintenance lock: %v", err)
	}
	_ = lock.Unlock()
}

// The plan commit stays unreferenced until its branch exists, so truncate
// takes the exclusive maintenance lock and waits for writers holding it shared.
func TestTruncateWaitsForTheRepositoryLock(t *testing.T) {
	t.Parallel()
	testutil.RequireGitOnPath(t)
	store, repoDir := newBundleTestRepo(t, "alice")
	writer, err := objstore.LockRepoShared(context.Background(), repoDir, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = writer.Unlock() }()

	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	if _, err := store.Truncate(ctx, sampleTruncatePlan(), ""); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected truncate to wait for the lock, got %v", err)
	}
	refs, err := truncateTestRefNames(repoDir)
	if err != nil {
		t.Fatal(err)
	}
	for _, ref := range refs {
		if strings.Contains(ref, "truncate") {
			t.Fatalf("truncate wrote %s without holding the lock", ref)
		}
	}
}

// TestTruncateNeverOverwritesExistingBranches checks that truncate refuses
// to run when the name of its safety branch is taken (here every name it
// could pick in the next five seconds) and leaves those branches as they
// were: overwriting one would destroy the safety copy of an earlier
// truncate.
//
// It does not run in parallel: the names it takes cover five seconds from
// its start, and beside the writes of other tests the truncate could come
// later than that and pick a free name.
func TestTruncateNeverOverwritesExistingBranches(t *testing.T) {
	testutil.RequireGitOnPath(t)
	store, repoDir := newBundleTestRepo(t, "alice")
	sentinel := plumbing.NewHash(strings.Repeat("ab", 20))
	// Occupy the names truncate will pick for the next few seconds.
	start := time.Now().UTC()
	for i := 0; i < 5; i++ {
		name := plumbing.ReferenceName("refs/heads/ledgerdb-backup-pretruncate-" + start.Add(time.Duration(i)*time.Second).Format("20060102T150405Z"))
		if err := objstore.UpdateRef(repoDir, objstore.RefUpdate{Name: name, Expected: plumbing.ZeroHash, Next: sentinel}, testRuntime.durability); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.Truncate(context.Background(), sampleTruncatePlan(), ""); err == nil {
		t.Fatal("expected truncate to refuse an existing branch name")
	}
	for i := 0; i < 5; i++ {
		name := plumbing.ReferenceName("refs/heads/ledgerdb-backup-pretruncate-" + start.Add(time.Duration(i)*time.Second).Format("20060102T150405Z"))
		if got, _ := objstore.ReadRef(repoDir, name); got != sentinel {
			t.Fatalf("%s was overwritten", name)
		}
	}
}

// truncateTestRefNames returns the name of every ref of the repository at
// repoDir, read with a go-git handle opened for the occasion, so it sees what
// is on disk whatever testRuntime caches.
//
// Errors: those of opening the repository or listing its refs, as they are.
//
// Time: O(r) | Space: O(r), where r is the number of refs (loose and
// packed).
func truncateTestRefNames(repoDir string) ([]string, error) {
	repo, err := git.PlainOpen(repoDir)
	if err != nil {
		return nil, err
	}
	iter, err := repo.References()
	if err != nil {
		return nil, err
	}
	var names []string
	err = iter.ForEach(func(ref *plumbing.Reference) error {
		names = append(names, ref.Name().String())
		return nil
	})
	return names, err
}

// TestTruncateRefusesAPlanComputedOnAnotherCommit checks what binds a plan
// to the commit it was computed on. A truncate names main (MainHead) before
// it reads the streams it plans, and hands the commit back with the plan:
// when a write moved main in between, the plan counts the transactions of
// another commit, and recording it on top of the new main, as Truncate did,
// would record a plan that fits no commit. It is refused, with the error of
// a lost compare-and-swap, and nothing is written; computed again on the
// new main, it is recorded on it.
func TestTruncateRefusesAPlanComputedOnAnotherCommit(t *testing.T) {
	t.Parallel()
	rt := requireGit(t)
	store, repo := charRepoWithDocs(t, rt, "a")
	ctx := context.Background()

	planned, err := store.MainHead(ctx)
	if err != nil || !plumbing.IsHash(planned) {
		t.Fatalf("MainHead = %q, %v", planned, err)
	}
	if main := charReadMain(t, repo); main.hash.String() != planned {
		t.Fatalf("MainHead = %s, main is at %s", planned, main.hash)
	}
	charPut(t, store, "b", 2) // main moves while the plan is computed
	moved, err := store.MainHead(ctx)
	if err != nil || moved == planned {
		t.Fatalf("MainHead after a write = %q, %v", moved, err)
	}
	refs, listing := charRefs(t, repo), charListing(t, repo)

	_, err = store.Truncate(ctx, sampleTruncatePlan(), planned)
	want := "reference has changed concurrently: refs/heads/main is at " + moved + ", expected " + planned
	if err == nil || err.Error() != want || !errors.Is(err, domain.ErrRefChanged) {
		t.Fatalf("Truncate of a plan computed on an older main: %v; want %q, matching domain.ErrRefChanged", err, want)
	}
	gittest.EqualStrings(t, "refs after the refused plan", charRefs(t, repo), refs)
	gittest.EqualStrings(t, "files after the refused plan", charListing(t, repo), listing)

	execution, err := store.Truncate(ctx, sampleTruncatePlan(), moved)
	if err != nil || !plumbing.IsHash(execution.PlanCommit) {
		t.Fatalf("Truncate of a plan computed on main = %+v, %v", execution, err)
	}
	opened, err := git.PlainOpen(repo)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := opened.CommitObject(plumbing.NewHash(execution.PlanCommit))
	if err != nil || len(plan.ParentHashes) != 1 || plan.ParentHashes[0].String() != moved {
		t.Fatalf("the plan commit has parents %v, %v; want the commit the plan was computed on, %s", plan.ParentHashes, err, moved)
	}

	// A repository without commits has no head to bind a plan to.
	empty := rt.NewStore(gittest.NewBareRepo(t), StoreOptions{})
	if head, err := empty.MainHead(ctx); head != "" || err != nil {
		t.Fatalf("MainHead of a repository without commits = %q, %v", head, err)
	}
	// Nor has a directory that is not a repository: recording a plan there
	// is what fails, and leaves nothing behind.
	outside := t.TempDir()
	if head, err := rt.NewStore(outside, StoreOptions{}).MainHead(ctx); head != "" || err != nil {
		t.Fatalf("MainHead outside a repository = %q, %v", head, err)
	}
	if _, err := rt.NewStore(outside, StoreOptions{}).Truncate(ctx, sampleTruncatePlan(), ""); err == nil || err.Error() != "open git repo: repository does not exist" {
		t.Fatalf("Truncate outside a repository: %v", err)
	}
	gittest.EqualStrings(t, "files outside a repository after MainHead and Truncate", charListing(t, outside), nil)
}

// TestTruncateThatFailsLeavesNoBranch checks that a truncate that fails once
// its safety branch exists takes that branch back: nothing of the attempt
// stays in the repository but, when git got as far, a commit no ref names.
// Each step after the safety branch fails here in turn, through the flush
// it asks for: the plan commit that cannot be flushed, and the plan branch
// whose lock cannot be ordered before its rename. The refs, and the files
// of refs/ and logs/, are afterwards what they were, where every such
// attempt once left a branch ledgerdb-backup-pretruncate-<utc> behind; and
// the truncate, run again on a healthy runtime, records its plan.
func TestTruncateThatFailsLeavesNoBranch(t *testing.T) {
	t.Parallel()
	failed := errors.New("flush failed")
	for _, tc := range []struct {
		name     string
		breakOps func(ops *objstore.Ops)
		want     string
	}{
		{"the plan commit cannot be flushed", func(ops *objstore.Ops) {
			ops.External = func(string) error { return failed }
		}, "sync plan commit: flush failed"},
		{"the plan branch cannot be written", func(ops *objstore.Ops) {
			barrier := ops.Barrier
			ops.Barrier = func(path string) error {
				if strings.Contains(path, "ledgerdb-truncated-") {
					return failed
				}
				return barrier(path)
			}
		}, "write truncated ref: flush ref lock: flush failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			healthy := requireGit(t)
			_, repo := charRepoWithDocs(t, healthy, "a")
			refsOf := func() []string {
				var kept []string
				for _, name := range charListing(t, repo) {
					if strings.HasPrefix(name, "refs/") || strings.HasPrefix(name, "logs/") {
						kept = append(kept, name)
					}
				}
				return kept
			}
			refs, files := charRefs(t, repo), refsOf()

			broken := requireGit(t)
			tc.breakOps(&broken.durability)
			execution, err := broken.NewStore(repo, StoreOptions{}).Truncate(context.Background(), sampleTruncatePlan(), "")
			if !errors.Is(err, failed) || err.Error() != tc.want || execution != (truncateapp.TruncateExecution{}) {
				t.Fatalf("Truncate = %+v, %v; want no execution and %q", execution, err, tc.want)
			}
			gittest.EqualStrings(t, "refs after the truncate that failed", charRefs(t, repo), refs)
			gittest.EqualStrings(t, "files of refs/ and logs/ after the truncate that failed", refsOf(), files)

			execution, err = healthy.NewStore(repo, StoreOptions{}).Truncate(context.Background(), sampleTruncatePlan(), "")
			if err != nil || !plumbing.IsHash(execution.PlanCommit) {
				t.Fatalf("Truncate after the one that failed = %+v, %v", execution, err)
			}
			if got := len(charRefs(t, repo)); got != len(refs)+2 {
				t.Fatalf("the truncate that followed left %d refs, want the two branches beside the %d there were", got, len(refs))
			}
		})
	}
}
