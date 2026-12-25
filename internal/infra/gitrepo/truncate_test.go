package gitrepo

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/osvaldoandrade/ledgerdb/internal/app/dr"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

func sampleTruncatePlan() dr.TruncatePlan {
	return dr.TruncatePlan{
		ThresholdTimestamp: 2,
		Streams:            []dr.TruncateStreamPlan{{StreamPath: "documents/users/DOC_x", KeptTx: 1, DroppedTx: 1}},
	}
}

func TestTruncateRecordsPlanWithoutRemovingData(t *testing.T) {
	requireGitForBundle(t)
	ctx := context.Background()
	store := NewStore()
	repoDir := newBundleTestRepo(t, store)
	stream, firstHash, _ := writeTx(t, ctx, store, repoDir, domain.Transaction{
		TxID: "01HTRUNC1", Timestamp: 1, Collection: "users", DocID: "alice", Op: domain.TxOpPut, Snapshot: []byte(`{"v":1}`),
	})
	writeTx(t, ctx, store, repoDir, domain.Transaction{
		TxID: "01HTRUNC2", Timestamp: 3, Collection: "users", DocID: "alice", Op: domain.TxOpPut,
		Snapshot: []byte(`{"v":2}`), ParentHash: firstHash,
	})
	txsBefore, err := store.LoadStreamTxs(ctx, repoDir, stream)
	if err != nil {
		t.Fatal(err)
	}
	mainBefore, err := readRefValue(repoDir, plumbing.ReferenceName(mainRefName))
	if err != nil {
		t.Fatal(err)
	}

	execution, err := store.Truncate(ctx, repoDir, sampleTruncatePlan(), dr.TruncateOptions{Yes: true})
	if err != nil {
		t.Fatalf("Truncate: %v", err)
	}

	mainAfter, _ := readRefValue(repoDir, plumbing.ReferenceName(mainRefName))
	if mainAfter != mainBefore {
		t.Fatalf("truncate moved main: %s -> %s", mainBefore, mainAfter)
	}
	backup, _ := readRefValue(repoDir, plumbing.ReferenceName(execution.BackupBranch))
	if backup != mainBefore {
		t.Fatalf("safety branch %s = %s, want main %s", execution.BackupBranch, backup, mainBefore)
	}
	planRef, _ := readRefValue(repoDir, plumbing.ReferenceName(execution.NewBranch))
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

	txsAfter, err := store.LoadStreamTxs(ctx, repoDir, stream)
	if err != nil || len(txsAfter) != len(txsBefore) || len(txsAfter) != 2 {
		t.Fatalf("transactions changed: before %d after %d (%v)", len(txsBefore), len(txsAfter), err)
	}

	lock, err := LockRepoExclusive(ctx, repoDir, 0)
	if err != nil {
		t.Fatalf("truncate must release the maintenance lock: %v", err)
	}
	_ = lock.Unlock()
}

// The plan commit stays unreferenced until its branch exists, so truncate
// takes the exclusive maintenance lock and waits for writers holding it shared.
func TestTruncateWaitsForTheRepositoryLock(t *testing.T) {
	requireGitForBundle(t)
	store := NewStore()
	repoDir := newBundleTestRepo(t, store, "alice")
	writer, err := LockRepoShared(context.Background(), repoDir, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = writer.Unlock() }()

	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	if _, err := store.Truncate(ctx, repoDir, sampleTruncatePlan(), dr.TruncateOptions{Yes: true}); !errors.Is(err, context.DeadlineExceeded) {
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

func TestTruncateNeverOverwritesExistingBranches(t *testing.T) {
	requireGitForBundle(t)
	store := NewStore()
	repoDir := newBundleTestRepo(t, store, "alice")
	sentinel := plumbing.NewHash(strings.Repeat("ab", 20))
	// Occupy the names truncate will pick for the next few seconds.
	start := time.Now().UTC()
	for i := 0; i < 5; i++ {
		name := plumbing.ReferenceName("refs/heads/ledgerdb-backup-pretruncate-" + start.Add(time.Duration(i)*time.Second).Format("20060102T150405Z"))
		if err := testRuntime.updateRefCAS(repoDir, refUpdate{Name: name, Expected: plumbing.ZeroHash, Next: sentinel}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.Truncate(context.Background(), repoDir, sampleTruncatePlan(), dr.TruncateOptions{Yes: true}); err == nil {
		t.Fatal("expected truncate to refuse an existing branch name")
	}
	for i := 0; i < 5; i++ {
		name := plumbing.ReferenceName("refs/heads/ledgerdb-backup-pretruncate-" + start.Add(time.Duration(i)*time.Second).Format("20060102T150405Z"))
		if got, _ := readRefValue(repoDir, name); got != sentinel {
			t.Fatalf("%s was overwritten", name)
		}
	}
}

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
