package gitrepo

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/go-git/go-git/v5/plumbing"
	doctorapp "github.com/osvaldoandrade/ledgerdb/internal/app/doctor"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/objstore"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/gittest"
)

// doctorTestCommits writes count single-document commits through store, into
// the repository it is bound to, and returns their commit hashes, oldest
// first. Each is a put of a new document doctor/d<i>
// (sharded layout) without a state entry, at timestamp i+1; a failed write
// fails the test.
//
// Time: O(n·w) | Space: O(n), where n is count and w the cost of one write
// through the store (PutTx).
func doctorTestCommits(t *testing.T, store *Store, count int) []string {
	t.Helper()
	commits := make([]string, 0, count)
	for i := 0; i < count; i++ {
		tx := domain.Transaction{
			TxID:       fmt.Sprintf("01HDOCTOR%05d", i),
			Timestamp:  int64(i + 1),
			Collection: "doctor",
			DocID:      fmt.Sprintf("d%d", i),
			Op:         domain.TxOpPut,
			Snapshot:   []byte(fmt.Sprintf(`{"i":%d}`, i)),
		}
		stream := domain.StreamPath(domain.StreamLayoutSharded, tx.Collection, tx.DocID)
		result, err := store.PutTx(context.Background(), buildTxWrite(t, stream, tx))
		if err != nil {
			t.Fatalf("PutTx: %v", err)
		}
		commits = append(commits, result.CommitHash)
	}
	return commits
}

// TestInspectorCollectsLocalFacts checks the facts Inspect gathers on a
// repository with two writes, a manifest, gc.auto set and three lock files
// an hour old: main, the format of the manifest, one pack per write and
// nothing loose, gc.auto, the git lock files with their times (ledgerdb.lock
// is left out: it is always there), and no maintenance record.
func TestInspectorCollectsLocalFacts(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	repoDir := initFormatTestRepo(t)
	store := NewStore(repoDir)
	commits := doctorTestCommits(t, store, 2)
	if err := store.WriteManifest(ctx, domain.Manifest{Version: 2, Name: "doc", StreamLayout: domain.StreamLayoutSharded, HistoryMode: domain.HistoryModeAppend}); err != nil {
		t.Fatalf("WriteManifest: %v", err)
	}
	config, err := os.ReadFile(filepath.Join(repoDir, "config"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repoDir, "config"), append(config, []byte("[gc]\n\tauto = 0\n")...), 0o644); err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-time.Hour)
	for _, rel := range []string{"refs/heads/main.lock", "packed-refs.lock", domain.RepoLockFile} {
		path := filepath.Join(repoDir, filepath.FromSlash(rel))
		if err := os.WriteFile(path, nil, 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(path, old, old); err != nil {
			t.Fatal(err)
		}
	}

	facts, err := testRuntime.NewInspector(repoDir).Inspect(ctx)
	if err != nil {
		t.Fatalf("Inspect: %v", err)
	}
	if !facts.Main.Exists || facts.Main.Hash != commits[1] || facts.Main.Error != "" {
		t.Fatalf("unexpected main facts %+v", facts.Main)
	}
	if !facts.Manifest.Present || facts.Manifest.Layout != "sharded" || facts.Manifest.HistoryMode != "append" {
		t.Fatalf("unexpected manifest facts %+v", facts.Manifest)
	}
	// Writes store their objects in one pack each (no loose objects).
	if facts.Objects.LooseObjects != 0 || facts.Objects.Packs != int64(len(commits)) || facts.Objects.PackBytes == 0 {
		t.Fatalf("unexpected object stats %+v", facts.Objects)
	}
	if !facts.GCAuto.Set || facts.GCAuto.Value != "0" {
		t.Fatalf("unexpected gc.auto facts %+v", facts.GCAuto)
	}
	paths := make([]string, 0, len(facts.LockFiles))
	for _, lock := range facts.LockFiles {
		paths = append(paths, lock.Path)
		if time.Since(lock.ModTime) < 30*time.Minute {
			t.Fatalf("lock %s must carry its mtime, got %v", lock.Path, lock.ModTime)
		}
	}
	if strings.Join(paths, ",") != "packed-refs.lock,refs/heads/main.lock" {
		t.Fatalf("unexpected lock files %v (ledgerdb.lock must be ignored)", paths)
	}
	if facts.Maintenance != nil || facts.MaintenanceError != "" {
		t.Fatalf("maintenance never ran, got %+v / %q", facts.Maintenance, facts.MaintenanceError)
	}
}

// TestInspectorReportsBrokenMainRef checks that Inspect reports, rather than
// fails on, a main ref that is empty or that names a commit the repository
// does not have.
func TestInspectorReportsBrokenMainRef(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	repoDir := initFormatTestRepo(t)
	store := NewStore(repoDir)
	doctorTestCommits(t, store, 1)
	mainPath := filepath.Join(repoDir, "refs", "heads", "main")

	if err := os.WriteFile(mainPath, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	facts, err := testRuntime.NewInspector(repoDir).Inspect(ctx)
	if err != nil {
		t.Fatalf("Inspect: %v", err)
	}
	if !strings.Contains(facts.Main.Error, "empty") {
		t.Fatalf("an empty main ref must be reported, got %+v", facts.Main)
	}

	if err := os.WriteFile(mainPath, []byte(strings.Repeat("e", 40)+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	facts, err = testRuntime.NewInspector(repoDir).Inspect(ctx)
	if err != nil {
		t.Fatalf("Inspect: %v", err)
	}
	if !facts.Main.Exists || !strings.Contains(facts.Main.Error, "cannot be read") {
		t.Fatalf("a main ref to a missing commit must be reported, got %+v", facts.Main)
	}
}

// TestInspectorEmptyRepositoryWithoutManifest checks the facts of a bare
// repository fresh from git init (gittest.NewBareRepo): no main and no error about
// it, no manifest, and gc.auto not set, since LedgerDB's Init is what sets
// it; and that a directory that is not a repository is an error.
func TestInspectorEmptyRepositoryWithoutManifest(t *testing.T) {
	t.Parallel()
	repoDir := gittest.NewBareRepo(t)
	facts, err := testRuntime.NewInspector(repoDir).Inspect(context.Background())
	if err != nil {
		t.Fatalf("Inspect: %v", err)
	}
	if facts.Main.Exists || facts.Main.Error != "" || facts.Manifest.Present || facts.GCAuto.Set {
		t.Fatalf("unexpected facts for an empty repository: %+v", facts)
	}
	if _, err := testRuntime.NewInspector(t.TempDir()).Inspect(context.Background()); err == nil {
		t.Fatal("expected an error for a directory that is not a repository")
	}
}

// TestInspectorRemoteAndSidecarLag checks the comparisons the doctor makes:
// main against the remote-tracking ref (absent, ahead, equal without a walk,
// local main missing), the commit an index stopped at against main
// (CommitsBehind: found, cut short by the limit, unknown ancestor), and
// ReadMainHead with and without main.
func TestInspectorRemoteAndSidecarLag(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	repoDir := initFormatTestRepo(t)
	store := NewStore(repoDir)
	commits := doctorTestCommits(t, store, 3)
	inspector := testRuntime.NewInspector(repoDir)

	remote, err := inspector.Remote(ctx, commits[2])
	if err != nil || remote.Present {
		t.Fatalf("no tracking ref expected, got %+v err=%v", remote, err)
	}
	if err := objstore.UpdateRef(repoDir, objstore.RefUpdate{Name: doctorTrackingRef, Expected: plumbing.ZeroHash, Next: plumbing.NewHash(commits[0])}, testRuntime.durability); err != nil {
		t.Fatalf("set tracking ref: %v", err)
	}
	remote, err = inspector.Remote(ctx, commits[2])
	if err != nil || !remote.Present || remote.Ahead != 2 || remote.Behind != 0 {
		t.Fatalf("expected 2 ahead, got %+v err=%v", remote, err)
	}
	remote, err = inspector.Remote(ctx, commits[0])
	if err != nil || remote.Ahead != 0 || remote.Behind != 0 {
		t.Fatalf("equal refs must compare without walking, got %+v err=%v", remote, err)
	}
	remote, err = inspector.Remote(ctx, "")
	if err != nil || !remote.LocalMissing {
		t.Fatalf("missing local main must be reported, got %+v err=%v", remote, err)
	}

	lag, err := inspector.CommitsBehind(ctx, commits[0], commits[2], 100)
	if err != nil || !lag.Found || lag.Commits != 2 || !lag.AncestorKnown {
		t.Fatalf("expected 2 commits behind, got %+v err=%v", lag, err)
	}
	lag, err = inspector.CommitsBehind(ctx, commits[0], commits[2], 1)
	if err != nil || lag.Found || !lag.Truncated {
		t.Fatalf("expected a truncated walk, got %+v err=%v", lag, err)
	}
	lag, err = inspector.CommitsBehind(ctx, strings.Repeat("d", 40), commits[2], 100)
	if err != nil || lag.AncestorKnown || lag.Found {
		t.Fatalf("expected an unknown ancestor, got %+v err=%v", lag, err)
	}

	head, err := ReadMainHead(repoDir)
	if err != nil || head != commits[2] {
		t.Fatalf("ReadMainHead = %q, %v; want %s", head, err, commits[2])
	}
	empty := gittest.NewBareRepo(t)
	if head, err := ReadMainHead(empty); err != nil || head != "" {
		t.Fatalf("ReadMainHead(empty) = %q, %v", head, err)
	}
}

// TestDoctorServiceOnCraftedRepository runs the doctor use case over this
// adapter on a repository with one write, enough loose objects to warn, a
// main.lock ten minutes old and no manifest: the report warns, the manifest,
// loose objects and stale locks checks warn, and main, the remote and
// maintenance are ok.
func TestDoctorServiceOnCraftedRepository(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	repoDir := initFormatTestRepo(t)
	store := NewStore(repoDir)
	doctorTestCommits(t, store, 1)
	maintTestGarbage(t, repoDir, doctorapp.LooseObjectsWarn)
	lock := filepath.Join(repoDir, "refs", "heads", "main.lock")
	if err := os.WriteFile(lock, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-10 * time.Minute)
	if err := os.Chtimes(lock, old, old); err != nil {
		t.Fatal(err)
	}

	report, err := doctorapp.NewService(repoDir, doctorapp.Ports{Inspector: testRuntime.NewInspector(repoDir), Clock: doctorTestClock{}}).Diagnose(ctx, doctorapp.Options{})
	if err != nil {
		t.Fatalf("Diagnose: %v", err)
	}
	if report.Status != doctorapp.StatusWarn {
		t.Fatalf("expected warn, got %s: %+v", report.Status, report.Checks)
	}
	// gc_auto is not asserted: whether Init sets gc.auto=0 is up to the store.
	want := map[string]doctorapp.Status{
		doctorapp.CheckMainRef:      doctorapp.StatusOK,
		doctorapp.CheckManifest:     doctorapp.StatusWarn,
		doctorapp.CheckLooseObjects: doctorapp.StatusWarn,
		doctorapp.CheckStaleLocks:   doctorapp.StatusWarn,
		doctorapp.CheckRemote:       doctorapp.StatusOK,
		doctorapp.CheckMaintenance:  doctorapp.StatusOK,
	}
	for _, check := range report.Checks {
		if status, ok := want[check.Name]; ok && check.Status != status {
			t.Fatalf("%s = %+v, want %s", check.Name, check, status)
		}
	}
}

// doctorTestClock is the wall clock, in the local zone, for the doctor use
// case, which measures the age of lock files with it. It holds nothing and is
// safe for concurrent use.
// Why not a clock of internal/testutil/fakes: those stand still or tick by a
// fixed step, and the ages the doctor reports here are read against the
// modification times the file system gave the lock files, which only the
// wall clock agrees with.
type doctorTestClock struct{}

// Now returns the current local time.
func (doctorTestClock) Now() time.Time { return time.Now() }
