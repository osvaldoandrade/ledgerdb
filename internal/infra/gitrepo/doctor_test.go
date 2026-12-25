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
	"github.com/osvaldoandrade/ledgerdb/internal/app/doc"
	doctorapp "github.com/osvaldoandrade/ledgerdb/internal/app/doctor"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/hash"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/txv3"
)

// doctorTestCommits writes count single-document commits and returns their
// commit hashes, oldest first.
func doctorTestCommits(t *testing.T, store *Store, repoPath string, count int) []string {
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
		txBytes, err := txv3.Encode(tx)
		if err != nil {
			t.Fatalf("encode: %v", err)
		}
		result, err := store.PutTx(context.Background(), doc.TxWrite{
			RepoPath:   repoPath,
			StreamPath: domain.StreamPath(domain.StreamLayoutSharded, tx.Collection, tx.DocID),
			TxBytes:    txBytes,
			TxHash:     hash.SHA256{}.SumHex(txBytes),
			Tx:         tx,
		})
		if err != nil {
			t.Fatalf("PutTx: %v", err)
		}
		commits = append(commits, result.CommitHash)
	}
	return commits
}

func doctorTestRepo(t *testing.T) (string, *Store) {
	t.Helper()
	repoDir := t.TempDir()
	store := NewStore()
	if err := store.Init(context.Background(), repoDir); err != nil {
		t.Fatalf("Init: %v", err)
	}
	return repoDir, store
}

func TestInspectorCollectsLocalFacts(t *testing.T) {
	ctx := context.Background()
	repoDir, store := doctorTestRepo(t)
	commits := doctorTestCommits(t, store, repoDir, 2)
	if err := store.WriteManifest(ctx, repoDir, domain.Manifest{Version: 2, Name: "doc", StreamLayout: domain.StreamLayoutSharded, HistoryMode: domain.HistoryModeAppend}); err != nil {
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

	facts, err := testRuntime.NewInspector().Inspect(ctx, repoDir)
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

func TestInspectorReportsBrokenMainRef(t *testing.T) {
	ctx := context.Background()
	repoDir, store := doctorTestRepo(t)
	doctorTestCommits(t, store, repoDir, 1)
	mainPath := filepath.Join(repoDir, "refs", "heads", "main")

	if err := os.WriteFile(mainPath, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	facts, err := testRuntime.NewInspector().Inspect(ctx, repoDir)
	if err != nil {
		t.Fatalf("Inspect: %v", err)
	}
	if !strings.Contains(facts.Main.Error, "empty") {
		t.Fatalf("an empty main ref must be reported, got %+v", facts.Main)
	}

	if err := os.WriteFile(mainPath, []byte(strings.Repeat("e", 40)+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	facts, err = testRuntime.NewInspector().Inspect(ctx, repoDir)
	if err != nil {
		t.Fatalf("Inspect: %v", err)
	}
	if !facts.Main.Exists || !strings.Contains(facts.Main.Error, "cannot be read") {
		t.Fatalf("a main ref to a missing commit must be reported, got %+v", facts.Main)
	}
}

func TestInspectorEmptyRepositoryWithoutManifest(t *testing.T) {
	repoDir := newBareRepo(t)
	facts, err := testRuntime.NewInspector().Inspect(context.Background(), repoDir)
	if err != nil {
		t.Fatalf("Inspect: %v", err)
	}
	if facts.Main.Exists || facts.Main.Error != "" || facts.Manifest.Present || facts.GCAuto.Set {
		t.Fatalf("unexpected facts for an empty repository: %+v", facts)
	}
	if _, err := testRuntime.NewInspector().Inspect(context.Background(), t.TempDir()); err == nil {
		t.Fatal("expected an error for a directory that is not a repository")
	}
}

func TestInspectorRemoteAndSidecarLag(t *testing.T) {
	ctx := context.Background()
	repoDir, store := doctorTestRepo(t)
	commits := doctorTestCommits(t, store, repoDir, 3)
	inspector := testRuntime.NewInspector()

	remote, err := inspector.Remote(ctx, repoDir, commits[2])
	if err != nil || remote.Present {
		t.Fatalf("no tracking ref expected, got %+v err=%v", remote, err)
	}
	if err := testRuntime.updateRefCAS(repoDir, refUpdate{Name: doctorTrackingRef, Expected: plumbing.ZeroHash, Next: plumbing.NewHash(commits[0])}); err != nil {
		t.Fatalf("set tracking ref: %v", err)
	}
	remote, err = inspector.Remote(ctx, repoDir, commits[2])
	if err != nil || !remote.Present || remote.Ahead != 2 || remote.Behind != 0 {
		t.Fatalf("expected 2 ahead, got %+v err=%v", remote, err)
	}
	remote, err = inspector.Remote(ctx, repoDir, commits[0])
	if err != nil || remote.Ahead != 0 || remote.Behind != 0 {
		t.Fatalf("equal refs must compare without walking, got %+v err=%v", remote, err)
	}
	remote, err = inspector.Remote(ctx, repoDir, "")
	if err != nil || !remote.LocalMissing {
		t.Fatalf("missing local main must be reported, got %+v err=%v", remote, err)
	}

	lag, err := inspector.CommitsBehind(ctx, repoDir, commits[0], commits[2], 100)
	if err != nil || !lag.Found || lag.Commits != 2 || !lag.AncestorKnown {
		t.Fatalf("expected 2 commits behind, got %+v err=%v", lag, err)
	}
	lag, err = inspector.CommitsBehind(ctx, repoDir, commits[0], commits[2], 1)
	if err != nil || lag.Found || !lag.Truncated {
		t.Fatalf("expected a truncated walk, got %+v err=%v", lag, err)
	}
	lag, err = inspector.CommitsBehind(ctx, repoDir, strings.Repeat("d", 40), commits[2], 100)
	if err != nil || lag.AncestorKnown || lag.Found {
		t.Fatalf("expected an unknown ancestor, got %+v err=%v", lag, err)
	}

	head, err := ReadMainHead(repoDir)
	if err != nil || head != commits[2] {
		t.Fatalf("ReadMainHead = %q, %v; want %s", head, err, commits[2])
	}
	empty := newBareRepo(t)
	if head, err := ReadMainHead(empty); err != nil || head != "" {
		t.Fatalf("ReadMainHead(empty) = %q, %v", head, err)
	}
}

func TestDoctorServiceOnCraftedRepository(t *testing.T) {
	ctx := context.Background()
	repoDir, store := doctorTestRepo(t)
	doctorTestCommits(t, store, repoDir, 1)
	maintTestGarbage(t, repoDir, doctorapp.LooseObjectsWarn)
	lock := filepath.Join(repoDir, "refs", "heads", "main.lock")
	if err := os.WriteFile(lock, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-10 * time.Minute)
	if err := os.Chtimes(lock, old, old); err != nil {
		t.Fatal(err)
	}

	report, err := doctorapp.NewService(testRuntime.NewInspector(), nil, doctorTestClock{}).Diagnose(ctx, repoDir, doctorapp.Options{})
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

type doctorTestClock struct{}

func (doctorTestClock) Now() time.Time { return time.Now() }
