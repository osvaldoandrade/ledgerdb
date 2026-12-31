package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil"
)

// cliSyncIndexForTest fills the sidecar db from repo with index sync, in
// state mode, without fetching, through cliInvokeForTest, and fails the test
// when the sync fails.
//
// Time: O(n) | Space: O(b), where n is the size of the history to index and
// b that of a batch of 200 commits.
func cliSyncIndexForTest(t *testing.T, repo, db string) {
	t.Helper()
	code, _, stderr := cliInvokeForTest(t, "--repo", repo, "--json", "index", "sync", "--db", db,
		"--mode", "state", "--fetch=false", "--fast", "--batch-commits", "200")
	if code != 0 {
		t.Fatalf("index sync failed (%d): %s", code, stderr)
	}
}

// TestMaintenanceRunCommandPacksAndKeepsReadsWorking checks maintenance run
// on a repository of twenty writes: it consolidates the small packs the
// writes left (fewer packs and pending objects after), deletes a pack file
// an earlier version left without its index, runs its steps in order
// (pack-refs, reflog-expire, repack, prune, fsck, sqlite), records its run,
// and leaves a repository git fsck accepts. Reads through a handle warmed
// before the repack, and new writes, keep working: serve repacks under
// handles that stay open.
func TestMaintenanceRunCommandPacksAndKeepsReadsWorking(t *testing.T) {
	testutil.RequireGitOnPath(t)
	repo := cliInitRepoForTest(t)
	for i := 0; i < 20; i++ {
		cliPutDocForTest(t, repo, "notes", fmt.Sprintf("n%02d", i), fmt.Sprintf(`{"i":%d}`, i))
	}
	db := filepath.Join(t.TempDir(), "index.db")
	cliSyncIndexForTest(t, repo, db)
	// Warm the handle that the process of testDeps caches, before repacking.
	if code, _, stderr := cliInvokeForTest(t, "--repo", repo, "--json", "doc", "get", "notes", "n00"); code != 0 {
		t.Fatalf("get before maintenance: %s", stderr)
	}
	// A pack file an earlier version left without its index, two hours ago.
	orphan := filepath.Join(repo, "objects", "pack", "pack-"+strings.Repeat("0", 40)+".pack")
	if err := os.WriteFile(orphan, []byte("left behind"), 0o644); err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-2 * time.Hour)
	if err := os.Chtimes(orphan, old, old); err != nil {
		t.Fatal(err)
	}

	code, stdout, stderr := cliInvokeForTest(t, "--repo", repo, "--json", "maintenance", "run", "--db", db, "--fsck")
	if code != 0 {
		t.Fatalf("maintenance run failed (%d): %s", code, stderr)
	}
	var out maintenanceRunOutput
	if err := json.Unmarshal([]byte(stdout), &out); err != nil {
		t.Fatalf("unexpected output %q: %v", stdout, err)
	}
	if !strings.Contains(stdout, `"orphan_packs_removed": 1`) {
		t.Fatalf("output does not report the orphaned pack file it removed: %s", stdout)
	}
	if _, err := os.Stat(orphan); !os.IsNotExist(err) {
		t.Fatalf("the orphaned pack file is still there: %v", err)
	}
	// Writes store their objects in small packs: maintenance consolidates
	// them (and anything loose).
	if out.Status != "ok" || out.Repo == "" || out.Before.PendingObjects < 100 || out.After.Packs == 0 ||
		out.After.Packs >= out.Before.Packs || out.After.PendingObjects >= out.Before.PendingObjects {
		t.Fatalf("unexpected result %+v", out)
	}
	if out.Strategy == gitrepo.RepackGeometric && out.After.LooseObjects != 0 {
		t.Fatalf("geometric repack must leave nothing loose: %+v", out.After)
	}
	names := make([]string, 0, len(out.Steps))
	for _, step := range out.Steps {
		names = append(names, step.Name)
	}
	if got := strings.Join(names, ","); got != "pack-refs,reflog-expire,repack,prune,fsck,sqlite" {
		t.Fatalf("unexpected steps %s", got)
	}
	if out.Fsck == nil || !out.Fsck.OK || out.SQLite == nil || out.SQLite.Skipped || !out.SQLite.Optimized {
		t.Fatalf("unexpected fsck/sqlite results %+v %+v", out.Fsck, out.SQLite)
	}
	if fsck, err := exec.Command("git", "-C", repo, "fsck", "--full", "--no-dangling").CombinedOutput(); err != nil {
		t.Fatalf("git fsck after maintenance: %v: %s", err, fsck)
	}
	if _, err := os.Stat(filepath.Join(repo, domain.MaintenanceRecordFile)); err != nil {
		t.Fatalf("maintenance record missing: %v", err)
	}

	// Reads (warm handle) and writes keep working on the packed repository.
	for _, id := range []string{"n00", "n19"} {
		if code, stdout, stderr := cliInvokeForTest(t, "--repo", repo, "--json", "doc", "get", "notes", id); code != 0 || !strings.Contains(stdout, `"i"`) {
			t.Fatalf("get %s after maintenance (%d): %s", id, code, stderr)
		}
	}
	cliPutDocForTest(t, repo, "notes", "after", `{"after":true}`)

	code, stdout, _ = cliInvokeForTest(t, "--repo", repo, "maintenance", "run")
	if code != 0 || !strings.Contains(stdout, "Maintenance") || !strings.Contains(stdout, "Loose objects:") {
		t.Fatalf("unexpected text output (%d): %q", code, stdout)
	}
}

// TestMaintenanceRunIgnoresBrokenManifestAndReportsBusy checks that
// maintenance run needs no manifest (a broken db.yaml does not stop it),
// fails with a busy error and prints nothing while a writer holds the
// repository lock, and fails on a directory that is no repository without
// creating a lock file there.
func TestMaintenanceRunIgnoresBrokenManifestAndReportsBusy(t *testing.T) {
	testutil.RequireGitOnPath(t)
	repo := cliInitRepoForTest(t)
	cliPutDocForTest(t, repo, "c", "d", `{"x":1}`)
	if err := os.WriteFile(filepath.Join(repo, "db.yaml"), []byte("version: not-a-number\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	// Maintenance does not need the manifest, so a broken one must not block it.
	if code, _, stderr := cliInvokeForTest(t, "--repo", repo, "--json", "maintenance", "run"); code != 0 {
		t.Fatalf("maintenance must not depend on db.yaml (%d): %s", code, stderr)
	}

	writer, err := gitrepo.LockRepoShared(context.Background(), repo, time.Second)
	if err != nil {
		t.Fatalf("shared lock: %v", err)
	}
	code, stdout, stderr := cliInvokeForTest(t, "--repo", repo, "--json", "maintenance", "run", "--lock-timeout", "50ms")
	_ = writer.Unlock()
	if code == 0 || stdout != "" {
		t.Fatalf("maintenance must not run while a writer holds the lock, got %d %q", code, stdout)
	}
	if _, message := cliDecodeErrorForTest(t, stderr); !strings.Contains(message, "busy") {
		t.Fatalf("expected a busy error, got %q", stderr)
	}

	notRepo := t.TempDir()
	if code, _, _ := cliInvokeForTest(t, "--repo", notRepo, "--json", "maintenance", "run"); code == 0 {
		t.Fatal("maintenance of a non-repository must fail")
	}
	if _, err := os.Stat(filepath.Join(notRepo, domain.RepoLockFile)); !os.IsNotExist(err) {
		t.Fatalf("no lock file may be created outside a repository, stat err=%v", err)
	}
}
