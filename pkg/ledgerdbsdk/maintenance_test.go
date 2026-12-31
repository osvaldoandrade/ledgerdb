package ledgerdbsdk

import (
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil"
)

// newMaintenanceTestClient returns a client, closed when the test ends, of a
// new bare sharded/append repository without documents, whose sidecar file
// is not created yet. It fails the test with t.Fatalf when a step fails.
//
// Unlike newFormatTestRepo with offlineTestConfig, it puts the sidecar in a
// temporary directory of its own, outside the repository, leaves Index.Fetch
// on (the repository has no origin, so a sync fetches nothing) and writes a
// db.yaml with another name and no creation time. The maintenance tests
// check Doctor and Maintain on this setup, so it is kept rather than merged
// into those helpers; only the client comes from newFormatTestClient.
//
// Time: O(1) | Space: O(1): a fixed set of directories and files.
func newMaintenanceTestClient(t *testing.T) *Client {
	t.Helper()
	ctx := context.Background()
	repo := filepath.Join(t.TempDir(), "repo")
	store := process().Git.NewStore(repo, gitrepo.StoreOptions{Durability: domain.DurabilityRelaxed})
	if err := store.Init(ctx); err != nil {
		t.Fatalf("init: %v", err)
	}
	manifest := domain.Manifest{Version: 2, Name: "sdk", StreamLayout: domain.StreamLayoutSharded, HistoryMode: domain.HistoryModeAppend}
	if err := store.WriteManifest(ctx, manifest); err != nil {
		t.Fatalf("manifest: %v", err)
	}
	cfg := DefaultConfig(repo)
	cfg.AutoSync = false
	cfg.Index.DBPath = filepath.Join(t.TempDir(), "index.db")
	return newFormatTestClient(t, cfg)
}

// TestClientMaintainPacksAndKeepsDocumentsReadable checks Maintain end to
// end on a repository of fifteen writes with a synced sidecar: it leaves
// fewer objects to consolidate (PendingObjects) and fewer packs than it
// found, runs fsck and maintains the sidecar, every document still reads
// back, and Doctor then reports the maintenance, no loose-object problem and
// a sidecar at main. Maintain runs git, so the test is skipped without git
// on PATH, and the git it runs does not read the developer's configuration
// (testutil.RequireGit).
func TestClientMaintainPacksAndKeepsDocumentsReadable(t *testing.T) {
	testutil.RequireGit(t)
	ctx := context.Background()
	client := newMaintenanceTestClient(t)
	for i := 0; i < 15; i++ {
		if _, err := client.PutJSON(ctx, "items", fmt.Sprintf("i%02d", i), map[string]int{"i": i}); err != nil {
			t.Fatalf("put: %v", err)
		}
	}
	if err := client.OpenIndex(ctx); err != nil {
		t.Fatalf("OpenIndex: %v", err)
	}
	if _, err := client.SyncIndex(ctx); err != nil {
		t.Fatalf("SyncIndex: %v", err)
	}

	result, err := client.Maintain(ctx, MaintainOptions{Fsck: true})
	if err != nil {
		t.Fatalf("Maintain: %v", err)
	}
	if result.Status != "ok" || result.Before.PendingObjects == 0 || result.After.PendingObjects >= result.Before.PendingObjects ||
		result.After.Packs >= result.Before.Packs {
		t.Fatalf("unexpected result %+v", result)
	}
	if !result.FsckRan || !result.FsckOK || !result.IndexMaintained || len(result.Steps) == 0 {
		t.Fatalf("expected fsck and index maintenance, got %+v", result)
	}
	for i := 0; i < 15; i++ {
		var value map[string]int
		if _, err := client.GetInto(ctx, "items", fmt.Sprintf("i%02d", i), &value); err != nil || value["i"] != i {
			t.Fatalf("get after maintenance: %v %v", value, err)
		}
	}

	report, err := client.Doctor(ctx)
	if err != nil {
		t.Fatalf("Doctor: %v", err)
	}
	if report.LastMaintenance == nil || report.LastMaintenance.Status != "ok" || report.MainHash == "" {
		t.Fatalf("unexpected report %+v", report)
	}
	if check, ok := report.Check("loose_objects"); !ok || check.Status != DoctorOK {
		t.Fatalf("loose objects must be ok after maintenance: %+v", check)
	}
	if report.Index == nil || report.Index.BehindCommits != 0 {
		t.Fatalf("the synced sidecar must be at main: %+v", report.Index)
	}
	if check, ok := report.Check("sidecar"); !ok || check.Status != DoctorOK {
		t.Fatalf("sidecar check = %+v", check)
	}
	if _, err := json.Marshal(report); err != nil {
		t.Fatalf("report must be serializable: %v", err)
	}
}

// TestClientDoctorWithoutIndexAndMaintainSkipIndex checks that Doctor on a
// new repository whose sidecar file does not exist reports no index and
// skips the sidecar check, finds main in order and no maintenance yet; and
// that Maintain with SkipIndex leaves the sidecar alone (no sqlite step) and
// runs no fsck. The Maintain half needs git on PATH and is left out without
// it.
func TestClientDoctorWithoutIndexAndMaintainSkipIndex(t *testing.T) {
	ctx := context.Background()
	client := newMaintenanceTestClient(t)
	report, err := client.Doctor(ctx)
	if err != nil {
		t.Fatalf("Doctor: %v", err)
	}
	if report.Index != nil {
		t.Fatalf("no sidecar was configured on disk, got %+v", report.Index)
	}
	if _, ok := report.Check("sidecar"); ok {
		t.Fatal("the sidecar check must be skipped without an index database")
	}
	if check, ok := report.Check("main_ref"); !ok || check.Status != DoctorOK {
		t.Fatalf("empty repository main_ref = %+v", check)
	}
	if report.LastMaintenance != nil {
		t.Fatal("maintenance never ran")
	}

	if _, err := exec.LookPath("git"); err != nil {
		return
	}
	testutil.RequireGit(t) // git is there: this keeps the developer's configuration out of it
	result, err := client.Maintain(ctx, MaintainOptions{SkipIndex: true})
	if err != nil {
		t.Fatalf("Maintain: %v", err)
	}
	for _, step := range result.Steps {
		if step.Name == "sqlite" {
			t.Fatalf("SkipIndex must not touch the sidecar: %+v", step)
		}
	}
	if result.IndexMaintained || result.FsckRan {
		t.Fatalf("unexpected result %+v", result)
	}
}
