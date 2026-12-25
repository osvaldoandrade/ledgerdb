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
)

func newMaintenanceTestClient(t *testing.T) *Client {
	t.Helper()
	ctx := context.Background()
	repo := filepath.Join(t.TempDir(), "repo")
	store := process.Git.NewStore(gitrepo.StoreOptions{})
	if err := store.Init(ctx, repo); err != nil {
		t.Fatalf("init: %v", err)
	}
	manifest := domain.Manifest{Version: 2, Name: "sdk", StreamLayout: domain.StreamLayoutSharded, HistoryMode: domain.HistoryModeAppend}
	if err := store.WriteManifest(ctx, repo, manifest); err != nil {
		t.Fatalf("manifest: %v", err)
	}
	cfg := DefaultConfig(repo)
	cfg.AutoSync = false
	cfg.Index.DBPath = filepath.Join(t.TempDir(), "index.db")
	client, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client
}

func TestClientMaintainPacksAndKeepsDocumentsReadable(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git binary not available")
	}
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
