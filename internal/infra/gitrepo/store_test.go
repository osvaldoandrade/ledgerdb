package gitrepo

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/go-git/go-git/v5"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

func TestInitConfiguresMaintenanceDefaults(t *testing.T) {
	ctx := context.Background()
	repoDir := t.TempDir()
	store := NewStore()
	if err := store.Init(ctx, repoDir); err != nil {
		t.Fatalf("Init returned error: %v", err)
	}
	// Later config writes through go-git (e.g. adding the remote) must keep
	// the settings.
	if err := store.SetRemote(ctx, repoDir, "origin", "https://example.com/repo.git"); err != nil {
		t.Fatalf("SetRemote returned error: %v", err)
	}

	repo, err := git.PlainOpen(repoDir)
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := repo.Config()
	if err != nil {
		t.Fatal(err)
	}
	want := map[[2]string]string{
		{"gc", "auto"}:               "0",
		{"receive", "autogc"}:        "false",
		{"core", "logAllRefUpdates"}: "true",
		{"core", "bare"}:             "true",
	}
	for key, value := range want {
		if got := cfg.Raw.Section(key[0]).Option(key[1]); got != value {
			t.Errorf("%s.%s = %q, want %q", key[0], key[1], got, value)
		}
	}
	if len(cfg.Remotes) != 1 {
		t.Fatalf("remote not configured: %+v", cfg.Remotes)
	}

	if _, err := exec.LookPath("git"); err != nil {
		return
	}
	requireGit(t)
	for key, value := range map[string]string{"gc.auto": "0", "receive.autogc": "false", "core.logallrefupdates": "true"} {
		out, err := exec.Command("git", "-C", repoDir, "config", "--get", key).Output()
		if err != nil || strings.TrimSpace(string(out)) != value {
			t.Errorf("git config %s = %q (%v), want %q", key, out, err, value)
		}
	}
}

func TestInitPointsHEADAtMain(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	store := NewStore()
	if err := store.Init(ctx, dir); err != nil {
		t.Fatalf("Init: %v", err)
	}
	data, err := os.ReadFile(filepath.Join(dir, "HEAD"))
	if err != nil {
		t.Fatalf("read HEAD: %v", err)
	}
	if strings.TrimSpace(string(data)) != "ref: refs/heads/main" {
		t.Fatalf("HEAD = %q, want ref: refs/heads/main", data)
	}
}

func TestCloneAppliesRepoDefaults(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git binary not available")
	}
	ctx := context.Background()
	src := t.TempDir()
	store := NewStore()
	if err := store.Init(ctx, src); err != nil {
		t.Fatalf("Init: %v", err)
	}
	writeTx(t, ctx, store, src, domain.Transaction{
		TxID: "01HCLONEDEF", Timestamp: 1, Collection: "c", DocID: "d",
		Op: domain.TxOpPut, Snapshot: []byte(`{"a":1}`),
	})
	dst := filepath.Join(t.TempDir(), "clone")
	if err := store.Clone(ctx, src, dst); err != nil {
		t.Fatalf("Clone: %v", err)
	}
	out, err := exec.Command("git", "-C", dst, "config", "--get", "gc.auto").Output()
	if err != nil || strings.TrimSpace(string(out)) != "0" {
		t.Fatalf("gc.auto in clone = %q (%v), want 0", out, err)
	}
}

func TestStatusReportsMainWhenLegacyHEADPointsAtMaster(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	store := NewStore()
	if err := store.Init(ctx, dir); err != nil {
		t.Fatalf("Init: %v", err)
	}
	// Simulate a repository created by an older release.
	if err := os.WriteFile(filepath.Join(dir, "HEAD"), []byte("ref: refs/heads/master\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	writeTx(t, ctx, store, dir, domain.Transaction{
		TxID: "01HSTATUS01", Timestamp: 1, Collection: "c", DocID: "d",
		Op: domain.TxOpPut, Snapshot: []byte(`{"a":1}`),
	})
	status, err := store.LoadStatus(ctx, dir)
	if err != nil {
		t.Fatalf("LoadStatus: %v", err)
	}
	if !status.HasHead || status.HeadHash == "" {
		t.Fatalf("expected main to be reported as head, got %+v", status)
	}
}
