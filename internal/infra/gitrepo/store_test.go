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
	"github.com/osvaldoandrade/ledgerdb/internal/testutil"
)

// TestInitConfiguresMaintenanceDefaults checks the git configuration Init
// writes: gc.auto 0 and receive.autogc false (git must not gc on its own,
// outside the repository lock), core.logAllRefUpdates true (a reflog to
// recover from) and core.bare true, all kept when a later write of the
// configuration through go-git adds a remote; and, when git is installed,
// that git reads the same values.
func TestInitConfiguresMaintenanceDefaults(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	repoDir := t.TempDir()
	store := NewStore(repoDir)
	if err := store.Init(ctx); err != nil {
		t.Fatalf("Init returned error: %v", err)
	}
	// Later config writes through go-git (e.g. adding the remote) must keep
	// the settings.
	if err := store.SetRemote(ctx, "origin", "https://example.com/repo.git"); err != nil {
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
	rt := requireGit(t)
	for key, value := range map[string]string{"gc.auto": "0", "receive.autogc": "false", "core.logallrefupdates": "true"} {
		out, err := gitCommand(rt, "-C", repoDir, "config", "--get", key).Output()
		if err != nil || strings.TrimSpace(string(out)) != value {
			t.Errorf("git config %s = %q (%v), want %q", key, out, err, value)
		}
	}
}

// TestInitPointsHEADAtMain checks that the HEAD of a new repository names
// refs/heads/main, the only branch LedgerDB writes, so that plain git tools
// (log, clone) show the ledger rather than an empty master.
func TestInitPointsHEADAtMain(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dir := t.TempDir()
	store := NewStore(dir)
	if err := store.Init(ctx); err != nil {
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

// TestCloneAppliesRepoDefaults checks that a clone gets the maintenance
// settings of a new repository (gc.auto 0, as git reads it), so that git
// does not gc a cloned replica on its own either.
func TestCloneAppliesRepoDefaults(t *testing.T) {
	t.Parallel()
	testutil.RequireGitOnPath(t)
	ctx := context.Background()
	src := t.TempDir()
	store := NewStore(src)
	if err := store.Init(ctx); err != nil {
		t.Fatalf("Init: %v", err)
	}
	writeTx(t, ctx, store, domain.Transaction{
		TxID: "01HCLONEDEF", Timestamp: 1, Collection: "c", DocID: "d",
		Op: domain.TxOpPut, Snapshot: []byte(`{"a":1}`),
	})
	dst := filepath.Join(t.TempDir(), "clone")
	if err := testRuntime.Clone(ctx, src, dst); err != nil {
		t.Fatalf("Clone: %v", err)
	}
	out, err := exec.Command("git", "-C", dst, "config", "--get", "gc.auto").Output()
	if err != nil || strings.TrimSpace(string(out)) != "0" {
		t.Fatalf("gc.auto in clone = %q (%v), want 0", out, err)
	}
}

// TestStatusReportsMainWhenLegacyHEADPointsAtMaster checks that LoadStatus
// reports main as the head even when HEAD names refs/heads/master, as in
// repositories made by older releases: status must show the ledger's branch
// rather than a repository without commits.
func TestStatusReportsMainWhenLegacyHEADPointsAtMaster(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dir := t.TempDir()
	store := NewStore(dir)
	if err := store.Init(ctx); err != nil {
		t.Fatalf("Init: %v", err)
	}
	// Simulate a repository created by an older release.
	if err := os.WriteFile(filepath.Join(dir, "HEAD"), []byte("ref: refs/heads/master\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	writeTx(t, ctx, store, domain.Transaction{
		TxID: "01HSTATUS01", Timestamp: 1, Collection: "c", DocID: "d",
		Op: domain.TxOpPut, Snapshot: []byte(`{"a":1}`),
	})
	status, err := store.LoadStatus(ctx)
	if err != nil {
		t.Fatalf("LoadStatus: %v", err)
	}
	if !status.HasHead || status.HeadHash == "" {
		t.Fatalf("expected main to be reported as head, got %+v", status)
	}
}
