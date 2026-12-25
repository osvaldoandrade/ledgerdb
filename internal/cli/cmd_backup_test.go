package cli

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"database/sql"
	"encoding/json"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	_ "modernc.org/sqlite"
)

type backupCLIResult struct {
	stdout string
	stderr string
	code   int
}

// runBackupCLI executes the real command tree in-process the way Execute
// does, without reading os.Args or exiting.
func runBackupCLI(t *testing.T, args ...string) backupCLIResult {
	t.Helper()
	cmd := newTestRootCmd()
	var stdout, stderr bytes.Buffer
	cmd.SetOut(&stdout)
	cmd.SetErr(&stderr)
	cmd.SetArgs(args)
	code := 0
	if err := cmd.ExecuteContext(context.Background()); err != nil {
		exitErr := NormalizeError(err)
		_ = writeCLIError(&stderr, exitErr, slices.Contains(args, "--json"))
		code = exitErr.Code
	}
	return backupCLIResult{stdout: stdout.String(), stderr: stderr.String(), code: code}
}

func mustRunBackupCLI(t *testing.T, args ...string) backupCLIResult {
	t.Helper()
	res := runBackupCLI(t, args...)
	if res.code != 0 {
		t.Fatalf("ledgerdb %s: exit %d\nstdout: %s\nstderr: %s", strings.Join(args, " "), res.code, res.stdout, res.stderr)
	}
	return res
}

func decodeBackupJSON[T any](t *testing.T, data string) T {
	t.Helper()
	var out T
	if err := json.Unmarshal([]byte(data), &out); err != nil {
		t.Fatalf("decode %q: %v", data, err)
	}
	return out
}

func requireGitForBackupCLI(t *testing.T) {
	t.Helper()
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git binary not available")
	}
}

// newBackupTestRepo creates a sharded repository with a collection (schema +
// index), two documents and a migration file.
func newBackupTestRepo(t *testing.T) string {
	t.Helper()
	repo := filepath.Join(t.TempDir(), "repo")
	mustRunBackupCLI(t, "--repo", repo, "init", "--name", "backup-e2e", "--layout", "sharded", "--history-mode", "append")
	schema := filepath.Join(t.TempDir(), "users.schema.json")
	if err := os.WriteFile(schema, []byte(`{"type":"object"}`), 0o644); err != nil {
		t.Fatal(err)
	}
	mustRunBackupCLI(t, "--repo", repo, "--sync=false", "collection", "apply", "users", "--schema", schema, "--indexes", "kind")
	mustRunBackupCLI(t, "--repo", repo, "--sync=false", "doc", "put", "users", "alice", "--payload", `{"kind":"person","name":"Alice"}`)
	mustRunBackupCLI(t, "--repo", repo, "--sync=false", "doc", "put", "users", "bob", "--payload", `{"kind":"person","name":"Bob"}`)
	migrations := filepath.Join(repo, "migrations")
	if err := os.MkdirAll(migrations, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(migrations, "0001_add_status.json"), []byte(`{"collection":"users","indexes":["status"]}`), 0o644); err != nil {
		t.Fatal(err)
	}
	return repo
}

func TestBackupVerifyRestoreEndToEnd(t *testing.T) {
	requireGitForBackupCLI(t)
	repo := newBackupTestRepo(t)
	archive := filepath.Join(t.TempDir(), "backup.tar.gz")

	backup := decodeBackupJSON[backupOutput](t, mustRunBackupCLI(t, "--repo", repo, "--json", "backup", "-o", archive).stdout)
	if backup.FormatVersion != 2 || backup.Files != 5 || backup.LedgerDBVersion == "" {
		t.Fatalf("unexpected backup output %+v", backup)
	}

	verify := decodeBackupJSON[backupVerifyOutput](t, mustRunBackupCLI(t, "--json", "backup", "verify", archive).stdout)
	if !verify.Valid || verify.Streams != 2 || verify.IntegrityValid != 2 || verify.VerifiedFiles != 5 || verify.RestoredFiles != 4 {
		t.Fatalf("unexpected verify output %+v", verify)
	}

	target := filepath.Join(t.TempDir(), "restored")
	restore := decodeBackupJSON[restoreOutput](t, mustRunBackupCLI(t, "--json", "restore", "-i", archive, "--target", target).stdout)
	wantFiles := []string{"collections/users/indexes.json", "collections/users/schema.json", "db.yaml", "migrations/0001_add_status.json"}
	if !slices.Equal(restore.RestoredFiles, wantFiles) {
		t.Fatalf("restored files = %v, want %v", restore.RestoredFiles, wantFiles)
	}
	if restore.IntegrityValid != 2 || restore.SidecarRestored || len(restore.Notes) == 0 {
		t.Fatalf("unexpected restore output %+v", restore)
	}
	for _, rel := range wantFiles {
		want, err := os.ReadFile(filepath.Join(repo, filepath.FromSlash(rel)))
		if err != nil {
			t.Fatal(err)
		}
		got, err := os.ReadFile(filepath.Join(target, filepath.FromSlash(rel)))
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("%s differs after restore (%v)", rel, err)
		}
	}

	got := mustRunBackupCLI(t, "--repo", target, "--json", "doc", "get", "users", "alice")
	if !strings.Contains(got.stdout, "Alice") {
		t.Fatalf("restored document not readable: %s", got.stdout)
	}
	integrity := mustRunBackupCLI(t, "--repo", target, "--json", "integrity", "verify", "--deep")
	if !strings.Contains(integrity.stdout, `"valid": 2`) {
		t.Fatalf("restored repository failed verification: %s", integrity.stdout)
	}
}

func TestBackupVerifyRejectsDamagedArchives(t *testing.T) {
	requireGitForBackupCLI(t)
	repo := newBackupTestRepo(t)
	archive := filepath.Join(t.TempDir(), "backup.tar.gz")
	mustRunBackupCLI(t, "--repo", repo, "backup", "-o", archive)

	tampered := rewriteBackupEntry(t, archive, "repo/collections/users/schema.json", func(data []byte) []byte {
		return bytes.ReplaceAll(data, []byte("object"), []byte("OBJECT"))
	})
	res := runBackupCLI(t, "--json", "backup", "verify", tampered)
	if res.code != ExitInvalid || !strings.Contains(res.stderr, "sha256 mismatch") {
		t.Fatalf("tampered archive: exit %d stderr %s", res.code, res.stderr)
	}
	if res.stdout != "" {
		t.Fatalf("an invalid archive must not print a report: %s", res.stdout)
	}

	data, err := os.ReadFile(archive)
	if err != nil {
		t.Fatal(err)
	}
	truncated := filepath.Join(t.TempDir(), "truncated.tar.gz")
	if err := os.WriteFile(truncated, data[:len(data)/2], 0o644); err != nil {
		t.Fatal(err)
	}
	if res := runBackupCLI(t, "backup", "verify", truncated); res.code != ExitInvalid {
		t.Fatalf("truncated archive: exit %d stderr %s", res.code, res.stderr)
	}
}

// rewriteBackupEntry copies an archive, transforming one entry and keeping
// backup.json as it was, which is what tampering or bit rot looks like.
func rewriteBackupEntry(t *testing.T, archive, name string, transform func([]byte) []byte) string {
	t.Helper()
	in, err := os.Open(archive)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = in.Close() }()
	gz, err := gzip.NewReader(in)
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	gw := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gw)
	tr := tar.NewReader(gz)
	for {
		header, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		data, err := io.ReadAll(tr)
		if err != nil {
			t.Fatal(err)
		}
		if header.Name == name {
			data = transform(data)
			header.Size = int64(len(data))
		}
		if err := tw.WriteHeader(header); err != nil {
			t.Fatal(err)
		}
		if _, err := tw.Write(data); err != nil {
			t.Fatal(err)
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gw.Close(); err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(t.TempDir(), "tampered.tar.gz")
	if err := os.WriteFile(out, buf.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
	return out
}

// Backups are verified where they are stored, outside any repository. The
// root hook loads db.yaml from --repo (default "."), so a stray or broken
// db.yaml in the working directory must not affect `backup verify`.
func TestBackupVerifyDoesNotNeedARepository(t *testing.T) {
	requireGitForBackupCLI(t)
	repo := newBackupTestRepo(t)
	archive := filepath.Join(t.TempDir(), "backup.tar.gz")
	mustRunBackupCLI(t, "--repo", repo, "backup", "-o", archive)

	elsewhere := t.TempDir()
	if err := os.WriteFile(filepath.Join(elsewhere, "db.yaml"), []byte("version: not-a-number\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Chdir(elsewhere)
	res := mustRunBackupCLI(t, "backup", "verify", archive)
	if !strings.Contains(res.stdout, "OK") || !strings.Contains(res.stdout, "2/2 streams valid") {
		t.Fatalf("unexpected human output:\n%s", res.stdout)
	}
}

// The old backup copied the live SQLite file byte by byte; with WAL the
// newest commits were missing (or torn). The archived sidecar must be a
// consistent snapshot that opens and contains every committed row.
func TestBackupSnapshotsLiveWALSidecar(t *testing.T) {
	requireGitForBackupCLI(t)
	repo := newBackupTestRepo(t)
	sidecar := filepath.Join(t.TempDir(), "index.db")
	mustRunBackupCLI(t, "--repo", repo, "index", "sync", "--db", sidecar, "--mode", "state", "--fast", "--fetch=false")

	live, err := sql.Open("sqlite", sidecar)
	if err != nil {
		t.Fatal(err)
	}
	live.SetMaxOpenConns(1)
	defer func() { _ = live.Close() }()
	for _, stmt := range []string{
		"PRAGMA journal_mode = WAL",
		"PRAGMA wal_autocheckpoint = 0",
		"CREATE TABLE backup_probe (n INTEGER)",
		"INSERT INTO backup_probe VALUES (1), (2), (3)",
	} {
		if _, err := live.Exec(stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
	if info, err := os.Stat(sidecar + "-wal"); err != nil || info.Size() == 0 {
		t.Fatalf("expected committed rows in the WAL (%v)", err)
	}

	archive := filepath.Join(t.TempDir(), "backup.tar.gz")
	out := decodeBackupJSON[backupOutput](t, mustRunBackupCLI(t, "--repo", repo, "--json", "backup", "-o", archive,
		"--include-sidecar", "--sidecar-path", sidecar).stdout)
	if !out.IncludesSidecar {
		t.Fatal("expected includes_sidecar")
	}

	snapshot := extractBackupEntry(t, archive, "sidecar/index.db")
	db, err := sql.Open("sqlite", snapshot)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	var probes, docs int
	var lastCommit string
	if err := db.QueryRow("SELECT count(*) FROM backup_probe").Scan(&probes); err != nil {
		t.Fatalf("snapshot misses rows committed to the WAL: %v", err)
	}
	if err := db.QueryRow("SELECT last_commit FROM ledger_index_state WHERE id = 1").Scan(&lastCommit); err != nil {
		t.Fatal(err)
	}
	var table string
	if err := db.QueryRow("SELECT table_name FROM collection_registry WHERE collection = 'users'").Scan(&table); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(`SELECT count(*) FROM "` + table + `"`).Scan(&docs); err != nil {
		t.Fatal(err)
	}
	if probes != 3 || docs != 2 || lastCommit == "" {
		t.Fatalf("snapshot content: probes=%d docs=%d last_commit=%q", probes, docs, lastCommit)
	}
	var check string
	if err := db.QueryRow("PRAGMA integrity_check").Scan(&check); err != nil || check != "ok" {
		t.Fatalf("snapshot integrity_check = %q (%v)", check, err)
	}

	verify := decodeBackupJSON[backupVerifyOutput](t, mustRunBackupCLI(t, "--json", "backup", "verify", archive).stdout)
	if !verify.Valid || !verify.IncludesSidecar {
		t.Fatalf("unexpected verify output %+v", verify)
	}
	target := filepath.Join(t.TempDir(), "restored")
	restore := decodeBackupJSON[restoreOutput](t, mustRunBackupCLI(t, "--json", "restore", "-i", archive, "--target", target).stdout)
	if restore.SidecarRestored || !restore.SidecarInBackup || !strings.Contains(strings.Join(restore.Notes, " "), "index sync") {
		t.Fatalf("restore must say the sidecar was not restored: %+v", restore)
	}
}

func extractBackupEntry(t *testing.T, archive, name string) string {
	t.Helper()
	f, err := os.Open(archive)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	gz, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	tr := tar.NewReader(gz)
	for {
		header, err := tr.Next()
		if err == io.EOF {
			t.Fatalf("archive has no %s", name)
		}
		if err != nil {
			t.Fatal(err)
		}
		if header.Name != name {
			continue
		}
		dst := filepath.Join(t.TempDir(), filepath.Base(name))
		data, err := io.ReadAll(tr)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(dst, data, 0o644); err != nil {
			t.Fatal(err)
		}
		return dst
	}
}

func TestBackupSidecarFlagsMustBeUsedTogether(t *testing.T) {
	requireGitForBackupCLI(t)
	repo := newBackupTestRepo(t)
	dir := t.TempDir()
	cases := [][]string{
		{"--repo", repo, "backup", "-o", filepath.Join(dir, "a.tgz"), "--include-sidecar"},
		{"--repo", repo, "backup", "-o", filepath.Join(dir, "b.tgz"), "--sidecar-path", filepath.Join(dir, "index.db")},
	}
	for _, args := range cases {
		if res := runBackupCLI(t, args...); res.code == 0 {
			t.Fatalf("ledgerdb %v must fail instead of silently skipping the sidecar", args)
		}
	}
	if names, _ := os.ReadDir(dir); len(names) != 0 {
		t.Fatalf("no archive may be written: %v", names)
	}
}

func TestBackupRejectsUnknownArguments(t *testing.T) {
	requireGitForBackupCLI(t)
	repo := newBackupTestRepo(t)
	t.Chdir(t.TempDir())
	// A mistyped subcommand must not silently create a backup.
	if res := runBackupCLI(t, "--repo", repo, "backup", "verfy", "x.tgz"); res.code == 0 {
		t.Fatal("expected an error for an unknown backup argument")
	}
	if names, _ := os.ReadDir("."); len(names) != 0 {
		t.Fatalf("a backup was created: %v", names)
	}
}

func TestTruncateSaysNoDataIsRemoved(t *testing.T) {
	requireGitForBackupCLI(t)
	repo := newBackupTestRepo(t)
	mustRunBackupCLI(t, "--repo", repo, "--sync=false", "doc", "put", "users", "alice", "--payload", `{"kind":"person","name":"Alice v2"}`)
	mainBefore := backupTestMainHash(t, repo)

	dry := decodeBackupJSON[truncateOutput](t, mustRunBackupCLI(t, "--repo", repo, "--json", "truncate", "--before", "2100-01-01T00:00:00Z", "--dry-run").stdout)
	if dry.Status != truncateStatusDryRun || dry.DataRemoved || dry.Execution != nil {
		t.Fatalf("unexpected dry-run output %+v", dry)
	}

	res := decodeBackupJSON[truncateOutput](t, mustRunBackupCLI(t, "--repo", repo, "--json", "truncate", "--before", "2100-01-01T00:00:00Z", "--yes").stdout)
	if res.Status != truncateStatusRecorded || res.DataRemoved {
		t.Fatalf("unexpected status %+v", res)
	}
	if res.Execution == nil || res.Execution.PlanCommit == "" || len(res.Plan.Streams) != 1 || res.Plan.Streams[0].DroppedTx != 1 {
		t.Fatalf("unexpected plan/execution %+v", res)
	}
	if after := backupTestMainHash(t, repo); after != mainBefore {
		t.Fatalf("truncate moved main: %s -> %s", mainBefore, after)
	}
	integrity := mustRunBackupCLI(t, "--repo", repo, "--json", "integrity", "verify", "--deep")
	if !strings.Contains(integrity.stdout, `"valid": 2`) {
		t.Fatalf("history changed after truncate: %s", integrity.stdout)
	}

	human := mustRunBackupCLI(t, "--repo", repo, "truncate", "--before", "2100-01-01T00:00:00Z", "--dry-run")
	if !strings.Contains(human.stdout, "no data removed") {
		t.Fatalf("human output must say no data is removed:\n%s", human.stdout)
	}
	help := mustRunBackupCLI(t, "truncate", "--help")
	if !strings.Contains(help.stdout, "no data is removed") || strings.Contains(help.stdout, "Drop history") {
		t.Fatalf("help text is not honest:\n%s", help.stdout)
	}
}

func backupTestMainHash(t *testing.T, repoPath string) plumbing.Hash {
	t.Helper()
	repo, err := git.PlainOpen(repoPath)
	if err != nil {
		t.Fatal(err)
	}
	ref, err := repo.Reference(plumbing.NewBranchReferenceName("main"), true)
	if err != nil {
		t.Fatal(err)
	}
	return ref.Hash()
}
