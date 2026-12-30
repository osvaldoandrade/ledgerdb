package cli

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"database/sql"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	_ "modernc.org/sqlite"
)

// backupCLIResult is the outcome of runBackupCLI: what the command wrote to
// stdout and stderr, and its exit code.
type backupCLIResult struct {
	stdout string
	stderr string
	code   int
}

// runBackupCLI runs one invocation on a fresh command tree of a process of
// its own (newTestRootCmd) and renders a failure itself: NormalizeError's
// exit code, and the error on stderr, as JSON when "--json" is one of args.
// stdin is cobra's default, the process stdin.
//
// How it differs from the executor (cliInvokeForTest) and from invokeCLI:
// it decides on JSON from the literal argument, so "--json=true" renders
// text, and it knows no exitStatusError; the commands these tests run reach
// neither case.
//
// Time: O(c) | Space: O(o), where c is the cost of the command and o the
// size of its output.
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

// mustRunBackupCLI is runBackupCLI for an invocation that must succeed: it
// fails the test, with both streams, when the exit code is not 0.
//
// Time: O(c) | Space: O(o), where c is the cost of the command and o the
// size of its output.
func mustRunBackupCLI(t *testing.T, args ...string) backupCLIResult {
	t.Helper()
	res := runBackupCLI(t, args...)
	if res.code != 0 {
		t.Fatalf("ledgerdb %s: exit %d\nstdout: %s\nstderr: %s", strings.Join(args, " "), res.code, res.stdout, res.stderr)
	}
	return res
}

// newBackupTestRepo creates a sharded repository with a collection (schema +
// index), two documents and a migration file, so that a backup of it holds
// a file of each kind it archives besides the bundle: the schema and the
// indexes of a collection, db.yaml and a migration.
//
// Time: O(1) | Space: O(1): four invocations and two small files.
func newBackupTestRepo(t *testing.T) string {
	t.Helper()
	repo := filepath.Join(t.TempDir(), "repo")
	mustRunBackupCLI(t, "--repo", repo, "--durability", "relaxed", "init", "--name", "backup-e2e", "--layout", "sharded", "--history-mode", "append")
	schema := filepath.Join(t.TempDir(), "users.schema.json")
	if err := os.WriteFile(schema, []byte(`{"type":"object"}`), 0o644); err != nil {
		t.Fatal(err)
	}
	mustRunBackupCLI(t, "--repo", repo, "--sync=false", "--durability", "relaxed", "collection", "apply", "users", "--schema", schema, "--indexes", "kind")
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

// TestBackupVerifyRestoreEndToEnd checks the round trip of a backup: the
// archive records its format version, its files and the LedgerDB version
// that wrote it; backup verify finds every stream valid and every file
// intact; restore writes the same collection, manifest and migration files,
// byte for byte, and a repository whose documents read and verify.
func TestBackupVerifyRestoreEndToEnd(t *testing.T) {
	requireGitForCLITest(t)
	repo := newBackupTestRepo(t)
	archive := filepath.Join(t.TempDir(), "backup.tar.gz")

	backup := decodeJSON[backupOutput](t, mustRunBackupCLI(t, "--repo", repo, "--json", "backup", "-o", archive).stdout)
	if backup.FormatVersion != 2 || backup.Files != 5 || backup.LedgerDBVersion == "" {
		t.Fatalf("unexpected backup output %+v", backup)
	}

	verify := decodeJSON[backupVerifyOutput](t, mustRunBackupCLI(t, "--json", "backup", "verify", archive).stdout)
	if !verify.Valid || verify.Streams != 2 || verify.IntegrityValid != 2 || verify.VerifiedFiles != 5 || verify.RestoredFiles != 4 {
		t.Fatalf("unexpected verify output %+v", verify)
	}

	target := filepath.Join(t.TempDir(), "restored")
	restore := decodeJSON[restoreOutput](t, mustRunBackupCLI(t, "--json", "restore", "-i", archive, "--target", target).stdout)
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

// TestBackupVerifyRejectsDamagedArchives checks that backup verify rejects
// an archive whose entry no longer matches the sha256 its manifest records,
// without printing a report, and a truncated archive, both as validation
// errors (exit 2).
func TestBackupVerifyRejectsDamagedArchives(t *testing.T) {
	requireGitForCLITest(t)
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
// backup.json as it was, which is what tampering or bit rot looks like. It
// returns the path of the copy, in a new temporary directory of t, and
// fails the test when the archive cannot be read or written.
//
// Time: O(a) | Space: O(a), where a is the size of the archive, which it
// decompresses and compresses again in memory.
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

// TestBackupVerifyDoesNotNeedARepository: backups are verified where they
// are stored, outside any repository. The pre-run of the root loads db.yaml
// from --repo (default "."), so a stray or broken db.yaml in the working
// directory must not affect `backup verify`.
func TestBackupVerifyDoesNotNeedARepository(t *testing.T) {
	requireGitForCLITest(t)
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

// TestBackupSnapshotsLiveWALSidecar: the old backup copied the live SQLite
// file byte by byte; with WAL the newest commits were missing (or torn). The
// archived sidecar must be a consistent snapshot that opens and contains
// every committed row, and restore says it did not restore it.
func TestBackupSnapshotsLiveWALSidecar(t *testing.T) {
	requireGitForCLITest(t)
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
	out := decodeJSON[backupOutput](t, mustRunBackupCLI(t, "--repo", repo, "--json", "backup", "-o", archive,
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

	verify := decodeJSON[backupVerifyOutput](t, mustRunBackupCLI(t, "--json", "backup", "verify", archive).stdout)
	if !verify.Valid || !verify.IncludesSidecar {
		t.Fatalf("unexpected verify output %+v", verify)
	}
	target := filepath.Join(t.TempDir(), "restored")
	restore := decodeJSON[restoreOutput](t, mustRunBackupCLI(t, "--json", "restore", "-i", archive, "--target", target).stdout)
	if restore.SidecarRestored || !restore.SidecarInBackup || !strings.Contains(strings.Join(restore.Notes, " "), "index sync") {
		t.Fatalf("restore must say the sidecar was not restored: %+v", restore)
	}
}

// extractBackupEntry writes the entry name of archive to a file of a new
// temporary directory of t and returns its path. It fails the test when the
// archive has no such entry or cannot be read.
//
// Time: O(a) | Space: O(e), where a is the size of the archive, read up to
// the entry, and e the size of the entry.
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

// TestBackupSidecarFlagsMustBeUsedTogether checks that --include-sidecar
// and --sidecar-path fail without each other, and write no archive, instead
// of a backup that silently leaves the sidecar out.
func TestBackupSidecarFlagsMustBeUsedTogether(t *testing.T) {
	requireGitForCLITest(t)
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

// TestBackupRejectsUnknownArguments checks that a mistyped subcommand of
// backup ("verfy") fails instead of creating a backup in the working
// directory.
func TestBackupRejectsUnknownArguments(t *testing.T) {
	requireGitForCLITest(t)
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

// TestTruncateSaysNoDataIsRemoved checks that truncate only plans and
// records: --dry-run and --yes both report that no data was removed, --yes
// records its plan (one dropped transaction) without moving main, history
// still verifies, and the text output and the help say so. A user must not
// believe history was dropped when it was not.
func TestTruncateSaysNoDataIsRemoved(t *testing.T) {
	requireGitForCLITest(t)
	repo := newBackupTestRepo(t)
	mustRunBackupCLI(t, "--repo", repo, "--sync=false", "doc", "put", "users", "alice", "--payload", `{"kind":"person","name":"Alice v2"}`)
	mainBefore := backupTestMainHash(t, repo)

	dry := decodeJSON[truncateOutput](t, mustRunBackupCLI(t, "--repo", repo, "--json", "truncate", "--before", "2100-01-01T00:00:00Z", "--dry-run").stdout)
	if dry.Status != truncateStatusDryRun || dry.DataRemoved || dry.Execution != nil {
		t.Fatalf("unexpected dry-run output %+v", dry)
	}

	res := decodeJSON[truncateOutput](t, mustRunBackupCLI(t, "--repo", repo, "--json", "truncate", "--before", "2100-01-01T00:00:00Z", "--yes").stdout)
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

// backupTestMainHash returns the commit refs/heads/main of the repository at
// repoPath points to, read with go-git (loose or packed), and fails the test
// when it cannot be resolved.
//
// Time: O(1) | Space: O(1), plus a scan of packed-refs when main is not a
// loose ref.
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
