// Package backupfix holds the fixtures the tests of a backup share: the
// repository directory of the fixed scenario, the ports that stand for git
// and the sidecar (a bundler and a snapshotter that record how they were
// called), the instants of the injected clock, and the checks every failed
// backup must pass (which sentinels an error matches, what a directory
// holds, that the previous archive survived).
//
// Two test packages use it: the tests of the use case (package dr_test of
// internal/app/dr), and those of the archive and file adapter (package
// backupfile), which moved there with the code they pin and had kept a copy
// of every helper, because Go shares no test helper between two packages.
//
// It exists for tests only (see package testutil). It imports the use case
// packages whose sentinels it lists and never internal/infra/backupfile,
// whose tests live inside that package: an import of it would close a
// cycle.
//
// Concurrency: the helpers keep no state; FailedBackup sets environment
// variables, so its test must not be parallel. A Bundler or a Snapshotter
// belongs to the backups one test runs one after the other.
package backupfix

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/app/dr"
	"github.com/osvaldoandrade/ledgerdb/internal/app/truncate"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil"
)

// BundlePayload is the bundle the bundler of the fixed scenario writes.
const BundlePayload = "char bundle payload\n"

// The instants of the fixed scenario. They are package-level because the
// clock of every test and the bytes the tests expect must agree on them;
// nothing writes them.
var (
	// ClockTime is what the injected clock returns. It is neither UTC nor a
	// whole second, so the conversion to UTC and the precision of every
	// place the time is written show in the output.
	ClockTime = time.Date(2026, 3, 4, 5, 6, 7, 123456789, time.FixedZone("BRT", -3*60*60))
	// CreatedAt is ClockTime as backup.json and the results carry it.
	CreatedAt = time.Date(2026, 3, 4, 8, 6, 7, 123456789, time.UTC)
	// TestTime is the time of the clock of the tests that pin no instant:
	// the created_at of the archives they write and the modification time
	// they give archive entries.
	TestTime = time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
)

// File is a file of a fixture: a slash-separated name and its content.
type File struct {
	Name    string
	Content string
}

// RepoArchived returns the repository files a backup of the fixed scenario
// carries, in the order the archive lists them; the golden manifests of the
// characterization tests hold their sizes and hashes. Each call returns a
// new slice, so no test can change what another one sees.
func RepoArchived() []File {
	return []File{
		{"db.yaml", "version: 2\nname: char\nstream_layout: sharded\nhistory_mode: append\n"},
		{"collections/orders/schema.json", `{"type":"object","required":["id"]}`},
		{"collections/users/indexes.json", `[{"name":"kind","fields":["kind"]}]`},
		{"collections/users/schema.json", `{"type":"object"}`},
		{"collections/users.bak", "stray file next to the users directory\n"},
		{"migrations/0001_add_status.json", `{"collection":"users"}`},
		{"migrations/0002_empty.json", ""},
	}
}

// WriteFile writes content at path, mode 0644, creating its missing
// directories with mode 0755; it fails the test on any error.
//
// Time: O(n + d) | Space: O(n), where n is len(content) and d the number of
// directories created.
func WriteFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

// WriteRepo creates the repository directory of the fixed scenario: the
// files a backup carries (RepoArchived), files it must leave out and an
// empty directory, and returns it.
//
// Time: O(1), fifteen small files | Space: O(1).
func WriteRepo(t *testing.T) string {
	t.Helper()
	// Files of the repository directory that stay out of the archive: the
	// git data travels inside the bundle, and nothing outside db.yaml,
	// collections/ and migrations/ is copied.
	ignored := []File{
		{"HEAD", "ref: refs/heads/main\n"},
		{"config", "[core]\n\tbare = true\n"},
		{"hooks/pre-receive", "#!/bin/sh\nexit 0\n"},
		{"objects/info/packs", "\n"},
		{"refs/heads/main", "0000000000000000000000000000000000000000\n"},
		{"db.yaml.bak", "version: 1\n"},
		{"collections.txt", "not inside collections/\n"},
		{"migrations.d/0003.json", "{}"},
	}
	repoDir := t.TempDir()
	for _, file := range append(RepoArchived(), ignored...) {
		WriteFile(t, filepath.Join(repoDir, filepath.FromSlash(file.Name)), file.Content)
	}
	if err := os.MkdirAll(filepath.Join(repoDir, "collections", "empty"), 0o755); err != nil {
		t.Fatal(err)
	}
	return repoDir
}

// WriteRepoFixture creates, in a new temporary directory, the untracked
// repository files a backup must carry (db.yaml and files of collections/
// and migrations/), and returns the directory and the content of each file
// by slash-separated path. Unlike WriteRepo it holds no file a backup must
// leave out. It fails the test when a file cannot be written.
//
// Time: O(1), five small files | Space: O(1).
func WriteRepoFixture(t *testing.T) (string, map[string]string) {
	t.Helper()
	repoDir := t.TempDir()
	files := map[string]string{
		"db.yaml":                         "version: 2\nname: test\nstream_layout: sharded\nhistory_mode: append\n",
		"collections/users/schema.json":   `{"type":"object"}`,
		"collections/users/indexes.json":  `[{"name":"kind","fields":["kind"]}]`,
		"collections/orders/schema.json":  `{"type":"object","required":["id"]}`,
		"migrations/0001_add_status.json": `{"collection":"users"}`,
	}
	for rel, content := range files {
		WriteFile(t, filepath.Join(repoDir, filepath.FromSlash(rel)), content)
	}
	return repoDir, files
}

// DirEntries returns the names of the entries of dir, sorted, so tests can
// prove that no temporary or partial file was left behind. It fails the test
// when dir cannot be read.
//
// Time: O(e·log e) | Space: O(e), where e is the number of entries of dir.
func DirEntries(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	sort.Strings(names)
	return names
}

// AssertDir fails unless dir holds exactly the entries want (sorted).
//
// Time: O(e·log e) | Space: O(e), where e is the number of entries of dir.
func AssertDir(t *testing.T, dir string, want ...string) {
	t.Helper()
	got := DirEntries(t, dir)
	if len(got) == 0 && len(want) == 0 {
		return
	}
	if !slices.Equal(got, want) {
		t.Fatalf("entries of %s:\n got: %q\nwant: %q", dir, got, want)
	}
}

// AssertErrIs fails unless err matches every error of is and, among the
// sentinels listed below, no other.
//
// Time: O((i + s)·c + s·i) | Space: O(s), where i is len(is), s the number
// of sentinels and c the length of err's chain of wrapped errors.
func AssertErrIs(t *testing.T, err error, is ...error) {
	t.Helper()
	// Every error identity a caller can test with errors.Is on an error of
	// a backup or a restore, and the sentinels of package truncate, which
	// lived in package dr beside them until the truncate use case moved out:
	// an error of a backup or a restore must still match none of them. The
	// CLI maps them to exit codes, so which of them a failure matches is
	// behaviour, not only its text.
	sentinels := []struct {
		name string
		err  error
	}{
		{"ErrInvalidBackup", dr.ErrInvalidBackup},
		{"ErrIntegrityFailed", dr.ErrIntegrityFailed},
		{"ErrSidecarPathRequired", dr.ErrSidecarPathRequired},
		{"truncate.ErrTruncateThresholdRequired", truncate.ErrTruncateThresholdRequired},
		{"truncate.ErrTruncateConfirmation", truncate.ErrTruncateConfirmation},
		{"truncate.ErrInvalidThreshold", truncate.ErrInvalidThreshold},
		{"domain.ErrRepoPathRequired", domain.ErrRepoPathRequired},
		{"chain.ErrDecode", chain.ErrDecode},
		{"chain.ErrDuplicateHash", chain.ErrDuplicateHash},
		{"chain.ErrCycle", chain.ErrCycle},
		{"chain.ErrMissingTx", chain.ErrMissingTx},
		{"context.Canceled", context.Canceled},
		{"fs.ErrNotExist", fs.ErrNotExist},
		{"fs.ErrExist", fs.ErrExist},
		{"fs.ErrPermission", fs.ErrPermission},
	}
	if err == nil {
		t.Fatal("expected an error, got nil")
	}
	for _, target := range is {
		if !errors.Is(err, target) {
			t.Fatalf("errors.Is(%q, %q) = false, want true", err, target)
		}
	}
	for _, sentinel := range sentinels {
		want := slices.Contains(is, sentinel.err)
		if got := errors.Is(err, sentinel.err); got != want {
			t.Fatalf("errors.Is(%q, %s) = %v, want %v", err, sentinel.name, got, want)
		}
	}
}

// AssertErr fails unless err has exactly the text want and the identities
// AssertErrIs checks.
func AssertErr(t *testing.T, err error, want string, is ...error) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected error %q, got nil", want)
	}
	if err.Error() != want {
		t.Fatalf("error text:\n got: %s\nwant: %s", err.Error(), want)
	}
	AssertErrIs(t, err, is...)
}

// FailedBackup runs a backup that must fail over a previous archive and
// checks what every failure guarantees: the zero result, the previous archive
// untouched, no temporary file next to it and no staging directory left.
// build makes the service, bound to the repository directory of the case
// (WriteRepo), from that directory and the output directory; the error is
// returned for the caller to check.
//
// Requires: a test that is not parallel: it isolates the temporary directory
// of the process (testutil.IsolateTemp).
//
// Time: O(1), plus the backup of the fixed repository | Space: O(1).
func FailedBackup(t *testing.T, ctx context.Context, opts dr.BackupOptions, build func(repoDir, outDir string) *dr.BackupService) error {
	t.Helper()
	tmp := testutil.IsolateTemp(t)
	repoDir := WriteRepo(t)
	outDir := t.TempDir()
	out := filepath.Join(outDir, "backup.tar.gz")
	WriteFile(t, out, "previous archive")

	opts.OutputPath = out
	result, err := build(repoDir, outDir).Backup(ctx, opts)
	if err == nil {
		t.Fatal("expected the backup to fail")
	}
	if result != (dr.BackupResult{}) {
		t.Fatalf("a failed backup returned %+v", result)
	}
	if previous, readErr := os.ReadFile(out); readErr != nil || string(previous) != "previous archive" {
		t.Fatalf("the previous archive was not preserved: %q %v", previous, readErr)
	}
	AssertDir(t, outDir, "backup.tar.gz")
	AssertDir(t, tmp)
	return err
}

// Bundler is a dr.Bundler that records how it was called. It writes Payload
// at the bundle path unless Stage replaces that step, or fails with Err; Log,
// when set, receives "bundle" on each call, so a test can see the order of
// the ports. It stands for a bundler bound to the repository of the backup,
// as the composition root builds it, and so is told no repository.
//
// Invariants: used through its pointer.
// Concurrency: the record is not guarded; a backup calls its ports from its
// own goroutine, and a test shares a bundler only between backups it runs
// one after the other.
type Bundler struct {
	Payload []byte
	Err     error
	Stage   func(bundlePath string) error
	Log     *[]string

	// Calls counts the calls; BundlePath is the path of the last one and
	// StagingPerm the mode of the directory it is in.
	Calls       int
	BundlePath  string
	StagingPerm fs.FileMode
}

// Bundle records the call, the bundle path and the mode of the directory it
// is in, then fails with Err, runs Stage or writes Payload at bundlePath.
//
// Time: O(b) | Space: O(1), where b is len(Payload), plus what Stage costs.
func (b *Bundler) Bundle(_ context.Context, bundlePath string) error {
	b.Calls++
	b.BundlePath = bundlePath
	if b.Log != nil {
		*b.Log = append(*b.Log, "bundle")
	}
	if info, err := os.Stat(filepath.Dir(bundlePath)); err == nil {
		b.StagingPerm = info.Mode().Perm()
	}
	if b.Err != nil {
		return b.Err
	}
	if b.Stage != nil {
		return b.Stage(bundlePath)
	}
	return os.WriteFile(bundlePath, b.Payload, 0o644)
}

// Snapshotter is a dr.SidecarSnapshotter that records how it was called and
// writes Payload as the snapshot, or fails with Err; Log, when set, receives
// "snapshot" on each call.
//
// Invariants, concurrency: as Bundler.
type Snapshotter struct {
	Payload []byte
	Err     error
	Log     *[]string

	// Calls counts the calls; SrcPath and DstPath are the paths of the last
	// one.
	Calls   int
	SrcPath string
	DstPath string
}

// SnapshotTo records the call and both paths, then fails with Err or writes
// Payload at dstPath; it never reads srcPath.
//
// Time: O(p) | Space: O(1), where p is len(Payload).
func (s *Snapshotter) SnapshotTo(_ context.Context, srcPath, dstPath string) error {
	s.Calls++
	s.SrcPath, s.DstPath = srcPath, dstPath
	if s.Log != nil {
		*s.Log = append(*s.Log, "snapshot")
	}
	if s.Err != nil {
		return s.Err
	}
	return os.WriteFile(dstPath, s.Payload, 0o644)
}
