package backupfile

// Characterization tests of the archive file (work package C5 of
// docs/refactor/PLAN.md), moved here from
// internal/app/dr/archive_characterization_test.go in S2 together with the
// code they pin: every step of writing the archive file (create the temporary
// file, write, flush, sync, close) and the size check of a copied source.
// They drive the backup use case through Files, with the failures injected
// through its createTemp seam; their helpers repeat those of the dr
// characterization tests.
//
// Every identifier of the characterization files starts with "char" so they
// merge without duplicate declarations with any other test file of the
// package.

import (
	"archive/tar"
	"context"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/app/dr"
	"github.com/osvaldoandrade/ledgerdb/internal/app/paths"
	"github.com/osvaldoandrade/ledgerdb/internal/buildinfo"
)

// charBundlePayload is what the bundler of the archive file cases writes as
// the bundle.
const charBundlePayload = "char bundle payload\n"

var (
	// charClockTime is what the injected clock returns. It is neither UTC nor
	// a whole second, so the conversion to UTC and the precision of every
	// place the time is written show in the output.
	charClockTime = time.Date(2026, 3, 4, 5, 6, 7, 123456789, time.FixedZone("BRT", -3*60*60))
	// charCreatedAt is charClockTime as backup.json and the results carry it.
	charCreatedAt = time.Date(2026, 3, 4, 8, 6, 7, 123456789, time.UTC)
)

// charFile is a file of a fixture: a slash-separated name and its content.
type charFile struct {
	name    string
	content string
}

// charRepoArchived are the repository files a backup carries, in the order
// the archive lists them.
var charRepoArchived = []charFile{
	{"db.yaml", "version: 2\nname: char\nstream_layout: sharded\nhistory_mode: append\n"},
	{"collections/orders/schema.json", `{"type":"object","required":["id"]}`},
	{"collections/users/indexes.json", `[{"name":"kind","fields":["kind"]}]`},
	{"collections/users/schema.json", `{"type":"object"}`},
	{"collections/users.bak", "stray file next to the users directory\n"},
	{"migrations/0001_add_status.json", `{"collection":"users"}`},
	{"migrations/0002_empty.json", ""},
}

// charRepoIgnored are files of the repository directory that stay out of the
// archive: the git data travels inside the bundle, and nothing outside
// db.yaml, collections/ and migrations/ is copied.
var charRepoIgnored = []charFile{
	{"HEAD", "ref: refs/heads/main\n"},
	{"config", "[core]\n\tbare = true\n"},
	{"hooks/pre-receive", "#!/bin/sh\nexit 0\n"},
	{"objects/info/packs", "\n"},
	{"refs/heads/main", "0000000000000000000000000000000000000000\n"},
	{"db.yaml.bak", "version: 1\n"},
	{"collections.txt", "not inside collections/\n"},
	{"migrations.d/0003.json", "{}"},
}

// charSentinels lists every error identity a caller can test with errors.Is
// on an error of the backup use case. The CLI maps them to exit codes, so
// which of them a failure matches is behaviour, not only its text.
var charSentinels = []struct {
	name string
	err  error
}{
	{"ErrInvalidBackup", dr.ErrInvalidBackup},
	{"ErrIntegrityFailed", dr.ErrIntegrityFailed},
	{"ErrSidecarPathRequired", dr.ErrSidecarPathRequired},
	{"ErrTruncateThresholdRequired", dr.ErrTruncateThresholdRequired},
	{"ErrTruncateConfirmation", dr.ErrTruncateConfirmation},
	{"ErrInvalidThreshold", dr.ErrInvalidThreshold},
	{"paths.ErrRepoPathRequired", paths.ErrRepoPathRequired},
	{"chain.ErrDecode", chain.ErrDecode},
	{"chain.ErrDuplicateHash", chain.ErrDuplicateHash},
	{"chain.ErrCycle", chain.ErrCycle},
	{"chain.ErrMissingTx", chain.ErrMissingTx},
	{"context.Canceled", context.Canceled},
	{"fs.ErrNotExist", fs.ErrNotExist},
	{"fs.ErrExist", fs.ErrExist},
	{"fs.ErrPermission", fs.ErrPermission},
}

// charAssertErrIs fails unless err matches every error of is and, among
// charSentinels, no other.
func charAssertErrIs(t *testing.T, err error, is ...error) {
	t.Helper()
	if err == nil {
		t.Fatal("expected an error, got nil")
	}
	for _, target := range is {
		if !errors.Is(err, target) {
			t.Fatalf("errors.Is(%q, %q) = false, want true", err, target)
		}
	}
	for _, sentinel := range charSentinels {
		want := slices.Contains(is, sentinel.err)
		if got := errors.Is(err, sentinel.err); got != want {
			t.Fatalf("errors.Is(%q, %s) = %v, want %v", err, sentinel.name, got, want)
		}
	}
}

// charAssertErr fails unless err has exactly the text want and the identities
// charAssertErrIs checks.
func charAssertErr(t *testing.T, err error, want string, is ...error) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected error %q, got nil", want)
	}
	if err.Error() != want {
		t.Fatalf("error text:\n got: %s\nwant: %s", err.Error(), want)
	}
	charAssertErrIs(t, err, is...)
}

// charIsolateTemp points the temporary directory of the process at a new
// directory of the test and returns it. Backup stages its work with
// os.MkdirTemp("", ...): this keeps every write under t.TempDir and lets a
// test prove that nothing is left behind.
func charIsolateTemp(t *testing.T) string {
	t.Helper()
	base := t.TempDir()
	for _, key := range []string{"TMPDIR", "TMP", "TEMP"} {
		t.Setenv(key, base)
	}
	return base
}

// charAssertDir fails unless dir holds exactly the entries want (sorted).
func charAssertDir(t *testing.T, dir string, want ...string) {
	t.Helper()
	got := backupDirEntries(t, dir)
	if len(got) == 0 && len(want) == 0 {
		return
	}
	if !slices.Equal(got, want) {
		t.Fatalf("entries of %s:\n got: %q\nwant: %q", dir, got, want)
	}
}

// charWriteFile writes content at path, creating its directories.
func charWriteFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

// charWriteRepo creates the repository directory of the fixed scenario: the
// files a backup carries, files it must leave out and an empty directory.
func charWriteRepo(t *testing.T) string {
	t.Helper()
	repoDir := t.TempDir()
	for _, file := range charRepoArchived {
		charWriteFile(t, filepath.Join(repoDir, filepath.FromSlash(file.name)), file.content)
	}
	for _, file := range charRepoIgnored {
		charWriteFile(t, filepath.Join(repoDir, filepath.FromSlash(file.name)), file.content)
	}
	if err := os.MkdirAll(filepath.Join(repoDir, "collections", "empty"), 0o755); err != nil {
		t.Fatal(err)
	}
	return repoDir
}

// charBundler is a Bundler that writes payload at the bundle path.
type charBundler struct {
	payload []byte
}

// Bundle writes payload at bundlePath.
func (b *charBundler) Bundle(_ context.Context, _, bundlePath string) error {
	return os.WriteFile(bundlePath, b.payload, 0o644)
}

// charBackupService builds the backup use case over files, with a bundler
// that writes payload and no sidecar snapshotter.
func charBackupService(payload []byte, files Files, clock dr.Clock) *dr.BackupService {
	return dr.NewBackupService(&charBundler{payload: payload}, nil, files, clock, buildinfo.ResolvedVersion())
}

// charFailedBackup runs a backup that must fail over a previous archive and
// checks what every failure guarantees: the zero result, the previous archive
// untouched, no temporary file next to it and no staging directory left.
func charFailedBackup(t *testing.T, ctx context.Context, opts dr.BackupOptions, build func(repoDir, outDir string) *dr.BackupService) error {
	t.Helper()
	tmp := charIsolateTemp(t)
	repoDir := charWriteRepo(t)
	outDir := t.TempDir()
	out := filepath.Join(outDir, "backup.tar.gz")
	charWriteFile(t, out, "previous archive")

	opts.OutputPath = out
	result, err := build(repoDir, outDir).Backup(ctx, repoDir, opts)
	if err == nil {
		t.Fatal("expected the backup to fail")
	}
	if result != (dr.BackupResult{}) {
		t.Fatalf("a failed backup returned %+v", result)
	}
	if previous, readErr := os.ReadFile(out); readErr != nil || string(previous) != "previous archive" {
		t.Fatalf("the previous archive was not preserved: %q %v", previous, readErr)
	}
	charAssertDir(t, outDir, "backup.tar.gz")
	charAssertDir(t, tmp)
	return err
}

// charIncompressible returns n bytes that deflate cannot shrink, the same on
// every run.
func charIncompressible(n int) []byte {
	out := make([]byte, n)
	state := uint64(0x9e3779b97f4a7c15)
	for i := range out {
		state ^= state << 13
		state ^= state >> 7
		state ^= state << 17
		out[i] = byte(state >> 32)
	}
	return out
}

// TestCharBackupArchiveFileFailures pins the error of every step of writing
// the archive file (create the temporary file, write, flush, sync, close) and
// that each wraps its cause, leaves the previous archive alone and removes the
// temporary file. The temporary file is created in the directory of the
// destination and named <destination>.*.tmp. These steps are the "temp file
// then rename" contract the archive port keeps since S2.
func TestCharBackupArchiveFileFailures(t *testing.T) {
	clock := fakeClock{now: charClockTime}
	small := func(files Files) *dr.BackupService {
		return charBackupService([]byte(charBundlePayload), files, clock)
	}

	t.Run("temporary file cannot be created", func(t *testing.T) {
		createErr := errors.New("no inodes left")
		var gotDir, gotPattern, wantDir string
		err := charFailedBackup(t, context.Background(), dr.BackupOptions{}, func(_, outDir string) *dr.BackupService {
			wantDir = outDir
			return small(Files{createTemp: func(dir, pattern string) (archiveFile, error) {
				gotDir, gotPattern = dir, pattern
				return nil, createErr
			}})
		})
		charAssertErr(t, err, "create backup temp file: no inodes left", createErr)
		if gotDir != wantDir || gotPattern != "backup.tar.gz.*.tmp" {
			t.Fatalf("temporary file asked in %q as %q, want %q and backup.tar.gz.*.tmp", gotDir, gotPattern, wantDir)
		}
	})

	t.Run("write fails while entries are streamed", func(t *testing.T) {
		// More incompressible data than the write buffer holds, so the
		// buffer is flushed, and fails, while the bundle is being copied.
		payload := charIncompressible(3 * archiveWriteBuffer)
		err := charFailedBackup(t, context.Background(), dr.BackupOptions{}, func(string, string) *dr.BackupService {
			return charBackupService(payload, Files{createTemp: faultyCreateTemp(func(f *faultyFile) { f.failWriteAfter = archiveWriteBuffer + 1 })}, clock)
		})
		charAssertErr(t, err, "archive repo.bundle: injected write failure: no space left on device")
	})

	t.Run("write fails when the stream is flushed", func(t *testing.T) {
		// A small archive reaches the file in one write, after the tar and
		// gzip streams were finished in memory.
		err := charFailedBackup(t, context.Background(), dr.BackupOptions{}, func(string, string) *dr.BackupService {
			return small(Files{createTemp: faultyCreateTemp(func(f *faultyFile) { f.failWriteAfter = 64 })})
		})
		charAssertErr(t, err, "write backup archive: injected write failure: no space left on device")
	})

	t.Run("sync fails", func(t *testing.T) {
		syncErr := errors.New("injected EIO on fsync")
		err := charFailedBackup(t, context.Background(), dr.BackupOptions{}, func(string, string) *dr.BackupService {
			return small(Files{createTemp: faultyCreateTemp(func(f *faultyFile) { f.syncErr = syncErr })})
		})
		charAssertErr(t, err, "sync backup archive: injected EIO on fsync", syncErr)
	})

	t.Run("close fails", func(t *testing.T) {
		closeErr := errors.New("injected EDQUOT on close")
		err := charFailedBackup(t, context.Background(), dr.BackupOptions{}, func(string, string) *dr.BackupService {
			return small(Files{createTemp: faultyCreateTemp(func(f *faultyFile) { f.closeErr = closeErr })})
		})
		charAssertErr(t, err, "close backup archive: injected EDQUOT on close", closeErr)
	})
}

// TestCharCopyEntrySizeChange pins the two errors of a source whose size
// changes while it is archived. The size was already promised in the tar
// header, so the backup fails instead of recording a torn copy; the messages
// tell an operator which way the file moved.
func TestCharCopyEntrySizeChange(t *testing.T) {
	cases := []struct {
		name string
		data string
		size int64
		want string
	}{
		{"shrank", "short", 10, "archive repo.bundle: source shrank while being archived (5 of 10 bytes)"},
		{"grew", "longer than declared", 4, "archive repo.bundle: source grew while being archived"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tw := tar.NewWriter(io.Discard)
			file, err := copyEntry(context.Background(), tw, "repo.bundle", strings.NewReader(tc.data), tc.size, charCreatedAt)
			charAssertErr(t, err, tc.want)
			if file != (dr.BackupFile{}) {
				t.Fatalf("a failed copy returned %+v", file)
			}
		})
	}
}
