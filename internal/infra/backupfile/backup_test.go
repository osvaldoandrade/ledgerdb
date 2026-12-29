package backupfile

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/app/dr"
	"github.com/osvaldoandrade/ledgerdb/internal/buildinfo"
)

// The tests of the archive file that need this adapter's seams, moved here
// from internal/app/dr/backup_test.go with the code they test. They drive the
// backup use case through Files, with failures injected through createTemp.

// fakeClock is a dr.Clock stopped at now. No call changes it, so it may be
// shared.
type fakeClock struct{ now time.Time }

// Now returns the stopped time.
func (f fakeClock) Now() time.Time { return f.now }

// fakeBundler is a dr.Bundler that writes payload as the bundle, or fails
// with err when it is set. The characterization tests build their backups
// with it too (charBackupService). No call changes it.
type fakeBundler struct {
	payload []byte
	err     error
}

// Bundle writes payload at bundlePath, or returns err when it is set.
//
// Time: O(b) | Space: O(1), where b is len(payload).
func (f *fakeBundler) Bundle(_ context.Context, bundlePath string) error {
	if f.err != nil {
		return f.err
	}
	return os.WriteFile(bundlePath, f.payload, 0o644)
}

// fakeSnapshotter is a dr.SidecarSnapshotter that writes payload as the
// sidecar snapshot, or fails with err when it is set. No call changes it.
type fakeSnapshotter struct {
	payload []byte
	err     error
}

// SnapshotTo writes payload at dstPath, or returns err when it is set.
//
// Time: O(p) | Space: O(1), where p is len(payload).
func (f *fakeSnapshotter) SnapshotTo(_ context.Context, _, dstPath string) error {
	if f.err != nil {
		return f.err
	}
	return os.WriteFile(dstPath, f.payload, 0o644)
}

// backupTestTime is the time of the clock of the backups of this file and
// the modification time the tests give archive entries. A fixed instant,
// shared by the tests that need any time at all; nothing writes it.
var backupTestTime = time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)

// writeRepoFixture creates, in a new temporary directory, the untracked
// repository files a backup must carry, and returns the directory and the
// content of each file by slash-separated path. It fails the test when a
// file cannot be written.
//
// Time: O(1), five small files | Space: O(1).
func writeRepoFixture(t *testing.T) (string, map[string]string) {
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
		charWriteFile(t, filepath.Join(repoDir, filepath.FromSlash(rel)), content)
	}
	return repoDir, files
}

// backupDirEntries returns the names of the entries of dir, sorted, so tests
// can prove that no temporary or partial file was left behind. It fails the
// test when dir cannot be read.
//
// Time: O(e·log e) | Space: O(e), where e is the number of entries of dir.
func backupDirEntries(t *testing.T, dir string) []string {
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

// faultyFile wraps the real temp file and injects failures, the way a full
// disk (write), an I/O error on flush (sync) or a network filesystem that
// reports deferred write errors (close) would. One WriteArchive call owns
// it, as it owns the file it wraps.
type faultyFile struct {
	*os.File
	failWriteAfter int64 // fail once more than this many bytes were written; <0 disables
	written        int64
	syncErr        error
	closeErr       error
}

// Write fails, writing nothing, once the bytes written would pass
// failWriteAfter; otherwise it writes to the real file.
//
// Time: O(n) | Space: O(1), where n is len(p).
func (f *faultyFile) Write(p []byte) (int, error) {
	if f.failWriteAfter >= 0 && f.written+int64(len(p)) > f.failWriteAfter {
		return 0, errors.New("injected write failure: no space left on device")
	}
	n, err := f.File.Write(p)
	f.written += int64(n)
	return n, err
}

// Sync returns syncErr when it is set, else syncs the real file.
//
// Time: O(1), plus the fsync | Space: O(1).
func (f *faultyFile) Sync() error {
	if f.syncErr != nil {
		return f.syncErr
	}
	return f.File.Sync()
}

// Close closes the real file, then returns closeErr when it is set, as a
// file system that reports a deferred write error on close would.
//
// Time: O(1), plus the close | Space: O(1).
func (f *faultyFile) Close() error {
	err := f.File.Close()
	if f.closeErr != nil {
		return f.closeErr
	}
	return err
}

// backupParts are the ports a test builds its BackupService from, so that a
// case can replace one of them before the service exists.
type backupParts struct {
	bundler     dr.Bundler
	snapshotter dr.SidecarSnapshotter
	files       Files
}

// TestBackupFailureLeavesNoPartialArchive checks that every failure of a
// backup (a write mid-stream or while finishing it, the sync, the close,
// the sidecar snapshot, the bundle, a repository file that is not regular)
// returns an error, leaves no temporary or partial file in the output
// directory, and keeps a previous archive at the output path intact. The
// old implementation truncated the previous archive and left a partial one
// behind when, for example, the sidecar could not be read.
func TestBackupFailureLeavesNoPartialArchive(t *testing.T) {
	cases := []struct {
		name    string
		wantErr string
		setup   func(t *testing.T, parts *backupParts, opts *dr.BackupOptions, repoDir string)
	}{
		{
			// An incompressible bundle larger than the write buffer makes the
			// failure surface while entries are still being streamed.
			name:    "write fails mid-stream",
			wantErr: "archive repo.bundle",
			setup: func(_ *testing.T, parts *backupParts, _ *dr.BackupOptions, _ string) {
				payload := make([]byte, 3*archiveWriteBuffer)
				if _, err := rand.Read(payload); err != nil {
					panic(err)
				}
				parts.bundler = &fakeBundler{payload: payload}
				parts.files.createTemp = faultyCreateTemp(func(f *faultyFile) { f.failWriteAfter = archiveWriteBuffer + 1 })
			},
		},
		{
			name:    "write fails while finishing the stream",
			wantErr: "write backup archive",
			setup: func(_ *testing.T, parts *backupParts, _ *dr.BackupOptions, _ string) {
				parts.files.createTemp = faultyCreateTemp(func(f *faultyFile) { f.failWriteAfter = 64 })
			},
		},
		{
			name:    "sync fails",
			wantErr: "sync backup archive",
			setup: func(_ *testing.T, parts *backupParts, _ *dr.BackupOptions, _ string) {
				parts.files.createTemp = faultyCreateTemp(func(f *faultyFile) { f.syncErr = errors.New("injected EIO on fsync") })
			},
		},
		{
			name:    "close reports a deferred write error",
			wantErr: "close backup archive",
			setup: func(_ *testing.T, parts *backupParts, _ *dr.BackupOptions, _ string) {
				parts.files.createTemp = faultyCreateTemp(func(f *faultyFile) { f.closeErr = errors.New("injected EDQUOT on close") })
			},
		},
		{
			name:    "sidecar snapshot fails",
			wantErr: "snapshot sidecar",
			setup: func(_ *testing.T, parts *backupParts, opts *dr.BackupOptions, _ string) {
				parts.snapshotter = &fakeSnapshotter{err: errors.New("database is locked")}
				opts.IncludeSidecar = true
				opts.SidecarPath = "index.db"
			},
		},
		{
			name:    "bundle fails",
			wantErr: "git bundle",
			setup: func(_ *testing.T, parts *backupParts, _ *dr.BackupOptions, _ string) {
				parts.bundler = &fakeBundler{err: errors.New("git bundle: exit status 128")}
			},
		},
		{
			// A dangling symlink cannot be archived; it must fail the backup
			// rather than be skipped silently.
			name:    "repository file is not regular",
			wantErr: "collect collections",
			setup: func(t *testing.T, _ *backupParts, _ *dr.BackupOptions, repoDir string) {
				if runtime.GOOS == "windows" {
					t.Skip("symlinks need privileges on windows")
				}
				link := filepath.Join(repoDir, "collections", "users", "dangling.json")
				if err := os.Symlink(filepath.Join(repoDir, "missing"), link); err != nil {
					t.Fatal(err)
				}
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			repoDir, _ := writeRepoFixture(t)
			outDir := t.TempDir()
			out := filepath.Join(outDir, "backup.tar.gz")
			previous := []byte("previous good archive")
			if err := os.WriteFile(out, previous, 0o644); err != nil {
				t.Fatal(err)
			}

			parts := backupParts{
				bundler:     &fakeBundler{payload: bytes.Repeat([]byte("bundle-bytes "), 4096)},
				snapshotter: &fakeSnapshotter{payload: []byte("snapshot")},
				files:       Files{RepoPath: repoDir},
			}
			opts := dr.BackupOptions{OutputPath: out}
			tc.setup(t, &parts, &opts, repoDir)
			svc := dr.NewBackupService(repoDir, dr.BackupPorts{Bundler: parts.bundler, Snapshotter: parts.snapshotter, Files: parts.files, Clock: fakeClock{now: backupTestTime}}, buildinfo.ResolvedVersion())

			_, err := svc.Backup(context.Background(), opts)
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("expected an error containing %q, got %v", tc.wantErr, err)
			}
			got, err := os.ReadFile(out)
			if err != nil || !bytes.Equal(got, previous) {
				t.Fatalf("previous archive was not preserved: %q %v", got, err)
			}
			if names := backupDirEntries(t, outDir); len(names) != 1 || names[0] != "backup.tar.gz" {
				t.Fatalf("output directory has leftovers: %v", names)
			}
		})
	}
}

// faultyCreateTemp returns a createTemp seam that creates the real temporary
// file and wraps it in a faultyFile, which configure arms with the failures
// of one case.
//
// Time: O(1) per file created | Space: O(1).
func faultyCreateTemp(configure func(*faultyFile)) func(dir, pattern string) (archiveFile, error) {
	return func(dir, pattern string) (archiveFile, error) {
		f, err := os.CreateTemp(dir, pattern)
		if err != nil {
			return nil, err
		}
		faulty := &faultyFile{File: f, failWriteAfter: -1}
		configure(faulty)
		return faulty, nil
	}
}

// manifestTrailer is the trailer the backup use case gives WriteArchive:
// backup.json, describing the files archived before it. It stands in for
// BackupManifest.seal of internal/app/dr, which is unexported, and leaves
// out what these tests do not read (time, source, version).
//
// Time: O(f) | Space: O(f), where f is len(files).
func manifestTrailer(files []dr.BackupFile) (string, []byte, error) {
	manifest := dr.BackupManifest{FormatVersion: dr.BackupFormatVersion, Files: files}
	for _, file := range files {
		if file.Name == dr.BackupBundleName {
			manifest.BundleHash, manifest.BundleSize = file.SHA256, file.Size
		}
	}
	data, err := json.MarshalIndent(manifest, "", "  ")
	return dr.BackupManifestName, data, err
}

// TestWriteArchiveReportsFailureWhileFinishingStream checks that a failure
// that only surfaces when the gzip footer is flushed fails the archive:
// the writer is cut one byte short of the complete stream. The old writer
// ignored the errors of its deferred Close calls.
func TestWriteArchiveReportsFailureWhileFinishingStream(t *testing.T) {
	src := filepath.Join(t.TempDir(), "bundle")
	if err := os.WriteFile(src, bytes.Repeat([]byte("x"), 10_000), 0o644); err != nil {
		t.Fatal(err)
	}
	sources := []dr.ArchiveSource{{Name: dr.BackupBundleName, Path: src}}

	var full bytes.Buffer
	if err := writeArchive(context.Background(), &full, sources, time.Time{}, manifestTrailer); err != nil {
		t.Fatal(err)
	}
	// Fail on the very last bytes, which are only written by Close.
	w := &limitedWriter{limit: full.Len() - 1}
	err := writeArchive(context.Background(), w, sources, time.Time{}, manifestTrailer)
	if err == nil {
		t.Fatal("expected an error when the stream cannot be finished")
	}
}

// limitedWriter accepts the first limit bytes and fails any write that would
// go past them.
type limitedWriter struct {
	limit   int
	written int
}

// Write writes nothing and fails when p would take the total past limit.
func (w *limitedWriter) Write(p []byte) (int, error) {
	if w.written+len(p) > w.limit {
		return 0, fmt.Errorf("injected failure after %d bytes", w.written)
	}
	w.written += len(p)
	return len(p), nil
}

// TestCopyEntryDetectsSourceChangingSize checks that copyEntry fails for a
// source that holds fewer or more bytes than its header promised.
func TestCopyEntryDetectsSourceChangingSize(t *testing.T) {
	cases := map[string]struct {
		data string
		size int64
	}{
		"shrank": {data: "short", size: 10},
		"grew":   {data: "longer than declared", size: 4},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			tw := tar.NewWriter(io.Discard)
			_, err := copyEntry(context.Background(), tw, "repo.bundle", strings.NewReader(tc.data), tc.size, backupTestTime)
			if err == nil {
				t.Fatal("expected error for a source that changed while being archived")
			}
		})
	}
}

// TestRepoFilesCopiesTheFilesItLists pins what RepoFiles hands out: a source
// for every file, in the order of the roots and of the walk, that holds the
// bytes the file had during the call and names no file, so that the archive
// written from the sources later is the repository as it was then, whatever
// happened to its files since: one changed, one removed, one added.
func TestRepoFilesCopiesTheFilesItLists(t *testing.T) {
	repoDir, fixture := writeRepoFixture(t)
	charWriteFile(t, filepath.Join(repoDir, "migrations", "0002_empty.json"), "")
	fixture["migrations/0002_empty.json"] = ""
	name := func(rel string) (string, error) { return "repo/" + rel, nil }
	sources, err := Files{RepoPath: repoDir}.RepoFiles(context.Background(), []string{"db.yaml", "collections", "migrations", "missing"}, name, 1<<20)
	if err != nil {
		t.Fatalf("RepoFiles: %v", err)
	}
	wantOrder := []string{
		"repo/db.yaml",
		"repo/collections/orders/schema.json",
		"repo/collections/users/indexes.json",
		"repo/collections/users/schema.json",
		"repo/migrations/0001_add_status.json",
		"repo/migrations/0002_empty.json",
	}
	var order []string
	for _, source := range sources {
		order = append(order, source.Name)
		if source.Path != "" {
			t.Fatalf("source %s names the file %s: it would be read again when the archive is written", source.Name, source.Path)
		}
		if want := fixture[strings.TrimPrefix(source.Name, "repo/")]; string(source.Data) != want {
			t.Fatalf("source %s holds %q, want %q", source.Name, source.Data, want)
		}
	}
	if strings.Join(order, "\n") != strings.Join(wantOrder, "\n") {
		t.Fatalf("sources:\n got: %q\nwant: %q", order, wantOrder)
	}

	// The repository moves on; the archive does not.
	charWriteFile(t, filepath.Join(repoDir, "db.yaml"), "version: 2\nname: later\n")
	charWriteFile(t, filepath.Join(repoDir, "collections", "invoices", "schema.json"), "{}")
	if err := os.Remove(filepath.Join(repoDir, "collections", "users", "schema.json")); err != nil {
		t.Fatal(err)
	}
	var archive bytes.Buffer
	var archived []dr.BackupFile
	trailer := func(files []dr.BackupFile) (string, []byte, error) {
		archived = files
		return manifestTrailer(files)
	}
	if err := writeArchive(context.Background(), &archive, sources, backupTestTime, trailer); err != nil {
		t.Fatalf("writeArchive: %v", err)
	}
	if len(archived) != len(wantOrder) {
		t.Fatalf("archived %d files, want %d", len(archived), len(wantOrder))
	}
	for i, file := range archived {
		want := fixture[strings.TrimPrefix(wantOrder[i], "repo/")]
		if file.Name != wantOrder[i] || file.Size != int64(len(want)) || file.SHA256 != digest(want) {
			t.Fatalf("archived[%d] = %+v, want %s with the bytes it had when it was listed", i, file, wantOrder[i])
		}
	}
}

// TestRepoFilesReportsAFileItCannotRead pins the errors of the copy: a file
// that cannot be opened fails the call with "open <path>: " and the error of
// the operating system, the text the archive writer gave it when the file
// was read there, and a file that is refused while it is listed still fails
// with the listing's error, before anything is read.
func TestRepoFilesReportsAFileItCannotRead(t *testing.T) {
	if runtime.GOOS == "windows" || os.Geteuid() == 0 {
		t.Skip("needs a file mode that refuses reads")
	}
	repoDir, _ := writeRepoFixture(t)
	locked := filepath.Join(repoDir, "db.yaml")
	if err := os.Chmod(locked, 0o000); err != nil {
		t.Fatal(err)
	}
	name := func(rel string) (string, error) { return "repo/" + rel, nil }
	roots := []string{"db.yaml", "collections", "migrations"}
	_, err := Files{RepoPath: repoDir}.RepoFiles(context.Background(), roots, name, 1<<20)
	var pathErr *fs.PathError
	if !errors.As(err, &pathErr) || pathErr.Op != "open" || err.Error() != "open "+locked+": "+pathErr.Error() || !errors.Is(err, fs.ErrPermission) {
		t.Fatalf("RepoFiles with an unreadable file = %v", err)
	}

	// The listing fails first: the dangling link is met after db.yaml, and
	// reported before db.yaml is opened.
	link := filepath.Join(repoDir, "migrations", "0009_gone.json")
	if err := os.Symlink(filepath.Join(repoDir, "missing"), link); err != nil {
		t.Fatal(err)
	}
	_, err = Files{RepoPath: repoDir}.RepoFiles(context.Background(), roots, name, 1<<20)
	if !errors.As(err, &pathErr) || pathErr.Op != "stat" || err.Error() != "collect migrations: stat "+link+": "+pathErr.Error() {
		t.Fatalf("RepoFiles with a dangling link = %v", err)
	}
}

// TestRepoFilesLeavesOnDiskWhatDoesNotFit pins the bound of the copy: the
// files are held in memory, in order, while they fit in the room given; one
// that does not fit in what is left stays a source on disk, archived by
// streaming as it is when the archive is written, and the smaller files
// after it are still copied. A stray file of any size in collections/ or
// migrations/ therefore costs a backup no memory.
func TestRepoFilesLeavesOnDiskWhatDoesNotFit(t *testing.T) {
	repoDir := t.TempDir()
	big := strings.Repeat("b", 200)
	charWriteFile(t, filepath.Join(repoDir, "db.yaml"), "version: 2\n")                  // 11 bytes: fits
	charWriteFile(t, filepath.Join(repoDir, "collections", "users", "export.json"), big) // does not fit in what is left
	charWriteFile(t, filepath.Join(repoDir, "collections", "users", "schema.json"), `{"type":"object"}`)
	charWriteFile(t, filepath.Join(repoDir, "migrations", "0001_a.json"), strings.Repeat("m", 80)) // 11+17+80 > 100
	name := func(rel string) (string, error) { return "repo/" + rel, nil }
	sources, err := Files{RepoPath: repoDir}.RepoFiles(context.Background(), []string{"db.yaml", "collections", "migrations"}, name, 100)
	if err != nil {
		t.Fatalf("RepoFiles: %v", err)
	}
	want := []dr.ArchiveSource{
		{Name: "repo/db.yaml", Data: []byte("version: 2\n")},
		{Name: "repo/collections/users/export.json", Path: filepath.Join(repoDir, "collections", "users", "export.json")},
		{Name: "repo/collections/users/schema.json", Data: []byte(`{"type":"object"}`)},
		{Name: "repo/migrations/0001_a.json", Path: filepath.Join(repoDir, "migrations", "0001_a.json")},
	}
	if len(sources) != len(want) {
		t.Fatalf("sources = %+v", sources)
	}
	for i, source := range sources {
		if source.Name != want[i].Name || source.Path != want[i].Path || string(source.Data) != string(want[i].Data) {
			t.Fatalf("sources[%d] = {%s %s %q}, want {%s %s %q}", i, source.Name, source.Path, source.Data, want[i].Name, want[i].Path, want[i].Data)
		}
	}

	var archived []dr.BackupFile
	trailer := func(files []dr.BackupFile) (string, []byte, error) {
		archived = files
		return manifestTrailer(files)
	}
	if err := writeArchive(context.Background(), io.Discard, sources, backupTestTime, trailer); err != nil {
		t.Fatalf("writeArchive: %v", err)
	}
	if len(archived) != 4 || archived[1].Size != 200 || archived[1].SHA256 != digest(big) || archived[2].SHA256 != digest(`{"type":"object"}`) {
		t.Fatalf("archived = %+v", archived)
	}
}
