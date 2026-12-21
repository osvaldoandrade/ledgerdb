package dr

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/buildinfo"
)

type fakeClock struct{ now time.Time }

func (f fakeClock) Now() time.Time { return f.now }

type fakeBundler struct {
	payload []byte
	err     error
	log     *[]string
}

func (f *fakeBundler) Bundle(_ context.Context, _, bundlePath string) error {
	if f.log != nil {
		*f.log = append(*f.log, "bundle")
	}
	if f.err != nil {
		return f.err
	}
	return os.WriteFile(bundlePath, f.payload, 0o644)
}

type fakeSnapshotter struct {
	payload []byte
	err     error
	src     string
	log     *[]string
}

func (f *fakeSnapshotter) SnapshotTo(_ context.Context, srcPath, dstPath string) error {
	f.src = srcPath
	if f.log != nil {
		*f.log = append(*f.log, "snapshot")
	}
	if f.err != nil {
		return f.err
	}
	return os.WriteFile(dstPath, f.payload, 0o644)
}

// faultyFile wraps the real temp file and injects failures, the way a full
// disk (write), an I/O error on flush (sync) or a network filesystem that
// reports deferred write errors (close) would.
type faultyFile struct {
	*os.File
	failWriteAfter int64 // fail once more than this many bytes were written; <0 disables
	written        int64
	syncErr        error
	closeErr       error
}

func (f *faultyFile) Write(p []byte) (int, error) {
	if f.failWriteAfter >= 0 && f.written+int64(len(p)) > f.failWriteAfter {
		return 0, errors.New("injected write failure: no space left on device")
	}
	n, err := f.File.Write(p)
	f.written += int64(n)
	return n, err
}

func (f *faultyFile) Sync() error {
	if f.syncErr != nil {
		return f.syncErr
	}
	return f.File.Sync()
}

func (f *faultyFile) Close() error {
	err := f.File.Close()
	if f.closeErr != nil {
		return f.closeErr
	}
	return err
}

var backupTestTime = time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)

func newTestBackupService(bundle []byte) *BackupService {
	return NewBackupService(&fakeBundler{payload: bundle}, &fakeSnapshotter{payload: []byte("snapshot")}, fakeClock{now: backupTestTime})
}

// writeRepoFixture creates the untracked repository files a backup must carry.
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
		path := filepath.Join(repoDir, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return repoDir, files
}

type archivedEntry struct {
	name string
	data []byte
}

func readArchivedEntries(t *testing.T, path string) []archivedEntry {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	gz, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = gz.Close() }()
	tr := tar.NewReader(gz)
	var entries []archivedEntry
	for {
		h, err := tr.Next()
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
		entries = append(entries, archivedEntry{name: h.Name, data: data})
	}
	return entries
}

func readTarball(t *testing.T, path string) map[string][]byte {
	t.Helper()
	out := map[string][]byte{}
	for _, entry := range readArchivedEntries(t, path) {
		out[entry.name] = entry.data
	}
	return out
}

func readBackupManifest(t *testing.T, files map[string][]byte) BackupManifest {
	t.Helper()
	data, ok := files[BackupManifestName]
	if !ok {
		t.Fatalf("archive has no %s", BackupManifestName)
	}
	var manifest BackupManifest
	if err := json.Unmarshal(data, &manifest); err != nil {
		t.Fatalf("parse manifest: %v", err)
	}
	return manifest
}

func backupDigest(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// backupDirEntries lists a directory so tests can prove no temp or partial file was
// left behind.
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

func TestBackupWritesManifestAndBundle(t *testing.T) {
	repoDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(repoDir, "db.yaml"), []byte("version: 2\nname: test\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	out := filepath.Join(t.TempDir(), "backup.tar.gz")
	svc := newTestBackupService([]byte("bundle-data"))
	result, err := svc.Backup(context.Background(), repoDir, BackupOptions{OutputPath: out, LedgerDBVersion: "v9.9.9"})
	if err != nil {
		t.Fatalf("backup: %v", err)
	}
	if result.OutputPath != out {
		t.Fatalf("expected output %s, got %s", out, result.OutputPath)
	}
	if result.BundleHash != backupDigest([]byte("bundle-data")) {
		t.Fatalf("bundle hash mismatch: %s", result.BundleHash)
	}
	if result.FormatVersion != BackupFormatVersion || result.Files != 2 {
		t.Fatalf("unexpected result %+v", result)
	}

	files := readTarball(t, out)
	if string(files[BackupBundleName]) != "bundle-data" {
		t.Fatalf("bundle payload not preserved")
	}
	if string(files[BackupRepoDir+"/db.yaml"]) != "version: 2\nname: test\n" {
		t.Fatalf("expected repo/db.yaml in archive, got entries %v", files)
	}
	manifest := readBackupManifest(t, files)
	if manifest.FormatVersion != BackupFormatVersion {
		t.Fatalf("expected format version %d, got %d", BackupFormatVersion, manifest.FormatVersion)
	}
	if manifest.BundleHash != result.BundleHash || manifest.BundleSize != int64(len("bundle-data")) {
		t.Fatalf("manifest bundle fields mismatch: %+v", manifest)
	}
	if manifest.LedgerDBVersion != "v9.9.9" {
		t.Fatalf("expected version override, got %q", manifest.LedgerDBVersion)
	}
	if !manifest.CreatedAt.Equal(backupTestTime) {
		t.Fatalf("created_at = %v", manifest.CreatedAt)
	}
}

func TestBackupRecordsRunningBinaryVersion(t *testing.T) {
	repoDir := t.TempDir()
	out := filepath.Join(t.TempDir(), "b.tgz")
	if _, err := newTestBackupService([]byte("b")).Backup(context.Background(), repoDir, BackupOptions{OutputPath: out}); err != nil {
		t.Fatal(err)
	}
	manifest := readBackupManifest(t, readTarball(t, out))
	if manifest.LedgerDBVersion != buildinfo.ResolvedVersion() || manifest.LedgerDBVersion == "0.2.3" {
		t.Fatalf("ledgerdb_version = %q, want buildinfo %q", manifest.LedgerDBVersion, buildinfo.ResolvedVersion())
	}
}

func TestBackupV2ArchivesRepositoryFilesWithHashes(t *testing.T) {
	repoDir, fixture := writeRepoFixture(t)
	out := filepath.Join(t.TempDir(), "b.tgz")
	result, err := newTestBackupService([]byte("bundle")).Backup(context.Background(), repoDir, BackupOptions{OutputPath: out})
	if err != nil {
		t.Fatalf("backup: %v", err)
	}

	entries := readArchivedEntries(t, out)
	if last := entries[len(entries)-1].name; last != BackupManifestName {
		t.Fatalf("backup.json must be the last entry, got %s", last)
	}
	archived := map[string][]byte{}
	for _, entry := range entries {
		archived[entry.name] = entry.data
	}
	for rel, content := range fixture {
		got, ok := archived[BackupRepoDir+"/"+rel]
		if !ok {
			t.Fatalf("archive is missing repo/%s", rel)
		}
		if string(got) != content {
			t.Fatalf("repo/%s content mismatch", rel)
		}
	}

	manifest := readBackupManifest(t, archived)
	if len(manifest.Files) != len(entries)-1 || result.Files != len(manifest.Files) {
		t.Fatalf("manifest lists %d files, archive has %d entries besides backup.json (result %d)",
			len(manifest.Files), len(entries)-1, result.Files)
	}
	for _, file := range manifest.Files {
		data, ok := archived[file.Name]
		if !ok {
			t.Fatalf("manifest lists %s which is not archived", file.Name)
		}
		if file.Size != int64(len(data)) || file.SHA256 != backupDigest(data) {
			t.Fatalf("manifest entry %s does not describe the archived bytes", file.Name)
		}
	}
}

func TestBackupArchivesSidecarSnapshotNotTheLiveFile(t *testing.T) {
	repoDir := t.TempDir()
	sidecar := filepath.Join(t.TempDir(), "index.db")
	if err := os.WriteFile(sidecar, []byte("live file bytes"), 0o644); err != nil {
		t.Fatal(err)
	}
	var log []string
	snapshotter := &fakeSnapshotter{payload: []byte("consistent snapshot"), log: &log}
	svc := NewBackupService(&fakeBundler{payload: []byte("bundle"), log: &log}, snapshotter, fakeClock{now: backupTestTime})

	out := filepath.Join(t.TempDir(), "b.tgz")
	result, err := svc.Backup(context.Background(), repoDir, BackupOptions{OutputPath: out, IncludeSidecar: true, SidecarPath: sidecar})
	if err != nil {
		t.Fatalf("backup: %v", err)
	}
	if !result.IncludesSidecar {
		t.Fatal("expected includes_sidecar")
	}
	if snapshotter.src != sidecar {
		t.Fatalf("snapshot source = %q, want %q", snapshotter.src, sidecar)
	}
	// Snapshot first: everything it indexed is then guaranteed to be in the
	// bundle taken right after.
	if strings.Join(log, ",") != "snapshot,bundle" {
		t.Fatalf("expected snapshot before bundle, got %v", log)
	}
	files := readTarball(t, out)
	if string(files[SidecarDirName+"/index.db"]) != "consistent snapshot" {
		t.Fatalf("archive must hold the snapshot, got %q", files[SidecarDirName+"/index.db"])
	}
	if !readBackupManifest(t, files).IncludesSidecar {
		t.Fatal("manifest must record includes_sidecar")
	}
}

func TestBackupSidecarRequiresPath(t *testing.T) {
	out := filepath.Join(t.TempDir(), "b.tgz")
	_, err := newTestBackupService([]byte("b")).Backup(context.Background(), t.TempDir(), BackupOptions{OutputPath: out, IncludeSidecar: true})
	if !errors.Is(err, ErrSidecarPathRequired) {
		t.Fatalf("expected ErrSidecarPathRequired, got %v", err)
	}
	if _, err := os.Stat(out); err == nil {
		t.Fatal("no archive may be written")
	}
}

func TestBackupSidecarWithoutSnapshotterFails(t *testing.T) {
	svc := NewBackupService(&fakeBundler{payload: []byte("b")}, nil, fakeClock{now: backupTestTime})
	out := filepath.Join(t.TempDir(), "b.tgz")
	_, err := svc.Backup(context.Background(), t.TempDir(), BackupOptions{OutputPath: out, IncludeSidecar: true, SidecarPath: "x.db"})
	if err == nil {
		t.Fatal("expected error without snapshotter")
	}
}

// Every failure must return an error, leave no temporary or partial file in
// the output directory, and keep a previous archive at the output path intact.
// The old implementation truncated the previous archive and left a partial one
// behind when, for example, the sidecar could not be read.
func TestBackupFailureLeavesNoPartialArchive(t *testing.T) {
	cases := []struct {
		name    string
		wantErr string
		setup   func(t *testing.T, svc *BackupService, opts *BackupOptions, repoDir string)
	}{
		{
			// An incompressible bundle larger than the write buffer makes the
			// failure surface while entries are still being streamed.
			name:    "write fails mid-stream",
			wantErr: "archive repo.bundle",
			setup: func(_ *testing.T, svc *BackupService, _ *BackupOptions, _ string) {
				payload := make([]byte, 3*archiveWriteBuffer)
				if _, err := rand.Read(payload); err != nil {
					panic(err)
				}
				svc.bundler = &fakeBundler{payload: payload}
				svc.createTemp = faultyCreateTemp(func(f *faultyFile) { f.failWriteAfter = archiveWriteBuffer + 1 })
			},
		},
		{
			name:    "write fails while finishing the stream",
			wantErr: "write backup archive",
			setup: func(_ *testing.T, svc *BackupService, _ *BackupOptions, _ string) {
				svc.createTemp = faultyCreateTemp(func(f *faultyFile) { f.failWriteAfter = 64 })
			},
		},
		{
			name:    "sync fails",
			wantErr: "sync backup archive",
			setup: func(_ *testing.T, svc *BackupService, _ *BackupOptions, _ string) {
				svc.createTemp = faultyCreateTemp(func(f *faultyFile) { f.syncErr = errors.New("injected EIO on fsync") })
			},
		},
		{
			name:    "close reports a deferred write error",
			wantErr: "close backup archive",
			setup: func(_ *testing.T, svc *BackupService, _ *BackupOptions, _ string) {
				svc.createTemp = faultyCreateTemp(func(f *faultyFile) { f.closeErr = errors.New("injected EDQUOT on close") })
			},
		},
		{
			name:    "sidecar snapshot fails",
			wantErr: "snapshot sidecar",
			setup: func(_ *testing.T, svc *BackupService, opts *BackupOptions, _ string) {
				svc.snapshotter = &fakeSnapshotter{err: errors.New("database is locked")}
				opts.IncludeSidecar = true
				opts.SidecarPath = "index.db"
			},
		},
		{
			name:    "bundle fails",
			wantErr: "git bundle",
			setup: func(_ *testing.T, svc *BackupService, _ *BackupOptions, _ string) {
				svc.bundler = &fakeBundler{err: errors.New("git bundle: exit status 128")}
			},
		},
		{
			// A dangling symlink cannot be archived; it must fail the backup
			// rather than be skipped silently.
			name:    "repository file is not regular",
			wantErr: "collect collections",
			setup: func(t *testing.T, _ *BackupService, _ *BackupOptions, repoDir string) {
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

			svc := newTestBackupService(bytes.Repeat([]byte("bundle-bytes "), 4096))
			opts := BackupOptions{OutputPath: out}
			tc.setup(t, svc, &opts, repoDir)

			_, err := svc.Backup(context.Background(), repoDir, opts)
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

func TestBackupFailsWhenOutputIsADirectory(t *testing.T) {
	outDir := t.TempDir()
	out := filepath.Join(outDir, "taken")
	if err := os.Mkdir(out, 0o755); err != nil {
		t.Fatal(err)
	}
	_, err := newTestBackupService([]byte("b")).Backup(context.Background(), t.TempDir(), BackupOptions{OutputPath: out})
	if err == nil {
		t.Fatal("expected rename onto a directory to fail")
	}
	if names := backupDirEntries(t, outDir); len(names) != 1 || names[0] != "taken" {
		t.Fatalf("temp file not cleaned up: %v", names)
	}
}

func TestBackupUnwritableOutputDirectory(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("directory permissions are not enforced the same way on windows")
	}
	if os.Geteuid() == 0 {
		t.Skip("root ignores directory permissions")
	}
	outDir := t.TempDir()
	if err := os.Chmod(outDir, 0o555); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(outDir, 0o755) })

	out := filepath.Join(outDir, "b.tgz")
	_, err := newTestBackupService([]byte("b")).Backup(context.Background(), t.TempDir(), BackupOptions{OutputPath: out})
	if err == nil {
		t.Fatal("expected error for unwritable output directory")
	}
	if names := backupDirEntries(t, outDir); len(names) != 0 {
		t.Fatalf("unexpected files: %v", names)
	}
}

func TestBackupHonorsCanceledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	outDir := t.TempDir()
	out := filepath.Join(outDir, "b.tgz")
	repoDir, _ := writeRepoFixture(t)
	_, err := newTestBackupService([]byte("bundle")).Backup(ctx, repoDir, BackupOptions{OutputPath: out})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if names := backupDirEntries(t, outDir); len(names) != 0 {
		t.Fatalf("unexpected files: %v", names)
	}
}

// A failure that only surfaces when the gzip footer is flushed must fail the
// backup. The old writer ignored the errors of its deferred Close calls.
func TestWriteArchiveReportsFailureWhileFinishingStream(t *testing.T) {
	src := filepath.Join(t.TempDir(), "bundle")
	if err := os.WriteFile(src, bytes.Repeat([]byte("x"), 10_000), 0o644); err != nil {
		t.Fatal(err)
	}
	sources := []archiveSource{{Name: BackupBundleName, Path: src}}

	var full bytes.Buffer
	if err := writeArchive(context.Background(), &full, sources, &BackupManifest{FormatVersion: BackupFormatVersion}); err != nil {
		t.Fatal(err)
	}
	// Fail on the very last bytes, which are only written by Close.
	w := &limitedWriter{limit: full.Len() - 1}
	err := writeArchive(context.Background(), w, sources, &BackupManifest{FormatVersion: BackupFormatVersion})
	if err == nil {
		t.Fatal("expected an error when the stream cannot be finished")
	}
}

type limitedWriter struct {
	limit   int
	written int
}

func (w *limitedWriter) Write(p []byte) (int, error) {
	if w.written+len(p) > w.limit {
		return 0, fmt.Errorf("injected failure after %d bytes", w.written)
	}
	w.written += len(p)
	return len(p), nil
}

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

func TestBackupRejectsRepositoryFileNamesRestoreWouldRefuse(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("backslash is a separator on windows")
	}
	repoDir := t.TempDir()
	dir := filepath.Join(repoDir, "collections", "users")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, `odd\name.json`), []byte("{}"), 0o644); err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(t.TempDir(), "b.tgz")
	if _, err := newTestBackupService([]byte("b")).Backup(context.Background(), repoDir, BackupOptions{OutputPath: out}); err == nil {
		t.Fatal("expected backup to refuse a name restore cannot extract safely")
	}
}
