package dr_test

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/app/dr"
	"github.com/osvaldoandrade/ledgerdb/internal/buildinfo"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/backupfile"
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

var backupTestTime = time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)

// newBackupService builds a BackupService the way the CLI does: over the real
// archive and file adapter, recording the version of the running binary
// unless the options override it.
func newBackupService(bundler dr.Bundler, snapshotter dr.SidecarSnapshotter, clock dr.Clock) *dr.BackupService {
	return dr.NewBackupService(bundler, snapshotter, backupfile.Files{}, clock, buildinfo.ResolvedVersion())
}

func newTestBackupService(bundle []byte) *dr.BackupService {
	return newBackupService(&fakeBundler{payload: bundle}, &fakeSnapshotter{payload: []byte("snapshot")}, fakeClock{now: backupTestTime})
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

func readBackupManifest(t *testing.T, files map[string][]byte) dr.BackupManifest {
	t.Helper()
	data, ok := files[dr.BackupManifestName]
	if !ok {
		t.Fatalf("archive has no %s", dr.BackupManifestName)
	}
	var manifest dr.BackupManifest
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
	result, err := svc.Backup(context.Background(), repoDir, dr.BackupOptions{OutputPath: out, LedgerDBVersion: "v9.9.9"})
	if err != nil {
		t.Fatalf("backup: %v", err)
	}
	if result.OutputPath != out {
		t.Fatalf("expected output %s, got %s", out, result.OutputPath)
	}
	if result.BundleHash != backupDigest([]byte("bundle-data")) {
		t.Fatalf("bundle hash mismatch: %s", result.BundleHash)
	}
	if result.FormatVersion != dr.BackupFormatVersion || result.Files != 2 {
		t.Fatalf("unexpected result %+v", result)
	}

	files := readTarball(t, out)
	if string(files[dr.BackupBundleName]) != "bundle-data" {
		t.Fatalf("bundle payload not preserved")
	}
	if string(files[dr.BackupRepoDir+"/db.yaml"]) != "version: 2\nname: test\n" {
		t.Fatalf("expected repo/db.yaml in archive, got entries %v", files)
	}
	manifest := readBackupManifest(t, files)
	if manifest.FormatVersion != dr.BackupFormatVersion {
		t.Fatalf("expected format version %d, got %d", dr.BackupFormatVersion, manifest.FormatVersion)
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
	if _, err := newTestBackupService([]byte("b")).Backup(context.Background(), repoDir, dr.BackupOptions{OutputPath: out}); err != nil {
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
	result, err := newTestBackupService([]byte("bundle")).Backup(context.Background(), repoDir, dr.BackupOptions{OutputPath: out})
	if err != nil {
		t.Fatalf("backup: %v", err)
	}

	entries := readArchivedEntries(t, out)
	if last := entries[len(entries)-1].name; last != dr.BackupManifestName {
		t.Fatalf("backup.json must be the last entry, got %s", last)
	}
	archived := map[string][]byte{}
	for _, entry := range entries {
		archived[entry.name] = entry.data
	}
	for rel, content := range fixture {
		got, ok := archived[dr.BackupRepoDir+"/"+rel]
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
	svc := newBackupService(&fakeBundler{payload: []byte("bundle"), log: &log}, snapshotter, fakeClock{now: backupTestTime})

	out := filepath.Join(t.TempDir(), "b.tgz")
	result, err := svc.Backup(context.Background(), repoDir, dr.BackupOptions{OutputPath: out, IncludeSidecar: true, SidecarPath: sidecar})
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
	if string(files[dr.SidecarDirName+"/index.db"]) != "consistent snapshot" {
		t.Fatalf("archive must hold the snapshot, got %q", files[dr.SidecarDirName+"/index.db"])
	}
	if !readBackupManifest(t, files).IncludesSidecar {
		t.Fatal("manifest must record includes_sidecar")
	}
}

func TestBackupSidecarRequiresPath(t *testing.T) {
	out := filepath.Join(t.TempDir(), "b.tgz")
	_, err := newTestBackupService([]byte("b")).Backup(context.Background(), t.TempDir(), dr.BackupOptions{OutputPath: out, IncludeSidecar: true})
	if !errors.Is(err, dr.ErrSidecarPathRequired) {
		t.Fatalf("expected ErrSidecarPathRequired, got %v", err)
	}
	if _, err := os.Stat(out); err == nil {
		t.Fatal("no archive may be written")
	}
}

func TestBackupSidecarWithoutSnapshotterFails(t *testing.T) {
	svc := newBackupService(&fakeBundler{payload: []byte("b")}, nil, fakeClock{now: backupTestTime})
	out := filepath.Join(t.TempDir(), "b.tgz")
	_, err := svc.Backup(context.Background(), t.TempDir(), dr.BackupOptions{OutputPath: out, IncludeSidecar: true, SidecarPath: "x.db"})
	if err == nil {
		t.Fatal("expected error without snapshotter")
	}
}

func TestBackupFailsWhenOutputIsADirectory(t *testing.T) {
	outDir := t.TempDir()
	out := filepath.Join(outDir, "taken")
	if err := os.Mkdir(out, 0o755); err != nil {
		t.Fatal(err)
	}
	_, err := newTestBackupService([]byte("b")).Backup(context.Background(), t.TempDir(), dr.BackupOptions{OutputPath: out})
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
	_, err := newTestBackupService([]byte("b")).Backup(context.Background(), t.TempDir(), dr.BackupOptions{OutputPath: out})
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
	_, err := newTestBackupService([]byte("bundle")).Backup(ctx, repoDir, dr.BackupOptions{OutputPath: out})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if names := backupDirEntries(t, outDir); len(names) != 0 {
		t.Fatalf("unexpected files: %v", names)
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
	if _, err := newTestBackupService([]byte("b")).Backup(context.Background(), repoDir, dr.BackupOptions{OutputPath: out}); err == nil {
		t.Fatal("expected backup to refuse a name restore cannot extract safely")
	}
}
