// Package dr_test tests the backup and restore use cases of package dr from
// the outside, built the way the CLI builds them: over the real archive and
// file adapter, internal/infra/backupfile. They cannot be tests of package
// dr: backupfile imports dr, whose ports it implements, so a test inside dr
// that imported it would close an import cycle. backup_test.go and
// restore_test.go check what Backup, Restore and VerifyBackup guarantee;
// archive_characterization_test.go pins the archives they write and read,
// byte for byte. The tests that need no adapter (entry names) are tests of
// package dr itself; those of truncate moved with the use case to package
// truncate.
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

// fakeClock is a dr.Clock stopped at now. No call changes it, so it may be
// shared. The bundler and the snapshotter of these tests are charBundler and
// charSnapshotter of archive_characterization_test.go.
type fakeClock struct{ now time.Time }

// Now returns the stopped time.
func (f fakeClock) Now() time.Time { return f.now }

// backupTestTime is the time of the clock of newTestBackupService and the
// created_at of the archives writeV2Archive builds; restore_test.go compares
// what a restore reports with it. A fixed instant, shared because both files
// must agree on it; nothing writes it.
var backupTestTime = time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)

// newBackupService builds a BackupService the way the CLI does: bound to the
// repository at repoPath, over the real archive and file adapter bound to the
// same repository, recording the version of the running binary unless the
// options override it. The fake bundler and snapshotter ignore the binding.
func newBackupService(repoPath string, bundler dr.Bundler, snapshotter dr.SidecarSnapshotter, clock dr.Clock) *dr.BackupService {
	return dr.NewBackupService(repoPath, dr.BackupPorts{Bundler: bundler, Snapshotter: snapshotter, Files: backupfile.Files{RepoPath: repoPath}, Clock: clock}, buildinfo.ResolvedVersion())
}

// newTestBackupService builds a BackupService bound to the repository at
// repoPath, over a bundler that writes bundle, a snapshotter that writes
// "snapshot" and a clock stopped at backupTestTime, recording the version of
// the running binary.
func newTestBackupService(repoPath string, bundle []byte) *dr.BackupService {
	return newBackupService(repoPath, &charBundler{payload: bundle}, &charSnapshotter{payload: []byte("snapshot")}, fakeClock{now: backupTestTime})
}

// writeRepoFixture creates, in a new temporary directory, the untracked
// repository files a backup must carry (db.yaml and files of collections/
// and migrations/), and returns the directory and the content of each file
// by slash-separated path. Unlike charWriteRepo it holds no file a backup
// must leave out. It fails the test when a file cannot be written.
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

// archivedEntry is one entry read back from an archive: its name and its
// content.
type archivedEntry struct {
	name string
	data []byte
}

// readArchivedEntries returns the name and content of every entry of the
// gzip-compressed tar at path, in archive order, and fails the test when it
// cannot be read. Unlike charReadArchive it does not require exactly one
// gzip member with nothing after it, and drops the headers: these tests
// check what an archive holds, not how it is framed.
//
// Time: O(A) | Space: O(A), where A is the uncompressed size of the archive.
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

// readTarball returns the content of every entry of the archive at path by
// entry name; of two entries with one name, the later wins.
//
// Time: O(A) | Space: O(A), with A as in readArchivedEntries.
func readTarball(t *testing.T, path string) map[string][]byte {
	t.Helper()
	out := map[string][]byte{}
	for _, entry := range readArchivedEntries(t, path) {
		out[entry.name] = entry.data
	}
	return out
}

// readBackupManifest decodes backup.json from the entries of an archive, as
// readTarball returns them, and fails the test when there is none or it is
// not JSON.
//
// Time: O(m) | Space: O(m), where m is the size of backup.json.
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

// backupDigest returns the SHA-256 of data in hex, the form backup.json
// records.
//
// Time: O(n) | Space: O(1), where n is len(data).
func backupDigest(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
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

// TestBackupWritesManifestAndBundle checks a backup of a repository that
// holds only db.yaml: the result (output path, bundle hash, format version,
// two files), the bundle and db.yaml archived as they are, and backup.json
// with the bundle's hash and size, the version the options give and the
// clock's time. These are what restore and an operator rely on.
func TestBackupWritesManifestAndBundle(t *testing.T) {
	repoDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(repoDir, "db.yaml"), []byte("version: 2\nname: test\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	out := filepath.Join(t.TempDir(), "backup.tar.gz")
	svc := newTestBackupService(repoDir, []byte("bundle-data"))
	result, err := svc.Backup(context.Background(), dr.BackupOptions{OutputPath: out, LedgerDBVersion: "v9.9.9"})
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

// TestBackupRecordsRunningBinaryVersion checks that a backup whose options
// give no version records the one the service was built with, which the
// CLI takes from the running binary (buildinfo), and not a fixed string such
// as the "0.2.3" the first releases of backup wrote whatever their version.
func TestBackupRecordsRunningBinaryVersion(t *testing.T) {
	repoDir := t.TempDir()
	out := filepath.Join(t.TempDir(), "b.tgz")
	if _, err := newTestBackupService(repoDir, []byte("b")).Backup(context.Background(), dr.BackupOptions{OutputPath: out}); err != nil {
		t.Fatal(err)
	}
	manifest := readBackupManifest(t, readTarball(t, out))
	if manifest.LedgerDBVersion != buildinfo.ResolvedVersion() || manifest.LedgerDBVersion == "0.2.3" {
		t.Fatalf("ledgerdb_version = %q, want buildinfo %q", manifest.LedgerDBVersion, buildinfo.ResolvedVersion())
	}
}

// TestBackupV2ArchivesRepositoryFilesWithHashes checks that a backup
// archives every repository file under repo/ with its content, puts
// backup.json last, and lists in it every other entry with the size and
// sha256 of the bytes archived: restore checks each entry against that list.
func TestBackupV2ArchivesRepositoryFilesWithHashes(t *testing.T) {
	repoDir, fixture := writeRepoFixture(t)
	out := filepath.Join(t.TempDir(), "b.tgz")
	result, err := newTestBackupService(repoDir, []byte("bundle")).Backup(context.Background(), dr.BackupOptions{OutputPath: out})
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

// TestBackupArchivesSidecarSnapshotNotTheLiveFile checks that with the
// sidecar included the archive holds what the snapshotter made of the
// sidecar path, not the bytes of the live file (a copy of a live SQLite file
// can be torn), that the snapshot comes before the bundle, and that the
// result and backup.json say the sidecar is included.
func TestBackupArchivesSidecarSnapshotNotTheLiveFile(t *testing.T) {
	repoDir := t.TempDir()
	sidecar := filepath.Join(t.TempDir(), "index.db")
	if err := os.WriteFile(sidecar, []byte("live file bytes"), 0o644); err != nil {
		t.Fatal(err)
	}
	var log []string
	snapshotter := &charSnapshotter{payload: []byte("consistent snapshot"), log: &log}
	svc := newBackupService(repoDir, &charBundler{payload: []byte("bundle"), log: &log}, snapshotter, fakeClock{now: backupTestTime})

	out := filepath.Join(t.TempDir(), "b.tgz")
	result, err := svc.Backup(context.Background(), dr.BackupOptions{OutputPath: out, IncludeSidecar: true, SidecarPath: sidecar})
	if err != nil {
		t.Fatalf("backup: %v", err)
	}
	if !result.IncludesSidecar {
		t.Fatal("expected includes_sidecar")
	}
	if snapshotter.srcPath != sidecar {
		t.Fatalf("snapshot source = %q, want %q", snapshotter.srcPath, sidecar)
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

// TestBackupSidecarRequiresPath checks that including the sidecar without
// its path fails with ErrSidecarPathRequired, which the CLI reports as a
// usage error, and writes no archive.
func TestBackupSidecarRequiresPath(t *testing.T) {
	out := filepath.Join(t.TempDir(), "b.tgz")
	_, err := newTestBackupService(t.TempDir(), []byte("b")).Backup(context.Background(), dr.BackupOptions{OutputPath: out, IncludeSidecar: true})
	if !errors.Is(err, dr.ErrSidecarPathRequired) {
		t.Fatalf("expected ErrSidecarPathRequired, got %v", err)
	}
	if _, err := os.Stat(out); err == nil {
		t.Fatal("no archive may be written")
	}
}

// TestBackupSidecarWithoutSnapshotterFails checks that including the
// sidecar fails when the service was built without a snapshotter, instead
// of writing an archive without it.
func TestBackupSidecarWithoutSnapshotterFails(t *testing.T) {
	svc := newBackupService(t.TempDir(), &charBundler{payload: []byte("b")}, nil, fakeClock{now: backupTestTime})
	out := filepath.Join(t.TempDir(), "b.tgz")
	_, err := svc.Backup(context.Background(), dr.BackupOptions{OutputPath: out, IncludeSidecar: true, SidecarPath: "x.db"})
	if err == nil {
		t.Fatal("expected error without snapshotter")
	}
}

// TestBackupFailsWhenOutputIsADirectory checks that an output path taken by
// a directory fails the backup when the archive is moved into place, and
// that the temporary file written beside it is removed.
func TestBackupFailsWhenOutputIsADirectory(t *testing.T) {
	outDir := t.TempDir()
	out := filepath.Join(outDir, "taken")
	if err := os.Mkdir(out, 0o755); err != nil {
		t.Fatal(err)
	}
	_, err := newTestBackupService(t.TempDir(), []byte("b")).Backup(context.Background(), dr.BackupOptions{OutputPath: out})
	if err == nil {
		t.Fatal("expected rename onto a directory to fail")
	}
	if names := backupDirEntries(t, outDir); len(names) != 1 || names[0] != "taken" {
		t.Fatalf("temp file not cleaned up: %v", names)
	}
}

// TestBackupUnwritableOutputDirectory checks that an output directory the
// user cannot write fails the backup and is left empty. Skipped on Windows
// and for root, where the permission does not stop the write.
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
	_, err := newTestBackupService(t.TempDir(), []byte("b")).Backup(context.Background(), dr.BackupOptions{OutputPath: out})
	if err == nil {
		t.Fatal("expected error for unwritable output directory")
	}
	if names := backupDirEntries(t, outDir); len(names) != 0 {
		t.Fatalf("unexpected files: %v", names)
	}
}

// TestBackupHonorsCanceledContext checks that a canceled context fails the
// backup with an error matching context.Canceled and leaves the output
// directory empty, so Ctrl-C stops a long backup cleanly.
func TestBackupHonorsCanceledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	outDir := t.TempDir()
	out := filepath.Join(outDir, "b.tgz")
	repoDir, _ := writeRepoFixture(t)
	_, err := newTestBackupService(repoDir, []byte("bundle")).Backup(ctx, dr.BackupOptions{OutputPath: out})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if names := backupDirEntries(t, outDir); len(names) != 0 {
		t.Fatalf("unexpected files: %v", names)
	}
}

// TestBackupRejectsRepositoryFileNamesRestoreWouldRefuse checks that a
// repository file whose name restore refuses (a backslash) fails the
// backup: a backup must never write an archive its own restore refuses.
// Skipped on Windows, where a backslash is a separator.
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
	if _, err := newTestBackupService(repoDir, []byte("b")).Backup(context.Background(), dr.BackupOptions{OutputPath: out}); err == nil {
		t.Fatal("expected backup to refuse a name restore cannot extract safely")
	}
}
