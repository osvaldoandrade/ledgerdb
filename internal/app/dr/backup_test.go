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
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/app/dr"
	"github.com/osvaldoandrade/ledgerdb/internal/buildinfo"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/backupfile"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/backupfix"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/fakes"
)

// newBackupService builds a BackupService the way the CLI does: bound to the
// repository at repoPath, over the real archive and file adapter bound to the
// same repository, recording the version of the running binary unless the
// options override it. The fake bundler and snapshotter ignore the binding.
func newBackupService(repoPath string, bundler dr.Bundler, snapshotter dr.SidecarSnapshotter, clock chain.Clock) *dr.BackupService {
	return dr.NewBackupService(repoPath, dr.BackupPorts{Bundler: bundler, Snapshotter: snapshotter, Files: backupfile.Files{RepoPath: repoPath}, Clock: clock}, buildinfo.ResolvedVersion())
}

// newTestBackupService builds a BackupService bound to the repository at
// repoPath, over a bundler that writes bundle, a snapshotter that writes
// "snapshot" and a clock stopped at backupfix.TestTime, recording the
// version of the running binary.
func newTestBackupService(repoPath string, bundle []byte) *dr.BackupService {
	return newBackupService(repoPath, &backupfix.Bundler{Payload: bundle}, &backupfix.Snapshotter{Payload: []byte("snapshot")}, fakes.Clock{At: backupfix.TestTime})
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
	if !manifest.CreatedAt.Equal(backupfix.TestTime) {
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
	repoDir, fixture := backupfix.WriteRepoFixture(t)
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
	snapshotter := &backupfix.Snapshotter{Payload: []byte("consistent snapshot"), Log: &log}
	svc := newBackupService(repoDir, &backupfix.Bundler{Payload: []byte("bundle"), Log: &log}, snapshotter, fakes.Clock{At: backupfix.TestTime})

	out := filepath.Join(t.TempDir(), "b.tgz")
	result, err := svc.Backup(context.Background(), dr.BackupOptions{OutputPath: out, IncludeSidecar: true, SidecarPath: sidecar})
	if err != nil {
		t.Fatalf("backup: %v", err)
	}
	if !result.IncludesSidecar {
		t.Fatal("expected includes_sidecar")
	}
	if snapshotter.SrcPath != sidecar {
		t.Fatalf("snapshot source = %q, want %q", snapshotter.SrcPath, sidecar)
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
	svc := newBackupService(t.TempDir(), &backupfix.Bundler{Payload: []byte("b")}, nil, fakes.Clock{At: backupfix.TestTime})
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
	if names := backupfix.DirEntries(t, outDir); len(names) != 1 || names[0] != "taken" {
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
	if names := backupfix.DirEntries(t, outDir); len(names) != 0 {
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
	repoDir, _ := backupfix.WriteRepoFixture(t)
	_, err := newTestBackupService(repoDir, []byte("bundle")).Backup(ctx, dr.BackupOptions{OutputPath: out})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if names := backupfix.DirEntries(t, outDir); len(names) != 0 {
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

// migratingFiles is the file side of a backup of a repository that another
// process migrates at the worst moment: it runs migrate right before the
// archive is written, when the repository is bundled and the bundle, which
// may take minutes to compress, is about to be read.
type migratingFiles struct {
	backupfile.Files
	migrate func()
}

// WriteArchive runs migrate, then writes the archive as backupfile.Files
// does.
func (f migratingFiles) WriteArchive(ctx context.Context, path string, sources []dr.ArchiveSource, modTime time.Time, trailer func([]dr.BackupFile) (string, []byte, error)) error {
	f.migrate()
	return f.Files.WriteArchive(ctx, path, sources, modTime, trailer)
}

// TestBackupOfARepositoryMigratedMeanwhileIsConsistent checks the invariant
// of a backup taken while a migration is applied: the archive never names in
// db.yaml a migration whose files it lacks. A migration that lands while the
// repository is bundled, or while the archive is written, is either wholly in
// the archive or wholly absent; since the repository files are copied before
// the bundle, it is absent. The old backup listed those files after the
// bundle and read them while it wrote the archive, so db.yaml could name a
// migration, read last, whose schema and migration file the listing did not
// have: `migrate apply` then skipped it for good in the restored repository.
func TestBackupOfARepositoryMigratedMeanwhileIsConsistent(t *testing.T) {
	const applied = "version: 2\nname: test\nstream_layout: sharded\nhistory_mode: append\napplied_migrations: 0001_add_status,0002_invoices\n"
	for _, when := range []string{"while the repository is bundled", "while the archive is written"} {
		t.Run(when, func(t *testing.T) {
			repoDir, before := backupfix.WriteRepoFixture(t)
			// What `migrate apply` does for a new migration, in its order: the
			// files of the collection first, its name in db.yaml last.
			migrate := func() {
				backupfix.WriteFile(t, filepath.Join(repoDir, "migrations", "0002_invoices.json"), `{"collection":"invoices","schema":{"type":"object"}}`)
				backupfix.WriteFile(t, filepath.Join(repoDir, "collections", "invoices", "schema.json"), `{"type":"object"}`)
				backupfix.WriteFile(t, filepath.Join(repoDir, "db.yaml"), applied)
			}
			bundler := &backupfix.Bundler{Payload: []byte("bundle")}
			files := migratingFiles{Files: backupfile.Files{RepoPath: repoDir}, migrate: func() {}}
			if when == "while the repository is bundled" {
				bundler.Stage = func(bundlePath string) error {
					migrate()
					return os.WriteFile(bundlePath, []byte("bundle"), 0o644)
				}
			} else {
				files.migrate = migrate
			}
			svc := dr.NewBackupService(repoDir, dr.BackupPorts{Bundler: bundler, Files: files, Clock: fakes.Clock{At: backupfix.TestTime}}, buildinfo.ResolvedVersion())
			out := filepath.Join(t.TempDir(), "b.tgz")
			if _, err := svc.Backup(context.Background(), dr.BackupOptions{OutputPath: out}); err != nil {
				t.Fatalf("backup: %v", err)
			}

			archived := readTarball(t, out)
			named := strings.Contains(string(archived["repo/db.yaml"]), "0002_invoices")
			_, schema := archived["repo/collections/invoices/schema.json"]
			_, migration := archived["repo/migrations/0002_invoices.json"]
			if named != schema || named != migration {
				t.Fatalf("the archive holds part of the migration: named in db.yaml %v, schema %v, migration file %v", named, schema, migration)
			}
			if named {
				t.Fatal("the archive holds a migration applied after the repository files were copied")
			}
			// The archive is the repository as it was before the migration.
			for rel, content := range before {
				if got := string(archived["repo/"+rel]); got != content {
					t.Fatalf("repo/%s archived as %q, want %q", rel, got, content)
				}
			}
			if len(archived) != len(before)+2 { // the bundle and backup.json
				t.Fatalf("archive holds %d entries, want %d", len(archived), len(before)+2)
			}
		})
	}
}

// listingFiles is the file side of a backup of a repository that another
// process migrates while its files are copied: it runs migrate when the
// first file of collections/ is listed, which is after db.yaml was read and
// before migrations/ is listed.
type listingFiles struct {
	backupfile.Files
	migrate func()
}

// RepoFiles copies the roots as backupfile.Files does, and runs migrate
// once, at the first file of collections/.
func (f listingFiles) RepoFiles(ctx context.Context, roots []string, name func(rel string) (string, error), room int64) ([]dr.ArchiveSource, error) {
	migrated := false
	return f.Files.RepoFiles(ctx, roots, func(rel string) (string, error) {
		if !migrated && strings.HasPrefix(rel, "collections/") {
			migrated = true
			f.migrate()
		}
		return name(rel)
	}, room)
}

// TestBackupOfARepositoryMigratedWhileItsFilesAreCopiedIsConsistent checks
// the invariant of a backup for the one moment the test above cannot reach:
// a migration applied while the repository files are copied, once the other
// roots are being listed. db.yaml is read before they are, so the archive
// holds the db.yaml of before, which does not name the migration; what the
// later listing still caught of it (its migration file) is in the archive
// as a migration that is pending, and is applied again on the restored
// repository. The copy once listed every root before it read db.yaml: the
// archive then named the migration in db.yaml and lacked the schema of its
// collection, which a restored repository never applies again.
func TestBackupOfARepositoryMigratedWhileItsFilesAreCopiedIsConsistent(t *testing.T) {
	const applied = "version: 2\nname: test\nstream_layout: sharded\nhistory_mode: append\napplied_migrations: 0001_add_status,0002_invoices\n"
	repoDir, before := backupfix.WriteRepoFixture(t)
	migrated := false
	files := listingFiles{Files: backupfile.Files{RepoPath: repoDir}, migrate: func() {
		migrated = true
		backupfix.WriteFile(t, filepath.Join(repoDir, "migrations", "0002_invoices.json"), `{"collection":"invoices","schema":{"type":"object"}}`)
		backupfix.WriteFile(t, filepath.Join(repoDir, "collections", "invoices", "schema.json"), `{"type":"object"}`)
		backupfix.WriteFile(t, filepath.Join(repoDir, "db.yaml"), applied)
	}}
	svc := dr.NewBackupService(repoDir, dr.BackupPorts{Bundler: &backupfix.Bundler{Payload: []byte("bundle")}, Files: files, Clock: fakes.Clock{At: backupfix.TestTime}}, buildinfo.ResolvedVersion())
	out := filepath.Join(t.TempDir(), "b.tgz")
	if _, err := svc.Backup(context.Background(), dr.BackupOptions{OutputPath: out}); err != nil || !migrated {
		t.Fatalf("backup: %v (migration applied meanwhile: %v)", err, migrated)
	}

	archived := readTarball(t, out)
	_, schema := archived["repo/collections/invoices/schema.json"]
	_, migration := archived["repo/migrations/0002_invoices.json"]
	if named := strings.Contains(string(archived["repo/db.yaml"]), "0002_invoices"); named && (!schema || !migration) {
		t.Fatalf("db.yaml names a migration the archive lacks: schema %v, migration file %v", schema, migration)
	}
	// The archive holds every file as it was before the migration, db.yaml
	// first of all.
	for rel, content := range before {
		if got := string(archived["repo/"+rel]); got != content {
			t.Fatalf("repo/%s archived as %q, want %q", rel, got, content)
		}
	}
}

// TestBackupReadsTheRepositoryFilesBeforeTheBundle checks the order the
// invariant above rests on: every repository file is read before the bundler
// runs, so a file that changes or disappears while the repository is bundled
// is archived as it was, and nothing of the repository is read after.
func TestBackupReadsTheRepositoryFilesBeforeTheBundle(t *testing.T) {
	repoDir, before := backupfix.WriteRepoFixture(t)
	bundler := &backupfix.Bundler{Stage: func(bundlePath string) error {
		if err := os.Remove(filepath.Join(repoDir, "collections", "users", "indexes.json")); err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(repoDir, "db.yaml"), []byte("version: 2\nname: later\n"), 0o644); err != nil {
			return err
		}
		return os.WriteFile(bundlePath, []byte("bundle"), 0o644)
	}}
	out := filepath.Join(t.TempDir(), "b.tgz")
	if _, err := newBackupService(repoDir, bundler, nil, fakes.Clock{At: backupfix.TestTime}).Backup(context.Background(), dr.BackupOptions{OutputPath: out}); err != nil {
		t.Fatalf("backup: %v", err)
	}
	archived := readTarball(t, out)
	for rel, content := range before {
		if got, ok := archived["repo/"+rel]; !ok || string(got) != content {
			t.Fatalf("repo/%s archived as %q (present %v), want %q", rel, got, ok, content)
		}
	}
}

// TestBackupStagesNextToItsOutput checks where the bundle is staged: in a
// private directory of the directory the archive goes to, or, when that
// directory is yet to be created, of the nearest directory above it that
// exists, never in the temporary directory of the process, which may be too
// small for a bundle; and that the directory is gone afterwards.
func TestBackupStagesNextToItsOutput(t *testing.T) {
	tmp := testutil.IsolateTemp(t)
	base := t.TempDir()
	for _, out := range []string{filepath.Join(base, "b.tgz"), filepath.Join(base, "new", "deeper", "b.tgz")} {
		bundler := &backupfix.Bundler{Payload: []byte("bundle")}
		if _, err := newBackupService(t.TempDir(), bundler, nil, fakes.Clock{At: backupfix.TestTime}).Backup(context.Background(), dr.BackupOptions{OutputPath: out}); err != nil {
			t.Fatalf("backup to %s: %v", out, err)
		}
		charAssertStagingDir(t, filepath.Dir(bundler.BundlePath), base, "ledgerdb-backup-")
		if runtime.GOOS != "windows" && bundler.StagingPerm != 0o700 {
			t.Fatalf("staging directory mode = %04o, want 0700", bundler.StagingPerm)
		}
		backupfix.AssertDir(t, filepath.Dir(out), "b.tgz")
	}
	backupfix.AssertDir(t, base, "b.tgz", "new")
	backupfix.AssertDir(t, tmp)
}

// TestBackupOfAnUnreadableRepositoryFile pins the error of a repository file
// that cannot be opened: "open <path>: " and the error of the operating
// system, the text it had when the file was read while the archive was
// written; the backup now meets it before it bundles, and still leaves
// nothing behind.
func TestBackupOfAnUnreadableRepositoryFile(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("a file mode does not refuse reads on Windows")
	}
	if os.Geteuid() == 0 {
		t.Skip("root ignores file permissions")
	}
	tmp := testutil.IsolateTemp(t)
	repoDir, _ := backupfix.WriteRepoFixture(t)
	locked := filepath.Join(repoDir, "collections", "users", "schema.json")
	if err := os.Chmod(locked, 0o000); err != nil {
		t.Fatal(err)
	}
	outDir := t.TempDir()
	_, err := newTestBackupService(repoDir, []byte("bundle")).Backup(context.Background(), dr.BackupOptions{OutputPath: filepath.Join(outDir, "b.tgz")})
	var pathErr *fs.PathError
	if !errors.As(err, &pathErr) || pathErr.Op != "open" || pathErr.Path != locked {
		t.Fatalf("error = %v, want an open error of %s", err, locked)
	}
	backupfix.AssertErr(t, err, "open "+locked+": "+pathErr.Error(), fs.ErrPermission)
	backupfix.AssertDir(t, outDir)
	backupfix.AssertDir(t, tmp)
}
