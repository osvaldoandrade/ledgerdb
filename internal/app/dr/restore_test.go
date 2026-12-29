package dr_test

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/app/dr"
	integrityapp "github.com/osvaldoandrade/ledgerdb/internal/app/integrity"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/backupfile"
)

// fakeRestorer is a dr.BundleRestorer that records what a restore asked of
// it: whether it was called, the bundle bytes, the target and every path it
// was told to forget. It creates the target before it can fail, as git init
// does, so a test sees what a failed restore must undo.
//
// Concurrency: the record is not guarded; a restore calls its ports from
// its own goroutine and each test owns its restorer.
type fakeRestorer struct {
	called    bool
	bundle    []byte
	repoPath  string
	err       error
	forgotten []string
}

// RestoreBundle records the call, the target and the bundle at bundlePath,
// creates repoPath/objects, then returns the scripted error. An unreadable
// bundle fails it before the target is created.
//
// Time: O(b) | Space: O(b), where b is the size of the bundle.
func (f *fakeRestorer) RestoreBundle(_ context.Context, bundlePath, repoPath string) error {
	f.called = true
	f.repoPath = repoPath
	data, err := os.ReadFile(bundlePath)
	if err != nil {
		return err
	}
	f.bundle = data
	// Like git init, create the repository before anything can fail.
	if err := os.MkdirAll(filepath.Join(repoPath, "objects"), 0o755); err != nil {
		return err
	}
	return f.err
}

// ForgetRepo records repoPath: dr.BundleRestorer declares it, and Restore
// calls it for the target of a restore it undoes, VerifyBackup for the
// temporary copy it removes.
func (f *fakeRestorer) ForgetRepo(repoPath string) {
	f.forgotten = append(f.forgotten, repoPath)
}

// fakeVerifier is a dr.IntegrityVerifier with a scripted result and error
// that records whether it was called. Concurrency: as fakeRestorer.
type fakeVerifier struct {
	called bool
	result integrityapp.VerifyResult
	err    error
}

// Verify records the call and returns the scripted result and error for a
// deep verify, and an error for any other: a restore must rebuild every
// document to prove the history it imported.
func (f *fakeVerifier) Verify(_ context.Context, _ string, opts integrityapp.VerifyOptions) (integrityapp.VerifyResult, error) {
	f.called = true
	if !opts.Deep {
		return integrityapp.VerifyResult{}, errors.New("restore must run a deep verify")
	}
	return f.result, f.err
}

// newRestoreService builds a RestoreService the way the CLI does: over the
// real archive and file adapter.
func newRestoreService(restorer dr.BundleRestorer, verifier dr.IntegrityVerifier, clock dr.Clock) *dr.RestoreService {
	return dr.NewRestoreService(dr.RestorePorts{Restorer: restorer, Verifier: verifier, Files: backupfile.Files{}, Clock: clock})
}

// newTestRestoreService builds a RestoreService over a new fakeRestorer and
// a fakeVerifier that finds one valid stream, and returns the three so a
// test can script them and read what they recorded.
func newTestRestoreService() (*dr.RestoreService, *fakeRestorer, *fakeVerifier) {
	restorer := &fakeRestorer{}
	verifier := &fakeVerifier{result: integrityapp.VerifyResult{Streams: 1, Valid: 1}}
	return newRestoreService(restorer, verifier, fakeClock{now: backupTestTime}), restorer, verifier
}

// backupFixture writes, with newTestBackupService, a v2 archive of the
// repository of writeRepoFixture whose bundle is "bundle-payload", and
// returns its path and the repository files it holds. It fails the test
// when the backup fails.
//
// Time: O(1), a backup of five small files | Space: O(1).
func backupFixture(t *testing.T) (string, map[string]string) {
	t.Helper()
	repoDir, files := writeRepoFixture(t)
	out := filepath.Join(t.TempDir(), "b.tgz")
	if _, err := newTestBackupService(repoDir, []byte("bundle-payload")).Backup(context.Background(), dr.BackupOptions{OutputPath: out}); err != nil {
		t.Fatalf("backup: %v", err)
	}
	return out, files
}

// archiveEntrySpec is one entry of an archive a test writes by hand: its
// name, its content, its tar type (a regular file when zero) and, for a
// link, its target.
type archiveEntrySpec struct {
	name     string
	data     []byte
	typeflag byte
	linkname string
}

// writeBackupArchive writes entries, in order, as a gzip-compressed tar at
// path, with no check of names or types, so a test can build archives a
// backup never writes. Only a regular file gets its content. It fails the
// test on any write error.
//
// Time: O(n) | Space: O(n), where n is the total size of the entries (the
// archive is built in memory, then written).
func writeBackupArchive(t *testing.T, path string, entries []archiveEntrySpec) {
	t.Helper()
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	for _, entry := range entries {
		typeflag := entry.typeflag
		if typeflag == 0 {
			typeflag = tar.TypeReg
		}
		header := &tar.Header{Name: entry.name, Mode: 0o644, Typeflag: typeflag, Linkname: entry.linkname}
		if typeflag == tar.TypeReg {
			header.Size = int64(len(entry.data))
		}
		if err := tw.WriteHeader(header); err != nil {
			t.Fatal(err)
		}
		if typeflag == tar.TypeReg {
			if _, err := tw.Write(entry.data); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, buf.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
}

// writeV1Archive reproduces the layout written by ledgerdb <= 0.2.x, at a
// new path it returns: backup.json first, recording manifestBundleHash as
// the hash of bundle, then the bundle, db.yaml at the top level and a raw
// copy of the sidecar.
//
// Time: O(b) | Space: O(b), where b is len(bundle).
func writeV1Archive(t *testing.T, bundle []byte, manifestBundleHash string) string {
	t.Helper()
	manifest := map[string]any{
		"format_version":   1,
		"created_at":       "2026-05-12T17:33:36Z",
		"source_repo_path": "/srv/ledger",
		"bundle_hash":      manifestBundleHash,
		"bundle_size":      len(bundle),
		"ledgerdb_version": "0.2.3",
		"includes_sidecar": true,
	}
	data, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "v1.tar.gz")
	writeBackupArchive(t, path, []archiveEntrySpec{
		{name: dr.BackupManifestName, data: data},
		{name: dr.BackupBundleName, data: bundle},
		{name: dr.BackupRepoManifestName, data: []byte("version: 2\nname: legacy\n")},
		{name: "sidecar/index.db", data: []byte("raw sqlite copy")},
	})
	return path
}

// writeV2Archive builds a v2 archive, at a new path it returns, whose
// backup.json describes entries and comes last; mutate, when not nil, runs
// after the manifest was computed, on it and on a copy of entries, to
// simulate tampering.
//
// Time: O(n) | Space: O(n), where n is the total size of the entries.
func writeV2Archive(t *testing.T, entries []archiveEntrySpec, mutate func(manifest *dr.BackupManifest, entries []archiveEntrySpec) []archiveEntrySpec) string {
	t.Helper()
	manifest := dr.BackupManifest{FormatVersion: dr.BackupFormatVersion, CreatedAt: backupTestTime, LedgerDBVersion: "v1.0.0"}
	for _, entry := range entries {
		manifest.Files = append(manifest.Files, dr.BackupFile{Name: entry.name, Size: int64(len(entry.data)), SHA256: backupDigest(entry.data)})
		if entry.name == dr.BackupBundleName {
			manifest.BundleHash = backupDigest(entry.data)
			manifest.BundleSize = int64(len(entry.data))
		}
	}
	if mutate != nil {
		entries = mutate(&manifest, slices.Clone(entries))
	}
	data, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "v2.tar.gz")
	writeBackupArchive(t, path, append(entries, archiveEntrySpec{name: dr.BackupManifestName, data: data}))
	return path
}

// validV2Entries returns the entries of a minimal valid v2 archive,
// backup.json aside: the bundle, db.yaml and one collection schema. Each
// call returns a new slice, so a test may append to it or change it.
func validV2Entries() []archiveEntrySpec {
	return []archiveEntrySpec{
		{name: dr.BackupBundleName, data: []byte("bundle")},
		{name: "repo/db.yaml", data: []byte("version: 2\n")},
		{name: "repo/collections/users/schema.json", data: []byte(`{"type":"object"}`)},
	}
}

// assertRestoreRejected fails the test unless restoring archive fails with
// ErrInvalidBackup before the restorer runs and without creating the
// target: an archive that fails a check must leave no trace.
//
// Time: O(A) | Space: O(e), where A is the uncompressed size of archive and
// e its number of entries.
func assertRestoreRejected(t *testing.T, archive string) {
	t.Helper()
	rs, restorer, _ := newTestRestoreService()
	target := filepath.Join(t.TempDir(), "restored")
	_, err := rs.Restore(context.Background(), dr.RestoreOptions{InputPath: archive, TargetPath: target})
	if !errors.Is(err, dr.ErrInvalidBackup) {
		t.Fatalf("expected ErrInvalidBackup, got %v", err)
	}
	if restorer.called {
		t.Fatal("nothing may be restored from an invalid archive")
	}
	if _, statErr := os.Stat(target); statErr == nil {
		t.Fatal("target must not be created for an invalid archive")
	}
}

// TestRestoreV2RoundTripRestoresRepositoryFiles checks that the archive of a
// backup restores: the bundle reaches the restorer, every repository file is
// written back with its content and listed in the result, sorted by path, a
// deep verify runs, and the counts and format version are reported.
func TestRestoreV2RoundTripRestoresRepositoryFiles(t *testing.T) {
	archive, files := backupFixture(t)
	rs, restorer, verifier := newTestRestoreService()
	target := filepath.Join(t.TempDir(), "restored")

	result, err := rs.Restore(context.Background(), dr.RestoreOptions{InputPath: archive, TargetPath: target})
	if err != nil {
		t.Fatalf("restore: %v", err)
	}
	if !verifier.called || result.IntegrityValid != 1 {
		t.Fatalf("expected deep verify, got %+v", result)
	}
	if string(restorer.bundle) != "bundle-payload" {
		t.Fatalf("restorer got bundle %q", restorer.bundle)
	}
	if result.FormatVersion != dr.BackupFormatVersion || result.VerifiedFiles != len(files)+1 {
		t.Fatalf("unexpected format/verified files: %+v", result)
	}
	for rel, content := range files {
		got, err := os.ReadFile(filepath.Join(target, filepath.FromSlash(rel)))
		if err != nil {
			t.Fatalf("%s not restored: %v", rel, err)
		}
		if string(got) != content {
			t.Fatalf("%s restored with different content", rel)
		}
	}
	want := make([]string, 0, len(files))
	for rel := range files {
		want = append(want, rel)
	}
	slices.Sort(want)
	if !slices.Equal(result.RestoredFiles, want) {
		t.Fatalf("restored files = %v, want %v", result.RestoredFiles, want)
	}
	if result.SidecarInBackup {
		t.Fatal("fixture has no sidecar")
	}
}

// TestRestoreAcceptsV1Archive checks that an archive of the layout written
// by ledgerdb <= 0.2.x still restores: the bundle and the top-level db.yaml,
// its metadata reported, and its raw sidecar copy never written back.
// Backups taken by old releases must stay restorable.
func TestRestoreAcceptsV1Archive(t *testing.T) {
	bundle := []byte("legacy bundle")
	archive := writeV1Archive(t, bundle, backupDigest(bundle))
	rs, restorer, _ := newTestRestoreService()
	target := filepath.Join(t.TempDir(), "restored")

	result, err := rs.Restore(context.Background(), dr.RestoreOptions{InputPath: archive, TargetPath: target})
	if err != nil {
		t.Fatalf("restore v1: %v", err)
	}
	if string(restorer.bundle) != "legacy bundle" {
		t.Fatalf("bundle not passed through: %q", restorer.bundle)
	}
	data, err := os.ReadFile(filepath.Join(target, "db.yaml"))
	if err != nil || string(data) != "version: 2\nname: legacy\n" {
		t.Fatalf("db.yaml not restored: %q %v", data, err)
	}
	if result.FormatVersion != dr.BackupFormatV1 || result.VerifiedFiles != 1 {
		t.Fatalf("unexpected v1 result %+v", result)
	}
	if !result.SidecarInBackup || result.BackupLedgerDBVersion != "0.2.3" {
		t.Fatalf("v1 metadata not reported: %+v", result)
	}
	if !slices.Equal(result.RestoredFiles, []string{"db.yaml"}) {
		t.Fatalf("restored files = %v", result.RestoredFiles)
	}
	if _, err := os.Stat(filepath.Join(target, "sidecar")); err == nil {
		t.Fatal("the sidecar must never be restored")
	}
}

// TestRestoreRejectsV1BundleHashMismatch checks that a v1 archive whose
// bundle does not match the hash its backup.json records is refused.
func TestRestoreRejectsV1BundleHashMismatch(t *testing.T) {
	assertRestoreRejected(t, writeV1Archive(t, []byte("legacy bundle"), backupDigest([]byte("other bundle"))))
}

// TestRestoreRejectsTamperedV2Archives checks that every way an archive can
// disagree with its backup.json (changed content of the same size, changed
// size, replaced bundle, missing or unlisted file, file listed twice,
// bundle_hash that disagrees, empty file list) is refused before anything
// is restored.
func TestRestoreRejectsTamperedV2Archives(t *testing.T) {
	cases := map[string]func(manifest *dr.BackupManifest, entries []archiveEntrySpec) []archiveEntrySpec{
		"content changed, same size": func(_ *dr.BackupManifest, entries []archiveEntrySpec) []archiveEntrySpec {
			entries[2].data = []byte(`{"type":"OBJECT"}`)
			return entries
		},
		"size changed": func(_ *dr.BackupManifest, entries []archiveEntrySpec) []archiveEntrySpec {
			entries[1].data = []byte("version: 2\nextra: true\n")
			return entries
		},
		"bundle replaced": func(_ *dr.BackupManifest, entries []archiveEntrySpec) []archiveEntrySpec {
			entries[0].data = []byte("BUNDLE")
			return entries
		},
		"listed file missing": func(_ *dr.BackupManifest, entries []archiveEntrySpec) []archiveEntrySpec {
			return entries[:2]
		},
		"unlisted file added": func(_ *dr.BackupManifest, entries []archiveEntrySpec) []archiveEntrySpec {
			return append(entries, archiveEntrySpec{name: "repo/migrations/0002_evil.json", data: []byte("{}")})
		},
		"file listed twice": func(manifest *dr.BackupManifest, entries []archiveEntrySpec) []archiveEntrySpec {
			manifest.Files = append(manifest.Files, manifest.Files[1])
			return entries
		},
		"bundle_hash disagrees": func(manifest *dr.BackupManifest, entries []archiveEntrySpec) []archiveEntrySpec {
			manifest.BundleHash = backupDigest([]byte("something else"))
			return entries
		},
		"empty file list": func(manifest *dr.BackupManifest, entries []archiveEntrySpec) []archiveEntrySpec {
			manifest.Files = nil
			return entries
		},
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			assertRestoreRejected(t, writeV2Archive(t, validV2Entries(), mutate))
		})
	}
}

// TestRestoreRejectsUnsafeEntryNames checks that an archive holding one
// entry with an unsafe name (a traversal, an absolute or unclean name, or a
// git file such as a hook, config or alternates, which could run code or
// redirect objects) is refused, and that nothing is left in the temporary
// directory, which each case points at a directory of its own.
func TestRestoreRejectsUnsafeEntryNames(t *testing.T) {
	names := []string{
		"../evil",
		"/etc/evil",
		"repo/../../evil",
		"repo/collections/../../../evil",
		`repo\..\..\evil`,
		"./backup.json",
		"repo//collections/x",
		"repo/hooks/post-checkout",
		"repo/config",
		"repo/objects/info/alternates",
	}
	for _, name := range names {
		t.Run(name, func(t *testing.T) {
			// Keep staging inside a directory we can inspect afterwards.
			base := t.TempDir()
			t.Setenv("TMPDIR", base)
			t.Setenv("TMP", base)
			t.Setenv("TEMP", base)

			entries := append(validV2Entries(), archiveEntrySpec{name: name, data: []byte("#!/bin/sh\necho owned\n")})
			assertRestoreRejected(t, writeV2Archive(t, entries, nil))
			if leftovers := backupDirEntries(t, base); len(leftovers) != 0 {
				t.Fatalf("restore left files behind: %v", leftovers)
			}
		})
	}
}

// TestRestoreRejectsTraversalInV1Archive checks that a v1 archive, which
// lists no files, is refused all the same when an entry name climbs out of
// the target.
func TestRestoreRejectsTraversalInV1Archive(t *testing.T) {
	bundle := []byte("b")
	path := filepath.Join(t.TempDir(), "v1-evil.tar.gz")
	manifest, _ := json.Marshal(map[string]any{"format_version": 1, "bundle_hash": backupDigest(bundle)})
	writeBackupArchive(t, path, []archiveEntrySpec{
		{name: dr.BackupManifestName, data: manifest},
		{name: dr.BackupBundleName, data: bundle},
		{name: "../../evil.sh", data: []byte("x")},
	})
	assertRestoreRejected(t, path)
}

// TestRestoreRejectsLinkAndSpecialEntries checks that a symbolic link, a
// hard link, a directory and a FIFO entry are refused: only regular files
// are restored, so an archive cannot point a restored file elsewhere.
func TestRestoreRejectsLinkAndSpecialEntries(t *testing.T) {
	cases := []archiveEntrySpec{
		{name: "repo/collections/users/schema.json", typeflag: tar.TypeSymlink, linkname: "/etc/passwd"},
		{name: "repo/collections/users/schema.json", typeflag: tar.TypeLink, linkname: dr.BackupBundleName},
		{name: "repo/collections/", typeflag: tar.TypeDir},
		{name: "repo/migrations/fifo", typeflag: tar.TypeFifo},
	}
	for _, special := range cases {
		t.Run(string(special.typeflag), func(t *testing.T) {
			entries := []archiveEntrySpec{{name: dr.BackupBundleName, data: []byte("bundle")}, special}
			assertRestoreRejected(t, writeV2Archive(t, entries, func(manifest *dr.BackupManifest, entries []archiveEntrySpec) []archiveEntrySpec {
				manifest.Files = manifest.Files[:1]
				return entries
			}))
		})
	}
}

// TestRestoreRejectsDuplicateEntries checks that an archive holding one
// name twice is refused: which copy would win is undefined.
func TestRestoreRejectsDuplicateEntries(t *testing.T) {
	entries := append(validV2Entries(), archiveEntrySpec{name: "repo/db.yaml", data: []byte("version: 2\n")})
	assertRestoreRejected(t, writeV2Archive(t, entries, nil))
}

// TestRestoreRejectsUnsupportedFormats checks that format versions 0 and 3,
// which no release writes, are refused rather than read as a known layout.
func TestRestoreRejectsUnsupportedFormats(t *testing.T) {
	for _, version := range []int{0, 3} {
		archive := writeV2Archive(t, validV2Entries(), func(manifest *dr.BackupManifest, entries []archiveEntrySpec) []archiveEntrySpec {
			manifest.FormatVersion = version
			return entries
		})
		assertRestoreRejected(t, archive)
	}
}

// TestRestoreRejectsDamagedArchives checks that a truncated archive, a file
// that is not gzip and an archive without backup.json are refused as
// invalid backups.
func TestRestoreRejectsDamagedArchives(t *testing.T) {
	archive, _ := backupFixture(t)
	data, err := os.ReadFile(archive)
	if err != nil {
		t.Fatal(err)
	}
	truncated := filepath.Join(t.TempDir(), "truncated.tgz")
	if err := os.WriteFile(truncated, data[:len(data)-12], 0o644); err != nil {
		t.Fatal(err)
	}
	assertRestoreRejected(t, truncated)

	notGzip := filepath.Join(t.TempDir(), "plain.txt")
	if err := os.WriteFile(notGzip, []byte("not an archive"), 0o644); err != nil {
		t.Fatal(err)
	}
	assertRestoreRejected(t, notGzip)

	missingManifest := filepath.Join(t.TempDir(), "nomanifest.tgz")
	writeBackupArchive(t, missingManifest, []archiveEntrySpec{{name: dr.BackupBundleName, data: []byte("b")}})
	assertRestoreRejected(t, missingManifest)
}

// TestRestoreSkipVerify checks that SkipVerify restores without calling the
// verifier and says so in the result.
func TestRestoreSkipVerify(t *testing.T) {
	archive, _ := backupFixture(t)
	rs, _, verifier := newTestRestoreService()
	target := filepath.Join(t.TempDir(), "restored")
	result, err := rs.Restore(context.Background(), dr.RestoreOptions{InputPath: archive, TargetPath: target, SkipVerify: true})
	if err != nil {
		t.Fatalf("restore: %v", err)
	}
	if verifier.called {
		t.Fatalf("verifier should not be called when skip-verify is set")
	}
	if !result.IntegritySkipped {
		t.Fatalf("expected integrity skipped flag")
	}
}

// TestRestoreVerifiesThroughIntegrityVerifierFunc checks the adapter the
// composition root verifies a restore with, since a verify use case is bound
// to one repository and a restore names its target per call: the function
// receives the context of the restore, the absolute target and a deep
// verify, its result reaches the restore result, and its error comes back
// from Verify as it is.
func TestRestoreVerifiesThroughIntegrityVerifierFunc(t *testing.T) {
	archive, _ := backupFixture(t)
	type ctxKey struct{}
	ctx := context.WithValue(context.Background(), ctxKey{}, "marker")
	var gotCtx context.Context
	var gotTarget string
	var gotOpts integrityapp.VerifyOptions
	verify := dr.IntegrityVerifierFunc(func(ctx context.Context, repoPath string, opts integrityapp.VerifyOptions) (integrityapp.VerifyResult, error) {
		gotCtx, gotTarget, gotOpts = ctx, repoPath, opts
		return integrityapp.VerifyResult{Streams: 2, Valid: 2}, nil
	})
	target := filepath.Join(t.TempDir(), "restored")
	result, err := newRestoreService(&fakeRestorer{}, verify, fakeClock{now: backupTestTime}).
		Restore(ctx, dr.RestoreOptions{InputPath: archive, TargetPath: target})
	if err != nil {
		t.Fatalf("restore: %v", err)
	}
	if gotCtx == nil || gotCtx.Value(ctxKey{}) != "marker" || gotTarget != target || !gotOpts.Deep {
		t.Fatalf("function got target %q and options %+v", gotTarget, gotOpts)
	}
	if result.TargetPath != target || result.Streams != 2 || result.IntegrityValid != 2 {
		t.Fatalf("unexpected result %+v", result)
	}

	unreadable := errors.New("open repository: permission denied")
	failing := dr.IntegrityVerifierFunc(func(context.Context, string, integrityapp.VerifyOptions) (integrityapp.VerifyResult, error) {
		return integrityapp.VerifyResult{Streams: 1}, unreadable
	})
	if got, err := failing.Verify(ctx, target, integrityapp.VerifyOptions{}); err != unreadable || got.Streams != 1 {
		t.Fatalf("Verify returned %+v, %v; want the result and the error of the function", got, err)
	}
}

// TestRestoreFailsOnIntegrityIssueAndCleansUp checks that a restore whose
// deep verify reports issues fails with ErrIntegrityFailed, returns the
// issues, removes the repository it created and has the restorer forget
// the path, so a long-lived process never reuses a handle of it.
func TestRestoreFailsOnIntegrityIssueAndCleansUp(t *testing.T) {
	archive, _ := backupFixture(t)
	rs, restorer, verifier := newTestRestoreService()
	verifier.result = integrityapp.VerifyResult{
		Streams: 1,
		Issues:  []chain.Issue{{StreamPath: "x", Code: "chain", Message: "bad"}},
	}
	target := filepath.Join(t.TempDir(), "restored2")
	result, err := rs.Restore(context.Background(), dr.RestoreOptions{InputPath: archive, TargetPath: target})
	if !errors.Is(err, dr.ErrIntegrityFailed) {
		t.Fatalf("expected integrity failure, got %v", err)
	}
	if len(result.Issues) != 1 || result.Issues[0].Code != "chain" {
		t.Fatalf("issues not reported: %+v", result.Issues)
	}
	if _, statErr := os.Stat(target); statErr == nil {
		t.Fatal("a repository that failed verification must not be left behind")
	}
	if !slices.Contains(restorer.forgotten, target) {
		t.Fatalf("cached handle for %s not dropped: %v", target, restorer.forgotten)
	}
}

// TestRestoreCleansUpWhenBundleImportFails checks that a failed bundle
// import removes the partial repository the restorer created.
func TestRestoreCleansUpWhenBundleImportFails(t *testing.T) {
	archive, _ := backupFixture(t)
	rs, restorer, _ := newTestRestoreService()
	restorer.err = errors.New("fetch from bundle: exit status 128")
	target := filepath.Join(t.TempDir(), "restored")
	if _, err := rs.Restore(context.Background(), dr.RestoreOptions{InputPath: archive, TargetPath: target}); err == nil {
		t.Fatal("expected restore to fail")
	}
	if _, err := os.Stat(target); err == nil {
		t.Fatal("partially restored target must be removed")
	}
}

// TestRestoreKeepsPreexistingEmptyTargetOnFailure checks that a failed
// restore into an empty directory that existed before empties it again but
// keeps the directory: a restore never deletes what it did not create.
func TestRestoreKeepsPreexistingEmptyTargetOnFailure(t *testing.T) {
	archive, _ := backupFixture(t)
	rs, restorer, _ := newTestRestoreService()
	restorer.err = errors.New("boom")
	target := t.TempDir() // exists and is empty
	if _, err := rs.Restore(context.Background(), dr.RestoreOptions{InputPath: archive, TargetPath: target}); err == nil {
		t.Fatal("expected restore to fail")
	}
	if names := backupDirEntries(t, target); len(names) != 0 {
		t.Fatalf("target should be empty again, has %v", names)
	}
}

// TestRestoreRefusesNonEmptyOrFileTarget checks that a target directory
// that holds a file, and a target that is a file, are refused before the
// restorer runs, and that the data already there is left untouched.
func TestRestoreRefusesNonEmptyOrFileTarget(t *testing.T) {
	archive, _ := backupFixture(t)
	rs, restorer, _ := newTestRestoreService()

	nonEmpty := t.TempDir()
	if err := os.WriteFile(filepath.Join(nonEmpty, "keep.txt"), []byte("data"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := rs.Restore(context.Background(), dr.RestoreOptions{InputPath: archive, TargetPath: nonEmpty}); err == nil {
		t.Fatal("expected non-empty target to be refused")
	}
	if data, err := os.ReadFile(filepath.Join(nonEmpty, "keep.txt")); err != nil || string(data) != "data" {
		t.Fatal("existing data in the target was touched")
	}

	file := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(file, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := rs.Restore(context.Background(), dr.RestoreOptions{InputPath: archive, TargetPath: file}); err == nil {
		t.Fatal("expected file target to be refused")
	}
	if restorer.called {
		t.Fatal("restorer must not run for a refused target")
	}
}

// TestRestoreRejectsMissingInput checks that a restore without an input
// path fails with ErrInvalidBackup.
func TestRestoreRejectsMissingInput(t *testing.T) {
	rs := newRestoreService(&fakeRestorer{}, &fakeVerifier{}, fakeClock{now: time.Now()})
	_, err := rs.Restore(context.Background(), dr.RestoreOptions{})
	if !errors.Is(err, dr.ErrInvalidBackup) {
		t.Fatalf("expected ErrInvalidBackup, got %v", err)
	}
}

// TestVerifyBackupRestoresIntoTemporaryDirectory checks that VerifyBackup
// restores into a temporary directory, reports the verify's figures and the
// archive's metadata, then removes the copy and has the restorer forget it.
func TestVerifyBackupRestoresIntoTemporaryDirectory(t *testing.T) {
	archive, files := backupFixture(t)
	rs, restorer, verifier := newTestRestoreService()
	verifier.result = integrityapp.VerifyResult{Streams: 3, Valid: 3}

	report, err := rs.VerifyBackup(context.Background(), archive)
	if err != nil {
		t.Fatalf("verify backup: %v", err)
	}
	if !report.Valid || report.Streams != 3 || report.IntegrityValid != 3 {
		t.Fatalf("unexpected report %+v", report)
	}
	if report.FormatVersion != dr.BackupFormatVersion || report.VerifiedFiles != len(files)+1 || report.RestoredFiles != len(files) {
		t.Fatalf("unexpected counts %+v", report)
	}
	if report.BundleHash != backupDigest([]byte("bundle-payload")) || !report.CreatedAt.Equal(backupTestTime) {
		t.Fatalf("metadata not reported: %+v", report)
	}
	if _, err := os.Stat(restorer.repoPath); err == nil {
		t.Fatalf("temporary restore %s was not removed", restorer.repoPath)
	}
	if !slices.Contains(restorer.forgotten, restorer.repoPath) {
		t.Fatal("cached handle for the temporary restore was not dropped")
	}
}

// TestVerifyBackupReportsIntegrityFailure checks that a backup whose
// restored history fails the deep verify returns ErrIntegrityFailed
// together with a report that carries the issues, for the CLI to print.
func TestVerifyBackupReportsIntegrityFailure(t *testing.T) {
	archive, _ := backupFixture(t)
	rs, _, verifier := newTestRestoreService()
	verifier.result = integrityapp.VerifyResult{
		Streams: 2,
		Valid:   1,
		Issues:  []chain.Issue{{StreamPath: "documents/users/DOC_x", Code: "chain_invalid", Message: "missing parent"}},
	}
	report, err := rs.VerifyBackup(context.Background(), archive)
	if !errors.Is(err, dr.ErrIntegrityFailed) {
		t.Fatalf("expected ErrIntegrityFailed, got %v", err)
	}
	if report.Valid || len(report.Issues) != 1 || report.Streams != 2 {
		t.Fatalf("report must carry the issues: %+v", report)
	}
}

// TestVerifyBackupRejectsInvalidArchive checks that a tampered archive
// fails VerifyBackup with ErrInvalidBackup, naming the damaged entry,
// without anything being restored.
func TestVerifyBackupRejectsInvalidArchive(t *testing.T) {
	archive := writeV2Archive(t, validV2Entries(), func(_ *dr.BackupManifest, entries []archiveEntrySpec) []archiveEntrySpec {
		entries[0].data = []byte("tampered")
		return entries
	})
	rs, restorer, _ := newTestRestoreService()
	report, err := rs.VerifyBackup(context.Background(), archive)
	if !errors.Is(err, dr.ErrInvalidBackup) {
		t.Fatalf("expected ErrInvalidBackup, got %v", err)
	}
	if report.Valid || restorer.called {
		t.Fatal("invalid archive must not be restored")
	}
	if !strings.Contains(err.Error(), dr.BackupBundleName) {
		t.Fatalf("error should name the damaged entry: %v", err)
	}
}
