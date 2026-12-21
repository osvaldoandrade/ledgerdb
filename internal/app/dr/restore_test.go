package dr

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	integrityapp "github.com/osvaldoandrade/ledgerdb/internal/app/integrity"
)

type fakeRestorer struct {
	called    bool
	bundle    []byte
	repoPath  string
	err       error
	forgotten []string
}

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

func (f *fakeRestorer) ForgetRepo(repoPath string) {
	f.forgotten = append(f.forgotten, repoPath)
}

type fakeVerifier struct {
	called bool
	result integrityapp.VerifyResult
	err    error
}

func (f *fakeVerifier) Verify(_ context.Context, _ string, opts integrityapp.VerifyOptions) (integrityapp.VerifyResult, error) {
	f.called = true
	if !opts.Deep {
		return integrityapp.VerifyResult{}, errors.New("restore must run a deep verify")
	}
	return f.result, f.err
}

func newTestRestoreService() (*RestoreService, *fakeRestorer, *fakeVerifier) {
	restorer := &fakeRestorer{}
	verifier := &fakeVerifier{result: integrityapp.VerifyResult{Streams: 1, Valid: 1}}
	return NewRestoreService(restorer, verifier, fakeClock{now: backupTestTime}), restorer, verifier
}

// backupFixture writes a v2 archive of the repository fixture.
func backupFixture(t *testing.T) (string, map[string]string) {
	t.Helper()
	repoDir, files := writeRepoFixture(t)
	out := filepath.Join(t.TempDir(), "b.tgz")
	if _, err := newTestBackupService([]byte("bundle-payload")).Backup(context.Background(), repoDir, BackupOptions{OutputPath: out}); err != nil {
		t.Fatalf("backup: %v", err)
	}
	return out, files
}

type archiveEntrySpec struct {
	name     string
	data     []byte
	typeflag byte
	linkname string
}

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

// writeV1Archive reproduces the layout written by ledgerdb <= 0.2.x.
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
		{name: BackupManifestName, data: data},
		{name: BackupBundleName, data: bundle},
		{name: BackupRepoManifestName, data: []byte("version: 2\nname: legacy\n")},
		{name: "sidecar/index.db", data: []byte("raw sqlite copy")},
	})
	return path
}

// writeV2Archive builds a v2 archive whose manifest describes entries; mutate
// runs after the manifest was computed, to simulate tampering.
func writeV2Archive(t *testing.T, entries []archiveEntrySpec, mutate func(manifest *BackupManifest, entries []archiveEntrySpec) []archiveEntrySpec) string {
	t.Helper()
	manifest := BackupManifest{FormatVersion: BackupFormatVersion, CreatedAt: backupTestTime, LedgerDBVersion: "v1.0.0"}
	for _, entry := range entries {
		manifest.Files = append(manifest.Files, BackupFile{Name: entry.name, Size: int64(len(entry.data)), SHA256: backupDigest(entry.data)})
		if entry.name == BackupBundleName {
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
	writeBackupArchive(t, path, append(entries, archiveEntrySpec{name: BackupManifestName, data: data}))
	return path
}

func validV2Entries() []archiveEntrySpec {
	return []archiveEntrySpec{
		{name: BackupBundleName, data: []byte("bundle")},
		{name: "repo/db.yaml", data: []byte("version: 2\n")},
		{name: "repo/collections/users/schema.json", data: []byte(`{"type":"object"}`)},
	}
}

func assertRestoreRejected(t *testing.T, archive string) {
	t.Helper()
	rs, restorer, _ := newTestRestoreService()
	target := filepath.Join(t.TempDir(), "restored")
	_, err := rs.Restore(context.Background(), RestoreOptions{InputPath: archive, TargetPath: target})
	if !errors.Is(err, ErrInvalidBackup) {
		t.Fatalf("expected ErrInvalidBackup, got %v", err)
	}
	if restorer.called {
		t.Fatal("nothing may be restored from an invalid archive")
	}
	if _, statErr := os.Stat(target); statErr == nil {
		t.Fatal("target must not be created for an invalid archive")
	}
}

func TestRestoreV2RoundTripRestoresRepositoryFiles(t *testing.T) {
	archive, files := backupFixture(t)
	rs, restorer, verifier := newTestRestoreService()
	target := filepath.Join(t.TempDir(), "restored")

	result, err := rs.Restore(context.Background(), RestoreOptions{InputPath: archive, TargetPath: target})
	if err != nil {
		t.Fatalf("restore: %v", err)
	}
	if !verifier.called || result.IntegrityValid != 1 {
		t.Fatalf("expected deep verify, got %+v", result)
	}
	if string(restorer.bundle) != "bundle-payload" {
		t.Fatalf("restorer got bundle %q", restorer.bundle)
	}
	if result.FormatVersion != BackupFormatVersion || result.VerifiedFiles != len(files)+1 {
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

func TestRestoreAcceptsV1Archive(t *testing.T) {
	bundle := []byte("legacy bundle")
	archive := writeV1Archive(t, bundle, backupDigest(bundle))
	rs, restorer, _ := newTestRestoreService()
	target := filepath.Join(t.TempDir(), "restored")

	result, err := rs.Restore(context.Background(), RestoreOptions{InputPath: archive, TargetPath: target})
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
	if result.FormatVersion != BackupFormatV1 || result.VerifiedFiles != 1 {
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

func TestRestoreRejectsV1BundleHashMismatch(t *testing.T) {
	assertRestoreRejected(t, writeV1Archive(t, []byte("legacy bundle"), backupDigest([]byte("other bundle"))))
}

func TestRestoreRejectsTamperedV2Archives(t *testing.T) {
	cases := map[string]func(manifest *BackupManifest, entries []archiveEntrySpec) []archiveEntrySpec{
		"content changed, same size": func(_ *BackupManifest, entries []archiveEntrySpec) []archiveEntrySpec {
			entries[2].data = []byte(`{"type":"OBJECT"}`)
			return entries
		},
		"size changed": func(_ *BackupManifest, entries []archiveEntrySpec) []archiveEntrySpec {
			entries[1].data = []byte("version: 2\nextra: true\n")
			return entries
		},
		"bundle replaced": func(_ *BackupManifest, entries []archiveEntrySpec) []archiveEntrySpec {
			entries[0].data = []byte("BUNDLE")
			return entries
		},
		"listed file missing": func(_ *BackupManifest, entries []archiveEntrySpec) []archiveEntrySpec {
			return entries[:2]
		},
		"unlisted file added": func(_ *BackupManifest, entries []archiveEntrySpec) []archiveEntrySpec {
			return append(entries, archiveEntrySpec{name: "repo/migrations/0002_evil.json", data: []byte("{}")})
		},
		"file listed twice": func(manifest *BackupManifest, entries []archiveEntrySpec) []archiveEntrySpec {
			manifest.Files = append(manifest.Files, manifest.Files[1])
			return entries
		},
		"bundle_hash disagrees": func(manifest *BackupManifest, entries []archiveEntrySpec) []archiveEntrySpec {
			manifest.BundleHash = backupDigest([]byte("something else"))
			return entries
		},
		"empty file list": func(manifest *BackupManifest, entries []archiveEntrySpec) []archiveEntrySpec {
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

func TestRestoreRejectsTraversalInV1Archive(t *testing.T) {
	bundle := []byte("b")
	path := filepath.Join(t.TempDir(), "v1-evil.tar.gz")
	manifest, _ := json.Marshal(map[string]any{"format_version": 1, "bundle_hash": backupDigest(bundle)})
	writeBackupArchive(t, path, []archiveEntrySpec{
		{name: BackupManifestName, data: manifest},
		{name: BackupBundleName, data: bundle},
		{name: "../../evil.sh", data: []byte("x")},
	})
	assertRestoreRejected(t, path)
}

func TestRestoreRejectsLinkAndSpecialEntries(t *testing.T) {
	cases := []archiveEntrySpec{
		{name: "repo/collections/users/schema.json", typeflag: tar.TypeSymlink, linkname: "/etc/passwd"},
		{name: "repo/collections/users/schema.json", typeflag: tar.TypeLink, linkname: BackupBundleName},
		{name: "repo/collections/", typeflag: tar.TypeDir},
		{name: "repo/migrations/fifo", typeflag: tar.TypeFifo},
	}
	for _, special := range cases {
		t.Run(string(special.typeflag), func(t *testing.T) {
			entries := []archiveEntrySpec{{name: BackupBundleName, data: []byte("bundle")}, special}
			assertRestoreRejected(t, writeV2Archive(t, entries, func(manifest *BackupManifest, entries []archiveEntrySpec) []archiveEntrySpec {
				manifest.Files = manifest.Files[:1]
				return entries
			}))
		})
	}
}

func TestRestoreRejectsDuplicateEntries(t *testing.T) {
	entries := append(validV2Entries(), archiveEntrySpec{name: "repo/db.yaml", data: []byte("version: 2\n")})
	assertRestoreRejected(t, writeV2Archive(t, entries, nil))
}

func TestRestoreRejectsUnsupportedFormats(t *testing.T) {
	for _, version := range []int{0, 3} {
		archive := writeV2Archive(t, validV2Entries(), func(manifest *BackupManifest, entries []archiveEntrySpec) []archiveEntrySpec {
			manifest.FormatVersion = version
			return entries
		})
		assertRestoreRejected(t, archive)
	}
}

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
	writeBackupArchive(t, missingManifest, []archiveEntrySpec{{name: BackupBundleName, data: []byte("b")}})
	assertRestoreRejected(t, missingManifest)
}

func TestRestoreSkipVerify(t *testing.T) {
	archive, _ := backupFixture(t)
	rs, _, verifier := newTestRestoreService()
	target := filepath.Join(t.TempDir(), "restored")
	result, err := rs.Restore(context.Background(), RestoreOptions{InputPath: archive, TargetPath: target, SkipVerify: true})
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

func TestRestoreFailsOnIntegrityIssueAndCleansUp(t *testing.T) {
	archive, _ := backupFixture(t)
	rs, restorer, verifier := newTestRestoreService()
	verifier.result = integrityapp.VerifyResult{
		Streams: 1,
		Issues:  []integrityapp.Issue{{StreamPath: "x", Code: "chain", Message: "bad"}},
	}
	target := filepath.Join(t.TempDir(), "restored2")
	result, err := rs.Restore(context.Background(), RestoreOptions{InputPath: archive, TargetPath: target})
	if !errors.Is(err, ErrIntegrityFailed) {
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

func TestRestoreCleansUpWhenBundleImportFails(t *testing.T) {
	archive, _ := backupFixture(t)
	rs, restorer, _ := newTestRestoreService()
	restorer.err = errors.New("fetch from bundle: exit status 128")
	target := filepath.Join(t.TempDir(), "restored")
	if _, err := rs.Restore(context.Background(), RestoreOptions{InputPath: archive, TargetPath: target}); err == nil {
		t.Fatal("expected restore to fail")
	}
	if _, err := os.Stat(target); err == nil {
		t.Fatal("partially restored target must be removed")
	}
}

func TestRestoreKeepsPreexistingEmptyTargetOnFailure(t *testing.T) {
	archive, _ := backupFixture(t)
	rs, restorer, _ := newTestRestoreService()
	restorer.err = errors.New("boom")
	target := t.TempDir() // exists and is empty
	if _, err := rs.Restore(context.Background(), RestoreOptions{InputPath: archive, TargetPath: target}); err == nil {
		t.Fatal("expected restore to fail")
	}
	if names := backupDirEntries(t, target); len(names) != 0 {
		t.Fatalf("target should be empty again, has %v", names)
	}
}

func TestRestoreRefusesNonEmptyOrFileTarget(t *testing.T) {
	archive, _ := backupFixture(t)
	rs, restorer, _ := newTestRestoreService()

	nonEmpty := t.TempDir()
	if err := os.WriteFile(filepath.Join(nonEmpty, "keep.txt"), []byte("data"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := rs.Restore(context.Background(), RestoreOptions{InputPath: archive, TargetPath: nonEmpty}); err == nil {
		t.Fatal("expected non-empty target to be refused")
	}
	if data, err := os.ReadFile(filepath.Join(nonEmpty, "keep.txt")); err != nil || string(data) != "data" {
		t.Fatal("existing data in the target was touched")
	}

	file := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(file, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := rs.Restore(context.Background(), RestoreOptions{InputPath: archive, TargetPath: file}); err == nil {
		t.Fatal("expected file target to be refused")
	}
	if restorer.called {
		t.Fatal("restorer must not run for a refused target")
	}
}

func TestRestoreRejectsMissingInput(t *testing.T) {
	rs := NewRestoreService(&fakeRestorer{}, &fakeVerifier{}, fakeClock{now: time.Now()})
	_, err := rs.Restore(context.Background(), RestoreOptions{})
	if !errors.Is(err, ErrInvalidBackup) {
		t.Fatalf("expected ErrInvalidBackup, got %v", err)
	}
}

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
	if report.FormatVersion != BackupFormatVersion || report.VerifiedFiles != len(files)+1 || report.RestoredFiles != len(files) {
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

func TestVerifyBackupReportsIntegrityFailure(t *testing.T) {
	archive, _ := backupFixture(t)
	rs, _, verifier := newTestRestoreService()
	verifier.result = integrityapp.VerifyResult{
		Streams: 2,
		Valid:   1,
		Issues:  []integrityapp.Issue{{StreamPath: "documents/users/DOC_x", Code: "chain_invalid", Message: "missing parent"}},
	}
	report, err := rs.VerifyBackup(context.Background(), archive)
	if !errors.Is(err, ErrIntegrityFailed) {
		t.Fatalf("expected ErrIntegrityFailed, got %v", err)
	}
	if report.Valid || len(report.Issues) != 1 || report.Streams != 2 {
		t.Fatalf("report must carry the issues: %+v", report)
	}
}

func TestVerifyBackupRejectsInvalidArchive(t *testing.T) {
	archive := writeV2Archive(t, validV2Entries(), func(_ *BackupManifest, entries []archiveEntrySpec) []archiveEntrySpec {
		entries[0].data = []byte("tampered")
		return entries
	})
	rs, restorer, _ := newTestRestoreService()
	report, err := rs.VerifyBackup(context.Background(), archive)
	if !errors.Is(err, ErrInvalidBackup) {
		t.Fatalf("expected ErrInvalidBackup, got %v", err)
	}
	if report.Valid || restorer.called {
		t.Fatal("invalid archive must not be restored")
	}
	if !strings.Contains(err.Error(), BackupBundleName) {
		t.Fatalf("error should name the damaged entry: %v", err)
	}
}

func TestCheckEntryName(t *testing.T) {
	valid := []string{"backup.json", "repo/db.yaml", "repo/collections/users/schema.json", "sidecar/index.db"}
	for _, name := range valid {
		if err := checkEntryName(name); err != nil {
			t.Fatalf("%q should be valid: %v", name, err)
		}
	}
	invalid := []string{"", ".", "..", "/abs", "a/../b", "a//b", "a/./b", "a/", `a\b`, "a\x00b", "../x"}
	for _, name := range invalid {
		if err := checkEntryName(name); err == nil {
			t.Fatalf("%q should be rejected", name)
		}
	}
}

func TestCheckEntryNameWindowsSpecific(t *testing.T) {
	if runtime.GOOS != "windows" {
		t.Skip("reserved names are only invalid on windows")
	}
	for _, name := range []string{"repo/collections/NUL/schema.json", "repo/collections/a:b/schema.json"} {
		if err := checkEntryName(name); err == nil {
			t.Fatalf("expected %q to be rejected on windows", name)
		}
	}
}
