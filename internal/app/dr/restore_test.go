package dr_test

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/app/dr"
	integrityapp "github.com/osvaldoandrade/ledgerdb/internal/app/integrity"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/backupfile"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/backupfix"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/fakes"
)

// fakeRestorer is a dr.BundleRestorer that records what a restore asked of
// it: whether it was called, the bundle bytes, the directory it was told to
// build in and every path it was told to forget, with whether the path still
// existed then. It creates the directory before it can fail, as git init
// does, so a test sees what a failed restore must remove.
//
// Concurrency: the record is not guarded; a restore calls its ports from
// its own goroutine and each test owns its restorer.
type fakeRestorer struct {
	called    bool
	bundle    []byte
	repoPath  string
	err       error
	forgotten []string
	// live holds, for every path of forgotten in the same order, whether
	// something was at the path when it was forgotten.
	live []bool
	// during, when set, runs inside RestoreBundle once the repository
	// directory exists: what another process does while a restore runs.
	during func()
}

// RestoreBundle records the call, the directory and the bundle at
// bundlePath, creates repoPath/objects, runs during, then returns the
// scripted error. An unreadable bundle fails it before the directory is
// created.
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
	if f.during != nil {
		f.during()
	}
	return f.err
}

// ForgetRepo records repoPath and whether it exists: dr.BundleRestorer
// declares it, and Restore and VerifyBackup call it for the directory they
// built a repository in before they move or remove it, Restore for its
// target too.
func (f *fakeRestorer) ForgetRepo(repoPath string) {
	_, err := os.Lstat(repoPath)
	f.forgotten = append(f.forgotten, repoPath)
	f.live = append(f.live, err == nil)
}

// forgotLive reports whether path was forgotten at least once and existed
// the first time it was: the handles of a repository must be dropped before
// its directory is deleted or moved, not after.
func (f *fakeRestorer) forgotLive(path string) bool {
	i := slices.Index(f.forgotten, path)
	return i >= 0 && f.live[i]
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
func newRestoreService(restorer dr.BundleRestorer, verifier dr.IntegrityVerifier, clock chain.Clock) *dr.RestoreService {
	return dr.NewRestoreService(dr.RestorePorts{Restorer: restorer, Verifier: verifier, Files: backupfile.Files{}, Clock: clock})
}

// newTestRestoreService builds a RestoreService over a new fakeRestorer and
// a fakeVerifier that finds one valid stream, and returns the three so a
// test can script them and read what they recorded.
func newTestRestoreService() (*dr.RestoreService, *fakeRestorer, *fakeVerifier) {
	restorer := &fakeRestorer{}
	verifier := &fakeVerifier{result: integrityapp.VerifyResult{Streams: 1, Valid: 1}}
	return newRestoreService(restorer, verifier, fakes.Clock{At: backupfix.TestTime}), restorer, verifier
}

// backupFixture writes, with newTestBackupService, a v2 archive of the
// repository of backupfix.WriteRepoFixture whose bundle is "bundle-payload",
// and returns its path and the repository files it holds. It fails the test
// when the backup fails.
//
// Time: O(1), a backup of five small files | Space: O(1).
func backupFixture(t *testing.T) (string, map[string]string) {
	t.Helper()
	repoDir, files := backupfix.WriteRepoFixture(t)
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
	manifest := dr.BackupManifest{FormatVersion: dr.BackupFormatVersion, CreatedAt: backupfix.TestTime, LedgerDBVersion: "v1.0.0"}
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
// ErrInvalidBackup before the restorer runs, without creating the target and
// without leaving the directory it staged the archive in, next to the
// target: an archive that fails a check must leave no trace.
//
// Time: O(A) | Space: O(e), where A is the uncompressed size of archive and
// e its number of entries.
func assertRestoreRejected(t *testing.T, archive string) {
	t.Helper()
	rs, restorer, _ := newTestRestoreService()
	parent := t.TempDir()
	target := filepath.Join(parent, "restored")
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
	if leftovers := backupfix.DirEntries(t, parent); len(leftovers) != 0 {
		t.Fatalf("restore left files next to its target: %v", leftovers)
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
// directory, which each case points at a directory of its own, nor next to
// the target, where a restore stages (assertRestoreRejected).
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
			if leftovers := backupfix.DirEntries(t, base); len(leftovers) != 0 {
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

// sparseEntry returns the blocks of a tar entry name that is a regular file
// by its type code and sparse by its extended header (the format 0.1 of GNU
// tar): the archive stores none of its bytes and declares size of them, all
// holes, which a tar reader hands out as zeros. The blocks are written by
// hand: archive/tar writes no such entry.
//
// Time: O(1) | Space: O(1): three blocks, whatever size is.
func sparseEntry(name string, size int64) []byte {
	record := func(key, value string) string {
		body := " " + key + "=" + value + "\n"
		n := len(body) + 1
		for len(strconv.Itoa(n))+len(body) != n {
			n = len(strconv.Itoa(n)) + len(body)
		}
		return strconv.Itoa(n) + body
	}
	block := func(name string, typeflag byte, size int) []byte {
		b := make([]byte, 512)
		copy(b[0:], name)
		copy(b[100:], "0000644\x000000000\x000000000\x00")
		copy(b[124:], fmt.Sprintf("%011o\x00", size))
		copy(b[136:], "00000000000\x00        ")
		b[156] = typeflag
		copy(b[257:], "ustar\x0000")
		sum := 0
		for _, c := range b {
			sum += int(c)
		}
		copy(b[148:], fmt.Sprintf("%06o\x00 ", sum))
		return b
	}
	declared := strconv.FormatInt(size, 10)
	records := record("GNU.sparse.major", "0") + record("GNU.sparse.minor", "1") + record("GNU.sparse.name", name) +
		record("GNU.sparse.size", declared) + record("GNU.sparse.numblocks", "1") + record("GNU.sparse.map", declared+",0")
	raw := block("PaxHeaders/"+name, tar.TypeXHeader, len(records))
	raw = append(raw, records...)
	raw = append(raw, make([]byte, 512-len(records)%512)...)
	return append(raw, block(name, tar.TypeReg, 0)...)
}

// TestRestoreRejectsASparseEntry checks the bound of what a restore stages:
// the bytes the archive stores. The archive here is a whole v2 backup but
// for its bundle, a sparse entry that stores nothing and declares a megabyte
// of holes (it could declare an exabyte in the same few hundred bytes);
// backup.json records the size and the hash of those zeros, so every check
// of the entries against it passes. Restore and VerifyBackup refuse the
// entry as they refuse a link, before a byte of it is staged, where they
// once staged what it declared and handed it to the restorer.
func TestRestoreRejectsASparseEntry(t *testing.T) {
	const declared = 1 << 20
	zeros := make([]byte, declared)
	dbYAML := []byte("version: 2\n")
	manifest := dr.BackupManifest{
		FormatVersion: dr.BackupFormatVersion, CreatedAt: backupfix.TestTime, LedgerDBVersion: "v1.0.0",
		BundleHash: backupDigest(zeros), BundleSize: declared,
		Files: []dr.BackupFile{
			{Name: dr.BackupBundleName, Size: declared, SHA256: backupDigest(zeros)},
			{Name: "repo/db.yaml", Size: int64(len(dbYAML)), SHA256: backupDigest(dbYAML)},
		},
	}
	data, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	// The entries that follow the bundle, as archive/tar writes them, behind
	// the blocks of the sparse one.
	rest := filepath.Join(t.TempDir(), "rest.tgz")
	writeBackupArchive(t, rest, []archiveEntrySpec{{name: "repo/db.yaml", data: dbYAML}, {name: dr.BackupManifestName, data: data}})
	packed, err := os.Open(rest)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = packed.Close() }()
	unpacked, err := gzip.NewReader(packed)
	if err != nil {
		t.Fatal(err)
	}
	tail, err := io.ReadAll(unpacked)
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	if _, err := gz.Write(append(sparseEntry(dr.BackupBundleName, declared), tail...)); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	if buf.Len() > 2048 {
		t.Fatalf("the archive weighs %d bytes, want far less than the megabyte it declares", buf.Len())
	}
	archive := filepath.Join(t.TempDir(), "sparse.tgz")
	if err := os.WriteFile(archive, buf.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}

	const want = `invalid backup archive: entry "repo.bundle" is not a regular file (type sparse)`
	assertRestoreRejected(t, archive)
	rs, restorer, _ := newTestRestoreService()
	if _, err := rs.Restore(context.Background(), dr.RestoreOptions{InputPath: archive, TargetPath: filepath.Join(t.TempDir(), "restored")}); err == nil || err.Error() != want {
		t.Fatalf("Restore of a sparse bundle = %v, want %q", err, want)
	}
	if _, err := rs.VerifyBackup(context.Background(), archive); err == nil || err.Error() != want || restorer.called {
		t.Fatalf("VerifyBackup of a sparse bundle = %v (restorer called: %v), want %q", err, restorer.called, want)
	}
}

// TestRestoreKeepsTheCauseOfAnInvalidArchive checks that the refusal of an
// archive carries why behind its text, which stays what it was: errors.As
// finds the error of the JSON decoder for a backup.json that does not
// parse, where the reason once held it only as text.
func TestRestoreKeepsTheCauseOfAnInvalidArchive(t *testing.T) {
	archive := filepath.Join(t.TempDir(), "badmanifest.tgz")
	writeBackupArchive(t, archive, []archiveEntrySpec{
		{name: dr.BackupBundleName, data: []byte("bundle")},
		{name: dr.BackupManifestName, data: []byte("{not json")},
	})
	rs, _, _ := newTestRestoreService()
	_, err := rs.Restore(context.Background(), dr.RestoreOptions{InputPath: archive, TargetPath: filepath.Join(t.TempDir(), "restored")})
	var syntax *json.SyntaxError
	if !errors.Is(err, dr.ErrInvalidBackup) || !errors.As(err, &syntax) || err.Error() != "invalid backup archive: parse backup.json: "+syntax.Error() {
		t.Fatalf("Restore of an archive whose backup.json does not parse = %v; want an invalid backup that wraps the decoder's error", err)
	}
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
// to one repository and a restore decides where it builds per call: the
// function receives the context of the restore, the directory the restorer
// built the repository in and a deep verify, while nothing is at the target
// yet (a restore publishes only what it verified), its result reaches the
// restore result, and its error comes back from Verify as it is.
func TestRestoreVerifiesThroughIntegrityVerifierFunc(t *testing.T) {
	archive, _ := backupFixture(t)
	type ctxKey struct{}
	ctx := context.WithValue(context.Background(), ctxKey{}, "marker")
	target := filepath.Join(t.TempDir(), "restored")
	var gotCtx context.Context
	var gotPath string
	var gotOpts integrityapp.VerifyOptions
	var targetErr error
	verify := dr.IntegrityVerifierFunc(func(ctx context.Context, repoPath string, opts integrityapp.VerifyOptions) (integrityapp.VerifyResult, error) {
		gotCtx, gotPath, gotOpts = ctx, repoPath, opts
		_, targetErr = os.Lstat(target)
		return integrityapp.VerifyResult{Streams: 2, Valid: 2}, nil
	})
	restorer := &fakeRestorer{}
	result, err := newRestoreService(restorer, verify, fakes.Clock{At: backupfix.TestTime}).
		Restore(ctx, dr.RestoreOptions{InputPath: archive, TargetPath: target})
	if err != nil {
		t.Fatalf("restore: %v", err)
	}
	if gotCtx == nil || gotCtx.Value(ctxKey{}) != "marker" || gotPath != restorer.repoPath || gotPath == target || !gotOpts.Deep {
		t.Fatalf("function got directory %q and options %+v, want the directory the restorer built in, %q", gotPath, gotOpts, restorer.repoPath)
	}
	if !errors.Is(targetErr, fs.ErrNotExist) {
		t.Fatalf("the target existed while the repository was verified (%v)", targetErr)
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

// TestRestoreThatFailsTheVerifyNamesNoTarget checks the result that comes
// beside ErrIntegrityFailed: it reports the archive and the issues of the
// repository that was built, and names no TargetPath, since that repository
// was never published and nothing is at the target. Before, the result
// named the target as the path of the restored repository, which a caller
// that reads TargetPath (the CLI builds the command to rebuild the sidecar
// from it) would take for a repository that is there. The same restore
// without issues names the target it published to.
func TestRestoreThatFailsTheVerifyNamesNoTarget(t *testing.T) {
	archive, _ := backupFixture(t)
	target := filepath.Join(t.TempDir(), "restored")

	rs, _, verifier := newTestRestoreService()
	verifier.result = restoreIssues()
	result, err := rs.Restore(context.Background(), dr.RestoreOptions{InputPath: archive, TargetPath: target})
	if !errors.Is(err, dr.ErrIntegrityFailed) {
		t.Fatalf("error = %v, want ErrIntegrityFailed", err)
	}
	if result.TargetPath != "" {
		t.Errorf("the result of a restore that published nothing names the target %q", result.TargetPath)
	}
	if len(result.Issues) != 1 || result.Streams != 1 || result.BundleHash == "" || result.FormatVersion != dr.BackupFormatVersion {
		t.Errorf("the result beside the error = %+v; want the archive and the issues of the verify", result)
	}
	if _, statErr := os.Stat(target); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("something is at the target of a restore that failed the verify: %v", statErr)
	}

	rs, _, _ = newTestRestoreService()
	result, err = rs.Restore(context.Background(), dr.RestoreOptions{InputPath: archive, TargetPath: target})
	if err != nil || result.TargetPath != target {
		t.Fatalf("the restore that followed = %+v, %v; want the repository published at %s", result, err, target)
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
	if names := backupfix.DirEntries(t, target); len(names) != 0 {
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
	rs := newRestoreService(&fakeRestorer{}, &fakeVerifier{}, fakes.Clock{At: time.Now()})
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
	if report.BundleHash != backupDigest([]byte("bundle-payload")) || !report.CreatedAt.Equal(backupfix.TestTime) {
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

// restoreIssues is the result of a deep verify that found one issue: a
// restore over a verifier that returns it fails with ErrIntegrityFailed.
// Each call returns a new value.
func restoreIssues() integrityapp.VerifyResult {
	return integrityapp.VerifyResult{Streams: 1, Issues: []chain.Issue{{StreamPath: "x", Code: "chain", Message: "bad"}}}
}

// TestRestoreForgetsTheRepositoryBeforeItsDirectoryGoes checks the order of
// every way a restore or a backup verify ends: the restorer is told to forget
// the directory the repository was built in while that directory still
// exists, and only then is it removed or moved to the target. The git
// adapter's cached handle keeps pack files open, and on Windows an open file
// blocks the delete and the rename of its directory; the old cleanup deleted
// first and forgot after.
func TestRestoreForgetsTheRepositoryBeforeItsDirectoryGoes(t *testing.T) {
	archive, _ := backupFixture(t)
	restore := func(rs *dr.RestoreService) error {
		_, err := rs.Restore(context.Background(), dr.RestoreOptions{InputPath: archive, TargetPath: filepath.Join(t.TempDir(), "restored")})
		return err
	}
	verify := func(rs *dr.RestoreService) error {
		_, err := rs.VerifyBackup(context.Background(), archive)
		return err
	}
	cases := []struct {
		name    string
		run     func(rs *dr.RestoreService) error
		script  func(restorer *fakeRestorer, verifier *fakeVerifier)
		wantErr bool
	}{
		{name: "restore", run: restore},
		{name: "restore that fails verification", run: restore, wantErr: true,
			script: func(_ *fakeRestorer, verifier *fakeVerifier) { verifier.result = restoreIssues() }},
		{name: "restore whose bundle import fails", run: restore, wantErr: true,
			script: func(restorer *fakeRestorer, _ *fakeVerifier) {
				restorer.err = errors.New("fetch from bundle: exit status 128")
			}},
		{name: "backup verify", run: verify},
		{name: "backup verify that fails verification", run: verify, wantErr: true,
			script: func(_ *fakeRestorer, verifier *fakeVerifier) { verifier.result = restoreIssues() }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rs, restorer, verifier := newTestRestoreService()
			if tc.script != nil {
				tc.script(restorer, verifier)
			}
			if err := tc.run(rs); (err != nil) != tc.wantErr {
				t.Fatalf("error = %v, want an error: %v", err, tc.wantErr)
			}
			if !restorer.forgotLive(restorer.repoPath) {
				t.Fatalf("the repository at %s was not forgotten while it existed: forgotten %q, existing then %v", restorer.repoPath, restorer.forgotten, restorer.live)
			}
			if _, err := os.Lstat(restorer.repoPath); !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("the directory the repository was built in is still there (%v)", err)
			}
			if leftovers := backupfix.DirEntries(t, filepath.Dir(filepath.Dir(restorer.repoPath))); slices.Contains(leftovers, filepath.Base(filepath.Dir(restorer.repoPath))) {
				t.Fatalf("the scratch directory was left behind: %v", leftovers)
			}
		})
	}
}

// TestRestoreLeavesWhatAppearsAtItsTarget checks the two things a restore
// owes whatever another process puts at its target while it runs: it never
// takes it for the target (the restore fails as for a target that was taken
// before it began, and merges nothing into it), and it never deletes it,
// also when the restore fails for another reason. The old restore wrote in
// place: it restored into what had appeared, and a failed one deleted the
// target with everything in it.
func TestRestoreLeavesWhatAppearsAtItsTarget(t *testing.T) {
	archive, _ := backupFixture(t)
	cases := []struct {
		name string
		// empty: the target is an empty directory when the restore begins;
		// else nothing is there.
		empty bool
		// file: what appears is a file at the target; else a file inside
		// the target, which is created when it is not there.
		file bool
		// fails: the verify finds issues, so the restore fails before it
		// publishes.
		fails   bool
		wantErr string // a format of the target; "" for ErrIntegrityFailed
	}{
		{name: "a directory with a file where nothing was", wantErr: "target %s is not empty"},
		{name: "a directory with a file where nothing was, restore fails", fails: true},
		{name: "a file where nothing was", file: true, wantErr: "target %s exists and is not a directory"},
		{name: "a file where nothing was, restore fails", file: true, fails: true},
		{name: "a file in the empty directory", empty: true, wantErr: "target %s is not empty"},
		{name: "a file in the empty directory, restore fails", empty: true, fails: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			parent := t.TempDir()
			target := filepath.Join(parent, "restored")
			if tc.empty {
				if err := os.Mkdir(target, 0o755); err != nil {
					t.Fatal(err)
				}
			}
			theirs := filepath.Join(target, "theirs.txt")
			if tc.file {
				theirs = target
			}
			rs, restorer, verifier := newTestRestoreService()
			restorer.during = func() { backupfix.WriteFile(t, theirs, "theirs") }
			if tc.fails {
				verifier.result = restoreIssues()
			}

			result, err := rs.Restore(context.Background(), dr.RestoreOptions{InputPath: archive, TargetPath: target})
			if tc.fails {
				if !errors.Is(err, dr.ErrIntegrityFailed) {
					t.Fatalf("error = %v, want ErrIntegrityFailed", err)
				}
			} else {
				backupfix.AssertErr(t, err, fmt.Sprintf(tc.wantErr, target))
				if !reflect.DeepEqual(result, dr.RestoreResult{}) {
					t.Fatalf("a refused restore returned %+v", result)
				}
			}
			if data, readErr := os.ReadFile(theirs); readErr != nil || string(data) != "theirs" {
				t.Fatalf("what appeared at the target was touched: %q (%v)", data, readErr)
			}
			if !tc.file {
				backupfix.AssertDir(t, target, "theirs.txt")
			}
			backupfix.AssertDir(t, parent, "restored")
		})
	}
}

// TestRestoreWorksNextToItsTargetUntilItPublishes checks where a restore
// works and what it leaves: the archive is staged and the repository built
// in a private directory on the file system of the target, beside a target
// that does not exist (in the nearest directory above it that does) and
// inside one that is an empty directory; a restore that fails leaves neither
// that directory nor a directory above the target that it would have had to
// create, and an empty target empty; one that succeeds leaves the repository
// and nothing else. Nothing is staged in the temporary directory.
func TestRestoreWorksNextToItsTargetUntilItPublishes(t *testing.T) {
	tmp := testutil.IsolateTemp(t)
	archive, files := backupFixture(t)
	wantEntries := []string{"collections", "db.yaml", "migrations", "objects"}
	for _, tc := range []struct {
		name  string
		empty bool // the target is an empty directory, else two levels below what exists
	}{
		{name: "target below directories that do not exist"},
		{name: "target that is an empty directory", empty: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := t.TempDir()
			target, scratchParent, wantBase := filepath.Join(base, "a", "b", "restored"), base, []string(nil)
			if tc.empty {
				target = filepath.Join(base, "restored")
				scratchParent, wantBase = target, []string{"restored"}
				if err := os.Mkdir(target, 0o755); err != nil {
					t.Fatal(err)
				}
			}

			rs, restorer, verifier := newTestRestoreService()
			verifier.result = restoreIssues()
			if _, err := rs.Restore(context.Background(), dr.RestoreOptions{InputPath: archive, TargetPath: target}); !errors.Is(err, dr.ErrIntegrityFailed) {
				t.Fatalf("error = %v, want ErrIntegrityFailed", err)
			}
			scratch := filepath.Dir(restorer.repoPath)
			if filepath.Dir(scratch) != scratchParent || !strings.HasPrefix(filepath.Base(scratch), "ledgerdb-restore-") {
				t.Fatalf("the repository was built in %s, want a ledgerdb-restore-* directory of %s", restorer.repoPath, scratchParent)
			}
			backupfix.AssertDir(t, base, wantBase...)
			if tc.empty {
				backupfix.AssertDir(t, target)
			}

			rs, _, _ = newTestRestoreService()
			result, err := rs.Restore(context.Background(), dr.RestoreOptions{InputPath: archive, TargetPath: target})
			if err != nil {
				t.Fatalf("restore: %v", err)
			}
			if result.TargetPath != target || len(result.RestoredFiles) != len(files) {
				t.Fatalf("unexpected result %+v", result)
			}
			backupfix.AssertDir(t, target, wantEntries...)
			for rel, content := range files {
				if got, err := os.ReadFile(filepath.Join(target, filepath.FromSlash(rel))); err != nil || string(got) != content {
					t.Fatalf("%s restored as %q (%v)", rel, got, err)
				}
			}
			if !tc.empty {
				backupfix.AssertDir(t, base, "a")
				backupfix.AssertDir(t, filepath.Join(base, "a"), "b")
				backupfix.AssertDir(t, filepath.Join(base, "a", "b"), "restored")
			} else {
				backupfix.AssertDir(t, base, "restored")
			}
		})
	}
	backupfix.AssertDir(t, tmp)
}

// TestRestoreWhereNothingCanBeWritten pins the error of a restore whose
// target lies where the user may not write: the first thing a restore writes
// is its scratch directory, beside an absent target and inside an empty one,
// so that is what fails, "create staging dir: " and the error of the
// operating system, before the archive is read and before the restorer runs.
// The old restore, which built in place, read the whole archive first and
// then failed in the restorer ("init restore repo: ...").
func TestRestoreWhereNothingCanBeWritten(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("a read-only directory does not refuse new directories on Windows")
	}
	if os.Geteuid() == 0 {
		t.Skip("root ignores directory permissions")
	}
	tmp := testutil.IsolateTemp(t)
	archive, _ := backupFixture(t)
	for _, tc := range []struct {
		name   string
		target string // relative to the read-only directory; "" for the directory itself
	}{
		{"absent target in a read-only directory", "restored"},
		{"target that is an empty read-only directory", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			locked := t.TempDir()
			if err := os.Chmod(locked, 0o555); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = os.Chmod(locked, 0o755) })
			rs, restorer, _ := newTestRestoreService()
			result, err := rs.Restore(context.Background(), dr.RestoreOptions{InputPath: archive, TargetPath: filepath.Join(locked, tc.target)})
			var pathErr *fs.PathError
			if !errors.As(err, &pathErr) || pathErr.Op != "mkdir" || filepath.Dir(pathErr.Path) != locked ||
				!strings.HasPrefix(filepath.Base(pathErr.Path), "ledgerdb-restore-") {
				t.Fatalf("error = %v, want a mkdir error of a ledgerdb-restore-* directory of %s", err, locked)
			}
			backupfix.AssertErr(t, err, "create staging dir: "+pathErr.Error(), fs.ErrPermission)
			if restorer.called || !reflect.DeepEqual(result, dr.RestoreResult{}) {
				t.Fatalf("the restorer ran (%v) or a result came back: %+v", restorer.called, result)
			}
			backupfix.AssertDir(t, locked)
		})
	}
	backupfix.AssertDir(t, tmp)
}

// failingInstall is the file adapter of a restore whose Install writes the
// first of the staged repository files and then fails with err, as a disk
// does that fills while the files are copied: the repository the restorer
// built is on disk, with part of its files, when the restore must give up.
// Every other method is the adapter's.
type failingInstall struct {
	backupfile.Files
	err error
}

// Install copies files[0] to dir as the adapter does, then returns err.
func (f failingInstall) Install(ctx context.Context, dir string, files []dr.StagedFile) error {
	if err := f.Files.Install(ctx, dir, files[:1]); err != nil {
		return err
	}
	return f.err
}

// TestRestoreRollsBackWhenTheRepositoryCannotBeFinished checks what the two
// failures after the bundle was imported leave behind, for a restore to a
// target that does not exist, for one into an empty directory and for a
// backup verify: the repository files cannot be installed, and the verifier
// itself fails (TestRestoreFailsOnIntegrityIssueAndCleansUp covers a verify
// that runs and finds issues). The error is the port's own for the install
// and "verify restored repo: <cause>" for the verifier, with the cause
// matched by errors.Is, and neither matches ErrIntegrityFailed nor any other
// sentinel: the CLI must not print issues, nor call the archive invalid, for
// a disk that is full. The result is zero, also when the verifier returned
// figures beside its error. Nothing is published: an absent target stays
// absent and an empty one empty, the scratch directory is gone, and the
// restorer forgot the repository while its directory still existed, so no
// handle of a resident process outlives the files.
func TestRestoreRollsBackWhenTheRepositoryCannotBeFinished(t *testing.T) {
	tmp := testutil.IsolateTemp(t)
	archive, _ := backupFixture(t)
	installErr := errors.New("write collections/orders/schema.json: no space left on device")
	verifyErr := errors.New("open repository: too many open files")
	failures := []struct {
		name     string
		files    dr.RestoreFiles
		verifier fakeVerifier
		wantErr  string
		cause    error
		verified bool // the failure comes after the verifier was asked
	}{
		{"the repository files cannot be installed", failingInstall{err: installErr},
			fakeVerifier{result: integrityapp.VerifyResult{Streams: 1, Valid: 1}}, installErr.Error(), installErr, false},
		{"the verifier fails", backupfile.Files{},
			fakeVerifier{result: restoreIssues(), err: verifyErr}, "verify restored repo: " + verifyErr.Error(), verifyErr, true},
	}
	for _, tc := range failures {
		for _, where := range []string{"absent target", "empty target", "backup verify"} {
			t.Run(tc.name+", "+where, func(t *testing.T) {
				parent := t.TempDir()
				target := filepath.Join(parent, "restored")
				if where == "empty target" {
					if err := os.Mkdir(target, 0o755); err != nil {
						t.Fatal(err)
					}
				}
				restorer, verifier := &fakeRestorer{}, tc.verifier
				rs := dr.NewRestoreService(dr.RestorePorts{Restorer: restorer, Verifier: &verifier, Files: tc.files, Clock: fakes.Clock{At: backupfix.TestTime}})

				var err error
				if where == "backup verify" {
					var report dr.BackupVerifyResult
					if report, err = rs.VerifyBackup(context.Background(), archive); !reflect.DeepEqual(report, dr.BackupVerifyResult{}) {
						t.Fatalf("a failed backup verify reported %+v", report)
					}
				} else {
					var result dr.RestoreResult
					if result, err = rs.Restore(context.Background(), dr.RestoreOptions{InputPath: archive, TargetPath: target}); !reflect.DeepEqual(result, dr.RestoreResult{}) {
						t.Fatalf("a failed restore returned %+v", result)
					}
				}
				backupfix.AssertErr(t, err, tc.wantErr)
				if !errors.Is(err, tc.cause) {
					t.Fatalf("error %v does not match its cause %v", err, tc.cause)
				}
				if !restorer.called || verifier.called != tc.verified {
					t.Fatalf("restorer called: %v, verifier called: %v; want true and %v", restorer.called, verifier.called, tc.verified)
				}

				if !restorer.forgotLive(restorer.repoPath) {
					t.Fatalf("the repository at %s was not forgotten while it existed: forgotten %q, existing then %v", restorer.repoPath, restorer.forgotten, restorer.live)
				}
				if _, statErr := os.Lstat(filepath.Dir(restorer.repoPath)); !errors.Is(statErr, fs.ErrNotExist) {
					t.Fatalf("the scratch directory %s is still there (%v)", filepath.Dir(restorer.repoPath), statErr)
				}
				switch where {
				case "absent target":
					backupfix.AssertDir(t, parent)
				case "empty target":
					backupfix.AssertDir(t, parent, "restored")
					backupfix.AssertDir(t, target)
				}
				if where != "backup verify" && !slices.Contains(restorer.forgotten, target) {
					t.Fatalf("the target %s was not forgotten: %q", target, restorer.forgotten)
				}
			})
		}
	}
	backupfix.AssertDir(t, tmp)
}
