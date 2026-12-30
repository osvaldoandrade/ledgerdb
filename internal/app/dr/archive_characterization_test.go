package dr_test

// Characterization tests of the backup archive (work package C5 of
// docs/refactor/PLAN.md). They pin what BackupService writes, byte for byte
// wherever the bytes are deterministic. Since S2 the tar, gzip and file
// handling live behind ports in internal/infra/backupfile, so these tests
// build the services with that adapter, as the CLI does; the tests that need
// the adapter's own seams (the steps of writing the archive file, the size
// check of a copy) moved there with it.
//
// Every identifier of the characterization files starts with "char" so they
// merge without duplicate declarations with any other test file of the
// package. The tests of backup_test.go use charBundler and charSnapshotter
// too.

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
	"regexp"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/app/dr"
	"github.com/osvaldoandrade/ledgerdb/internal/app/truncate"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

const (
	// charBundlePayload is the bundle the bundler of the fixed scenario
	// writes.
	charBundlePayload = "char bundle payload\n"
	// charBundleSHA256 is the sha256 of charBundlePayload, as backup.json
	// and the result record it.
	charBundleSHA256 = "d26a8f190bb449e61fde09642febad5ef1a188a903c2bc6101b35c2f9d2d34fb"
	// charSidecarPayload is the sidecar snapshot the snapshotter writes.
	charSidecarPayload = "char sidecar snapshot\n"
	// charVersion is the version the options of the fixed scenario give,
	// which backup.json records instead of the binary's.
	charVersion = "v9.9.9-char"

	// charSourcePlaceholder stands, in the golden manifests, for the JSON
	// string of the repository path, the only part that changes per run.
	charSourcePlaceholder = `"@SOURCE_REPO_PATH@"`
)

// The instants of the fixed scenario. They are package-level because the
// clock of every test and the bytes the tests expect must agree on them;
// nothing writes them.
var (
	// charClockTime is what the injected clock returns. It is neither UTC nor
	// a whole second, so the conversion to UTC and the precision of every
	// place the time is written show in the output.
	charClockTime = time.Date(2026, 3, 4, 5, 6, 7, 123456789, time.FixedZone("BRT", -3*60*60))
	// charCreatedAt is charClockTime as backup.json and the results carry it.
	charCreatedAt = time.Date(2026, 3, 4, 8, 6, 7, 123456789, time.UTC)
	// charModTime is the modification time of every tar entry of an archive
	// created at charCreatedAt: the nearest whole second.
	charModTime = time.Date(2026, 3, 4, 8, 6, 7, 0, time.UTC)
)

// charManifestWithSidecar is backup.json of the fixed scenario, byte for byte:
// key names, key order, two-space indentation, no trailing newline.
const charManifestWithSidecar = `{
  "format_version": 2,
  "created_at": "2026-03-04T08:06:07.123456789Z",
  "source_repo_path": "@SOURCE_REPO_PATH@",
  "bundle_hash": "d26a8f190bb449e61fde09642febad5ef1a188a903c2bc6101b35c2f9d2d34fb",
  "bundle_size": 20,
  "ledgerdb_version": "v9.9.9-char",
  "includes_sidecar": true,
  "files": [
    {
      "name": "repo.bundle",
      "size": 20,
      "sha256": "d26a8f190bb449e61fde09642febad5ef1a188a903c2bc6101b35c2f9d2d34fb"
    },
    {
      "name": "repo/db.yaml",
      "size": 66,
      "sha256": "6d72cdf145b3e7a0c30c2f06187b9fd197c58dfde939023adb3bd9fc1b4375fe"
    },
    {
      "name": "repo/collections/orders/schema.json",
      "size": 35,
      "sha256": "4f5f8969675e8b490cf5f3053e1bb9e5a16192a81c0bb7ba16deec442a16f04d"
    },
    {
      "name": "repo/collections/users/indexes.json",
      "size": 35,
      "sha256": "1ad9716c59cac6591749126899b927101db54c04b357e9a50da254334ce8c1bf"
    },
    {
      "name": "repo/collections/users/schema.json",
      "size": 17,
      "sha256": "a2c799262a3ce3c19ef5cdd983bf3d12b43ab3c426227091b909dcb7054738c0"
    },
    {
      "name": "repo/collections/users.bak",
      "size": 39,
      "sha256": "16877cccd9c4c1b267f62cbd5ae178988c9eda56610da7d3da1eda4dc66e024e"
    },
    {
      "name": "repo/migrations/0001_add_status.json",
      "size": 22,
      "sha256": "985115561ec011c28251df1af0487a34cac3ac55ab52414161b267627f9eb0cf"
    },
    {
      "name": "repo/migrations/0002_empty.json",
      "size": 0,
      "sha256": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
    },
    {
      "name": "sidecar/index.db",
      "size": 22,
      "sha256": "9969aab59971e85e256f2cb4089dfc247004255c2a81c2de7cfea0049ea6bebf"
    }
  ]
}`

// charManifestWithoutSidecar is backup.json of the same scenario without a
// sidecar: the flag is false and the sidecar file is not listed.
const charManifestWithoutSidecar = `{
  "format_version": 2,
  "created_at": "2026-03-04T08:06:07.123456789Z",
  "source_repo_path": "@SOURCE_REPO_PATH@",
  "bundle_hash": "d26a8f190bb449e61fde09642febad5ef1a188a903c2bc6101b35c2f9d2d34fb",
  "bundle_size": 20,
  "ledgerdb_version": "v9.9.9-char",
  "includes_sidecar": false,
  "files": [
    {
      "name": "repo.bundle",
      "size": 20,
      "sha256": "d26a8f190bb449e61fde09642febad5ef1a188a903c2bc6101b35c2f9d2d34fb"
    },
    {
      "name": "repo/db.yaml",
      "size": 66,
      "sha256": "6d72cdf145b3e7a0c30c2f06187b9fd197c58dfde939023adb3bd9fc1b4375fe"
    },
    {
      "name": "repo/collections/orders/schema.json",
      "size": 35,
      "sha256": "4f5f8969675e8b490cf5f3053e1bb9e5a16192a81c0bb7ba16deec442a16f04d"
    },
    {
      "name": "repo/collections/users/indexes.json",
      "size": 35,
      "sha256": "1ad9716c59cac6591749126899b927101db54c04b357e9a50da254334ce8c1bf"
    },
    {
      "name": "repo/collections/users/schema.json",
      "size": 17,
      "sha256": "a2c799262a3ce3c19ef5cdd983bf3d12b43ab3c426227091b909dcb7054738c0"
    },
    {
      "name": "repo/collections/users.bak",
      "size": 39,
      "sha256": "16877cccd9c4c1b267f62cbd5ae178988c9eda56610da7d3da1eda4dc66e024e"
    },
    {
      "name": "repo/migrations/0001_add_status.json",
      "size": 22,
      "sha256": "985115561ec011c28251df1af0487a34cac3ac55ab52414161b267627f9eb0cf"
    },
    {
      "name": "repo/migrations/0002_empty.json",
      "size": 0,
      "sha256": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
    }
  ]
}`

// charFile is a file of a fixture: a slash-separated name and its content.
type charFile struct {
	name    string
	content string
}

// charRepoArchived returns the repository files a backup carries, in the
// order the archive lists them; the golden manifests above hold their sizes
// and hashes. Each call returns a new slice, so no test can change what
// another one sees.
func charRepoArchived() []charFile {
	return []charFile{
		{"db.yaml", "version: 2\nname: char\nstream_layout: sharded\nhistory_mode: append\n"},
		{"collections/orders/schema.json", `{"type":"object","required":["id"]}`},
		{"collections/users/indexes.json", `[{"name":"kind","fields":["kind"]}]`},
		{"collections/users/schema.json", `{"type":"object"}`},
		{"collections/users.bak", "stray file next to the users directory\n"},
		{"migrations/0001_add_status.json", `{"collection":"users"}`},
		{"migrations/0002_empty.json", ""},
	}
}

// charAssertErrIs fails unless err matches every error of is and, among
// the sentinels listed below, no other.
//
// Time: O((i + s)·c + s·i) | Space: O(s), where i is len(is), s the number
// of sentinels and c the length of err's chain of wrapped errors.
func charAssertErrIs(t *testing.T, err error, is ...error) {
	t.Helper()
	// Every error identity a caller can test with errors.Is on an error of
	// this package, and the sentinels of package truncate, which lived here
	// until the truncate use case moved out: an error of a backup or a
	// restore must still match none of them. The CLI maps them to exit
	// codes, so which of them a failure matches is behaviour, not only its
	// text.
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
// directory of the test and returns it. Backup and restore stage their work
// in Files.Scratch of internal/infra/backupfile, next to the output or the
// target; only a backup whose output directory cannot take the staging
// directory, and backup verify, use os.MkdirTemp("", ...). This keeps every
// such write under t.TempDir and lets a test prove that nothing is written
// there, or left behind. Call it on the test that runs the operation; a
// subtest started afterwards would create its own temporary root inside the
// returned directory. It sets environment variables with t.Setenv, so the
// test must not be parallel.
//
// Time: O(1), one temporary directory | Space: O(1).
func charIsolateTemp(t *testing.T) string {
	t.Helper()
	base := t.TempDir()
	for _, key := range []string{"TMPDIR", "TMP", "TEMP"} {
		t.Setenv(key, base)
	}
	return base
}

// charAssertDir fails unless dir holds exactly the entries want (sorted).
//
// Time: O(e·log e) | Space: O(e), where e is the number of entries of dir.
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

// charWriteFile writes content at path, mode 0644, creating its missing
// directories with mode 0755; it fails the test on any error.
// writeRepoFixture of backup_test.go writes its files with it too.
//
// Time: O(n + d) | Space: O(n), where n is len(content) and d the number of
// directories created.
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
// files a backup carries (charRepoArchived), files it must leave out and an
// empty directory.
//
// Time: O(1), fifteen small files | Space: O(1).
func charWriteRepo(t *testing.T) string {
	t.Helper()
	// Files of the repository directory that stay out of the archive: the
	// git data travels inside the bundle, and nothing outside db.yaml,
	// collections/ and migrations/ is copied.
	ignored := []charFile{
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
	for _, file := range charRepoArchived() {
		charWriteFile(t, filepath.Join(repoDir, filepath.FromSlash(file.name)), file.content)
	}
	for _, file := range ignored {
		charWriteFile(t, filepath.Join(repoDir, filepath.FromSlash(file.name)), file.content)
	}
	if err := os.MkdirAll(filepath.Join(repoDir, "collections", "empty"), 0o755); err != nil {
		t.Fatal(err)
	}
	return repoDir
}

// charJSONString returns s as encoding/json writes it inside a document.
//
// Time: O(n) | Space: O(n), where n is len(s).
func charJSONString(t *testing.T, s string) string {
	t.Helper()
	data, err := json.Marshal(s)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

// charBundler is a Bundler that records how it was called. It writes payload
// at the bundle path unless stage replaces that step, or fails with err; log,
// when set, receives "bundle" on each call, so a test can see the order of
// the ports. The tests of backup_test.go use it as their bundler too. It
// stands for a bundler bound to the repository of the backup, as the
// composition root builds it, and so is told no repository.
//
// Concurrency: the record is not guarded; a backup calls its ports from its
// own goroutine, and a test shares a bundler only between backups it runs
// one after the other.
type charBundler struct {
	payload []byte
	err     error
	stage   func(bundlePath string) error
	log     *[]string

	calls       int
	bundlePath  string
	stagingPerm fs.FileMode
}

// Bundle records the call, the bundle path and the mode of the directory it
// is in, then fails with err, runs stage or writes payload at bundlePath.
//
// Time: O(b) | Space: O(1), where b is len(payload), plus what stage costs.
func (b *charBundler) Bundle(_ context.Context, bundlePath string) error {
	b.calls++
	b.bundlePath = bundlePath
	if b.log != nil {
		*b.log = append(*b.log, "bundle")
	}
	if info, err := os.Stat(filepath.Dir(bundlePath)); err == nil {
		b.stagingPerm = info.Mode().Perm()
	}
	if b.err != nil {
		return b.err
	}
	if b.stage != nil {
		return b.stage(bundlePath)
	}
	return os.WriteFile(bundlePath, b.payload, 0o644)
}

// charSnapshotter is a SidecarSnapshotter that records how it was called and
// writes payload as the snapshot, or fails with err; log, when set, receives
// "snapshot" on each call. The tests of backup_test.go use it too.
// Concurrency: as charBundler.
type charSnapshotter struct {
	payload []byte
	err     error
	log     *[]string

	calls   int
	srcPath string
	dstPath string
}

// SnapshotTo records the call and both paths, then fails with err or writes
// payload at dstPath; it never reads srcPath.
//
// Time: O(p) | Space: O(1), where p is len(payload).
func (s *charSnapshotter) SnapshotTo(_ context.Context, srcPath, dstPath string) error {
	s.calls++
	s.srcPath, s.dstPath = srcPath, dstPath
	if s.log != nil {
		*s.log = append(*s.log, "snapshot")
	}
	if s.err != nil {
		return s.err
	}
	return os.WriteFile(dstPath, s.payload, 0o644)
}

// charTickingClock returns a later time on every call, so a second reading of
// the clock would show in the output. Not safe for concurrent use: a backup
// reads its clock once, from its own goroutine.
type charTickingClock struct {
	now time.Time
}

// Now returns the current time of the clock and moves it an hour forward.
func (c *charTickingClock) Now() time.Time {
	now := c.now
	c.now = c.now.Add(time.Hour)
	return now
}

// charEntry is one entry read back from an archive.
type charEntry struct {
	header tar.Header
	data   []byte
}

// charArchive is an archive read back with the standard library only.
type charArchive struct {
	raw        []byte // the file as stored
	gzipHeader gzip.Header
	stream     []byte // the uncompressed tar stream
	entries    []charEntry
}

// names returns the entry names of the archive, in archive order.
//
// Time: O(e) | Space: O(e), where e is the number of entries.
func (a charArchive) names() []string {
	names := make([]string, 0, len(a.entries))
	for _, entry := range a.entries {
		names = append(names, entry.header.Name)
	}
	return names
}

// data returns the content of the first entry called name, and fails the
// test when the archive has none.
//
// Time: O(e) | Space: O(1), where e is the number of entries.
func (a charArchive) data(t *testing.T, name string) []byte {
	t.Helper()
	for _, entry := range a.entries {
		if entry.header.Name == name {
			return entry.data
		}
	}
	t.Fatalf("archive has no entry %q (entries: %q)", name, a.names())
	return nil
}

// charReadArchive reads the archive with compress/gzip and archive/tar. It
// fails when the file is not exactly one gzip member holding one tar stream;
// readArchivedEntries of backup_test.go reads more leniently, for the tests
// that only look at what an archive holds.
//
// Time: O(A) | Space: O(A), where A is the size of the archive, compressed
// and uncompressed (the file, the tar stream and every entry are kept).
func charReadArchive(t *testing.T, archivePath string) charArchive {
	t.Helper()
	raw, err := os.ReadFile(archivePath)
	if err != nil {
		t.Fatal(err)
	}
	src := bytes.NewReader(raw)
	gz, err := gzip.NewReader(src)
	if err != nil {
		t.Fatalf("gzip header: %v", err)
	}
	gz.Multistream(false)
	stream, err := io.ReadAll(gz)
	if err != nil {
		t.Fatalf("gzip stream: %v", err)
	}
	if err := gz.Close(); err != nil {
		t.Fatalf("gzip close: %v", err)
	}
	if src.Len() != 0 {
		t.Fatalf("%d bytes follow the gzip member", src.Len())
	}
	archive := charArchive{raw: raw, gzipHeader: gz.Header, stream: stream}
	tr := tar.NewReader(bytes.NewReader(stream))
	for {
		header, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("tar header: %v", err)
		}
		data, err := io.ReadAll(tr)
		if err != nil {
			t.Fatalf("tar entry %s: %v", header.Name, err)
		}
		archive.entries = append(archive.entries, charEntry{header: *header, data: data})
	}
	return archive
}

// charHeaderLine renders every field of a tar header that the archive format
// fixes, so a difference reads as one line.
func charHeaderLine(h tar.Header) string {
	stamp := func(t time.Time) string {
		if t.IsZero() {
			return "zero"
		}
		return t.UTC().Format(time.RFC3339Nano)
	}
	return fmt.Sprintf("%s type=%q size=%d mode=%04o uid=%d gid=%d uname=%q gname=%q link=%q mtime=%s atime=%s ctime=%s dev=%d,%d format=%v pax=%v",
		h.Name, h.Typeflag, h.Size, h.Mode, h.Uid, h.Gid, h.Uname, h.Gname, h.Linkname,
		stamp(h.ModTime), stamp(h.AccessTime), stamp(h.ChangeTime), h.Devmajor, h.Devminor, h.Format, h.PAXRecords)
}

// charPlainHeaderLine is charHeaderLine of the header every entry of a backup
// has: a regular file, mode 0644, no owner, nothing but name, size and time.
func charPlainHeaderLine(name string, size int, modTime string) string {
	return fmt.Sprintf("%s type='0' size=%d mode=0644 uid=0 gid=0 uname=\"\" gname=\"\" link=\"\" mtime=%s atime=zero ctime=zero dev=0,0 format=USTAR pax=map[]",
		name, size, modTime)
}

// charTarStream writes files as a tar stream of plain regular entries. It is
// the reference the stream of a backup is compared with, byte for byte.
//
// Time: O(n) | Space: O(n), where n is the size of the stream: 512 bytes per
// header, plus each content padded to 512 bytes.
func charTarStream(t *testing.T, modTime time.Time, files []charFile) []byte {
	t.Helper()
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	for _, file := range files {
		header := &tar.Header{Typeflag: tar.TypeReg, Name: file.name, Mode: 0o644, Size: int64(len(file.content)), ModTime: modTime}
		if err := tw.WriteHeader(header); err != nil {
			t.Fatal(err)
		}
		if _, err := tw.Write([]byte(file.content)); err != nil {
			t.Fatal(err)
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

// charAssertStagingDir fails unless path is named like a directory
// os.MkdirTemp creates with the given name prefix, directly in parent: the
// directory the archive goes to, since a backup stages next to its output
// and no longer in the temporary directory of the process. It looks at the
// name only: by the time a test calls it, Backup has removed the directory.
//
// Time: O(n) | Space: O(n), where n is the length of path and prefix (the
// pattern is compiled on each call).
func charAssertStagingDir(t *testing.T, path, parent, prefix string) {
	t.Helper()
	if filepath.Dir(path) != filepath.Clean(parent) {
		t.Fatalf("staging directory %s is not directly inside %s", path, parent)
	}
	if !regexp.MustCompile(`^` + regexp.QuoteMeta(prefix) + `[0-9]+$`).MatchString(filepath.Base(path)) {
		t.Fatalf("staging directory %s is not named %s<digits>", path, prefix)
	}
}

// TestCharSentinelsAndConstants pins the exact text of every sentinel error
// (the CLI prints them), those of the truncate use case included, which moved
// to package truncate with their names and texts, and that no two of them
// match each other; and the names and versions of the archive layout. A
// refactor that moves the errors or the format constants to another package
// must keep these values: archives written by earlier releases depend on the
// names, scripts on the messages.
func TestCharSentinelsAndConstants(t *testing.T) {
	texts := []struct {
		err  error
		want string
	}{
		{dr.ErrInvalidBackup, "invalid backup archive"},
		{dr.ErrIntegrityFailed, "restored repository failed integrity verification"},
		{dr.ErrSidecarPathRequired, "including the sidecar requires its path (--sidecar-path)"},
		{truncate.ErrTruncateThresholdRequired, "truncate threshold is required (--before)"},
		{truncate.ErrTruncateConfirmation, "truncate records a plan and safety branches (no data is removed); pass --yes to confirm or --dry-run to preview"},
		{truncate.ErrInvalidThreshold, "invalid truncate threshold"},
	}
	for i, tc := range texts {
		if tc.err.Error() != tc.want {
			t.Errorf("sentinel text = %q, want %q", tc.err.Error(), tc.want)
		}
		for j, other := range texts {
			if i != j && errors.Is(tc.err, other.err) {
				t.Errorf("%q must not match %q", tc.err, other.err)
			}
		}
	}

	if dr.BackupFormatVersion != 2 || dr.BackupFormatV1 != 1 {
		t.Errorf("format versions = %d and %d, want 2 and 1", dr.BackupFormatVersion, dr.BackupFormatV1)
	}
	names := map[string]string{
		"BackupManifestName":     dr.BackupManifestName,
		"BackupBundleName":       dr.BackupBundleName,
		"BackupRepoManifestName": dr.BackupRepoManifestName,
		"BackupRepoDir":          dr.BackupRepoDir,
		"SidecarDirName":         dr.SidecarDirName,
	}
	want := map[string]string{
		"BackupManifestName":     "backup.json",
		"BackupBundleName":       "repo.bundle",
		"BackupRepoManifestName": "db.yaml",
		"BackupRepoDir":          "repo",
		"SidecarDirName":         "sidecar",
	}
	if !reflect.DeepEqual(names, want) {
		t.Errorf("archive names = %v, want %v", names, want)
	}
}

// TestCharDataTypeShapes pins the fields of the exported data types of the
// package: their names, order, types and JSON tags. backup.json is the JSON
// form of BackupManifest and BackupFile, so their tags are the format on
// disk; the other types are what the CLI and the git adapter exchange with
// the services. A rewrite of types.go must not rename, reorder or retag them.
// The truncate types, which this test pinned until they moved with their use
// case, are pinned with the same lines by TestCharTruncateDataTypeShapes in
// internal/app/truncate.
//
// Time: O(F) | Space: O(F), where F is the number of fields of the types.
func TestCharDataTypeShapes(t *testing.T) {
	qualifier := regexp.MustCompile(`\b[a-z]+\.`)
	shape := func(value any) string {
		typ := reflect.TypeOf(value)
		var b strings.Builder
		b.WriteString(typ.Name() + "\n")
		for i := 0; i < typ.NumField(); i++ {
			field := typ.Field(i)
			// The package a field type lives in is not part of the shape.
			fmt.Fprintf(&b, "  %s %s", field.Name, qualifier.ReplaceAllString(field.Type.String(), ""))
			if field.Tag != "" {
				fmt.Fprintf(&b, " `%s`", field.Tag)
			}
			b.WriteString("\n")
		}
		return b.String()
	}
	got := shape(dr.BackupOptions{}) + shape(dr.BackupResult{}) + shape(dr.BackupFile{}) + shape(dr.BackupManifest{}) +
		shape(dr.RestoreOptions{}) + shape(dr.RestoreResult{}) + shape(dr.BackupVerifyResult{})
	const want = "BackupOptions\n" +
		"  OutputPath string\n" +
		"  IncludeSidecar bool\n" +
		"  SidecarPath string\n" +
		"  LedgerDBVersion string\n" +
		"BackupResult\n" +
		"  OutputPath string `json:\"output_path\"`\n" +
		"  BundleSize int64 `json:\"bundle_size\"`\n" +
		"  BundleHash string `json:\"bundle_hash\"`\n" +
		"  CreatedAt Time `json:\"created_at\"`\n" +
		"  IncludesSidecar bool `json:\"includes_sidecar\"`\n" +
		"  FormatVersion int `json:\"format_version\"`\n" +
		"  Files int `json:\"files\"`\n" +
		"  LedgerDBVersion string `json:\"ledgerdb_version\"`\n" +
		"BackupFile\n" +
		"  Name string `json:\"name\"`\n" +
		"  Size int64 `json:\"size\"`\n" +
		"  SHA256 string `json:\"sha256\"`\n" +
		"BackupManifest\n" +
		"  FormatVersion int `json:\"format_version\"`\n" +
		"  CreatedAt Time `json:\"created_at\"`\n" +
		"  SourceRepoPath string `json:\"source_repo_path\"`\n" +
		"  BundleHash string `json:\"bundle_hash\"`\n" +
		"  BundleSize int64 `json:\"bundle_size\"`\n" +
		"  LedgerDBVersion string `json:\"ledgerdb_version\"`\n" +
		"  IncludesSidecar bool `json:\"includes_sidecar\"`\n" +
		"  Files []BackupFile `json:\"files,omitempty\"`\n" +
		"RestoreOptions\n" +
		"  InputPath string\n" +
		"  TargetPath string\n" +
		"  SkipVerify bool\n" +
		"RestoreResult\n" +
		"  TargetPath string `json:\"target_path\"`\n" +
		"  Streams int `json:\"streams\"`\n" +
		"  IntegrityValid int `json:\"integrity_valid\"`\n" +
		"  IntegritySkipped bool `json:\"integrity_skipped\"`\n" +
		"  BundleHash string `json:\"bundle_hash\"`\n" +
		"  FormatVersion int `json:\"format_version\"`\n" +
		"  VerifiedFiles int `json:\"verified_files\"`\n" +
		"  RestoredFiles []string `json:\"restored_files,omitempty\"`\n" +
		"  SidecarInBackup bool `json:\"sidecar_in_backup\"`\n" +
		"  BackupCreatedAt Time `json:\"backup_created_at\"`\n" +
		"  BackupLedgerDBVersion string `json:\"backup_ledgerdb_version,omitempty\"`\n" +
		"  Issues []Issue `json:\"issues,omitempty\"`\n" +
		"BackupVerifyResult\n" +
		"  InputPath string `json:\"input_path\"`\n" +
		"  Valid bool `json:\"valid\"`\n" +
		"  FormatVersion int `json:\"format_version\"`\n" +
		"  CreatedAt Time `json:\"created_at\"`\n" +
		"  LedgerDBVersion string `json:\"ledgerdb_version,omitempty\"`\n" +
		"  BundleHash string `json:\"bundle_hash\"`\n" +
		"  VerifiedFiles int `json:\"verified_files\"`\n" +
		"  RestoredFiles int `json:\"restored_files\"`\n" +
		"  IncludesSidecar bool `json:\"includes_sidecar\"`\n" +
		"  Streams int `json:\"streams\"`\n" +
		"  IntegrityValid int `json:\"integrity_valid\"`\n" +
		"  Issues []Issue `json:\"issues,omitempty\"`\n"
	if got != want {
		t.Fatalf("data types changed:\n got:\n%s\nwant:\n%s", got, want)
	}
}

// TestCharBackupArchiveLayout pins the archive of a fixed repository, with and
// without a sidecar: the entry names and their order (the bundle, db.yaml, the
// files of collections/ and migrations/ in directory walk order, the sidecar,
// backup.json last), every byte of backup.json, the tar header of every entry,
// the whole uncompressed tar stream, the gzip framing, the result and what the
// ports were asked to do. Since S2 the adapter writes all of this: an archive
// it writes must not differ from one written before.
func TestCharBackupArchiveLayout(t *testing.T) {
	cases := []struct {
		name     string
		sidecar  bool
		names    []string
		manifest string
	}{
		{
			name:    "with sidecar",
			sidecar: true,
			names: []string{
				"repo.bundle",
				"repo/db.yaml",
				"repo/collections/orders/schema.json",
				"repo/collections/users/indexes.json",
				"repo/collections/users/schema.json",
				// The walk visits a directory before the files that sort
				// after its name: users/ comes before users.bak, although
				// "repo/collections/users.bak" sorts first as a whole path.
				"repo/collections/users.bak",
				"repo/migrations/0001_add_status.json",
				"repo/migrations/0002_empty.json",
				"sidecar/index.db",
				"backup.json",
			},
			manifest: charManifestWithSidecar,
		},
		{
			name: "without sidecar",
			names: []string{
				"repo.bundle",
				"repo/db.yaml",
				"repo/collections/orders/schema.json",
				"repo/collections/users/indexes.json",
				"repo/collections/users/schema.json",
				"repo/collections/users.bak",
				"repo/migrations/0001_add_status.json",
				"repo/migrations/0002_empty.json",
				"backup.json",
			},
			manifest: charManifestWithoutSidecar,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tmp := charIsolateTemp(t)
			repoDir := charWriteRepo(t)
			outDir := t.TempDir()
			out := filepath.Join(outDir, "backup.tar.gz")
			// The fake snapshotter never opens the source.
			sidecarPath := filepath.Join(t.TempDir(), "live", "index.db")

			var calls []string
			bundler := &charBundler{payload: []byte(charBundlePayload), log: &calls}
			snapshotter := &charSnapshotter{payload: []byte(charSidecarPayload), log: &calls}
			svc := newBackupService(repoDir, bundler, snapshotter, fakeClock{now: charClockTime})
			opts := dr.BackupOptions{OutputPath: out, LedgerDBVersion: charVersion}
			if tc.sidecar {
				opts.IncludeSidecar = true
				opts.SidecarPath = sidecarPath
			}
			result, err := svc.Backup(context.Background(), opts)
			if err != nil {
				t.Fatalf("backup: %v", err)
			}

			// The result.
			if !result.CreatedAt.Equal(charCreatedAt) || result.CreatedAt.Location() != time.UTC {
				t.Fatalf("created at = %v, want %v in UTC", result.CreatedAt, charCreatedAt)
			}
			result.CreatedAt = time.Time{}
			wantResult := dr.BackupResult{
				OutputPath:      out,
				BundleSize:      20,
				BundleHash:      charBundleSHA256,
				IncludesSidecar: tc.sidecar,
				FormatVersion:   2,
				Files:           len(tc.names) - 1,
				LedgerDBVersion: charVersion,
			}
			if result != wantResult {
				t.Fatalf("result:\n got: %+v\nwant: %+v", result, wantResult)
			}

			// The entries: names, order, content and headers.
			wantManifest := strings.ReplaceAll(tc.manifest, charSourcePlaceholder, charJSONString(t, repoDir))
			content := map[string]string{
				"repo.bundle":      charBundlePayload,
				"sidecar/index.db": charSidecarPayload,
				"backup.json":      wantManifest,
			}
			for _, file := range charRepoArchived() {
				content["repo/"+file.name] = file.content
			}
			archive := charReadArchive(t, out)
			if !slices.Equal(archive.names(), tc.names) {
				t.Fatalf("entries:\n got: %q\nwant: %q", archive.names(), tc.names)
			}
			wantFiles := make([]charFile, 0, len(tc.names))
			wantStreamLen := 2 * 512 // the end of a tar stream: two zero blocks
			for i, name := range tc.names {
				entry := archive.entries[i]
				if string(entry.data) != content[name] {
					t.Fatalf("content of %s:\n got: %q\nwant: %q", name, entry.data, content[name])
				}
				// Sub-second precision does not reach the tar header.
				wantHeader := charPlainHeaderLine(name, len(content[name]), "2026-03-04T08:06:07Z")
				if got := charHeaderLine(entry.header); got != wantHeader {
					t.Fatalf("tar header:\n got: %s\nwant: %s", got, wantHeader)
				}
				wantFiles = append(wantFiles, charFile{name: name, content: content[name]})
				wantStreamLen += 512 + (len(content[name])+511)/512*512
			}

			// The tar stream as a whole: one 512-byte header per entry, the
			// content padded to 512 bytes, the end marker, nothing else.
			if len(archive.stream) != wantStreamLen {
				t.Fatalf("tar stream has %d bytes, want %d", len(archive.stream), wantStreamLen)
			}
			if !bytes.Equal(archive.stream, charTarStream(t, charModTime, wantFiles)) {
				t.Fatal("the tar stream differs from plain regular entries written in the same order")
			}

			// The gzip framing: one member, deflate, no name, comment, extra
			// field or time, operating system "unknown".
			if !bytes.Equal(archive.raw[:10], []byte{0x1f, 0x8b, 0x08, 0, 0, 0, 0, 0, 0, 0xff}) {
				t.Fatalf("gzip header = % x", archive.raw[:10])
			}
			gz := archive.gzipHeader
			if gz.Name != "" || gz.Comment != "" || len(gz.Extra) != 0 || !gz.ModTime.IsZero() || gz.OS != 255 {
				t.Fatalf("gzip header fields = %+v", gz)
			}

			// backup.json describes the bytes that were archived.
			var manifest dr.BackupManifest
			if err := json.Unmarshal(archive.data(t, "backup.json"), &manifest); err != nil {
				t.Fatalf("parse backup.json: %v", err)
			}
			if manifest.SourceRepoPath != repoDir {
				t.Fatalf("source_repo_path = %q, want %q", manifest.SourceRepoPath, repoDir)
			}
			for i, file := range manifest.Files {
				data := archive.entries[i].data
				if file.Name != tc.names[i] || file.Size != int64(len(data)) || file.SHA256 != backupDigest(data) {
					t.Fatalf("files[%d] = %+v does not describe entry %s", i, file, tc.names[i])
				}
			}

			// The ports: the sidecar is snapshotted before the repository is
			// bundled, both into a private staging directory next to the
			// output that is gone when Backup returns; nothing is written
			// in the temporary directory. The bundler is bound to the
			// repository by whoever builds it, so it is told only where to
			// write.
			wantCalls := []string{"bundle"}
			if tc.sidecar {
				wantCalls = []string{"snapshot", "bundle"}
			}
			if !slices.Equal(calls, wantCalls) {
				t.Fatalf("port calls = %q, want %q", calls, wantCalls)
			}
			stagingDir := filepath.Dir(bundler.bundlePath)
			charAssertStagingDir(t, stagingDir, outDir, "ledgerdb-backup-")
			if filepath.Base(bundler.bundlePath) != "repo.bundle" {
				t.Fatalf("bundler got bundle %q", bundler.bundlePath)
			}
			if tc.sidecar && (snapshotter.srcPath != sidecarPath || snapshotter.dstPath != filepath.Join(stagingDir, "sidecar.db")) {
				t.Fatalf("snapshotter got source %q and destination %q", snapshotter.srcPath, snapshotter.dstPath)
			}
			if runtime.GOOS != "windows" {
				if bundler.stagingPerm != 0o700 {
					t.Fatalf("staging directory mode = %04o, want 0700", bundler.stagingPerm)
				}
				// The archive keeps the mode of the temporary file it was
				// written to: private to the user.
				info, err := os.Stat(out)
				if err != nil {
					t.Fatal(err)
				}
				if info.Mode().Perm() != 0o600 {
					t.Fatalf("archive mode = %04o, want 0600", info.Mode().Perm())
				}
			}
			charAssertDir(t, outDir, "backup.tar.gz")
			charAssertDir(t, tmp)
		})
	}
}

// TestCharBackupDefaultNameAndTimes pins where an archive goes when no output
// path is given (ledgerdb-backup-<UTC time>.tar.gz in the working directory),
// that a relative output path is resolved against the working directory, and
// how the single reading of the clock is written: created_at with full
// precision in UTC, the file name truncated to the second, the tar
// modification time rounded to the nearest second. A second reading, or a
// different rounding in the adapter, changes the bytes of the archive. The
// repository is bound by its absolute path, the one a driver resolves a
// relative --repo to (internal/cli pins that resolution); backup.json
// records it as it is bound.
func TestCharBackupDefaultNameAndTimes(t *testing.T) {
	workDir := t.TempDir()
	t.Chdir(workDir)
	charIsolateTemp(t)
	cwd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	repoPath := filepath.Join(cwd, "ledger")
	charWriteFile(t, filepath.Join(repoPath, "db.yaml"), "version: 2\n")

	// 21:59:59.5 UTC: the file name says 215959, the tar header 22:00:00.
	clock := &charTickingClock{now: time.Date(2026, 3, 4, 23, 59, 59, 500_000_000, time.FixedZone("EET", 2*60*60))}
	wantCreatedAt := time.Date(2026, 3, 4, 21, 59, 59, 500_000_000, time.UTC)
	bundler := &charBundler{payload: []byte(charBundlePayload)}
	result, err := newBackupService(repoPath, bundler, nil, clock).Backup(context.Background(), dr.BackupOptions{OutputPath: " \t"})
	if err != nil {
		t.Fatalf("backup: %v", err)
	}
	wantOut := filepath.Join(cwd, "ledgerdb-backup-20260304T215959Z.tar.gz")
	if result.OutputPath != wantOut {
		t.Fatalf("output path = %q, want %q", result.OutputPath, wantOut)
	}
	if !result.CreatedAt.Equal(wantCreatedAt) || result.CreatedAt.Location() != time.UTC {
		t.Fatalf("created at = %v, want %v in UTC", result.CreatedAt, wantCreatedAt)
	}
	if bundler.calls != 1 {
		t.Fatalf("bundle calls = %d, want 1", bundler.calls)
	}

	archive := charReadArchive(t, wantOut)
	var manifest map[string]any
	if err := json.Unmarshal(archive.data(t, "backup.json"), &manifest); err != nil {
		t.Fatal(err)
	}
	if manifest["created_at"] != "2026-03-04T21:59:59.5Z" {
		t.Fatalf("created_at = %v, want 2026-03-04T21:59:59.5Z", manifest["created_at"])
	}
	if manifest["source_repo_path"] != repoPath {
		t.Fatalf("source_repo_path = %v, want the bound path %q", manifest["source_repo_path"], repoPath)
	}
	for _, entry := range archive.entries {
		want := charPlainHeaderLine(entry.header.Name, len(entry.data), "2026-03-04T22:00:00Z")
		if got := charHeaderLine(entry.header); got != want {
			t.Fatalf("tar header:\n got: %s\nwant: %s", got, want)
		}
	}

	// A relative output path, with blanks around it, in directories that do
	// not exist yet.
	result, err = newBackupService(repoPath, bundler, nil, clock).Backup(context.Background(),
		dr.BackupOptions{OutputPath: "  " + filepath.Join("out", "nested", "b.tgz") + "  "})
	if err != nil {
		t.Fatalf("backup: %v", err)
	}
	wantOut = filepath.Join(cwd, "out", "nested", "b.tgz")
	if result.OutputPath != wantOut {
		t.Fatalf("output path = %q, want %q", result.OutputPath, wantOut)
	}
	if !slices.Equal(charReadArchive(t, wantOut).names(), []string{"repo.bundle", "repo/db.yaml", "backup.json"}) {
		t.Fatalf("unexpected entries in %s", wantOut)
	}
	if runtime.GOOS != "windows" {
		for _, dir := range []string{filepath.Join(cwd, "out"), filepath.Join(cwd, "out", "nested")} {
			info, err := os.Stat(dir)
			if err != nil {
				t.Fatal(err)
			}
			// 0755 before the umask of the process.
			if perm := info.Mode().Perm(); perm&^0o755 != 0 || perm&0o700 != 0o700 {
				t.Fatalf("output directory %s has mode %04o, want 0755 less the umask", dir, perm)
			}
		}
	}
}

// TestCharBackupReplacesPreviousArchiveByRename pins that a new archive takes
// the place of a previous one at the same path as a new file: the old file is
// never opened for writing, so a hard link to it still reads the old bytes.
// This is the visible half of "temporary file, fsync, rename"; an adapter that
// truncated and rewrote the destination would pass every content check and
// still lose the previous backup on a failure.
func TestCharBackupReplacesPreviousArchiveByRename(t *testing.T) {
	charIsolateTemp(t)
	outDir := t.TempDir()
	out := filepath.Join(outDir, "backup.tar.gz")
	charWriteFile(t, out, "previous archive")
	link := filepath.Join(outDir, "previous.link")
	if err := os.Link(out, link); err != nil {
		t.Skipf("hard links are not available in %s: %v", outDir, err)
	}

	svc := newBackupService(charWriteRepo(t), &charBundler{payload: []byte(charBundlePayload)}, nil, fakeClock{now: charClockTime})
	if _, err := svc.Backup(context.Background(), dr.BackupOptions{OutputPath: out}); err != nil {
		t.Fatalf("backup: %v", err)
	}

	previous, err := os.ReadFile(link)
	if err != nil || string(previous) != "previous archive" {
		t.Fatalf("the previous archive was modified: %q %v", previous, err)
	}
	linkInfo, err := os.Stat(link)
	if err != nil {
		t.Fatal(err)
	}
	outInfo, err := os.Stat(out)
	if err != nil {
		t.Fatal(err)
	}
	if os.SameFile(linkInfo, outInfo) {
		t.Fatal("the archive was rewritten in place instead of renamed over the previous one")
	}
	if got := charReadArchive(t, out).names(); got[0] != "repo.bundle" || got[len(got)-1] != "backup.json" {
		t.Fatalf("the new archive is not in place: %q", got)
	}
	charAssertDir(t, outDir, "backup.tar.gz", "previous.link")
}

// TestCharBackupSidecarEntryName pins the archive name of the sidecar
// snapshot: sidecar/<base name of the path given>, or sidecar/index.db when
// the base name is not a safe single path element. It also pins that the
// snapshotter receives the path with surrounding blanks removed and not made
// absolute. The name is a rule of the use case, which the adapter applies.
func TestCharBackupSidecarEntryName(t *testing.T) {
	type sidecarCase struct {
		name        string
		sidecarPath string
		wantSource  string
		wantEntry   string
	}
	cases := []sidecarCase{
		{"file in a directory", filepath.Join("data", "ledger", "index.db"), filepath.Join("data", "ledger", "index.db"), "sidecar/index.db"},
		{"another base name", "custom.sqlite3", "custom.sqlite3", "sidecar/custom.sqlite3"},
		{"blanks around the path", "  spaced.db\t", "spaced.db", "sidecar/spaced.db"},
		{"blank inside the name", filepath.Join("data", "my index.db"), filepath.Join("data", "my index.db"), "sidecar/my index.db"},
		{"trailing separator", "dir" + string(filepath.Separator), "dir" + string(filepath.Separator), "sidecar/dir"},
		{"parent directory", "..", "..", "sidecar/index.db"},
		{"current directory", ".", ".", "sidecar/index.db"},
		{"root", string(filepath.Separator), string(filepath.Separator), "sidecar/index.db"},
	}
	if runtime.GOOS != "windows" {
		// A backslash is a separator on Windows and part of the name elsewhere.
		cases = append(cases, sidecarCase{"backslash in the name", `odd\name.db`, `odd\name.db`, "sidecar/index.db"})
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			charIsolateTemp(t)
			out := filepath.Join(t.TempDir(), "b.tgz")
			snapshotter := &charSnapshotter{payload: []byte(charSidecarPayload)}
			svc := newBackupService(t.TempDir(), &charBundler{payload: []byte(charBundlePayload)}, snapshotter, fakeClock{now: charClockTime})
			_, err := svc.Backup(context.Background(), dr.BackupOptions{OutputPath: out, IncludeSidecar: true, SidecarPath: tc.sidecarPath})
			if err != nil {
				t.Fatalf("backup: %v", err)
			}
			if snapshotter.srcPath != tc.wantSource {
				t.Fatalf("snapshot source = %q, want %q", snapshotter.srcPath, tc.wantSource)
			}
			archive := charReadArchive(t, out)
			if want := []string{"repo.bundle", tc.wantEntry, "backup.json"}; !slices.Equal(archive.names(), want) {
				t.Fatalf("entries = %q, want %q", archive.names(), want)
			}
			if string(archive.data(t, tc.wantEntry)) != charSidecarPayload {
				t.Fatalf("%s does not hold the snapshot", tc.wantEntry)
			}
		})
	}
}

// TestCharBackupSidecarOptions pins when the sidecar port is used: only with
// IncludeSidecar (a path alone does nothing and no snapshotter is needed), and
// through SidecarSnapshotFunc with the arguments and the error passed on
// unchanged. The CLI wires the SQLite snapshot through that adapter type.
func TestCharBackupSidecarOptions(t *testing.T) {
	t.Run("a path without the flag is ignored", func(t *testing.T) {
		charIsolateTemp(t)
		out := filepath.Join(t.TempDir(), "b.tgz")
		snapshotter := &charSnapshotter{payload: []byte(charSidecarPayload)}
		svc := newBackupService(t.TempDir(), &charBundler{payload: []byte(charBundlePayload)}, snapshotter, fakeClock{now: charClockTime})
		result, err := svc.Backup(context.Background(), dr.BackupOptions{OutputPath: out, SidecarPath: "index.db"})
		if err != nil {
			t.Fatalf("backup: %v", err)
		}
		if snapshotter.calls != 0 || result.IncludesSidecar || result.Files != 1 {
			t.Fatalf("snapshot calls = %d, result = %+v", snapshotter.calls, result)
		}
		archive := charReadArchive(t, out)
		if want := []string{"repo.bundle", "backup.json"}; !slices.Equal(archive.names(), want) {
			t.Fatalf("entries = %q, want %q", archive.names(), want)
		}
		if !bytes.Contains(archive.data(t, "backup.json"), []byte(`"includes_sidecar": false`)) {
			t.Fatalf("backup.json = %s", archive.data(t, "backup.json"))
		}
	})

	t.Run("no snapshotter is needed without the flag", func(t *testing.T) {
		charIsolateTemp(t)
		out := filepath.Join(t.TempDir(), "b.tgz")
		svc := newBackupService(t.TempDir(), &charBundler{payload: []byte(charBundlePayload)}, nil, fakeClock{now: charClockTime})
		if _, err := svc.Backup(context.Background(), dr.BackupOptions{OutputPath: out, SidecarPath: "index.db"}); err != nil {
			t.Fatalf("backup: %v", err)
		}
	})

	t.Run("SidecarSnapshotFunc passes its arguments and its error on", func(t *testing.T) {
		charIsolateTemp(t)
		type ctxKey struct{}
		ctx := context.WithValue(context.Background(), ctxKey{}, "marker")
		var gotCtx context.Context
		var gotSrc, gotDst string
		snapshot := dr.SidecarSnapshotFunc(func(ctx context.Context, srcPath, dstPath string) error {
			gotCtx, gotSrc, gotDst = ctx, srcPath, dstPath
			return os.WriteFile(dstPath, []byte(charSidecarPayload), 0o644)
		})
		out := filepath.Join(t.TempDir(), "b.tgz")
		bundler := &charBundler{payload: []byte(charBundlePayload)}
		svc := newBackupService(t.TempDir(), bundler, snapshot, fakeClock{now: charClockTime})
		if _, err := svc.Backup(ctx, dr.BackupOptions{OutputPath: out, IncludeSidecar: true, SidecarPath: "index.db"}); err != nil {
			t.Fatalf("backup: %v", err)
		}
		if gotCtx.Value(ctxKey{}) != "marker" || gotSrc != "index.db" || gotDst != filepath.Join(filepath.Dir(bundler.bundlePath), "sidecar.db") {
			t.Fatalf("function got source %q and destination %q", gotSrc, gotDst)
		}

		locked := errors.New("database is locked")
		failing := dr.SidecarSnapshotFunc(func(context.Context, string, string) error { return locked })
		if err := failing.SnapshotTo(ctx, "a", "b"); err != locked {
			t.Fatalf("SnapshotTo returned %v, want the error of the function", err)
		}
	})
}

// TestCharBackupValidationErrors pins the errors of a request that cannot
// start, their order (the bound repository path, then sidecar path, then
// snapshotter) and that nothing is touched: no port is called, no staging
// directory, no output directory and no file is created.
func TestCharBackupValidationErrors(t *testing.T) {
	cases := []struct {
		name          string
		repoPath      string
		noSnapshotter bool
		opts          dr.BackupOptions
		want          string
		is            []error
	}{
		{name: "empty repository path", repoPath: "", want: "repo path is required", is: []error{domain.ErrRepoPathRequired}},
		{
			name: "blank repository path comes before the sidecar checks", repoPath: " \t", noSnapshotter: true,
			opts: dr.BackupOptions{IncludeSidecar: true},
			want: "repo path is required", is: []error{domain.ErrRepoPathRequired},
		},
		{
			name: "sidecar without its path", repoPath: "repo",
			opts: dr.BackupOptions{IncludeSidecar: true},
			want: "including the sidecar requires its path (--sidecar-path)", is: []error{dr.ErrSidecarPathRequired},
		},
		{
			name: "blank sidecar path comes before the missing snapshotter", repoPath: "repo", noSnapshotter: true,
			opts: dr.BackupOptions{IncludeSidecar: true, SidecarPath: " \t "},
			want: "including the sidecar requires its path (--sidecar-path)", is: []error{dr.ErrSidecarPathRequired},
		},
		{
			name: "sidecar without a snapshotter", repoPath: "repo", noSnapshotter: true,
			opts: dr.BackupOptions{IncludeSidecar: true, SidecarPath: "index.db"},
			want: "sidecar snapshotter not configured",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tmp := charIsolateTemp(t)
			outDir := t.TempDir()
			repoPath := tc.repoPath
			if repoPath == "repo" {
				repoPath = charWriteRepo(t)
			}
			bundler := &charBundler{payload: []byte(charBundlePayload)}
			snapshotter := &charSnapshotter{payload: []byte(charSidecarPayload)}
			svc := newBackupService(repoPath, bundler, snapshotter, fakeClock{now: charClockTime})
			if tc.noSnapshotter {
				svc = newBackupService(repoPath, bundler, nil, fakeClock{now: charClockTime})
			}
			tc.opts.OutputPath = filepath.Join(outDir, "new", "backup.tar.gz")

			result, err := svc.Backup(context.Background(), tc.opts)
			charAssertErr(t, err, tc.want, tc.is...)
			if result != (dr.BackupResult{}) {
				t.Fatalf("a failed backup returned %+v", result)
			}
			if bundler.calls != 0 || snapshotter.calls != 0 {
				t.Fatalf("ports were called: bundle %d, snapshot %d", bundler.calls, snapshotter.calls)
			}
			charAssertDir(t, outDir)
			charAssertDir(t, tmp)
		})
	}
}

// charFailedBackup runs a backup that must fail over a previous archive and
// checks what every failure guarantees: the zero result, the previous archive
// untouched, no temporary file next to it and no staging directory left.
// build makes the service, bound to the repository directory of the case,
// from that directory and the output directory; the error is returned for
// the caller to check. It isolates the temporary directory
// (charIsolateTemp), so the test must not be parallel.
//
// Time: O(1), plus the backup of the fixed repository | Space: O(1).
func charFailedBackup(t *testing.T, ctx context.Context, opts dr.BackupOptions, build func(repoDir, outDir string) *dr.BackupService) error {
	t.Helper()
	tmp := charIsolateTemp(t)
	repoDir := charWriteRepo(t)
	outDir := t.TempDir()
	out := filepath.Join(outDir, "backup.tar.gz")
	charWriteFile(t, out, "previous archive")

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
	charAssertDir(t, outDir, "backup.tar.gz")
	charAssertDir(t, tmp)
	return err
}

// TestCharBackupPortFailures pins what a failing port does to a backup: the
// exact error (the bundler's own error unwrapped, the snapshotter's behind
// "snapshot sidecar: "), that a bundle the port did not produce as a regular
// file fails the backup, that a canceled context stops the copy, and that in
// every case the previous archive survives with nothing left beside it. With
// the archive behind a port since S2 these are the guarantees of the use case.
func TestCharBackupPortFailures(t *testing.T) {
	clock := fakeClock{now: charClockTime}

	t.Run("bundler fails", func(t *testing.T) {
		bundleErr := errors.New("git bundle: exit status 128")
		snapshotter := &charSnapshotter{payload: []byte(charSidecarPayload)}
		err := charFailedBackup(t, context.Background(), dr.BackupOptions{IncludeSidecar: true, SidecarPath: "index.db"}, func(repoDir, _ string) *dr.BackupService {
			return newBackupService(repoDir, &charBundler{err: bundleErr}, snapshotter, clock)
		})
		if err != bundleErr {
			t.Fatalf("error = %v, want the bundler's error itself", err)
		}
		charAssertErr(t, err, "git bundle: exit status 128", bundleErr)
		if snapshotter.calls != 1 {
			t.Fatalf("snapshot calls = %d, want 1 (the sidecar is staged first)", snapshotter.calls)
		}
	})

	t.Run("sidecar snapshot fails", func(t *testing.T) {
		snapshotErr := errors.New("database is locked")
		bundler := &charBundler{payload: []byte(charBundlePayload)}
		err := charFailedBackup(t, context.Background(), dr.BackupOptions{IncludeSidecar: true, SidecarPath: "index.db"}, func(repoDir, _ string) *dr.BackupService {
			return newBackupService(repoDir, bundler, &charSnapshotter{err: snapshotErr}, clock)
		})
		charAssertErr(t, err, "snapshot sidecar: database is locked", snapshotErr)
		if bundler.calls != 0 {
			t.Fatalf("bundle calls = %d, want 0 after a failed snapshot", bundler.calls)
		}
	})

	t.Run("bundler reports success without a bundle", func(t *testing.T) {
		bundler := &charBundler{stage: func(string) error { return nil }}
		err := charFailedBackup(t, context.Background(), dr.BackupOptions{}, func(repoDir, _ string) *dr.BackupService {
			return newBackupService(repoDir, bundler, nil, clock)
		})
		var pathErr *fs.PathError
		if !errors.As(err, &pathErr) || pathErr.Op != "open" || pathErr.Path != bundler.bundlePath {
			t.Fatalf("error = %v, want an open error of %s", err, bundler.bundlePath)
		}
		// The path shows twice: once from this package, once from the os.
		charAssertErr(t, err, "open "+bundler.bundlePath+": "+pathErr.Error(), fs.ErrNotExist)
	})

	t.Run("bundle is not a regular file", func(t *testing.T) {
		bundler := &charBundler{stage: func(bundlePath string) error { return os.Mkdir(bundlePath, 0o755) }}
		err := charFailedBackup(t, context.Background(), dr.BackupOptions{}, func(repoDir, _ string) *dr.BackupService {
			return newBackupService(repoDir, bundler, nil, clock)
		})
		charAssertErr(t, err, "cannot archive "+bundler.bundlePath+": not a regular file")
	})

	t.Run("context is canceled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		err := charFailedBackup(t, ctx, dr.BackupOptions{}, func(repoDir, _ string) *dr.BackupService {
			return newBackupService(repoDir, &charBundler{payload: []byte(charBundlePayload)}, nil, clock)
		})
		// The fakes ignore the context: the copy into the archive stops.
		charAssertErr(t, err, "archive repo.bundle: context canceled", context.Canceled)
	})
}

// TestCharBackupOutputPathFailures pins the errors of an output path that
// cannot receive the archive, without any injected seam: a destination that
// is a directory (the rename fails, and its error names the temporary file,
// which shows where and how that file is named), a parent that is a file and
// a directory that cannot be written; and what a missing temporary directory
// does: nothing to a backup that stages next to its output, and the error it
// always was to one that has no other place to stage. The repository is
// bundled before the output path is touched, so each of the first three is
// found only after the costly step; the order is pinned as it is.
func TestCharBackupOutputPathFailures(t *testing.T) {
	clock := fakeClock{now: charClockTime}

	t.Run("destination is a directory", func(t *testing.T) {
		tmp := charIsolateTemp(t)
		outDir := t.TempDir()
		out := filepath.Join(outDir, "taken")
		if err := os.Mkdir(out, 0o755); err != nil {
			t.Fatal(err)
		}
		_, err := newBackupService(charWriteRepo(t), &charBundler{payload: []byte(charBundlePayload)}, nil, clock).
			Backup(context.Background(), dr.BackupOptions{OutputPath: out})
		var linkErr *os.LinkError
		if !errors.As(err, &linkErr) || linkErr.Op != "rename" || linkErr.New != out {
			t.Fatalf("error = %v, want a rename error onto %s", err, out)
		}
		if filepath.Dir(linkErr.Old) != outDir || !regexp.MustCompile(`^taken\.[0-9]+\.tmp$`).MatchString(filepath.Base(linkErr.Old)) {
			t.Fatalf("temporary file was %s, want %s", linkErr.Old, filepath.Join(outDir, "taken.<digits>.tmp"))
		}
		if want := "move backup archive into place: " + linkErr.Error(); err.Error() != want {
			t.Fatalf("error text:\n got: %s\nwant: %s", err.Error(), want)
		}
		if errors.Is(err, dr.ErrInvalidBackup) {
			t.Fatalf("%v must not be an invalid backup error", err)
		}
		charAssertDir(t, outDir, "taken")
		charAssertDir(t, tmp)
	})

	t.Run("parent of the destination is a file", func(t *testing.T) {
		tmp := charIsolateTemp(t)
		outDir := t.TempDir()
		parent := filepath.Join(outDir, "file")
		charWriteFile(t, parent, "not a directory")
		bundler := &charBundler{payload: []byte(charBundlePayload)}
		_, err := newBackupService(charWriteRepo(t), bundler, nil, clock).
			Backup(context.Background(), dr.BackupOptions{OutputPath: filepath.Join(parent, "backup.tar.gz")})
		var pathErr *fs.PathError
		if !errors.As(err, &pathErr) || pathErr.Op != "mkdir" || pathErr.Path != parent {
			t.Fatalf("error = %v, want a mkdir error of %s", err, parent)
		}
		if want := "create output directory: " + pathErr.Error(); err.Error() != want {
			t.Fatalf("error text:\n got: %s\nwant: %s", err.Error(), want)
		}
		if bundler.calls != 1 {
			t.Fatalf("bundle calls = %d, want 1: the output path is checked after bundling", bundler.calls)
		}
		charAssertDir(t, outDir, "file")
		charAssertDir(t, tmp)
	})

	t.Run("destination directory is read-only", func(t *testing.T) {
		if runtime.GOOS == "windows" {
			t.Skip("a read-only directory does not refuse new files on Windows")
		}
		if os.Geteuid() == 0 {
			t.Skip("root ignores directory permissions")
		}
		tmp := charIsolateTemp(t)
		outDir := t.TempDir()
		if err := os.Chmod(outDir, 0o555); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(outDir, 0o755) })
		_, err := newBackupService(charWriteRepo(t), &charBundler{payload: []byte(charBundlePayload)}, nil, clock).
			Backup(context.Background(), dr.BackupOptions{OutputPath: filepath.Join(outDir, "b.tgz")})
		var pathErr *fs.PathError
		if !errors.As(err, &pathErr) || pathErr.Op != "open" || filepath.Dir(pathErr.Path) != outDir ||
			!regexp.MustCompile(`^b\.tgz\.[0-9]+\.tmp$`).MatchString(filepath.Base(pathErr.Path)) {
			t.Fatalf("error = %v, want an open error of %s", err, filepath.Join(outDir, "b.tgz.<digits>.tmp"))
		}
		charAssertErr(t, err, "create backup temp file: "+pathErr.Error(), fs.ErrPermission)
		charAssertDir(t, outDir)
		charAssertDir(t, tmp)
	})

	t.Run("temporary directory is missing", func(t *testing.T) {
		missing := filepath.Join(t.TempDir(), "missing")
		outDir := t.TempDir()
		for _, key := range []string{"TMPDIR", "TMP", "TEMP"} {
			t.Setenv(key, missing)
		}
		bundler := &charBundler{payload: []byte(charBundlePayload)}
		out := filepath.Join(outDir, "b.tgz")
		_, err := newBackupService(charWriteRepo(t), bundler, nil, clock).
			Backup(context.Background(), dr.BackupOptions{OutputPath: out})
		// The backup stages next to its output: it needs no temporary
		// directory, and used to fail here with "create staging dir: ...".
		if err != nil {
			t.Fatalf("backup without a temporary directory: %v", err)
		}
		charAssertStagingDir(t, filepath.Dir(bundler.bundlePath), outDir, "ledgerdb-backup-")
		if got := charReadArchive(t, out).names(); got[0] != "repo.bundle" || got[len(got)-1] != "backup.json" {
			t.Fatalf("the archive is not in place: %q", got)
		}
		charAssertDir(t, outDir, "b.tgz")
	})

	t.Run("no directory can take the staging directory", func(t *testing.T) {
		if runtime.GOOS == "windows" {
			t.Skip("a read-only directory does not refuse new directories on Windows")
		}
		if os.Geteuid() == 0 {
			t.Skip("root ignores directory permissions")
		}
		missing := filepath.Join(t.TempDir(), "missing")
		outDir := t.TempDir()
		for _, key := range []string{"TMPDIR", "TMP", "TEMP"} {
			t.Setenv(key, missing)
		}
		if err := os.Chmod(outDir, 0o555); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(outDir, 0o755) })
		bundler := &charBundler{payload: []byte(charBundlePayload)}
		_, err := newBackupService(charWriteRepo(t), bundler, nil, clock).
			Backup(context.Background(), dr.BackupOptions{OutputPath: filepath.Join(outDir, "b.tgz")})
		// The error is that of the temporary directory, the last place
		// tried: os.MkdirTemp reports the missing parent, not the name it
		// tried.
		var pathErr *fs.PathError
		if !errors.As(err, &pathErr) || pathErr.Path != missing {
			t.Fatalf("error = %v, want an error about %s", err, missing)
		}
		charAssertErr(t, err, "create staging dir: "+pathErr.Error(), fs.ErrNotExist)
		if bundler.calls != 0 {
			t.Fatalf("bundle calls = %d, want 0 without a staging directory", bundler.calls)
		}
		charAssertDir(t, outDir)
	})
}

// TestCharBackupRepositoryFilesThatCannotBeArchived pins what the walk over
// db.yaml, collections/ and migrations/ does with anything but a regular
// file: a link to a regular file is archived by content under the name of the
// link, every other case fails the backup with the error pinned here instead
// of being left out. The walk is file handling, the adapter's since S2.
func TestCharBackupRepositoryFilesThatCannotBeArchived(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("creating symbolic links needs a privilege on Windows, and a backslash is a path separator there")
	}
	backup := func(t *testing.T, repoDir string) (charArchive, error) {
		t.Helper()
		tmp := charIsolateTemp(t)
		outDir := t.TempDir()
		out := filepath.Join(outDir, "b.tgz")
		svc := newBackupService(repoDir, &charBundler{payload: []byte(charBundlePayload)}, nil, fakeClock{now: charClockTime})
		_, err := svc.Backup(context.Background(), dr.BackupOptions{OutputPath: out})
		charAssertDir(t, tmp)
		if err != nil {
			charAssertDir(t, outDir)
			return charArchive{}, err
		}
		return charReadArchive(t, out), nil
	}

	t.Run("links to regular files are archived by content", func(t *testing.T) {
		repoDir := t.TempDir()
		shared := filepath.Join(t.TempDir(), "shared")
		charWriteFile(t, filepath.Join(shared, "db.yaml"), "version: 2\nname: linked\n")
		charWriteFile(t, filepath.Join(shared, "schema.json"), `{"type":"object"}`)
		if err := os.Symlink(filepath.Join(shared, "db.yaml"), filepath.Join(repoDir, "db.yaml")); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Join(repoDir, "collections", "users"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(filepath.Join(shared, "schema.json"), filepath.Join(repoDir, "collections", "users", "schema.json")); err != nil {
			t.Fatal(err)
		}
		archive, err := backup(t, repoDir)
		if err != nil {
			t.Fatalf("backup: %v", err)
		}
		if want := []string{"repo.bundle", "repo/db.yaml", "repo/collections/users/schema.json", "backup.json"}; !slices.Equal(archive.names(), want) {
			t.Fatalf("entries = %q, want %q", archive.names(), want)
		}
		if string(archive.data(t, "repo/db.yaml")) != "version: 2\nname: linked\n" || string(archive.data(t, "repo/collections/users/schema.json")) != `{"type":"object"}` {
			t.Fatal("the entries do not hold the content the links point to")
		}
		for _, entry := range archive.entries {
			if entry.header.Typeflag != tar.TypeReg || entry.header.Linkname != "" {
				t.Fatalf("%s was archived as type %q", entry.header.Name, entry.header.Typeflag)
			}
		}
	})

	t.Run("link to a directory", func(t *testing.T) {
		repoDir := t.TempDir()
		link := filepath.Join(repoDir, "collections", "linked")
		if err := os.MkdirAll(filepath.Dir(link), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(t.TempDir(), link); err != nil {
			t.Fatal(err)
		}
		_, err := backup(t, repoDir)
		charAssertErr(t, err, "collect collections: cannot archive "+link+": not a regular file")
	})

	t.Run("collections itself is a link to a directory", func(t *testing.T) {
		repoDir := t.TempDir()
		elsewhere := t.TempDir()
		charWriteFile(t, filepath.Join(elsewhere, "users", "schema.json"), `{"type":"object"}`)
		link := filepath.Join(repoDir, "collections")
		if err := os.Symlink(elsewhere, link); err != nil {
			t.Fatal(err)
		}
		_, err := backup(t, repoDir)
		charAssertErr(t, err, "collect collections: cannot archive "+link+": not a regular file")
	})

	t.Run("dangling link", func(t *testing.T) {
		repoDir := t.TempDir()
		link := filepath.Join(repoDir, "migrations", "0001_gone.json")
		if err := os.MkdirAll(filepath.Dir(link), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(filepath.Join(repoDir, "missing"), link); err != nil {
			t.Fatal(err)
		}
		_, err := backup(t, repoDir)
		var pathErr *fs.PathError
		if !errors.As(err, &pathErr) || pathErr.Op != "stat" || pathErr.Path != link {
			t.Fatalf("error = %v, want a stat error of %s", err, link)
		}
		charAssertErr(t, err, "collect migrations: stat "+link+": "+pathErr.Error(), fs.ErrNotExist)
	})

	t.Run("directory that cannot be read", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("root ignores directory permissions")
		}
		repoDir := t.TempDir()
		locked := filepath.Join(repoDir, "collections", "locked")
		charWriteFile(t, filepath.Join(locked, "schema.json"), "{}")
		if err := os.Chmod(locked, 0o000); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(locked, 0o755) })
		_, err := backup(t, repoDir)
		var pathErr *fs.PathError
		if !errors.As(err, &pathErr) || pathErr.Op != "open" || pathErr.Path != locked {
			t.Fatalf("error = %v, want an open error of %s", err, locked)
		}
		charAssertErr(t, err, "collect collections: "+pathErr.Error(), fs.ErrPermission)
	})

	t.Run("name restore would refuse", func(t *testing.T) {
		repoDir := t.TempDir()
		odd := filepath.Join(repoDir, "collections", "users", `odd\name.json`)
		charWriteFile(t, odd, "{}")
		_, err := backup(t, repoDir)
		charAssertErr(t, err, "collect collections: cannot archive "+odd+`: unsafe entry name "repo/collections/users/odd\\name.json"`)
	})

	t.Run("repository path is a file", func(t *testing.T) {
		repoFile := filepath.Join(t.TempDir(), "repo")
		charWriteFile(t, repoFile, "not a directory")
		_, err := backup(t, repoFile)
		manifest := filepath.Join(repoFile, "db.yaml")
		var pathErr *fs.PathError
		if !errors.As(err, &pathErr) || pathErr.Op != "lstat" || pathErr.Path != manifest {
			t.Fatalf("error = %v, want an lstat error of %s", err, manifest)
		}
		charAssertErr(t, err, "stat "+manifest+": "+pathErr.Error())
	})
}

// TestCharBackupOfDirectoryNamedDbYaml pins a surprising pair: a directory
// called db.yaml is walked like collections/, so its files are archived as
// repo/db.yaml/<file>, and restore then refuses the archive the same release
// wrote, because only the file repo/db.yaml is restorable. It looks like a
// bug (backup is meant never to write what restore refuses) and is pinned as
// it is; see Files.RepoFiles in internal/infra/backupfile and
// isRestorableRepoFile in archive.go.
func TestCharBackupOfDirectoryNamedDbYaml(t *testing.T) {
	tmp := charIsolateTemp(t)
	repoDir := t.TempDir()
	charWriteFile(t, filepath.Join(repoDir, "db.yaml", "nested.txt"), "inside a directory")
	out := filepath.Join(t.TempDir(), "b.tgz")
	svc := newBackupService(repoDir, &charBundler{payload: []byte(charBundlePayload)}, nil, fakeClock{now: charClockTime})
	result, err := svc.Backup(context.Background(), dr.BackupOptions{OutputPath: out})
	if err != nil {
		t.Fatalf("backup: %v", err)
	}
	if want := []string{"repo.bundle", "repo/db.yaml/nested.txt", "backup.json"}; !slices.Equal(charReadArchive(t, out).names(), want) || result.Files != 2 {
		t.Fatalf("entries = %q (%d files), want %q", charReadArchive(t, out).names(), result.Files, want)
	}

	restorer := &fakeRestorer{}
	target := filepath.Join(t.TempDir(), "restored")
	_, err = newRestoreService(restorer, &fakeVerifier{}, fakeClock{now: charClockTime}).
		Restore(context.Background(), dr.RestoreOptions{InputPath: out, TargetPath: target})
	charAssertErr(t, err, `invalid backup archive: entry "repo/db.yaml/nested.txt" is not a restorable repository file`, dr.ErrInvalidBackup)
	if restorer.called {
		t.Fatal("nothing may be restored from a refused archive")
	}
	charAssertDir(t, tmp)
	// Neither the target nor the directory the archive was staged in, next
	// to it, is left.
	charAssertDir(t, filepath.Dir(target))
}

// TestCharBackupLongAndNonASCIINames pins that names the classic tar header
// cannot hold (a base name over 100 bytes, a name outside ASCII) are written
// with a PAX path record, read back complete, and restored. Collection names
// may be any Unicode text up to 128 bytes, so an adapter that forced one tar
// format would fail or mangle such repositories.
func TestCharBackupLongAndNonASCIINames(t *testing.T) {
	tmp := charIsolateTemp(t)
	repoDir := t.TempDir()
	long := "migrations/" + strings.Repeat("m", 110) + ".json"
	unicode := "collections/数据/schema.json"
	charWriteFile(t, filepath.Join(repoDir, filepath.FromSlash(long)), `{"collection":"数据"}`)
	charWriteFile(t, filepath.Join(repoDir, filepath.FromSlash(unicode)), `{"type":"object"}`)

	out := filepath.Join(t.TempDir(), "b.tgz")
	svc := newBackupService(repoDir, &charBundler{payload: []byte(charBundlePayload)}, nil, fakeClock{now: charClockTime})
	if _, err := svc.Backup(context.Background(), dr.BackupOptions{OutputPath: out}); err != nil {
		t.Fatalf("backup: %v", err)
	}
	archive := charReadArchive(t, out)
	if want := []string{"repo.bundle", "repo/" + unicode, "repo/" + long, "backup.json"}; !slices.Equal(archive.names(), want) {
		t.Fatalf("entries = %q, want %q", archive.names(), want)
	}
	for _, entry := range archive.entries {
		name := entry.header.Name
		want := charPlainHeaderLine(name, len(entry.data), "2026-03-04T08:06:07Z")
		if name == "repo/"+unicode || name == "repo/"+long {
			want = strings.Replace(want, "format=USTAR pax=map[]", "format=PAX pax=map[path:"+name+"]", 1)
		}
		if got := charHeaderLine(entry.header); got != want {
			t.Fatalf("tar header:\n got: %s\nwant: %s", got, want)
		}
	}

	target := filepath.Join(t.TempDir(), "restored")
	result, err := newRestoreService(&fakeRestorer{}, &fakeVerifier{}, fakeClock{now: charClockTime}).
		Restore(context.Background(), dr.RestoreOptions{InputPath: out, TargetPath: target})
	if err != nil {
		t.Fatalf("restore: %v", err)
	}
	if want := []string{unicode, long}; !slices.Equal(result.RestoredFiles, want) {
		t.Fatalf("restored files = %q, want %q", result.RestoredFiles, want)
	}
	for name, content := range map[string]string{long: `{"collection":"数据"}`, unicode: `{"type":"object"}`} {
		data, err := os.ReadFile(filepath.Join(target, filepath.FromSlash(name)))
		if err != nil || string(data) != content {
			t.Fatalf("%s restored as %q (%v)", name, data, err)
		}
	}
	charAssertDir(t, tmp)
	// The restore staged next to its target, and left nothing there.
	charAssertDir(t, filepath.Dir(target), "restored")
}
