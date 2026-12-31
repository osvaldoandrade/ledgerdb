package backupfile

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/app/dr"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/backupfix"
)

// Tests of Files on its own, for the parts the moved use case tests do not
// drive: what Target reports and what the cleanup of a restore leaves there,
// what Extract does with each plan and which archives it refuses, what
// Install, Scratch and Publish do.

// testEntry is one entry of an archive a test writes.
type testEntry struct {
	name     string
	data     string
	typeflag byte // tar.TypeReg when zero
}

// writeTestArchive writes entries as a gzip-compressed tar at a new path and
// returns it; an entry that is not a regular file gets the link target
// "elsewhere" and no content. It fails the test on any write error.
//
// Time: O(n) | Space: O(n), where n is the total size of the entries (the
// archive is built in memory, then written).
func writeTestArchive(t *testing.T, entries ...testEntry) string {
	t.Helper()
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	for _, e := range entries {
		header := &tar.Header{Name: e.name, Mode: 0o644, Typeflag: e.typeflag, Linkname: "elsewhere"}
		if header.Typeflag == 0 {
			header.Typeflag, header.Size, header.Linkname = tar.TypeReg, int64(len(e.data)), ""
		}
		if err := tw.WriteHeader(header); err != nil {
			t.Fatal(err)
		}
		if _, err := tw.Write([]byte(e.data)); err != nil {
			t.Fatal(err)
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "archive.tgz")
	if err := os.WriteFile(path, buf.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

// digest returns the SHA-256 of data in hex, the form Extract reports for an
// entry it hashed.
//
// Time: O(n) | Space: O(n), where n is len(data) (it is copied to bytes).
func digest(data string) string {
	sum := sha256.Sum256([]byte(data))
	return hex.EncodeToString(sum[:])
}

// TestTargetStatesAndScratchCleanup pins the state Target reports for each
// kind of path and what is left there once a restore that worked next to it
// cleaned up: nothing at a path that was absent, an empty directory where
// one was, and everything that was there otherwise. A restore writes in the
// scratch directory Scratch makes near the target and removes that
// directory, so its cleanup cannot delete what was at the target, nor what
// another process put there meanwhile.
func TestTargetStatesAndScratchCleanup(t *testing.T) {
	base := t.TempDir()
	absent := filepath.Join(base, "absent")
	empty := filepath.Join(base, "empty")
	full := filepath.Join(base, "full")
	file := filepath.Join(base, "file")
	if err := os.Mkdir(empty, 0o755); err != nil {
		t.Fatal(err)
	}
	backupfix.WriteFile(t, filepath.Join(full, "keep"), "x")
	backupfix.WriteFile(t, file, "x")

	cases := []struct {
		path  string
		state dr.TargetState
		// scratchIn is the directory the scratch directory of a restore to
		// path is made in.
		scratchIn string
		// afterCleanup lists the entries of path after the cleanup; nil:
		// nothing is at path.
		afterCleanup []string
	}{
		{absent, dr.TargetAbsent, base, nil},
		{empty, dr.TargetEmpty, empty, []string{}},
		{full, dr.TargetNotEmpty, full, []string{"keep"}},
	}
	for _, tc := range cases {
		state, err := Files{}.Target(tc.path)
		if err != nil || state != tc.state {
			t.Fatalf("Target(%s) = %v, %v; want %v", tc.path, state, err, tc.state)
		}
		scratch, remove, err := Files{}.Scratch(tc.path, "ledgerdb-restore-")
		if err != nil || filepath.Dir(scratch) != tc.scratchIn {
			t.Fatalf("Scratch near %s = %s, %v; want a directory of %s", tc.path, scratch, err, tc.scratchIn)
		}
		backupfix.WriteFile(t, filepath.Join(scratch, "restored", "objects", "pack"), "x")
		remove()
		entries, err := os.ReadDir(tc.path)
		if tc.afterCleanup == nil {
			if !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("%s exists after the cleanup: %v", tc.path, err)
			}
			continue
		}
		names := []string{}
		for _, entry := range entries {
			names = append(names, entry.Name())
		}
		if err != nil || !reflect.DeepEqual(names, tc.afterCleanup) {
			t.Fatalf("after the cleanup %s holds %q (%v), want %q", tc.path, names, err, tc.afterCleanup)
		}
	}
	if names := backupfix.DirEntries(t, base); !reflect.DeepEqual(names, []string{"empty", "file", "full"}) {
		t.Fatalf("after the cleanups %s holds %q", base, names)
	}

	state, err := Files{}.Target(file)
	if err != nil || state != dr.TargetNotDir {
		t.Fatalf("Target(file) = %v, %v", state, err)
	}

	// A path that cannot be examined: below a file. Windows answers a stat
	// of it with "path not found", which reads as fs.ErrNotExist: there the
	// path is an absent target, and a restore to it must still leave the
	// file alone: nothing can be published below a file.
	below := filepath.Join(file, "child")
	state, err = Files{}.Target(below)
	if runtime.GOOS == "windows" {
		if err != nil || state != dr.TargetAbsent {
			t.Fatalf("Target below a file (Windows) = %v, %v; want an absent target", state, err)
		}
	} else {
		var pathErr *fs.PathError
		if !errors.As(err, &pathErr) || err.Error() != "stat target: "+pathErr.Error() || errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("Target below a file = %v", err)
		}
	}
	build := filepath.Join(base, "ledgerdb-restore-1", "restored")
	backupfix.WriteFile(t, filepath.Join(build, "HEAD"), "ref: refs/heads/main\n")
	if state, err := (Files{}).Publish(build, below); err == nil && state != dr.TargetNotDir && state != dr.TargetNotEmpty {
		t.Fatalf("Publish below a file = %v, %v; want it refused", state, err)
	}
	if data, err := os.ReadFile(file); err != nil || string(data) != "x" {
		t.Fatalf("a restore to a target below a file touched the file: %q %v", data, err)
	}
}

// TestTargetUnreadableDirectory pins the error of a directory that cannot be
// listed.
func TestTargetUnreadableDirectory(t *testing.T) {
	if runtime.GOOS == "windows" || os.Geteuid() == 0 {
		t.Skip("needs directory permissions that the user cannot bypass")
	}
	locked := filepath.Join(t.TempDir(), "locked")
	if err := os.Mkdir(locked, 0o000); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(locked, 0o755) })
	_, err := Files{}.Target(locked)
	var pathErr *fs.PathError
	if !errors.As(err, &pathErr) || err.Error() != "read target dir: "+pathErr.Error() || !errors.Is(err, fs.ErrPermission) {
		t.Fatalf("Target of an unreadable directory = %v", err)
	}
}

// TestExtractFollowsThePlan pins what Extract does with each plan: a staged
// entry is written to a new private file, a kept one is returned in memory
// without a hash, any other is only hashed; plan sees every entry in order,
// with the kind of the ones that are not regular files.
func TestExtractFollowsThePlan(t *testing.T) {
	archive := writeTestArchive(t,
		testEntry{name: "stage/me", data: "staged bytes"},
		testEntry{name: "keep.json", data: `{"k":1}`},
		testEntry{name: "hash/only", data: "hashed bytes"},
		testEntry{name: "empty", data: ""},
	)
	staging := t.TempDir()
	var seen []string
	plan := func(name, kind string) (dr.EntryPlan, error) {
		seen = append(seen, name+"|"+kind)
		switch name {
		case "stage/me":
			return dr.EntryPlan{Stage: filepath.Join(staging, "deep", "dir", "me")}, nil
		case "keep.json":
			return dr.EntryPlan{Keep: 100}, nil
		}
		return dr.EntryPlan{}, nil
	}
	got, err := Files{}.Extract(context.Background(), archive, plan)
	if err != nil {
		t.Fatalf("Extract: %v", err)
	}
	want := []dr.ExtractedEntry{
		{BackupFile: dr.BackupFile{Name: "stage/me", Size: 12, SHA256: digest("staged bytes")}},
		{BackupFile: dr.BackupFile{Name: "keep.json", Size: 7}, Data: []byte(`{"k":1}`)},
		{BackupFile: dr.BackupFile{Name: "hash/only", Size: 12, SHA256: digest("hashed bytes")}},
		{BackupFile: dr.BackupFile{Name: "empty", SHA256: digest("")}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("entries:\n got %+v\nwant %+v", got, want)
	}
	if !reflect.DeepEqual(seen, []string{"stage/me|", "keep.json|", "hash/only|", "empty|"}) {
		t.Fatalf("plan saw %q", seen)
	}
	staged := filepath.Join(staging, "deep", "dir", "me")
	data, err := os.ReadFile(staged)
	if err != nil || string(data) != "staged bytes" {
		t.Fatalf("staged file holds %q (%v)", data, err)
	}
	if runtime.GOOS != "windows" {
		for path, perm := range map[string]fs.FileMode{staged: 0o600, filepath.Dir(staged): 0o700} {
			if info, err := os.Stat(path); err != nil || info.Mode().Perm() != perm {
				t.Fatalf("%s has mode %v (%v), want %04o", path, info.Mode().Perm(), err, perm)
			}
		}
	}

	// A link reaches the plan with its kind, and the plan's error is
	// returned as it is.
	refused := errors.New("refused by the plan")
	link := writeTestArchive(t, testEntry{name: "a/link", typeflag: tar.TypeSymlink})
	var kind string
	_, err = Files{}.Extract(context.Background(), link, func(_, k string) (dr.EntryPlan, error) {
		kind = k
		return dr.EntryPlan{}, refused
	})
	if err != refused || kind != "'2'" {
		t.Fatalf("Extract of a link = %v with kind %q, want the plan's error and kind '2'", err, kind)
	}
}

// TestExtractRefusals pins the errors of archives and plans Extract refuses.
func TestExtractRefusals(t *testing.T) {
	staging := t.TempDir()
	stageAll := func(string, string) (dr.EntryPlan, error) {
		return dr.EntryPlan{Stage: filepath.Join(staging, "same")}, nil
	}
	keepThree := func(string, string) (dr.EntryPlan, error) { return dr.EntryPlan{Keep: 3}, nil }
	hashAll := func(string, string) (dr.EntryPlan, error) { return dr.EntryPlan{}, nil }

	notGzip := filepath.Join(t.TempDir(), "plain.txt")
	if err := os.WriteFile(notGzip, []byte("not an archive"), 0o644); err != nil {
		t.Fatal(err)
	}
	good := writeTestArchive(t, testEntry{name: "a", data: "0123456789"})
	raw, err := os.ReadFile(good)
	if err != nil {
		t.Fatal(err)
	}
	truncated := filepath.Join(t.TempDir(), "truncated.tgz")
	if err := os.WriteFile(truncated, raw[:len(raw)-12], 0o644); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name    string
		archive string
		plan    func(string, string) (dr.EntryPlan, error)
		want    string // exact text, or "" to check the sentinel only
	}{
		{"two entries staged at one path", writeTestArchive(t, testEntry{name: "a", data: "1"}, testEntry{name: "b", data: "2"}), stageAll,
			`invalid backup archive: entry "b" collides with another entry`},
		{"kept entry above its limit", writeTestArchive(t, testEntry{name: "big", data: "four"}), keepThree,
			"invalid backup archive: big is larger than 3 bytes"},
		{"not a gzip stream", notGzip, hashAll, "invalid backup archive: not a gzip stream: gzip: invalid header"},
		{"truncated archive", truncated, hashAll, ""},
	} {
		_, err := Files{}.Extract(context.Background(), tc.archive, tc.plan)
		if !errors.Is(err, dr.ErrInvalidBackup) || (tc.want != "" && err.Error() != tc.want) {
			t.Errorf("%s: Extract = %v, want %q", tc.name, err, tc.want)
		}
	}

	_, err = Files{}.Extract(context.Background(), filepath.Join(t.TempDir(), "missing.tgz"), hashAll)
	var pathErr *fs.PathError
	if !errors.As(err, &pathErr) || err.Error() != "open backup: "+pathErr.Error() || !errors.Is(err, fs.ErrNotExist) || errors.Is(err, dr.ErrInvalidBackup) {
		t.Errorf("Extract of a missing file = %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := (Files{}).Extract(ctx, good, hashAll); err != context.Canceled {
		t.Errorf("Extract with a canceled context = %v, want context.Canceled", err)
	}
}

// sparseArchive writes, as a gzip-compressed tar at a new path, one entry
// name that is a regular file by its type code and sparse by its extended
// header (the format 0.1 of GNU tar): the archive stores none of its bytes
// and declares size of them, all holes, which a tar reader hands out as
// zeros. The blocks are written by hand: archive/tar writes no such entry.
//
// Time: O(1) | Space: O(1): three blocks, whatever size is.
func sparseArchive(t *testing.T, name string, size int64) string {
	t.Helper()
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
	raw = append(raw, block(name, tar.TypeReg, 0)...)
	raw = append(raw, make([]byte, 1024)...)

	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	if _, err := gz.Write(raw); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "sparse.tgz")
	if err := os.WriteFile(path, buf.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

// TestExtractReportsASparseEntryToThePlan pins the bound of what a restore
// stages: the bytes the archive stores for an entry. A sparse entry, which
// is a regular file by its type code, stores less than the size it
// declares, here nothing of a megabyte, in an archive of a few hundred
// bytes (and as well of any size); the tar reader would hand out the
// declared size in zeros. Extract tells the plan that the entry is sparse
// before it reads a byte of it, so the plan refuses it as it refuses a link,
// and nothing is staged. An entry the archive stores in full, extended
// header or not, stays a regular file to the plan.
func TestExtractReportsASparseEntryToThePlan(t *testing.T) {
	const declared = 1 << 20
	archive := sparseArchive(t, "repo.bundle", declared)
	if info, err := os.Stat(archive); err != nil || info.Size() > 1024 {
		t.Fatalf("the sparse archive weighs %v bytes (%v), want a few hundred", info.Size(), err)
	}
	staged := filepath.Join(t.TempDir(), "repo.bundle")
	refused := errors.New("refused by the plan")
	var kinds []string
	_, err := Files{}.Extract(context.Background(), archive, func(name, kind string) (dr.EntryPlan, error) {
		kinds = append(kinds, name+"|"+kind)
		if kind != "" {
			return dr.EntryPlan{}, refused
		}
		return dr.EntryPlan{Stage: staged}, nil
	})
	if err != refused || !reflect.DeepEqual(kinds, []string{"repo.bundle|sparse"}) {
		t.Fatalf("Extract of a sparse entry = %v after the plan saw %q; want the plan's refusal of repo.bundle|sparse", err, kinds)
	}
	if info, err := os.Stat(staged); err == nil {
		t.Fatalf("%d bytes were staged from an archive that stores none of them", info.Size())
	}

	// A long name gives a regular entry an extended header too: it is no
	// sparse one.
	long := strings.Repeat("d/", 60) + "file"
	plain := writeTestArchive(t, testEntry{name: long, data: "stored"})
	kinds = nil
	entries, err := Files{}.Extract(context.Background(), plain, func(name, kind string) (dr.EntryPlan, error) {
		kinds = append(kinds, kind)
		return dr.EntryPlan{}, nil
	})
	if err != nil || len(entries) != 1 || entries[0].Size != 6 || !reflect.DeepEqual(kinds, []string{""}) {
		t.Fatalf("Extract of an entry with a long name = %+v, %v with kinds %q; want a regular file of 6 bytes", entries, err, kinds)
	}
}

// TestExtractKeepsTheCauseOfAnArchiveItCannotRead checks that an archive
// that cannot be read is still an invalid backup with the text it always
// had, and now carries why behind it: errors.Is finds the error of the gzip
// or tar reader, which the reason once held only as text.
func TestExtractKeepsTheCauseOfAnArchiveItCannotRead(t *testing.T) {
	hashAll := func(string, string) (dr.EntryPlan, error) { return dr.EntryPlan{}, nil }
	notGzip := filepath.Join(t.TempDir(), "plain.txt")
	if err := os.WriteFile(notGzip, []byte("not an archive"), 0o644); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(writeTestArchive(t, testEntry{name: "a", data: strings.Repeat("0123456789", 100)}))
	if err != nil {
		t.Fatal(err)
	}
	truncated := filepath.Join(t.TempDir(), "truncated.tgz")
	if err := os.WriteFile(truncated, raw[:len(raw)-12], 0o644); err != nil {
		t.Fatal(err)
	}
	var notTar bytes.Buffer
	gz := gzip.NewWriter(&notTar)
	if _, err := gz.Write(bytes.Repeat([]byte("not a tar stream"), 64)); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	garbage := filepath.Join(t.TempDir(), "garbage.tgz")
	if err := os.WriteFile(garbage, notTar.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, archive string
		cause         error
		text          string
	}{
		{"not a gzip stream", notGzip, gzip.ErrHeader, "invalid backup archive: not a gzip stream: gzip: invalid header"},
		{"a gzip stream cut short", truncated, io.ErrUnexpectedEOF, ""},
		{"not a tar stream", garbage, tar.ErrHeader, "invalid backup archive: read tar: archive/tar: invalid tar header"},
	} {
		_, err := Files{}.Extract(context.Background(), tc.archive, hashAll)
		if !errors.Is(err, dr.ErrInvalidBackup) || !errors.Is(err, tc.cause) || (tc.text != "" && err.Error() != tc.text) {
			t.Errorf("%s: Extract = %v; want an invalid backup that wraps %v, with the text %q", tc.name, err, tc.cause, tc.text)
		}
	}
}

// TestInstallStopsWhenItsContextEnds checks that Install honours its context
// between two files: with a context that has ended it copies nothing and
// fails with the context's error itself.
func TestInstallStopsWhenItsContextEnds(t *testing.T) {
	staged := filepath.Join(t.TempDir(), "staged")
	if err := os.WriteFile(staged, []byte("version: 2\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	target := t.TempDir()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := Files{}.Install(ctx, target, []dr.StagedFile{{Rel: "db.yaml", Path: staged}, {Rel: "migrations/0001_a.json", Path: staged}})
	if err != context.Canceled {
		t.Fatalf("Install with a canceled context = %v, want context.Canceled itself", err)
	}
	backupfix.AssertDir(t, target)
}

// TestInstallCopiesStagedFiles pins that Install writes every staged file at
// its Rel under the target, creating directories and replacing what is
// there, and the errors it reports.
func TestInstallCopiesStagedFiles(t *testing.T) {
	staging := t.TempDir()
	stage := func(name, content string) string {
		t.Helper()
		path := filepath.Join(staging, name)
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	target := t.TempDir()
	if err := os.WriteFile(filepath.Join(target, "db.yaml"), []byte("written by init, longer than the archive's copy"), 0o644); err != nil {
		t.Fatal(err)
	}
	files := []dr.StagedFile{
		{Rel: "db.yaml", Path: stage("1", "version: 2\n")},
		{Rel: "collections/users/schema.json", Path: stage("2", `{"type":"object"}`)},
	}
	if err := (Files{}).Install(context.Background(), target, files); err != nil {
		t.Fatalf("Install: %v", err)
	}
	for rel, want := range map[string]string{"db.yaml": "version: 2\n", "collections/users/schema.json": `{"type":"object"}`} {
		if data, err := os.ReadFile(filepath.Join(target, filepath.FromSlash(rel))); err != nil || string(data) != want {
			t.Fatalf("%s holds %q (%v), want %q", rel, data, err, want)
		}
	}

	err := Files{}.Install(context.Background(), target, []dr.StagedFile{{Rel: "../escape", Path: files[0].Path}})
	if !errors.Is(err, dr.ErrInvalidBackup) || err.Error() != `invalid backup archive: entry "../escape": invalid path` {
		t.Fatalf("Install of a path outside the target = %v", err)
	}

	blocked := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(blocked, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	err = Files{}.Install(context.Background(), blocked, []dr.StagedFile{{Rel: "migrations/0001_a.json", Path: files[0].Path}})
	var pathErr *fs.PathError
	if !errors.As(err, &pathErr) || err.Error() != "restore migrations/0001_a.json: "+pathErr.Error() || errors.Is(err, dr.ErrInvalidBackup) {
		t.Fatalf("Install below a file = %v", err)
	}
}

// TestScratchAndAbs pins that Scratch, given no place, creates a private
// directory named after its prefix in the system's temporary directory and
// that remove deletes it with its content, that its error is the operating
// system's, unwrapped, and that Abs is filepath.Abs.
func TestScratchAndAbs(t *testing.T) {
	tmp := t.TempDir()
	for _, key := range []string{"TMPDIR", "TMP", "TEMP"} {
		t.Setenv(key, tmp)
	}
	dir, remove, err := Files{}.Scratch("", "ledgerdb-test-")
	if err != nil {
		t.Fatalf("Scratch: %v", err)
	}
	if filepath.Dir(dir) != filepath.Clean(os.TempDir()) || !bytes.HasPrefix([]byte(filepath.Base(dir)), []byte("ledgerdb-test-")) {
		t.Fatalf("scratch directory %s is not ledgerdb-test-* in %s", dir, os.TempDir())
	}
	if info, err := os.Stat(dir); err != nil || (runtime.GOOS != "windows" && info.Mode().Perm() != 0o700) {
		t.Fatalf("scratch directory mode %v (%v), want 0700", info.Mode().Perm(), err)
	}
	if err := os.WriteFile(filepath.Join(dir, "staged"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	remove()
	if _, err := os.Stat(dir); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("scratch directory survived remove: %v", err)
	}

	missing := filepath.Join(tmp, "missing")
	for _, key := range []string{"TMPDIR", "TMP", "TEMP"} {
		t.Setenv(key, missing)
	}
	if filepath.Clean(os.TempDir()) == missing {
		_, _, err = Files{}.Scratch("", "ledgerdb-test-")
		var pathErr *fs.PathError
		if !errors.As(err, &pathErr) || err.Error() != pathErr.Error() || !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("Scratch without a temporary directory = %v", err)
		}
	}

	for _, path := range []string{"relative/dir", "/abs/../dir/", "."} {
		got, err := Files{}.Abs(path)
		want, wantErr := filepath.Abs(path)
		if got != want || (err == nil) != (wantErr == nil) {
			t.Fatalf("Abs(%q) = %q, %v; want %q, %v", path, got, err, want, wantErr)
		}
	}
}

// TestScratchNearAPath pins where Scratch makes its directory when it is
// given a place: in that directory when it exists, else in the nearest
// directory above it that does, creating none of the missing ones, private
// to the user and named after the prefix; and its error, the operating
// system's, when the nearest thing that exists is a file. A backup stages
// next to its output and a restore next to its target with it, so that a
// bundle never lands in a temporary directory too small for it.
func TestScratchNearAPath(t *testing.T) {
	// The temporary directory of the process is one nothing may use here.
	missing := filepath.Join(t.TempDir(), "missing")
	for _, key := range []string{"TMPDIR", "TMP", "TEMP"} {
		t.Setenv(key, missing)
	}
	base := t.TempDir()
	for _, tc := range []struct{ name, near string }{
		{"a directory that exists", base},
		{"a directory that does not exist", filepath.Join(base, "new")},
		{"a directory several levels below what exists", filepath.Join(base, "a", "b", "c")},
	} {
		dir, remove, err := Files{}.Scratch(tc.near, "ledgerdb-test-")
		if err != nil {
			t.Fatalf("%s: Scratch: %v", tc.name, err)
		}
		if filepath.Dir(dir) != base || !strings.HasPrefix(filepath.Base(dir), "ledgerdb-test-") {
			t.Fatalf("%s: scratch directory %s is not ledgerdb-test-* in %s", tc.name, dir, base)
		}
		if info, err := os.Stat(dir); err != nil || (runtime.GOOS != "windows" && info.Mode().Perm() != 0o700) {
			t.Fatalf("%s: scratch directory mode %v (%v), want 0700", tc.name, info.Mode().Perm(), err)
		}
		if err := os.WriteFile(filepath.Join(dir, "staged"), []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
		remove()
		if names := backupfix.DirEntries(t, base); len(names) != 0 {
			t.Fatalf("%s: %s holds %q after remove", tc.name, base, names)
		}
	}

	if runtime.GOOS == "windows" {
		return // a path below a file reads as one that does not exist there
	}
	file := filepath.Join(base, "file")
	backupfix.WriteFile(t, file, "x")
	for _, near := range []string{file, filepath.Join(file, "below")} {
		_, _, err := Files{}.Scratch(near, "ledgerdb-test-")
		var pathErr *fs.PathError
		if !errors.As(err, &pathErr) || err.Error() != pathErr.Error() || errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("Scratch near %s = %v, want the error of a file where a directory was expected", near, err)
		}
	}
	if names := backupfix.DirEntries(t, base); !reflect.DeepEqual(names, []string{"file"}) {
		t.Fatalf("%s holds %q after the refused calls", base, names)
	}
}

// builtRepository writes, in a scratch directory made in target when it is a
// directory and beside it otherwise, what a restore builds there, and returns
// the directory it built in: the entries of a small repository, HEAD among
// them.
func builtRepository(t *testing.T, target string) (build string, remove func()) {
	t.Helper()
	scratch, remove, err := Files{}.Scratch(target, "ledgerdb-restore-")
	if err != nil {
		t.Fatal(err)
	}
	build = filepath.Join(scratch, "restored")
	for _, file := range []backupfix.File{
		{Name: "HEAD", Content: "ref: refs/heads/main\n"},
		{Name: "config", Content: "[core]\n\tbare = true\n"},
		{Name: "db.yaml", Content: "version: 2\n"},
		{Name: "objects/pack/pack-1.pack", Content: "PACK"},
		{Name: "refs/heads/main", Content: "0000000000000000000000000000000000000000\n"},
	} {
		backupfix.WriteFile(t, filepath.Join(build, filepath.FromSlash(file.Name)), file.Content)
	}
	return build, remove
}

// builtEntries are the entries of the directory builtRepository builds.
var builtEntries = []string{"HEAD", "config", "db.yaml", "objects", "refs"}

// TestPublishMovesTheRepositoryToItsTarget pins the two ways Publish puts a
// repository in place: by one rename where nothing was, the directories
// above the target created when they are missing, and entry by entry into
// the empty directory the scratch directory was made in, which stays the
// directory it was.
func TestPublishMovesTheRepositoryToItsTarget(t *testing.T) {
	base := t.TempDir()
	for _, tc := range []struct {
		name   string
		target string
		empty  bool
		state  dr.TargetState
	}{
		{"where nothing was", filepath.Join(base, "restored"), false, dr.TargetAbsent},
		{"below directories that do not exist", filepath.Join(base, "a", "b", "restored"), false, dr.TargetAbsent},
		{"into an empty directory", filepath.Join(base, "empty"), true, dr.TargetEmpty},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var before os.FileInfo
			if tc.empty {
				if err := os.Mkdir(tc.target, 0o750); err != nil {
					t.Fatal(err)
				}
				before, _ = os.Stat(tc.target)
			}
			build, remove := builtRepository(t, tc.target)
			state, err := Files{}.Publish(build, tc.target)
			if err != nil || state != tc.state {
				t.Fatalf("Publish = %v, %v; want %v", state, err, tc.state)
			}
			remove()
			backupfix.AssertDir(t, tc.target, builtEntries...)
			if data, err := os.ReadFile(filepath.Join(tc.target, "objects", "pack", "pack-1.pack")); err != nil || string(data) != "PACK" {
				t.Fatalf("the pack was published as %q (%v)", data, err)
			}
			if tc.empty {
				after, err := os.Stat(tc.target)
				if err != nil || !os.SameFile(before, after) || after.Mode() != before.Mode() {
					t.Fatalf("the empty directory was replaced, not filled (%v)", err)
				}
			}
		})
	}
	backupfix.AssertDir(t, base, "a", "empty", "restored")
	backupfix.AssertDir(t, filepath.Join(base, "a", "b"), "restored")
}

// TestPublishRefusesATargetThatWasTaken pins what Publish does when the
// target came to hold something while the restore ran: it reports what is
// there with no error, moves nothing, and leaves both what appeared and the
// repository it built as they are.
func TestPublishRefusesATargetThatWasTaken(t *testing.T) {
	for _, tc := range []struct {
		name  string
		empty bool // the target was an empty directory
		file  bool // a file appears at the target, else a file inside it
		state dr.TargetState
	}{
		{"a directory with entries where nothing was", false, false, dr.TargetNotEmpty},
		{"a file where nothing was", false, true, dr.TargetNotDir},
		{"an entry in the empty directory", true, false, dr.TargetNotEmpty},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := t.TempDir()
			target := filepath.Join(base, "restored")
			if tc.empty {
				if err := os.Mkdir(target, 0o755); err != nil {
					t.Fatal(err)
				}
			}
			build, remove := builtRepository(t, target)
			theirs := filepath.Join(target, "config")
			if tc.file {
				theirs = target
			}
			backupfix.WriteFile(t, theirs, "theirs")

			state, err := Files{}.Publish(build, target)
			if err != nil || state != tc.state {
				t.Fatalf("Publish = %v, %v; want %v and no error", state, err, tc.state)
			}
			if data, err := os.ReadFile(theirs); err != nil || string(data) != "theirs" {
				t.Fatalf("what appeared at the target was touched: %q (%v)", data, err)
			}
			backupfix.AssertDir(t, build, builtEntries...)
			remove()
			if !tc.file {
				backupfix.AssertDir(t, target, "config")
			}
			backupfix.AssertDir(t, base, "restored")
		})
	}
}

// TestPublishIntoADirectoryMovesEverythingOrNothing pins the two guarantees
// of a publish into an empty directory, which cannot be one rename: the
// entries move from the last name to the first, so HEAD arrives after the
// objects and the refs, and when one of them cannot be moved the ones moved
// before it are moved back, the error says what was being done, and the
// directory holds only the scratch directory again.
func TestPublishIntoADirectoryMovesEverythingOrNothing(t *testing.T) {
	if runtime.GOOS == "windows" || os.Geteuid() == 0 {
		t.Skip("needs a directory the user cannot move: one it may not write")
	}
	target := t.TempDir()
	build, remove := builtRepository(t, target)
	// A directory that may not be written cannot be given another parent;
	// it sorts between the entries that move before it (refs, objects) and
	// those that would move after (db.yaml, config, HEAD).
	stuck := filepath.Join(build, "logs")
	if err := os.Mkdir(stuck, 0o555); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(stuck, 0o755) })

	state, err := Files{}.Publish(build, target)
	var linkErr *os.LinkError
	if !errors.As(err, &linkErr) || linkErr.Old != stuck || err.Error() != "move restored repository into place: "+linkErr.Error() || errors.Is(err, dr.ErrInvalidBackup) {
		t.Fatalf("Publish = %v, %v; want the rename error of %s", state, err, stuck)
	}
	backupfix.AssertDir(t, target, filepath.Base(filepath.Dir(build)))
	backupfix.AssertDir(t, build, "HEAD", "config", "db.yaml", "logs", "objects", "refs")
	if data, err := os.ReadFile(filepath.Join(build, "objects", "pack", "pack-1.pack")); err != nil || string(data) != "PACK" {
		t.Fatalf("the pack was not moved back: %q (%v)", data, err)
	}

	if err := os.Chmod(stuck, 0o755); err != nil {
		t.Fatal(err)
	}
	if state, err := (Files{}).Publish(build, target); err != nil || state != dr.TargetEmpty {
		t.Fatalf("Publish = %v, %v; want the repository in place", state, err)
	}
	remove()
	backupfix.AssertDir(t, target, "HEAD", "config", "db.yaml", "logs", "objects", "refs")
}

// TestPublishReportsAMoveThatFails pins the error of a publish that fails
// for another reason than a target that was taken: "move restored repository
// into place: " and the cause, here a repository that is not where the
// restore said it built it. Nothing appears at the target.
func TestPublishReportsAMoveThatFails(t *testing.T) {
	base := t.TempDir()
	target := filepath.Join(base, "restored")
	build := filepath.Join(base, "ledgerdb-restore-1", "restored")
	state, err := Files{}.Publish(build, target)
	var linkErr *os.LinkError
	if !errors.As(err, &linkErr) || err.Error() != "move restored repository into place: "+linkErr.Error() || !errors.Is(err, fs.ErrNotExist) || errors.Is(err, dr.ErrInvalidBackup) {
		t.Fatalf("Publish of a missing directory = %v, %v", state, err)
	}
	backupfix.AssertDir(t, base)
}
