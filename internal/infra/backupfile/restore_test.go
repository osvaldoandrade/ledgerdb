package backupfile

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/internal/app/dr"
)

// Tests of Files on its own, for the parts the moved use case tests do not
// drive: what Target reports and what its undo deletes, what Extract does
// with each plan and which archives it refuses, what Install and Scratch do.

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

// TestTargetStatesAndUndo pins the state Target reports for each kind of
// path and what its undo deletes after a restore wrote there: the whole path
// when it was absent, the content only when it was an empty directory, and
// nothing for the states a restore refuses.
func TestTargetStatesAndUndo(t *testing.T) {
	base := t.TempDir()
	absent := filepath.Join(base, "absent")
	empty := filepath.Join(base, "empty")
	full := filepath.Join(base, "full")
	file := filepath.Join(base, "file")
	if err := os.Mkdir(empty, 0o755); err != nil {
		t.Fatal(err)
	}
	charWriteFile(t, filepath.Join(full, "keep"), "x")
	charWriteFile(t, file, "x")

	cases := []struct {
		path      string
		state     dr.TargetState
		afterUndo []string // entries of path after undo; nil: path is gone
	}{
		{absent, dr.TargetAbsent, nil},
		{empty, dr.TargetEmpty, []string{}},
		{full, dr.TargetNotEmpty, []string{"keep", "restored"}},
	}
	for _, tc := range cases {
		state, undo, err := Files{}.Target(context.Background(), tc.path)
		if err != nil || state != tc.state {
			t.Fatalf("Target(%s) = %v, %v; want %v", tc.path, state, err, tc.state)
		}
		charWriteFile(t, filepath.Join(tc.path, "restored"), "x")
		undo()
		entries, err := os.ReadDir(tc.path)
		if tc.afterUndo == nil {
			if !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("%s survived undo: %v", tc.path, err)
			}
			continue
		}
		names := []string{}
		for _, entry := range entries {
			names = append(names, entry.Name())
		}
		if err != nil || !reflect.DeepEqual(names, tc.afterUndo) {
			t.Fatalf("after undo %s holds %q (%v), want %q", tc.path, names, err, tc.afterUndo)
		}
	}

	state, undo, err := Files{}.Target(context.Background(), file)
	if err != nil || state != dr.TargetNotDir {
		t.Fatalf("Target(file) = %v, %v", state, err)
	}
	undo()
	if data, err := os.ReadFile(file); err != nil || string(data) != "x" {
		t.Fatalf("undo touched a file it must keep: %q %v", data, err)
	}

	// A path that cannot be examined: below a file. Windows answers a stat
	// of it with "path not found", which reads as fs.ErrNotExist: there the
	// path is an absent target, and its undo must still leave the file alone.
	below := filepath.Join(file, "child")
	state, undo, err = Files{}.Target(context.Background(), below)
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
	undo()
	if data, err := os.ReadFile(file); err != nil || string(data) != "x" {
		t.Fatalf("undo of a target below a file touched the file: %q %v", data, err)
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
	_, _, err := Files{}.Target(context.Background(), locked)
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

// TestScratchAndAbs pins that Scratch creates a private directory named after
// its prefix in the system's temporary directory and that remove deletes it
// with its content, that its error is the operating system's, unwrapped, and
// that Abs is filepath.Abs.
func TestScratchAndAbs(t *testing.T) {
	tmp := t.TempDir()
	for _, key := range []string{"TMPDIR", "TMP", "TEMP"} {
		t.Setenv(key, tmp)
	}
	dir, remove, err := Files{}.Scratch(context.Background(), "ledgerdb-test-")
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
		_, _, err = Files{}.Scratch(context.Background(), "ledgerdb-test-")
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
