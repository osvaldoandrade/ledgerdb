package platform

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"
)

// modeOf returns the mode a new file gets when it is created with perm
// under the umask of the test process, which is what the writers promise to
// give a new file.
func modeOf(t *testing.T, perm os.FileMode) os.FileMode {
	t.Helper()
	probe := filepath.Join(t.TempDir(), "probe")
	if err := os.WriteFile(probe, nil, perm); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(probe)
	if err != nil {
		t.Fatal(err)
	}
	return info.Mode()
}

// names returns the names of the entries of dir.
func names(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	out := make([]string, 0, len(entries))
	for _, entry := range entries {
		out = append(out, entry.Name())
	}
	return out
}

// content returns what the file at path holds.
func content(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

// TestWriteFileAtomicReplacesTheFileWhole checks what the writer of the
// policy, of the maintenance record and of a repaired db.yaml relies on: the
// target gets the bytes and the permission bits asked for, whatever the file
// it replaces had; that file is replaced by a rename, not rewritten in place
// (another name of the old file keeps the old bytes, so a reader that had it
// open never sees a mix); and no temporary file stays in the directory.
func TestWriteFileAtomicReplacesTheFileWhole(t *testing.T) {
	t.Parallel()
	var files FileWriter // the zero value: the primitives of the platform
	for _, perm := range []os.FileMode{0o644, 0o600} {
		dir := t.TempDir()
		target := filepath.Join(dir, "db.yaml")
		if _, err := files.WriteFileAtomic(target, "db.yaml.tmp-*", []byte("first\n"), perm, FlushFile|FlushDir); err != nil {
			t.Fatalf("WriteFileAtomic of a new file: %v", err)
		}
		// A second name of the file as it is now: the inode an in-place
		// write would change.
		kept := filepath.Join(dir, "kept")
		if err := os.Link(target, kept); err != nil {
			t.Fatal(err)
		}
		// The old file is read-only: only a rename can replace it. (Windows
		// refuses to rename over a read-only file.)
		if runtime.GOOS != "windows" {
			if err := os.Chmod(target, 0o444); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := files.WriteFileAtomic(target, "db.yaml.tmp-*", []byte("second\n"), perm, FlushFile|FlushDir); err != nil {
			t.Fatalf("WriteFileAtomic over a file: %v", err)
		}
		if got := content(t, target); got != "second\n" {
			t.Fatalf("the target holds %q, want the new bytes", got)
		}
		if got := content(t, kept); got != "first\n" {
			t.Fatalf("the old file holds %q: it was rewritten in place", got)
		}
		if runtime.GOOS != "windows" {
			info, err := os.Stat(target)
			if err != nil {
				t.Fatal(err)
			}
			if want := modeOf(t, perm); info.Mode() != want {
				t.Fatalf("the target has mode %v, want %v (%v under the umask)", info.Mode(), want, perm)
			}
		}
		if got := strings.Join(names(t, dir), " "); got != "db.yaml kept" {
			t.Fatalf("the directory holds %q, want the target and the old file only", got)
		}
	}
}

// TestWriteFileAtomicNamesTheStepThatFailed checks the two failures a caller
// can provoke, and that each leaves nothing behind: a directory that does
// not exist fails the creation of the temporary file, with os.ErrNotExist
// and no directory made; a target that is a directory with something in it
// fails the rename, and the temporary file is removed. The step is what the
// callers word their error by, and the temporary file has the name its
// pattern gives, which shows in the error of the file system.
func TestWriteFileAtomicNamesTheStepThatFailed(t *testing.T) {
	t.Parallel()
	var files FileWriter // the zero value: the primitives of the platform
	dir := t.TempDir()

	missing := filepath.Join(dir, "missing")
	step, err := files.WriteFileAtomic(filepath.Join(missing, "policy.json"), ".policy-*.json", []byte("x"), 0o600, FlushFile|FlushDir)
	var failed *fs.PathError
	if step != WriteCreate || !errors.Is(err, os.ErrNotExist) || !errors.As(err, &failed) {
		t.Fatalf("write into a missing directory: step %d, %v; want WriteCreate and os.ErrNotExist", step, err)
	}
	if name := filepath.Base(failed.Path); filepath.Dir(failed.Path) != missing || !regexp.MustCompile(`^\.policy-[0-9]+\.json$`).MatchString(name) {
		t.Fatalf("the temporary file was %s, want %s", failed.Path, filepath.Join(missing, ".policy-<number>.json"))
	}
	if _, err := os.Stat(missing); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the missing directory was created: %v", err)
	}

	occupied := filepath.Join(dir, "occupied")
	if err := os.MkdirAll(filepath.Join(occupied, "inside"), 0o755); err != nil {
		t.Fatal(err)
	}
	step, err = files.WriteFileAtomic(occupied, ".occupied.*.tmp", []byte("x"), 0o644, FlushFile|FlushDir)
	if step != WriteRename || err == nil {
		t.Fatalf("write over a directory: step %d, %v; want WriteRename and an error", step, err)
	}
	if got := strings.Join(names(t, dir), " "); got != "occupied" {
		t.Fatalf("the directory holds %q after the failed write, want no temporary file", got)
	}
}

// TestOverwriteFileAtomicKeepsWhatAnInPlaceWriteKept checks the writer of
// the files that used to be written with os.WriteFile (db.yaml, schema.json,
// indexes.json) against that call: a new file gets the mode asked for, a
// file that exists keeps its own; a symbolic link stays, and the file it
// names is the one written, whether it exists yet or not; a file the
// process may not write is an error worded as os.WriteFile worded it, with
// nothing written and nothing left behind; so is a directory that does not
// exist. What differs is what the writer is for: the old file is replaced
// by a rename, so another name of it keeps the old bytes.
func TestOverwriteFileAtomicKeepsWhatAnInPlaceWriteKept(t *testing.T) {
	t.Parallel()
	var files FileWriter // the zero value: the primitives of the platform
	t.Run("a new file, then its mode", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		target := filepath.Join(dir, "schema.json")
		if err := files.OverwriteFileAtomic(target, []byte("first"), 0o644); err != nil {
			t.Fatalf("OverwriteFileAtomic of a new file: %v", err)
		}
		kept := filepath.Join(dir, "kept")
		if err := os.Link(target, kept); err != nil {
			t.Fatal(err)
		}
		// 0666 is a mode no create under a usual umask gives, and 0600 one
		// the 0644 of the call would widen.
		for _, mode := range []os.FileMode{0o666, 0o600} {
			if runtime.GOOS != "windows" {
				if err := os.Chmod(target, mode); err != nil {
					t.Fatal(err)
				}
			}
			if err := files.OverwriteFileAtomic(target, []byte("mode "+mode.String()), 0o644); err != nil {
				t.Fatalf("OverwriteFileAtomic over a file of mode %v: %v", mode, err)
			}
			info, err := os.Stat(target)
			if err != nil {
				t.Fatal(err)
			}
			if got := content(t, target); got != "mode "+mode.String() || (runtime.GOOS != "windows" && info.Mode() != mode) {
				t.Fatalf("the file holds %q with mode %v, want the new bytes and its mode, %v", got, info.Mode(), mode)
			}
		}
		if got := content(t, kept); got != "first" {
			t.Fatalf("the old file holds %q: it was rewritten in place", got)
		}
		if got := strings.Join(names(t, dir), " "); got != "kept schema.json" {
			t.Fatalf("the directory holds %q, want no temporary file", got)
		}
	})

	t.Run("a symbolic link", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		shared := filepath.Join(dir, "shared")
		if err := os.Mkdir(shared, 0o755); err != nil {
			t.Fatal(err)
		}
		// One link with a relative target that exists, one with an absolute
		// target that does not exist yet, and a link to the first link.
		links := map[string]string{
			filepath.Join(dir, "db.yaml"):      filepath.Join("shared", "db.yaml"),
			filepath.Join(dir, "indexes.json"): filepath.Join(shared, "indexes.json"),
			filepath.Join(dir, "again.yaml"):   "db.yaml",
		}
		if err := os.WriteFile(filepath.Join(shared, "db.yaml"), []byte("old"), 0o644); err != nil {
			t.Fatal(err)
		}
		for link, target := range links {
			if err := os.Symlink(target, link); err != nil {
				t.Skipf("symbolic links cannot be made here: %v", err)
			}
		}
		for link, target := range links {
			if err := files.OverwriteFileAtomic(link, []byte("through "+filepath.Base(link)), 0o644); err != nil {
				t.Fatalf("OverwriteFileAtomic through the link %s: %v", filepath.Base(link), err)
			}
			if got, err := os.Readlink(link); err != nil || got != target {
				t.Fatalf("the link %s now reads %q (%v), want it kept, to %q", filepath.Base(link), got, err, target)
			}
			if got := content(t, link); got != "through "+filepath.Base(link) {
				t.Fatalf("the file behind %s holds %q", filepath.Base(link), got)
			}
		}
		if got := content(t, filepath.Join(shared, "db.yaml")); got != "through again.yaml" && got != "through db.yaml" {
			t.Fatalf("the file both links name holds %q", got)
		}
		if got := strings.Join(names(t, shared), " "); got != "db.yaml indexes.json" {
			t.Fatalf("the directory of the files written holds %q, want the two files only", got)
		}
		if got := strings.Join(names(t, dir), " "); got != "again.yaml db.yaml indexes.json shared" {
			t.Fatalf("the directory of the links holds %q, want the links only", got)
		}
	})

	t.Run("a file that may not be written", func(t *testing.T) {
		t.Parallel()
		if os.Geteuid() == 0 {
			t.Skip("the super-user may write any file")
		}
		dir := t.TempDir()
		target := filepath.Join(dir, "db.yaml")
		if err := os.WriteFile(target, []byte("kept"), 0o444); err != nil {
			t.Fatal(err)
		}
		// The error an in-place write gives: that of opening the file.
		_, want := os.OpenFile(target, os.O_WRONLY, 0)
		err := files.OverwriteFileAtomic(target, []byte("new"), 0o644)
		if want == nil || err == nil || err.Error() != want.Error() || !errors.Is(err, os.ErrPermission) {
			t.Fatalf("OverwriteFileAtomic of a read-only file: %v; want %v", err, want)
		}
		if got := content(t, target); got != "kept" {
			t.Fatalf("the read-only file holds %q after the refused write", got)
		}
		if got := strings.Join(names(t, dir), " "); got != "db.yaml" {
			t.Fatalf("the directory holds %q after the refused write, want no temporary file", got)
		}
	})

	t.Run("a directory that does not exist", func(t *testing.T) {
		t.Parallel()
		target := filepath.Join(t.TempDir(), "missing", "db.yaml")
		// The error an in-place write gives names the file, not a temporary
		// one.
		_, want := os.OpenFile(target, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
		err := files.OverwriteFileAtomic(target, []byte("new"), 0o644)
		if want == nil || err == nil || err.Error() != want.Error() || !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("OverwriteFileAtomic into a missing directory: %v; want %v", err, want)
		}
	})

	t.Run("a new file gets the mode asked for", func(t *testing.T) {
		t.Parallel()
		if runtime.GOOS == "windows" {
			t.Skip("Windows has no permission bits")
		}
		target := filepath.Join(t.TempDir(), "indexes.json")
		if err := files.OverwriteFileAtomic(target, []byte("new"), 0o644); err != nil {
			t.Fatal(err)
		}
		info, err := os.Stat(target)
		if err != nil {
			t.Fatal(err)
		}
		if want := modeOf(t, 0o644); info.Mode() != want {
			t.Fatalf("the new file has mode %v, want %v (0644 under the umask)", info.Mode(), want)
		}
	})
}

// TestOverwriteFileAtomicWritesNothingWhenNothingChanges checks the rewrite
// of a file with the bytes it already holds, which is what an application
// does when it applies its collections at every start: the file is left as
// it is, the same file with the modification time it had, and no temporary
// file is made, also through a symbolic link and for an empty file. Bytes
// that differ, in length or only in content, replace the file as always.
// The check that the file may be written still comes first: a read-only
// file is refused even when the bytes are the ones it holds, as the
// in-place write refused it.
func TestOverwriteFileAtomicWritesNothingWhenNothingChanges(t *testing.T) {
	t.Parallel()
	var files FileWriter
	dir := t.TempDir()
	target := filepath.Join(dir, "schema.json")
	old := time.Unix(1700000000, 0)
	// before gives target the bytes and an old modification time, and
	// returns the file as it then is.
	before := func(data string) os.FileInfo {
		t.Helper()
		if err := os.WriteFile(target, []byte(data), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(target, old, old); err != nil {
			t.Fatal(err)
		}
		info, err := os.Stat(target)
		if err != nil {
			t.Fatal(err)
		}
		return info
	}
	link := filepath.Join(dir, "link.json")
	if runtime.GOOS != "windows" {
		if err := os.Symlink("schema.json", link); err != nil {
			t.Fatal(err)
		}
	} else {
		link = target
	}
	for _, tc := range []struct {
		name, held, written, through string
		replaced                     bool
	}{
		{"the same bytes", `{"type":"object"}`, `{"type":"object"}`, target, false},
		{"the same bytes through a link", `{"type":"object"}`, `{"type":"object"}`, link, false},
		{"an empty file, nothing to write", "", "", target, false},
		{"other bytes of the same length", `{"type":"object"}`, `{"type":"number"}`, target, true},
		{"more bytes", `{"type":"object"}`, `{"type":"object","title":"t"}`, target, true},
		{"fewer bytes", `{"type":"object"}`, `{}`, target, true},
		{"no bytes over some", `{"type":"object"}`, "", target, true},
	} {
		was := before(tc.held)
		if err := files.OverwriteFileAtomic(tc.through, []byte(tc.written), 0o644); err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		now, err := os.Stat(target)
		if err != nil {
			t.Fatal(err)
		}
		if got := content(t, target); got != tc.written {
			t.Fatalf("%s: the file holds %q, want %q", tc.name, got, tc.written)
		}
		if same := os.SameFile(was, now) && now.ModTime().Equal(old); same == tc.replaced {
			t.Fatalf("%s: same file %v with modification time %v (it was %v); want the file replaced: %v",
				tc.name, os.SameFile(was, now), now.ModTime(), old, tc.replaced)
		}
		if got := strings.Join(names(t, dir), " "); got != "link.json schema.json" && got != "schema.json" {
			t.Fatalf("%s: the directory holds %q, want no temporary file", tc.name, got)
		}
	}

	if runtime.GOOS == "windows" || os.Geteuid() == 0 {
		return // a read-only file can be opened for writing there
	}
	was := before("kept")
	if err := os.Chmod(target, 0o444); err != nil {
		t.Fatal(err)
	}
	want := "open " + target + ": permission denied"
	if err := files.OverwriteFileAtomic(target, []byte("kept"), 0o644); err == nil || err.Error() != want {
		t.Fatalf("the bytes a read-only file already holds: %v; want %q", err, want)
	}
	if now, err := os.Stat(target); err != nil || !os.SameFile(was, now) || !now.ModTime().Equal(old) {
		t.Fatalf("the read-only file was touched: %v, %v", now, err)
	}
}

// flushes is a FileWriter whose two primitives record what they are asked
// to flush instead of flushing it, each with what the target held at that
// moment: "file <temporary name, its number as *> while <target>" and "dir
// <directory> while <target>". fail, when set, is what the primitives
// return.
type flushes struct {
	target string
	fail   error
	seen   []string
}

// writer returns the FileWriter that records into f.
func (f *flushes) writer() FileWriter {
	held := func() string {
		data, err := os.ReadFile(f.target)
		if err != nil {
			return "nothing"
		}
		return string(data)
	}
	return FileWriter{
		SyncFile: func(file *os.File) error {
			name := regexp.MustCompile(`[0-9]+`).ReplaceAllString(filepath.Base(file.Name()), "*")
			f.seen = append(f.seen, "file "+name+" while "+held())
			return f.fail
		},
		SyncDir: func(dir string) error {
			f.seen = append(f.seen, "dir "+dir+" while "+held())
			return f.fail
		},
	}
}

// TestWritersFlushWhatTheirCallerNamesAndNothingElse pins the flushes of
// the two writers, which are what their writes cost: each flush waits for
// the device. WriteFileAtomic flushes the temporary file before the rename
// when its caller names FlushFile and the directory after the rename when
// it names FlushDir, once each, and nothing when it names neither;
// OverwriteFileAtomic, the writer of db.yaml, of the schema and of the
// indexes, never flushes, whether the file is new, is there, or is behind a
// symbolic link. A flush of the file that fails fails the write and leaves
// the target as it was; a flush of the directory that fails is not an
// error, since the rename it follows already happened.
func TestWritersFlushWhatTheirCallerNamesAndNothingElse(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	target := filepath.Join(dir, "policy.json")
	file, after := "file .policy-*.json while ", "dir "+dir+" while "
	for _, tc := range []struct {
		name  string
		flush Flush
		want  []string
	}{
		{"no flush", 0, nil},
		{"the file", FlushFile, []string{file + "old"}},
		{"the directory", FlushDir, []string{after + "new"}},
		{"both", FlushFile | FlushDir, []string{file + "old", after + "new"}},
	} {
		if err := os.WriteFile(target, []byte("old"), 0o600); err != nil {
			t.Fatal(err)
		}
		log := flushes{target: target}
		if _, err := log.writer().WriteFileAtomic(target, ".policy-*.json", []byte("new"), 0o600, tc.flush); err != nil {
			t.Fatalf("%s: WriteFileAtomic: %v", tc.name, err)
		}
		if !slices.Equal(log.seen, tc.want) {
			t.Fatalf("%s: WriteFileAtomic flushed %q, want %q", tc.name, log.seen, tc.want)
		}
		if got := content(t, target); got != "new" {
			t.Fatalf("%s: the target holds %q", tc.name, got)
		}
	}

	schema := filepath.Join(dir, "schema.json")
	link := filepath.Join(dir, "link.json")
	if runtime.GOOS != "windows" {
		if err := os.Symlink("schema.json", link); err != nil {
			t.Fatal(err)
		}
	} else {
		link = schema
	}
	log := flushes{target: schema}
	for i, path := range []string{schema, schema, link} {
		if err := log.writer().OverwriteFileAtomic(path, []byte{byte('a' + i)}, 0o644); err != nil {
			t.Fatalf("OverwriteFileAtomic %d: %v", i, err)
		}
	}
	if got := content(t, schema); got != "c" || len(log.seen) != 0 {
		t.Fatalf("OverwriteFileAtomic left %q and flushed %q; want the last bytes and no flush", got, log.seen)
	}

	flushFailed := errors.New("flush failed")
	log = flushes{target: target, fail: flushFailed}
	if _, err := log.writer().WriteFileAtomic(target, ".policy-*.json", []byte("newer"), 0o600, FlushDir); err != nil {
		t.Fatalf("a failed flush of the directory failed the write: %v", err)
	}
	step, err := log.writer().WriteFileAtomic(target, ".policy-*.json", []byte("newest"), 0o600, FlushFile|FlushDir)
	if step != WriteSync || err != flushFailed {
		t.Fatalf("a failed flush of the file: step %d, %v; want WriteSync and the error of the flush, as it is", step, err)
	}
	if got := content(t, target); got != "newer" {
		t.Fatalf("the target holds %q after a write whose flush failed, want what it had", got)
	}
	want := []string{after + "newer", file + "newer"}
	if !slices.Equal(log.seen, want) {
		t.Fatalf("the two writes flushed %q, want %q", log.seen, want)
	}
	if got := strings.Join(names(t, dir), " "); got != "link.json policy.json schema.json" && got != "policy.json schema.json" {
		t.Fatalf("the directory holds %q, want no temporary file", got)
	}
}

// TestSyncDir checks the directory flush on a directory that is there, which
// must not fail, and on one that is not, whose error the callers that need
// durability report (Windows flushes nothing, and reports nothing).
func TestSyncDir(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	if err := SyncDir(dir); err != nil {
		t.Fatalf("SyncDir of a directory: %v", err)
	}
	err := SyncDir(filepath.Join(dir, "missing"))
	if runtime.GOOS == "windows" {
		if err != nil {
			t.Fatalf("SyncDir on Windows: %v, want nothing done", err)
		}
		return
	}
	if !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("SyncDir of a missing directory: %v, want os.ErrNotExist", err)
	}
}
