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

// onDevice is the Persist of a file that is flushed to the device before its
// rename, and its directory after it, with the primitives of the platform.
func onDevice() Persist {
	return Persist{File: (*os.File).Sync, Dir: SyncDir}
}

// overwrite replaces one file as OverwriteFilesAtomic replaces it, without
// a flush.
func overwrite(path string, data []byte, perm os.FileMode) error {
	_, err := OverwriteFilesAtomic([]Overwrite{{Path: path, Data: data, Perm: perm}}, Persist{})
	return err
}

// TestWriteFileAtomicReplacesTheFileWhole checks what the writer of the
// policy, of the maintenance record and of a repaired db.yaml relies on: the
// target gets the bytes and the permission bits asked for, whatever the file
// it replaces had; that file is replaced by a rename, not rewritten in place
// (another name of the old file keeps the old bytes, so a reader that had it
// open never sees a mix); and no temporary file stays in the directory.
func TestWriteFileAtomicReplacesTheFileWhole(t *testing.T) {
	t.Parallel()
	for _, perm := range []os.FileMode{0o644, 0o600} {
		dir := t.TempDir()
		target := filepath.Join(dir, "db.yaml")
		if _, err := WriteFileAtomic(target, "db.yaml.tmp-*", []byte("first\n"), perm, onDevice()); err != nil {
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
		if _, err := WriteFileAtomic(target, "db.yaml.tmp-*", []byte("second\n"), perm, onDevice()); err != nil {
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
	dir := t.TempDir()

	missing := filepath.Join(dir, "missing")
	step, err := WriteFileAtomic(filepath.Join(missing, "policy.json"), ".policy-*.json", []byte("x"), 0o600, onDevice())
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
	step, err = WriteFileAtomic(occupied, ".occupied.*.tmp", []byte("x"), 0o644, onDevice())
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
	t.Run("a new file, then its mode", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		target := filepath.Join(dir, "schema.json")
		if err := overwrite(target, []byte("first"), 0o644); err != nil {
			t.Fatalf("OverwriteFilesAtomic of a new file: %v", err)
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
			if err := overwrite(target, []byte("mode "+mode.String()), 0o644); err != nil {
				t.Fatalf("OverwriteFilesAtomic over a file of mode %v: %v", mode, err)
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
			if err := overwrite(link, []byte("through "+filepath.Base(link)), 0o644); err != nil {
				t.Fatalf("OverwriteFilesAtomic through the link %s: %v", filepath.Base(link), err)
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
		err := overwrite(target, []byte("new"), 0o644)
		if want == nil || err == nil || err.Error() != want.Error() || !errors.Is(err, os.ErrPermission) {
			t.Fatalf("OverwriteFilesAtomic of a read-only file: %v; want %v", err, want)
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
		err := overwrite(target, []byte("new"), 0o644)
		if want == nil || err == nil || err.Error() != want.Error() || !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("OverwriteFilesAtomic into a missing directory: %v; want %v", err, want)
		}
	})

	t.Run("a new file gets the mode asked for", func(t *testing.T) {
		t.Parallel()
		if runtime.GOOS == "windows" {
			t.Skip("Windows has no permission bits")
		}
		target := filepath.Join(t.TempDir(), "indexes.json")
		if err := overwrite(target, []byte("new"), 0o644); err != nil {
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
		if err := overwrite(tc.through, []byte(tc.written), 0o644); err != nil {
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
	if err := overwrite(target, []byte("kept"), 0o644); err == nil || err.Error() != want {
		t.Fatalf("the bytes a read-only file already holds: %v; want %q", err, want)
	}
	if now, err := os.Stat(target); err != nil || !os.SameFile(was, now) || !now.ModTime().Equal(old) {
		t.Fatalf("the read-only file was touched: %v, %v", now, err)
	}
}

// TestOverwriteFilesAtomicWritesWhatIsNoRegularFileInPlace checks the one
// file the writer does not replace: what is at the path and is not a
// regular file (a device, here the null device) is written where it is, as
// os.WriteFile writes it, so it stays what it was; nothing is staged next to
// it, in a directory the process may not write, and nothing is flushed. A
// regular file of the same call is replaced as always.
func TestOverwriteFilesAtomicWritesWhatIsNoRegularFileInPlace(t *testing.T) {
	t.Parallel()
	if runtime.GOOS == "windows" {
		t.Skip("the null device of Windows is not a file of a directory")
	}
	target := filepath.Join(t.TempDir(), "schema.json")
	log := flushes{watch: target}
	files := []Overwrite{{Path: os.DevNull, Data: []byte("dropped"), Perm: 0o644}, {Path: target, Data: []byte("kept"), Perm: 0o644}}
	if at, err := OverwriteFilesAtomic(files, only(log.persist(), "dir")); err != nil {
		t.Fatalf("OverwriteFilesAtomic of the null device: file %d, %v", at, err)
	}
	info, err := os.Stat(os.DevNull)
	if err != nil || info.Mode().IsRegular() {
		t.Fatalf("the null device is now %v (%v), want the device it was", info.Mode(), err)
	}
	if got := content(t, target); got != "kept" {
		t.Fatalf("the regular file of the call holds %q", got)
	}
	if want := []string{"dir " + filepath.Dir(target) + " while kept"}; !slices.Equal(log.seen, want) {
		t.Fatalf("the call flushed %q, want %q: the directory of the file replaced, and not that of the device", log.seen, want)
	}
}

// flushes records what the three functions of a Persist are asked to flush,
// in order, each with what the watched file held at that moment: "file
// <temporary name, its number as *> while <content>", "barrier <temporary
// name> while <content>" and "dir <directory> while <content>". fail, when
// set, names the kind whose function returns failed.
type flushes struct {
	watch  string
	fail   string
	failed error
	seen   []string
}

// persist returns the Persist that records into f.
func (f *flushes) persist() Persist {
	note := func(kind, what string) error {
		held := "nothing"
		if data, err := os.ReadFile(f.watch); err == nil {
			held = string(data)
		}
		f.seen = append(f.seen, kind+" "+what+" while "+held)
		if kind == f.fail {
			return f.failed
		}
		return nil
	}
	temp := func(path string) string {
		return regexp.MustCompile(`[0-9]+`).ReplaceAllString(filepath.Base(path), "*")
	}
	return Persist{
		File:    func(file *os.File) error { return note("file", temp(file.Name())) },
		Barrier: func(path string) error { return note("barrier", temp(path)) },
		Dir:     func(dir string) error { return note("dir", dir) },
	}
}

// only returns p with nothing but the functions named: "file", "barrier",
// "dir".
func only(p Persist, kinds ...string) Persist {
	var out Persist
	if slices.Contains(kinds, "file") {
		out.File = p.File
	}
	if slices.Contains(kinds, "barrier") {
		out.Barrier = p.Barrier
	}
	if slices.Contains(kinds, "dir") {
		out.Dir = p.Dir
	}
	return out
}

// TestWriteFileAtomicFlushesAsItsPersistSays pins when the writer of a new
// file flushes, which is what its write costs: the temporary file once its
// bytes are written, the barrier after it, both before the rename, and the
// directory after the rename; each only when the Persist holds its
// function, once, and nothing otherwise. A flush before the rename that
// fails fails the write at the step WriteSync and leaves the target as it
// was, with no temporary file; a flush of the directory that fails fails it
// at WriteDir, with the new file in place.
func TestWriteFileAtomicFlushesAsItsPersistSays(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	target := filepath.Join(dir, "policy.json")
	file, barrier, after := "file .policy-*.json while old", "barrier .policy-*.json while old", "dir "+dir+" while new"
	for _, tc := range []struct {
		kinds []string
		want  []string
	}{
		{nil, nil},
		{[]string{"file"}, []string{file}},
		{[]string{"dir"}, []string{after}},
		{[]string{"file", "dir"}, []string{file, after}},
		{[]string{"file", "barrier"}, []string{file, barrier}},
		{[]string{"file", "barrier", "dir"}, []string{file, barrier, after}},
	} {
		if err := os.WriteFile(target, []byte("old"), 0o600); err != nil {
			t.Fatal(err)
		}
		log := flushes{watch: target}
		if _, err := WriteFileAtomic(target, ".policy-*.json", []byte("new"), 0o600, only(log.persist(), tc.kinds...)); err != nil {
			t.Fatalf("%v: WriteFileAtomic: %v", tc.kinds, err)
		}
		if !slices.Equal(log.seen, tc.want) {
			t.Fatalf("a Persist of %v flushed %q, want %q", tc.kinds, log.seen, tc.want)
		}
		if got := content(t, target); got != "new" {
			t.Fatalf("%v: the target holds %q", tc.kinds, got)
		}
	}

	failed := errors.New("flush failed")
	for _, tc := range []struct {
		fail string
		step WriteStep
		held string
	}{{"file", WriteSync, "old"}, {"barrier", WriteSync, "old"}, {"dir", WriteDir, "newer"}} {
		if err := os.WriteFile(target, []byte("old"), 0o600); err != nil {
			t.Fatal(err)
		}
		log := flushes{watch: target, fail: tc.fail, failed: failed}
		step, err := WriteFileAtomic(target, ".policy-*.json", []byte("newer"), 0o600, log.persist())
		if step != tc.step || err != failed {
			t.Fatalf("a %s flush that fails: step %d, %v; want step %d and the error of the flush, as it is", tc.fail, step, err, tc.step)
		}
		if got := content(t, target); got != tc.held {
			t.Fatalf("after a %s flush that failed the target holds %q, want %q", tc.fail, got, tc.held)
		}
		if got := strings.Join(names(t, dir), " "); got != "policy.json" {
			t.Fatalf("after a %s flush that failed the directory holds %q, want no temporary file", tc.fail, got)
		}
	}
}

// TestOverwriteFilesAtomicFlushesOnceForAllItsFiles pins what a call that
// replaces several files costs: each file that changes is written to its
// temporary file and flushed, one barrier follows the last of them, all
// before the first rename, and each directory in which something changed is
// flushed once after the last one, however many files the call names. A
// file that already holds its bytes takes no part: with one of two files
// changed only that one is flushed, and a call that changes nothing calls
// no function at all. A file marked Remove is removed after the renames and
// before the directory is flushed, and one that is not there changes
// nothing. A flush that fails before the renames leaves every file as it
// was and names the file it was about; a directory that cannot be flushed
// is an error with the files in place.
func TestOverwriteFilesAtomicFlushesOnceForAllItsFiles(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	schema, indexes := filepath.Join(dir, "schema.json"), filepath.Join(dir, "indexes.json")
	set := func(s, x string) []Overwrite {
		return []Overwrite{{Path: schema, Data: []byte(s), Perm: 0o644}, {Path: indexes, Data: []byte(x), Perm: 0o644}}
	}
	run := func(name string, files []Overwrite, want ...string) {
		t.Helper()
		log := flushes{watch: schema}
		if at, err := OverwriteFilesAtomic(files, log.persist()); err != nil {
			t.Fatalf("%s: file %d: %v", name, at, err)
		}
		if !slices.Equal(log.seen, want) {
			t.Fatalf("%s flushed\n %q, want\n %q", name, log.seen, want)
		}
	}
	run("two new files", set("s1", "x1"),
		"file .schema.json.*.tmp while nothing", "file .indexes.json.*.tmp while nothing",
		"barrier .indexes.json.*.tmp while nothing", "dir "+dir+" while s1")
	run("the same two files", set("s1", "x1"))
	run("the second file changed", set("s1", "x2"),
		"file .indexes.json.*.tmp while s1", "barrier .indexes.json.*.tmp while s1", "dir "+dir+" while s1")
	run("the first file changed", set("s2", "x2"),
		"file .schema.json.*.tmp while s1", "barrier .schema.json.*.tmp while s1", "dir "+dir+" while s2")
	run("both changed", set("s3", "x3"),
		"file .schema.json.*.tmp while s2", "file .indexes.json.*.tmp while s2",
		"barrier .indexes.json.*.tmp while s2", "dir "+dir+" while s3")
	without := []Overwrite{{Path: schema, Data: []byte("s3"), Perm: 0o644}, {Path: indexes, Remove: true}}
	run("the second file removed, the first as it is", without, "dir "+dir+" while s3")
	if _, err := os.Stat(indexes); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the file marked Remove is still there: %v", err)
	}
	run("removed again", without)
	if got := strings.Join(names(t, dir), " "); got != "schema.json" {
		t.Fatalf("the directory holds %q, want the one file left", got)
	}

	failed := errors.New("flush failed")
	for _, tc := range []struct {
		fail     string
		at       int
		text     string
		replaced bool
	}{
		{"file", 0, "sync " + schema + ": flush failed", false},
		{"barrier", 1, "sync " + indexes + ": flush failed", false},
		{"dir", 2, "sync " + dir + ": flush failed", true},
	} {
		run("before the failure", set("old", "old"), "file .schema.json.*.tmp while s3", "file .indexes.json.*.tmp while s3",
			"barrier .indexes.json.*.tmp while s3", "dir "+dir+" while old")
		log := flushes{watch: schema, fail: tc.fail, failed: failed}
		at, err := OverwriteFilesAtomic(set("new", "new"), log.persist())
		if at != tc.at || !errors.Is(err, failed) || err.Error() != tc.text {
			t.Fatalf("a %s flush that fails: file %d, %v; want file %d and %q", tc.fail, at, err, tc.at, tc.text)
		}
		want := "old"
		if tc.replaced {
			want = "new"
		}
		if s, x := content(t, schema), content(t, indexes); s != want || x != want {
			t.Fatalf("after a %s flush that failed the files hold %q and %q, want %q", tc.fail, s, x, want)
		}
		if got := strings.Join(names(t, dir), " "); got != "indexes.json schema.json" {
			t.Fatalf("after a %s flush that failed the directory holds %q, want no temporary file", tc.fail, got)
		}
		run("to the state the next case starts from", set("s3", "s3"), "file .schema.json.*.tmp while "+want, "file .indexes.json.*.tmp while "+want,
			"barrier .indexes.json.*.tmp while "+want, "dir "+dir+" while s3")
	}

	// A file that cannot be written fails the call before any file of it is
	// replaced, and is named with its position.
	if runtime.GOOS != "windows" && os.Geteuid() != 0 {
		if err := os.Chmod(indexes, 0o444); err != nil {
			t.Fatal(err)
		}
		log := flushes{watch: schema}
		at, err := OverwriteFilesAtomic(set("s4", "x4"), log.persist())
		if want := "open " + indexes + ": permission denied"; at != 1 || err == nil || err.Error() != want {
			t.Fatalf("a second file that may not be written: file %d, %v; want file 1 and %q", at, err, want)
		}
		if got := content(t, schema); got != "s3" {
			t.Fatalf("the first file was replaced (%q) although the second could not be written", got)
		}
		if got := strings.Join(names(t, dir), " "); got != "indexes.json schema.json" {
			t.Fatalf("the directory holds %q, want no temporary file", got)
		}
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
