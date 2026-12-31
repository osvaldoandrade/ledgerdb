package cli

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

// countingOverwriter is the fileOverwriter of a test that counts what goes
// through it, on top of the one of the process.
type countingOverwriter struct {
	fileOverwriter
	paths []string
}

// OverwriteFile records path and replaces the file.
func (o *countingOverwriter) OverwriteFile(ctx context.Context, path string, data []byte) error {
	o.paths = append(o.paths, path)
	return o.fileOverwriter.OverwriteFile(ctx, path, data)
}

// TestScaffoldForceReplacesItsFileAsAWhole checks `schema scaffold --force`
// now that it replaces its file through the atomic writer of the process
// and no longer truncates it in place: a reader that opened the schema
// before reads the old schema whole, where it found the file cut under it
// (what a crash of the command left too); and what a write in place gave
// stays: the mode of the file that existed, a file created with the mode
// of a new one, and a symbolic link at the path, which stays a link while
// the file it names is written. Without --force nothing goes through the
// writer.
func TestScaffoldForceReplacesItsFileAsAWhole(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "schemas", "users.json")
	files := &countingOverwriter{fileOverwriter: testDeps().Collections}
	ctx := context.Background()
	if err := writeScaffoldFile(ctx, files, path, "the old schema", false); err != nil {
		t.Fatal(err)
	}
	if len(files.paths) != 0 {
		t.Fatalf("a scaffold without --force went through the overwriter: %q", files.paths)
	}
	if err := os.Chmod(path, 0o600); err != nil {
		t.Fatal(err)
	}

	// Windows does not let a file be replaced while a reader holds it open
	// without sharing its removal; the rest of the test holds there too.
	var reader *os.File
	if runtime.GOOS != "windows" {
		var err error
		if reader, err = os.Open(path); err != nil {
			t.Fatal(err)
		}
		defer func() { _ = reader.Close() }()
	}
	if err := writeScaffoldFile(ctx, files, path, "the new schema", true); err != nil {
		t.Fatalf("--force: %v", err)
	}
	if len(files.paths) != 1 || files.paths[0] != path {
		t.Fatalf("--force went through the overwriter with %q, want once with %s", files.paths, path)
	}
	if got, err := os.ReadFile(path); err != nil || string(got) != "the new schema" {
		t.Fatalf("after --force the file holds %q (%v)", got, err)
	}
	if reader != nil {
		if got, err := io.ReadAll(reader); err != nil || string(got) != "the old schema" {
			t.Errorf("a reader that opened the schema before --force read %q (%v); want the old schema, whole", got, err)
		}
	}
	if runtime.GOOS != "windows" {
		if info, err := os.Stat(path); err != nil || info.Mode().Perm() != 0o600 {
			t.Errorf("after --force the file has mode %v (%v), want the 0600 it had", info.Mode().Perm(), err)
		}
	}

	// A file --force creates is a new file like any other.
	created := filepath.Join(dir, "out", "notes.json")
	if err := writeScaffoldFile(ctx, files, created, "created", true); err != nil {
		t.Fatalf("--force on a path without a file: %v", err)
	}
	fresh := filepath.Join(dir, "out", "fresh.json")
	if err := os.WriteFile(fresh, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	want, err := os.Stat(fresh)
	if err != nil {
		t.Fatal(err)
	}
	if info, err := os.Stat(created); err != nil || info.Mode() != want.Mode() {
		t.Errorf("a file --force created has mode %v (%v), want %v, that of a new file", info.Mode(), err, want.Mode())
	}
	if left, err := filepath.Glob(filepath.Join(dir, "*", ".*.tmp")); err != nil || len(left) != 0 {
		t.Errorf("--force left temporary files behind: %q (%v)", left, err)
	}

	if runtime.GOOS == "windows" {
		return // creating a symbolic link needs a privilege there
	}
	target, link := filepath.Join(dir, "elsewhere.json"), filepath.Join(dir, "link.json")
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}
	if err := writeScaffoldFile(ctx, files, link, "through the link", true); err != nil {
		t.Fatalf("--force through a link that points nowhere: %v", err)
	}
	if info, err := os.Lstat(link); err != nil || info.Mode()&os.ModeSymlink == 0 {
		t.Errorf("after --force the link is %v (%v), want it to stay a symbolic link", info.Mode(), err)
	}
	if got, err := os.ReadFile(target); err != nil || string(got) != "through the link" {
		t.Errorf("after --force the file the link names holds %q (%v)", got, err)
	}
}

// refusingOverwriter is a fileOverwriter that replaces nothing.
type refusingOverwriter struct{ err error }

// OverwriteFile fails with the error of the overwriter.
func (o refusingOverwriter) OverwriteFile(context.Context, string, []byte) error { return o.err }

// TestScaffoldForceNamesTheStepThatFailed checks the error of a --force
// whose file cannot be replaced: "write schema: " and the cause, as the
// write in place reported it, and the file that was there is untouched.
func TestScaffoldForceNamesTheStepThatFailed(t *testing.T) {
	path := filepath.Join(t.TempDir(), "users.json")
	if err := os.WriteFile(path, []byte("kept"), 0o644); err != nil {
		t.Fatal(err)
	}
	cause := &os.PathError{Op: "open", Path: path, Err: os.ErrPermission}
	err := writeScaffoldFile(context.Background(), refusingOverwriter{err: cause}, path, "new", true)
	if !errors.Is(err, os.ErrPermission) || err.Error() != "write schema: open "+path+": permission denied" {
		t.Fatalf("a --force that cannot replace its file: %v; want \"write schema: \" with the cause", err)
	}
	if got, _ := os.ReadFile(path); string(got) != "kept" {
		t.Errorf("the file holds %q after a --force that failed, want it untouched", got)
	}
}
