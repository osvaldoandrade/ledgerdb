package filesystem

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"
)

// TestMigrationFilesList pins what List returns: <RepoPath>/migrations and
// the name of every entry of it that is not a directory, in the order of the
// names, no names for a repository without the directory, and the operating
// system's error, unwrapped, for a directory that cannot be listed. The
// migration use case picks the migrations among these names, orders them
// itself and says what it was reading, so a refactor that returned paths,
// listed subdirectories, failed on a missing directory or wrapped the error
// would change which files it sees or the message it prints.
func TestMigrationFilesList(t *testing.T) {
	repo := t.TempDir()
	dir := filepath.Join(repo, "migrations")
	for _, name := range []string{"0002_b.json", "README.md", "0001_a.json", ".gitkeep"} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, name), []byte("{}"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Mkdir(filepath.Join(dir, "0003_dir.json"), 0o755); err != nil {
		t.Fatal(err)
	}
	want := []string{".gitkeep", "0001_a.json", "0002_b.json", "README.md"}
	if runtime.GOOS != "windows" {
		// A link counts as a file, wherever it points.
		if err := os.Symlink(t.TempDir(), filepath.Join(dir, "0004_link.json")); err != nil {
			t.Fatal(err)
		}
		want = []string{".gitkeep", "0001_a.json", "0002_b.json", "0004_link.json", "README.md"}
	}
	gotDir, got, err := MigrationFiles{RepoPath: repo}.List(context.Background())
	if err != nil || gotDir != dir || !reflect.DeepEqual(got, want) {
		t.Fatalf("List = %s, %q, %v; want %s, %q", gotDir, got, err, dir, want)
	}

	bare := t.TempDir()
	if gotDir, got, err := (MigrationFiles{RepoPath: bare}).List(context.Background()); gotDir != filepath.Join(bare, "migrations") || got != nil || err != nil {
		t.Fatalf("List without migrations/ = %s, %q, %v; want no names", gotDir, got, err)
	}

	blocked := t.TempDir()
	if err := os.WriteFile(filepath.Join(blocked, "migrations"), []byte("a file"), 0o644); err != nil {
		t.Fatal(err)
	}
	gotDir, got, err = MigrationFiles{RepoPath: blocked}.List(context.Background())
	if runtime.GOOS == "windows" {
		// Windows answers a directory listing of a regular file with "path
		// not found", which reads as fs.ErrNotExist: the file reads as a
		// missing migrations/, no names and no error.
		if gotDir != filepath.Join(blocked, "migrations") || got != nil || err != nil {
			t.Fatalf("List with a file named migrations (Windows) = %s, %q, %v; want no names", gotDir, got, err)
		}
		return
	}
	var pathErr *fs.PathError
	if !errors.As(err, &pathErr) || err.Error() != pathErr.Error() || errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("List with a file named migrations = %v", err)
	}
}

// TestMigrationFilesZeroValueListsTheWorkingDirectory pins what the zero
// value lists, as its comment says: an empty RepoPath names the working
// directory, so List returns the relative directory "migrations" and the
// files in it. The composition roots always set RepoPath to the path the
// driver resolved; a refactor that made the zero value fail, or list
// something else, would break the documented contract. The test changes the
// working directory (t.Chdir), so it cannot run in parallel.
func TestMigrationFilesZeroValueListsTheWorkingDirectory(t *testing.T) {
	work := t.TempDir()
	if err := os.Mkdir(filepath.Join(work, "migrations"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(work, "migrations", "0001_a.json"), []byte("{}"), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Chdir(work)
	if dir, names, err := (MigrationFiles{}).List(context.Background()); dir != "migrations" || !reflect.DeepEqual(names, []string{"0001_a.json"}) || err != nil {
		t.Fatalf("zero value List = %s, %q, %v; want migrations, [0001_a.json]", dir, names, err)
	}
}

// TestMigrationFilesRead pins that Read returns the file as it is, and the
// operating system's error, unwrapped, for a file that is gone. A migration
// is applied from these bytes, so a refactor that trimmed or re-encoded
// them would change what is applied.
func TestMigrationFilesRead(t *testing.T) {
	path := filepath.Join(t.TempDir(), "0001_a.json")
	content := " {\"collection\": \"a\"}\r\n"
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	if got, err := (MigrationFiles{}).Read(context.Background(), path); err != nil || string(got) != content {
		t.Fatalf("Read = %q, %v; want %q", got, err, content)
	}
	missing := filepath.Join(t.TempDir(), "gone.json")
	_, err := MigrationFiles{}.Read(context.Background(), missing)
	var pathErr *fs.PathError
	if !errors.As(err, &pathErr) || err.Error() != pathErr.Error() || !errors.Is(err, fs.ErrNotExist) || pathErr.Path != missing {
		t.Fatalf("Read of a missing file = %v", err)
	}
}

// TestMigrationFilesWithSchemaFile pins the temporary schema file: named
// ledgerdb-migrate-*.json in the system's temporary directory, holding the
// schema byte for byte while use runs, removed when use returns, also when
// it fails, use's error returned as it is; and the error when the file
// cannot be created. A refactor that left the file behind or swallowed use's
// error would litter the temporary directory or hide a failure of use. No
// production code calls WithSchemaFile, since a migration hands its schema
// to the collection applier as bytes: the method stays because this test
// pins it. The test points TMPDIR, TMP and TEMP at a directory of its own
// with t.Setenv (so it cannot run in parallel), and is skipped where
// os.TempDir ignores them.
func TestMigrationFilesWithSchemaFile(t *testing.T) {
	tmp := t.TempDir()
	for _, key := range []string{"TMPDIR", "TMP", "TEMP"} {
		t.Setenv(key, tmp)
	}
	if filepath.Clean(os.TempDir()) != tmp {
		t.Skipf("cannot redirect the temporary directory on this system: %s", os.TempDir())
	}
	schema := []byte("{ \"type\" : \"object\" }\n")
	failed := errors.New("applier failed")
	for _, useErr := range []error{nil, failed} {
		var seen string
		err := MigrationFiles{}.WithSchemaFile(context.Background(), schema, func(path string) error {
			seen = path
			data, err := os.ReadFile(path)
			if err != nil || string(data) != string(schema) {
				t.Errorf("schema file holds %q (%v), want %q", data, err, schema)
			}
			return useErr
		})
		if err != useErr {
			t.Fatalf("WithSchemaFile = %v, want %v", err, useErr)
		}
		if filepath.Dir(seen) != tmp || !strings.HasPrefix(filepath.Base(seen), "ledgerdb-migrate-") || !strings.HasSuffix(seen, ".json") {
			t.Fatalf("schema file %s is not ledgerdb-migrate-*.json in %s", seen, tmp)
		}
		if left, err := os.ReadDir(tmp); err != nil || len(left) != 0 {
			t.Fatalf("temporary files left behind: %v (%v)", left, err)
		}
	}

	missing := filepath.Join(tmp, "missing")
	for _, key := range []string{"TMPDIR", "TMP", "TEMP"} {
		t.Setenv(key, missing)
	}
	called := false
	err := MigrationFiles{}.WithSchemaFile(context.Background(), schema, func(string) error {
		called = true
		return nil
	})
	if called || !errors.Is(err, fs.ErrNotExist) || !strings.HasPrefix(err.Error(), "create temp schema: ") {
		t.Fatalf("WithSchemaFile without a temporary directory = %v (use called: %v)", err, called)
	}
}

// TestMigrationFilesHonourTheirContext checks that List and Read stop on a
// context that has ended, with the context's error itself and nothing read:
// an apply that is interrupted stops between two migration files. List
// still names the directory, as it does with every error. WithSchemaFile
// creates no file then.
func TestMigrationFilesHonourTheirContext(t *testing.T) {
	repo := t.TempDir()
	path := filepath.Join(repo, "migrations", "0001_a.json")
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("{}"), 0o644); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if dir, names, err := (MigrationFiles{RepoPath: repo}).List(ctx); dir != filepath.Dir(path) || names != nil || err != context.Canceled {
		t.Fatalf("List with a canceled context = %q, %q, %v; want the directory, no names and context.Canceled itself", dir, names, err)
	}
	if data, err := (MigrationFiles{RepoPath: repo}).Read(ctx, path); data != nil || err != context.Canceled {
		t.Fatalf("Read with a canceled context = %q, %v; want nothing and context.Canceled itself", data, err)
	}
	used := false
	if err := (MigrationFiles{}).WithSchemaFile(ctx, []byte("{}"), func(string) error { used = true; return nil }); err != context.Canceled || used {
		t.Fatalf("WithSchemaFile with a canceled context = %v, file handed out: %v; want context.Canceled itself and no file", err, used)
	}
}
