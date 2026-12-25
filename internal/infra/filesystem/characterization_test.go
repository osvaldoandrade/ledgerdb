package filesystem

import (
	"bytes"
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

// TestReadSchemaReturnsTheFileBytes pins that ReadSchema hands back the file
// exactly as it is on disk: no trimming, no line ending or encoding change,
// no check that it is JSON, and an empty file is an empty result without an
// error. `collection apply` trims the bytes and checks them itself, and
// reports an empty or malformed file (one that starts with a byte order mark,
// for instance) with its own error, "schema is not valid JSON". A refactor
// that trimmed, validated or re-encoded here would change which files are
// accepted, which error the user reads, or the bytes stored as schema.json.
func TestReadSchemaReturnsTheFileBytes(t *testing.T) {
	tests := []struct {
		name    string
		content []byte
	}{
		{"a schema", []byte("{\n  \"type\": \"object\"\n}\n")},
		{"surrounding white space", []byte("  \n{}\n\n  ")},
		{"Windows line endings", []byte("{\r\n}\r\n")},
		{"a byte order mark", []byte("\xef\xbb\xbf{}")},
		{"not JSON", []byte("this is not a schema")},
		{"bytes that are not text", []byte{0x00, 0xff, 0x80, 0x0a}},
		{"empty file", []byte{}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "schema.json")
			if err := os.WriteFile(path, tc.content, 0o644); err != nil {
				t.Fatalf("WriteFile: %v", err)
			}
			got, err := (SchemaSource{}).ReadSchema(context.Background(), path)
			if err != nil {
				t.Fatalf("ReadSchema error = %v", err)
			}
			if !bytes.Equal(got, tc.content) {
				t.Fatalf("ReadSchema = %q, want %q", got, tc.content)
			}
		})
	}
}

// TestReadSchemaMissingFile pins the error for a schema file that does not
// exist, also when a directory on the way is missing or the path is empty: no
// data, and the text "read schema: " followed by the error of the operating
// system for opening that path ("open <path>: no such file or directory" on
// POSIX systems). The cause stays wrapped: errors.Is matches fs.ErrNotExist
// and errors.As finds the *fs.PathError with the path as it was given.
// `collection apply --schema <missing file>` prints this text, so a refactor
// that changed the prefix, wrapped the cause as plain text, or resolved the
// path before opening it would change the message and what callers can match.
func TestReadSchemaMissingFile(t *testing.T) {
	dir := t.TempDir()
	tests := []struct{ name, path string }{
		{"missing file", filepath.Join(dir, "missing.json")},
		{"missing directory", filepath.Join(dir, "no-such-dir", "schema.json")},
		{"empty path", ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			path := tc.path
			data, err := (SchemaSource{}).ReadSchema(context.Background(), path)
			if err == nil {
				t.Fatalf("ReadSchema(%q) = %q, nil; want an error", path, data)
			}
			if data != nil {
				t.Errorf("data = %q, want nil with the error", data)
			}
			if !errors.Is(err, fs.ErrNotExist) {
				t.Errorf("errors.Is(err, fs.ErrNotExist) = false for %q", err)
			}
			var pathErr *fs.PathError
			if !errors.As(err, &pathErr) {
				t.Fatalf("no *fs.PathError in %#v", err)
			}
			if pathErr.Op != "open" || pathErr.Path != path {
				t.Errorf("PathError = {Op: %q, Path: %q}, want {open, %q}", pathErr.Op, pathErr.Path, path)
			}
			if want := "read schema: " + pathErr.Error(); err.Error() != want {
				t.Errorf("error = %q, want %q", err, want)
			}
			if want := "read schema: open " + path + ": "; !strings.HasPrefix(err.Error(), want) {
				t.Errorf("error = %q, want it to start with %q", err, want)
			}
			if runtime.GOOS != "windows" {
				if want := "read schema: open " + path + ": no such file or directory"; err.Error() != want {
					t.Errorf("error = %q, want %q", err, want)
				}
			}
		})
	}
}

// TestReadSchemaOnADirectory pins that a path that is a directory is an
// error, with the same "read schema: " prefix and the *fs.PathError of the
// operating system inside, and is not reported as a missing file. A refactor
// that listed the directory, or looked for a schema file inside it, would
// change what `collection apply --schema <dir>` does.
func TestReadSchemaOnADirectory(t *testing.T) {
	dir := t.TempDir()
	data, err := (SchemaSource{}).ReadSchema(context.Background(), dir)
	if err == nil {
		t.Fatalf("ReadSchema(%q) = %q, nil; want an error", dir, data)
	}
	if data != nil {
		t.Errorf("data = %q, want nil with the error", data)
	}
	if errors.Is(err, fs.ErrNotExist) {
		t.Errorf("a directory is reported as missing: %q", err)
	}
	var pathErr *fs.PathError
	if !errors.As(err, &pathErr) {
		t.Fatalf("no *fs.PathError in %#v", err)
	}
	if pathErr.Path != dir {
		t.Errorf("PathError.Path = %q, want %q", pathErr.Path, dir)
	}
	if want := "read schema: " + pathErr.Error(); err.Error() != want {
		t.Errorf("error = %q, want %q", err, want)
	}
	if runtime.GOOS != "windows" {
		if want := "read schema: read " + dir + ": is a directory"; err.Error() != want {
			t.Errorf("error = %q, want %q", err, want)
		}
	}
}

// TestReadSchemaWithoutPermission pins that a file that cannot be read is
// reported like the other failures, "read schema: open <path>: permission
// denied", and that errors.Is matches fs.ErrPermission. A refactor that
// replaced the wrapped cause by its text would lose that match. It is skipped
// where permission bits do not stop a read (Windows, or running as root).
func TestReadSchemaWithoutPermission(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("permission bits do not stop a read on Windows")
	}
	path := filepath.Join(t.TempDir(), "schema.json")
	if err := os.WriteFile(path, []byte("{}"), 0o000); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if _, err := os.ReadFile(path); err == nil {
		t.Skip("this user can read a file without permission bits")
	}
	data, err := (SchemaSource{}).ReadSchema(context.Background(), path)
	if err == nil {
		t.Fatalf("ReadSchema = %q, nil; want an error", data)
	}
	if data != nil {
		t.Errorf("data = %q, want nil with the error", data)
	}
	if !errors.Is(err, fs.ErrPermission) {
		t.Errorf("errors.Is(err, fs.ErrPermission) = false for %q", err)
	}
	if want := "read schema: open " + path + ": permission denied"; err.Error() != want {
		t.Errorf("error = %q, want %q", err, want)
	}
}

// TestReadSchemaChecksTheContextFirst pins that a context that is already
// done wins over everything else: ReadSchema returns the context's own error,
// unwrapped and without the "read schema: " prefix, and no data, whether the
// file exists or not. A refactor that read the file first, or wrapped the
// context error like the others, would change what a cancelled command
// reports.
func TestReadSchemaChecksTheContextFirst(t *testing.T) {
	dir := t.TempDir()
	existing := filepath.Join(dir, "schema.json")
	if err := os.WriteFile(existing, []byte("{}"), 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	missing := filepath.Join(dir, "missing.json")

	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	expired, cancelExpired := context.WithDeadline(context.Background(), time.Unix(0, 0))
	defer cancelExpired()

	tests := []struct {
		name string
		ctx  context.Context
		path string
		want error
	}{
		{"cancelled, existing file", cancelled, existing, context.Canceled},
		{"cancelled, missing file", cancelled, missing, context.Canceled},
		{"deadline passed, existing file", expired, existing, context.DeadlineExceeded},
		{"deadline passed, missing file", expired, missing, context.DeadlineExceeded},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			data, err := (SchemaSource{}).ReadSchema(tc.ctx, tc.path)
			if err != tc.want {
				t.Fatalf("error = %v, want %v itself", err, tc.want)
			}
			if data != nil {
				t.Fatalf("data = %q, want nil", data)
			}
		})
	}
}
