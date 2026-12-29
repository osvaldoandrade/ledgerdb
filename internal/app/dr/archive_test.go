package dr

import (
	"io/fs"
	"runtime"
	"strings"
	"testing"
)

// TestCheckEntryName checks that checkEntryName accepts the names a backup
// writes and refuses every name that could escape the extraction directory
// or read differently on another system: empty, ".", "..", absolute, with
// empty, "." or ".." elements, a trailing slash, a backslash or a NUL.
// Restore extracts entries under these names, so a name let through is a
// path traversal.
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

// TestCheckEntryNameWindowsSpecific checks, on Windows only, that names the
// system cannot hold as a local path (a reserved device name, a colon) are
// refused too, so a restore cannot write to a device or an alternate data
// stream.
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

// TestValidPathMatchesFSValidPath pins that validPath, which this package
// keeps because it may not import io/fs, accepts exactly the names
// fs.ValidPath accepts, "." aside (checkEntryName has always refused it).
func TestValidPathMatchesFSValidPath(t *testing.T) {
	names := []string{
		"", ".", "..", "...", "a", "a/b", "a/b/c.json", "/a", "a/", "/", "//", "a//b",
		"./a", "a/.", "a/./b", "../a", "a/..", "a/../b", "a/.../b", ".a", "a.", "..a",
		`a\b`, "a\x00b", "repo/collections/数据/schema.json", "\xff", "a/\xc3", "a b/c d",
		strings.Repeat("m", 300), strings.Repeat("a/", 50) + "z",
	}
	for _, name := range names {
		if got, want := validPath(name), fs.ValidPath(name) && name != "."; got != want {
			t.Errorf("validPath(%q) = %v, want %v", name, got, want)
		}
	}
}
