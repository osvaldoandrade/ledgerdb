//go:build windows

package gitrepo

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

// Go opens files without FILE_SHARE_DELETE: while a reader holds the ref
// open, renaming the lock onto it fails until the reader closes it.
func TestRenameSharedWaitsForAReaderToClose(t *testing.T) {
	dir := t.TempDir()
	lock, ref := filepath.Join(dir, "main.lock"), filepath.Join(dir, "main")
	if err := os.WriteFile(lock, []byte("new\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(ref, []byte("old\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	reader, err := os.Open(ref)
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		time.Sleep(30 * time.Millisecond)
		_ = reader.Close()
	}()
	if err := renameShared(lock, ref); err != nil {
		t.Fatalf("renameShared: %v", err)
	}
	if data, err := os.ReadFile(ref); err != nil || string(data) != "new\n" {
		t.Fatalf("ref = %q, %v", data, err)
	}
}
