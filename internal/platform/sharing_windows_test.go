//go:build windows

package platform

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

// TestRenameSharedWaitsForAReaderToClose checks that RenameShared retries
// until a reader of the ref lets go. Go opens files without
// FILE_SHARE_DELETE: while a reader holds the ref open, renaming the lock
// onto it fails until the reader closes it, here after 30 ms, on a
// goroutine of the test. The ref must then hold the lock's content. Without
// the retries a write on Windows would fail whenever another process reads
// main at the wrong moment.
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
	if err := RenameShared(lock, ref); err != nil {
		t.Fatalf("RenameShared: %v", err)
	}
	if data, err := os.ReadFile(ref); err != nil || string(data) != "new\n" {
		t.Fatalf("ref = %q, %v", data, err)
	}
}
