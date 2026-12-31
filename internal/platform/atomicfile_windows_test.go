//go:build windows

package platform

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// TestAtomicWritersWaitForAReaderToClose checks that a reader of a file
// does not fail the writer that replaces or removes it. Go opens files
// without FILE_SHARE_DELETE: while another handle has db.yaml open, as the
// start-up of every other process of LedgerDB has for a moment, Windows
// refuses to rename a file over it and to remove it. Both writers wait for
// the reader to let go, here after 30 ms, on a goroutine of the test, where
// a plain rename failed `migrate apply` and `collection apply` at once.
func TestAtomicWritersWaitForAReaderToClose(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "db.yaml")
	// held gives target the bytes "old" and opens it for reading, for 30 ms.
	held := func() {
		t.Helper()
		if err := os.WriteFile(target, []byte("old"), 0o644); err != nil {
			t.Fatal(err)
		}
		reader, err := os.Open(target)
		if err != nil {
			t.Fatal(err)
		}
		go func() {
			time.Sleep(30 * time.Millisecond)
			_ = reader.Close()
		}()
	}

	held()
	if step, err := WriteFileAtomic(target, "db.yaml.tmp-*", []byte("new"), 0o644, Persist{}); err != nil {
		t.Fatalf("WriteFileAtomic over a file that is being read: step %d, %v", step, err)
	}
	if got := content(t, target); got != "new" {
		t.Fatalf("after WriteFileAtomic the file holds %q", got)
	}

	held()
	if at, err := OverwriteFilesAtomic([]Overwrite{{Path: target, Data: []byte("newer"), Perm: 0o644}}, Persist{}); err != nil {
		t.Fatalf("OverwriteFilesAtomic over a file that is being read: file %d, %v", at, err)
	}
	if got := content(t, target); got != "newer" {
		t.Fatalf("after OverwriteFilesAtomic the file holds %q", got)
	}

	held()
	if at, err := OverwriteFilesAtomic([]Overwrite{{Path: target, Remove: true}}, Persist{}); err != nil {
		t.Fatalf("OverwriteFilesAtomic removing a file that is being read: file %d, %v", at, err)
	}
	if _, err := os.Stat(target); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the file marked Remove is still there: %v", err)
	}
	if got := names(t, dir); len(got) != 0 {
		t.Fatalf("the directory holds %q, want nothing left", got)
	}
}
