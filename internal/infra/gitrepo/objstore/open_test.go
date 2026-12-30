package objstore

import (
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// syncVanishedEntry is a directory entry whose file is gone by the time it
// is examined: an os.DirEntry of a file renamed away after the listing.
type syncVanishedEntry struct{ name string }

// Name returns the name the listing saw.
func (e syncVanishedEntry) Name() string { return e.name }

// IsDir reports a file, not a directory.
func (e syncVanishedEntry) IsDir() bool { return false }

// Type reports a regular file.
func (e syncVanishedEntry) Type() fs.FileMode { return 0 }

// Info fails with fs.ErrNotExist, as the lstat of a vanished file does.
func (e syncVanishedEntry) Info() (fs.FileInfo, error) {
	return nil, &fs.PathError{Op: "lstat", Path: e.name, Err: fs.ErrNotExist}
}

// TestStableFileInfosSkipsVanishedEntries checks the listing of objects/pack
// that handles read: an entry that vanished between the listing and its
// lstat is left out instead of failing the whole listing, a pack file
// without its index is left out, and a pack with its index stays, in either
// order of the entries. go-git took a failed listing for "no packs" and then
// missed every packed object for the rest of the handle's life.
func TestStableFileInfosSkipsVanishedEntries(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	// pack-2.pack has no index (being published, or half deleted).
	for _, name := range []string{"pack-1.idx", "pack-1.pack", "pack-2.pack"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	// A temp file renamed away between the listing and its lstat.
	entries = append(entries, syncVanishedEntry{name: "tmp_obj_123"})

	infos, err := stableFileInfos(entries)
	if err != nil {
		t.Fatalf("stableFileInfos: %v", err)
	}
	names := make([]string, 0, len(infos))
	for _, info := range infos {
		names = append(names, info.Name())
	}
	if strings.Join(names, " ") != "pack-1.idx pack-1.pack" {
		t.Fatalf("infos = %v", names)
	}

	// Entries not sorted by name: a pack before its index is still kept.
	reversed := make([]os.DirEntry, 0, len(entries))
	for i := len(entries) - 1; i >= 0; i-- {
		reversed = append(reversed, entries[i])
	}
	infos, err = stableFileInfos(reversed)
	if err != nil {
		t.Fatalf("stableFileInfos: %v", err)
	}
	names = names[:0]
	for _, info := range infos {
		names = append(names, info.Name())
	}
	if strings.Join(names, " ") != "pack-1.pack pack-1.idx" {
		t.Fatalf("infos of unsorted entries = %v", names)
	}
}
