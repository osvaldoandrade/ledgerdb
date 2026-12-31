package maint

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/objstore"
)

// orphanKinds are the files RemoveOrphanPacks deletes when the counterpart
// file of their pack is missing, by extension, with the companion files of
// the same pack it deletes after them. Read-only.
//
// Why an array and not a map: the linker lays an array of constants out,
// while a map is built when the process starts, by every process, for a
// table only a maintenance run reads.
var orphanKinds = [...]orphanKind{
	{".pack", ".idx", []string{".rev", ".bitmap", ".mtimes", ".promisor"}},
	{".idx", ".pack", []string{".rev", ".bitmap", ".mtimes"}},
}

// orphanKind is a row of orphanKinds: the extension of a file of a pack,
// that of the file it is useless without, and those of the files that go
// with it.
type orphanKind struct {
	ext, counterpart string
	companions       []string
}

// RemoveOrphanPacks deletes the files packs left under packDir without their
// counterpart and last modified before cutoff: every pack-<40 hex>.pack that
// has no .idx, and every pack-<40 hex>.idx that has no .pack, each with the
// companion files of its pack (orphanKinds). It returns how many pack files
// and indexes it deleted. remove deletes one file: the runtime that calls
// gives its own, so that a deletion fails where its tests make it fail.
//
// No reader uses one without the other (git and packread list packs by their
// index and skip an index whose pack file is missing; go-git handles skip a
// pack file without its index, see objstore.StableDirFS), and neither git
// repack nor compaction lists them, so nothing else ever deletes them.
// Compactions leave them behind on Windows: a reader that has the index of a
// merged pack open keeps it from being deleted with its pack file, and earlier
// versions deleted the index of a pack file another process had open.
//
// A recent one may belong to a pack that is still being written. git renames
// a new pack file into place before its index, while ledgerdb (packwrite,
// compaction) and go-git (fetch, which takes no repository lock) publish the
// index first, so a fresh index without its pack file can be a write in
// progress. The age floor (OrphanPackExpire, an hour) is what makes deleting
// them safe: writers publish both files of a pack within moments of writing
// them. A pack with a .keep file is left alone whatever its age: git creates
// the .keep of a pack it receives (fetch, push) before it renames the pack
// file into place, and deletes it once the refs point into the pack.
//
// Guarantees: a pack whose two files are both present is never touched, nor
// is anything that is not a regular file; a counterpart renamed into place
// after the listing is seen (each candidate is checked again just before it
// is deleted).
// Errors: that of listing packDir, wrapped; a missing directory deletes
// nothing and is not an error, nor is a file that cannot be deleted: it is
// left for the next run.
// Concurrency: runs under the exclusive repository lock, like every deletion
// of maintenance; the age floor protects the writers that take no lock.
//
// Time: O(n·log n) | Space: O(n), where n is the number of entries in
// packDir: one sorted listing, a set of the names, and two stats per
// candidate.
func RemoveOrphanPacks(packDir string, cutoff time.Time, remove func(path string) error) (int, error) {
	entries, err := os.ReadDir(packDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, nil
		}
		return 0, fmt.Errorf("read pack directory: %w", err)
	}
	names := make(map[string]bool, len(entries))
	for _, entry := range entries {
		names[entry.Name()] = true
	}
	removed := 0
	for _, entry := range entries {
		ext := filepath.Ext(entry.Name())
		name := strings.TrimSuffix(entry.Name(), ext)
		at := slices.IndexFunc(orphanKinds[:], func(k orphanKind) bool { return k.ext == ext })
		if at < 0 || !objstore.IsPackBaseName(name) || names[name+orphanKinds[at].counterpart] || names[name+".keep"] {
			continue
		}
		kind := orphanKinds[at]
		info, err := entry.Info()
		if err != nil || !info.Mode().IsRegular() || !info.ModTime().Before(cutoff) {
			continue // removed since the listing, not a file, or recent
		}
		base := filepath.Join(packDir, name)
		// The counterpart may have been renamed into place since the listing.
		if _, err := os.Lstat(base + kind.counterpart); !errors.Is(err, os.ErrNotExist) {
			continue
		}
		if removeLeftover(base, ext, kind.companions, remove) {
			removed++
		}
	}
	return removed, nil
}

// removeLeftover deletes base+ext, then the companion files of its pack,
// each with remove, and reports whether it deleted base+ext. When that file
// cannot be deleted (on
// Windows, another process has it open), nothing else is: the next
// maintenance run finds the same leftover and tries again. A companion that
// is absent or cannot be deleted is passed over.
//
// Why the chmod on Windows: it refuses to delete a read-only file, and git
// writes the files of a pack read-only.
//
// Time: O(c) | Space: O(c), where c is len(companions).
func removeLeftover(base, ext string, companions []string, remove func(path string) error) bool {
	for i, e := range append([]string{ext}, companions...) {
		path := base + e
		if runtime.GOOS == "windows" {
			_ = os.Chmod(path, 0o644)
		}
		if err := remove(path); err != nil && i == 0 {
			return false
		}
	}
	return true
}
