package gitrepo

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"

	"github.com/go-git/go-git/v5/plumbing"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/objstore"
)

// The flushes of a sync, all through the flush primitives of the runtime
// (Runtime.durability, Runtime.flushFile), which a test replaces to count
// them:
//
//   - a replay is a write of its store and follows its durability, with the
//     protocol of a document write (objstore): under full and ordered
//     every loose object it wrote is written out, with its directories,
//     before the ref update that publishes them orders all of it with one
//     barrier and, under full, flushes the device once; under relaxed
//     nothing is flushed (flushReplayed, and the update of main in
//     integration.MoveMain);
//   - the packs a fetch wrote are flushed to the device, file by file, at
//     every durability, as they always were: they are no write of the
//     store, and the tracking ref go-git moves next to them names them at
//     once (the fetch of package remote does it, with Runtime.flushFile).

// flushReplayed writes out the loose objects a replay wrote, then the
// directories that hold them, before main is moved to reference them, so a
// crash cannot leave main pointing at objects that never reached the disk.
// A hash without a loose file (the object is in a pack) is skipped. With
// synced false (relaxed durability) it does nothing.
//
// Guarantees: the objects are handed to the device but its cache is not
// flushed here: the update of main that follows orders them before the ref
// with its barrier and, under full durability, flushes the device once,
// which makes objects and ref durable together, as in a document write.
// Errors: "sync <path>: ..." when an object cannot be written out; the
// error of opening it, unless the file does not exist. The directory
// writeouts are best effort, their errors dropped: the files themselves are
// written out, and a directory that cannot be must not fail the sync.
// Concurrency: no lock; the files are only read.
// Why nothing on Windows: objects are read-only files and Windows cannot
// flush a read-only handle; NTFS journals the metadata.
//
// Time: O(o) | Space: O(o), where o is len(hashes): one open and one
// writeout per object, one writeout per directory.
func (rt *Runtime) flushReplayed(gitDir string, hashes []plumbing.Hash, synced bool) error {
	if !synced || runtime.GOOS == "windows" {
		return nil
	}
	dirs := make(map[string]struct{})
	for _, hash := range hashes {
		name := hash.String()
		objectPath := filepath.Join(gitDir, "objects", name[:2], name[2:])
		if err := objstore.FlushPath(objectPath, rt.durability.Writeout); err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return err
		}
		dirs[filepath.Dir(objectPath)] = struct{}{}
	}
	for dir := range dirs {
		_ = rt.durability.Dir(dir)
	}
	if len(dirs) > 0 {
		_ = rt.durability.Dir(filepath.Join(gitDir, "objects"))
	}
	return nil
}
