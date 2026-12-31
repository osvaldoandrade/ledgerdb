package gitrepo

import (
	"os"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/platform"
)

// This file says how the small files next to a repository are made durable
// (platform.Persist), from the flush primitives of the runtime, so that a
// test that replaces the primitives sees every flush of every one of them.

// persistConfig returns how a write of the configuration of a repository is
// made durable at durability: db.yaml as `init` and `migrate apply` write
// it, schema.json and indexes.json at every level, and policy.json under
// full. It is the protocol of a document write at the same level (package
// objstore), with the same primitives.
//
// Requires: durability was parsed (domain.ParseDurability).
// Guarantees, by level, for the files one call of the store writes:
//   - full: once the call returns nil the files it wrote survive a power
//     loss, and a power loss before that leaves each file old or new, never
//     empty or torn. Each new file is written out, one barrier orders all
//     of them before their renames, and the device is flushed once, through
//     the directory, after the last rename. The price is that one flush of
//     the device for the whole call (milliseconds; F_FULLFSYNC on darwin),
//     whether the call replaces one file or two.
//   - ordered: a crash or a power loss leaves each file old or new, never
//     empty or torn, and may lose the write. The files are written out and
//     ordered before their renames by the barrier; nothing flushes the
//     device and the directory is not flushed. (Elsewhere than on darwin a
//     writeout is an fsync, which flushes the device: one for each file.)
//   - relaxed: no flush. A crash of the process leaves each file old or
//     new; what a power loss leaves is the file system's to say.
//
// At every level a file that already holds its bytes is not written, and a
// call that changes no file flushes nothing (platform.OverwriteFilesAtomic),
// full included: such a file is as durable as the write that put its bytes
// there made it, and no more. A file written under relaxed, or by another
// program, and applied again under full is not flushed by that second call.
// That is the price of an apply that costs nothing when nothing changes,
// which every start of an application relies on.
// Concurrency: reads the primitives of rt, which never change while writes
// run.
func (rt *Runtime) persistConfig(durability domain.Durability) platform.Persist {
	switch durability {
	case domain.DurabilityRelaxed:
		return platform.Persist{}
	case domain.DurabilityOrdered:
		return platform.Persist{File: rt.durability.Writeout, Barrier: rt.durability.Barrier}
	}
	return platform.Persist{File: rt.durability.Writeout, Barrier: rt.durability.Barrier, Dir: rt.durability.FullDir}
}

// persistFile returns how the files platform.WriteFileAtomic writes as a
// new file are flushed: the file is flushed to the device before its
// rename (os.File.Sync, or what a test put in its place), so the name never
// points at content that is not there. With dir the directory is flushed
// after the rename as well, on a best-effort basis: the rename already
// happened, and a flush that fails cannot undo it, so its error is dropped.
//
// The maintenance record and a repaired or cloned db.yaml flush both, at
// every durability; the policy of a collection, below full durability, the
// file only.
//
// Time: O(1) | Space: O(1) to build. The returned functions: O(1) | O(1),
// one flush of the device each.
func (rt *Runtime) persistFile(dir bool) platform.Persist {
	persist := platform.Persist{File: rt.flushFile}
	if dir {
		flush := rt.durability.FullDir
		persist.Dir = func(dir string) error {
			_ = flush(dir)
			return nil
		}
	}
	return persist
}

// flushFile flushes f to the device with the primitive of rt, os.File.Sync
// when rt holds none.
//
// Time: O(1) | Space: O(1): one flush of the device.
func (rt *Runtime) flushFile(f *os.File) error {
	if rt.syncFile != nil {
		return rt.syncFile(f)
	}
	return f.Sync()
}

// persistEntered returns persist for a write into a directory the caller
// has just created: before persist.Dir flushes the device, the directories
// of entered, each of which got a new entry by that creation, are written
// out, or the files would be durable in a directory that is not. Without a
// flush of the directory (below full durability), and with nothing
// entered, persist comes back as it is: a write into a directory that was
// there pays nothing.
//
// Errors: persist.Dir then fails with the error of the first writeout that
// failed, as it is, before the device is flushed.
//
// Time: O(1) | Space: O(1) to build. The returned Dir: one writeout for each
// directory of entered, then the flush it had.
func (rt *Runtime) persistEntered(persist platform.Persist, entered []string) platform.Persist {
	flush := persist.Dir
	if flush == nil || len(entered) == 0 {
		return persist
	}
	writeout := rt.durability.Dir
	persist.Dir = func(dir string) error {
		for _, parent := range entered {
			if err := writeout(parent); err != nil {
				return err
			}
		}
		return flush(dir)
	}
	return persist
}
