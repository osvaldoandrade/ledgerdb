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
// Guarantees, by level, for the files of one call of the store:
//   - full: once the call returns nil the files survive a power loss, and a
//     power loss before that leaves each file old or new, never empty or
//     torn. Each new file is written out, one barrier orders all of them
//     before their renames, and the device is flushed once, through the
//     directory, after the last rename. The price is that one flush of the
//     device for the whole call (milliseconds; F_FULLFSYNC on darwin),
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
// call that changes no file flushes nothing (platform.OverwriteFilesAtomic).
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
