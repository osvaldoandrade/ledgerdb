//go:build !darwin

package objstore

import "os"

// syncWriteout makes f durable. Outside darwin fsync (FlushFileBuffers on
// Windows) already flushes the device cache, and a writeout-only variant
// (sync_file_range) would not persist the metadata of new files, so every
// object pays a full fsync.
//
// Errors: the error of os.File.Sync, as it is.
//
// Time: O(1) | Space: O(1): one system call.
func syncWriteout(f *os.File) error {
	return f.Sync()
}

// syncBarrier is a no-op: every syncWriteout was already a full flush.
//
// Time: O(1) | Space: O(1).
func syncBarrier(string) error {
	return nil
}
