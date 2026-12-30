//go:build !windows

package remote

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"time"

	"golang.org/x/sys/unix"
)

// lockPackDir opens objects/pack of gitDir, takes its advisory lock
// (flock(2), exclusive), which puts the fetches of every process and of
// every origin of one process in line, and returns the names of the files
// the directory holds once the lock is taken, with the function that
// releases it. lockFetch says what two fetches that overlap do to each
// other.
//
// Guarantees: the lock costs a fetch nobody runs beside one system call:
// the directory is the one a fetch lists anyway, before it transfers
// anything, so that flushNewPacks knows what it added, and it is listed
// through the descriptor that holds the lock. The lock belongs to that
// descriptor: release closes it, and a process that dies releases it. A
// directory that cannot be opened (a repository without packs yet) or that
// its filesystem will not lock is fetched into without the lock, with what
// could be listed of it, as before: the lock narrows a window, and no
// fetch fails for want of it. A release of LedgerDB older than the lock,
// another tool, and a fetch on Windows (which locks no directory) fetch
// without it.
// Errors: the context's error when it ends while another fetch holds the
// lock; nothing is held then.
// Concurrency: blocks while another fetch of the repository runs, asking
// again after 1 ms, then twice as long each time up to 64 ms, until the
// lock is free or ctx ends: the wait a fetch already has behind another one
// of its own process (lockFetch).
// Why it asks again: flock cannot wait with a context, and an attempt that
// does not wait can be repeated until either ends.
// Why the directory and no lock file of its own: a file would be one more
// to open for every fetch, and one more to create in every repository; the
// directory is opened for its listing anyway.
//
// Time: O(f + a) | Space: O(f), where f is the number of files in
// objects/pack and a the attempts, each one system call: one, unless
// another fetch holds the lock.
func lockPackDir(ctx context.Context, gitDir string) (map[string]struct{}, func(), error) {
	files := make(map[string]struct{})
	dir, err := os.Open(filepath.Join(gitDir, "objects", "pack"))
	if err != nil {
		return files, func() {}, nil
	}
	for delay := time.Millisecond; ; delay = min(2*delay, 64*time.Millisecond) {
		err := unix.Flock(int(dir.Fd()), unix.LOCK_EX|unix.LOCK_NB)
		if !errors.Is(err, unix.EWOULDBLOCK) && !errors.Is(err, unix.EAGAIN) {
			break // taken, or not to be had on this filesystem
		}
		select {
		case <-ctx.Done():
			_ = dir.Close()
			return nil, nil, ctx.Err()
		case <-time.After(delay):
		}
	}
	names, _ := dir.Readdirnames(-1)
	for _, name := range names {
		files[name] = struct{}{}
	}
	return files, func() { _ = dir.Close() }, nil
}
