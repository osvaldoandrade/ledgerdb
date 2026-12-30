//go:build darwin

package objstore

import (
	"errors"
	"os"
	"syscall"

	"golang.org/x/sys/unix"
)

// syncWriteout pushes f's data and metadata to the device without flushing
// the drive's write cache. On darwin fsync(2) is exactly that, while
// os.File.Sync issues F_FULLFSYNC (a full drive-cache flush, ~6-12 ms on Apple
// SSDs). Objects pay the cheap writeout; one barrier per write orders them.
//
// Errors: the error of fsync(2), as it is; an interrupted call is retried.
//
// Time: O(1) | Space: O(1): one system call, more if interrupted.
func syncWriteout(f *os.File) error {
	for {
		err := syscall.Fsync(int(f.Fd()))
		if !errors.Is(err, syscall.EINTR) {
			return err
		}
	}
}

// syncBarrier issues F_BARRIERFSYNC through a file on the volume: everything
// written out before it is persisted before anything written after it (see
// fcntl(2): "execute operations of phase one, then fsync(2) each FD and issue
// a single barrier. Finally execute operations of phase two."). Phase one is
// staging the objects, phase two is renaming them into place; durability
// itself comes from the F_FULLFSYNC the ref update performs once it has
// moved the ref (RefTxn.Commit). Filesystems without barrier support get a
// full flush instead.
//
// Errors: the error of opening path; the error of the full flush when the
// barrier failed, as it is (an interrupted barrier is retried).
//
// Time: O(1) | Space: O(1): three or four system calls.
func syncBarrier(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	for {
		_, err = unix.FcntlInt(f.Fd(), unix.F_BARRIERFSYNC, 0)
		if !errors.Is(err, syscall.EINTR) {
			break
		}
	}
	if err == nil {
		return nil
	}
	return f.Sync()
}
