package objstore

import "os"

// File returns the open file the lock is held on, for the caller to hand to
// a process it starts: the lock belongs to the open file, not to the
// process, so a child that inherits the file keeps the repository locked
// until this process unlocks it or, when this process dies first, until the
// last process that inherited the file is gone. Maintenance hands it to the
// git it runs (gitexec.Call.Lock).
//
// Guarantees: nil for a nil lock and for one that was released.
// Requires: the caller neither closes the file nor locks through it.
func (l *RepoLock) File() *os.File {
	if l == nil {
		return nil
	}
	return l.lock.file
}
