package domain

import "time"

// The refs of a repository that more than one layer names: the git adapter
// reads and moves them, the health report and the statistics compare them.
// Their names are git's, so they are part of the format on disk.
const (
	// MainRef is the branch that holds the ledger: every write moves it, and
	// nothing else is the history of the documents.
	MainRef = "refs/heads/main"
	// RemoteMainRef is origin's main as the last fetch or push left it: the
	// remote-tracking ref MainRef is compared with.
	RemoteMainRef = "refs/remotes/origin/main"
)

// StaleRefLockAge is how old a "<ref>.lock" file must be before it counts as
// abandoned by a writer that crashed: a writer holds a ref lock for the
// milliseconds its objects take to reach the disk. The git adapter takes a
// lock of that age over, and the health report calls it stale from the same
// age on, so the two never disagree about one lock.
const StaleRefLockAge = 30 * time.Second
