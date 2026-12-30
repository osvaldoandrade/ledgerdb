package domain

import (
	"testing"
	"time"
)

// TestRefConstants pins the names of the refs every layer shares and the
// age of a stale ref lock. The names are git's, part of the format on disk:
// a repository written by any release keeps its ledger on refs/heads/main
// and tracks its remote on refs/remotes/origin/main. The age is the one the
// git adapter takes a lock over at and the health report calls it stale
// from; `doctor` documents 30 seconds.
func TestRefConstants(t *testing.T) {
	t.Parallel()
	if MainRef != "refs/heads/main" || RemoteMainRef != "refs/remotes/origin/main" {
		t.Fatalf("MainRef = %q, RemoteMainRef = %q", MainRef, RemoteMainRef)
	}
	if StaleRefLockAge != 30*time.Second {
		t.Fatalf("StaleRefLockAge = %v, want 30s", StaleRefLockAge)
	}
}
