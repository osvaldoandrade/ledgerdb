package ledgerdbsdk

import (
	"sync"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/wire/core"
)

// idleGrace is how long the pack files of a process stay open after its
// last open client closed: a program that makes a client per operation
// finds them open at the next one, and a program that is done with LedgerDB
// stops holding them a minute later.
const idleGrace = time.Minute

// host is what the clients of one process share: the process of the
// constructors the CLI uses too (core.Process: the git runtime, with its
// repository handles, its background compaction and its fetch locks, the
// compiled schemas and the codecs), and the count of the clients that are
// open, which decides when the pack files the handles keep open are closed.
//
// Invariants: made by newHost, with background pack compaction on. The
// process is embedded: a host is that process, with the count beside it,
// and its Close is the process's, which closes files and ends nothing.
// open is the number of clients between their New and their first Close;
// idle is nil until the count first returns to zero, and from then on the
// one timer of the host, which runs closeIdle; idleAt is when the files may
// close: idleGrace after the count last returned to zero.
// Concurrency: safe from any number of goroutines. mu guards open, idle and
// idleAt, and is held for a few instructions, never across I/O; the runtime
// has its own locks. The timer is the host's: New stops it, the Close that
// brings the count back to zero starts it again, and its run looks at the
// count and the hour under mu before it closes anything.
// Why compaction is switched on here and not by New: the switch belongs to
// the process, which has one owner; a client that failed to open has
// nothing to say about the writes of the others.
// Why background compaction at all: the process of a client outlives its
// writes, so no write needs to wait for the merge of packs it triggers.
type host struct {
	*core.Process

	mu     sync.Mutex
	open   int
	idle   *time.Timer
	idleAt time.Time
}

// newHost returns a host with a new process and no client.
func newHost() *host {
	h := &host{Process: core.NewProcess()}
	h.Git.SetBackgroundCompaction(true)
	return h
}

// process returns the host of every client New and Open make: the only
// package-level state of the SDK. The first call makes it, and every call
// returns that one: it is never replaced, and it lives as long as the
// process.
//
// Concurrency: safe from any number of goroutines: sync.OnceValue makes it
// once.
// Why package-level: New and Open, the public API, have no place to receive
// it, and callers that create a client per operation rely on the handles,
// with their decoded objects and open pack files, and on the compiled
// schemas surviving from one client to the next.
// Why made on first use: a program that links the SDK and opens no client
// builds no runtime.
var process = sync.OnceValue(newHost)

// enter counts a client of h open, and calls off the closing of the pack
// files that waited for idleGrace to pass.
//
// Time: O(1) | Space: O(1).
func (h *host) enter() {
	h.mu.Lock()
	h.open++
	if h.idle != nil {
		h.idle.Stop()
	}
	h.mu.Unlock()
}

// leave counts a client of h closed. When it was the last one open, the
// pack files of the process close idleGrace later, unless a client is made
// before.
//
// Requires: the client was counted by enter, and is counted out once.
// Why one timer, started again: a program that makes a client per
// operation leaves once per operation, and allocates no timer for it.
//
// Time: O(1) | Space: O(1).
func (h *host) leave() {
	h.mu.Lock()
	if h.open--; h.open == 0 {
		h.idleAt = time.Now().Add(idleGrace)
		if h.idle == nil {
			h.idle = time.AfterFunc(idleGrace, h.closeIdle)
		} else {
			h.idle.Reset(idleGrace)
		}
	}
	h.mu.Unlock()
}

// closeIdle is what the timer of h runs: it closes the pack files the
// repository handles of the process keep open, when no client is open and
// idleGrace has passed since the last one closed. The handles stay cached,
// and the next operation opens the files it needs again.
//
// Guarantees: nothing is closed while a client is open, nor before the
// hour the last leave set: a run that was already on its way when a client
// came and went finds a later hour, and leaves the closing to the run that
// hour belongs to. A merge of packs in flight, which only a client that
// went on writing after its Close can have left, is stopped with every pack
// in place, and the next write that finds the packs due merges them.
// Concurrency: runs on the goroutine of the timer; it holds mu to look, not
// while it closes, so a New never waits for it. A client made meanwhile
// works beside the closing as beside any operation (see
// gitrepo.Runtime.Close).
//
// Time: O(h + f) | Space: O(h), where h is the number of cached repository
// handles and f the number of files they keep open.
func (h *host) closeIdle() {
	h.mu.Lock()
	idle := h.open == 0 && !time.Now().Before(h.idleAt)
	h.mu.Unlock()
	if idle {
		h.Close() // core.Process.Close: the files close, the process stays usable
	}
}
