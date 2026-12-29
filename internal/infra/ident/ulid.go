// Package ident makes transaction ids: ULIDs (github.com/oklog/ulid/v2), 26
// characters of Crockford's base 32 whose first ten carry the creation time
// in milliseconds, so that ids sort by the time they were made.
//
// Invariants: the id is the TxID of every transaction and part of its
// stored bytes, so its form never changes: upper case, 26 characters, the
// wall clock in milliseconds, randomness from crypto/rand. The
// characterization tests pin it.
//
// Concurrency: a generator is safe for concurrent use (see ULIDGenerator),
// so a composition root makes one per process and every write of the process
// shares it.
package ident

import (
	"crypto/rand"
	"fmt"
	"sync"
	"time"

	"github.com/oklog/ulid/v2"
)

// ULIDGenerator makes ULIDs that strictly increase, as text, within the
// generator: an id made in the same millisecond as the one before takes the
// previous random part plus a random increment (from 1 to 2^32-1) instead of
// fresh randomness, so the ids of a burst (a sync, a snapshot run, the
// concurrent writes of an SDK client) sort in the order they were made. Ids
// of two generators made in the same millisecond sort at random, and collide
// only with negligible probability (80 random bits). It implements
// chain.IDGenerator.
//
// Invariants: entropy is nil until the first NewID, then the monotonic
// source over crypto/rand.Reader as that variable was at that call; the zero
// value is ready to use.
// Concurrency: safe for concurrent use: mu guards the entropy source, which
// keeps the last millisecond, the last random part and a buffered reader of
// crypto/rand and has no lock of its own.
// Why one generator per process, behind a lock: each generator reads 4 KiB
// from crypto/rand into a buffer of its own, so one per write cost a system
// call and two allocations per write; an uncontended lock costs far less,
// and the ids of a process then sort in the order they were made.
// Why the entropy is made at the first NewID: a process that never writes
// (a CLI read, a doctor run) allocates no buffer and reads no randomness.
type ULIDGenerator struct {
	mu      sync.Mutex
	entropy *ulid.MonotonicEntropy
}

// NewULIDGenerator returns a new generator, with no entropy read yet (see
// ULIDGenerator).
//
// Concurrency: safe from any goroutine.
//
// Time: O(1) | Space: O(1).
func NewULIDGenerator() *ULIDGenerator {
	return &ULIDGenerator{}
}

// NewID returns a new ULID: the wall clock (UTC) in milliseconds, then 80
// bits that are random for the first id of a millisecond and the previous
// ones plus a random increment for the next.
//
// Guarantees: the id is greater, as text, than every id this generator
// returned before, as long as the wall clock does not step back. The first
// call makes the entropy source, reading crypto/rand.Reader through a 4 KiB
// buffer.
// Errors: "generate ulid: <cause>", with the cause wrapped: the error of
// crypto/rand; ulid.ErrMonotonicOverflow when the increments of one
// millisecond exhaust the 80 bits (practically never); ulid.ErrBigTime for
// a clock past the year 10889. The id is then "".
// Concurrency: safe from any goroutine; concurrent calls take turns on mu.
//
// Time: O(1) | Space: O(1), and the 4 KiB buffer at the first call.
func (g *ULIDGenerator) NewID() (string, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.entropy == nil {
		g.entropy = ulid.Monotonic(rand.Reader, 0)
	}
	id, err := ulid.New(ulid.Timestamp(time.Now().UTC()), g.entropy)
	if err != nil {
		return "", fmt.Errorf("generate ulid: %w", err)
	}
	return id.String(), nil
}
