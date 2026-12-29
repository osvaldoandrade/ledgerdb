// Package ident makes transaction ids: ULIDs (github.com/oklog/ulid/v2), 26
// characters of Crockford's base 32 whose first ten carry the creation time
// in milliseconds, so that ids sort by the time they were made.
//
// Invariants: the id is the TxID of every transaction and part of its
// stored bytes, so its form never changes: upper case, 26 characters, the
// wall clock in milliseconds, randomness from crypto/rand. The
// characterization tests pin it.
//
// Concurrency: NewULIDGenerator is safe from any goroutine; a generator
// serves one goroutine at a time (see ULIDGenerator).
package ident

import (
	"crypto/rand"
	"fmt"
	"time"

	"github.com/oklog/ulid/v2"
)

// ULIDGenerator makes ULIDs that strictly increase, as text, within the
// generator: an id made in the same millisecond as the one before takes the
// previous random part plus a random increment (from 1 to 2^32-1) instead of
// fresh randomness, so the ids of a burst (a sync, a snapshot run) sort in
// the order they were made. Ids of two generators made in the same
// millisecond sort at random, and collide only with negligible probability
// (80 random bits). It implements doc.IDGenerator and
// maintenance.IDGenerator.
//
// Concurrency: NOT safe for concurrent use. Its entropy source
// (ulid.Monotonic) keeps the last millisecond, the last random part and a
// buffered reader of crypto/rand, with no lock: the race detector reports a
// shared generator, and without the detector the shared buffer can panic.
// Every caller makes its own generator today, one per command, SDK call or
// sync (NewULIDGenerator).
// Why no lock: NewID runs on every write, and every caller already owns its
// generator, so a lock would cost every write and protect nothing. Code that
// shares one generator between goroutines must lock around NewID itself.
type ULIDGenerator struct {
	entropy *ulid.MonotonicEntropy
}

// NewULIDGenerator returns a generator of the caller's own, its entropy read
// from crypto/rand.Reader, as that variable is at this call, through a
// 4 KiB buffer.
//
// Concurrency: safe from any goroutine; the generator it returns is not
// (see ULIDGenerator).
//
// Time: O(1) | Space: O(1), the 4 KiB buffer.
func NewULIDGenerator() *ULIDGenerator {
	return &ULIDGenerator{entropy: ulid.Monotonic(rand.Reader, 0)}
}

// NewID returns a new ULID: the wall clock (UTC) in milliseconds, then 80
// bits that are random for the first id of a millisecond and the previous
// ones plus a random increment for the next.
//
// Guarantees: the id is greater, as text, than every id this generator
// returned before, as long as the wall clock does not step back.
// Errors: "generate ulid: <cause>", with the cause wrapped: the error of
// crypto/rand; ulid.ErrMonotonicOverflow when the increments of one
// millisecond exhaust the 80 bits (practically never); ulid.ErrBigTime for
// a clock past the year 10889. The id is then "".
// Concurrency: one goroutine at a time per generator (see ULIDGenerator).
//
// Time: O(1) | Space: O(1).
func (g *ULIDGenerator) NewID() (string, error) {
	id, err := ulid.New(ulid.Timestamp(time.Now().UTC()), g.entropy)
	if err != nil {
		return "", fmt.Errorf("generate ulid: %w", err)
	}
	return id.String(), nil
}
