// Package fakes holds the test doubles of the ports every use case is built
// with (chain.Codecs): clocks, id generators, hashers and the transaction
// codecs. Each test package used to declare its own, and they had drifted;
// a fake lives here when two packages need the same behaviour, and stays in
// its package, with a comment that says why, when it behaves differently on
// purpose (an error text a test pins, a recorder of its calls).
//
// It exists for tests only (see package testutil). It imports the domain
// and nothing else of the module, so the tests of every package but the
// domain's may import it without an import cycle; the fakes satisfy the
// ports of internal/app/chain structurally.
//
// Concurrency: each type says whether it may be shared between goroutines.
// The scripted fakes (Hasher, Decoder, Canonicalizer, Patcher, IDs, Clock,
// the map fakes) are values that nothing writes after a test built them, so
// they may; a test that moves one through a pointer owns it alone.
package fakes

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// Clock is a clock stopped at At: every reading returns it. A value gives a
// service one fixed instant; a test that holds a pointer moves the clock
// between two readings by writing At, from the goroutine that reads it.
type Clock struct {
	At time.Time
}

// Now returns At, as it is: its location and its fraction are the test's.
func (c Clock) Now() time.Time { return c.At }

// ManualClock is a clock a test moves while other goroutines read it: it
// stands still until Advance or Set.
//
// Invariants: made by NewManualClock, used through its pointer.
// Concurrency: safe for concurrent use; every method takes the lock.
type ManualClock struct {
	mu  sync.Mutex
	now time.Time
}

// NewManualClock returns a clock stopped at now.
func NewManualClock(now time.Time) *ManualClock {
	return &ManualClock{now: now}
}

// Now returns the time the clock stands at.
func (c *ManualClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

// Advance moves the clock by d, backwards when d is negative.
func (c *ManualClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// Set moves the clock to now.
func (c *ManualClock) Set(now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = now
}

// TickClock is a clock that moves Step forward on every reading: the n-th
// reading, counted from 1, returns Start plus n steps, in the location of
// Start. A service that reads it twice therefore measures a positive
// duration, and two writes never share a timestamp.
//
// Invariants: Start and Step are set before the first reading and never
// written after; used through its pointer.
// Concurrency: safe for concurrent use: the count of readings is atomic.
type TickClock struct {
	Start time.Time
	Step  time.Duration
	n     atomic.Int64
}

// Now counts one more reading and returns the time it stands for.
func (c *TickClock) Now() time.Time {
	return c.Start.Add(time.Duration(c.n.Add(1)) * c.Step)
}

// Readings returns how often the clock was read, so that a test can bound a
// time a service derived from its readings.
func (c *TickClock) Readings() int {
	return int(c.n.Load())
}

// StrictClock is the wall clock, in UTC, made strict: no two readings are
// equal, and each is later than the one before, even where the system clock
// is coarse (Windows advances it in steps of up to 15 ms) or steps back. A
// write is named after the reading of its clock, and LedgerDB assumes that
// two writes of a document never share one; a test that writes through
// processes sharing one StrictClock needs no pause between its writes.
//
// Guarantees: a reading the system clock has not passed yet is the previous
// one plus a nanosecond, so the clock runs ahead of the wall clock by one
// nanosecond per reading taken within one step of it, and no more.
// Invariants: the zero value is ready; used through its pointer.
// Concurrency: safe for concurrent use: the last reading is atomic.
type StrictClock struct {
	last atomic.Int64 // the last reading, in Unix nanoseconds
}

// Now returns the wall clock's time, or the last reading plus a nanosecond
// when the wall clock has not moved past it.
//
// Time: O(1) expected | Space: O(1): the loop repeats only when another
// goroutine took a reading in between.
func (c *StrictClock) Now() time.Time {
	for {
		now := time.Now().UTC()
		last := c.last.Load()
		if now.UnixNano() <= last {
			now = time.Unix(0, last+1).UTC()
		}
		if c.last.CompareAndSwap(last, now.UnixNano()) {
			return now
		}
	}
}

// IDs is an id generator that returns ID and Err on every call. A test that
// holds a pointer sets the id of the next write by writing ID, from the
// goroutine of that write.
type IDs struct {
	ID  string
	Err error
}

// NewID returns the scripted id and error.
func (g IDs) NewID() (string, error) { return g.ID, g.Err }

// SeqIDs is an id generator of a predictable sequence: the n-th id, counted
// from 1, is Format printed with n ("01NEW%021d" gives ids that sort in the
// order they were made). With Err set every call fails with it and counts
// nothing.
//
// Invariants: Format and Err are set before the first call; used through
// its pointer.
// Concurrency: safe for concurrent use: the counter is atomic.
type SeqIDs struct {
	Format string
	Err    error
	n      atomic.Int64
}

// NewID returns the next id of the sequence, or Err.
//
// Time: O(f) | Space: O(f), where f is the length of the id.
func (g *SeqIDs) NewID() (string, error) {
	if g.Err != nil {
		return "", g.Err
	}
	return fmt.Sprintf(g.Format, g.n.Add(1)), nil
}

// Hasher hashes any bytes to Sum, so a test knows the hash a service
// reports without computing a SHA-256.
type Hasher struct {
	Sum string
}

// SumHex returns the scripted sum, whatever data is.
func (h Hasher) SumHex([]byte) string { return h.Sum }

// MapHasher hashes bytes by looking them up in Values, so a test chooses
// the hash of every fake blob, and with it the parent links of a chain it
// builds from short names instead of encoded transactions. A value shares
// its map with its copies.
type MapHasher struct {
	Values map[string]string
}

// SumHex returns the hash scripted for data, "" for bytes it does not know.
func (h MapHasher) SumHex(data []byte) string { return h.Values[string(data)] }

// Decoder decodes any bytes into Tx, or fails every call with Err: for a
// test that makes a decode fail, or hands a service a transaction the TxV3
// codec would refuse to write.
type Decoder struct {
	Tx  domain.Transaction
	Err error
}

// Decode returns Err when it is set, else the scripted transaction.
func (d Decoder) Decode([]byte) (domain.Transaction, error) {
	if d.Err != nil {
		return domain.Transaction{}, d.Err
	}
	return d.Tx, nil
}

// errMissingTx is what MapDecoder answers for bytes it does not know.
var errMissingTx = errors.New("missing tx")

// MapDecoder decodes bytes by looking them up in Txs, the counterpart of
// MapHasher. A value shares its map with its copies, so a test may fill the
// map after it built a service with the decoder.
type MapDecoder struct {
	Txs map[string]domain.Transaction
	Err error
}

// Decode returns the transaction scripted for data.
//
// Errors: Err, when it is set, on every call; else the error "missing tx"
// for bytes it does not know.
func (d MapDecoder) Decode(data []byte) (domain.Transaction, error) {
	if d.Err != nil {
		return domain.Transaction{}, d.Err
	}
	tx, ok := d.Txs[string(data)]
	if !ok {
		return domain.Transaction{}, errMissingTx
	}
	return tx, nil
}

// Canonicalizer returns Out whatever its input, or fails with Err, so a
// test can tell the canonicalizer's output from the caller's payload in
// what is stored.
type Canonicalizer struct {
	Out []byte
	Err error
}

// Canonicalize returns Out, or Err when it is set.
func (c Canonicalizer) Canonicalize(context.Context, []byte) ([]byte, error) {
	if c.Err != nil {
		return nil, c.Err
	}
	return c.Out, nil
}

// Encoder encodes every transaction as Out, or fails with Err, and keeps
// the last transaction it was given in Tx, so a test can read the
// transaction the service built.
//
// Invariants: used through its pointer.
// Concurrency: Encode writes Tx without a lock; one goroutine per encoder.
type Encoder struct {
	Out []byte
	Err error
	Tx  domain.Transaction
}

// Encode keeps tx and returns Out, or returns Err when it is set, keeping
// nothing.
func (e *Encoder) Encode(tx domain.Transaction) ([]byte, error) {
	if e.Err != nil {
		return nil, e.Err
	}
	e.Tx = tx
	return e.Out, nil
}

// Patcher returns Out whatever the document and the patch, or fails with
// Err.
type Patcher struct {
	Out []byte
	Err error
}

// Apply returns Out, or Err when it is set.
func (p Patcher) Apply(context.Context, []byte, []byte) ([]byte, error) {
	if p.Err != nil {
		return nil, p.Err
	}
	return p.Out, nil
}
