package ident

import (
	"crypto/rand"
	"errors"
	"strings"
	"sync"
	"testing"
	"testing/iotest"
	"time"

	"github.com/oklog/ulid/v2"
)

// crockford is the alphabet of a ULID: Crockford's base 32, upper case,
// without I, L, O and U.
const crockford = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"

// mustNewID returns the next ID of gen and fails the test on an error.
func mustNewID(t *testing.T, gen *ULIDGenerator) string {
	t.Helper()
	id, err := gen.NewID()
	if err != nil {
		t.Fatalf("NewID error = %v", err)
	}
	return id
}

// TestNewIDIsACanonicalULID pins the form of a transaction ID: 26 characters
// of Crockford's base 32 in upper case, the first one at most "7" (a ULID
// holds 128 bits in 130 bits of text), which the ULID library parses back to
// the same text. The ID is the TxID of every transaction and part of its
// stored bytes, so a refactor that switched to lower case, to a UUID, or to
// another length would change the format of the data written from then on.
func TestNewIDIsACanonicalULID(t *testing.T) {
	gen := NewULIDGenerator()
	for range 1000 {
		id := mustNewID(t, gen)
		if len(id) != 26 {
			t.Fatalf("NewID() = %q, %d characters, want 26", id, len(id))
		}
		if i := strings.IndexFunc(id, func(r rune) bool { return !strings.ContainsRune(crockford, r) }); i >= 0 {
			t.Fatalf("NewID() = %q, character %q at %d is not in %s", id, id[i], i, crockford)
		}
		if id[0] > '7' {
			t.Fatalf("NewID() = %q, the first character is over 7", id)
		}
		parsed, err := ulid.ParseStrict(id)
		if err != nil {
			t.Fatalf("NewID() = %q does not parse as a ULID: %v", id, err)
		}
		if parsed.String() != id {
			t.Fatalf("NewID() = %q, parsed back as %q", id, parsed)
		}
	}
}

// TestNewIDCarriesTheWallClockInMilliseconds pins the first ten characters of
// the ID: the Unix time of the call in milliseconds, read from the wall
// clock. IDs sort by creation time because of it. A refactor that took the
// time from somewhere else (a fixed start time, seconds, a monotonic counter)
// would break the ordering between processes.
func TestNewIDCarriesTheWallClockInMilliseconds(t *testing.T) {
	gen := NewULIDGenerator()
	before := time.Now().UnixMilli()
	id := mustNewID(t, gen)
	after := time.Now().UnixMilli()

	parsed, err := ulid.ParseStrict(id)
	if err != nil {
		t.Fatalf("NewID() = %q does not parse as a ULID: %v", id, err)
	}
	if ms := int64(parsed.Time()); ms < before || ms > after {
		t.Fatalf("NewID() = %q carries the time %d ms, want it between %d and %d", id, ms, before, after)
	}
}

// TestNewIDStrictlyIncreasesWithinAGenerator pins the ordering promise of one
// generator: every ID is greater, as text, than the one before, also for the
// thousands of IDs made within one millisecond (the random part is then
// incremented, not drawn again), and across a change of millisecond. Sync and
// the snapshot maintenance make many transactions in a row from one
// generator, and today their IDs sort in the order they were made. A refactor
// that drew fresh randomness for every ID (ulid.New with a plain reader)
// would still pass every format check, and its IDs of one millisecond would
// come out in random order: this test is the one that would fail.
func TestNewIDStrictlyIncreasesWithinAGenerator(t *testing.T) {
	gen := NewULIDGenerator()
	const count = 10000
	seen := make(map[string]struct{}, count)
	previous := ""
	for i := range count {
		id := mustNewID(t, gen)
		if id <= previous {
			t.Fatalf("ID %d = %q is not greater than the one before, %q", i, id, previous)
		}
		if _, dup := seen[id]; dup {
			t.Fatalf("ID %d = %q was returned before", i, id)
		}
		seen[id] = struct{}{}
		previous = id
	}

	time.Sleep(2 * time.Millisecond)
	later := mustNewID(t, gen)
	if later <= previous {
		t.Fatalf("after a pause NewID() = %q, not greater than %q", later, previous)
	}
	if later[:10] <= previous[:10] {
		t.Fatalf("after a pause the time part %q is not greater than %q", later[:10], previous[:10])
	}
}

// TestNewIDIsUniqueAcrossConcurrentGenerators pins what holds under
// concurrency: goroutines that each have their own generator, which is how
// every caller uses the package today (one generator per command or SDK
// call), get IDs that never collide, and each goroutine's own IDs keep
// increasing. NewULIDGenerator gives every caller a generator of its own.
//
// One generator shared by several goroutines is NOT safe, and that cannot be
// pinned by a passing test: its monotonic entropy source has no lock, the
// race detector reports it, and without the detector the shared buffer can
// panic with a slice bounds error. A refactor that makes one generator serve
// concurrent callers (one per SDK client or per composition root, say) must
// give it a lock first. This test would not notice; `go test -race` on the
// callers would.
func TestNewIDIsUniqueAcrossConcurrentGenerators(t *testing.T) {
	const (
		workers = 8
		perWork = 2000
	)
	if a, b := NewULIDGenerator(), NewULIDGenerator(); a == b {
		t.Fatalf("NewULIDGenerator returned the same generator twice")
	}

	ids := make([][]string, workers)
	errs := make([]error, workers)
	var wg sync.WaitGroup
	for w := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			gen := NewULIDGenerator()
			own := make([]string, 0, perWork)
			for range perWork {
				id, err := gen.NewID()
				if err != nil {
					errs[w] = err
					return
				}
				own = append(own, id)
			}
			ids[w] = own
		}()
	}
	wg.Wait()

	seen := make(map[string]int, workers*perWork)
	for w, own := range ids {
		if errs[w] != nil {
			t.Fatalf("worker %d: NewID error = %v", w, errs[w])
		}
		if len(own) != perWork {
			t.Fatalf("worker %d made %d IDs, want %d", w, len(own), perWork)
		}
		for i, id := range own {
			if i > 0 && id <= own[i-1] {
				t.Fatalf("worker %d: ID %d = %q is not greater than %q", w, i, id, own[i-1])
			}
			if other, dup := seen[id]; dup {
				t.Fatalf("workers %d and %d both got %q", other, w, id)
			}
			seen[id] = w
		}
	}
}

// TestNewIDWrapsAFailureOfCryptoRand pins where the randomness comes from and
// what a failure looks like: the generator reads crypto/rand.Reader, and when
// that fails NewID returns "" and the cause wrapped as "generate ulid:
// <cause>". The test replaces crypto/rand.Reader, the only seam there is, for
// the life of one generator; the variable belongs to the whole process, so
// this test must never run in parallel with another. A refactor that took
// the entropy from math/rand or from the ULID library's default source
// (seeded from the clock) would make IDs guessable and would pass every
// other test here; this one would fail because the broken reader would no
// longer be asked. One that dropped the prefix or flattened the cause would
// change the error callers see.
func TestNewIDWrapsAFailureOfCryptoRand(t *testing.T) {
	cause := errors.New("entropy source is gone")
	original := rand.Reader
	t.Cleanup(func() { rand.Reader = original })
	rand.Reader = iotest.ErrReader(cause)

	id, err := NewULIDGenerator().NewID()

	rand.Reader = original
	if err == nil {
		t.Fatalf("NewID() = %q, nil; want the failure of crypto/rand.Reader", id)
	}
	if id != "" {
		t.Errorf("NewID() = %q with an error, want \"\"", id)
	}
	if got, want := err.Error(), "generate ulid: entropy source is gone"; got != want {
		t.Errorf("error = %q, want %q", got, want)
	}
	if !errors.Is(err, cause) {
		t.Errorf("errors.Is(err, cause) = false: the cause is not wrapped")
	}
}
