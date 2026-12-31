package chain

import (
	"errors"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// FollowOptions configures a Follow.
//
// Concurrency: a plain value; Until is called from the Follow's goroutine.
type FollowOptions struct {
	// Head is the hash the first linked entry must have. Empty trusts the first
	// visited blob, which stream walkers guarantee is the tx HEAD points to.
	Head string
	// Until is evaluated after each linked entry with the entries linked so far
	// (newest first) and ends the walk when it returns true. It must be a pure
	// function of its argument. Nil stops at the first self-contained entry.
	Until func(entries []Entry) bool
	// Validate runs domain.Transaction.Validate on every linked entry.
	Validate bool
}

// Follow links the blobs of a newest-first walk into a chain without trusting
// file names: a blob is only accepted when its content hash is the link the
// chain needs next (the expected head, then each entry's parent). Blobs that
// do not match are kept aside, so a parent that sorts out of place (clock
// skew between writers) is still found when the chain reaches it, and orphan
// files never enter the result.
//
// When the walk ends before the chain is resolved (a parent was never
// visited), Complete reports false and the caller must fall back to a full
// load: correctness never depends on the walk order. Linked applies that
// rule to what the walk returned.
//
// Invariants: entries is a chain at every step: the first entry has the
// expected head (or is the first blob visited) and every later entry's hash
// is the ParentHash of the one before it.
// Concurrency: not safe for concurrent use; it belongs to the walker that
// feeds it.
type Follow struct {
	decoder  Decoder
	validate bool
	until    func([]Entry) bool

	started  bool                   // expected holds the head: given, or the first blob's hash
	expected string                 // the hash the next linked blob must have
	entries  []Entry                // the chain so far, newest first
	linked   map[string]struct{}    // the hashes in entries, to detect a cycle
	pending  map[string]pendingBlob // blobs seen before the chain needed them; nil once resolved
	visited  int                    // blobs delivered up to the one that resolved the chain
	complete bool                   // Until fired or the root was linked
}

// pendingBlob is a visited blob the chain did not need yet, kept until the
// chain reaches its hash or the walk ends.
//
// Invariants: data is the caller's slice, not a copy (see Visit).
type pendingBlob struct {
	path string
	data []byte
}

// NewFollow returns a Follow ready to receive blobs newest first; a nil
// opts.Until stops at the first self-contained entry.
//
// Concurrency: safe from any goroutine; the Follow it returns belongs to
// one.
func NewFollow(decoder Decoder, opts FollowOptions) *Follow {
	until := opts.Until
	if until == nil {
		until = StopAtSelfContained
	}
	return &Follow{
		decoder:  decoder,
		validate: opts.Validate,
		until:    until,
		started:  opts.Head != "",
		expected: opts.Head,
		linked:   make(map[string]struct{}),
		pending:  make(map[string]pendingBlob),
	}
}

// Visit receives the next blob of the walk. It links the blob when its hash
// is the link the chain needs next, then every waiting blob the chain
// reaches in turn; any other blob waits. It returns stop=true once the chain
// is resolved, so walkers can stop reading.
//
// Requires: data stays unchanged after the call, because a waiting blob is
// kept without a copy.
// Guarantees: a resolved Follow answers stop to every later blob without
// counting it; a blob whose content already waits is dropped, so an entry
// keeps the path seen first.
// Errors: stop=true with ErrDecode or ErrInvalidTx for a blob the chain
// needs (a waiting blob is decoded only when the chain reaches it, so its
// error names its own path), or with ErrCycle when a parent link comes back
// to a linked hash. The Follow then stays unresolved.
// Concurrency: as Follow.
//
// Time: O(b + u) amortized | Space: O(b), where b is len(data) and u the
// cost of one call of Until: over a walk each blob is hashed once, decoded
// at most once and, when it is linked, followed by at most one call of
// Until. A linked blob leaves its decoded transaction in the chain; a
// waiting one is kept without a copy.
func (f *Follow) Visit(path string, data []byte) (bool, error) {
	if f.complete {
		return true, nil
	}
	f.visited++
	hash := domain.TxHash(data)
	if !f.started {
		f.started = true
		f.expected = hash
	}
	if hash != f.expected {
		if _, dup := f.pending[hash]; !dup {
			f.pending[hash] = pendingBlob{path: path, data: data}
		}
		return false, nil
	}
	if err := f.link(hash, path, data); err != nil {
		return true, err
	}
	// The next link may have been visited earlier, out of name order.
	for !f.complete {
		blob, ok := f.pending[f.expected]
		if !ok {
			break
		}
		delete(f.pending, f.expected)
		if err := f.link(f.expected, blob.path, blob.data); err != nil {
			return true, err
		}
	}
	return f.complete, nil
}

// link appends the blob to the chain and moves the expected link to its
// parent. The chain is resolved at the root or when Until fires, and the
// waiting blobs are then released.
//
// Requires: hash is the content hash of data and the link the chain needs.
// Errors: ErrCycle when hash is already linked; decodeTx's errors.
// Concurrency: as Follow.
//
// Time: O(b + u) | Space: O(b), where b is len(data), the bound of the
// decoded transaction the chain keeps, and u is the cost of one call of
// Until.
func (f *Follow) link(hash, path string, data []byte) error {
	if _, seen := f.linked[hash]; seen {
		return cycleErr(hash)
	}
	f.linked[hash] = struct{}{}
	tx, err := decodeTx(f.decoder, f.validate, path, data)
	if err != nil {
		return err
	}
	f.entries = append(f.entries, Entry{Hash: hash, Path: path, Tx: tx})
	if tx.ParentHash == "" || f.until(f.entries) {
		f.complete = true
		f.pending = nil
		return nil
	}
	f.expected = tx.ParentHash
	return nil
}

// Complete reports whether the chain was resolved: Until fired or the root
// (a tx without parent) was linked. Only tests call it (the use cases ask
// Linked): TestCharFollowResultsOnAFixedChain and its siblings pin it.
//
// Concurrency: as Follow.
func (f *Follow) Complete() bool {
	return f.complete
}

// Linked is the one rule for what a lazy walk leaves its caller with, given
// walkErr, the error of the walk that fed f:
//
//   - (true, nil): the walk linked the chain, and Entries is the answer.
//   - (false, nil): the walk could not link it, and the caller reads the
//     whole stream instead. Either the walk ended before the chain was
//     resolved (it never delivered a parent), or its store cannot walk and
//     said so with ErrWalkUnsupported, bare or wrapped: a walk that
//     delivered nothing.
//   - (false, walkErr): the walk failed with any other error, the store's
//     or that of a blob the chain needed. The caller returns it and does not
//     read the stream again in full, which would only hide corruption or an
//     I/O error behind a slower path.
//
// Guarantees: every reader that walks ends its walk with this rule (Load,
// and the log pages and the reverts of the document use cases), so a store
// that cannot walk is read in full by all of them, and a walk that fails
// fails all of them.
// Concurrency: as Follow.
// Why ErrWalkUnsupported is no failure: it says what the store is, not what
// went wrong; no production store returns it (see ErrWalkUnsupported).
//
// Time: O(w) | Space: O(1), where w is the length of walkErr's chain of
// wrapped errors.
func (f *Follow) Linked(walkErr error) (bool, error) {
	switch {
	case walkErr == nil:
		return f.complete, nil
	case errors.Is(walkErr, ErrWalkUnsupported):
		return false, nil
	}
	return false, walkErr
}

// Entries returns the linked entries, newest first; nil before the first
// link. The slice is the Follow's own and grows with later visits.
//
// Concurrency: as Follow.
func (f *Follow) Entries() []Entry {
	return f.entries
}

// Visited returns how many blobs the walk delivered up to the one that
// resolved the chain. Only tests call it, and nothing else reads the count:
// TestCharFollowResultsOnAFixedChain, TestCharFollowKeepsUnlinkedBlobsAside
// and TestCharFollowExpectedHead pin it.
//
// Concurrency: as Follow.
func (f *Follow) Visited() int {
	return f.visited
}
