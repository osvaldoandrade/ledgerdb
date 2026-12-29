package chain

import "fmt"

// IndexOptions controls the checks Index applies to every transaction.
//
// Concurrency: a plain value.
type IndexOptions struct {
	// Validate runs domain.Transaction.Validate on each decoded tx. Readers
	// leave it off so a document stays readable as long as its chain links;
	// integrity checks and maintenance turn it on.
	Validate bool
}

// Index is the full, content-addressed view of one stream: every tx file is
// decoded and keyed by its hash. It is the slow path (it reads the whole
// stream) and the reference the lazy walk falls back to.
//
// Invariants: byHash holds each content hash once, and order holds the same
// hashes in the order they were added, so Entries does not depend on the
// random iteration order of a map.
// Concurrency: not safe for concurrent use; it belongs to one goroutine.
type Index struct {
	decoder Decoder
	hasher  Hasher
	opts    IndexOptions
	byHash  map[string]Entry
	order   []string
}

// NewIndex returns an empty index.
//
// Concurrency: safe from any goroutine; the Index it returns belongs to one.
func NewIndex(decoder Decoder, hasher Hasher, opts IndexOptions) *Index {
	return &Index{
		decoder: decoder,
		hasher:  hasher,
		opts:    opts,
		byHash:  make(map[string]Entry),
	}
}

// IndexBlobs returns the index of blobs, the transaction files of one
// stream as a store read them at once: every one decoded, checked as opts
// says and keyed by its content hash, in the order given. It is the one
// assembly of an Index from the files of a stream for the full read of the
// document use cases, which hand the index on. The verification of a stream
// (internal/app/integrity) assembles its own, which then stays on its
// stack, and so, still, does the plan of a truncate (internal/app/truncate).
//
// Guarantees: the index holds len(blobs) transactions, in that order; no
// blob gives an empty index.
// Errors: Index.Add's, as it is, for the first blob it refuses (ErrDecode;
// ErrInvalidTx with opts.Validate; ErrDuplicateHash for a second file with
// the content of an earlier one); no index is returned then.
// Concurrency: no state of its own; the Index it returns belongs to one
// goroutine.
//
// Time: O(b) | Space: O(b), where b is the bytes of blobs.
func IndexBlobs(blobs []TxBlob, decoder Decoder, hasher Hasher, opts IndexOptions) (*Index, error) {
	index := NewIndex(decoder, hasher, opts)
	for i := range blobs {
		if _, err := index.Add(blobs[i].Path, blobs[i].Bytes); err != nil {
			return nil, err
		}
	}
	return index, nil
}

// Add decodes data and records it under its content hash.
//
// Guarantees: a failed Add records nothing, and of two files with the same
// content the first keeps its place.
// Errors: decodeTx's errors (ErrDecode; ErrInvalidTx with Validate on),
// checked before the hash; ErrDuplicateHash, "duplicate tx hash <hash>", for
// a second file with the same content, which the chain could not tell apart
// from the first.
// Concurrency: as Index.
//
// Time: O(b) | Space: O(b), where b is len(data).
func (x *Index) Add(path string, data []byte) (Entry, error) {
	tx, err := decodeTx(x.decoder, x.opts.Validate, path, data)
	if err != nil {
		return Entry{}, err
	}
	hash := x.hasher.SumHex(data)
	if _, exists := x.byHash[hash]; exists {
		return Entry{}, fmt.Errorf("%w %s", ErrDuplicateHash, hash)
	}
	entry := Entry{Hash: hash, Path: path, Tx: tx}
	x.byHash[hash] = entry
	x.order = append(x.order, hash)
	return entry, nil
}

// Len returns the number of indexed transactions.
//
// Concurrency: as Index.
func (x *Index) Len() int {
	return len(x.order)
}

// Get returns the transaction with the given content hash, or the zero entry
// and false when none has it.
//
// Concurrency: as Index.
func (x *Index) Get(hash string) (Entry, bool) {
	entry, ok := x.byHash[hash]
	return entry, ok
}

// Entries returns every indexed transaction in the order it was added, in a
// new slice the caller owns.
//
// Concurrency: as Index.
//
// Time: O(n) | Space: O(n), where n is the number of indexed transactions.
func (x *Index) Entries() []Entry {
	out := make([]Entry, 0, len(x.order))
	for _, hash := range x.order {
		out = append(out, x.byHash[hash])
	}
	return out
}

// Chain links the transactions from head back to the root, newest first. It
// can start at any indexed transaction; an empty head gives a nil chain and
// no error.
//
// Errors: ErrMissingTx, "missing tx <hash>", naming the first hash that is
// not indexed (a dangling parent, or the head itself); ErrCycle,
// "cycle detected at <hash>", naming the hash at which the walk came back.
// The chain is nil with any error.
// Concurrency: as Index.
//
// Time: O(c) | Space: O(n), where c is the length of the chain and n the
// number of indexed transactions, which the visited set is sized for.
func (x *Index) Chain(head string) ([]Entry, error) {
	var out []Entry
	visited := make(map[string]struct{}, len(x.byHash))
	for current := head; current != ""; {
		if _, seen := visited[current]; seen {
			return nil, cycleErr(current)
		}
		visited[current] = struct{}{}

		entry, ok := x.byHash[current]
		if !ok {
			return nil, fmt.Errorf("%w %s", ErrMissingTx, current)
		}
		out = append(out, entry)
		current = entry.Tx.ParentHash
	}
	return out, nil
}
