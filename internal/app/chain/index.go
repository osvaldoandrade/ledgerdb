package chain

import "fmt"

// IndexOptions controls the checks Index applies to every transaction.
type IndexOptions struct {
	// Validate runs domain.Transaction.Validate on each decoded tx. Readers
	// leave it off so a document stays readable as long as its chain links;
	// integrity checks and maintenance turn it on.
	Validate bool
}

// Index is the full, content-addressed view of one stream: every tx file is
// decoded and keyed by its hash. It is the slow path (it reads the whole
// stream) and the reference the lazy walk falls back to.
type Index struct {
	decoder Decoder
	hasher  Hasher
	opts    IndexOptions
	byHash  map[string]Entry
	order   []string
}

// NewIndex returns an empty index.
func NewIndex(decoder Decoder, hasher Hasher, opts IndexOptions) *Index {
	return &Index{
		decoder: decoder,
		hasher:  hasher,
		opts:    opts,
		byHash:  make(map[string]Entry),
	}
}

// Add decodes data and records it under its content hash. Two files with the
// same content are rejected: the chain could not tell them apart.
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
func (x *Index) Len() int {
	return len(x.order)
}

// Get returns the transaction with the given content hash.
func (x *Index) Get(hash string) (Entry, bool) {
	entry, ok := x.byHash[hash]
	return entry, ok
}

// Entries returns every indexed transaction in the order it was added.
func (x *Index) Entries() []Entry {
	out := make([]Entry, 0, len(x.order))
	for _, hash := range x.order {
		out = append(out, x.byHash[hash])
	}
	return out
}

// Chain links the transactions from head back to the root, newest first. It
// fails on a parent that is not indexed and on a cycle.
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
			return nil, missingErr(current)
		}
		out = append(out, entry)
		current = entry.Tx.ParentHash
	}
	return out, nil
}
