package chain

// FollowOptions configures a Follow.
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
// load: correctness never depends on the walk order.
type Follow struct {
	decoder  Decoder
	hasher   Hasher
	validate bool
	until    func([]Entry) bool

	started  bool
	expected string
	entries  []Entry
	linked   map[string]struct{}
	pending  map[string]pendingBlob
	visited  int
	complete bool
}

type pendingBlob struct {
	path string
	data []byte
}

// NewFollow returns a Follow ready to receive blobs newest first.
func NewFollow(decoder Decoder, hasher Hasher, opts FollowOptions) *Follow {
	until := opts.Until
	if until == nil {
		until = StopAtSelfContained
	}
	return &Follow{
		decoder:  decoder,
		hasher:   hasher,
		validate: opts.Validate,
		until:    until,
		started:  opts.Head != "",
		expected: opts.Head,
		linked:   make(map[string]struct{}),
		pending:  make(map[string]pendingBlob),
	}
}

// Visit receives the next blob of the walk. It returns stop=true once the
// chain is resolved, so walkers can stop reading.
func (f *Follow) Visit(path string, data []byte) (bool, error) {
	if f.complete {
		return true, nil
	}
	f.visited++
	hash := f.hasher.SumHex(data)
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
// (a tx without parent) was linked.
func (f *Follow) Complete() bool {
	return f.complete
}

// Entries returns the linked entries, newest first.
func (f *Follow) Entries() []Entry {
	return f.entries
}

// Visited returns how many blobs the walk delivered.
func (f *Follow) Visited() int {
	return f.visited
}
