package chain

import (
	"context"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// The stored-transaction vocabulary of the use cases: the files of a stream,
// the write of its next transaction, and the ports that read and walk the
// streams of a repository. The git adapter (internal/infra/gitrepo)
// implements the ports, bound to one repository, so none takes a repository
// path; the document, maintenance, integrity and truncate use cases call
// them. They live here, beside the chain logic that links what they read, so
// that no use case depends on another one for its vocabulary.

// TxBlob is one stored transaction file: its tree path and its encoded
// bytes.
//
// Concurrency: a plain value; copies share Bytes, which no reader modifies.
type TxBlob struct {
	Path  string
	Bytes []byte
}

// ExpectNoStream is the TxWrite.ExpectedStreamHead that requires the stream
// not to exist yet: the write creates the document.
const ExpectNoStream = "<none>"

// TxWrite is one write handed to a store: a transaction appended to a
// document's stream and, in the same commit, the transaction its state entry
// holds from then on.
//
// Invariants (as the use cases build it): TxHash is the hex SHA-256 of
// TxBytes and TxBytes encodes Tx; the same holds for the three State*
// fields. Paths are tree paths ('/'-separated) relative to the root of the
// repository the store is bound to; the write names no repository.
// Concurrency: a plain value, read by the store; copies share the byte
// slices, which no one modifies.
type TxWrite struct {
	// StreamPath is the tree path of the document's stream.
	StreamPath string
	TxBytes    []byte
	TxHash     string
	Tx         domain.Transaction
	// HistoryMode is the history mode the write follows, the one of the use
	// case that built it, and the store derives what it means from it: in
	// the amend mode the transaction replaces the stream's single file,
	// tx/current.txpb, the commit has no parent and the stream's head is not
	// compared with Tx.ParentHash; in the append mode (any other value, the
	// empty one included) the transaction gets a file of its own
	// (<timestamp>_<op>.txpb), the commit is a child of main, and the head
	// must be Tx.ParentHash.
	// Why in the write: the use case decides the history, so a composition
	// root cannot configure the store and the use case differently.
	HistoryMode domain.HistoryMode
	// ExpectedStreamHead is the stream head hash the writer read before
	// building Tx (ExpectNoStream when the stream did not exist). When set,
	// the store fails with domain.ErrHeadChanged if the stream moved
	// meanwhile, in every history mode; it is what prevents lost updates in
	// the amend mode, where transactions carry no ParentHash. Empty disables
	// the check (the append mode still compares Tx.ParentHash).
	ExpectedStreamHead string
	// The state entry is the latest snapshot of the document. Writers pass
	// the stream tx bytes unchanged for puts, deletes and amend-mode patches
	// so git stores a single blob for both paths. An empty StatePath or
	// StateTxBytes leaves the state entry as it is.
	StatePath    string
	StateTxBytes []byte
	// StateTxHash and StateTx describe StateTxBytes as TxHash and Tx
	// describe TxBytes. No store reads them: the git store writes the state
	// bytes and needs nothing else of the state entry. They stay, and the
	// document use cases keep filling them, because the characterization
	// tests of the writes compare whole TxWrites (see writer.commit in
	// package doc).
	StateTxHash string
	StateTx     domain.Transaction
}

// PutResult is what a write returns: the commit that holds it, and the hash
// and id of the transaction it appended to the stream. Clients compare
// TxHash with the hashes `doc log` lists.
//
// Concurrency: a plain value; every copy is independent.
type PutResult struct {
	// CommitHash is the git commit of the write, as the store reports it.
	CommitHash string
	// TxHash is the hex SHA-256 of the stream transaction's encoded bytes.
	TxHash string
	// TxID is the transaction id (a ULID).
	TxID string
}

// WalkOptions selects where StreamWalker.WalkStreamTxs starts.
//
// Concurrency: a plain value.
type WalkOptions struct {
	// From is the base name of the tx file to start at (as found under the
	// stream's tx/ directory). Empty starts at the HEAD target.
	From string
}

// StreamLister lists the document streams of its repository.
type StreamLister interface {
	// ListDocStreams returns the path of every document stream on the main
	// branch (e.g. "documents/users/DOC_<hash>"); an empty repository has
	// none.
	ListDocStreams(ctx context.Context) ([]string, error)
}

// StreamReader reads the transaction files of one stream of its repository.
type StreamReader interface {
	// LoadStreamHead returns the content hash of the transaction the stream's
	// HEAD names, or "" when the stream has no HEAD.
	LoadStreamHead(ctx context.Context, streamPath string) (string, error)
	// LoadStreamTxs returns every transaction file of the stream in the
	// store's order (callers link them by content hash, not by order);
	// domain.ErrDocNotFound when the stream does not exist.
	LoadStreamTxs(ctx context.Context, streamPath string) ([]TxBlob, error)
}

// StreamWalker reads a stream newest first inside one repository
// acquisition and stops as soon as the caller has what it needs.
type StreamWalker interface {
	// WalkStreamTxs calls fn with the stream's tx blobs until fn returns
	// stop=true or an error, or the blobs run out.
	//
	// Order: with opts.From empty, the first blob is the tx the stream HEAD
	// points to, followed by every other tx file newest name first (names are
	// "<unix-nanos>_<op>.txpb"; non-numeric names sort as oldest). With
	// opts.From set, the first blob is that file and only older names follow;
	// nothing is visited when it does not exist.
	//
	// Names only order the walk: callers must link blobs by content hash and
	// fall back to a full load when the walk cannot prove the chain (writer
	// clock skew can put a parent out of place).
	//
	// fn runs while the store holds the repository handle: it must not call
	// back into the store. A stream without HEAD returns
	// domain.ErrDocNotFound; an error of fn is returned as it is.
	WalkStreamTxs(ctx context.Context, streamPath string, opts WalkOptions, fn func(blob TxBlob) (stop bool, err error)) error
}

// StreamStore is what Load reads a stream through (see NewStreamSource):
// the head, every file, and the newest-first walk that spares the files a
// chain does not need.
type StreamStore interface {
	StreamReader
	StreamWalker
}

// NewStreamSource adapts store to Source for the stream at streamPath of the
// repository store is bound to: Walk walks the stream, Head and All read it.
//
// Concurrency: the source keeps only its arguments, so it is as safe for
// concurrent use as store.
func NewStreamSource(store StreamStore, streamPath string) Source {
	return streamSource{store: store, streamPath: streamPath}
}

// streamSource is the Source of the stream at streamPath of a store.
type streamSource struct {
	store      StreamStore
	streamPath string
}

// Walk visits the stream's blobs newest first from the transaction its HEAD
// names, until visit asks to stop.
//
// Errors: the walker's and visit's, as they are (domain.ErrDocNotFound for a
// stream without HEAD).
//
// Time: O(b) | Space: O(b), where b is the bytes of the blobs visited: the
// store reads each one, and visit may keep it (a Follow does).
func (s streamSource) Walk(ctx context.Context, visit func(path string, data []byte) (bool, error)) error {
	return s.store.WalkStreamTxs(ctx, s.streamPath, WalkOptions{}, func(blob TxBlob) (bool, error) {
		return visit(blob.Path, blob.Bytes)
	})
}

// Head returns the content hash of the transaction the stream's HEAD names,
// "" when there is none, or the store's error as it is.
//
// Time: O(1) | Space: O(1), plus what the store reads.
func (s streamSource) Head(ctx context.Context) (string, error) {
	return s.store.LoadStreamHead(ctx, s.streamPath)
}

// All visits every transaction of the stream in the store's order, and stops
// at the first error, visit's or the store's, which it returns as it is.
//
// Time: O(b) | Space: O(b), where b is the bytes of the stream's
// transactions, which the store loads at once.
func (s streamSource) All(ctx context.Context, visit func(path string, data []byte) error) error {
	blobs, err := s.store.LoadStreamTxs(ctx, s.streamPath)
	if err != nil {
		return err
	}
	for _, blob := range blobs {
		if err := visit(blob.Path, blob.Bytes); err != nil {
			return err
		}
	}
	return nil
}
