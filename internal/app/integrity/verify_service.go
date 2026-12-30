package integrity

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"runtime"
	"runtime/debug"
	"slices"
	"strings"
	"sync"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// VerifyService verifies the document streams of a repository; the package
// comment says what makes a stream valid.
//
// Invariants: the store is bound to repoPath too; the composition root
// builds it from the path the driver resolved.
// Concurrency: the fields are set by NewVerifyService and never change, so
// Verify may run from several goroutines at once when the ports allow it.
// Two incremental runs never both move the verified ref from one commit:
// each move is conditional on the commit its run read.
type VerifyService struct {
	repoPath string
	store    Store
	decoder  chain.Decoder
	hasher   chain.Hasher
	// patcher may be nil: a deep verify then reports a stream that holds a
	// patch as chain.IssueRehydrate.
	patcher chain.Patcher
}

// NewVerifyService builds a VerifyService bound to the repository at
// repoPath, over a store bound to the same repository and the codecs
// (decoder, hasher, and the patcher a deep verify replays with). A blank
// repoPath is kept as it is and refused by Verify.
func NewVerifyService(repoPath string, store Store, codecs chain.Codecs) *VerifyService {
	return &VerifyService{repoPath: repoPath, store: store, decoder: codecs.Decoder, hasher: codecs.Hasher, patcher: codecs.Patcher}
}

// Verify checks every stream of the repository the service is bound to, or
// with opts.Incremental or opts.Since only the streams changed since a
// commit, and reports the problems it finds as issues: a broken stream does
// not fail the call.
//
// Guarantees: the result counts every verified stream once (see
// VerifyResult), and orders the issues by stream path whatever the
// scheduling of the workers. An incremental verify whose recorded commit no
// longer resolves (objects pruned, history replaced) verifies everything
// instead. It moves its ref to the verified commit only when it found no
// issue and that commit is not the recorded one; RefUpdated is false when a
// concurrent run moved the ref first. A full or since verify writes nothing.
// Errors: ErrConflictingOptions (VerifyOptions.Validate) and
// domain.ErrRepoPathRequired for a blank bound path, tested in this order
// before any port is called; the store's error, wrapped with the step and
// the ref, when the verified ref cannot be read or advanced; an error
// wrapping ErrWorkerPanic when verifying a stream panicked; the scan's
// error as it is, among them an error wrapping ErrBaseCommitNotFound for an
// unknown opts.Since; ctx.Err() when ctx ends.
// Every error comes with a zero result.
// Concurrency: see VerifyService. The scan runs on the calling goroutine
// and every call owns its pool of workers (see verifyStreams), which has
// ended when Verify returns, also when it returns an error or the store
// panics.
//
// Time: O(R + Σ(b + k·d) + F·log F) | Space: O(I + w·(B + D)), where R is
// the cost of the scan, F the number of streams with issues, I the number
// of issues and w the number of workers; for one stream, b is the size of
// its transactions and state entry, k the number of its transactions and d
// the size of its document (0 unless deep), and B and D are the largest b
// and d. A valid stream leaves nothing behind but its count.
func (s *VerifyService) Verify(ctx context.Context, opts VerifyOptions) (VerifyResult, error) {
	if err := opts.Validate(); err != nil {
		return VerifyResult{}, err
	}
	err := domain.RequireRepoPath(s.repoPath)
	if err != nil {
		return VerifyResult{}, err
	}
	since := strings.TrimSpace(opts.Since)

	result := VerifyResult{Mode: ModeFull}
	scan := ScanOptions{IncludeState: opts.Deep}
	recorded := "" // the commit the verified ref named before this run
	switch {
	case opts.Incremental:
		result.Mode, result.VerifiedRef = ModeIncremental, VerifiedRef
		if opts.Deep {
			result.VerifiedRef = VerifiedDeepRef
		}
		if recorded, err = s.store.ReadLedgerRef(ctx, result.VerifiedRef); err != nil {
			return VerifyResult{}, fmt.Errorf("read %s: %w", result.VerifiedRef, err)
		}
		scan.Since = recorded
	case since != "":
		result.Mode, scan.Since = ModeSince, since
	}

	scanned, verified, err := s.verifyStreams(ctx, scan, opts)
	if opts.Incremental && errors.Is(err, ErrBaseCommitNotFound) {
		// The recorded commit is gone: verify everything, then re-anchor.
		scan.Since = ""
		scanned, verified, err = s.verifyStreams(ctx, scan, opts)
	}
	if err != nil {
		return VerifyResult{}, err
	}

	result.Commit, result.BaseCommit = scanned.Commit, scanned.Since
	result.Streams, result.Valid = verified.streams, verified.streams-len(verified.failed)
	for _, outcome := range verified.failed {
		result.Issues = append(result.Issues, outcome.issues...)
	}
	if opts.Incremental && len(result.Issues) == 0 && scanned.Commit != "" && scanned.Commit != recorded {
		if result.RefUpdated, err = s.store.UpdateLedgerRef(ctx, result.VerifiedRef, recorded, scanned.Commit); err != nil {
			return VerifyResult{}, fmt.Errorf("advance %s: %w", result.VerifiedRef, err)
		}
	}
	return result, nil
}

// streamOutcome is the verdict on one stream that failed a check: its path
// and its issues, at least one.
type streamOutcome struct {
	path   string
	issues []chain.Issue
}

// tally is what one pass over the streams found: how many it verified, and
// the outcome of each one that has issues.
//
// Why no outcome for a valid stream: a sound repository is the usual case,
// and its verify then keeps a count, not a path and a slot to sort for each
// of its streams.
type tally struct {
	streams int             // streams verified, valid or not
	failed  []streamOutcome // those with issues: as the workers finished them, then sorted by path
}

// pool is what the workers of one verifyStreams call share.
//
// Invariants: panicked, once set, stays: it is the first panic of a worker,
// wrapped in ErrWorkerPanic.
// Concurrency: mu guards tally and panicked while the workers run;
// verifyStreams reads them without it once every worker has ended. stop may
// be called from any goroutine, any number of times.
type pool struct {
	stop context.CancelFunc // ends the scan and makes the workers skip what they take next
	mu   sync.Mutex
	tally
	panicked error
}

// verifyStreams reads the streams scan selects through the store and verifies
// each one on a pool of opts.Workers goroutines (GOMAXPROCS when zero or
// less), deep with opts.Deep. It returns what was scanned, the number of
// streams verified and the outcome of every stream with issues, sorted by
// path.
//
// Guarantees: the tally does not depend on which worker verified what; on
// error it is zero. No worker outlives the call (see feed).
// Errors: an error wrapping ErrWorkerPanic when verifying a stream panicked,
// whatever the scan returned after the panic stopped it; else the scan's
// error as it is; else ctx.Err() when ctx has ended, even after a complete
// scan: the workers skip the streams they take after ctx ended, so the
// tally would be incomplete.
// Concurrency: verifyStreams owns the workers and the context they run
// under, a child of ctx that a panicking worker cancels, so that one panic
// ends the scan and the other workers instead of the process. Why a worker's
// panic is recovered at all: a goroutine that panics takes the whole process
// with it, whoever called Verify, and `serve` answers every later request
// from that process.
//
// Time: O(R + Σ(b + k·d) + F·log F) | Space: O(I + w·(B + D)), with R, b,
// k, d, F, I, w, B and D as in Verify.
func (s *VerifyService) verifyStreams(ctx context.Context, scan ScanOptions, opts VerifyOptions) (ScanResult, tally, error) {
	workers := opts.Workers
	if workers <= 0 {
		workers = runtime.GOMAXPROCS(0)
	}
	run, stop := context.WithCancel(ctx)
	defer stop()
	shared := &pool{stop: stop}

	scanned, err := s.feed(run, shared, workers, scan, opts.Deep)
	switch {
	case shared.panicked != nil:
		err = shared.panicked
	case err == nil:
		err = ctx.Err()
	}
	if err != nil {
		return ScanResult{}, tally{}, err
	}
	slices.SortStableFunc(shared.failed, func(a, b streamOutcome) int { return strings.Compare(a.path, b.path) })
	return scanned, shared.tally, nil
}

// feed starts the workers of shared, hands them every stream the store's
// scan delivers and returns the scan's result once every worker has ended.
//
// Guarantees: when feed returns, or a panic of the store leaves it, the
// queue is closed and no worker runs: both are deferred, the close first
// (it is what ends a worker that waits for a stream), then the wait.
// Errors: the scan's, as they are; ctx.Err() from the scan's callback when
// ctx ended while every worker was busy and the queue full.
// Concurrency: the scan runs on the calling goroutine and hands every
// stream to the workers through jobs, whose capacity is the number of
// workers; a full queue makes the scan wait, unless ctx ends, which ends the
// scan. Why a pool fed by the scan: git reads one stream while the workers
// decode, hash and replay the ones before it, and only the queue is held in
// memory.
//
// Time: O(R + Σ(b + k·d)) | Space: O(I + w·(B + D)), with R, b, k, d, I, w,
// B and D as in Verify.
func (s *VerifyService) feed(ctx context.Context, shared *pool, workers int, scan ScanOptions, deep bool) (ScanResult, error) {
	jobs := make(chan StreamData, workers)
	var wg sync.WaitGroup
	defer wg.Wait()
	defer close(jobs)
	for range workers {
		wg.Go(func() { s.work(ctx, shared, jobs, deep) })
	}
	return s.store.ScanStreams(ctx, scan, func(data StreamData) error {
		select {
		case jobs <- data:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
}

// work is one worker: it verifies the streams it takes from jobs and books
// each in shared, until jobs is closed and drained, or ctx has ended when it
// takes a stream, or a stream makes it panic.
//
// Guarantees: it never panics. A panic of verifyStream (a codec's, or this
// package's) is recorded in shared as an error wrapping ErrWorkerPanic, with
// the stream, the value of the panic (wrapped too when it is an error, as
// the runtime's are) and the stack of this goroutine, unless another
// worker's was first; it then stops the run, and the worker ends.
// Concurrency: any number run at once; each takes shared.mu only to book an
// outcome or a panic, never while it verifies.
// Why the stack is in the error: a recovered panic does not end the
// process, so the runtime does not print where it happened, and a panic
// without its stack cannot be traced.
//
// Time: O(Σ(b + k·d)) | Space: O(B + D) besides what it books, over the
// streams it takes, with b, k, d, B and D as in Verify.
func (s *VerifyService) work(ctx context.Context, shared *pool, jobs <-chan StreamData, deep bool) {
	current := "" // the stream being verified, for the report of a panic
	defer func() {
		value := recover()
		if value == nil {
			return
		}
		cause, isErr := value.(error)
		if !isErr {
			cause = fmt.Errorf("%v", value)
		}
		shared.mu.Lock()
		if shared.panicked == nil {
			shared.panicked = fmt.Errorf("%w on %s: %w\n%s", ErrWorkerPanic, current, cause, debug.Stack())
		}
		shared.mu.Unlock()
		shared.stop()
	}()
	for data := range jobs {
		if ctx.Err() != nil {
			return
		}
		current = data.Path
		issues := s.verifyStream(ctx, data, deep)
		shared.mu.Lock()
		shared.streams++
		if len(issues) > 0 {
			shared.failed = append(shared.failed, streamOutcome{path: data.Path, issues: issues})
		}
		shared.mu.Unlock()
	}
}

// verifyStream checks one stream as the scan delivered it and returns its
// issues, none when it is valid. The checks run in the order of the Issue*
// codes: the reads, then decoding, validation and linking of every
// transaction, each of which ends the check with its one issue; then the
// documents of the transactions, the orphans and, when deep, the replay and
// the state entry, which add up.
//
// Guarantees: the documents are checked on every transaction of the stream,
// orphans included (see strangers): on the chain itself when it reaches
// them all, which is the valid case and copies nothing.
// Concurrency: it reads only its arguments and the ports; the workers call
// it at once.
// Why chain.IssueOf for a transaction that fails or a chain that does not
// link: maintenance classifies the same failures with the same table, so a
// stream damaged one way gets one code from both.
//
// Time: O(b + k·d) | Space: O(b + d), where b is the size of the stream's
// transactions and state entry, k the number of its transactions and d the
// size of its document (0 unless deep); the index holds every decoded
// transaction.
func (s *VerifyService) verifyStream(ctx context.Context, data StreamData, deep bool) []chain.Issue {
	switch {
	case data.HeadErr != nil:
		return []chain.Issue{chain.NewIssue(data.Path, chain.IssueHeadRead, data.HeadErr.Error())}
	case data.HeadHash == "":
		return []chain.Issue{chain.NewIssue(data.Path, chain.IssueHeadMissing, "HEAD not found")}
	case data.TxsErr != nil:
		return []chain.Issue{chain.NewIssue(data.Path, chain.IssueTxRead, data.TxsErr.Error())}
	case len(data.Txs) == 0:
		return []chain.Issue{chain.NewIssue(data.Path, chain.IssueTxMissing, "no tx blobs found")}
	}

	// The index is assembled here and not by chain.IndexBlobs, which the
	// document use cases and the plan of a truncate share: made in this
	// function, it stays on the stack, and the helper, which returns it,
	// costs every stream an allocation (measured: 76,010 allocations against
	// 74,010 for 2,000 streams of three transactions).
	index := chain.NewIndex(s.decoder, s.hasher, chain.IndexOptions{Validate: true})
	for _, blob := range data.Txs {
		if _, err := index.Add(blob.Path, blob.Bytes); err != nil {
			return []chain.Issue{chain.IssueOf(data.Path, err)}
		}
	}
	entries, err := index.Chain(data.HeadHash)
	if err != nil {
		return []chain.Issue{chain.IssueOf(data.Path, err)}
	}

	var issues []chain.Issue
	orphans := index.Len() - len(entries)
	txs := entries // every transaction of the stream: the chain, unless it leaves orphans
	if orphans != 0 {
		txs = index.Entries()
	}
	if foreign, first := strangers(data.Path, txs); foreign != 0 {
		issues = append(issues, chain.NewIssue(data.Path, chain.IssueStreamMismatch, fmt.Sprintf("%d of %d tx(s) belong to another document: %s is of %s/%s",
			foreign, len(txs), first.Path, first.Tx.Collection, first.Tx.DocID)))
	}
	if orphans != 0 {
		issues = append(issues, chain.NewIssue(data.Path, chain.IssueOrphanTx, fmt.Sprintf("%d orphan tx(s)", orphans)))
	}
	if deep {
		issues = append(issues, s.verifyDeep(ctx, data, entries)...)
	}
	return issues
}

// strangers counts the transactions of txs that do not belong to the stream
// at streamPath (see holds) and returns the first of them, nil when every
// one belongs.
//
// Guarantees: a stream whose transactions are all of the document it is
// filed under, the valid case, costs one call of holds for its first
// transaction, which hashes once, and for every other transaction the
// comparison of its collection and its document id with the first one's,
// the two strings verify decoded anyway; nothing is derived twice and
// nothing is allocated. Any other stream is counted by mixed.
// Concurrency: pure; the workers call it at once.
//
// Time: O(k + h) | Space: O(1) for a valid stream, mixed's otherwise, where
// k is len(txs) and h the cost of one call of holds.
func strangers(streamPath string, txs []chain.Entry) (n int, first *chain.Entry) {
	if len(txs) == 0 {
		return 0, nil
	}
	own := &txs[0].Tx
	if !holds(streamPath, own.Collection, own.DocID) {
		return mixed(streamPath, txs)
	}
	for i := 1; i < len(txs); i++ {
		if tx := &txs[i].Tx; tx.Collection != own.Collection || tx.DocID != own.DocID {
			return mixed(streamPath, txs)
		}
	}
	return 0, nil
}

// mixed is strangers for a stream that is known to be invalid: its first
// transaction is of another document than the stream's, or its
// transactions are of more than one document.
//
// Guarantees: holds is asked once per document txs names, however many
// transactions the document has and however they interleave with another's.
// Concurrency: pure; the workers call it at once.
// Why the verdict of the current document is kept outside the map: the map
// is then made only for a stream that names a second document.
//
// Time: O(k + u·h) | Space: O(u), where k is len(txs), u the number of
// documents they name and h the cost of one call of holds.
func mixed(streamPath string, txs []chain.Entry) (n int, first *chain.Entry) {
	type doc struct{ collection, id string }
	var (
		cur     doc          // the document of the transaction before this one
		belongs bool         // whether the stream is cur's
		earlier map[doc]bool // the same verdict for the documents met before cur
	)
	for i := range txs {
		tx := &txs[i].Tx
		if d := (doc{tx.Collection, tx.DocID}); i == 0 || d != cur {
			if i > 0 {
				if earlier == nil {
					earlier = make(map[doc]bool)
				}
				earlier[cur] = belongs
			}
			verdict, known := earlier[d]
			if !known {
				verdict = holds(streamPath, d.collection, d.id)
			}
			cur, belongs = d, verdict
		}
		if belongs {
			continue
		}
		if n++; first == nil {
			first = &txs[i]
		}
	}
	return n, first
}

// holds reports whether the stream at streamPath is the stream of document
// docID of collection: its directory is named DOC_<HDSHash(collection,
// docID)> and lies below documents/<collection>/, at any depth, which is
// where domain.StreamPath puts it in the flat layout and in the sharded one.
//
// Guarantees: true for every stream a release of LedgerDB wrote for the
// document, in either layout; false for a stream filed under another
// collection or another document's hash. The hash is computed only for a
// stream below the collection's directory.
// Concurrency: pure; safe from any goroutine.
// Why the fan-out directories of the sharded layout are not checked: the
// service is not told the layout, and a repository whose manifest was lost
// may hold both; the name carries the whole hash, so they add nothing a
// read by key relies on.
// Why the collection is compared as it is, where domain.StreamPath cleans
// the path it joins: every release required a collection to be one path
// element, which cleaning leaves alone, and the comparison in place costs no
// allocation.
// Why the two ends of the path are read at fixed places and the path is not
// split: the name of a stream directory has one length, the prefix and the
// 64 digits of the hash, so its start is known from the length of the path;
// splitting searches the path for its last slash, which measured 430
// instructions a stream, against 47 for the two ends.
//
// Time: O(c + k) | Space: O(1), where c is len(collection) and k is
// len(docID); see isDocHash.
func holds(streamPath, collection, docID string) bool {
	const root = domain.DocumentsRoot + "/"
	const prefix = domain.StreamDirPrefix
	slash := len(root) + len(collection)                  // where the "/" after the collection stands
	name := len(streamPath) - len(prefix) - 2*sha256.Size // where the name of the directory starts
	return name > slash &&
		streamPath[:len(root)] == root && streamPath[len(root):slash] == collection && streamPath[slash] == '/' &&
		streamPath[name-1] == '/' && streamPath[name:name+len(prefix)] == prefix &&
		isDocHash(streamPath[name+len(prefix):], collection, docID)
}

// isDocHash reports whether hash is domain.HDSHash(collection, docID), the
// hash that names the stream of the document, without building that string.
//
// Guarantees: the answer of hash == domain.HDSHash(collection, docID) for
// every input; TestIsDocHashAgreesWithTheDomain pins the two together.
// Concurrency: pure; safe from any goroutine.
// Why the hash is computed here and not by domain.HDSHash: that function
// returns a new string and joins its input on the heap, two allocations a
// comparison does not need, and verify asks once per stream of the
// repository. Here the input is joined in a buffer on the stack and the
// digits of the sum are compared with those of hash eight at a time
// (hexDigits), without writing them anywhere, so a stream costs one SHA-256
// and no allocation, unless collection and docID together exceed the
// buffer, which then grows on the heap, once. The SHA-256 of the joined
// input is all that is computed that verify did not have: 540 of the 940
// instructions the check costs a stream of one transaction (1,870 with the
// path split and the digits written one at a time).
//
// Time: O(c + k) | Space: O(1) while the joined input fits the buffer,
// O(c + k) beyond, where c is len(collection) and k is len(docID).
func isDocHash(hash, collection, docID string) bool {
	if len(hash) != 2*sha256.Size {
		return false
	}
	var buf [256]byte
	sum := sha256.Sum256(append(append(append(buf[:0], collection...), domain.HDSSeparator...), docID...))
	for i := 0; i < len(sum); i += 4 {
		h := hash[2*i : 2*i+8] // eight digits of hash, read as one big-endian word
		have := uint64(h[0])<<56 | uint64(h[1])<<48 | uint64(h[2])<<40 | uint64(h[3])<<32 | uint64(h[4])<<24 | uint64(h[5])<<16 | uint64(h[6])<<8 | uint64(h[7])
		if have != hexDigits(binary.BigEndian.Uint32(sum[i:])) {
			return false
		}
	}
	return true
}

// hexDigits returns the eight lower-case hex digits of v as eight bytes,
// the first digit in the highest byte: what hex.Encode writes for the four
// bytes of v, most significant first, read as one big-endian word.
//
// It spreads the eight nibbles of v over the eight bytes (three shifts and
// masks, each halving the distance between a nibble and its place), then
// turns every nibble into its digit at once: '0' is added to each byte, and
// 39 more, the distance from '9' to 'a' less one, to the bytes whose nibble
// is ten or more, which adding 6 carries into the bit above the nibble.
//
// Why by hand and not hex.Encode: that writes a digit at a time through a
// table, and comparing the 64 digits of a hash that way measured 640
// instructions, where eight words through this function take 240;
// TestIsDocHashAgreesWithTheDomain and TestHexDigits pin it to the plain
// encoding.
func hexDigits(v uint32) uint64 {
	x := uint64(v)
	x = (x | x<<16) & 0x0000ffff0000ffff
	x = (x | x<<8) & 0x00ff00ff00ff00ff
	x = (x | x<<4) & 0x0f0f0f0f0f0f0f0f
	letters := (x + 0x0606060606060606) >> 4 & 0x0101010101010101
	return x + 0x3030303030303030 + letters*('a'-'9'-1)
}

// verifyDeep replays the whole chain, where every patch must apply, even
// those a later snapshot hides from readers, and compares the head with the
// state/ entry the scan read.
//
// Requires: entries is the stream's chain, newest first.
// Guarantees: a failed replay is a chain.IssueRehydrate; the head is then
// rebuilt the way readers do, from the newest snapshot, and still compared
// with state/, since it may be readable; only when that fails too is the
// comparison skipped.
// Concurrency: as verifyStream.
//
// Time: O(k·d + t) | Space: O(d + t), where k is the number of entries, d
// the size of the document and t that of the state entry (compareState).
func (s *VerifyService) verifyDeep(ctx context.Context, data StreamData, entries []chain.Entry) []chain.Issue {
	var issues []chain.Issue
	head, err := chain.Replay(ctx, entries, s.patcher)
	if err != nil {
		issues = append(issues, chain.NewIssue(data.Path, chain.IssueRehydrate, err.Error()))
		if head, err = chain.Rehydrate(ctx, entries, s.patcher); err != nil {
			return issues
		}
	}
	switch {
	case data.StateErr != nil:
		issues = append(issues, chain.NewIssue(data.Path, chain.IssueStateMismatch, "read state: "+data.StateErr.Error()))
	case data.State != nil:
		if diff := compareState(s.decoder, *data.State, head); diff != "" {
			issues = append(issues, chain.NewIssue(data.Path, chain.IssueStateMismatch, diff))
		}
	}
	return issues
}
