package integrity

import (
	"context"
	"errors"
	"fmt"
	"runtime"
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
// before any port is called; "read <ref>:
// <cause>" and "advance <ref>: <cause>" for the verified ref; the scan's
// error as it is, among them an error wrapping ErrBaseCommitNotFound for an
// unknown opts.Since; ctx.Err() when ctx ends.
// Every error comes with a zero result.
// Concurrency: see VerifyService. The scan runs on the calling goroutine
// and every call owns its pool of workers (see verifyStreams), which has
// ended when Verify returns.
//
// Time: O(R + Σ(b + k·d) + S·log S) | Space: O(S + I + w·B), where R is the
// cost of the scan, S the number of streams verified, I the number of
// issues and w the number of workers; for one stream, b is the size of its
// transactions, k their number and d the size of its document (0 unless
// deep), and B is the largest b.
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

	scanned, outcomes, err := s.verifyStreams(ctx, scan, opts)
	if opts.Incremental && errors.Is(err, ErrBaseCommitNotFound) {
		// The recorded commit is gone: verify everything, then re-anchor.
		scan.Since = ""
		scanned, outcomes, err = s.verifyStreams(ctx, scan, opts)
	}
	if err != nil {
		return VerifyResult{}, err
	}

	result.Commit, result.BaseCommit, result.Streams = scanned.Commit, scanned.Since, len(outcomes)
	for _, outcome := range outcomes {
		if len(outcome.issues) == 0 {
			result.Valid++
			continue
		}
		result.Issues = append(result.Issues, outcome.issues...)
	}
	if opts.Incremental && len(result.Issues) == 0 && scanned.Commit != "" && scanned.Commit != recorded {
		if result.RefUpdated, err = s.store.UpdateLedgerRef(ctx, result.VerifiedRef, recorded, scanned.Commit); err != nil {
			return VerifyResult{}, fmt.Errorf("advance %s: %w", result.VerifiedRef, err)
		}
	}
	return result, nil
}

// streamOutcome is the verdict on one stream: its path and its issues, none
// when it is valid.
type streamOutcome struct {
	path   string
	issues []chain.Issue
}

// verifyStreams reads the streams scan selects through the store and verifies
// each one on a pool of opts.Workers goroutines (GOMAXPROCS when zero or
// less), deep with opts.Deep. It returns what was scanned and the outcome of
// every stream, sorted by path.
//
// Guarantees: the outcomes do not depend on which worker verified what; on
// error there are none.
// Errors: the scan's error as it is; else ctx.Err() when ctx has ended, even
// after a complete scan: the workers skip the streams they take after ctx
// ended, so the outcomes would be incomplete.
// Concurrency: verifyStreams owns the workers. The scan runs on the calling
// goroutine and hands every stream to them through jobs, whose capacity is
// the number of workers; a full queue makes the scan wait, unless ctx ends,
// which ends the scan. Closing jobs once the scan has returned is what stops
// the workers: each drains the queue and returns, or returns at the first
// stream it takes after ctx ended. A worker appends each outcome to
// outcomes under mu; wg.Wait awaits the end of every worker, after which
// outcomes is read without the lock. Why a pool fed by the scan: git reads
// one stream while the workers decode, hash and replay the ones before it,
// and only the queue is held in memory.
//
// Time: O(R + Σ(b + k·d) + S·log S) | Space: O(S + I + w·B), with R, b, k,
// d, S, I, w and B as in Verify.
func (s *VerifyService) verifyStreams(ctx context.Context, scan ScanOptions, opts VerifyOptions) (ScanResult, []streamOutcome, error) {
	workers := opts.Workers
	if workers <= 0 {
		workers = runtime.GOMAXPROCS(0)
	}
	jobs := make(chan StreamData, workers)
	var (
		wg       sync.WaitGroup
		mu       sync.Mutex      // guards outcomes until wg.Wait returns
		outcomes []streamOutcome // in the order the workers finish
	)
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			for data := range jobs {
				if ctx.Err() != nil {
					return
				}
				outcome := streamOutcome{path: data.Path, issues: s.verifyStream(ctx, data, opts.Deep)}
				mu.Lock()
				outcomes = append(outcomes, outcome)
				mu.Unlock()
			}
		}()
	}

	scanned, err := s.store.ScanStreams(ctx, scan, func(data StreamData) error {
		select {
		case jobs <- data:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	close(jobs)
	wg.Wait()
	if err == nil {
		err = ctx.Err()
	}
	if err != nil {
		return ScanResult{}, nil, err
	}
	slices.SortStableFunc(outcomes, func(a, b streamOutcome) int { return strings.Compare(a.path, b.path) })
	return scanned, outcomes, nil
}

// verifyStream checks one stream as the scan delivered it and returns its
// issues, none when it is valid. The checks run in the order of the Issue*
// codes: the reads, then decoding, validation and linking of every
// transaction, each of which ends the check with its one issue; then the
// orphans and, when deep, the replay and the state entry, which add up.
//
// Concurrency: it reads only its arguments and the ports; the workers call
// it at once.
// Why chain.IssueOf for a transaction that fails or a chain that does not
// link: maintenance classifies the same failures with the same table, so a
// stream damaged one way gets one code from both.
//
// Time: O(b + k·d) | Space: O(b + d), where b is the size of the stream's
// transactions, k their number and d the size of its document (0 unless
// deep); the index holds every decoded transaction.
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
	if orphans := index.Len() - len(entries); orphans != 0 {
		issues = append(issues, chain.NewIssue(data.Path, chain.IssueOrphanTx, fmt.Sprintf("%d orphan tx(s)", orphans)))
	}
	if deep {
		issues = append(issues, s.verifyDeep(ctx, data, entries)...)
	}
	return issues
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
// Time: O(k·d) | Space: O(d), where k is the number of entries and d the
// size of the document.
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
