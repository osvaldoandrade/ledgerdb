package integrity

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sort"
	"strings"
	"sync"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/app/doc"
	"github.com/osvaldoandrade/ledgerdb/internal/app/paths"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

const (
	IssueHeadRead    = "head_read"
	IssueHeadMissing = "head_missing"
	IssueTxRead      = "tx_read"
	IssueTxMissing   = "tx_missing"
	IssueTxDecode    = "tx_decode"
	IssueTxInvalid   = "tx_invalid"
	IssueChain       = "chain_invalid"
	IssueOrphanTx    = "orphan_tx"
	IssueRehydrate   = "rehydrate_failed"
)

type VerifyService struct {
	lister  StreamLister
	store   ReadStore
	decoder Decoder
	hasher  Hasher
	patcher Patcher
}

func NewVerifyService(lister StreamLister, store ReadStore, decoder Decoder, hasher Hasher, patcher Patcher) *VerifyService {
	return &VerifyService{
		lister:  lister,
		store:   store,
		decoder: decoder,
		hasher:  hasher,
		patcher: patcher,
	}
}

// Verify checks every stream (or, incrementally, every stream changed since a
// commit): HEAD present, txs decodable and valid, chain linked from the head
// without duplicates, cycles or orphans, and with Deep every patch replayed
// and the rebuilt head compared with the state/ snapshot.
//
// Git reads happen in one pass while the store holds the repository handle;
// decoding, hashing and replay run on a pool of workers. Issues are reported
// in stream path order whatever the worker scheduling.
func (s *VerifyService) Verify(ctx context.Context, repoPath string, opts VerifyOptions) (VerifyResult, error) {
	since := strings.TrimSpace(opts.Since)
	if opts.Incremental && since != "" {
		return VerifyResult{}, ErrConflictingOptions
	}

	absRepoPath, err := paths.NormalizeRepoPath(repoPath)
	if err != nil {
		return VerifyResult{}, err
	}

	result := VerifyResult{Mode: ModeFull}
	scan := ScanOptions{IncludeState: opts.Deep}
	var refs RefStore
	recorded := ""
	switch {
	case opts.Incremental:
		var ok bool
		refs, ok = s.store.(RefStore)
		if !ok || s.scanner() == nil {
			return VerifyResult{}, ErrIncrementalUnsupported
		}
		result.Mode = ModeIncremental
		result.VerifiedRef = VerifiedRef
		if opts.Deep {
			result.VerifiedRef = VerifiedDeepRef
		}
		recorded, err = refs.ReadLedgerRef(ctx, absRepoPath, result.VerifiedRef)
		if err != nil {
			return VerifyResult{}, fmt.Errorf("read %s: %w", result.VerifiedRef, err)
		}
		scan.Since = recorded
	case since != "":
		if s.scanner() == nil {
			return VerifyResult{}, ErrIncrementalUnsupported
		}
		result.Mode = ModeSince
		scan.Since = since
	}

	scanned, outcomes, err := s.verifyStreams(ctx, absRepoPath, scan, opts)
	if opts.Incremental && errors.Is(err, ErrBaseCommitNotFound) {
		// The recorded commit is gone (objects pruned, history replaced):
		// verify everything and re-anchor the ref on success.
		scan.Since = ""
		scanned, outcomes, err = s.verifyStreams(ctx, absRepoPath, scan, opts)
	}
	if err != nil {
		return VerifyResult{}, err
	}

	result.Commit = scanned.Commit
	result.BaseCommit = scanned.Since
	result.Streams = len(outcomes)
	for _, outcome := range outcomes {
		if len(outcome.issues) == 0 {
			result.Valid++
			continue
		}
		result.Issues = append(result.Issues, outcome.issues...)
	}

	if opts.Incremental && len(result.Issues) == 0 && scanned.Commit != "" && scanned.Commit != recorded {
		updated, err := refs.UpdateLedgerRef(ctx, absRepoPath, result.VerifiedRef, recorded, scanned.Commit)
		if err != nil {
			return VerifyResult{}, fmt.Errorf("advance %s: %w", result.VerifiedRef, err)
		}
		result.RefUpdated = updated
	}
	return result, nil
}

type streamOutcome struct {
	path   string
	issues []Issue
}

func (s *VerifyService) verifyStreams(ctx context.Context, repoPath string, scan ScanOptions, opts VerifyOptions) (ScanResult, []streamOutcome, error) {
	workers := opts.Workers
	if workers <= 0 {
		workers = runtime.GOMAXPROCS(0)
	}

	jobs := make(chan StreamData, workers)
	results := make(chan streamOutcome, workers)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for data := range jobs {
				results <- streamOutcome{path: data.Path, issues: s.verifyStream(ctx, data, opts.Deep)}
			}
		}()
	}

	var outcomes []streamOutcome
	collected := make(chan struct{})
	go func() {
		defer close(collected)
		for outcome := range results {
			outcomes = append(outcomes, outcome)
		}
	}()

	scanned, err := s.scan(ctx, repoPath, scan, func(data StreamData) error {
		select {
		case jobs <- data:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	close(jobs)
	wg.Wait()
	close(results)
	<-collected

	if err != nil {
		return ScanResult{}, nil, err
	}
	if err := ctx.Err(); err != nil {
		return ScanResult{}, nil, err
	}
	sort.SliceStable(outcomes, func(i, j int) bool { return outcomes[i].path < outcomes[j].path })
	return scanned, outcomes, nil
}

func (s *VerifyService) scanner() StreamScanner {
	if scanner, ok := s.store.(StreamScanner); ok {
		return scanner
	}
	if scanner, ok := s.lister.(StreamScanner); ok {
		return scanner
	}
	return nil
}

func (s *VerifyService) scan(ctx context.Context, repoPath string, opts ScanOptions, fn func(StreamData) error) (ScanResult, error) {
	if scanner := s.scanner(); scanner != nil {
		return scanner.ScanStreams(ctx, repoPath, opts, fn)
	}
	if opts.Since != "" {
		return ScanResult{}, ErrIncrementalUnsupported
	}
	return s.scanEachStream(ctx, repoPath, opts, fn)
}

// headTxReader is the optional read used to fetch state/ entries from stores
// without StreamScanner.
type headTxReader interface {
	LoadHeadTx(ctx context.Context, repoPath, streamPath string) (doc.TxBlob, error)
}

// scanEachStream feeds the workers from a plain store, one stream at a time.
func (s *VerifyService) scanEachStream(ctx context.Context, repoPath string, opts ScanOptions, fn func(StreamData) error) (ScanResult, error) {
	streams, err := s.lister.ListDocStreams(ctx, repoPath)
	if err != nil {
		return ScanResult{}, err
	}
	stateReader, _ := s.store.(headTxReader)
	for _, streamPath := range streams {
		if err := ctx.Err(); err != nil {
			return ScanResult{}, err
		}
		data := StreamData{Path: streamPath}
		data.HeadHash, data.HeadErr = s.store.LoadStreamHead(ctx, repoPath, streamPath)
		if data.HeadErr == nil && data.HeadHash != "" {
			data.Txs, data.TxsErr = s.store.LoadStreamTxs(ctx, repoPath, streamPath)
		}
		if opts.IncludeState && stateReader != nil {
			blob, err := stateReader.LoadHeadTx(ctx, repoPath, statePathOf(streamPath))
			switch {
			case err == nil:
				data.State = &blob
			case !errors.Is(err, doc.ErrDocNotFound):
				data.StateErr = err
			}
		}
		if err := fn(data); err != nil {
			return ScanResult{}, err
		}
	}
	return ScanResult{}, nil
}

// statePathOf maps documents/<rest> to state/<rest>.
func statePathOf(streamPath string) string {
	rest := strings.TrimPrefix(strings.ReplaceAll(streamPath, "\\", "/"), domain.DocumentsRoot+"/")
	return domain.StateRoot + "/" + rest
}

func (s *VerifyService) verifyStream(ctx context.Context, data StreamData, deep bool) []Issue {
	streamPath := data.Path
	if data.HeadErr != nil {
		return []Issue{newIssue(streamPath, IssueHeadRead, data.HeadErr)}
	}
	if data.HeadHash == "" {
		return []Issue{newIssue(streamPath, IssueHeadMissing, errors.New("HEAD not found"))}
	}
	if data.TxsErr != nil {
		return []Issue{newIssue(streamPath, IssueTxRead, data.TxsErr)}
	}
	if len(data.Txs) == 0 {
		return []Issue{newIssue(streamPath, IssueTxMissing, errors.New("no tx blobs found"))}
	}

	index := chain.NewIndex(s.decoder, s.hasher, chain.IndexOptions{Validate: true})
	for _, blob := range data.Txs {
		if _, err := index.Add(blob.Path, blob.Bytes); err != nil {
			return []Issue{newIssue(streamPath, indexIssueCode(err), err)}
		}
	}

	entries, err := index.Chain(data.HeadHash)
	if err != nil {
		return []Issue{newIssue(streamPath, IssueChain, err)}
	}

	var issues []Issue
	if len(entries) != index.Len() {
		issues = append(issues, newIssue(streamPath, IssueOrphanTx, fmt.Errorf("%d orphan tx(s)", index.Len()-len(entries))))
	}
	if deep {
		issues = append(issues, s.verifyDeep(ctx, data, entries)...)
	}
	return issues
}

// verifyDeep replays the whole chain (every patch must apply, even those a
// later snapshot hides from readers) and compares the head with state/.
func (s *VerifyService) verifyDeep(ctx context.Context, data StreamData, entries []chain.Entry) []Issue {
	var issues []Issue
	head, err := chain.Replay(ctx, entries, s.patcher)
	if err != nil {
		issues = append(issues, newIssue(data.Path, IssueRehydrate, err))
		// Readers start at the newest snapshot, so the head may still be
		// readable: keep comparing it with state/.
		head, err = chain.Rehydrate(ctx, entries, s.patcher)
		if err != nil {
			return issues
		}
	}

	switch {
	case data.StateErr != nil:
		issues = append(issues, newIssue(data.Path, IssueStateMismatch, fmt.Errorf("read state: %w", data.StateErr)))
	case data.State != nil:
		if diff := compareState(s.decoder, *data.State, head); diff != "" {
			issues = append(issues, newIssue(data.Path, IssueStateMismatch, errors.New(diff)))
		}
	}
	return issues
}

func indexIssueCode(err error) string {
	switch {
	case errors.Is(err, chain.ErrDecode):
		return IssueTxDecode
	case errors.Is(err, chain.ErrInvalidTx):
		return IssueTxInvalid
	default:
		return IssueChain
	}
}

func newIssue(streamPath, code string, err error) Issue {
	return Issue{
		StreamPath: streamPath,
		Code:       code,
		Message:    err.Error(),
	}
}
