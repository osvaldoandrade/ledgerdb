package remote

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// The bounds of a sync.
const (
	// DefaultAttempts is the number of passes when SyncOptions.MaxAttempts
	// is zero or less.
	DefaultAttempts = 3
	// backoffBase bounds the wait before the second pass; the bound doubles
	// with every further pass, backoffDoublings times at most, so that no
	// MaxAttempts a caller chooses makes a pass wait longer than
	// backoffBase << backoffDoublings (6.4 seconds).
	backoffBase      = 100 * time.Millisecond
	backoffDoublings = 6
)

// Service keeps one repository in step with its origin: Fetch, Push, Sync
// and WriteThenSync.
//
// Invariants: every field is set by NewService and never changed; mode is
// append or amend. sleep and randInt64N are nil outside tests.
// Concurrency: see the package comment.
type Service struct {
	repo    Repository
	encoder chain.Encoder
	decoder chain.Decoder
	hasher  chain.Hasher
	clock   chain.Clock
	ids     chain.IDGenerator
	mode    domain.HistoryMode // the history mode of the commits a resolution writes

	// sleep and randInt64N are replaced by tests.
	sleep      func(ctx context.Context, d time.Duration) error
	randInt64N func(n int64) int64
}

// NewService builds the service of the repository repo is bound to, with
// the codecs of the process (encoder, decoder, hasher, clock, ids), whose
// resolutions follow mode, the history mode the document writes of the
// repository are built with; a mode that is not valid falls back to append
// (domain.NormalizeHistoryMode).
func NewService(repo Repository, codecs chain.Codecs, mode domain.HistoryMode) *Service {
	return &Service{
		repo:    repo,
		encoder: codecs.Encoder,
		decoder: codecs.Decoder,
		hasher:  codecs.Hasher,
		clock:   codecs.Clock,
		ids:     codecs.IDs,
		mode:    domain.NormalizeHistoryMode(mode),
	}
}

// Fetch fetches origin's main and fast-forwards local main to it when that
// discards nothing; local commits origin lacks stay for Sync to integrate.
//
// Errors and concurrency: those of Repository.Fetch.
//
// Time: O(t + d) | Space: O(t + d), where t is the size of what the fetch
// transfers and d the commits the fast-forward check walks.
func (s *Service) Fetch(ctx context.Context) error {
	return s.repo.Fetch(ctx)
}

// Push sends local main to origin as a fast-forward; a repository without
// origin is left as it is.
//
// Errors: domain.ErrSyncConflict, itself, when origin's main moved or is not
// an ancestor of local main: Sync integrates it first; the other errors of
// Repository.PushMain as they are.
// Concurrency: as Repository.PushMain: of two racing pushes origin refuses
// one, which gets domain.ErrSyncConflict.
//
// Time: O(t) | Space: O(t), where t is the size of the objects origin lacks.
func (s *Service) Push(ctx context.Context) error {
	_, err := s.repo.PushMain(ctx, "", "")
	if errors.Is(err, ErrPushRejected) {
		return domain.ErrSyncConflict
	}
	return err
}

// Sync publishes the local commits of the repository and integrates
// origin's without ever discarding an acknowledged local commit. A pass
// fetches origin's main, integrates it into local main (integrate) and
// pushes the result as a fast-forward. A pass that loses a race runs again
// after a random wait (backoff), up to opts.MaxAttempts passes. With
// opts.PushFirst a plain push is tried before the first fetch.
//
// Guarantees: local main moves only by compare-and-swap from the value the
// pass read, and origin's main only by fast-forward, so every local commit
// stays reachable: from main, or from the conflicts ref the result names.
// The result tells what was done also when an error is returned. The
// resolutions of a sync follow the history mode of the service, whatever
// opts.HistoryMode says.
// Errors: the context's error; domain.ErrInvalidConflictPolicy, wrapped,
// before the repository is touched; under ConflictFail, a
// *domain.SyncConflictError (matching domain.ErrSyncConflict) when units
// changed on both sides; for histories no replay can integrate, an error
// wrapping domain.ErrSyncConflict; when every pass lost a race, an error
// that names the number of passes and goes by the last loss: it matches
// domain.ErrRemoteChanged when origin moved before the push, and wraps the
// loss, which matches domain.ErrRefChanged, when a local writer, or a
// racing fetch, won; the other errors of the ports as they are.
// Concurrency: safe from any goroutine and any process (see Repository).
// Why passes rather than a lock: origin offers no lock to hold across fetch
// and push; compare-and-swap on both sides makes every race harmless, and a
// new pass settles it.
//
// Time: O(a·p) | Space: O(p), where a is the number of passes and p the cost
// of one (pass); the waits between passes add up to less than a times
// backoffBase << backoffDoublings.
func (s *Service) Sync(ctx context.Context, opts domain.SyncOptions) (domain.SyncResult, error) {
	if err := ctx.Err(); err != nil {
		return domain.SyncResult{}, err
	}
	policy, err := domain.ParseConflictPolicy(string(opts.OnConflict))
	if err != nil {
		return domain.SyncResult{}, err
	}
	attempts := opts.MaxAttempts
	if attempts <= 0 {
		attempts = DefaultAttempts
	}

	result := domain.SyncResult{Attempts: 1}
	local, err := s.repo.MainHead(ctx)
	if err == nil && local != "" {
		result.LocalHeadBefore, result.LocalHead = local, local
	}
	if opts.PushFirst {
		// A main that does not read fails a push-first sync, and only that
		// one: the passes read main again under their locks.
		if err != nil {
			return result, err
		}
		if done, err := s.pushFirst(ctx, local, &result); err != nil || done {
			return result, err
		}
	}

	var last error
	for attempt := 1; attempt <= attempts; attempt++ {
		result.Attempts = attempt
		if attempt > 1 {
			if err := s.backoff(ctx, attempt); err != nil {
				return result, err
			}
		}
		again, err := s.pass(ctx, policy, &result)
		if err == nil || !again {
			return result, err
		}
		last = err
	}
	if errors.Is(last, ErrPushRejected) {
		// The rejection stays text: the error matches ErrRemoteChanged only,
		// which TestSyncPasses pins.
		return result, fmt.Errorf("%w (gave up after %d attempts): %v", domain.ErrRemoteChanged, attempts, last) //nolint:errorlint // TestSyncPasses pins that it does not match ErrPushRejected
	}
	return result, fmt.Errorf("sync gave up after %d attempts: %w", attempts, last)
}

// pushFirst tries the push of SyncOptions.PushFirst before any fetch: local,
// local main, as a fast-forward that also requires origin's main to still be
// where the repository last saw it. done reports that the sync is over
// (pushed, already up to date, or no origin); a rejected push, or a local
// main that does not exist, gives done false, and the caller runs passes.
//
// Guarantees: result is written only when done.
// Errors: those of Repository.TrackedMain, and of PushMain except a
// rejection.
// Why origin's main is pinned: a writer that fetched right before writing is
// one commit ahead of what it saw, and an origin that moved meanwhile is
// refused at once instead of after the transport compared histories.
//
// Time: O(t) | Space: O(t), where t is the size of what the push transfers.
func (s *Service) pushFirst(ctx context.Context, local string, result *domain.SyncResult) (bool, error) {
	if local == "" {
		return false, nil
	}
	expected, err := s.repo.TrackedMain(ctx)
	if err != nil {
		return false, err
	}
	pushed, err := s.repo.PushMain(ctx, local, expected)
	if errors.Is(err, ErrPushRejected) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	result.Remote = pushed.Origin
	if !pushed.Origin {
		return true, nil
	}
	result.LocalHead, result.RemoteHead = local, local
	result.Pushed = !pushed.UpToDate
	return true, nil
}

// pass runs one pass of Sync, fetch, integrate and push, and records in
// result what it did. A repository without origin, and a pass that leaves
// nothing to push, end after the integration. again reports an error
// another pass settles: a fetch that lost a race on the tracking ref, an
// integration that lost local main to a local writer, a push origin refused
// because its main moved.
//
// Requires: policy is a parsed policy.
// Guarantees: result records the integration also when it failed; after a
// push, RemoteHead is the commit pushed.
// Errors: those of FetchMain, Integrate, integrate and PushMain.
//
// Time: O(t + i) | Space: O(t + i), where t is the size of what one fetch
// and one push transfer and i the cost of the integration (integrate).
func (s *Service) pass(ctx context.Context, policy domain.ConflictPolicy, result *domain.SyncResult) (again bool, err error) {
	fetched, err := s.repo.FetchMain(ctx)
	if err != nil {
		return errors.Is(err, domain.ErrRefChanged), err
	}
	result.Remote = fetched.Origin
	if !fetched.Origin {
		return false, nil
	}
	result.Fetched = true
	result.RemoteHead = fetched.Tip

	push := "" // the commit origin lacks once local main is integrated
	err = s.repo.Integrate(ctx, fetched, func(in Integration) (err error) {
		push, err = s.integrate(ctx, in, fetched.Tip, policy, result)
		return err
	})
	if err != nil {
		return errors.Is(err, ErrMainMoved), err
	}
	if push == "" {
		return false, nil
	}
	pushed, err := s.repo.PushMain(ctx, push, fetched.Tip)
	if err != nil {
		return errors.Is(err, ErrPushRejected), err
	}
	// "Already up to date" means another sync published the same commit
	// first; nothing was transferred by this one.
	result.Pushed = result.Pushed || !pushed.UpToDate
	result.RemoteHead = push
	return false, nil
}

// backoff waits before pass attempt for a random time of 1 ns to limit,
// where limit is backoffBase doubled for each pass after the second, at
// most backoffDoublings times.
//
// Requires: attempt >= 2.
// Errors: the context's error when it ends first.
// Concurrency: blocks the calling goroutine only.
// Why full jitter: two writers that keep racing each other's pushes would
// otherwise retry in lockstep and race again.
// Why a cap: MaxAttempts is the caller's to choose, and an uncapped
// doubling turns the twentieth pass into a wait of hours, and overflows
// past the thirty-eighth.
func (s *Service) backoff(ctx context.Context, attempt int) error {
	limit := int64(backoffBase) << min(attempt-2, backoffDoublings)
	random := s.randInt64N
	if random == nil {
		random = rand.Int64N
	}
	wait := time.Duration(random(limit) + 1)
	if s.sleep != nil {
		return s.sleep(ctx, wait)
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// Stage names an exchange with origin of WriteThenSync, for a driver that
// shows what is going on.
type Stage int

// The stages of WriteThenSync, in the order they run.
const (
	// StageFetch is the fetch before the write.
	StageFetch Stage = iota
	// StageSync is the sync after it.
	StageSync
)

// Progress runs one stage of WriteThenSync: it must call step once and
// return its error as it is. A driver draws around it (the CLI a spinner);
// a nil Progress runs the stages directly.
type Progress func(stage Stage, step func() error) error

// UnpublishedError reports a write that is committed in the local
// repository while the sync after it failed, so origin does not have it
// yet: "committed locally, publish failed".
//
// It is not to be answered by running the write again, which would apply it
// twice, whatever Err matches (a remote that moved, a conflict, a lost
// connection): the commit stays on local main, and a later sync, or the
// next write, publishes it.
//
// Invariants: Err is the error of the sync, never nil, and the error reads
// as it: Error returns its text and errors.Is and errors.As see through to
// it, so that a caller who matched or printed the error of a failed sync
// after a write still does.
// Concurrency: read-only once returned; safe to read from any goroutine.
type UnpublishedError struct {
	// Commit is the commit of the write, as the write named it.
	Commit string
	// TxID is the id of the transaction of the write.
	TxID string
	// Err is why the sync failed.
	Err error
}

// Error returns the text of the error of the sync, unchanged.
func (e *UnpublishedError) Error() string { return e.Err.Error() }

// Unwrap returns the error of the sync.
func (e *UnpublishedError) Unwrap() error { return e.Err }

// WriteThenSync runs write, one write to the repository, in step with
// origin: a fetch first, which only fast-forwards and never discards a
// local commit, then the write, then a sync that pushes the write and
// replays it on top of anything origin received meanwhile. It is the one
// rule of every write that publishes itself, the CLI's and the SDK's.
//
// Guarantees: write runs only after a successful fetch, and the sync only
// after a successful write. Once write returned without error its result is
// returned, whatever the sync did: the write is committed. On a sync
// conflict the write is kept under refs/ledgerdb/conflicts/. A write that
// is committed while its last flush failed (domain.ErrDurabilityUnknown)
// keeps its result too, and is not synced: its error says that the device
// did not take the commit, and a later sync publishes it.
// Errors: the fetch's and write's, as they are, with the zero result, but
// for a write that failed with domain.ErrDurabilityUnknown, whose result
// comes back beside its error; the
// sync's as an *UnpublishedError that carries the commit and the transaction
// id of the write and reads and matches as the sync's error does. A write
// that returns the zero result named nothing it committed (the CLI's writes
// that are not one transaction: a collection applied, migrations, snapshots,
// a dry run), and the error of its sync comes back as it is: running such a
// write again repeats nothing.
// Concurrency: as safe as write and the ports; progress, when set, is called
// from the caller's goroutine, twice at most.
// Why the sync pushes first: the write is based on a fresh fetch, so a plain
// fast-forward push publishes it unless origin moved in between, and only
// then does the sync fetch and replay.
// Why the stages are spelled out for a nil progress: a function value built
// for it would be allocated on every write of an embedding program, which
// draws nothing.
//
// Time: O(w + f + y) | Space: O(w + f + y), where w is the cost of write, f
// that of Fetch and y that of Sync.
func (s *Service) WriteThenSync(ctx context.Context, write func() (chain.PutResult, error), progress Progress) (chain.PutResult, error) {
	var err error
	if progress == nil {
		err = s.repo.Fetch(ctx)
	} else {
		err = progress(StageFetch, func() error { return s.repo.Fetch(ctx) })
	}
	if err != nil {
		return chain.PutResult{}, err
	}
	written, err := write()
	if err != nil {
		if !errors.Is(err, domain.ErrDurabilityUnknown) {
			written = chain.PutResult{}
		}
		return written, err
	}
	if progress == nil {
		_, err = s.Sync(ctx, domain.SyncOptions{PushFirst: true})
	} else {
		err = progress(StageSync, func() error {
			_, err := s.Sync(ctx, domain.SyncOptions{PushFirst: true})
			return err
		})
	}
	if err != nil && written != (chain.PutResult{}) {
		err = &UnpublishedError{Commit: written.CommitHash, TxID: written.TxID, Err: err}
	}
	return written, err
}
