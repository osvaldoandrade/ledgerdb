package index

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// SyncService brings the sidecar up to date with the head of main, in
// history or state mode (see the package comment).
//
// Invariants: the store, the source, the decoder, the canonicalizer and the
// hasher are required, and Sync fails without them; the fetcher, the
// patcher, the spec reader, the observer and the clock are optional, and
// each one's absence has a defined outcome (see the fields). The service has
// no repository path: its fetcher, source and spec reader are bound to the
// repository, and its store to the sidecar.
// Concurrency: the fields are set by NewSyncService and never change; Sync
// only reads them, so it may run from several goroutines at once when the
// ports allow it. Syncs of one sidecar may overlap, from one service or from
// several, in one process or in several: every SQLite transaction of a sync
// is conditional on the state the sync read (StoreTx.SetState), so the one
// that commits second is rolled back and starts again from the new state,
// and no transaction of the ledger is applied twice.
type SyncService struct {
	fetcher       Fetcher // nil: SyncOptions.Fetch fails with ErrFetchUnavailable
	source        CommitSource
	store         Store
	canonicalizer chain.Canonicalizer
	decoder       chain.Decoder
	patcher       chain.Patcher // nil: a patch fails with ErrPatchUnsupported
	hasher        chain.Hasher
	specReader    SpecReader  // nil: no indexes, no duplicate keys re-checked
	observer      Observer    // nil: nothing is reported
	clock         chain.Clock // nil: the observer gets syncs of 0 seconds
}

// NewSyncService builds a SyncService over its ports, the codecs
// (canonicalizer, decoder, patcher, hasher, and the clock that times a sync
// for the observer) and the optional ports of opts. ports.Fetcher,
// codecs.Patcher and codecs.Clock may be nil (see SyncService). A missing
// required port is reported by Sync, because a constructor without an error
// result cannot; no composition root builds one, and the characterization
// tests pin the error, as they pin what a service without a fetcher, a
// patcher or a clock does.
func NewSyncService(ports Ports, codecs chain.Codecs, opts Options) *SyncService {
	return &SyncService{
		fetcher:       ports.Fetcher,
		source:        ports.Commits,
		store:         ports.Store,
		canonicalizer: codecs.Canonicalizer,
		decoder:       codecs.Decoder,
		patcher:       codecs.Patcher,
		hasher:        codecs.Hasher,
		specReader:    opts.IndexSpecs,
		observer:      opts.Observer,
		clock:         codecs.Clock,
	}
}

// Sync brings the sidecar up to date with the head of main of the
// repository its source is bound to, as opts says: an optional fetch, a
// state or a history sync (syncMode), then the count of the duplicate keys
// of unique specs. With an observer, every call reports its wall time, read
// from the clock, and then its result or the reason of its failure
// (classifyErr).
//
// Guarantees: what a sync committed stays committed when a later step
// fails, and the result counts it. The rows and the recorded state move in
// one SQLite transaction, which fails when another sync moved the state
// first (see syncAttempts), so the next sync, in either mode, continues from
// what is recorded without applying anything twice; the package comment
// says what is recorded while a state sync spans several transactions.
// Errors: one that wraps no sentinel when a required port is nil, before any
// port is called; ErrFetchUnavailable, or the fetcher's error as it is;
// those of syncHistory and syncState; the store's error, wrapped, when the
// duplicate keys cannot be counted, with the full result of the sync that
// came before.
// Concurrency: see SyncService; the observer is called from this goroutine.
// Why the duration is clamped at zero: a scripted clock may go backwards;
// the production one (platform.MonotonicClock) keeps the monotonic reading
// of the time it returns, so its differences never are negative and do not
// follow changes of the wall clock.
//
// Time: O(c + t·log u) | Space: O(c + u + n), plus the ports' costs, where c
// is the number of commits a history sync lists, t the number of
// transactions applied, u the most transactions of one SQLite transaction
// (opts.BatchCommits commits in history mode, a batch in state mode), whose
// events and document ids are kept until it commits, and n the number of
// collections met; a sync that another one overlaps pays them again for each
// pass, at most syncAttempts times.
func (s *SyncService) Sync(ctx context.Context, opts SyncOptions) (SyncResult, error) {
	if s.observer == nil {
		return s.sync(ctx, opts)
	}
	start := s.now()
	result, err := s.sync(ctx, opts)
	s.observer.OnSyncDuration(max(0, s.now().Sub(start)).Seconds())
	if err != nil {
		s.observer.OnSyncError("", classifyErr(err))
	} else {
		s.observer.OnSyncSuccess(result)
	}
	return result, err
}

// now reads the clock that times a sync; without one it reads the zero
// time, so every sync lasts 0 seconds and nothing panics.
//
// Concurrency: as the clock.
func (s *SyncService) now() time.Time {
	if s.clock == nil {
		return time.Time{}
	}
	return s.clock.Now()
}

// sync is Sync without the observer's callbacks; see Sync for its
// guarantees and errors. Concurrency: see SyncService.
//
// Time: O(c + t·log u) | Space: O(c + u + n), with c, t, u and n as in Sync.
func (s *SyncService) sync(ctx context.Context, opts SyncOptions) (SyncResult, error) {
	if s.store == nil || s.source == nil || s.decoder == nil || s.canonicalizer == nil || s.hasher == nil {
		return SyncResult{}, errors.New("missing dependencies")
	}
	if opts.Fetch {
		if s.fetcher == nil {
			return SyncResult{}, ErrFetchUnavailable
		}
		if err := s.fetcher.Fetch(ctx); err != nil {
			return SyncResult{}, err
		}
	}
	result, err := s.syncMode(ctx, opts)
	if err != nil {
		return result, err
	}
	count, err := s.store.UniqueViolationCount(ctx)
	if err != nil {
		return result, fmt.Errorf("count unique violations: %w", err)
	}
	result.UniqueViolations = count
	return result, nil
}

// syncMode runs a state sync when opts.Mode is ModeState and a history sync
// otherwise. A state sync that fails with ErrStateUnavailable before it
// committed a batch falls back to a history sync, whose result and error
// replace its own, but for Reset: a sidecar the state sync emptied was
// emptied, whatever rebuilt it, so the result says so also when the history
// sync then fails.
//
// Why only before the first committed batch: the state tree is resolved
// before any batch is applied, so the fallback never mixes rows of the two
// sources in one sidecar; after a committed batch the error is returned.
// Concurrency: see SyncService.
//
// Time: O(c + t·log u) | Space: O(c + u + n), with c, t, u and n as in Sync.
func (s *SyncService) syncMode(ctx context.Context, opts SyncOptions) (SyncResult, error) {
	reset := false
	if NormalizeMode(opts.Mode) == ModeState {
		result, err := s.syncState(ctx, opts)
		if !errors.Is(err, ErrStateUnavailable) || result.Batches > 0 {
			return result, err
		}
		reset = result.Reset
	}
	result, err := s.syncHistory(ctx, opts)
	result.Reset = result.Reset || reset
	return result, err
}

// syncAttempts bounds the passes of one sync path: the first, and one more
// each time a transaction of the pass before found that another sync had
// moved the recorded state (ErrStateChanged).
//
// Why a bound at all: every further pass means that another sync committed,
// so the sidecar as a whole moved on and a pass soon finds nothing left to
// apply; the bound only stops a sidecar whose state row something else keeps
// rewriting from holding a sync for ever. Why four: two syncs that overlap
// settle in one more pass, and a watch, a serve and a manual sync that
// overlap in two.
const syncAttempts = 4

// syncErrorReasons names the reason Observer.OnSyncError receives for the
// errors a sync ends with, tested in order: a cancellation wins over any
// other cause in the same chain, then the first sentinel the error matches.
// The reasons are values of the reason label of ledgerdb_sync_errors_total,
// which alerts match on. Read-only.
var syncErrorReasons = [...]struct {
	err    error
	reason string
}{
	{context.Canceled, "canceled"},
	{context.DeadlineExceeded, "canceled"},
	{ErrCommitNotFound, "commit_not_found"},
	{ErrFetchUnavailable, "fetch_unavailable"},
	{ErrMissingDocument, "missing_document"},
	{ErrPatchUnsupported, "patch_unsupported"},
	{ErrStateUnavailable, "state_unavailable"},
	{ErrMergeCommitUnsupported, "merge_unsupported"},
}

// classifyErr returns a short, low-cardinality reason for use as a Prometheus
// label: "" for nil, the reason of the first row of syncErrorReasons that
// err matches with errors.Is, and "other" for any other error, so that
// unknown errors cannot explode the label's cardinality.
//
// Concurrency: pure; safe from any goroutine.
//
// Time: O(r·w) | Space: O(1), where r is the number of rows of
// syncErrorReasons and w the size of err's tree of wrapped errors.
func classifyErr(err error) string {
	if err == nil {
		return ""
	}
	for _, row := range syncErrorReasons {
		if errors.Is(err, row.err) {
			return row.reason
		}
	}
	return "other"
}

// resettable reports whether a sync may empty the sidecar and rebuild it:
// the caller allows it (allowed: SyncOptions.AllowReset, or
// SyncOptions.ResetReplayed for a history sync, which then asks holds), the
// source could not find the recorded commit (ErrCommitNotFound, wrapped or
// not), and batches, the SQLite transactions the sync committed so far, is
// zero, so that a reset never undoes progress the result already reports. A
// history sync lists its commits before it applies any, so its first pass
// always passes zero.
//
// Concurrency: pure; safe from any goroutine.
//
// Time: O(w) | Space: O(1), where w is the size of err's tree of wrapped
// errors.
func resettable(err error, allowed bool, batches int) bool {
	return allowed && batches == 0 && errors.Is(err, ErrCommitNotFound)
}

// holds reports whether the repository still holds commit, the recorded
// commit of a sidecar, which the source could not find in the history of
// main: the commit was rewritten, as a sync with origin rewrites the local
// commits it replays, and not lost (SyncOptions.ResetReplayed).
//
// Guarantees: it only reads. A commit the source reads, or refuses for its
// several parents, is held; any other failure, a missing commit and a
// context that ended among them, reads as not held, and the sync then
// fails with the error of its listing, as it does without the question.
// Concurrency: see SyncService.
// Why through CommitTxs: it is the read of one commit the source has, and a
// question asked once per rebuild needs no port of its own.
//
// Time: O(k) | Space: O(k), plus the port's cost, where k is the size of
// the transactions the commit added, which the source reads.
func (s *SyncService) holds(ctx context.Context, commit string) bool {
	_, err := s.source.CommitTxs(ctx, commit)
	return err == nil || errors.Is(err, ErrMergeCommitUnsupported)
}

// syncHistory replays the commits of main since the one the sidecar
// recorded, in passes (replayHistory): one when no other sync commits
// meanwhile, and another, from the state the sidecar then records, each time
// one did, up to syncAttempts.
//
// Guarantees: a commit is applied once, by this sync or by the one that
// moved the state first, never by both; the result adds up what every pass
// committed.
// Errors: those of replayHistory; ErrStateChanged, as the store returned
// it, when the last pass allowed lost its transaction too.
// Concurrency: see SyncService.
//
// Time: O(c + t·log u) | Space: O(c + u + n) per pass, with c, t, u and n as
// in Sync.
func (s *SyncService) syncHistory(ctx context.Context, opts SyncOptions) (SyncResult, error) {
	run := newSyncRun(opts.Fetch)
	for attempt := 1; ; attempt++ {
		result, err := s.replayHistory(ctx, opts, run)
		if !errors.Is(err, ErrStateChanged) || attempt == syncAttempts {
			return result, err
		}
		run.restart()
	}
}

// replayHistory is one pass of a history sync: it reads the recorded state,
// lists the commits of main after its commit and applies them oldest first,
// opts.BatchCommits of them per SQLite transaction (one when zero or
// negative). Each transaction is conditional on the state the one before it
// recorded, and records its last commit as the indexed state, so an
// interrupted sync resumes after the last transaction that committed.
//
// Reset: when the recorded commit is no longer in the history of main and
// resettable allows it, for any such commit with opts.AllowReset and for
// one the repository still holds with opts.ResetReplayed, the sidecar is
// emptied, every commit of main is replayed and the result says Reset.
// Guarantees: on success, the result counts the commits listed (and those
// earlier passes committed), the committed transactions with what they
// applied and the collections met, and names the last commit applied, or
// the recorded one when the pass had nothing to apply (none after a reset).
// A history sync records an empty state tree: it forgets the one a state
// sync recorded.
// Errors: the store's and the source's errors as they are, ErrCommitNotFound
// among them; those of applyCommits, ErrStateChanged among them. A failed
// listing or reset returns the zero result, Reset included, unless an
// earlier pass committed (syncRun.kept); a failed transaction returns what
// the ones before it committed, without the count of collections.
// Concurrency: see SyncService.
//
// Time: O(c + t·log u) | Space: O(c + u + n), with c, t, u and n as in Sync.
func (s *SyncService) replayHistory(ctx context.Context, opts SyncOptions, run *syncRun) (SyncResult, error) {
	recorded, err := s.store.GetState(ctx)
	if err != nil {
		return run.kept(), err
	}
	commits, err := s.source.ListCommitHashes(ctx, recorded.LastCommit)
	reset := resettable(err, opts.AllowReset, run.result.Batches) ||
		resettable(err, opts.ResetReplayed, run.result.Batches) && s.holds(ctx, recorded.LastCommit)
	if reset {
		if err := s.store.Reset(ctx); err != nil {
			return SyncResult{}, err
		}
		recorded = State{}
		commits, err = s.source.ListCommitHashes(ctx, "")
	}
	if err != nil {
		return run.kept(), err
	}

	run.recorded = recorded
	run.result.Reset = run.result.Reset || reset
	run.result.Commits = run.replayed + len(commits)
	before := run.result.Batches
	size := max(opts.BatchCommits, 1)
	for start := 0; start < len(commits); start += size {
		if err := s.applyCommits(ctx, run, commits[start:min(start+size, len(commits))]); err != nil {
			run.replayed += start
			return run.result, err
		}
	}

	result := run.result
	result.Collections = run.collections.len()
	if run.result.Batches == before {
		result.LastCommit = recorded.LastCommit
	}
	return result, nil
}

// applyCommits applies commits in one SQLite transaction that is
// conditional on the state the run knows the sidecar to record and records
// the last of them as the indexed state, and then names that commit in the
// result.
//
// Requires: commits is not empty and in the order of the history of main.
// Errors: those of withUnit and applyCommit; nothing of the transaction is
// kept then.
// Concurrency: see SyncService.
//
// Time: O(u·log u) | Space: O(u), plus the ports' costs, where u is the
// number of transactions of the commits: those of each commit are sorted,
// then the collections they touched, and the unit keeps an event and a
// document id for each until it commits.
func (s *SyncService) applyCommits(ctx context.Context, run *syncRun, commits []string) error {
	last := commits[len(commits)-1]
	err := s.withUnit(ctx, run, State{LastCommit: last}, func(unit *txUnit) error {
		for _, hash := range commits {
			if err := s.applyCommit(ctx, run, unit, hash); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	run.result.LastCommit = last
	return nil
}

// applyCommit reads the transactions one commit added and applies them in
// unit, by timestamp and then tx id.
//
// Errors: ctx.Err() when ctx has ended, checked first, so a cancelled sync
// stops at the next commit; the source's error as it is (among them
// ErrMergeCommitUnsupported); those of decodeTxs and applyTxs.
// Concurrency: see SyncService.
// Why the commit is read inside the open transaction: a transaction spans
// several commits, and reading them one at a time holds the transactions of
// one commit in memory, not those of the whole batch.
//
// Time: O(k·log k) | Space: O(k), plus the ports' costs, where k is the
// number of transactions of the commit.
func (s *SyncService) applyCommit(ctx context.Context, run *syncRun, unit *txUnit, hash string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	blobs, err := s.source.CommitTxs(ctx, hash)
	if err != nil {
		return err
	}
	decoded, err := s.decodeTxs(blobs)
	if err != nil {
		return err
	}
	return s.applyTxs(ctx, run, unit, decoded)
}

// syncState applies the difference between the state tree the sidecar
// recorded and the state tree of the head of main, in passes (diffState):
// one when no other sync commits meanwhile, and another each time one did,
// up to syncAttempts.
//
// Guarantees: the rows end at the state tree the last pass recorded, also
// when a pass that lost had already committed rows: every later pass then
// diffs again from the state tree the first of them started from, so that
// rows this sync wrote from an older head over those of the sync that won
// are written again from the head.
// Errors: those of diffState; ErrStateChanged, as the store returned it,
// when the last pass allowed lost its transaction too.
// Concurrency: see SyncService.
//
// Time: O(t·log u) | Space: O(u + n) per pass, with t, u and n as in Sync.
func (s *SyncService) syncState(ctx context.Context, opts SyncOptions) (SyncResult, error) {
	limits := BatchLimits{MaxTxs: opts.StateBatchSize}.Normalize()
	run := newSyncRun(opts.Fetch)
	for attempt := 1; ; attempt++ {
		before := run.result.Batches
		result, err := s.diffState(ctx, opts, limits, run)
		if !errors.Is(err, ErrStateChanged) || attempt == syncAttempts {
			return result, err
		}
		if run.result.Batches > before && !run.ahead {
			run.ahead, run.from = true, State{LastStateTree: run.from.LastStateTree}
		}
		run.restart()
	}
}

// diffState is one pass of a state sync: it reads the recorded state and
// applies the difference between its state tree (or the one an earlier pass
// of the run left rows from, see syncState) and the state tree of the head
// of main, in the bounded batches the source streams, one SQLite
// transaction per batch, so neither memory nor the size of a transaction
// grows with the size of the state. Every transaction is conditional on the
// state the one before it recorded; the last one records the head and the
// state tree of the snapshot the source pinned for the whole stream, the
// ones before it the state tree the pass diffs from and no commit (see
// stateBatchApplier).
//
// Reset: when the source cannot find the recorded commit and resettable
// allows it, the sidecar is emptied, the stream is asked again from the
// empty state and the result says Reset, also when that second stream fails.
// Guarantees: the result counts the committed transactions with what they
// applied and the collections met, also when the sync fails. On success it
// names the head of the snapshot, or the recorded commit when main does not
// exist, and counts one commit when the head moved.
// Errors: the store's and the source's errors as they are (ErrCommitNotFound
// and ErrStateUnavailable among them) and those of stateBatchApplier, which
// the source returns, ErrStateChanged among them. A failed reset returns the
// zero result, and so does a failed read of the state unless an earlier
// pass committed (syncRun.kept).
// Concurrency: see SyncService; the source calls the batch function back in
// this goroutine.
//
// Time: O(t·log u) | Space: O(u + n), with t, u and n as in Sync.
func (s *SyncService) diffState(ctx context.Context, opts SyncOptions, limits BatchLimits, run *syncRun) (SyncResult, error) {
	recorded, err := s.store.GetState(ctx)
	if err != nil {
		return run.kept(), err
	}
	run.recorded = recorded
	if !run.ahead {
		run.from = recorded
	}
	snapshot, err := s.source.StateTxsSince(ctx, run.from, limits, s.stateBatchApplier(ctx, run))
	if resettable(err, opts.AllowReset, run.result.Batches) {
		if err := s.store.Reset(ctx); err != nil {
			return SyncResult{}, err
		}
		recorded = State{}
		*run = syncRun{result: SyncResult{Fetched: opts.Fetch, Reset: true}}
		snapshot, err = s.source.StateTxsSince(ctx, State{}, limits, s.stateBatchApplier(ctx, run))
	}

	result := run.result
	result.Collections = run.collections.len()
	if err != nil {
		return result, err
	}
	if snapshot.HeadHash == "" {
		result.LastCommit = recorded.LastCommit
		return result, nil
	}
	result.LastCommit = snapshot.HeadHash
	if snapshot.HeadHash != recorded.LastCommit {
		result.Commits = 1
	}
	return result, nil
}

// stateBatchApplier returns the function the source calls with each batch
// of the stream of the current pass of run. A batch with transactions, or
// the last batch of a snapshot that differs from the recorded state in its
// head or its state tree, is applied in a SQLite transaction of its own;
// any other batch is skipped without touching the store, so an up-to-date
// sidecar is not locked for writing.
//
// Guarantees: every transaction is conditional on the state the run knows
// the sidecar to record. The last batch records the snapshot (its head and
// state tree) as the indexed state. A batch that is not the last records
// the state tree the pass diffs from and no commit: its rows are then ahead
// of the commit recorded before, so a history sync that followed an
// interruption would apply the same transactions to them again; without a
// commit it replays the whole history instead, and a state sync diffs from
// that tree again and re-applies the upserts, which carry whole documents
// and are idempotent. Either way the sidecar converges.
// Errors: those of decodeTxs, withUnit and applyTxs; the source stops at the
// first one and returns it.
// Concurrency: the function runs in the goroutine of the Sync call that
// created it, and only while it runs.
// Why the head is recorded by the last batch only: recorded earlier, a
// crash would make the next sync skip the documents of the batches that
// never committed.
// Why the batch is decoded before the transaction opens: the transaction,
// and the write lock it takes, last less.
//
// Time: O(1) | Space: O(1) to build. The returned function: O(k·log k) |
// O(k) per batch, plus the ports' costs, where k is the number of
// transactions of the batch.
func (s *SyncService) stateBatchApplier(ctx context.Context, run *syncRun) StateBatchFunc {
	return func(batch StateBatch) error {
		next := State{LastStateTree: run.from.LastStateTree}
		if batch.Last {
			next = State{LastCommit: batch.HeadHash, LastStateTree: batch.StateHash}
		}
		if len(batch.Txs) == 0 && (!batch.Last || next == run.recorded) {
			return nil
		}
		decoded, err := s.decodeTxs(batch.Txs)
		if err != nil {
			return err
		}
		return s.withUnit(ctx, run, next, func(unit *txUnit) error {
			return s.applyTxs(ctx, run, unit, decoded)
		})
	}
}

// syncRun is what the passes and the SQLite transactions of one sync path
// share: the collections met so far, the result and the state the sidecar
// records.
//
// Invariants: result counts only transactions that committed; a collection
// is in collections from its first transaction on, with its unique specs
// (nil when it has none), which are those of the pass that read them (see
// restart). recorded is the state the sidecar records as far as the run
// knows: the one the current pass read, then the one each transaction of
// the run that committed wrote; the next transaction is conditional on it.
// from is the state the current pass of a state sync diffs from, replayed
// the number of commits earlier passes of a history sync committed.
// Concurrency: owned by the goroutine of one Sync call.
type syncRun struct {
	collections metSet
	result      SyncResult
	recorded    State
	from        State
	// ahead: a pass of a state sync committed rows and then lost the state
	// to another sync, so from stays where that pass started (syncState).
	ahead    bool
	replayed int
	// unit is the transaction under way, or the last one: a run has one at
	// a time, and keeping it here saves an allocation per transaction.
	unit txUnit
}

// metCollection is a collection a run met: its unique specs, and whether
// they were read by a pass that has ended (stale), so that the current one
// reads them, and asks the store for their duplicates, again.
type metCollection struct {
	unique []domain.IndexSpec
	stale  bool
}

// metSet is the collections a run met, by name.
//
// Invariants: the first collection met is in name and first (some says
// there is one), every other in rest, which is nil until there is a second.
// Why the first apart: most syncs meet one collection (a document written,
// the steady state of a sidecar that follows its repository), and a map
// would cost each of them two allocations and every transaction a hash.
type metSet struct {
	name  string
	first metCollection
	some  bool
	rest  map[string]metCollection
}

// get returns the collection met under name, and whether there is one.
func (m *metSet) get(name string) (metCollection, bool) {
	if m.some && m.name == name {
		return m.first, true
	}
	met, ok := m.rest[name]
	return met, ok
}

// put records met as the collection name, new or met before.
func (m *metSet) put(name string, met metCollection) {
	switch {
	case !m.some || m.name == name:
		m.name, m.first, m.some = name, met, true
	case m.rest == nil:
		m.rest = map[string]metCollection{name: met}
	default:
		m.rest[name] = met
	}
}

// len returns the number of collections met.
func (m *metSet) len() int {
	if !m.some {
		return 0
	}
	return 1 + len(m.rest)
}

// newSyncRun starts the run of one sync path; fetched is reported in its
// result.
func newSyncRun(fetched bool) *syncRun {
	return &syncRun{result: SyncResult{Fetched: fetched}}
}

// kept is the result of a run whose current pass failed before it applied
// anything: the zero result when the run committed nothing, as a sync that
// could not start reports; what the earlier passes committed otherwise.
func (r *syncRun) kept() SyncResult {
	if r.result.Batches == 0 {
		return SyncResult{}
	}
	return r.result
}

// restart prepares the run for another pass, after a transaction of this
// one found that another sync had moved the recorded state: every collection
// met so far becomes stale, since the transaction that asked the store for
// the duplicates of some of them was rolled back.
//
// Time: O(n) | Space: O(1), where n is the number of collections met.
func (r *syncRun) restart() {
	r.collections.first.stale = true
	for name, met := range r.collections.rest {
		met.stale = true
		r.collections.rest[name] = met
	}
}

// txUnit is the work applied in one SQLite transaction. Observer events and
// counters are buffered and published only after the transaction commits, so
// audit records never describe changes that were rolled back.
//
// Invariants: touched holds only collections with unique specs, each with
// the documents written to it in the unit, in the order written and with
// repeats, and is nil until the first of them; events stays empty when the
// service has no observer. patched is set once the unit read a row of the
// sidecar to build a document on (a patch, or a merge without snapshot).
// Concurrency: owned by the goroutine of one Sync call.
type txUnit struct {
	tx       StoreTx
	events   []TxEvent
	touched  map[string][]string
	txs      int
	upserted int
	deleted  int
	patched  bool
}

// withUnit runs fill in a new SQLite transaction and commits it. After fill
// it makes the transaction conditional on the state the run knows the
// sidecar to record, recording next in its place (StoreTx.SetState), and
// re-checks the unique keys of the documents fill wrote (refreshTouched);
// once the transaction committed, next is what the run knows the sidecar to
// record, its counters join the run's result and its events go to the
// observer. When any step fails, or panics, the transaction is rolled back
// and nothing of it is counted or reported.
//
// Guarantees: the transaction never outlives the call: a panic of fill or
// of a port rolls it back on its way up, so the store's write lock, and the
// connection behind it, are free again whoever recovers. A fill that fails
// after it built a document on a row of the sidecar (txUnit.patched) is
// checked against the recorded state before it is believed: when another
// sync moved the state, the row was not the one the transaction was written
// for, and the failure is that lost race, ErrStateChanged, which the sync
// answers by starting again, not the error of the row (ErrMissingDocument,
// a patch that does not apply).
// Errors: Store.Begin's error as it is (there is nothing to roll back);
// fill's and SetState's errors as they are, ErrStateChanged among them when
// another sync committed since the run read the state; that of
// refreshTouched; the commit's error, wrapped, without a rollback, since a
// transaction whose commit failed is over.
// Concurrency: see SyncService; the transaction holds what the store's
// transaction holds (SQLite's write lock, once it writes) until it ends.
// Why one function that takes the work: every transaction of both sync paths
// opens, checks the state, re-checks the keys, rolls back and commits in
// this order, which is what keeps the sidecar and the reports consistent, so
// the order lives in one place.
// Why the state is checked after the work and not before: the transaction
// holds the write lock from its first write to its end, so the check holds
// for all of it wherever it stands, and after the work it costs the sync
// that wins nothing: one statement checks the state and records the next.
// The work that fails for want of that check costs one statement more, on
// the way to the rollback.
//
// Time: O(u + v·log v) | Space: O(u + v), plus fill's and the ports' costs,
// where u is the number of transactions fill applies and v the number of
// collections they touched.
func (s *SyncService) withUnit(ctx context.Context, run *syncRun, next State, fill func(unit *txUnit) error) error {
	tx, err := s.store.Begin(ctx)
	if err != nil {
		return err
	}
	unit := &run.unit
	*unit = txUnit{tx: tx}
	open := true
	defer func() {
		if open {
			_ = tx.Rollback() // a step failed or panicked: nothing of the unit stays
		}
	}()
	if err = fill(unit); err == nil {
		err = tx.SetState(ctx, run.recorded, next)
	} else if unit.patched {
		if lost := tx.SetState(ctx, run.recorded, run.recorded); errors.Is(lost, ErrStateChanged) {
			err = lost
		}
	}
	if err == nil {
		err = s.refreshTouched(ctx, run, unit)
	}
	if err != nil {
		return err
	}
	open = false
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit index transaction: %w", err)
	}
	run.recorded = next
	run.result.Batches++
	run.result.TxsApplied += unit.txs
	run.result.DocsUpserted += unit.upserted
	run.result.DocsDeleted += unit.deleted
	for _, event := range unit.events {
		s.observer.OnTxApplied(event)
	}
	return nil
}

// refreshTouched re-checks, inside the unit, the unique keys of the
// documents the unit wrote, one collection at a time in the order of their
// names, so the recorded duplicates are exact when the unit commits.
//
// Requires: every collection of unit.touched has unique specs in
// run.collections (record tracks no other).
// Errors: the store's error, wrapped with the name of the collection, for
// the first collection whose re-check fails.
// Concurrency: see SyncService.
// Why sorted: a map has no order, and the store must be called in the same
// order on every run.
//
// Time: O(v·log v) | Space: O(v), plus the store's cost, where v is the
// number of collections touched.
func (s *SyncService) refreshTouched(ctx context.Context, run *syncRun, unit *txUnit) error {
	collections := make([]string, 0, len(unit.touched))
	for collection := range unit.touched {
		collections = append(collections, collection)
	}
	sort.Strings(collections)
	for _, collection := range collections {
		scope := ViolationScope{DocIDs: unit.touched[collection]}
		met, _ := run.collections.get(collection)
		if err := unit.tx.RefreshUniqueViolations(ctx, collection, met.unique, scope); err != nil {
			return fmt.Errorf("refresh unique violations for %s: %w", collection, err)
		}
	}
	return nil
}

// decodedTx is a transaction with the bytes it was decoded from, which its
// sidecar row names by their hash.
type decodedTx struct {
	Tx    domain.Transaction
	Bytes []byte
}

// decodeTxs decodes and validates blobs and sorts the transactions by
// timestamp, then by tx id.
//
// Errors: the decoder's error, or that of domain.Transaction.Validate (such
// as domain.ErrTxIDRequired, domain.ErrInvalidOp, domain.ErrMissingPayload),
// as it is, for the first blob that fails; no transaction is returned then.
// Concurrency: see SyncService.
// Why sorted: a source lists transactions in the order of their paths in the
// tree, which says nothing about time, and a commit without parent lists
// every transaction of a stream; by timestamp and tx id, the transactions of
// a document apply in the order they were written, whatever the layout of
// the tree.
// Why sort.Slice and not slices.SortFunc: the comparison indexes the slice
// instead of copying two large elements, and measured twice as fast on a
// thousand transactions. Why not for one transaction: sort.Slice allocates
// before it looks at the length, and a sync of one document, the steady
// state of a sidecar that follows its repository, has nothing to sort.
//
// Time: O(k·log k) | Space: O(k), plus the decoder's cost, where k is
// len(blobs).
func (s *SyncService) decodeTxs(blobs []CommitTx) ([]decodedTx, error) {
	decoded := make([]decodedTx, 0, len(blobs))
	for _, blob := range blobs {
		tx, err := s.decoder.Decode(blob.Bytes)
		if err != nil {
			return nil, err
		}
		if err := tx.Validate(); err != nil {
			return nil, err
		}
		decoded = append(decoded, decodedTx{Tx: tx, Bytes: blob.Bytes})
	}
	if len(decoded) < 2 {
		return decoded, nil
	}
	sort.Slice(decoded, func(i, j int) bool {
		if decoded[i].Tx.Timestamp == decoded[j].Tx.Timestamp {
			return decoded[i].Tx.TxID < decoded[j].Tx.TxID
		}
		return decoded[i].Tx.Timestamp < decoded[j].Tx.Timestamp
	})
	return decoded, nil
}

// applyTxs applies txs in the unit, in order. For each one it makes sure the
// collection has a table, materializes the collection's indexes at its first
// transaction of the pass (collectionIndexes), writes the row (applyTx) and
// books the transaction in the unit.
//
// Errors: ctx.Err() when ctx has ended, checked before each transaction; the
// store's error as it is; those of collectionIndexes and applyTx. The caller
// rolls the unit back.
// Concurrency: see SyncService.
// Why by pointer: a decoded transaction is large, and this loop is the hot
// path of a sync.
//
// Time: O(u) | Space: O(u), plus the ports' costs, where u is len(txs).
func (s *SyncService) applyTxs(ctx context.Context, run *syncRun, unit *txUnit, txs []decodedTx) error {
	for i := range txs {
		item := &txs[i]
		if err := ctx.Err(); err != nil {
			return err
		}
		if _, err := unit.tx.EnsureCollection(ctx, item.Tx.Collection); err != nil {
			return err
		}
		unique, err := s.collectionIndexes(ctx, run, unit, item.Tx.Collection)
		if err != nil {
			return err
		}
		if err := s.applyTx(ctx, unit, item); err != nil {
			return err
		}
		unit.record(&item.Tx, len(unique) > 0, s.observer != nil)
	}
	return nil
}

// collectionIndexes returns the unique specs of collection. At the
// collection's first transaction of a pass it reads the collection's specs,
// materializes them in the unit and asks the store for the duplicates of
// its unique specs over every key (ViolationScope.Full), naming the state
// the unit is conditional on; later transactions get the specs the run
// remembers.
//
// Guarantees: the specs are read once per pass and collection; the
// collection is remembered, and counted in the result, also without specs
// or without a spec reader.
// Errors: the spec reader's and the store's errors as they are, but that of
// the full refresh, which is wrapped with the name of the collection.
// Concurrency: see SyncService.
// Why the specs are read at every sync: they are files in the repository's
// directory that another process writes at any time (`collection apply`),
// and no commit says that one changed; a sync that did not look would miss
// an index declared since the last one. Why a full refresh is asked for at
// every sync, even with no unique spec: only the store knows whether what
// it recorded is still exact for these specs (it scans when the specs
// changed, when it rebuilt an index, or when something else wrote the
// sidecar since, and not otherwise); with no unique spec the refresh clears
// what earlier specs left.
//
// Time: O(p) | Space: O(p), plus the ports' costs, where p is the number of
// specs of the collection.
func (s *SyncService) collectionIndexes(ctx context.Context, run *syncRun, unit *txUnit, collection string) ([]domain.IndexSpec, error) {
	if met, ok := run.collections.get(collection); ok && !met.stale {
		return met.unique, nil
	}
	if s.specReader == nil {
		run.collections.put(collection, metCollection{})
		return nil, nil
	}
	specs, err := s.specReader.ReadCollectionIndexes(ctx, collection)
	if err != nil {
		return nil, err
	}
	if len(specs) > 0 {
		if err := unit.tx.EnsureIndexes(ctx, collection, specs); err != nil {
			return nil, err
		}
	}
	var unique []domain.IndexSpec
	for _, spec := range specs {
		if spec.Unique {
			unique = append(unique, spec)
		}
	}
	if err := unit.tx.RefreshUniqueViolations(ctx, collection, unique, ViolationScope{Full: true, Recorded: run.recorded}); err != nil {
		return nil, fmt.Errorf("scan unique violations for %s: %w", collection, err)
	}
	run.collections.put(collection, metCollection{unique: unique})
	return unique, nil
}

// applyTx writes the sidecar row of one transaction: the document it leaves
// (payload), the hash of its bytes, its id, operation name, schema version
// and timestamp, and whether it deleted the document.
//
// Errors: those of payload; the store's error as it is.
// Concurrency: see SyncService.
//
// Time: O(d + b) | Space: O(d), plus the ports' costs, where d is the size of
// the document and b that of the transaction's bytes, which are hashed.
func (s *SyncService) applyTx(ctx context.Context, unit *txUnit, item *decodedTx) error {
	tx := &item.Tx
	payload, err := s.payload(ctx, unit, tx)
	if err != nil {
		return err
	}
	return unit.tx.UpsertDoc(ctx, tx.Collection, DocRecord{
		DocID:         tx.DocID,
		Payload:       payload,
		TxHash:        s.hasher.SumHex(item.Bytes),
		TxID:          tx.TxID,
		Op:            tx.Op.String(),
		SchemaVersion: tx.SchemaVersion,
		UpdatedAt:     tx.Timestamp,
		Deleted:       tx.Op == domain.TxOpDelete,
	})
}

// payload returns the document tx leaves, in canonical JSON: nil for a
// delete; the canonical snapshot of a put, or of a merge that carries one;
// for a patch, or a merge that carries a patch, the canonical result of the
// patch applied to the payload the sidecar holds, read through the unit's
// transaction so that it sees the unit's own earlier writes; the unit then
// notes that it built on a row (txUnit.patched).
//
// Errors: domain.ErrInvalidOp for an unknown operation (decodeTxs rejects
// those first); ErrPatchUnsupported for a patch without a patcher;
// ErrMissingDocument when the sidecar holds no live row for the document;
// the errors of the store, the patcher and the canonicalizer as they are.
// Concurrency: see SyncService.
//
// Time: O(d) | Space: O(d), plus the ports' costs, where d is the size of the
// document and of the patch.
func (s *SyncService) payload(ctx context.Context, unit *txUnit, tx *domain.Transaction) ([]byte, error) {
	switch {
	case tx.Op == domain.TxOpDelete:
		return nil, nil
	case tx.Op == domain.TxOpPut, tx.Op == domain.TxOpMerge && len(tx.Snapshot) > 0:
		return s.canonicalizer.Canonicalize(ctx, tx.Snapshot)
	case tx.Op != domain.TxOpPatch && tx.Op != domain.TxOpMerge:
		return nil, domain.ErrInvalidOp
	case s.patcher == nil:
		return nil, ErrPatchUnsupported
	}
	current, found, err := unit.tx.GetDoc(ctx, tx.Collection, tx.DocID)
	if err != nil {
		return nil, err
	}
	unit.patched = true
	if !found || current.Deleted {
		return nil, ErrMissingDocument
	}
	patched, err := s.patcher.Apply(ctx, current.Payload, tx.Patch)
	if err != nil {
		return nil, err
	}
	return s.canonicalizer.Canonicalize(ctx, patched)
}

// record books one applied transaction in the unit: its counters, its
// document among the touched ones when trackKey is set (its collection has
// unique specs), and its event when observe is set (the service has an
// observer). Nothing is reported before the unit commits.
//
// Concurrency: see txUnit.
func (u *txUnit) record(tx *domain.Transaction, trackKey, observe bool) {
	u.txs++
	if tx.Op == domain.TxOpDelete {
		u.deleted++
	} else {
		u.upserted++
	}
	if trackKey {
		if u.touched == nil {
			u.touched = make(map[string][]string)
		}
		u.touched[tx.Collection] = append(u.touched[tx.Collection], tx.DocID)
	}
	if observe {
		u.events = append(u.events, TxEvent{TxID: tx.TxID, Collection: tx.Collection, DocID: tx.DocID, Op: tx.Op.String()})
	}
}
