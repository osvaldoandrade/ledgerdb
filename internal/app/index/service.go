package index

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

type SyncService struct {
	fetcher       Fetcher
	source        CommitSource
	store         Store
	canonicalizer Canonicalizer
	decoder       Decoder
	patcher       Patcher
	hasher        Hasher
	specReader    IndexSpecReader
	observer      Observer
}

// SetObserver registers an Observer to receive per-tx and per-sync
// notifications. Passing nil disables observation. Must be called before
// invoking Sync from multiple goroutines.
func (s *SyncService) SetObserver(observer Observer) {
	s.observer = observer
}

func NewSyncService(fetcher Fetcher, source CommitSource, store Store, canonicalizer Canonicalizer, decoder Decoder, patcher Patcher, hasher Hasher) *SyncService {
	return &SyncService{
		fetcher:       fetcher,
		source:        source,
		store:         store,
		canonicalizer: canonicalizer,
		decoder:       decoder,
		patcher:       patcher,
		hasher:        hasher,
	}
}

// WithIndexSpecReader registers an optional reader used to materialize
// secondary indexes during sync. When unset, no secondary indexes are
// emitted and unique violations are not re-evaluated.
func (s *SyncService) WithIndexSpecReader(reader IndexSpecReader) *SyncService {
	s.specReader = reader
	return s
}

func (s *SyncService) Sync(ctx context.Context, repoPath string, opts SyncOptions) (SyncResult, error) {
	start := time.Now()
	result, err := s.syncInternal(ctx, repoPath, opts)
	if s.observer != nil {
		s.observer.OnSyncDuration(time.Since(start).Seconds())
		if err != nil {
			s.observer.OnSyncError("", classifyErr(err))
		} else {
			s.observer.OnSyncSuccess(result)
		}
	}
	return result, err
}

func (s *SyncService) syncInternal(ctx context.Context, repoPath string, opts SyncOptions) (SyncResult, error) {
	if err := s.ensureDeps(); err != nil {
		return SyncResult{}, err
	}

	if opts.Fetch {
		if s.fetcher == nil {
			return SyncResult{}, ErrFetchUnavailable
		}
		if err := s.fetcher.Fetch(ctx, repoPath); err != nil {
			return SyncResult{}, err
		}
	}

	result, err := s.syncMode(ctx, repoPath, opts)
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

func (s *SyncService) syncMode(ctx context.Context, repoPath string, opts SyncOptions) (SyncResult, error) {
	if NormalizeMode(opts.Mode) == ModeState {
		result, err := s.syncState(ctx, repoPath, opts)
		// The state tree is resolved before the first batch is applied, so
		// the history fallback never mixes the two sources in one index.
		if !errors.Is(err, ErrStateUnavailable) || result.Batches > 0 {
			return result, err
		}
	}
	return s.syncHistory(ctx, repoPath, opts)
}

// classifyErr returns a short, low-cardinality reason for use as a Prometheus
// label. Unknown errors are bucketed as "other" to avoid label explosion.
func classifyErr(err error) string {
	switch {
	case err == nil:
		return ""
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return "canceled"
	case errors.Is(err, ErrCommitNotFound):
		return "commit_not_found"
	case errors.Is(err, ErrFetchUnavailable):
		return "fetch_unavailable"
	case errors.Is(err, ErrMissingDocument):
		return "missing_document"
	case errors.Is(err, ErrPatchUnsupported):
		return "patch_unsupported"
	case errors.Is(err, ErrStateUnavailable):
		return "state_unavailable"
	case errors.Is(err, ErrMergeCommitUnsupported):
		return "merge_unsupported"
	default:
		return "other"
	}
}

// syncRun is the state shared by the SQLite transactions of one Sync call.
type syncRun struct {
	repoPath    string
	collections map[string]*collectionIndexes
	result      SyncResult
}

func newSyncRun(repoPath string, fetched bool) *syncRun {
	return &syncRun{
		repoPath:    repoPath,
		collections: make(map[string]*collectionIndexes),
		result:      SyncResult{Fetched: fetched},
	}
}

// collectionIndexes remembers, for one sync, the unique specs of a collection
// whose violations must be refreshed whenever the collection changes.
type collectionIndexes struct {
	unique []domain.IndexSpec
}

// txUnit is the work applied in one SQLite transaction. Observer events and
// counters are buffered and published only after the transaction commits, so
// audit records never describe changes that were rolled back.
type txUnit struct {
	tx       StoreTx
	events   []TxEvent
	touched  map[string][]string
	txs      int
	upserted int
	deleted  int
}

func (s *SyncService) beginUnit(ctx context.Context) (*txUnit, error) {
	tx, err := s.store.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return &txUnit{tx: tx, touched: make(map[string][]string)}, nil
}

// commitUnit refreshes the unique violations touched by the unit, commits it
// and only then publishes its counters and events.
func (s *SyncService) commitUnit(ctx context.Context, run *syncRun, unit *txUnit) error {
	if err := s.refreshTouchedViolations(ctx, run, unit); err != nil {
		_ = unit.tx.Rollback()
		return err
	}
	if err := unit.tx.Commit(); err != nil {
		return fmt.Errorf("commit index transaction: %w", err)
	}
	run.result.Batches++
	run.result.TxsApplied += unit.txs
	run.result.DocsUpserted += unit.upserted
	run.result.DocsDeleted += unit.deleted
	if s.observer != nil {
		for _, event := range unit.events {
			s.observer.OnTxApplied(event)
		}
	}
	return nil
}

func (s *SyncService) refreshTouchedViolations(ctx context.Context, run *syncRun, unit *txUnit) error {
	collections := make([]string, 0, len(unit.touched))
	for collection := range unit.touched {
		collections = append(collections, collection)
	}
	sort.Strings(collections)
	for _, collection := range collections {
		indexes := run.collections[collection]
		if indexes == nil || len(indexes.unique) == 0 {
			continue
		}
		scope := ViolationScope{DocIDs: unit.touched[collection]}
		if err := unit.tx.RefreshUniqueViolations(ctx, collection, indexes.unique, scope); err != nil {
			return fmt.Errorf("refresh unique violations for %s: %w", collection, err)
		}
	}
	return nil
}

func (s *SyncService) syncHistory(ctx context.Context, repoPath string, opts SyncOptions) (SyncResult, error) {
	state, err := s.store.GetState(ctx)
	if err != nil {
		return SyncResult{}, err
	}

	commitHashes, err := s.source.ListCommitHashes(ctx, repoPath, state.LastCommit)
	reset := false
	if err != nil {
		if errors.Is(err, ErrCommitNotFound) && opts.AllowReset {
			if err := s.store.Reset(ctx); err != nil {
				return SyncResult{}, err
			}
			state = State{}
			reset = true
			commitHashes, err = s.source.ListCommitHashes(ctx, repoPath, "")
		}
		if err != nil {
			return SyncResult{}, err
		}
	}

	run := newSyncRun(repoPath, opts.Fetch)
	run.result.Reset = reset
	run.result.Commits = len(commitHashes)

	batchSize := opts.BatchCommits
	if batchSize <= 0 {
		batchSize = 1
	}
	for start := 0; start < len(commitHashes); start += batchSize {
		end := min(start+batchSize, len(commitHashes))
		if err := s.applyCommitBatch(ctx, run, repoPath, commitHashes[start:end]); err != nil {
			return run.result, err
		}
	}

	result := run.result
	result.Collections = len(run.collections)
	if result.LastCommit == "" {
		result.LastCommit = state.LastCommit
	}
	return result, nil
}

// applyCommitBatch applies a run of commits in one transaction that also
// advances ledger_index_state to the last of them.
func (s *SyncService) applyCommitBatch(ctx context.Context, run *syncRun, repoPath string, commits []string) error {
	unit, err := s.beginUnit(ctx)
	if err != nil {
		return err
	}
	for _, commitHash := range commits {
		if err := s.applyCommit(ctx, run, unit, repoPath, commitHash); err != nil {
			_ = unit.tx.Rollback()
			return err
		}
	}
	last := commits[len(commits)-1]
	if err := unit.tx.SetState(ctx, State{LastCommit: last}); err != nil {
		_ = unit.tx.Rollback()
		return err
	}
	if err := s.commitUnit(ctx, run, unit); err != nil {
		return err
	}
	run.result.LastCommit = last
	return nil
}

func (s *SyncService) applyCommit(ctx context.Context, run *syncRun, unit *txUnit, repoPath, commitHash string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	txBlobs, err := s.source.CommitTxs(ctx, repoPath, commitHash)
	if err != nil {
		return err
	}
	decoded, err := s.decodeTxs(txBlobs)
	if err != nil {
		return err
	}
	return s.applyTxs(ctx, run, unit, decoded)
}

// syncState streams the state tree diff in bounded batches, one SQLite
// transaction per batch, so neither memory nor the size of a transaction
// grows with the size of the state.
func (s *SyncService) syncState(ctx context.Context, repoPath string, opts SyncOptions) (SyncResult, error) {
	indexed, err := s.store.GetState(ctx)
	if err != nil {
		return SyncResult{}, err
	}
	limits := BatchLimits{MaxTxs: opts.StateBatchSize}.Normalize()

	run := newSyncRun(repoPath, opts.Fetch)
	snapshot, err := s.source.StateTxsSince(ctx, repoPath, indexed, limits, s.stateBatchApplier(ctx, run, indexed))
	if err != nil && errors.Is(err, ErrCommitNotFound) && opts.AllowReset && run.result.Batches == 0 {
		if err := s.store.Reset(ctx); err != nil {
			return SyncResult{}, err
		}
		indexed = State{}
		run = newSyncRun(repoPath, opts.Fetch)
		run.result.Reset = true
		snapshot, err = s.source.StateTxsSince(ctx, repoPath, indexed, limits, s.stateBatchApplier(ctx, run, indexed))
	}

	result := run.result
	result.Collections = len(run.collections)
	if err != nil {
		return result, err
	}
	if snapshot.HeadHash == "" {
		result.LastCommit = indexed.LastCommit
		return result, nil
	}
	result.LastCommit = snapshot.HeadHash
	if snapshot.HeadHash != indexed.LastCommit {
		result.Commits = 1
	}
	return result, nil
}

// stateBatchApplier applies each state batch in its own transaction.
// ledger_index_state only moves with the last batch: a crash between batches
// leaves the previous state in place, and the next sync re-diffs from it and
// re-applies the (idempotent) upserts, so the index always converges.
func (s *SyncService) stateBatchApplier(ctx context.Context, run *syncRun, indexed State) StateBatchFunc {
	return func(batch StateBatch) error {
		advance := batch.Last && (batch.HeadHash != indexed.LastCommit || batch.StateHash != indexed.LastStateTree)
		if len(batch.Txs) == 0 && !advance {
			return nil
		}
		// Decode before opening the transaction to keep the write lock short.
		decoded, err := s.decodeTxs(batch.Txs)
		if err != nil {
			return err
		}
		unit, err := s.beginUnit(ctx)
		if err != nil {
			return err
		}
		if err := s.applyTxs(ctx, run, unit, decoded); err != nil {
			_ = unit.tx.Rollback()
			return err
		}
		if advance {
			next := State{LastCommit: batch.HeadHash, LastStateTree: batch.StateHash}
			if err := unit.tx.SetState(ctx, next); err != nil {
				_ = unit.tx.Rollback()
				return err
			}
		}
		return s.commitUnit(ctx, run, unit)
	}
}

type decodedTx struct {
	Tx    domain.Transaction
	Bytes []byte
}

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

	sort.Slice(decoded, func(i, j int) bool {
		if decoded[i].Tx.Timestamp == decoded[j].Tx.Timestamp {
			return decoded[i].Tx.TxID < decoded[j].Tx.TxID
		}
		return decoded[i].Tx.Timestamp < decoded[j].Tx.Timestamp
	})

	return decoded, nil
}

func (s *SyncService) applyTxs(ctx context.Context, run *syncRun, unit *txUnit, txs []decodedTx) error {
	for _, item := range txs {
		if err := ctx.Err(); err != nil {
			return err
		}
		tx := item.Tx
		if _, err := unit.tx.EnsureCollection(ctx, tx.Collection); err != nil {
			return err
		}
		indexes, err := s.collectionIndexes(ctx, run, unit, tx.Collection)
		if err != nil {
			return err
		}
		if err := s.applyTx(ctx, unit.tx, item); err != nil {
			return err
		}
		s.record(unit, tx, len(indexes.unique) > 0)
	}
	return nil
}

func (s *SyncService) applyTx(ctx context.Context, storeTx StoreTx, item decodedTx) error {
	tx := item.Tx
	switch tx.Op {
	case domain.TxOpPut:
		payload, err := s.canonicalizer.Canonicalize(ctx, tx.Snapshot)
		if err != nil {
			return err
		}
		return storeTx.UpsertDoc(ctx, tx.Collection, s.newRecord(tx, item.Bytes, payload, false))
	case domain.TxOpPatch:
		payload, err := s.applyPatch(ctx, storeTx, tx)
		if err != nil {
			return err
		}
		return storeTx.UpsertDoc(ctx, tx.Collection, s.newRecord(tx, item.Bytes, payload, false))
	case domain.TxOpMerge:
		payload, err := s.applyMerge(ctx, storeTx, tx)
		if err != nil {
			return err
		}
		return storeTx.UpsertDoc(ctx, tx.Collection, s.newRecord(tx, item.Bytes, payload, false))
	case domain.TxOpDelete:
		return storeTx.UpsertDoc(ctx, tx.Collection, s.newRecord(tx, item.Bytes, nil, true))
	default:
		return domain.ErrInvalidOp
	}
}

// record buffers the bookkeeping of an applied tx until its unit commits.
func (s *SyncService) record(unit *txUnit, tx domain.Transaction, trackKeys bool) {
	unit.txs++
	if tx.Op == domain.TxOpDelete {
		unit.deleted++
	} else {
		unit.upserted++
	}
	if trackKeys {
		unit.touched[tx.Collection] = append(unit.touched[tx.Collection], tx.DocID)
	}
	if s.observer != nil {
		unit.events = append(unit.events, TxEvent{
			TxID:       tx.TxID,
			Collection: tx.Collection,
			DocID:      tx.DocID,
			Op:         tx.Op.String(),
		})
	}
}

func (s *SyncService) applyPatch(ctx context.Context, storeTx StoreTx, tx domain.Transaction) ([]byte, error) {
	if s.patcher == nil {
		return nil, ErrPatchUnsupported
	}
	record, found, err := storeTx.GetDoc(ctx, tx.Collection, tx.DocID)
	if err != nil {
		return nil, err
	}
	if !found || record.Deleted {
		return nil, ErrMissingDocument
	}
	updated, err := s.patcher.Apply(ctx, record.Payload, tx.Patch)
	if err != nil {
		return nil, err
	}
	return s.canonicalizer.Canonicalize(ctx, updated)
}

func (s *SyncService) applyMerge(ctx context.Context, storeTx StoreTx, tx domain.Transaction) ([]byte, error) {
	if len(tx.Snapshot) > 0 {
		return s.canonicalizer.Canonicalize(ctx, tx.Snapshot)
	}
	if s.patcher == nil {
		return nil, ErrPatchUnsupported
	}
	record, found, err := storeTx.GetDoc(ctx, tx.Collection, tx.DocID)
	if err != nil {
		return nil, err
	}
	if !found || record.Deleted {
		return nil, ErrMissingDocument
	}
	updated, err := s.patcher.Apply(ctx, record.Payload, tx.Patch)
	if err != nil {
		return nil, err
	}
	return s.canonicalizer.Canonicalize(ctx, updated)
}

func (s *SyncService) newRecord(tx domain.Transaction, txBytes []byte, payload []byte, deleted bool) DocRecord {
	return DocRecord{
		DocID:         tx.DocID,
		Payload:       payload,
		TxHash:        s.hasher.SumHex(txBytes),
		TxID:          tx.TxID,
		Op:            tx.Op.String(),
		SchemaVersion: tx.SchemaVersion,
		UpdatedAt:     tx.Timestamp,
		Deleted:       deleted,
	}
}

// collectionIndexes materializes the index specs of a collection once per
// sync and, for unique specs, re-establishes the violation baseline with a
// full scan. The scan reads only the expression index, and running it once
// per sync (instead of trusting earlier runs) heals entries left stale by a
// spec change or by an older binary that wrote the same sidecar.
func (s *SyncService) collectionIndexes(ctx context.Context, run *syncRun, unit *txUnit, collection string) (*collectionIndexes, error) {
	if indexes, ok := run.collections[collection]; ok {
		return indexes, nil
	}
	indexes := &collectionIndexes{}
	if s.specReader != nil {
		specs, err := s.specReader.ReadCollectionIndexes(ctx, run.repoPath, collection)
		if err != nil {
			return nil, err
		}
		if len(specs) > 0 {
			if err := unit.tx.EnsureIndexes(ctx, collection, specs); err != nil {
				return nil, err
			}
		}
		indexes.unique = uniqueSpecs(specs)
		if err := unit.tx.RefreshUniqueViolations(ctx, collection, indexes.unique, ViolationScope{Full: true}); err != nil {
			return nil, fmt.Errorf("scan unique violations for %s: %w", collection, err)
		}
	}
	run.collections[collection] = indexes
	return indexes, nil
}

func uniqueSpecs(specs []domain.IndexSpec) []domain.IndexSpec {
	var unique []domain.IndexSpec
	for _, spec := range specs {
		if spec.Unique {
			unique = append(unique, spec)
		}
	}
	return unique
}

func (s *SyncService) ensureDeps() error {
	if s.store == nil || s.source == nil {
		return errors.New("missing dependencies")
	}
	if s.decoder == nil || s.canonicalizer == nil || s.hasher == nil {
		return errors.New("missing dependencies")
	}
	return nil
}
