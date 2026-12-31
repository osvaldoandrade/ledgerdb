package truncate

import (
	"context"
	"errors"
	"fmt"
	"math"
	"path"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// thresholdLayouts are the time layouts a threshold may take, tried in this
// order once it is not an integer Unix time: RFC 3339 with or without
// fractional seconds, and a bare date, which is midnight UTC. Read-only.
var thresholdLayouts = [...]string{time.RFC3339Nano, time.RFC3339, time.DateOnly}

// unixUnits reads an integer Unix timestamp by magnitude, so seconds,
// milliseconds, microseconds and nanoseconds all work: the first row whose
// bound the value is below gives its unit, and a value above every bound is
// nanoseconds. Seconds therefore run until year 5138, and every unit covers
// the dates from 1973 on. Read-only.
var unixUnits = [...]struct {
	below int64 // exclusive upper bound of the values read in this unit
	scale int64 // nanoseconds per unit
}{
	{1e11, 1e9}, // seconds
	{1e14, 1e6}, // milliseconds
	{1e17, 1e3}, // microseconds
}

// Service plans the truncation of the history older than a threshold and
// has the plan recorded; the package comment says what a plan keeps and
// where it is recorded.
//
// Invariants: the ports are bound to repoPath too; the composition root
// builds them from the path the driver resolved.
// Concurrency: the fields are set by NewService and never change, so
// Truncate may run from several goroutines at once when the ports allow it.
type Service struct {
	repoPath string
	ports    Ports
	decoder  chain.Decoder
}

// NewService builds a Service bound to the repository at repoPath, over
// ports bound to the same repository and the decoder of the transactions it
// plans on. A blank repoPath is kept as it is and refused by Truncate. A dry
// run does not call ports.Executor.
//
// Why no stream layout: a truncate names streams by path and filters a
// collection by the prefix documents/<collection>/, which both layouts
// share.
func NewService(repoPath string, ports Ports, decoder chain.Decoder) *Service {
	return &Service{repoPath: repoPath, ports: ports, decoder: decoder}
}

// Truncate plans the truncation of the history of the repository the
// service is bound to older than opts.Before, limited to opts.Collection
// when it is set, and unless opts.DryRun has the executor record the plan.
//
// Requires: opts.Before, and opts.Yes outside a dry run.
// Guarantees: no transaction is removed and main never moves; a dry run
// calls no executor. The plan lists only the streams that would drop a
// transaction, sorted by path. A plan that is recorded was computed on the
// commit main still pointed to when it was recorded: the executor names
// that commit before the first stream is read (Executor.MainHead) and
// refuses the plan when main has moved since.
// Errors: ErrTruncateThresholdRequired, ErrTruncateConfirmation and
// domain.ErrRepoPathRequired for a blank bound path, tested in this order
// before any port is called; the errors of buildPlan; the executor's error
// as it is, with the result holding the plan: among them one that matches
// domain.ErrRefChanged when a write moved main meanwhile, after which
// running the truncate again plans on the new main, and
// domain.ErrDurabilityUnknown, wrapped, whose result also holds the
// execution: the plan is recorded where it says, and only the flush that
// makes the record durable failed. Every other error comes with a zero
// result.
// Concurrency: see Service; the streams are planned one at a time.
//
// Time: O(S + Σb + P·log P) | Space: O(S + B + P), where S is the number of
// streams listed, b the size of the transactions of one planned stream, B
// the largest b and P the number of streams in the plan.
func (s *Service) Truncate(ctx context.Context, opts TruncateOptions) (TruncateResult, error) {
	if strings.TrimSpace(opts.Before) == "" {
		return TruncateResult{}, ErrTruncateThresholdRequired
	}
	if !opts.DryRun && !opts.Yes {
		return TruncateResult{}, ErrTruncateConfirmation
	}
	if err := domain.RequireRepoPath(s.repoPath); err != nil {
		return TruncateResult{}, err
	}
	plan, base, err := s.buildPlan(ctx, opts)
	if err != nil {
		return TruncateResult{}, err
	}

	result := TruncateResult{Plan: plan, DryRun: opts.DryRun}
	if opts.DryRun {
		return result, nil
	}
	exec, err := s.ports.Executor.Truncate(ctx, plan, base)
	if err == nil || errors.Is(err, domain.ErrDurabilityUnknown) {
		result.Execution = &exec
	}
	return result, err
}

// buildPlan plans every stream the lister names, in its order, and keeps the
// plans that drop at least one transaction, sorted by stream path. Outside
// a dry run it also returns the commit the plan is bound to: main as the
// executor names it before the streams are listed, so that a plan the
// executor accepts for that commit was read from it whole.
//
// Guarantees: base is "" in a dry run, which records nothing and calls no
// executor, and in a repository without commits.
// Errors: those of parseThreshold for opts.Before; the executor's, for the
// head of main, and the lister's, each as it is; ErrInvalidThreshold,
// wrapped, for an invalid opts.Collection, checked only after the listing;
// ctx.Err() when ctx ends, noticed between two streams; the errors of
// planStream.
//
// Time: O(S + Σb + P·log P) | Space: O(S + B + P), with S, b, B and P as in
// Truncate.
func (s *Service) buildPlan(ctx context.Context, opts TruncateOptions) (plan TruncatePlan, base string, err error) {
	thresholdTs, thresholdTxID, err := parseThreshold(opts.Before)
	if err != nil {
		return TruncatePlan{}, "", err
	}
	if !opts.DryRun {
		if base, err = s.ports.Executor.MainHead(ctx); err != nil {
			return TruncatePlan{}, "", err
		}
	}
	streams, err := s.ports.Streams.ListDocStreams(ctx)
	if err != nil {
		return TruncatePlan{}, "", err
	}
	collection := strings.TrimSpace(opts.Collection)
	prefix := ""
	if collection != "" {
		if !domain.IsValidCollectionName(collection) {
			return TruncatePlan{}, "", fmt.Errorf("%w: invalid collection name", ErrInvalidThreshold)
		}
		prefix = path.Join(domain.DocumentsRoot, collection) + "/"
	}

	plan = TruncatePlan{ThresholdTimestamp: thresholdTs, ThresholdTxID: thresholdTxID, Collection: collection}
	for _, streamPath := range streams {
		if err := ctx.Err(); err != nil {
			return TruncatePlan{}, "", err
		}
		if prefix != "" && !strings.HasPrefix(streamPath+"/", prefix) {
			continue
		}
		streamPlan, err := s.planStream(ctx, streamPath, thresholdTs, thresholdTxID)
		if err != nil {
			return TruncatePlan{}, "", err
		}
		if streamPlan.DroppedTx > 0 {
			plan.Streams = append(plan.Streams, streamPlan)
		}
	}
	sort.Slice(plan.Streams, func(i, j int) bool { return plan.Streams[i].StreamPath < plan.Streams[j].StreamPath })
	return plan, base, nil
}

// planStream plans the stream at streamPath: its transactions from the
// oldest one at or after the threshold to the head are kept (the head alone
// when no older one is at or after it), and those before them dropped.
//
// Requires: the threshold is thresholdTxID when it is set, thresholdTs
// otherwise.
// Guarantees: a stream without HEAD, or whose root is at or after the
// threshold, drops nothing. NewBaseHash names the first kept transaction
// only when something is dropped and that transaction carries the whole
// document.
// Errors: the store's errors as they are; a stream that does not decode or
// link from HEAD (chain.ErrDecode, chain.ErrDuplicateHash, chain.ErrCycle,
// chain.ErrMissingTx), wrapped with the path of the stream.
// Why it reads every transaction: a truncate reasons about the whole
// history, and chain.IndexBlobs, the one assembly of an index from the files
// of a stream, applies the same link checks (duplicate content, cycles,
// dangling parents) as reads, maintenance and integrity.
//
// Time: O(b + t) | Space: O(b), where b is the size of the stream's
// transactions and t their number.
func (s *Service) planStream(ctx context.Context, streamPath string, thresholdTs int64, thresholdTxID string) (TruncateStreamPlan, error) {
	head, _, err := s.ports.Read.LoadStreamHead(ctx, streamPath)
	if err != nil {
		return TruncateStreamPlan{}, err
	}
	if head == "" {
		return TruncateStreamPlan{StreamPath: streamPath}, nil
	}
	blobs, err := s.ports.Read.LoadStreamTxs(ctx, streamPath)
	if err != nil {
		return TruncateStreamPlan{}, err
	}
	index, err := chain.IndexBlobs(blobs, s.decoder, chain.IndexOptions{})
	if err != nil {
		return TruncateStreamPlan{}, fmt.Errorf("%s: %w", streamPath, err)
	}
	entries, err := index.Chain(head) // newest first
	if err != nil {
		return TruncateStreamPlan{}, fmt.Errorf("%s: %w", streamPath, err)
	}

	// keep is the index in entries of the oldest kept transaction: the
	// oldest one at or after the threshold, searched from the root, or the
	// head, which is kept whatever its time.
	keep := 0
	for i := len(entries) - 1; i > 0; i-- {
		if isAtOrAfterThreshold(entries[i].Tx, thresholdTs, thresholdTxID) {
			keep = i
			break
		}
	}
	plan := TruncateStreamPlan{StreamPath: streamPath, KeptTx: keep + 1, DroppedTx: len(entries) - 1 - keep}
	if plan.DroppedTx > 0 && chain.IsSnapshot(entries[keep].Tx) {
		plan.NewBaseHash = entries[keep].Hash
	}
	return plan, nil
}

// parseThreshold reads a threshold (--before): an integer Unix time whose
// unit its magnitude tells (unixUnits), a time in one of thresholdLayouts, or
// a transaction id. It returns the threshold in Unix nanoseconds, or the
// transaction id, never both.
//
// Errors: ErrTruncateThresholdRequired for a blank value; ErrInvalidThreshold
// wrapped with the quoted value, for a time whose Unix nanoseconds do not
// fit an int64, given as a Unix time or in a layout (after year 2262, or
// before year 1678, which only a layout can name), and for anything that is
// none of the three forms. An integer that is zero or negative is not a
// Unix time and is read as the other forms.
// Why a time out of range is refused: its nanoseconds would wrap around
// (time.Time.UnixNano), and 3000-01-01 would cut the history in 1830.
//
// Time: O(n) | Space: O(n), where n is the length of before, which a layout
// that does not match and the error copy.
func parseThreshold(before string) (int64, string, error) {
	before = strings.TrimSpace(before)
	if before == "" {
		return 0, "", ErrTruncateThresholdRequired
	}
	if v, err := strconv.ParseInt(before, 10, 64); err == nil && v > 0 {
		nanos, ok := unixToNanos(v)
		if !ok {
			return 0, "", fmt.Errorf("%w: %q is out of range (after year 2262)", ErrInvalidThreshold, before)
		}
		return nanos, "", nil
	}
	for _, layout := range thresholdLayouts {
		t, err := time.Parse(layout, before)
		switch {
		case err != nil:
			continue
		case t.After(time.Unix(0, math.MaxInt64)):
			return 0, "", fmt.Errorf("%w: %q is out of range (after year 2262)", ErrInvalidThreshold, before)
		case t.Before(time.Unix(0, math.MinInt64)):
			return 0, "", fmt.Errorf("%w: %q is out of range (before year 1678)", ErrInvalidThreshold, before)
		}
		return t.UnixNano(), "", nil
	}
	if looksLikeULID(before) {
		return 0, before, nil
	}
	return 0, "", fmt.Errorf("%w: %q", ErrInvalidThreshold, before)
}

// unixToNanos converts the positive Unix timestamp v, in the unit unixUnits
// gives its magnitude, to nanoseconds; ok is false when they do not fit an
// int64 (after year 2262).
//
// Time: O(1) | Space: O(1).
func unixToNanos(v int64) (nanos int64, ok bool) {
	scale := int64(1) // above every bound: nanoseconds already
	for _, unit := range unixUnits {
		if v < unit.below {
			scale = unit.scale
			break
		}
	}
	if v > math.MaxInt64/scale {
		return 0, false
	}
	return v * scale, true
}

// looksLikeULID reports whether value has the shape of a transaction id: 26
// characters, each an ASCII digit or upper-case letter. It checks the shape
// only, not the Crockford alphabet of a ULID: I, L, O and U pass.
//
// Time: O(n) | Space: O(1), where n is len(value), at most 26 past the
// length check.
func looksLikeULID(value string) bool {
	if len(value) != 26 {
		return false
	}
	for _, r := range value {
		if (r < '0' || r > '9') && (r < 'A' || r > 'Z') {
			return false
		}
	}
	return true
}

// isAtOrAfterThreshold reports whether tx is recent enough to be kept: by
// transaction id when thresholdTxID is set (ULIDs sort by their time), by
// timestamp otherwise.
func isAtOrAfterThreshold(tx domain.Transaction, thresholdTs int64, thresholdTxID string) bool {
	if thresholdTxID != "" {
		return tx.TxID >= thresholdTxID
	}
	return tx.Timestamp >= thresholdTs
}
