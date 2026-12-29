package stats

import (
	"context"

	"github.com/osvaldoandrade/ledgerdb/internal/app/doc"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// StatsStore is what Service reads of the repository it is bound to, the
// one the Service is bound to; the git adapter (internal/infra/gitrepo)
// implements it.
//
// Errors: Service returns every error of these methods unchanged.
// Concurrency: Service calls it from the caller's goroutine, one call at a
// time; an implementation shared by concurrent Stats calls must allow that.
type StatsStore interface {
	// LoadStatus returns the repository's manifest and head.
	LoadStatus(ctx context.Context) (domain.RepoStatus, error)
	// ListDocStreams returns the path of every document stream,
	// documents/<collection>/.../<document>, in the order Service samples
	// them (the git adapter sorts them); Service skips any other path.
	ListDocStreams(ctx context.Context) ([]string, error)
	// LoadStreamTxs returns every tx file of the stream at streamPath.
	LoadStreamTxs(ctx context.Context, streamPath string) ([]doc.TxBlob, error)
	// CountObjects returns what `git count-objects -v` reports.
	CountObjects(ctx context.Context) (CountObjects, error)
	// RepoDiskBytes returns the size on disk of the git directory, in bytes.
	RepoDiskBytes(ctx context.Context) (int64, error)
	// AheadBehind returns how many commits localRef has that remoteRef
	// lacks, and the reverse; zeros without an error when either ref is
	// missing.
	AheadBehind(ctx context.Context, localRef, remoteRef string) (ahead, behind int, err error)
}

// DiffStore is what DiffService reads of the history of the repository it is
// bound to, the one the DiffService is bound to; the git adapter implements
// it.
//
// Requires: for any commit c, the commits CommitsInRange(ctx, "", c)
// returns, each asked to CollectCommitTxs, report together every
// transaction reachable from c, in any order.
// Errors: DiffService returns every error of these methods unchanged.
// Concurrency: as StatsStore, for concurrent Diff calls.
type DiffStore interface {
	// ResolveRefHash returns the commit ref names (a branch, a tag, HEAD or
	// a hash); "" makes that side of the diff empty.
	ResolveRefHash(ctx context.Context, ref string) (string, error)
	// CollectCommitTxs returns the transactions commitHash writes.
	CollectCommitTxs(ctx context.Context, commitHash string) ([]TxRecord, error)
	// CommitsInRange returns the commits reachable from to and not from
	// from; every ancestor of to, to included, when from is "".
	CommitsInRange(ctx context.Context, from, to string) ([]string, error)
}

// Decoder turns the bytes of a stored transaction into a Transaction; the
// TxV3 codec (internal/infra/txv3) implements it. Service reads only the
// timestamp.
//
// Errors: a tx file that does not decode is skipped, not reported.
// Concurrency: as StatsStore.
type Decoder interface {
	Decode(data []byte) (domain.Transaction, error)
}
