package stats

import (
	"context"

	"github.com/osvaldoandrade/ledgerdb/internal/app/doc"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// StatsStore is what Service reads of a repository; the git adapter
// (internal/infra/gitrepo) implements it. Every method receives the
// absolute repository path Service resolved.
//
// Errors: Service returns every error of these methods unchanged.
// Concurrency: Service calls it from the caller's goroutine, one call at a
// time; an implementation shared by concurrent Stats calls must allow that.
type StatsStore interface {
	// LoadStatus returns the repository's manifest and head.
	LoadStatus(ctx context.Context, repoPath string) (domain.RepoStatus, error)
	// ListDocStreams returns the path of every document stream,
	// documents/<collection>/.../<document>, in the order Service samples
	// them (the git adapter sorts them); Service skips any other path.
	ListDocStreams(ctx context.Context, repoPath string) ([]string, error)
	// LoadStreamTxs returns every tx file of the stream at streamPath.
	LoadStreamTxs(ctx context.Context, repoPath, streamPath string) ([]doc.TxBlob, error)
	// CountObjects returns what `git count-objects -v` reports.
	CountObjects(ctx context.Context, repoPath string) (CountObjects, error)
	// RepoDiskBytes returns the size on disk of the git directory, in bytes.
	RepoDiskBytes(ctx context.Context, repoPath string) (int64, error)
	// AheadBehind returns how many commits localRef has that remoteRef
	// lacks, and the reverse; zeros without an error when either ref is
	// missing.
	AheadBehind(ctx context.Context, repoPath, localRef, remoteRef string) (ahead, behind int, err error)
}

// DiffStore is what DiffService reads of a repository's history; the git
// adapter implements it. Every method receives the absolute repository path
// DiffService resolved.
//
// Requires: for any commit c, the commits CommitsInRange(ctx, repo, "", c)
// returns, each asked to CollectCommitTxs, report together every
// transaction reachable from c, in any order.
// Errors: DiffService returns every error of these methods unchanged.
// Concurrency: as StatsStore, for concurrent Diff calls.
type DiffStore interface {
	// ResolveRefHash returns the commit ref names (a branch, a tag, HEAD or
	// a hash); "" makes that side of the diff empty.
	ResolveRefHash(ctx context.Context, repoPath, ref string) (string, error)
	// CollectCommitTxs returns the transactions commitHash writes.
	CollectCommitTxs(ctx context.Context, repoPath, commitHash string) ([]TxRecord, error)
	// CommitsInRange returns the commits reachable from to and not from
	// from; every ancestor of to, to included, when from is "".
	CommitsInRange(ctx context.Context, repoPath, from, to string) ([]string, error)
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
