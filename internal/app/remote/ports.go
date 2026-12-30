package remote

import (
	"context"
	"errors"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
)

// The ports of the service: the git mechanics an exchange with origin is
// made of. The git adapter implements them, bound to one repository, so no
// method takes a repository path. Commits are named by their full
// hexadecimal hash, "" standing for a branch that does not exist.

// ErrPushRejected marks a push origin refused because its main moved, or is
// not an ancestor of the commit pushed: fetching and integrating again
// settles it. Repository.PushMain returns it wrapped, with the reason origin
// gave; Sync answers it with another pass and Push with
// domain.ErrSyncConflict.
var ErrPushRejected = errors.New("push rejected: origin main moved")

// ErrMainMoved marks an integration that lost local main to a local writer:
// the compare-and-swap that would have moved main found another value.
// Nothing is lost, and another pass integrates on top of that write.
// Integration.MoveMain returns it joined to the lost swap, so the error also
// matches domain.ErrRefChanged.
var ErrMainMoved = errors.New("local main moved during sync")

// Repository is one repository as the exchanges with origin need it.
//
// Concurrency: safe from any goroutine and any process; local main moves
// only by compare-and-swap, and origin's only by fast-forward.
type Repository interface {
	// MainHead returns local main, "" when the branch does not exist.
	MainHead(ctx context.Context) (string, error)
	// TrackedMain returns origin's main as the repository last saw it (its
	// remote-tracking ref), "" when it never did.
	TrackedMain(ctx context.Context) (string, error)
	// Fetch fetches origin's main and fast-forwards local main to it when
	// that discards nothing: local main is missing, or an ancestor of it.
	// Local commits origin lacks stay where they are. A repository without
	// origin, and an origin without main, are left as they are.
	Fetch(ctx context.Context) error
	// FetchMain fetches origin's main into its remote-tracking ref and
	// writes no local branch. An error that matches domain.ErrRefChanged
	// means the fetch lost a race on the tracking ref, which a new fetch
	// settles.
	FetchMain(ctx context.Context) (Fetched, error)
	// Integrate holds local main for one integration of fetched and calls
	// fn with it: main cannot be pruned, and moves only by compare-and-swap
	// from the value the integration read, until fn returns. It returns
	// fn's error as it is; domain.ErrRepoBusy when maintenance holds the
	// repository.
	Integrate(ctx context.Context, fetched Fetched, fn func(Integration) error) error
	// PushMain pushes commit to origin as its main, without force; ""
	// stands for local main as it is when the push starts. With expected
	// set, origin's main must still be that commit. ErrPushRejected,
	// wrapped, when origin refused because its main moved.
	PushMain(ctx context.Context, commit, expected string) (Pushed, error)
}

// Fetched is what Repository.FetchMain saw of origin.
//
// Invariants: Tip and Before are "" when Origin is false.
type Fetched struct {
	// Origin is false when the repository has no origin: nothing ran.
	Origin bool
	// Tip is origin's main, "" when origin has no main yet.
	Tip string
	// Before is origin's main as the repository knew it before this fetch,
	// "" when it knew none. The adapter reads it back in Integrate, where
	// it is the last word on what local main was built on when the history
	// does not say (a commit without parent).
	Before string
}

// Pushed is a push that did not fail.
//
// Invariants: UpToDate implies Origin.
type Pushed struct {
	// Origin is false when the repository has no origin: nothing ran.
	Origin bool
	// UpToDate reports that origin's main already was the commit: nothing
	// was transferred.
	UpToDate bool
}

// Relation is how local main stands to origin's main, which decides what an
// integration does.
type Relation int

// The relations, and what Sync does for each.
const (
	// Same: one commit, or neither side has one. Nothing to do.
	Same Relation = iota
	// Behind: local main is missing, or an ancestor of origin's. It
	// fast-forwards.
	Behind
	// Ahead: origin's main is missing, or an ancestor of local main. Only a
	// push is due.
	Ahead
	// Diverged: each side has commits the other lacks, with or without a
	// common ancestor. The local ones are replayed on top of origin's.
	Diverged
)

// Unit is the grain of conflict detection: one document (its stream and its
// state entry together), or one tree path outside the document layout.
//
// Concurrency: a plain value.
type Unit struct {
	// Key is the directory of the document below documents/ and state/
	// ("users/ab/cd/DOC_<hash>"), or the whole path of a foreign entry.
	Key string
	// Foreign marks a path outside the document layout.
	Foreign bool
}

// Change is one unit a local commit changed, with what the tip of the
// integration holds of it: the two facts the conflict rule reads.
//
// Invariants: Applied and Untouched are both true only for a change that
// changes nothing.
type Change struct {
	Unit Unit
	// Applied: the tip already holds the unit as the commit left it.
	Applied bool
	// Untouched: the tip still holds the unit as the commit found it, so
	// origin did not change it since the histories parted. For a commit
	// without parent that is: the tip does not hold the unit at all.
	Untouched bool
}

// Side names one of the trees an integration reads.
type Side int

// The sides of Integration.HeadTx.
const (
	// Local is local main as the integration found it.
	Local Side = iota
	// Tip is origin's main with what the integration replayed and wrote on
	// top of it so far.
	Tip
	// Commit is the local commit being replayed, and Parent what it started
	// from (nothing for a commit without parent). Both exist only while
	// Replay calls take.
	Commit
	Parent
)

// Integration is local main held for one integration (Repository.Integrate):
// the commit origin's main is at, the tip built on it, and the moves that
// end it.
//
// Invariants: the tip starts at origin's main; Replay, WriteTx and KeepLocal
// move it, each by one commit at most per unit of work, and only MoveMain
// moves local main. What they build belongs to the integration until
// MoveMain: an integration that ends without it (a conflict under the fail
// policy, an error) leaves the repository as it found it, but for the ref
// SaveLocal made or moved.
// Concurrency: owned by the goroutine Integrate called fn on; not safe for
// concurrent use.
type Integration interface {
	// Local returns local main as the integration read it under its locks,
	// "" when the branch does not exist.
	Local() string
	// Relate says how local main stands to origin's main. An error that
	// matches domain.ErrSyncConflict means histories no replay can
	// integrate (several merge bases).
	Relate(ctx context.Context) (Relation, error)
	// Replay rewrites the commits only local main has on top of the tip,
	// oldest first, each with its author and message. For every unit a
	// commit changed it calls take, in path order, and applies the change
	// when take returns true; a commit none of whose changes is taken, or
	// that changes nothing of the tip, is not rewritten. It returns the
	// number of commits rewritten. An error that matches
	// domain.ErrSyncConflict means a local merge commit, which has no
	// single rewrite.
	Replay(ctx context.Context, take func(Change) bool) (int, error)
	// HeadTx reads the transaction HEAD names in dir, the directory of a
	// stream or of a state entry, on side. ok is false when there is no
	// HEAD there, or an empty one.
	HeadTx(ctx context.Context, side Side, dir string) (blob chain.TxBlob, ok bool, err error)
	// SaveLocal keeps local main, as the integration found it, under a ref
	// of its own and returns the ref's name, so every local commit stays
	// reachable whatever is done next. A ref that already keeps that commit
	// is reused, and one that keeps a commit local main was built on since
	// is moved up to it, so that a sync refused again after another local
	// write adds no ref.
	SaveLocal(ctx context.Context) (string, error)
	// WriteTx makes write.TxBytes the head of the stream at
	// write.StreamPath and write.StateTxBytes its state entry, as
	// write.HistoryMode says, in one commit on top of the tip.
	WriteTx(ctx context.Context, write chain.TxWrite) error
	// KeepLocal gives unit, a path outside the document layout, the
	// version local main has of it, present or removed, in one commit on
	// top of the tip; nothing is written when the tip already has it.
	KeepLocal(ctx context.Context, unit Unit) error
	// MoveMain moves local main to the tip by compare-and-swap from Local,
	// once everything the integration built is written, and on disk as the
	// durability of the repository asks, and returns the new main. For a relation that
	// moves nothing (Same, Ahead) it returns Local. ErrMainMoved, joined to
	// the lost swap, when a local writer moved main first.
	MoveMain(ctx context.Context) (string, error)
}
