package gitrepo

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/storer"
	"github.com/go-git/go-git/v5/storage"
	remoteapp "github.com/osvaldoandrade/ledgerdb/internal/app/remote"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/objstore"
)

// integration is local main of a repository held for one integration of
// origin's main: remoteapp.Integration, made by Store.Integrate. It rewrites
// local commits on top of the remote tip, keeping their tree edits (tx
// blobs and stream subtrees are reused by hash, so tx bytes and
// per-document hash chains are unchanged), their author and their message;
// commitReplayed says what a signed rewrite does not keep.
//
// Invariants: local is local main as read under the repository lock, and
// only MoveMain moves it; tip is the last commit written (remote before the
// first) and tipTree its tree, zero when remote is; wrote lists every object
// stored, for the flush before main moves (flushReplayed); rel is valid
// once related is set; localTree, child and parent are the trees
// remoteapp.Local, Commit and Parent name, zero outside the calls that set
// them (Replay).
// Concurrency: owned by the goroutine that runs the function Integrate was
// given, which holds the repository lock and the handle repo.
type integration struct {
	store  *Store          // signing, durability and repository of the writes
	repo   *git.Repository // the cached handle the integration holds
	gitDir string
	trees  *treeReader   // decoded trees, shared by every read and write
	wrote  recorder      // the storer of the writes, with what it stored
	local  plumbing.Hash // local main, read under the repository lock
	remote plumbing.Hash // origin's main; zero when origin has none
	before plumbing.Hash // origin's main before the fetch, zero when unknown

	rel     relation // how local stands to remote, once related
	related bool

	tip      plumbing.Hash // the last commit written
	tipTree  plumbing.Hash // the tree of tip
	replayed int           // local commits rewritten so far

	localTree plumbing.Hash // the tree of local, known once Replay ran
	child     plumbing.Hash // the tree of the commit being replayed
	parent    plumbing.Hash // the tree of its parent; zero without one
}

// Local implements remoteapp.Integration: local main as the integration
// read it, "" when the branch does not exist.
func (in *integration) Local() string { return hashString(in.local) }

// Relate implements remoteapp.Integration: how local main stands to
// origin's main. A missing side is decided without reading a commit:
// nothing on either side is Same, no origin's main is Ahead, no local main
// is Behind; two commits are related by their histories (relateHistories),
// unrelated ones being Diverged like those with a common ancestor.
//
// Guarantees: the relation is computed once and kept. When origin's main is
// about to enter local main (Behind, Diverged), a tree that would bring in a
// collection git takes for its own directory is refused first
// (refuseGitDirCollections), before anything is written.
// Errors: the context's error; those of relateHistories,
// errAmbiguousMergeBase (matching domain.ErrSyncConflict) among them;
// domain.ErrInvalidCollectionName, wrapped.
// Concurrency: as integration.
//
// Time: O(d + c) | Space: O(d + c), where d is the commits relateHistories
// walks and c the collections of origin's main, which
// refuseGitDirCollections reads when that main is about to enter local main.
func (in *integration) Relate(ctx context.Context) (remoteapp.Relation, error) {
	if !in.related {
		if err := in.relate(ctx); err != nil {
			return remoteapp.Same, err
		}
		in.related = true
	}
	return [...]remoteapp.Relation{
		relSame:      remoteapp.Same,
		relBehind:    remoteapp.Behind,
		relAhead:     remoteapp.Ahead,
		relDiverged:  remoteapp.Diverged,
		relUnrelated: remoteapp.Diverged,
	}[in.rel.kind], nil
}

// relate computes in.rel, the relation Relate reports, and refuses an
// origin's main that may not enter local main.
//
// Errors: as Relate.
//
// Time: see Relate.
func (in *integration) relate(ctx context.Context) error {
	held := plumbing.ZeroHash
	switch {
	case in.remote.IsZero() && in.local.IsZero(), in.local == in.remote:
		in.rel = relation{kind: relSame, base: in.local}
	case in.remote.IsZero():
		in.rel = relation{kind: relAhead}
	case in.local.IsZero():
		in.rel = relation{kind: relBehind}
	default:
		rel, err := relateHistories(ctx, in.repo, in.local, in.remote)
		if err != nil {
			return err
		}
		if rel.kind != relAhead && rel.kind != relSame {
			if held, err = localTree(in.repo, rel, in.local); err != nil {
				return err
			}
		}
		in.rel = rel
	}
	if in.rel.kind == relSame || in.rel.kind == relAhead {
		return nil
	}
	return refuseGitDirCollections(in.trees, in.tipTree, held)
}

// MoveMain implements remoteapp.Integration: local main moved to the tip.
// A fast-forward (the relation is Behind) moves it to origin's main as it
// is; a replay first puts what it wrote on disk as the durability of the
// store asks (flushReplayed), then moves main to the last commit written,
// with the same durability. Any other relation moves nothing.
//
// Guarantees: main moves only by compare-and-swap from Local (moveMain),
// with a reflog line that says which move it was: "ledgerdb sync:
// fast-forward to origin/main" or "ledgerdb sync: replay <n> local
// commit(s) onto <origin's main>", n being the commits Replay rewrote. The
// objects a replay wrote are ordered before the ref under full and ordered
// durability, and durable with it under full.
// Errors: remoteapp.ErrMainMoved, joined to the lost swap, when a local
// writer moved main first; for a replay through a store whose durability
// does not exist, the error of domain.ParseDurability, wrapping
// domain.ErrInvalidDurability, as the other writes of that store answer
// it, with nothing flushed and main unmoved (what the replay wrote stays
// unreferenced until gc prunes it); those of Relate, of flushReplayed and
// of the ref update.
// Concurrency: as integration; the ref's lockfile makes the swap atomic
// against any writer.
// Why a fast-forward is flushed at every durability, and a replay as its
// store says: the pack a fetch brought is on the device already (the
// fetch of package remote flushed it), so the ref that names it is made as
// durable; what a replay wrote follows the durability of the write it is,
// the level the store parsed when it was made (Runtime.NewStore), which
// nothing here reads a second way.
//
// Time: O(o + p) | Space: O(o), where o is the objects the replay wrote and
// p the size of packed-refs, which the swap reads when main is not a loose
// file; plus Relate's.
func (in *integration) MoveMain(ctx context.Context) (string, error) {
	if _, err := in.Relate(ctx); err != nil {
		return "", err
	}
	move := objstore.RefUpdate{Expected: in.local, Next: in.tip}
	switch in.rel.kind {
	case relSame, relAhead:
		return in.Local(), nil
	case relBehind:
		move.Message = "ledgerdb sync: fast-forward to origin/main"
	default:
		if err := in.store.durabilityErr; err != nil {
			return "", err
		}
		durability := in.store.options.Durability
		move.NoSync, move.NoFullFlush = durability == domain.DurabilityRelaxed, durability != domain.DurabilityFull
		if err := in.store.rt.flushReplayed(in.gitDir, in.wrote.written, !move.NoSync); err != nil {
			return "", err
		}
		move.Message = fmt.Sprintf("ledgerdb sync: replay %d local commit(s) onto %s", in.replayed, in.remote)
	}
	if err := in.store.rt.moveMain(in.gitDir, move); err != nil {
		return "", err
	}
	return in.tip.String(), nil
}

// moveMain is the only way sync and fetch move local main: the
// compare-and-swap move describes, from the value read at the start of the
// integration, recorded in the reflog with its message.
//
// Requires: move names no ref; it is always main's.
// Errors: remoteapp.ErrMainMoved joined to the lost compare-and-swap (so the
// error also matches domain.ErrRefChanged) when a local writer moved or
// locked main first; the other errors of objstore.UpdateRef as they are.
// Concurrency: the ref's lockfile makes the swap atomic against any writer,
// in this process or another. The hook beforeMainMove runs right before it.
//
// Time: O(p) | Space: O(1), where p is the size of packed-refs, which the
// swap reads when main is not a loose file.
func (rt *Runtime) moveMain(gitDir string, move objstore.RefUpdate) error {
	if hook := rt.hooks.beforeMainMove; hook != nil {
		hook()
	}
	move.Name = plumbing.ReferenceName(mainRefName)
	err := objstore.UpdateRef(gitDir, move, rt.durability)
	if errors.Is(err, storage.ErrReferenceHasChanged) {
		return fmt.Errorf("%w: %w", remoteapp.ErrMainMoved, err)
	}
	return err
}

// SaveLocal implements remoteapp.Integration: local main kept under
// refs/ledgerdb/conflicts/<UTC time with nanoseconds>, whose name it
// returns. A conflicts ref that already holds that commit is reused, so
// repeated failing syncs do not pile up refs; a name another sync took in
// the same nanosecond gets a suffix, -1 to -99. It does not consult ctx.
//
// Errors: the ref update's, wrapped; one with no sentinel when all hundred
// names are taken.
// Concurrency: each name is created by a create-only compare-and-swap, so
// two syncs never share one.
//
// Time: O(c + p) | Space: O(c), where c is the number of refs of the
// repository and p the size of packed-refs.
func (in *integration) SaveLocal(context.Context) (string, error) {
	if name, ok := findConflictRef(in.repo, in.local); ok {
		return name, nil
	}
	base := conflictRefPrefix + time.Now().UTC().Format("20060102T150405.000000000Z")
	for i := 0; i < 100; i++ {
		name := base
		if i > 0 {
			name = fmt.Sprintf("%s-%d", base, i)
		}
		err := objstore.UpdateRef(in.gitDir, objstore.RefUpdate{
			Name:     plumbing.ReferenceName(name),
			Expected: plumbing.ZeroHash,
			Next:     in.local,
			Message:  "ledgerdb sync: preserve local main before conflict resolution",
		}, in.store.rt.durability)
		if err == nil {
			return name, nil
		}
		if !errors.Is(err, storage.ErrReferenceHasChanged) {
			return "", fmt.Errorf("save conflicts ref: %w", err)
		}
	}
	return "", errors.New("save conflicts ref: no free ref name")
}

// findConflictRef returns the name of a conflicts ref that holds tip, the
// first one the listing yields. Refs that cannot be listed count as none: a
// new conflicts ref is made instead.
//
// Concurrency: the caller holds repo (acquireRepo).
//
// Time: O(c) | Space: O(c), where c is the number of refs of the repository,
// which go-git lists.
func findConflictRef(repo *git.Repository, tip plumbing.Hash) (string, bool) {
	iter, err := repo.References()
	if err != nil {
		return "", false
	}
	defer iter.Close()
	found := ""
	_ = iter.ForEach(func(ref *plumbing.Reference) error {
		if ref.Type() == plumbing.HashReference && ref.Hash() == tip &&
			strings.HasPrefix(ref.Name().String(), conflictRefPrefix) {
			found = ref.Name().String()
			return storer.ErrStop
		}
		return nil
	})
	return found, found != ""
}
