package gitrepo

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	statsapp "github.com/osvaldoandrade/ledgerdb/internal/app/stats"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/gitexec"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/txv3"
)

// RepoDiskBytes returns the byte size of the git directory of the repository
// of s: <path>/.git when it is a directory, the path itself otherwise.
//
// Guarantees: 0 without error when neither is a directory, a missing path
// included; a file removed during the walk is not counted.
// Errors: ctx.Err() itself; dirSize's. Other errors name the failed step.
// Concurrency: no lock: a write running meanwhile may or may not be counted.
//
// Time: see dirSize, plus two stat system calls at most.
func (s *Store) RepoDiskBytes(ctx context.Context) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	for _, root := range []string{filepath.Join(s.repoPath, ".git"), s.repoPath} {
		info, err := os.Stat(root)
		switch {
		case errors.Is(err, os.ErrNotExist):
			continue
		case err != nil:
			return 0, fmt.Errorf("stat %s: %w", root, err)
		case info.IsDir():
			return dirSize(ctx, root)
		}
	}
	return 0, nil
}

// dirSize returns the total size of the files below root, directories not
// counted.
//
// Errors: the walk's, wrapped, the cause being ctx.Err() when ctx ends
// during the walk; a file removed during the walk is passed over.
//
// Time: O(f·log h) | Space: O(d·h), where f is the number of entries below
// root, h the number of entries of its largest directory, which the walk
// lists at once and sorts, and d the depth below root: the listing of each
// directory on the way down is held.
func dirSize(ctx context.Context, root string) (int64, error) {
	var size int64
	err := filepath.WalkDir(root, func(_ string, d os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return nil
			}
			return err
		}
		size += info.Size()
		return nil
	})
	if err != nil {
		return 0, fmt.Errorf("walk %s: %w", root, err)
	}
	return size, nil
}

// CountObjects runs `git count-objects -v` on the repository of s and reads
// the loose objects, their size, the packs and their size from it.
//
// Guarantees: SizeBytes is git's "size" (KiB) in bytes, SizePackKB git's
// "size-pack" as git gives it, in KiB; a key git leaves out, or writes
// without a number, reads as 0.
// Errors: ctx.Err() itself; gitexec.Program.RunIn's, among them git's "not a
// git repository" for a path that is not one, whatever encloses it; one that
// names the parse and wraps the cause for a line too long to scan.
// Concurrency: no lock: git reads the repository as another process would.
// Why git and not maint.ObjectStats: the stats report git's own numbers, in its
// units; its loose size is the disk space the objects take (the blocks in
// use, where git can tell), not the sum of their lengths.
//
// Time: O(n) | Space: O(1), in git, where n is the number of entries below
// objects/.
func (s *Store) CountObjects(ctx context.Context) (statsapp.CountObjects, error) {
	if err := ctx.Err(); err != nil {
		return statsapp.CountObjects{}, err
	}

	counted, err := s.rt.git.RunIn(ctx, s.repoPath, gitexec.Call{}, "count-objects", "-v")
	if err != nil {
		return statsapp.CountObjects{}, err
	}

	out := statsapp.CountObjects{}
	// fields maps the keys of git's report that are kept to their field;
	// the others (in-pack, prune-packable, garbage...) are skipped.
	fields := map[string]*int64{"count": &out.LooseObjects, "size": &out.SizeBytes, "packs": &out.PackCount, "size-pack": &out.SizePackKB}
	scanner := bufio.NewScanner(strings.NewReader(counted.Stdout))
	for scanner.Scan() {
		key, value, ok := strings.Cut(scanner.Text(), ":")
		field := fields[strings.TrimSpace(key)]
		if !ok || field == nil {
			continue
		}
		n, err := strconv.ParseInt(strings.TrimSpace(value), 10, 64)
		if err != nil {
			n = 0
		}
		*field = n
	}
	if err := scanner.Err(); err != nil {
		return statsapp.CountObjects{}, fmt.Errorf("parse count-objects: %w", err)
	}
	out.SizeBytes *= 1024
	return out, nil
}

// AheadBehind returns how many commits localRef has that remoteRef does not,
// and how many remoteRef has that localRef does not, in the repository of s. When either ref is
// missing this returns zeros with a nil error.
//
// Both refs are any revision go-git resolves (a ref, a branch name, a hash).
// Let L and R be the sets of commits reachable from local and from remote:
// ahead is |L \ R| and behind |R \ L|.
//
// Two refs at one commit are zero apart, and nothing is walked. Otherwise
// the two histories are walked in lockstep, a commit of each at a time,
// until one side reaches a commit the other has seen (aheadBehindLinear):
// LedgerDB's own histories are lines, so that commit is where they join,
// and the walk costs the commits the two sides do not share, not the
// history they do. A history with a merge commit, which only another tool
// makes, is counted by walking both sides whole.
//
// Errors: ctx.Err() itself; the handle cache's. Other errors name the failed
// step and wrap the cause, which is ctx's error when ctx ends during a walk.
// Concurrency: holds the handle of the repository for the whole call.
//
// Time: O(a + b) | Space: O(a + b) for two lines, where a and b are the two
// results, and one side walks at most as far as the other; O(|L| + |R|) for
// histories with a merge. Before the walk, the handle (take) and the
// resolution of the two refs (see ResolveRefHash).
func (s *Store) AheadBehind(ctx context.Context, localRef, remoteRef string) (int, int, error) {
	if err := ctx.Err(); err != nil {
		return 0, 0, err
	}
	h, err := s.rt.take(ctx, s.repoPath)
	if err != nil {
		return 0, 0, err
	}
	defer h.release()
	repo := h.repo

	var hashes [2]*plumbing.Hash
	for i, ref := range [2]string{localRef, remoteRef} {
		if hashes[i], err = repo.ResolveRevision(plumbing.Revision(ref)); err != nil {
			if isMissingRef(err) {
				return 0, 0, nil
			}
			return 0, 0, fmt.Errorf("resolve %s: %w", ref, err)
		}
	}
	local, err := repo.CommitObject(*hashes[0])
	if err != nil {
		return 0, 0, fmt.Errorf("read local commit: %w", err)
	}
	if *hashes[0] == *hashes[1] {
		return 0, 0, nil
	}
	remote, err := repo.CommitObject(*hashes[1])
	if err != nil {
		return 0, 0, fmt.Errorf("read remote commit: %w", err)
	}
	if ahead, behind, linear, err := aheadBehindLinear(ctx, local, remote); linear || err != nil {
		return ahead, behind, err
	}

	inRemote := make(map[plumbing.Hash]struct{})
	if err := walkHistory(ctx, remote, "walk exclude", func(c *object.Commit) { inRemote[c.Hash] = struct{}{} }); err != nil {
		return 0, 0, err
	}
	localCount, ahead := 0, 0
	err = walkHistory(ctx, local, "walk from", func(c *object.Commit) {
		localCount++
		if _, ok := inRemote[c.Hash]; !ok {
			ahead++
		}
	})
	if err != nil {
		return 0, 0, err
	}
	return ahead, len(inRemote) - (localCount - ahead), nil
}

// aheadBehindLinear counts ahead and behind for two histories that are
// lines: it follows the single parent of each side in turn, a commit at a
// time, and stops when one side reaches a commit the other has seen. On two
// lines the commits both sides share are the tail of each, so the first
// such commit is where they join, and its distance from each tip is the
// count of that side. Two lines that never join count whole.
//
// Guarantees: linear is false, with no counts, as soon as a commit with
// more than one parent is met: the caller then counts by sets, which is
// right for any history. Each side has walked at most one commit more than
// the other when the walk stops. A side whose next commit cannot be read
// stops there, and that is an error only when the other side does not reach
// a commit it has seen: the history below the join is nobody's count.
// Errors: each names its side as AheadBehind's walk of that side does, and
// wraps the cause: ctx's error, looked at before each commit, or a parent
// that cannot be read; of two sides that failed, the remote one's.
// Concurrency: the caller holds the handle the commits were read through.
// Why the first meeting is the join: a commit of one side is looked up
// among those the other side has reached so far. Say the lines join at the
// a-th commit of the local side and the b-th of the remote one. The side
// with the longer way reaches the join when the other has passed it, and
// finds it seen; no shared commit is reached earlier by either side with
// the other already there, because the other would need a shorter way.
//
// Time: O(max(a, b)) | Space: O(max(a, b)), where a and b are the results.
func aheadBehindLinear(ctx context.Context, local, remote *object.Commit) (ahead, behind int, linear bool, err error) {
	sides := [2]struct {
		label string
		at    *object.Commit        // the tip, then the commit visited last
		seen  map[plumbing.Hash]int // commit -> its distance from the tip
		done  bool                  // the line ended, or could not be followed
		err   error                 // why it could not
	}{
		{label: "walk from", at: local, seen: make(map[plumbing.Hash]int)},
		{label: "walk exclude", at: remote, seen: make(map[plumbing.Hash]int)},
	}
	for !sides[0].done || !sides[1].done {
		for i := range sides {
			side, other := &sides[i], &sides[1-i]
			if side.done {
				continue
			}
			if err := ctx.Err(); err != nil {
				return 0, 0, false, fmt.Errorf("%s: %w", side.label, err)
			}
			c, distance := side.at, len(side.seen)
			if distance > 0 {
				if c.NumParents() == 0 {
					side.done = true
					continue
				}
				if c, side.err = c.Parent(0); side.err != nil {
					side.done = true
					continue
				}
			}
			if c.NumParents() > 1 {
				return 0, 0, false, nil
			}
			if met, ok := other.seen[c.Hash]; ok {
				counts := [2]int{distance, met}
				return counts[i], counts[1-i], true, nil
			}
			side.seen[c.Hash], side.at = distance, c
		}
	}
	for i := len(sides) - 1; i >= 0; i-- {
		if sides[i].err != nil {
			return 0, 0, false, fmt.Errorf("%s: %w", sides[i].label, sides[i].err)
		}
	}
	return len(sides[0].seen), len(sides[1].seen), true, nil
}

// walkHistory calls visit with every commit reachable from tip, tip
// included, each once, in pre-order (newest first along each line of
// parents).
//
// Errors: the cause, wrapped under label: ctx's end, checked before each
// commit, or a commit that cannot be read.
// Concurrency: the caller holds the handle tip was read through.
//
// Time: O(c) | Space: O(c), where c is the number of commits reachable from
// tip: the walk remembers each commit it has seen.
func walkHistory(ctx context.Context, tip *object.Commit, label string, visit func(*object.Commit)) error {
	err := object.NewCommitPreorderIter(tip, nil, nil).ForEach(func(c *object.Commit) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		visit(c)
		return nil
	})
	if err != nil {
		return fmt.Errorf("%s: %w", label, err)
	}
	return nil
}

// isMissingRef reports whether err says that a ref, the object it names or
// the remote it belongs to does not exist: the answers go-git gives for a
// revision that resolves to nothing.
func isMissingRef(err error) bool {
	return errors.Is(err, plumbing.ErrReferenceNotFound) ||
		errors.Is(err, plumbing.ErrObjectNotFound) ||
		errors.Is(err, git.ErrRemoteNotFound)
}

// ResolveRefHash converts a user-supplied ref (HEAD, refs/heads/main, branch
// name, sha or the start of one) into a commit hash of the repository of s.
//
// Errors: ctx.Err() itself; the handle cache's;
// plumbing.ErrReferenceNotFound, wrapped with ref, for a name that resolves
// to nothing. Other errors name the failed step.
// Concurrency: holds the handle of the repository while it resolves.
//
// Time: O(r) | Space: O(1), where r is the number of refs go-git may look
// through; O(n) for both when ref is the start of a hash, or reads as one,
// where n is the number of objects of the repository: go-git then loads
// every pack index and searches it. Plus the handle (take).
func (s *Store) ResolveRefHash(ctx context.Context, ref string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	h, err := s.rt.take(ctx, s.repoPath)
	if err != nil {
		return "", err
	}
	defer h.release()
	repo := h.repo
	resolved, err := repo.ResolveRevision(plumbing.Revision(ref))
	if err != nil {
		return "", fmt.Errorf("resolve %s: %w", ref, err)
	}
	return resolved.String(), nil
}

// CommitsInRange returns the commits of the repository of s reachable from
// `to` but not from `from`. When `from` is empty, all ancestors of `to` are
// returned. Results are ordered newest-first.
//
// Requires: from (when not empty) and to are commit hashes.
// Guarantees: nil when the range is empty; each commit once, in the
// pre-order of the walk from to.
// Errors: ctx.Err() itself; the handle cache's; plumbing.ErrObjectNotFound,
// wrapped, for a commit that is not in the repository; walkHistory's. Other
// errors name the failed step.
// Concurrency: holds the handle of the repository for the whole call.
//
// Time: O(f + t) | Space: O(f + t), where f and t are the numbers of commits
// reachable from from and from to; plus the handle (take).
func (s *Store) CommitsInRange(ctx context.Context, from, to string) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	h, err := s.rt.take(ctx, s.repoPath)
	if err != nil {
		return nil, err
	}
	defer h.release()
	repo := h.repo

	excluded := make(map[plumbing.Hash]struct{})
	if from != "" {
		fromCommit, err := repo.CommitObject(plumbing.NewHash(from))
		if err != nil {
			return nil, fmt.Errorf("read from commit: %w", err)
		}
		if err := walkHistory(ctx, fromCommit, "walk from", func(c *object.Commit) { excluded[c.Hash] = struct{}{} }); err != nil {
			return nil, err
		}
	}

	toCommit, err := repo.CommitObject(plumbing.NewHash(to))
	if err != nil {
		return nil, fmt.Errorf("read to commit: %w", err)
	}
	var commits []string
	err = walkHistory(ctx, toCommit, "walk to", func(c *object.Commit) {
		if _, skip := excluded[c.Hash]; !skip {
			commits = append(commits, c.Hash.String())
		}
	})
	if err != nil {
		return nil, err
	}
	return commits, nil
}

// CollectCommitTxs decodes every tx blob touched (added/modified) by
// `commitHash` in the repository of s into a TxRecord, with the decoder of
// package txv3.
//
// Guarantees: the records of the tx files the commit added or changed
// against its parent, below documents/ and state/ alike, in the order of the
// tree diff; for a commit without parent, or with several (which only
// another tool makes), the records of every tx file of its tree, in tree
// order. Deleted files have no record.
// Errors: ctx.Err() itself, checked before each change; the handle cache's;
// plumbing.ErrObjectNotFound, wrapped, for a commit that is not in the
// repository; commitTxFiles'; decodeTxRecord's for a tx file.
// Concurrency: holds the handle of the repository for the whole call.
//
// Time: O(t + b) | Space: O(t + b), where t is the size of the trees the
// diff compares and b the bytes of the tx files read; plus the handle
// (take).
func (s *Store) CollectCommitTxs(ctx context.Context, commitHash string) ([]statsapp.TxRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	h, err := s.rt.take(ctx, s.repoPath)
	if err != nil {
		return nil, err
	}
	defer h.release()
	repo := h.repo

	commit, err := repo.CommitObject(plumbing.NewHash(commitHash))
	if err != nil {
		return nil, fmt.Errorf("read commit: %w", err)
	}
	files, err := commitTxFiles(ctx, repo, commit, "")
	if err != nil {
		return nil, err
	}
	var records []statsapp.TxRecord
	for _, file := range files {
		rec, err := decodeTxRecord(file.Path, file.Bytes)
		if err != nil {
			return nil, err
		}
		records = append(records, rec)
	}
	return records, nil
}

// decodeTxRecord wraps the decoder of package txv3 + sha256 hash so the
// stats layer doesn't need to know the on-disk format.
//
// Guarantees: the collection is the transaction's, or, when it names none,
// the one of its path (collectionFromTxPath); TxHash is the hex SHA-256 of
// data.
// Errors: the decoder's, wrapped with filePath and marked as damage
// (chain.Damaged).
//
// Time: O(b) | Space: O(b), where b is len(data).
func decodeTxRecord(filePath string, data []byte) (statsapp.TxRecord, error) {
	tx, err := txv3.Decoder{}.Decode(data)
	if err != nil {
		return statsapp.TxRecord{}, chain.Damaged(chain.ErrDecode, fmt.Errorf("decode tx %s: %w", filePath, err))
	}
	collection := tx.Collection
	if collection == "" {
		collection = collectionFromTxPath(filePath)
	}
	return statsapp.TxRecord{
		Collection: collection,
		DocID:      tx.DocID,
		Op:         tx.Op,
		TxHash:     domain.TxHash(data),
		Timestamp:  tx.Timestamp,
	}, nil
}

// collectionFromTxPath returns the collection a path below documents/ or
// state/ belongs to, its second component, or "" for any other path or one
// with fewer than three components.
//
// Time: O(n) | Space: O(1), where n is len(filePath).
func collectionFromTxPath(filePath string) string {
	root, rest, _ := strings.Cut(filePath, "/")
	collection, _, ok := strings.Cut(rest, "/")
	if !ok || (root != domain.DocumentsRoot && root != domain.StateRoot) {
		return ""
	}
	return collection
}
