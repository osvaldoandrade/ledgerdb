package gitrepo

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/go-git/go-git/v5/utils/merkletrie"
	statsapp "github.com/osvaldoandrade/ledgerdb/internal/app/stats"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/txv3"
)

// RepoDiskBytes returns the byte size of the git directory of the repository
// of s: <path>/.git when it is a directory, the path itself otherwise.
//
// Guarantees: 0 without error when neither is a directory, a missing path
// included; a file removed during the walk is not counted.
// Errors: ctx.Err() itself; "stat <path>: <cause>"; dirSize's.
// Concurrency: no lock: a write running meanwhile may or may not be counted.
//
// Time: O(f) | Space: O(h), with f and h as in dirSize.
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
// Errors: "walk <root>: <cause>", the cause being ctx.Err() when ctx ends
// during the walk; a file removed during the walk is passed over.
//
// Time: O(f) | Space: O(h), where f is the number of entries below root and
// h the number of entries of its largest directory, which the walk lists at
// once.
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
// Errors: ctx.Err() itself; gitFailure's "git count-objects: <cause>:
// <stderr>"; "parse count-objects: <cause>" for a line too long to scan.
// Concurrency: no lock: git reads the repository as another process would.
// Why git and not objectStats: the stats report git's own numbers, in its
// units; its loose size is the disk space the objects take (the blocks in
// use, where git can tell), not the sum of their lengths.
//
// Time: O(n) | Space: O(1), in git, where n is the number of entries below
// objects/.
func (s *Store) CountObjects(ctx context.Context) (statsapp.CountObjects, error) {
	if err := ctx.Err(); err != nil {
		return statsapp.CountObjects{}, err
	}

	cmd := exec.CommandContext(ctx, "git", "-C", s.repoPath, "count-objects", "-v")
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return statsapp.CountObjects{}, gitFailure("git count-objects", err, stderr.String())
	}

	out := statsapp.CountObjects{}
	// fields maps the keys of git's report that are kept to their field;
	// the others (in-pack, prune-packable, garbage...) are skipped.
	fields := map[string]*int64{"count": &out.LooseObjects, "size": &out.SizeBytes, "packs": &out.PackCount, "size-pack": &out.SizePackKB}
	scanner := bufio.NewScanner(&stdout)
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
// ahead is |L \ R| and behind |R \ L|, which is |R| - (|L| - |L \ R|), so one
// walk of each side gives both.
//
// Errors: ctx.Err() itself; the handle cache's; "resolve <ref>: <cause>",
// but for a ref that does not exist; "read local commit: <cause>" and "read
// remote commit: <cause>"; walkHistory's "walk exclude: <cause>" for the
// walk of remote and "walk from: <cause>" for the walk of local, the cause
// being ctx's error when ctx ends during a walk.
// Concurrency: holds the handle of the repository for the whole call.
//
// Time: O(|L| + |R|) | Space: O(|L| + |R|): R is kept as a set while L is
// walked, and the walk of each side remembers what it has seen.
func (s *Store) AheadBehind(ctx context.Context, localRef, remoteRef string) (int, int, error) {
	if err := ctx.Err(); err != nil {
		return 0, 0, err
	}
	repo, release, err := s.rt.acquireRepo(s.repoPath)
	if err != nil {
		return 0, 0, err
	}
	defer release()

	var hashes [2]*plumbing.Hash
	for i, ref := range [2]string{localRef, remoteRef} {
		if hashes[i], err = repo.ResolveRevision(plumbing.Revision(ref)); err != nil {
			if isMissingRef(err) {
				return 0, 0, nil
			}
			return 0, 0, fmt.Errorf("resolve %s: %w", ref, err)
		}
	}
	var commits [2]*object.Commit
	for i, side := range [2]string{"local", "remote"} {
		if commits[i], err = repo.CommitObject(*hashes[i]); err != nil {
			return 0, 0, fmt.Errorf("read %s commit: %w", side, err)
		}
	}

	inRemote := make(map[plumbing.Hash]struct{})
	if err := walkHistory(ctx, commits[1], "walk exclude", func(c *object.Commit) { inRemote[c.Hash] = struct{}{} }); err != nil {
		return 0, 0, err
	}
	local, ahead := 0, 0
	err = walkHistory(ctx, commits[0], "walk from", func(c *object.Commit) {
		local++
		if _, ok := inRemote[c.Hash]; !ok {
			ahead++
		}
	})
	if err != nil {
		return 0, 0, err
	}
	return ahead, len(inRemote) - (local - ahead), nil
}

// walkHistory calls visit with every commit reachable from tip, tip
// included, each once, in pre-order (newest first along each line of
// parents).
//
// Errors: "<label>: <cause>", for ctx's end, checked before each commit, or
// for a commit that cannot be read.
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
// Errors: ctx.Err() itself; the handle cache's; "resolve <ref>: <cause>",
// wrapping plumbing.ErrReferenceNotFound for a name that resolves to
// nothing.
// Concurrency: holds the handle of the repository while it resolves.
//
// Time: O(r) | Space: O(1), where r is the number of refs go-git may look
// through.
func (s *Store) ResolveRefHash(ctx context.Context, ref string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	repo, release, err := s.rt.acquireRepo(s.repoPath)
	if err != nil {
		return "", err
	}
	defer release()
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
// Errors: ctx.Err() itself; the handle cache's; "read from commit: <cause>"
// and "read to commit: <cause>", wrapping plumbing.ErrObjectNotFound for a
// commit that is not in the repository; walkHistory's "walk from: <cause>"
// and "walk to: <cause>".
// Concurrency: holds the handle of the repository for the whole call.
//
// Time: O(f + t) | Space: O(f + t), where f and t are the numbers of commits
// reachable from from and from to.
func (s *Store) CommitsInRange(ctx context.Context, from, to string) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	repo, release, err := s.rt.acquireRepo(s.repoPath)
	if err != nil {
		return nil, err
	}
	defer release()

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
// `commitHash` in the repository of s into a TxRecord, using the txv3 decoder
// bundled in this package.
//
// Guarantees: the records of the tx files the commit added or changed
// against its parent, below documents/ and state/ alike, in the order of the
// tree diff; for a commit without parent, or with several (which only
// another tool makes), the records of every tx file of its tree, in tree
// order. Deleted files have no record.
// Errors: ctx.Err() itself, checked before each change; the handle cache's;
// "read commit: <cause>", wrapping plumbing.ErrObjectNotFound for a commit
// that is not in the repository; "read commit tree: ", "read commit parent:
// ", "read parent tree: ", "diff trees: " and "read change action: ", each
// with its cause; readTreeFile's and decodeTxRecord's for a tx file.
// Concurrency: holds the handle of the repository for the whole call.
//
// Time: O(t + b) | Space: O(t + b), where t is the size of the trees the
// diff compares and b the bytes of the tx files read.
func (s *Store) CollectCommitTxs(ctx context.Context, commitHash string) ([]statsapp.TxRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	repo, release, err := s.rt.acquireRepo(s.repoPath)
	if err != nil {
		return nil, err
	}
	defer release()

	commit, err := repo.CommitObject(plumbing.NewHash(commitHash))
	if err != nil {
		return nil, fmt.Errorf("read commit: %w", err)
	}
	tree, err := commit.Tree()
	if err != nil {
		return nil, fmt.Errorf("read commit tree: %w", err)
	}
	if commit.NumParents() != 1 {
		return collectTxsFromTree(ctx, tree)
	}
	parent, err := commit.Parent(0)
	if err != nil {
		return nil, fmt.Errorf("read commit parent: %w", err)
	}
	parentTree, err := parent.Tree()
	if err != nil {
		return nil, fmt.Errorf("read parent tree: %w", err)
	}
	changes, err := object.DiffTreeContext(ctx, parentTree, tree)
	if err != nil {
		return nil, fmt.Errorf("diff trees: %w", err)
	}

	var records []statsapp.TxRecord
	for _, change := range changes {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		action, err := change.Action()
		if err != nil {
			return nil, fmt.Errorf("read change action: %w", err)
		}
		if action == merkletrie.Delete || !isTxPath(change.To.Name) {
			continue
		}
		data, err := readTreeFile(tree, change.To.Name)
		if err != nil {
			return nil, err
		}
		rec, err := decodeTxRecord(change.To.Name, data)
		if err != nil {
			return nil, err
		}
		records = append(records, rec)
	}
	return records, nil
}

// collectTxsFromTree decodes every tx file of tree, below documents/ and
// state/ alike, in tree order.
//
// Errors: ctx.Err() itself, checked before each file; "read tx file <path>:
// <cause>"; decodeTxRecord's.
//
// Time: O(t + b) | Space: O(t + b), where t is the size of the trees walked
// and b the bytes of the tx files.
func collectTxsFromTree(ctx context.Context, tree *object.Tree) ([]statsapp.TxRecord, error) {
	var records []statsapp.TxRecord
	err := tree.Files().ForEach(func(file *object.File) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !isTxPath(file.Name) {
			return nil
		}
		reader, err := file.Reader()
		if err != nil {
			return fmt.Errorf("read tx file %s: %w", file.Name, err)
		}
		defer func() { _ = reader.Close() }()
		data, err := io.ReadAll(reader)
		if err != nil {
			return fmt.Errorf("read tx file %s: %w", file.Name, err)
		}
		rec, err := decodeTxRecord(file.Name, data)
		if err != nil {
			return err
		}
		records = append(records, rec)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return records, nil
}

// decodeTxRecord wraps the package-local txv3 decoder + sha256 hash so the
// stats layer doesn't need to know the on-disk format.
//
// Guarantees: the collection is the transaction's, or, when it names none,
// the one of its path (collectionFromTxPath); TxHash is the hex SHA-256 of
// data.
// Errors: "decode tx <path>: <cause>".
//
// Time: O(b) | Space: O(b), where b is len(data).
func decodeTxRecord(filePath string, data []byte) (statsapp.TxRecord, error) {
	tx, err := txv3.Decode(data)
	if err != nil {
		return statsapp.TxRecord{}, fmt.Errorf("decode tx %s: %w", filePath, err)
	}
	collection := tx.Collection
	if collection == "" {
		collection = collectionFromTxPath(filePath)
	}
	return statsapp.TxRecord{
		Collection: collection,
		DocID:      tx.DocID,
		Op:         tx.Op,
		TxHash:     hashBytes(data),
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
