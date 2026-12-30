package gitrepo

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"path"
	"sort"
	"strings"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/filemode"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	integrityapp "github.com/osvaldoandrade/ledgerdb/internal/app/integrity"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// ListDocStreams returns the path of every document stream on
// refs/heads/main of the repository of s, e.g.
// "documents/users/DOC_<hash>", sorted.
//
// Guarantees: nil, without error, for a repository without commits (or with
// an empty main) and for a tree without documents/; every directory right
// under documents/ is a collection, whatever its name, and below it a
// directory whose name starts with DOC_ is a stream, at any depth, so both
// layouts list.
// Errors: ctx.Err() itself, checked before each collection and each entry;
// mainTree's, but a missing main; collectDocStreams'. Other errors name
// the failed step.
// Concurrency: holds the handle of the repository for the whole call; it
// takes no repository lock, so writers and maintenance, of this process
// and of others, do not block it (on Windows a maintenance run of the same
// runtime keeps the handle, and the call waits for it: handleAcrossGit).
//
// Time: O(t + s·log s) | Space: O(s + d·w), where t is the number of entries
// of the trees below documents/ down to the streams, s the number of
// streams, d the depth of those trees, of which the walk holds one a level,
// and w the size of the largest tree read; plus mainTree's.
func (s *Store) ListDocStreams(ctx context.Context) ([]string, error) {
	h, tree, err := s.mainTree(ctx)
	if errors.Is(err, domain.ErrDocNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer h.release()

	docsTree, err := tree.Tree(domain.DocumentsRoot)
	if errors.Is(err, object.ErrDirectoryNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read documents tree: %w", err)
	}

	var streams []string
	for _, entry := range docsTree.Entries {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if entry.Mode != filemode.Dir {
			continue
		}
		collection, err := docsTree.Tree(entry.Name)
		if err != nil {
			return nil, fmt.Errorf("read collection tree %s: %w", entry.Name, err)
		}
		if streams, err = collectDocStreams(ctx, collection, path.Join(domain.DocumentsRoot, entry.Name), 1, streams); err != nil {
			return nil, err
		}
	}
	sort.Strings(streams)
	return streams, nil
}

// collectDocStreams appends to streams the path of every stream below tree,
// which sits at dir, depth directories below documents/: each directory the
// domain takes for a stream there (domain.IsStreamDir: a name that starts
// with DOC_ below a collection), without looking inside it, and recursively
// the streams of every other directory.
//
// Requires: depth is at least 1: tree is a collection or a directory below
// one. The collections themselves, right under documents/, are the
// caller's.
// Errors: ctx.Err() itself, checked before each entry; one that names the
// path and wraps the cause for a directory that cannot be read. Each comes
// with a nil list.
//
// Time: O(t) | Space: O(s + d·w), where t is the number of entries below tree
// down to its streams, s the number of streams, d the depth of the recursion,
// which holds one tree a level, and w the size of the largest tree read.
func collectDocStreams(ctx context.Context, tree *object.Tree, dir string, depth int, streams []string) ([]string, error) {
	for _, entry := range tree.Entries {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if entry.Mode != filemode.Dir {
			continue
		}
		fullPath := path.Join(dir, entry.Name)
		if domain.IsStreamDir(entry.Name, depth) {
			streams = append(streams, fullPath)
			continue
		}
		child, err := tree.Tree(entry.Name)
		if err != nil {
			return nil, fmt.Errorf("read stream tree %s: %w", fullPath, err)
		}
		if streams, err = collectDocStreams(ctx, child, fullPath, depth+1, streams); err != nil {
			return nil, err
		}
	}
	return streams, nil
}

// ScanStreams implements the scan of integrity.Store on the repository of
// s. It resolves main once and walks documents/ (and state/ when
// opts.IncludeState) in a single pass inside one repository acquisition,
// instead of re-opening the repository and re-resolving main twice per
// stream.
//
// With opts.Since, documents/ and state/ are compared with the trees of that
// commit while descending: a subtree whose hash did not change is skipped
// whole, so the cost is proportional to what changed. The comparison is by
// tree content, not history, so it also works for amend-mode repositories
// whose commits have no parents.
//
// Guarantees: fn sees each stream once, in tree order; a stream whose tx/ or
// HEAD cannot be read is still delivered, with its errors in the StreamData
// (its own tree that cannot be read ends the scan: readStream); a repository
// without main is the zero result, without error.
// Errors: ctx.Err() itself, also while it waits for the handle; the handle
// cache's; loadMain's, but a missing main; one wrapping
// integrity.ErrBaseCommitNotFound and go-git's error for
// an opts.Since that names no commit, and only for that (resolveCommit says
// which): a base that is there and cannot be read, an I/O error included,
// wraps its cause and no sentinel, so that a caller never takes a disk that
// failed for a base that is gone; rootSubtrees' and descend's; fn's, as it
// is. Other errors name the failed step. Each comes with the zero result.
// Concurrency: holds the handle of the repository while it reads a stream
// and while fn has it, so fn must not call back into a store of this
// runtime bound to the same path; between two streams it lets the
// operations that wait for the handle run (repoHandle.yield), so a read or
// a write of the process waits for one stream, not for the scan. The scan
// goes on with the commit it resolved first, whatever main is by then. On
// Windows it keeps the handle from its first stream to its last.
//
// Time: O(t + b) | Space: O(depth·w + B), where t is the number of tree
// entries visited (only those of changed subtrees with opts.Since), b the
// bytes of the streams delivered, depth that of the trees, w the size of the
// largest tree read and B the bytes of the largest stream; plus the handle
// (take), one atomic load a stream to see whether somebody waits for it,
// and, with opts.Since, resolveCommit's.
func (s *Store) ScanStreams(ctx context.Context, opts integrityapp.ScanOptions, fn func(integrityapp.StreamData) error) (integrityapp.ScanResult, error) {
	if err := ctx.Err(); err != nil {
		return integrityapp.ScanResult{}, err
	}
	h, err := s.rt.take(ctx, s.repoPath)
	if err != nil {
		return integrityapp.ScanResult{}, err
	}
	repo := h.repo
	defer func() {
		if h.repo != repo {
			// The handle was emptied while the scan had yielded it, and
			// the scan read on through the repository it had: the files
			// it opened since are nobody else's to close.
			closePackDescriptors(repo)
		}
		h.release()
	}()

	commit, tree, err := loadMain(repo)
	if errors.Is(err, domain.ErrDocNotFound) {
		return integrityapp.ScanResult{}, nil
	}
	if err != nil {
		return integrityapp.ScanResult{}, err
	}
	result := integrityapp.ScanResult{Commit: commit.Hash.String()}

	scan := &streamScan{ctx: ctx, handle: h, includeState: opts.IncludeState, full: true, fn: fn}
	var level scanLevel
	if level.doc, level.state, err = rootSubtrees(tree, opts.IncludeState); err != nil {
		return integrityapp.ScanResult{}, err
	}
	if since := strings.TrimSpace(opts.Since); since != "" {
		base, missing, err := resolveCommit(repo, since)
		if missing {
			return integrityapp.ScanResult{}, fmt.Errorf("%w: %s: %w", integrityapp.ErrBaseCommitNotFound, since, err)
		}
		if err != nil {
			return integrityapp.ScanResult{}, fmt.Errorf("resolve base commit %s: %w", since, err)
		}
		baseTree, err := base.Tree()
		if err != nil {
			return integrityapp.ScanResult{}, fmt.Errorf("read base tree: %w", err)
		}
		if level.baseDoc, level.baseState, err = rootSubtrees(baseTree, opts.IncludeState); err != nil {
			return integrityapp.ScanResult{}, err
		}
		result.Since, scan.full = base.Hash.String(), false
	}

	if err := scan.descend(level, domain.DocumentsRoot, 0); err != nil {
		return integrityapp.ScanResult{}, err
	}
	return result, nil
}

// resolveCommit returns the commit rev names: a full hash is looked up
// directly, anything else (a ref, a short hash) resolved by go-git first.
// With an error, missing says whether the error means that rev names no
// commit of the repository.
//
// Guarantees: missing is set for a commit object that is not there
// (plumbing.ErrObjectNotFound) and for a revision go-git does not resolve:
// one that names nothing, does not parse or walks off the history, for which
// go-git has no common sentinel. It is not set for a commit that is there
// and cannot be read, nor for a resolution the file system failed
// (*fs.PathError).
// Errors: go-git's, unwrapped; ScanStreams wraps them.
//
// Time: O(r) | Space: O(1), where r is the number of refs go-git may look
// through; a short hash costs more (see Store.ResolveRefHash).
func resolveCommit(repo *git.Repository, rev string) (commit *object.Commit, missing bool, err error) {
	hash := plumbing.NewHash(rev)
	if !plumbing.IsHash(rev) {
		resolved, err := repo.ResolveRevision(plumbing.Revision(rev))
		if err != nil {
			var failed *fs.PathError
			return nil, !errors.As(err, &failed), err
		}
		hash = *resolved
	}
	commit, err = repo.CommitObject(hash)
	return commit, errors.Is(err, plumbing.ErrObjectNotFound), err
}

// rootSubtrees returns documents/ of a commit tree and, when withState,
// state/; each is nil when absent.
//
// Errors: childTree's, for a subtree that exists but cannot be read.
//
// Time: O(w) | Space: O(w), where w is the size of the trees read.
func rootSubtrees(tree *object.Tree, withState bool) (docs, state *object.Tree, err error) {
	if docs, err = childTree(tree, childEntry(tree, domain.DocumentsRoot), domain.DocumentsRoot); err != nil || !withState {
		return docs, nil, err
	}
	state, err = childTree(tree, childEntry(tree, domain.StateRoot), domain.StateRoot)
	return docs, state, err
}

// scanLevel holds the subtrees at the same relative path under documents/
// and state/, now and at the base commit. Any of them may be nil (absent).
type scanLevel struct {
	doc, state         *object.Tree
	baseDoc, baseState *object.Tree
}

// streamScan is one run of ScanStreams: its context, the handle it reads
// under, its options and the function each stream goes to. It belongs to
// the goroutine of that run.
type streamScan struct {
	ctx context.Context
	// handle is the handle of the repository, which the scan holds and
	// yields between two streams.
	handle       *repoHandle
	includeState bool
	// full is false when a base commit was given: descend then skips the
	// entries that did not change since it.
	full bool
	fn   func(integrityapp.StreamData) error
}

// descend hands fn every stream below the documents/ subtree of level, at
// dir, depth directories below documents/, and recurses into the other
// directories; without full, an entry whose documents/ side (and, with
// state, state/ side) is unchanged since the base is skipped whole.
//
// Guarantees: which directory is a stream is the domain's to say
// (domain.IsStreamDir): entries right under documents/ (depth 0) are
// collections, whatever their name (as in ListDocStreams); below them a
// directory whose name starts with DOC_ is a stream; nothing is done when
// the documents/ side is absent.
// Errors: ctx.Err() itself, checked before each entry; readStream's,
// nextLevel's and fn's, as they are.
//
// Time: see ScanStreams: this is its walk, from dir down.
func (sc *streamScan) descend(level scanLevel, dir string, depth int) error {
	if level.doc == nil {
		return nil
	}
	for _, entry := range level.doc.Entries {
		if err := sc.ctx.Err(); err != nil {
			return err
		}
		if entry.Mode != filemode.Dir {
			continue
		}
		stateEntry := childEntry(level.state, entry.Name)
		if !sc.full {
			docChanged := !sameEntry(&entry, childEntry(level.baseDoc, entry.Name))
			stateChanged := sc.includeState && !sameEntry(stateEntry, childEntry(level.baseState, entry.Name))
			if !docChanged && !stateChanged {
				continue
			}
		}

		fullPath := path.Join(dir, entry.Name)
		if domain.IsStreamDir(entry.Name, depth) {
			data, err := sc.readStream(level, entry, stateEntry, fullPath)
			if err != nil {
				return err
			}
			if err := sc.fn(data); err != nil {
				return err
			}
			sc.handle.yield()
			continue
		}

		next, err := sc.nextLevel(level, entry, stateEntry, fullPath)
		if err != nil {
			return err
		}
		if err := sc.descend(next, fullPath, depth+1); err != nil {
			return err
		}
	}
	return nil
}

// nextLevel loads the child subtrees of entry on every side of the scan.
//
// Guarantees: a side where the entry is absent, or not a directory, is nil;
// the base sides are loaded only without full.
// Errors: childTree's.
//
// Time: O(w) | Space: O(w), where w is the size of the trees read.
func (sc *streamScan) nextLevel(level scanLevel, entry object.TreeEntry, stateEntry *object.TreeEntry, fullPath string) (scanLevel, error) {
	var next scanLevel
	var err error
	if next.doc, err = childTree(level.doc, &entry, fullPath); err != nil {
		return scanLevel{}, err
	}
	if next.state, err = childTree(level.state, stateEntry, fullPath); err != nil {
		return scanLevel{}, err
	}
	if sc.full {
		return next, nil
	}
	if next.baseDoc, err = childTree(level.baseDoc, childEntry(level.baseDoc, entry.Name), fullPath); err != nil {
		return scanLevel{}, err
	}
	if next.baseState, err = childTree(level.baseState, childEntry(level.baseState, entry.Name), fullPath); err != nil {
		return scanLevel{}, err
	}
	return next, nil
}

// readStream reads the stream entry of level at streamPath and, with state,
// the transaction its state/ entry points to.
//
// Guarantees: what readStreamData reads; with state, State is the blob the
// state/ HEAD names (nil when the document has no state entry, or its HEAD
// is missing or empty), and a state entry that cannot be read is recorded in
// StateErr, not returned.
// Errors: childTree's, for the stream's own tree.
//
// Time: O(b) | Space: O(b), where b is the bytes of the stream.
func (sc *streamScan) readStream(level scanLevel, entry object.TreeEntry, stateEntry *object.TreeEntry, streamPath string) (integrityapp.StreamData, error) {
	streamTree, err := childTree(level.doc, &entry, streamPath)
	if err != nil {
		return integrityapp.StreamData{}, err
	}
	data := readStreamData(streamTree, streamPath)
	if !sc.includeState {
		return data, nil
	}
	statePath := domain.StateRoot + strings.TrimPrefix(streamPath, domain.DocumentsRoot)
	stateTree, err := childTree(level.state, stateEntry, statePath)
	if err != nil {
		data.StateErr = err
		return data, nil
	}
	if stateTree == nil {
		return data, nil
	}
	blob, found, err := readHeadTarget(stateTree, statePath)
	switch {
	case err != nil:
		data.StateErr = err
	case found:
		data.State = &blob
	}
	return data, nil
}

// readStreamData reads HEAD and every tx of one stream. Read failures are
// recorded on the result (reported as issues) instead of aborting the scan.
//
// Guarantees: Txs are the *.txpb files of tx/, in tree order, up to the
// first that cannot be read; TxsErr is domain.ErrDocNotFound itself when there
// is no tx/, the cause of a tx/ that cannot be read, wrapped, or readBlob's
// error otherwise. HeadHash is the content hash of the file HEAD names, found
// among the txs already read when HEAD names one of them; an absent or empty
// HEAD leaves it empty; HeadErr is of the class errHeadTxMissing for a HEAD
// that names no transaction file of the stream: it names the path ("stream
// tx missing at <path>") when the file is not there, and what HEAD holds
// when that is not "tx/<file name>" (invalidHead); it is the error of
// reading the file otherwise.
//
// Time: O(b) | Space: O(b), where b is the bytes of the stream's tx files.
func readStreamData(streamTree *object.Tree, streamPath string) integrityapp.StreamData {
	data := integrityapp.StreamData{Path: streamPath}
	byName := make(map[string][]byte)
	txTree, err := streamTree.Tree(domain.TxDirName)
	switch {
	case errors.Is(err, object.ErrDirectoryNotFound):
		data.TxsErr = domain.ErrDocNotFound
	case err != nil:
		data.TxsErr = fmt.Errorf("read tx tree: %w", err)
	default:
		for _, txEntry := range txTree.Entries {
			if txEntry.Mode == filemode.Dir || !strings.HasSuffix(txEntry.Name, domain.TxFileExt) {
				continue
			}
			blob, err := readBlob(txTree, txEntry)
			if err != nil {
				data.TxsErr = err
				break
			}
			byName[txEntry.Name] = blob
			data.Txs = append(data.Txs, chain.TxBlob{Path: path.Join(streamPath, domain.TxDirName, txEntry.Name), Bytes: blob})
		}
	}

	rel, err := resolveHead(streamTree, domain.StreamHeadFile)
	if err != nil || len(rel) == 0 {
		data.HeadErr = err
		return data
	}
	if !isHeadTxName(rel) {
		data.HeadErr = invalidHead(streamPath, rel)
		return data
	}
	relPath := string(rel)
	if blob, ok := byName[relPath[len(headTxDir):]]; ok {
		data.HeadHash = domain.TxHash(blob)
		return data
	}
	blob, err := readTreeFile(streamTree, relPath)
	switch {
	case errors.Is(err, object.ErrFileNotFound):
		data.HeadErr = fmt.Errorf("%w at %s", errHeadTxMissing, path.Join(streamPath, relPath))
	case err != nil:
		data.HeadErr = err
	default:
		data.HeadHash = domain.TxHash(blob)
	}
	return data
}

// readHeadTarget returns the blob HEAD points to inside tree. found is false
// when there is no HEAD (or it is empty).
//
// Guarantees: the blob's path is basePath joined with what HEAD names.
// Errors: one of the class errHeadTxMissing when HEAD names no transaction
// file of the entry: with the text "tx missing at <path>" when the file is
// not there, and invalidHead's when what HEAD holds is not "tx/<file
// name>"; resolveHead's and readTreeFile's for a file that cannot be read.
//
// Time: O(b) | Space: O(b), where b is the size of the blob.
func readHeadTarget(tree *object.Tree, basePath string) (chain.TxBlob, bool, error) {
	rel, err := resolveHead(tree, domain.StreamHeadFile)
	if err != nil || len(rel) == 0 {
		return chain.TxBlob{}, false, err
	}
	if !isHeadTxName(rel) {
		return chain.TxBlob{}, false, invalidHead(basePath, rel)
	}
	relPath := string(rel)
	target := path.Join(basePath, relPath)
	blob, err := readTreeFile(tree, relPath)
	if err != nil {
		if errors.Is(err, object.ErrFileNotFound) {
			return chain.TxBlob{}, false, &headTxError{text: "tx missing at " + target}
		}
		return chain.TxBlob{}, false, err
	}
	return chain.TxBlob{Path: target, Bytes: blob}, true, nil
}

// childEntry returns the entry called name in tree, or nil when tree is nil
// or has no such entry. It is the one lookup of an entry by name of the
// scans and of the format detection.
//
// Time: O(e) | Space: O(e), where e is the number of entries of tree: the
// first lookup in a tree indexes its entries by name, and the next ones cost
// O(1).
func childEntry(tree *object.Tree, name string) *object.TreeEntry {
	if tree == nil {
		return nil
	}
	entry, err := tree.FindEntry(name)
	if err != nil {
		return nil
	}
	return entry
}

// childTree loads the subtree an entry of parent points to: nil without
// error when the entry is absent or not a directory, an error when the tree
// object cannot be read (repository corruption must not look like "absent").
//
// Errors: one that names fullPath and wraps the cause.
//
// Time: O(w) | Space: O(w), where w is the size of the subtree.
func childTree(parent *object.Tree, entry *object.TreeEntry, fullPath string) (*object.Tree, error) {
	if parent == nil || entry == nil || entry.Mode != filemode.Dir {
		return nil, nil
	}
	tree, err := parent.Tree(entry.Name)
	if err != nil {
		return nil, fmt.Errorf("read tree %s: %w", fullPath, err)
	}
	return tree, nil
}

// sameEntry reports whether two entries, either possibly absent (nil), are
// both absent, or name the same object with the same mode.
func sameEntry(a, b *object.TreeEntry) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return a.Hash == b.Hash && a.Mode == b.Mode
}
