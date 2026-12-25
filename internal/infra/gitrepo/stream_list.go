package gitrepo

import (
	"context"
	"errors"
	"fmt"
	"path"
	"sort"
	"strings"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/filemode"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/osvaldoandrade/ledgerdb/internal/app/doc"
	integrityapp "github.com/osvaldoandrade/ledgerdb/internal/app/integrity"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

func (s *Store) ListDocStreams(ctx context.Context, repoPath string) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	repo, release, err := s.rt.acquireRepo(repoPath)
	if err != nil {
		return nil, err
	}
	defer release()

	tree, err := loadMainTree(repo)
	if err != nil {
		if errors.Is(err, doc.ErrDocNotFound) {
			return nil, nil
		}
		return nil, err
	}

	docsTree, err := tree.Tree(domain.DocumentsRoot)
	if err != nil {
		if errors.Is(err, object.ErrDirectoryNotFound) {
			return nil, nil
		}
		return nil, fmt.Errorf("read documents tree: %w", err)
	}

	var streams []string
	for _, collectionEntry := range docsTree.Entries {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if collectionEntry.Mode != filemode.Dir {
			continue
		}
		collectionName := collectionEntry.Name
		collectionTree, err := docsTree.Tree(collectionName)
		if err != nil {
			return nil, fmt.Errorf("read collection tree %s: %w", collectionName, err)
		}
		collectionBase := path.Join(domain.DocumentsRoot, collectionName)
		colStreams, err := collectDocStreams(ctx, collectionTree, collectionBase)
		if err != nil {
			return nil, err
		}
		streams = append(streams, colStreams...)
	}

	sort.Strings(streams)
	return streams, nil
}

func collectDocStreams(ctx context.Context, tree *object.Tree, basePath string) ([]string, error) {
	var streams []string
	for _, entry := range tree.Entries {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if entry.Mode != filemode.Dir {
			continue
		}
		fullPath := path.Join(basePath, entry.Name)
		if strings.HasPrefix(entry.Name, "DOC_") {
			streams = append(streams, fullPath)
			continue
		}

		childTree, err := tree.Tree(entry.Name)
		if err != nil {
			return nil, fmt.Errorf("read stream tree %s: %w", fullPath, err)
		}
		nested, err := collectDocStreams(ctx, childTree, fullPath)
		if err != nil {
			return nil, err
		}
		streams = append(streams, nested...)
	}
	return streams, nil
}

// ScanStreams implements integrity.StreamScanner. It resolves main once and
// walks documents/ (and state/ when opts.IncludeState) in a single pass inside
// one repository acquisition, instead of re-opening the repository and
// re-resolving main twice per stream.
//
// With opts.Since, documents/ and state/ are compared with the trees of that
// commit while descending: a subtree whose hash did not change is skipped
// whole, so the cost is proportional to what changed. The comparison is by
// tree content, not history, so it also works for amend-mode repositories
// whose commits have no parents.
func (s *Store) ScanStreams(ctx context.Context, repoPath string, opts integrityapp.ScanOptions, fn func(integrityapp.StreamData) error) (integrityapp.ScanResult, error) {
	if err := ctx.Err(); err != nil {
		return integrityapp.ScanResult{}, err
	}

	repo, release, err := s.rt.acquireRepo(repoPath)
	if err != nil {
		return integrityapp.ScanResult{}, err
	}
	defer release()

	ref, err := referenceShared(repo, plumbing.ReferenceName(mainRefName))
	if err != nil {
		if errors.Is(err, plumbing.ErrReferenceNotFound) {
			return integrityapp.ScanResult{}, nil
		}
		return integrityapp.ScanResult{}, fmt.Errorf("read main ref: %w", err)
	}
	commit, err := repo.CommitObject(ref.Hash())
	if err != nil {
		return integrityapp.ScanResult{}, fmt.Errorf("read main commit: %w", err)
	}
	tree, err := commit.Tree()
	if err != nil {
		return integrityapp.ScanResult{}, fmt.Errorf("read main tree: %w", err)
	}
	result := integrityapp.ScanResult{Commit: commit.Hash.String()}

	scan := &streamScan{ctx: ctx, includeState: opts.IncludeState, full: true, fn: fn}
	var level scanLevel
	if level.doc, err = rootSubtree(tree, domain.DocumentsRoot, true); err != nil {
		return integrityapp.ScanResult{}, err
	}
	if level.state, err = rootSubtree(tree, domain.StateRoot, opts.IncludeState); err != nil {
		return integrityapp.ScanResult{}, err
	}
	if since := strings.TrimSpace(opts.Since); since != "" {
		base, err := resolveCommit(repo, since)
		if err != nil {
			return integrityapp.ScanResult{}, fmt.Errorf("%w: %s: %v", integrityapp.ErrBaseCommitNotFound, since, err)
		}
		baseTree, err := base.Tree()
		if err != nil {
			return integrityapp.ScanResult{}, fmt.Errorf("read base tree: %w", err)
		}
		result.Since = base.Hash.String()
		scan.full = false
		if level.baseDoc, err = rootSubtree(baseTree, domain.DocumentsRoot, true); err != nil {
			return integrityapp.ScanResult{}, err
		}
		if level.baseState, err = rootSubtree(baseTree, domain.StateRoot, opts.IncludeState); err != nil {
			return integrityapp.ScanResult{}, err
		}
	}

	if err := scan.descend(level, domain.DocumentsRoot); err != nil {
		return integrityapp.ScanResult{}, err
	}
	return result, nil
}

func resolveCommit(repo *git.Repository, rev string) (*object.Commit, error) {
	if plumbing.IsHash(rev) {
		return repo.CommitObject(plumbing.NewHash(rev))
	}
	hash, err := repo.ResolveRevision(plumbing.Revision(rev))
	if err != nil {
		return nil, err
	}
	return repo.CommitObject(*hash)
}

// rootSubtree returns documents/ or state/ of a commit tree, nil when absent
// (or not wanted).
func rootSubtree(tree *object.Tree, name string, wanted bool) (*object.Tree, error) {
	if !wanted {
		return nil, nil
	}
	return childTree(tree, childEntry(tree, name), name)
}

// scanLevel holds the subtrees at the same relative path under documents/
// and state/, now and at the base commit. Any of them may be nil (absent).
type scanLevel struct {
	doc, state         *object.Tree
	baseDoc, baseState *object.Tree
}

type streamScan struct {
	ctx          context.Context
	includeState bool
	full         bool
	fn           func(integrityapp.StreamData) error
}

func (sc *streamScan) descend(level scanLevel, dir string) error {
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
		// Entries right under documents/ are collections, whatever their
		// name (as in ListDocStreams); below them DOC_* directories are streams.
		if dir != domain.DocumentsRoot && strings.HasPrefix(entry.Name, "DOC_") {
			data, err := sc.readStream(level, entry, stateEntry, fullPath)
			if err != nil {
				return err
			}
			if err := sc.fn(data); err != nil {
				return err
			}
			continue
		}

		next, err := sc.nextLevel(level, entry, stateEntry, fullPath)
		if err != nil {
			return err
		}
		if err := sc.descend(next, fullPath); err != nil {
			return err
		}
	}
	return nil
}

// nextLevel loads the child subtrees of entry on every side of the scan.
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
func readStreamData(streamTree *object.Tree, streamPath string) integrityapp.StreamData {
	data := integrityapp.StreamData{Path: streamPath}
	byName := make(map[string][]byte)
	txTree, err := streamTree.Tree(domain.TxDirName)
	switch {
	case errors.Is(err, object.ErrDirectoryNotFound):
		data.TxsErr = doc.ErrDocNotFound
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
			data.Txs = append(data.Txs, doc.TxBlob{Path: path.Join(streamPath, domain.TxDirName, txEntry.Name), Bytes: blob})
		}
	}

	headContent, err := readTreeFile(streamTree, domain.StreamHeadFile)
	if err != nil {
		if !errors.Is(err, object.ErrFileNotFound) {
			data.HeadErr = err
		}
		return data
	}
	relPath := strings.TrimSpace(string(headContent))
	if relPath == "" {
		return data
	}
	if dir, name := path.Split(relPath); path.Clean(dir) == domain.TxDirName {
		if blob, ok := byName[name]; ok {
			data.HeadHash = hashBytes(blob)
			return data
		}
	}
	blob, err := readTreeFile(streamTree, relPath)
	switch {
	case errors.Is(err, object.ErrFileNotFound):
		data.HeadErr = fmt.Errorf("stream tx missing at %s", path.Join(streamPath, relPath))
	case err != nil:
		data.HeadErr = err
	default:
		data.HeadHash = hashBytes(blob)
	}
	return data
}

// readHeadTarget returns the blob HEAD points to inside tree. found is false
// when there is no HEAD (or it is empty).
func readHeadTarget(tree *object.Tree, basePath string) (doc.TxBlob, bool, error) {
	headContent, err := readTreeFile(tree, domain.StreamHeadFile)
	if err != nil {
		if errors.Is(err, object.ErrFileNotFound) {
			return doc.TxBlob{}, false, nil
		}
		return doc.TxBlob{}, false, err
	}
	relPath := strings.TrimSpace(string(headContent))
	if relPath == "" {
		return doc.TxBlob{}, false, nil
	}
	target := path.Join(basePath, relPath)
	blob, err := readTreeFile(tree, relPath)
	if err != nil {
		if errors.Is(err, object.ErrFileNotFound) {
			return doc.TxBlob{}, false, fmt.Errorf("tx missing at %s", target)
		}
		return doc.TxBlob{}, false, err
	}
	return doc.TxBlob{Path: target, Bytes: blob}, true, nil
}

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

func sameEntry(a, b *object.TreeEntry) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return a.Hash == b.Hash && a.Mode == b.Mode
}
