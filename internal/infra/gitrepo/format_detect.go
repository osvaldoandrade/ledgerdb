package gitrepo

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/filemode"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/go-git/go-git/v5/plumbing/storer"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/objstore"
)

// formatFallbackRef is sampled when refs/heads/main does not exist yet: a
// fetch into a fresh repository creates the remote-tracking branch first.
const formatFallbackRef = plumbing.ReferenceName("refs/remotes/origin/main")

// StreamFormat is the on-disk format inferred from the repository tree. The
// zero value means there was nothing to sample: no ref to read.
type StreamFormat struct {
	Layout      domain.StreamLayout
	HistoryMode domain.HistoryMode
	// Found is false when refs/heads/main has no document stream to sample
	// (empty or brand-new repository).
	Found bool
	// Ref is the reference whose tree was sampled ("" when none exists).
	Ref string
	// Collections is the number of collections that contributed a sample.
	Collections int
}

// collectionFormat is the format sampled from one collection.
type collectionFormat struct {
	name   string
	layout domain.StreamLayout
	mode   domain.HistoryMode
	// mixed is set when the collection holds both flat and sharded streams.
	mixed bool
}

// label names the format of the collection as the ambiguity error shows it:
// "<layout>/<mode>", or "flat+sharded/<mode>" for a collection that mixes
// the two layouts.
func (c collectionFormat) label() string {
	if c.mixed {
		return "flat+sharded/" + string(c.mode)
	}
	return string(c.layout) + "/" + string(c.mode)
}

// DetectStreamFormat samples a document stream on refs/heads/main to infer
// the layout (flat or sharded) and history mode (append or amend) of a
// repository whose db.yaml is missing, for example after `git clone`.
//
// It mirrors the clone-time sampling downstream tools already use, without
// enumerating history or reading blobs: per collection, a direct
// DOC_<64 hex> child means flat, <2 hex>/<2 hex>/DOC_<64 hex> means sharded,
// and the sampled stream's tx/current.txpb means amend (append otherwise).
// Unlike a one-collection sample, it checks every collection and returns an error wrapping
// ErrFormatAmbiguous when they disagree instead of trusting the first one.
// When refs/heads/main does not exist, refs/remotes/origin/main is sampled.
// The tree is read through the handle of rt.
//
// Guarantees: Found is false, without error, when the sampled tree has no
// documents/ or no collection holds a recognizable stream; Collections
// counts the collections that agreed. Entries that are not directories, and
// collections without a recognizable stream, have no say.
// Errors: ctx.Err() itself, checked before each collection; the handle
// cache's (among them git.ErrRepositoryNotExists, wrapped, which
// inferManifest tells from the others); formatSampleTree's;
// sampleCollectionFormat's; checkFormatsAgree's, which wraps
// domain.ErrFormatAmbiguous. Other errors name the failed step. Each comes
// with the zero StreamFormat.
// Concurrency: holds the handle of repoPath for the whole call.
//
// Time: O(c·w) | Space: O(w), where c is the number of collections and w the
// size of the largest tree read: a collection costs its tree, the shard and
// group trees up to its first stream, and the stream's tx/ tree. Plus the
// handle (acquireRepo).
func (rt *Runtime) DetectStreamFormat(ctx context.Context, repoPath string) (StreamFormat, error) {
	return rt.sampleStreamFormat(ctx, repoPath, false)
}

// sampleStreamFormat is the sampling behind DetectStreamFormat, whose
// comment says what is sampled and what is returned. For a repository just
// cloned (cloned) it first looks at the tree it samples as a fetch looks at
// origin's main before it lets it into a repository that has none: a tree
// that holds, right under documents/ or state/, a collection git takes for
// its own directory is refused (refuseGitDirCollections), and nothing is
// sampled.
//
// Errors: those of DetectStreamFormat; with cloned,
// domain.ErrInvalidCollectionName, wrapped, with the name of the
// collection. A directory the look cannot read is not its error to
// report: the sample reads documents/ next and fails as it always did,
// with its own words, and state/ is read by nothing else here.
// Concurrency: as DetectStreamFormat.
// Why the look of a clone is here, and not a step of its own in
// Runtime.Clone: it reads the root of main and its documents/ directory,
// which the sample reads in the same acquisition of the handle, so a clone
// pays the state/ directory and a scan of the names, a few microseconds;
// as a step of its own it took the handle a second time and read the ref,
// the commit and both trees again (measured: 50 µs and 92 allocations of a
// clone, 0.3% of its instructions).
//
// Time: O(c·w) | Space: O(w), as DetectStreamFormat; with cloned, the
// state/ directory is read as well, and the names of both scanned.
func (rt *Runtime) sampleStreamFormat(ctx context.Context, repoPath string, cloned bool) (StreamFormat, error) {
	if err := ctx.Err(); err != nil {
		return StreamFormat{}, err
	}
	repo, release, err := rt.acquireRepo(repoPath)
	if err != nil {
		return StreamFormat{}, err
	}
	defer release()

	ref, root, err := formatSampleTree(repo)
	if err != nil || root == nil {
		return StreamFormat{}, err
	}
	if cloned {
		trees := newTreeReader(repo.Storer)
		trees.keep(root.Hash, root)
		if err := refuseGitDirCollections(trees, root.Hash, plumbing.ZeroHash); errors.Is(err, domain.ErrInvalidCollectionName) {
			return StreamFormat{}, err
		}
	}
	result := StreamFormat{Ref: ref.String()}
	docsEntry := childEntry(root, domain.DocumentsRoot)
	if docsEntry == nil || docsEntry.Mode != filemode.Dir {
		return result, nil
	}
	docs, err := object.GetTree(repo.Storer, docsEntry.Hash)
	if err != nil {
		return StreamFormat{}, fmt.Errorf("read documents tree: %w", err)
	}

	var samples []collectionFormat
	for _, entry := range docs.Entries {
		if err := ctx.Err(); err != nil {
			return StreamFormat{}, err
		}
		if entry.Mode != filemode.Dir {
			continue
		}
		sample, ok, err := sampleCollectionFormat(repo.Storer, entry)
		if err != nil {
			return StreamFormat{}, err
		}
		if ok {
			samples = append(samples, sample)
		}
	}
	if len(samples) == 0 {
		return result, nil
	}
	if err := checkFormatsAgree(samples); err != nil {
		return StreamFormat{}, err
	}
	result.Found = true
	result.Layout = samples[0].layout
	result.HistoryMode = samples[0].mode
	result.Collections = len(samples)
	return result, nil
}

// formatSampleTree returns the root tree of the first existing sampled ref,
// or a nil tree when neither exists.
//
// The refs are refs/heads/main, then formatFallbackRef.
// Errors: each names the ref and the failed step, and wraps the cause.
// Concurrency: the caller holds the handle of repo.
//
// Time: O(r + t) | Space: O(t), where r is the size of packed-refs, which
// go-git reads when a loose ref is missing, and t the size of the root tree.
func formatSampleTree(repo *git.Repository) (plumbing.ReferenceName, *object.Tree, error) {
	for _, name := range []plumbing.ReferenceName{mainRefName, formatFallbackRef} {
		ref, err := referenceShared(repo, name)
		if err != nil {
			if errors.Is(err, plumbing.ErrReferenceNotFound) {
				continue
			}
			return "", nil, fmt.Errorf("read %s: %w", name, err)
		}
		commit, err := repo.CommitObject(ref.Hash())
		if err != nil {
			return "", nil, fmt.Errorf("read %s commit: %w", name, err)
		}
		tree, err := commit.Tree()
		if err != nil {
			return "", nil, fmt.Errorf("read %s tree: %w", name, err)
		}
		return name, tree, nil
	}
	return "", nil, nil
}

// sampleCollectionFormat inspects one collection. ok is false when it holds
// no recognizable stream (it then has no say in the repository format).
//
// Guarantees: the layout is that of the streams found, or mixed when both
// kinds are there; the mode is that of the flat stream found or, in a
// collection that only has sharded ones, of the sharded stream.
// Errors: each names the collection, or the stream, whose tree cannot be
// read, and wraps the cause.
//
// Time: O(w) | Space: O(w), with w as in DetectStreamFormat.
func sampleCollectionFormat(s storer.EncodedObjectStorer, collection object.TreeEntry) (collectionFormat, bool, error) {
	tree, err := object.GetTree(s, collection.Hash)
	if err != nil {
		return collectionFormat{}, false, fmt.Errorf("read collection tree %s: %w", collection.Name, err)
	}

	flatDoc, hasFlat := formatFirstDir(tree, isFormatStreamDir)
	shardedDoc, hasSharded, err := formatShardedStream(s, tree)
	if err != nil {
		return collectionFormat{}, false, fmt.Errorf("read collection tree %s: %w", collection.Name, err)
	}

	sample := collectionFormat{name: collection.Name}
	doc := flatDoc
	switch {
	case hasFlat && hasSharded:
		sample.mixed = true
	case hasFlat:
		sample.layout = domain.StreamLayoutFlat
	case hasSharded:
		sample.layout = domain.StreamLayoutSharded
		doc = shardedDoc
	default:
		return collectionFormat{}, false, nil
	}

	amend, err := formatStreamCompacted(s, doc)
	if err != nil {
		return collectionFormat{}, false, fmt.Errorf("read stream %s/%s: %w", collection.Name, doc.Name, err)
	}
	sample.mode = domain.HistoryModeAppend
	if amend {
		sample.mode = domain.HistoryModeAmend
	}
	return sample, true, nil
}

// formatShardedStream looks for <aa>/<bb>/DOC_<hash> below a collection. Git
// stores no empty directories, so in a well-formed repository the first
// shard and group already hold a stream; the loops only skip foreign entries.
//
// Errors: the storer's, unwrapped, for a shard or group tree that cannot be
// read; the caller names the collection.
//
// Time: O(g·w) | Space: O(w), where g is the number of shard and group trees
// read before the first stream (two in a well-formed repository) and w the
// size of the largest of them.
func formatShardedStream(s storer.EncodedObjectStorer, collection *object.Tree) (object.TreeEntry, bool, error) {
	for _, shard := range collection.Entries {
		if shard.Mode != filemode.Dir || !isFormatShardDir(shard.Name) {
			continue
		}
		shardTree, err := object.GetTree(s, shard.Hash)
		if err != nil {
			return object.TreeEntry{}, false, err
		}
		for _, group := range shardTree.Entries {
			if group.Mode != filemode.Dir || !isFormatShardDir(group.Name) {
				continue
			}
			groupTree, err := object.GetTree(s, group.Hash)
			if err != nil {
				return object.TreeEntry{}, false, err
			}
			if doc, ok := formatFirstDir(groupTree, isFormatStreamDir); ok {
				return doc, true, nil
			}
		}
	}
	return object.TreeEntry{}, false, nil
}

// formatStreamCompacted reports whether a stream keeps its history in the
// single amend-mode file tx/current.txpb.
//
// Errors: the storer's, unwrapped, for a tree that cannot be read.
//
// Time: O(w) | Space: O(w), where w is the size of the stream's tx/ tree.
func formatStreamCompacted(s storer.EncodedObjectStorer, stream object.TreeEntry) (bool, error) {
	streamTree, err := object.GetTree(s, stream.Hash)
	if err != nil {
		return false, err
	}
	txEntry := childEntry(streamTree, domain.TxDirName)
	if txEntry == nil || txEntry.Mode != filemode.Dir {
		return false, nil
	}
	txTree, err := object.GetTree(s, txEntry.Hash)
	if err != nil {
		return false, err
	}
	for _, entry := range txTree.Entries {
		if entry.Name == domain.TxCompactFile && entry.Mode.IsFile() {
			return true, nil
		}
	}
	return false, nil
}

// checkFormatsAgree returns an ErrFormatAmbiguous error describing every
// distinct format when the samples disagree or a collection mixes layouts.
//
// Guarantees: the text, pinned by
// TestCharacterizationFormatDetectionResultsAndTexts, is "stream format is
// ambiguous: collections disagree: " and one "<label> (<collections>)" per
// format, sorted by label and joined by "; ", where the collections are
// summarizeFormatCollections'.
//
// Time: O(s·log s) | Space: O(s), where s is len(samples).
func checkFormatsAgree(samples []collectionFormat) error {
	byFormat := map[string][]string{}
	ambiguous := false
	for _, sample := range samples {
		label := sample.label()
		byFormat[label] = append(byFormat[label], sample.name)
		if sample.mixed || label != samples[0].label() {
			ambiguous = true
		}
	}
	if !ambiguous {
		return nil
	}

	labels := make([]string, 0, len(byFormat))
	for label := range byFormat {
		labels = append(labels, label)
	}
	sort.Strings(labels)
	parts := make([]string, 0, len(labels))
	for _, label := range labels {
		parts = append(parts, fmt.Sprintf("%s (%s)", label, summarizeFormatCollections(byFormat[label])))
	}
	return fmt.Errorf("%w: collections disagree: %s", domain.ErrFormatAmbiguous, strings.Join(parts, "; "))
}

// summarizeFormatCollections keeps error messages bounded for repositories
// with many collections: the names sorted (in place) and joined by ", ", the
// first five only, followed by " and <n> more".
//
// Time: O(n·log n) | Space: O(1), where n is len(names); the result is
// bounded by five names.
func summarizeFormatCollections(names []string) string {
	const maxNames = 5
	sort.Strings(names)
	if len(names) <= maxNames {
		return strings.Join(names, ", ")
	}
	return fmt.Sprintf("%s and %d more", strings.Join(names[:maxNames], ", "), len(names)-maxNames)
}

// formatFirstDir returns the first directory entry whose name matches.
//
// Time: O(e) | Space: O(1), where e is the number of entries of tree.
func formatFirstDir(tree *object.Tree, match func(string) bool) (object.TreeEntry, bool) {
	for _, entry := range tree.Entries {
		if entry.Mode == filemode.Dir && match(entry.Name) {
			return entry, true
		}
	}
	return object.TreeEntry{}, false
}

// isFormatStreamDir matches DOC_<sha256 hex>, the directory of one document
// stream (domain.StreamPath).
func isFormatStreamDir(name string) bool {
	const prefix = domain.StreamDirPrefix
	return len(name) == len(prefix)+64 && strings.HasPrefix(name, prefix) && objstore.IsHexString(name[len(prefix):])
}

// isFormatShardDir matches the two-hex-digit fan-out directories of the
// sharded layout.
func isFormatShardDir(name string) bool {
	return len(name) == 2 && objstore.IsHexString(name)
}
