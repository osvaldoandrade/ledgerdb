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
)

// ErrFormatAmbiguous reports that the sampled documents do not share one
// stream format (collections disagree, or one collection mixes flat and
// sharded streams), so no layout can be inferred without hiding documents.
var ErrFormatAmbiguous = errors.New("stream format is ambiguous")

// formatFallbackRef is sampled when refs/heads/main does not exist yet: a
// fetch into a fresh repository creates the remote-tracking branch first.
const formatFallbackRef = plumbing.ReferenceName("refs/remotes/origin/main")

// StreamFormat is the on-disk format inferred from the repository tree.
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
func DetectStreamFormat(ctx context.Context, repoPath string) (StreamFormat, error) {
	if err := ctx.Err(); err != nil {
		return StreamFormat{}, err
	}

	repo, release, err := acquireRepo(repoPath)
	if err != nil {
		return StreamFormat{}, err
	}
	defer release()

	return detectStreamFormat(ctx, repo)
}

func detectStreamFormat(ctx context.Context, repo *git.Repository) (StreamFormat, error) {
	ref, root, err := formatSampleTree(repo)
	if err != nil || root == nil {
		return StreamFormat{}, err
	}

	result := StreamFormat{Ref: ref.String()}
	docsEntry, ok := formatTreeDir(root, domain.DocumentsRoot)
	if !ok {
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
func formatStreamCompacted(s storer.EncodedObjectStorer, stream object.TreeEntry) (bool, error) {
	streamTree, err := object.GetTree(s, stream.Hash)
	if err != nil {
		return false, err
	}
	txEntry, ok := formatTreeDir(streamTree, domain.TxDirName)
	if !ok {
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
	return fmt.Errorf("%w: collections disagree: %s", ErrFormatAmbiguous, strings.Join(parts, "; "))
}

// summarizeFormatCollections keeps error messages bounded for repositories
// with many collections.
func summarizeFormatCollections(names []string) string {
	const maxNames = 5
	sort.Strings(names)
	if len(names) <= maxNames {
		return strings.Join(names, ", ")
	}
	return fmt.Sprintf("%s and %d more", strings.Join(names[:maxNames], ", "), len(names)-maxNames)
}

// formatTreeDir returns the entry called name; ok is false when it is missing
// or not a directory.
func formatTreeDir(tree *object.Tree, name string) (object.TreeEntry, bool) {
	for _, entry := range tree.Entries {
		if entry.Name == name {
			return entry, entry.Mode == filemode.Dir
		}
	}
	return object.TreeEntry{}, false
}

// formatFirstDir returns the first directory entry whose name matches.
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
	const prefix = "DOC_"
	return len(name) == len(prefix)+64 && strings.HasPrefix(name, prefix) && isFormatHex(name[len(prefix):])
}

// isFormatShardDir matches the two-hex-digit fan-out directories of the
// sharded layout.
func isFormatShardDir(name string) bool {
	return len(name) == 2 && isFormatHex(name)
}

func isFormatHex(value string) bool {
	for i := 0; i < len(value); i++ {
		c := value[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}
