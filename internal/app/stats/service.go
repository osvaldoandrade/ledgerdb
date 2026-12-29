package stats

import (
	"context"
	"maps"
	"slices"
	"strings"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// The branches whose distance Stats reports: the local main, and origin's
// main as the last fetch left it (Stats fetches nothing).
const (
	localMain  = "refs/heads/main"
	originMain = "refs/remotes/origin/main"
)

// Service computes the summary of `ledgerdb stats`.
//
// Invariants: built by NewService; it holds the repository path it is bound
// to, its store, bound to the same repository, and the decoder of its
// codecs, and nothing else.
// Concurrency: safe for concurrent use when its ports are; it adds no lock.
type Service struct {
	repoPath string
	store    StatsStore
	// decoder reads only the timestamp of a tx file; a file that does not
	// decode is skipped, not reported.
	decoder chain.Decoder
}

// NewService returns a Service bound to the repository at repoPath, over a
// store bound to the same repository and the decoder of codecs. A blank
// repoPath is kept as it is and refused by Stats.
//
// Requires: store and codecs.Decoder are not nil; they are not checked here,
// so a nil port panics at the first call that needs it.
// Concurrency: safe from any goroutine.
func NewService(repoPath string, store StatsStore, codecs chain.Codecs) *Service {
	return &Service{repoPath: repoPath, store: store, decoder: codecs.Decoder}
}

// Options narrows what a Stats call looks at.
type Options struct {
	// Collection, trimmed, keeps the figures of that collection alone
	// (names are case-sensitive); empty keeps every collection.
	Collection string
	// SampleStreams caps how many streams of each collection, the first in
	// listing order, are read for the depth figures; zero or less reads
	// them all. The document count is complete either way. The CLI sets
	// it, which bounds the cost of stats on a large repository.
	SampleStreams int
}

// Stats sums up the repository the service is bound to: its manifest and
// head as the store loads them, its size on disk, git's object counts, the
// figures of each collection (see CollectionStat and Options), and how far
// the local main is ahead of and behind origin's main.
//
// Guarantees: the result names the bound path. The store is asked in a
// fixed order, LoadStatus, RepoDiskBytes, CountObjects, ListDocStreams,
// LoadStreamTxs for each sampled stream (collections by name, streams in
// listing order), AheadBehind, so the first step that fails decides the
// error. HasRemote is always true, also without a remote: AheadBehind
// returns zeros both when origin's main is missing and when the branches
// match, so Stats cannot tell, and the renderer prints the zeros. That is
// kept on purpose, for compatibility.
// Errors: domain.ErrRepoPathRequired for a blank bound path, before the
// store is reached; any port's error, unchanged; the context's error when it
// ends while the streams are grouped or read. The result is the zero value
// with any error.
// Concurrency: as safe as the ports; it keeps no state between calls.
//
// Time: O(n + c·log c + B) | Space: O(n + b), where n is the number of
// streams ListDocStreams returns, c the number of collections, B the total
// size of the tx files of the sampled streams and b the largest total size
// of the tx files of one stream; plus what the ports cost.
func (s *Service) Stats(ctx context.Context, opts Options) (Result, error) {
	if err := domain.RequireRepoPath(s.repoPath); err != nil {
		return Result{}, err
	}
	status, err := s.store.LoadStatus(ctx)
	if err != nil {
		return Result{}, err
	}
	res := Result{
		RepoPath:    s.repoPath,
		Manifest:    status.Manifest,
		HasManifest: status.HasManifest,
		HasHead:     status.HasHead,
		HeadHash:    status.HeadHash,
		HasRemote:   true,
	}
	if res.DiskBytes, err = s.store.RepoDiskBytes(ctx); err != nil {
		return Result{}, err
	}
	if res.CountObjects, err = s.store.CountObjects(ctx); err != nil {
		return Result{}, err
	}
	if res.Collections, err = s.collectionStats(ctx, opts); err != nil {
		return Result{}, err
	}
	if res.Ahead, res.Behind, err = s.store.AheadBehind(ctx, localMain, originMain); err != nil {
		return Result{}, err
	}
	return res, nil
}

// collectionStats returns the figures of every collection that has a
// stream, sorted by name: it groups the streams by the collection their path
// names, keeping only opts.Collection when it is set, and reads the sample
// of each collection in turn (see collectionStat).
//
// Guarantees: never nil; collections are read in name order.
// Errors: ListDocStreams's and LoadStreamTxs's, unchanged; the context's
// error, checked at every stream while grouping.
//
// Time: O(n + c·log c + B) | Space: O(n + b), as Stats.
func (s *Service) collectionStats(ctx context.Context, opts Options) ([]CollectionStat, error) {
	streams, err := s.store.ListDocStreams(ctx)
	if err != nil {
		return nil, err
	}
	filter := strings.TrimSpace(opts.Collection)
	byName := make(map[string][]string)
	for _, stream := range streams {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if name := collectionOf(stream); name != "" && (filter == "" || name == filter) {
			byName[name] = append(byName[name], stream)
		}
	}
	out := make([]CollectionStat, 0, len(byName))
	for _, name := range slices.Sorted(maps.Keys(byName)) {
		stat, err := s.collectionStat(ctx, name, byName[name], opts.SampleStreams)
		if err != nil {
			return nil, err
		}
		out = append(out, stat)
	}
	return out, nil
}

// collectionStat computes the figures of the collection name from its
// streams, in listing order: every stream counts as a document; the first
// sample of them (all when sample <= 0) are read, and those with tx files
// give the depth figures and the last write. An empty stream inside the
// sample uses up its place.
//
// Errors: LoadStreamTxs's, unchanged; the context's error, checked before
// each stream, so a cancellation during the read of an empty stream ends
// the call before the next read.
//
// Time: O(m + B) | Space: O(b), where m is len(streams) and B and b are as
// in Stats, for this collection.
func (s *Service) collectionStat(ctx context.Context, name string, streams []string, sample int) (CollectionStat, error) {
	stat := CollectionStat{Name: name, DocCount: len(streams)}
	total := 0
	for i, stream := range streams {
		if err := ctx.Err(); err != nil {
			return CollectionStat{}, err
		}
		if sample > 0 && i >= sample {
			break
		}
		depth, last, err := s.streamDepth(ctx, stream)
		if err != nil {
			return CollectionStat{}, err
		}
		if depth == 0 {
			continue
		}
		stat.SampledStreams++
		total += depth
		stat.MaxChainDepth = max(stat.MaxChainDepth, depth)
		stat.LastTimestamp = max(stat.LastTimestamp, last)
	}
	if stat.SampledStreams > 0 {
		stat.AvgChainDepth = float64(total) / float64(stat.SampledStreams)
	}
	return stat, nil
}

// streamDepth returns the number of tx files of the stream at streamPath,
// its chain depth, which bounds what a read of the document replays, and
// the greatest timestamp among those files that decode (0 when none does).
// A tx file that does not decode still counts in the depth.
//
// Errors: LoadStreamTxs's, unchanged; the context's error, checked before
// each decode, so a cancellation during the read ends the call.
//
// Time: O(b) | Space: O(b), where b is the size of the stream's tx files.
func (s *Service) streamDepth(ctx context.Context, streamPath string) (int, int64, error) {
	blobs, err := s.store.LoadStreamTxs(ctx, streamPath)
	if err != nil {
		return 0, 0, err
	}
	var last int64
	for _, blob := range blobs {
		if err := ctx.Err(); err != nil {
			return 0, 0, err
		}
		if tx, err := s.decoder.Decode(blob.Bytes); err == nil {
			last = max(last, tx.Timestamp)
		}
	}
	return len(blobs), last, nil
}

// collectionOf returns the collection a stream path names,
// documents/<collection>/<more>, in either stream layout, or "" for any
// other path (too short, another root, an empty name).
//
// Time: O(p) | Space: O(1), where p is len(streamPath).
func collectionOf(streamPath string) string {
	rest, ok := strings.CutPrefix(streamPath, domain.DocumentsRoot+"/")
	name, _, found := strings.Cut(rest, "/")
	if !ok || !found {
		return ""
	}
	return name
}
