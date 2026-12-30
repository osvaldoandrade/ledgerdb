package cli

import (
	"bufio"
	"context"
	"fmt"
	"strconv"
	"time"

	statsapp "github.com/osvaldoandrade/ledgerdb/internal/app/stats"
	"github.com/spf13/cobra"
)

// statsSampleStreams is how many streams of each collection `stats` reads to
// estimate the chain depths, so that a large collection costs at most this
// many stream reads.
const statsSampleStreams = 256

// StatsReader is what `stats` calls on its use case, which is bound to the
// repository of the invocation. statsapp.Service implements it.
type StatsReader interface {
	// Stats sums up the repository: disk use, objects, manifest and, per
	// collection, documents and sampled chain depths.
	Stats(ctx context.Context, opts statsapp.Options) (statsapp.Result, error)
}

// newStatsCmd builds `stats`, which sums up the repository
// (statsapp.Service.Stats): disk use, git objects, the manifest, per
// collection its documents and sampled chain depths, and how far main is
// from origin's (writeStatsResult).
//
// Errors: domain.ErrRepoPathRequired, exit 2; the store's errors, exit 1.
// Concurrency: see RootOptions.
//
// Time: O(c) | Space: O(c) for the command, where c is the number of
// collections, plus the reads.
func newStatsCmd(opts *RootOptions) *cobra.Command {
	f := statsapp.Options{SampleStreams: statsSampleStreams}
	cmd := &cobra.Command{
		Use:   "stats",
		Short: "Show repository operational summary",
		Long: `Summarize the repository: disk usage, git objects (loose objects and packs),
the manifest, per collection the number of documents, the time of the last
write and the average and maximum chain depth (sampled over part of the
streams), and how far main is ahead of or behind origin's main.

A deep chain means reads replay many transactions: run "ledgerdb
maintenance snapshot". Many loose objects or packs call for "ledgerdb
maintenance run"; "ledgerdb doctor" checks both.`,
		Args: noArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			result, err := opts.deps.Inspect.StatsService(opts.Config).Stats(cmd.Context(), f)
			if err != nil {
				return err
			}
			return writeStatsResult(cmd, result, opts.JSONOutput)
		},
	}
	cmd.Flags().StringVar(&f.Collection, "collection", "", "Limit collection-level stats to one collection")
	return cmd
}

// statsCollectionOutput is one collection in the JSON of `stats`.
//
// Invariants: converted from statsapp.CollectionStat, whose fields it has in
// their order.
type statsCollectionOutput struct {
	Name           string  `json:"name"`
	DocCount       int     `json:"doc_count"`
	LastTimestamp  int64   `json:"last_timestamp,omitempty"`
	AvgChainDepth  float64 `json:"avg_chain_depth"`
	MaxChainDepth  int     `json:"max_chain_depth"`
	SampledStreams int     `json:"sampled_streams"`
}

// statsCountObjectsOutput is git's object counts in the JSON of `stats`, the
// loose size in bytes and the pack size in KiB, as git reports them.
//
// Invariants: converted from statsapp.CountObjects, whose fields it has in
// their order.
type statsCountObjectsOutput struct {
	LooseObjects int64 `json:"loose_objects"`
	PackCount    int64 `json:"pack_count"`
	SizeBytes    int64 `json:"size_bytes"`
	SizePackKB   int64 `json:"size_pack_kb"`
}

// statsManifestOutput is db.yaml in the JSON of `stats`.
type statsManifestOutput struct {
	Version      int    `json:"version"`
	Name         string `json:"name"`
	StreamLayout string `json:"stream_layout,omitempty"`
	HistoryMode  string `json:"history_mode,omitempty"`
}

// statsOutput is the JSON of `stats`: Head is absent before the first write,
// Manifest when db.yaml does not exist.
//
// Invariants: Collections is never nil, so none prints []; Replication is
// always present (statsapp.Result.HasRemote is always true).
type statsOutput struct {
	Path        string                  `json:"path"`
	Head        string                  `json:"head,omitempty"`
	Manifest    *statsManifestOutput    `json:"manifest,omitempty"`
	DiskBytes   int64                   `json:"disk_bytes"`
	Objects     statsCountObjectsOutput `json:"objects"`
	Collections []statsCollectionOutput `json:"collections"`
	Replication struct {
		HasRemote bool `json:"has_remote"`
		Ahead     int  `json:"ahead"`
		Behind    int  `json:"behind"`
	} `json:"replication"`
}

// toStatsOutput returns the JSON form of result.
//
// Concurrency: pure; safe from any goroutine.
//
// Time: O(c) | Space: O(c), where c is the number of collections.
func toStatsOutput(result statsapp.Result) statsOutput {
	payload := statsOutput{
		Path:        result.RepoPath,
		Head:        result.HeadHash,
		DiskBytes:   result.DiskBytes,
		Objects:     statsCountObjectsOutput(result.CountObjects),
		Collections: make([]statsCollectionOutput, len(result.Collections)),
	}
	if result.HasManifest {
		payload.Manifest = &statsManifestOutput{
			Version:      result.Manifest.Version,
			Name:         result.Manifest.Name,
			StreamLayout: string(result.Manifest.StreamLayout),
			HistoryMode:  string(result.Manifest.HistoryMode),
		}
	}
	for i, col := range result.Collections {
		payload.Collections[i] = statsCollectionOutput(col)
	}
	payload.Replication.HasRemote = result.HasRemote
	payload.Replication.Ahead = result.Ahead
	payload.Replication.Behind = result.Behind
	return payload
}

// writeStatsResult prints the summary on the stdout of cmd: statsOutput with
// asJSON, else four sections, Repo, Storage, Collections (a table) and
// Replication, each a title and its lines indented by two spaces.
//
// Guarantees: the text is buffered, so it reaches the stream in one write
// per 4096 bytes, not one per line, however many collections it lists.
// Errors: the writer's.
// Concurrency: see RootOptions.
//
// Time: O(c) | Space: O(c), where c is the number of collections.
func writeStatsResult(cmd *cobra.Command, result statsapp.Result, asJSON bool) error {
	out := cmd.OutOrStdout()
	if asJSON {
		return writeJSON(out, toStatsOutput(result))
	}
	buffered := bufio.NewWriter(out)
	w := lineWriter{out: buffered, ui: newRenderer(out, false)}
	w.section("Repo", statsRepoRows(w.ui, result))
	w.section("Storage", statsStorageRows(result))
	w.statsCollections(result.Collections)
	// Replication is always printed: the use case counts against origin's
	// main also when there is none (statsapp.Result.HasRemote is always
	// true).
	w.section("Replication", [][2]string{
		{"  Ahead origin/main", strconv.Itoa(result.Ahead)},
		{"  Behind origin/main", strconv.Itoa(result.Behind)},
	})
	// The buffer keeps the first error of the stream, and Flush returns it.
	return buffered.Flush()
}

// section adds a section of a text report: its title in the accent style,
// then its rows (rows).
//
// Time: O(r) | Space: O(1), where r is the length of the rows.
func (w *lineWriter) section(title string, rows [][2]string) {
	w.line(w.ui.accent(title))
	w.rows(rows)
}

// statsRepoRows returns the rows of the Repo section: the path, the
// manifest (its layout, history mode and version, or "(missing)"), and the
// head once the repository has a commit.
//
// Concurrency: pure; safe from any goroutine.
func statsRepoRows(ui renderer, result statsapp.Result) [][2]string {
	rows := make([][2]string, 0, 5)
	rows = append(rows, [2]string{"  Path", result.RepoPath})
	if result.HasManifest {
		rows = append(rows,
			[2]string{"  Layout", string(result.Manifest.StreamLayout)},
			[2]string{"  History", string(result.Manifest.HistoryMode)},
			[2]string{"  Version", strconv.Itoa(result.Manifest.Version)})
	} else {
		rows = append(rows, [2]string{"  Manifest", ui.dim("(missing)")})
	}
	if result.HasHead {
		rows = append(rows, [2]string{"  Head", result.HeadHash})
	}
	return rows
}

// statsStorageRows returns the rows of the Storage section: the size on
// disk, the loose objects, the packs and, when there is one, their size.
//
// Concurrency: pure; safe from any goroutine.
func statsStorageRows(result statsapp.Result) [][2]string {
	rows := make([][2]string, 0, 4)
	rows = append(rows,
		[2]string{"  Size On Disk", humanBytes(result.DiskBytes)},
		[2]string{"  Loose Objects", strconv.FormatInt(result.CountObjects.LooseObjects, 10)},
		[2]string{"  Pack Count", strconv.FormatInt(result.CountObjects.PackCount, 10)})
	if result.CountObjects.SizePackKB > 0 {
		rows = append(rows, [2]string{"  Pack Size", humanBytes(result.CountObjects.SizePackKB * 1024)})
	}
	return rows
}

// statsCollections adds the Collections section: its title, then "(none)"
// or a table with one line per collection under a dimmed header.
//
// Time: O(c) | Space: O(1), where c is the number of collections.
func (w *lineWriter) statsCollections(collections []statsapp.CollectionStat) {
	w.line(w.ui.accent("Collections"))
	if len(collections) == 0 {
		w.line("  " + w.ui.dim("(none)"))
		return
	}
	w.line(w.ui.dim(fmt.Sprintf("  %-24s %-10s %-12s %-12s %s", "Name", "Docs", "Avg Chain", "Max Chain", "Last Tx")))
	for _, col := range collections {
		w.printf("  %-24s %-10d %-12.2f %-12d %s\n",
			col.Name, col.DocCount, col.AvgChainDepth, col.MaxChainDepth, formatTimestamp(col.LastTimestamp))
	}
}

// formatTimestamp returns a time in Unix nanoseconds as UTC to the second
// ("2026-01-02T03:04:05Z"), or "(never)" for zero or less.
//
// Concurrency: pure; safe from any goroutine.
func formatTimestamp(nanos int64) string {
	if nanos <= 0 {
		return "(never)"
	}
	return time.Unix(0, nanos).UTC().Format("2006-01-02T15:04:05Z")
}
