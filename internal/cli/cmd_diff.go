package cli

import (
	"cmp"
	"context"
	"fmt"
	"io"

	statsapp "github.com/osvaldoandrade/ledgerdb/internal/app/stats"
	"github.com/spf13/cobra"
)

// Differ is what `diff` calls on its use case, which is bound to the
// repository of the invocation. statsapp.DiffService implements it.
type Differ interface {
	// Diff compares the documents of the refs refA and refB.
	Diff(ctx context.Context, refA, refB string, opts statsapp.DiffOptions) (statsapp.DiffResult, error)
}

// newDiffCmd builds `diff`, which compares the documents of two refs
// (statsapp.DiffService.Diff) and prints, per collection, what was added,
// changed and removed (writeDiffResult).
//
// Errors: statsapp.ErrRefRequired for a blank ref and
// statsapp.ErrInvalidLimit for a negative --limit, exit 2; a ref that does
// not resolve, exit 1; the other errors of the diff, exit 1.
// Concurrency: see RootOptions.
// Why the flags write into statsapp.DiffOptions: they are its fields.
//
// Time: O(c + e) | Space: O(c + e) for the command, where c is the number of
// collections and e the number of documents listed, plus the diff.
func newDiffCmd(opts *RootOptions) *cobra.Command {
	var f statsapp.DiffOptions
	cmd := &cobra.Command{
		Use:   "diff <refA> <refB>",
		Short: "Compare per-collection document state between two refs",
		Long: `Compare the documents of two refs (commits, branches or tags) and list, per
collection, the documents added, changed and removed from refA to refB. The
state of each document at each ref is folded from the transactions
reachable from it. Counts are always complete; --limit caps the documents
listed per category and collection.`,
		Args: cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			result, err := opts.deps.Inspect.DiffService(opts.Config).Diff(cmd.Context(), args[0], args[1], f)
			if err != nil {
				return err
			}
			return writeDiffResult(cmd, result, opts.JSONOutput)
		},
	}
	cmd.Flags().StringVar(&f.Collection, "collection", "", "Limit results to one collection")
	cmd.Flags().IntVar(&f.Limit, "limit", 50, "Maximum entries per category, per collection (0 = unlimited)")
	return cmd
}

// diffEntryOutput is one document of a diff in its JSON: the newest
// transaction at each ref, absent on the side that lacks the document.
type diffEntryOutput struct {
	DocID    string `json:"doc_id"`
	FromHash string `json:"from_hash,omitempty"`
	ToHash   string `json:"to_hash,omitempty"`
}

// diffCollectionOutput is one collection of a diff in its JSON: the complete
// counts, and the documents listed, at most --limit per kind, a kind absent
// when it lists none.
type diffCollectionOutput struct {
	Collection   string            `json:"collection"`
	AddedCount   int               `json:"added_count"`
	ChangedCount int               `json:"changed_count"`
	RemovedCount int               `json:"removed_count"`
	Added        []diffEntryOutput `json:"added,omitempty"`
	Changed      []diffEntryOutput `json:"changed,omitempty"`
	Removed      []diffEntryOutput `json:"removed,omitempty"`
}

// diffOutput is the JSON of `diff`: the refs as given, the commits they
// resolve to (absent for an empty side), the limit and every collection.
//
// Invariants: Collections is never nil, so no collection prints [].
type diffOutput struct {
	RefA        string                 `json:"ref_a"`
	RefB        string                 `json:"ref_b"`
	HashA       string                 `json:"hash_a,omitempty"`
	HashB       string                 `json:"hash_b,omitempty"`
	Limit       int                    `json:"limit"`
	Collections []diffCollectionOutput `json:"collections"`
}

// writeDiffResult prints a diff on the stdout of cmd: diffOutput with
// asJSON, else the two commits abbreviated (the ref when a side is empty), a
// table of the counts of the collections that changed, "(no changes)"
// without any, and then, per collection, the documents listed of each kind.
//
// Guarantees: the JSON lists every collection of the result, the text only
// those with something added, changed or removed.
// Errors: the writer's; no line is written after the first error.
// Concurrency: see RootOptions.
//
// Time: O(c + e) | Space: O(c + e), where c is the number of collections and
// e the number of documents listed.
func writeDiffResult(cmd *cobra.Command, result statsapp.DiffResult, asJSON bool) error {
	out := cmd.OutOrStdout()
	if asJSON {
		collections := make([]diffCollectionOutput, len(result.Collections))
		for i, col := range result.Collections {
			collections[i] = diffCollectionOutput{
				Collection:   col.Collection,
				AddedCount:   col.AddedTotal,
				ChangedCount: col.ChangedAll,
				RemovedCount: col.RemovedAll,
				Added:        diffEntriesOutput(col.Added),
				Changed:      diffEntriesOutput(col.Changed),
				Removed:      diffEntriesOutput(col.Removed),
			}
		}
		return writeJSON(out, diffOutput{RefA: result.RefA, RefB: result.RefB, HashA: result.HashA, HashB: result.HashB, Limit: result.Limit, Collections: collections})
	}

	ui := newRenderer(out, false)
	if _, err := fmt.Fprintf(out, "%s %s..%s\n", ui.key("Diff"), cmp.Or(shortHash(result.HashA), result.RefA), cmp.Or(shortHash(result.HashB), result.RefB)); err != nil {
		return err
	}
	changed := make([]statsapp.DiffCollectionSummary, 0, len(result.Collections))
	for _, col := range result.Collections {
		if col.AddedTotal+col.ChangedAll+col.RemovedAll > 0 {
			changed = append(changed, col)
		}
	}
	if len(changed) == 0 {
		_, err := fmt.Fprintln(out, ui.dim("  (no changes)"))
		return err
	}
	if _, err := fmt.Fprintln(out, ui.dim(fmt.Sprintf("  %-24s %-8s %-8s %-8s", "Collection", "Added", "Changed", "Removed"))); err != nil {
		return err
	}
	for _, col := range changed {
		if _, err := fmt.Fprintf(out, "  %-24s %-8d %-8d %-8d\n", col.Collection, col.AddedTotal, col.ChangedAll, col.RemovedAll); err != nil {
			return err
		}
	}
	for _, col := range changed {
		if len(col.Added)+len(col.Changed)+len(col.Removed) == 0 {
			continue
		}
		if _, err := fmt.Fprintf(out, "\n%s %s\n", ui.accent("Collection"), col.Collection); err != nil {
			return err
		}
		if err := writeDiffSection(out, ui, "Added", col.Added, col.AddedTotal); err != nil {
			return err
		}
		if err := writeDiffSection(out, ui, "Changed", col.Changed, col.ChangedAll); err != nil {
			return err
		}
		if err := writeDiffSection(out, ui, "Removed", col.Removed, col.RemovedAll); err != nil {
			return err
		}
	}
	return nil
}

// writeDiffSection writes the documents listed of one kind of a collection:
// a line "<label> (<listed>/<total>)", then one "- <doc_id>" line each;
// nothing when none is listed.
//
// Errors: the writer's; no line is written after the first error.
// Concurrency: as safe as out.
//
// Time: O(n) | Space: O(1), where n is len(entries).
func writeDiffSection(out io.Writer, ui renderer, label string, entries []statsapp.DiffEntry, total int) error {
	if len(entries) == 0 {
		return nil
	}
	if _, err := fmt.Fprintln(out, ui.dim(fmt.Sprintf("  %s (%d/%d)", label, len(entries), total))); err != nil {
		return err
	}
	for _, entry := range entries {
		if _, err := fmt.Fprintf(out, "    - %s\n", entry.DocID); err != nil {
			return err
		}
	}
	return nil
}

// diffEntriesOutput returns the JSON form of entries, in order, or nil for
// none, which "omitempty" leaves out.
//
// Concurrency: pure; safe from any goroutine.
//
// Time: O(n) | Space: O(n), where n is len(entries).
func diffEntriesOutput(entries []statsapp.DiffEntry) []diffEntryOutput {
	if len(entries) == 0 {
		return nil
	}
	out := make([]diffEntryOutput, len(entries))
	for i, entry := range entries {
		out[i] = diffEntryOutput{DocID: entry.DocID, FromHash: entry.FromHash, ToHash: entry.ToHash}
	}
	return out
}
