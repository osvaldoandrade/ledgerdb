package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	docapp "github.com/osvaldoandrade/ledgerdb/internal/app/doc"
	"github.com/spf13/cobra"
)

// newDocCmd builds `doc`, the group of the commands on one document.
func newDocCmd(*RootOptions) *cobra.Command {
	return groupCmd("doc", "Operate on documents")
}

// The doc commands each call one method of a use case bound to the
// repository of the invocation, with its stream layout and, for the writes,
// its history mode. The use cases of docapp implement these interfaces; a
// test of a command passes a fake.

// DocPutter is what `doc put` calls: docapp.PutService.
type DocPutter interface {
	// Put writes payload as the whole document docID of collection, as a
	// new transaction of its stream.
	Put(ctx context.Context, collection, docID string, payload []byte) (chain.PutResult, error)
}

// newDocPutCmd builds `doc put`, which writes the whole document from
// --payload or --file as a new transaction of its stream, under auto-sync,
// and prints the commit (writePutResult).
//
// Errors: a usage error (exit 2) for both or neither of --payload and
// --file; the error of reading --file (exit 1); those of
// docapp.PutService.Put: the validation sentinels of the collection, the id
// and the payload (docapp.ErrInvalidJSON, docapp.ErrSchemaViolation), exit 2,
// and domain.ErrHeadChanged (another writer moved the document first) or
// domain.ErrRefChanged (main kept moving under the compare-and-swap), exit 4
// and retryable; those of the automatic fetch and sync (runWithAutoSync).
// Concurrency: see RootOptions.
//
// Time: O(d) | Space: O(d) for the command, where d is the size of the
// document, plus the write and the sync.
func newDocPutCmd(opts *RootOptions) *cobra.Command {
	var f struct{ payload, file string }
	cmd := &cobra.Command{
		Use:   "put <collection> <doc_id>",
		Short: "Write a document snapshot",
		Long: `Write the whole document, from --payload (inline JSON) or --file.

The JSON is canonicalized (members sorted as in RFC 8785, numbers kept as
written) and stored as a TxV3 transaction whose parent is the document's
previous transaction. The commit moves main with a compare-and-swap: when
another writer moved main first, the write is retried with backoff, and the
command exits 4 (retryable) if it keeps losing. A collection that enforces
its schema rejects a document that does not validate (exit 2).

By default the write fetches origin first and syncs afterwards (see --sync).
With --json it prints {"commit", "tx_hash", "tx_id"}.`,
		Args: cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			data, err := readJSONInput("payload", f.payload, f.file)
			if err != nil {
				return err
			}
			service := opts.deps.Docs.PutService(opts.Config)
			return runWithAutoSync(cmd, opts, func() error {
				result, err := service.Put(cmd.Context(), args[0], args[1], data)
				if err != nil {
					return err
				}
				return writePutResult(cmd, result, opts.JSONOutput)
			})
		},
	}
	cmd.Flags().StringVar(&f.payload, "payload", "", "Inline JSON document payload")
	cmd.Flags().StringVar(&f.file, "file", "", "Path to JSON document payload")
	return cmd
}

// DocGetter is what `doc get` calls: docapp.GetService.
type DocGetter interface {
	// Get returns the current version of the document docID of collection.
	Get(ctx context.Context, collection, docID string) (docapp.GetResult, error)
}

// newDocGetCmd builds `doc get`, which prints the current version of a
// document (writeGetResult).
//
// Errors: domain.ErrDocNotFound and docapp.ErrDocDeleted, exit 3; the
// validation sentinels of the collection and the id, exit 2; the other
// errors of docapp.GetService.Get, exit 1.
// Concurrency: see RootOptions.
//
// Time: O(s) | Space: O(s) for the command, where s is the size of the
// document, plus the read.
func newDocGetCmd(opts *RootOptions) *cobra.Command {
	return &cobra.Command{
		Use:   "get <collection> <doc_id>",
		Short: "Read a document state",
		Long: `Print the current version of a document, as canonical JSON. It is read
from the state/ tree, or rebuilt from the transaction stream when the
document has no state entry. A deleted or unknown document exits 3 (not
found). With --json it prints {"doc", "tx_hash", "tx_id", "op"}.`,
		Args: cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			result, err := opts.deps.Docs.GetService(opts.Config).Get(cmd.Context(), args[0], args[1])
			if err != nil {
				return err
			}
			return writeGetResult(cmd, result, opts.JSONOutput)
		},
	}
}

// DocPatcher is what `doc patch` calls: docapp.PatchService.
type DocPatcher interface {
	// Patch applies the JSON Patch patch to the document docID of
	// collection, as a new transaction of its stream.
	Patch(ctx context.Context, collection, docID string, patch []byte) (chain.PutResult, error)
}

// newDocPatchCmd builds `doc patch`, which applies a JSON Patch from --ops
// or --file to the current document as a new transaction, under auto-sync,
// and prints the commit (writePutResult).
//
// Errors: a usage error (exit 2) for both or neither of --ops and --file;
// the error of reading --file (exit 1); those of
// docapp.PatchService.Patch: domain.ErrDocNotFound and docapp.ErrDocDeleted,
// exit 3, before anything about the patch; docapp.ErrInvalidJSON,
// docapp.ErrInvalidPatch and docapp.ErrSchemaViolation, exit 2;
// domain.ErrHeadChanged or domain.ErrRefChanged, exit 4 and retryable;
// those of the automatic fetch and sync.
// Concurrency: see RootOptions.
//
// Time: O(p) | Space: O(p) for the command, where p is the size of the
// patch, plus the write and the sync.
func newDocPatchCmd(opts *RootOptions) *cobra.Command {
	var f struct{ ops, file string }
	cmd := &cobra.Command{
		Use:   "patch <collection> <doc_id>",
		Short: "Apply a JSON Patch delta",
		Long: `Apply a JSON Patch (RFC 6902), from --ops (inline JSON array) or --file, to
the current document. The patch is stored as a transaction linked to the
previous one, and the state/ tree receives the patched document, so reads
do not replay it. A collection that enforces its schema rejects a result
that does not validate (exit 2).

By default the write fetches origin first and syncs afterwards (see --sync).
With --json it prints {"commit", "tx_hash", "tx_id"}.`,
		Args: cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			data, err := readJSONInput("ops", f.ops, f.file)
			if err != nil {
				return err
			}
			service := opts.deps.Docs.PatchService(opts.Config)
			return runWithAutoSync(cmd, opts, func() error {
				result, err := service.Patch(cmd.Context(), args[0], args[1], data)
				if err != nil {
					return err
				}
				return writePutResult(cmd, result, opts.JSONOutput)
			})
		},
	}
	cmd.Flags().StringVar(&f.ops, "ops", "", "Inline JSON Patch operations")
	cmd.Flags().StringVar(&f.file, "file", "", "Path to JSON Patch operations")
	return cmd
}

// DocDeleter is what `doc delete` calls: docapp.DeleteService.
type DocDeleter interface {
	// Delete writes a tombstone for the document docID of collection.
	Delete(ctx context.Context, collection, docID string) (chain.PutResult, error)
}

// newDocDeleteCmd builds `doc delete`, which writes a tombstone transaction
// for a document, under auto-sync, and prints the commit (writePutResult).
//
// Errors: those of docapp.DeleteService.Delete: domain.ErrDocNotFound and
// docapp.ErrDocDeleted (already deleted), exit 3; the validation sentinels
// of the collection and the id, exit 2; domain.ErrHeadChanged or
// domain.ErrRefChanged, exit 4 and retryable; those of the automatic fetch
// and sync.
// Concurrency: see RootOptions.
//
// Time: O(1) | Space: O(1) for the command, plus the write and the sync.
func newDocDeleteCmd(opts *RootOptions) *cobra.Command {
	return &cobra.Command{
		Use:   "delete <collection> <doc_id>",
		Short: "Delete a document (tombstone)",
		Long: `Delete a document by writing a tombstone transaction. Nothing is erased:
"ledgerdb doc log" still lists every revision, and "ledgerdb doc revert"
can bring the document back. "ledgerdb doc get" then exits 3 (not found).

By default the write fetches origin first and syncs afterwards (see --sync).
With --json it prints {"commit", "tx_hash", "tx_id"}.`,
		Args: cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			service := opts.deps.Docs.DeleteService(opts.Config)
			return runWithAutoSync(cmd, opts, func() error {
				result, err := service.Delete(cmd.Context(), args[0], args[1])
				if err != nil {
					return err
				}
				return writePutResult(cmd, result, opts.JSONOutput)
			})
		},
	}
}

// DocReverter is what `doc revert` calls: docapp.RevertService.
type DocReverter interface {
	// Revert writes the document docID of collection again as it was at the
	// transaction opts names.
	Revert(ctx context.Context, collection, docID string, opts docapp.RevertOptions) (chain.PutResult, error)
}

// newDocRevertCmd builds `doc revert`, which writes the document as of the
// transaction --tx-id or --tx-hash names, under auto-sync, and prints the
// commit (writePutResult).
//
// Errors: those of docapp.RevertService.Revert: docapp.ErrTxReferenceRequired
// and docapp.ErrTxReferenceAmbiguous (neither or both flags, or a tx id two
// transactions carry), exit 2; domain.ErrDocNotFound, docapp.ErrTxNotFound
// and docapp.ErrDocDeleted (a deleted document reverted to a tombstone),
// exit 3; domain.ErrHeadChanged or domain.ErrRefChanged, exit 4 and
// retryable; those of the automatic fetch and sync.
// Concurrency: see RootOptions.
// Why the flags write into docapp.RevertOptions: they are its fields, so
// the command hands the options over as the flags left them.
//
// Time: O(1) | Space: O(1) for the command, plus the revert and the sync.
func newDocRevertCmd(opts *RootOptions) *cobra.Command {
	var f docapp.RevertOptions
	cmd := &cobra.Command{
		Use:   "revert <collection> <doc_id>",
		Short: "Revert a document to a previous transaction",
		Long: `Write a new revision whose content is the document as of an earlier
transaction, named by --tx-id or --tx-hash (see "ledgerdb doc log").
History is never rewritten: reverting to a tombstone deletes the document
again, and reverting to any other transaction writes it in full.

By default the write fetches origin first and syncs afterwards (see --sync).
With --json it prints {"commit", "tx_hash", "tx_id"}.`,
		Args: cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			service := opts.deps.Docs.RevertService(opts.Config)
			return runWithAutoSync(cmd, opts, func() error {
				result, err := service.Revert(cmd.Context(), args[0], args[1], f)
				if err != nil {
					return err
				}
				return writePutResult(cmd, result, opts.JSONOutput)
			})
		},
	}
	cmd.Flags().StringVar(&f.TxID, "tx-id", "", "Target transaction ID from doc log")
	cmd.Flags().StringVar(&f.TxHash, "tx-hash", "", "Target transaction hash from doc log")
	return cmd
}

// DocLogger is what `doc log` calls: docapp.LogService.
type DocLogger interface {
	// LogPaginated returns one page of the history of the document docID of
	// collection, newest first, and the cursor of the next page.
	LogPaginated(ctx context.Context, collection, docID string, opts docapp.LogOptions) (docapp.LogPage, error)
}

// newDocLogCmd builds `doc log`, which prints one page of the transactions
// of a document, newest first (writeLogPage).
//
// Errors: domain.ErrDocNotFound, exit 3; the validation sentinels of the
// collection and the id, exit 2; a --cursor that is not one
// (docapp.ErrInvalidCursor) exits 1, as the characterization pins; the other
// errors of docapp.LogService.LogPaginated, exit 1.
// Concurrency: see RootOptions.
// Why the flags write into docapp.LogOptions: as in newDocRevertCmd; a
// --limit of zero or less asks for the default page size.
//
// Time: O(e) | Space: O(e) for the command, where e is the number of entries
// of the page, plus the read.
func newDocLogCmd(opts *RootOptions) *cobra.Command {
	var f docapp.LogOptions
	cmd := &cobra.Command{
		Use:   "log <collection> <doc_id>",
		Short: "Show document history",
		Long: `List the transactions of a document, newest first, with the tx_hash, tx_id,
parent_hash, timestamp (Unix nanoseconds) and op of each. A page holds at
most --limit entries; when the history goes on, the output carries a
next_cursor to pass as --cursor for the next page. With --json it prints
{"entries": [...], "next_cursor"}.`,
		Args: cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			page, err := opts.deps.Docs.LogService(opts.Config).LogPaginated(cmd.Context(), args[0], args[1], f)
			if err != nil {
				return err
			}
			return writeLogPage(cmd, page, opts.JSONOutput)
		},
	}
	cmd.Flags().IntVar(&f.Limit, "limit", docapp.DefaultLogPageLimit, "Maximum entries per page")
	cmd.Flags().StringVar(&f.Cursor, "cursor", "", "Opaque cursor returned by a previous page")
	return cmd
}

// putOutput is the JSON of every write of a document (put, patch, delete,
// revert): the commit that moved main and the transaction it added.
type putOutput struct {
	Commit string `json:"commit"`
	TxHash string `json:"tx_hash"`
	TxID   string `json:"tx_id"`
}

// getOutput is the JSON of `doc get`: the document as stored, canonical JSON
// embedded as it is, and the transaction it comes from.
type getOutput struct {
	Doc    json.RawMessage `json:"doc"`
	TxHash string          `json:"tx_hash,omitempty"`
	TxID   string          `json:"tx_id,omitempty"`
	Op     string          `json:"op,omitempty"`
}

// logOutput is the JSON of `doc log`: one page of entries, newest first, and
// the cursor of the next page, absent on the last one.
//
// Invariants: Entries is never nil, so an empty page prints [].
type logOutput struct {
	Entries    []logEntryOutput `json:"entries"`
	NextCursor string           `json:"next_cursor,omitempty"`
}

// logEntryOutput is one transaction in the JSON of `doc log`; ParentHash is
// absent for the first transaction of a stream and in amend mode.
type logEntryOutput struct {
	TxHash     string `json:"tx_hash"`
	TxID       string `json:"tx_id"`
	ParentHash string `json:"parent_hash,omitempty"`
	Timestamp  int64  `json:"timestamp"`
	Op         string `json:"op"`
}

// writePutResult prints the outcome of a write of a document on the stdout
// of cmd: putOutput with asJSON, else the lines Commit, Tx Hash and Tx ID.
//
// Errors: the writer's.
// Concurrency: see RootOptions.
//
// Time: O(1) | Space: O(1).
func writePutResult(cmd *cobra.Command, result chain.PutResult, asJSON bool) error {
	out := cmd.OutOrStdout()
	if asJSON {
		return writeJSON(out, putOutput{Commit: result.CommitHash, TxHash: result.TxHash, TxID: result.TxID})
	}
	return writeRows(out, newRenderer(out, false), [][2]string{
		{"Commit", result.CommitHash},
		{"Tx Hash", result.TxHash},
		{"Tx ID", result.TxID},
	})
}

// writeGetResult prints a document on the stdout of cmd: getOutput with
// asJSON, else the document as stored, with a newline after it unless it
// ends with one (canonical JSON does not) or is empty.
//
// Errors: the writer's.
// Concurrency: see RootOptions.
// Why the bytes are written as they are: they are canonical JSON already,
// so the text output costs no encoding.
//
// Time: O(s) | Space: O(s) with asJSON, O(1) without, where s is the size of
// the document.
func writeGetResult(cmd *cobra.Command, result docapp.GetResult, asJSON bool) error {
	out := cmd.OutOrStdout()
	if asJSON {
		return writeJSON(out, getOutput{Doc: json.RawMessage(result.Payload), TxHash: result.TxHash, TxID: result.TxID, Op: result.Op.String()})
	}
	doc := result.Payload
	if _, err := out.Write(doc); err != nil {
		return err
	}
	if len(doc) == 0 || doc[len(doc)-1] == '\n' {
		return nil
	}
	_, err := fmt.Fprintln(out)
	return err
}

// writeLogPage prints a page of `doc log` on the stdout of cmd: logOutput
// with asJSON, else one line per entry, "<tx_hash> <tx_id> <parent_hash>
// <timestamp> <op>" with the operation styled (colorOp), and a last line
// "next-cursor: <cursor>" when the history goes on.
//
// Errors: the writer's; no line is written after the first error.
// Concurrency: see RootOptions.
//
// Time: O(e) | Space: O(e) with asJSON, O(1) without, where e is the number
// of entries.
func writeLogPage(cmd *cobra.Command, page docapp.LogPage, asJSON bool) error {
	out := cmd.OutOrStdout()
	if asJSON {
		entries := make([]logEntryOutput, len(page.Entries))
		for i, entry := range page.Entries {
			entries[i] = logEntryOutput{TxHash: entry.TxHash, TxID: entry.TxID, ParentHash: entry.ParentHash, Timestamp: entry.Timestamp, Op: entry.Op.String()}
		}
		return writeJSON(out, logOutput{Entries: entries, NextCursor: page.NextCursor})
	}
	ui := newRenderer(out, false)
	for _, entry := range page.Entries {
		if _, err := fmt.Fprintf(out, "%s %s %s %d %s\n", entry.TxHash, entry.TxID, entry.ParentHash, entry.Timestamp, colorOp(ui, entry.Op.String())); err != nil {
			return err
		}
	}
	if page.NextCursor == "" {
		return nil
	}
	_, err := fmt.Fprintf(out, "%s %s\n", ui.dim("next-cursor:"), page.NextCursor)
	return err
}

// readJSONInput returns the JSON input of a command, given inline (--payload,
// --ops: label names the flag) or in --file. Both values are trimmed first,
// and a blank one counts as not given.
//
// Guarantees: the input is returned as given, unparsed; the use case checks
// that it is JSON.
// Errors: a usage error (exit 2), like a missing required flag, when both or
// neither are given; "read <label> file: " with the cause when --file cannot
// be read.
// Why no context: the read of a local file cannot be cancelled (the os
// package takes no context), so one would change nothing.
//
// Time: O(f) | Space: O(f), where f is the size of the input.
func readJSONInput(label, inline, filePath string) ([]byte, error) {
	inline = strings.TrimSpace(inline)
	filePath = strings.TrimSpace(filePath)
	if inline != "" && filePath != "" {
		return nil, usageError{err: fmt.Errorf("use either --%s or --file, not both", label)}
	}
	if inline == "" && filePath == "" {
		return nil, usageError{err: fmt.Errorf("%s is required (use --%s or --file)", label, label)}
	}
	if inline != "" {
		return []byte(inline), nil
	}
	data, err := os.ReadFile(filePath)
	if err != nil {
		return nil, fmt.Errorf("read %s file: %w", label, err)
	}
	return data, nil
}
