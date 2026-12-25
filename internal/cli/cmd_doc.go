package cli

import (
	"encoding/json"
	"fmt"

	docapp "github.com/osvaldoandrade/ledgerdb/internal/app/doc"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/canonicaljson"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/hash"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/ident"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/jsonpatch"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/schema"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/txv3"
	"github.com/osvaldoandrade/ledgerdb/internal/platform"
	"github.com/spf13/cobra"
)

func newDocCmd(opts *RootOptions) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "doc",
		Short: "Operate on documents",
		Args:  groupArgs,
		RunE:  runHelp,
	}
	cmd.AddCommand(
		newDocPutCmd(opts),
		newDocGetCmd(opts),
		newDocPatchCmd(opts),
		newDocDeleteCmd(opts),
		newDocRevertCmd(opts),
		newDocLogCmd(opts),
	)
	return cmd
}

func newDocPutCmd(opts *RootOptions) *cobra.Command {
	var payload string
	var payloadFile string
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
			data, err := readJSONInput("payload", payload, payloadFile)
			if err != nil {
				return err
			}

			idGen := ident.NewULIDGenerator()
			store := newGitStore(opts)
			service := docapp.NewPutService(
				store,
				canonicaljson.Canonicalizer{},
				txv3.Encoder{},
				hash.SHA256{},
				platform.RealClock{},
				idGen,
				opts.StreamLayout,
				opts.HistoryMode,
			).WithSchemaValidator(schema.NewDocumentValidator(store, opts.process().schemas))

			return runWithAutoSync(cmd, opts, store, func() error {
				result, err := service.Put(cmd.Context(), opts.RepoPath, args[0], args[1], data)
				if err != nil {
					return err
				}
				return writePutResult(cmd, result, opts.JSONOutput)
			})
		},
	}

	cmd.Flags().StringVar(&payload, "payload", "", "Inline JSON document payload")
	cmd.Flags().StringVar(&payloadFile, "file", "", "Path to JSON document payload")
	return cmd
}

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
			service := docapp.NewGetService(newGitStore(opts), txv3.Decoder{}, hash.SHA256{}, jsonpatch.Patcher{}, opts.StreamLayout)
			result, err := service.Get(cmd.Context(), opts.RepoPath, args[0], args[1])
			if err != nil {
				return err
			}
			return writeGetResult(cmd, result, opts.JSONOutput)
		},
	}
}

func newDocPatchCmd(opts *RootOptions) *cobra.Command {
	var ops string
	var opsFile string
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
			data, err := readJSONInput("ops", ops, opsFile)
			if err != nil {
				return err
			}

			idGen := ident.NewULIDGenerator()
			store := newGitStore(opts)
			service := docapp.NewPatchService(
				store,
				store,
				canonicaljson.Canonicalizer{},
				txv3.Encoder{},
				txv3.Decoder{},
				jsonpatch.Patcher{},
				hash.SHA256{},
				platform.RealClock{},
				idGen,
				opts.StreamLayout,
				opts.HistoryMode,
			).WithSchemaValidator(schema.NewDocumentValidator(store, opts.process().schemas))
			return runWithAutoSync(cmd, opts, store, func() error {
				result, err := service.Patch(cmd.Context(), opts.RepoPath, args[0], args[1], data)
				if err != nil {
					return err
				}
				return writePutResult(cmd, result, opts.JSONOutput)
			})
		},
	}
	cmd.Flags().StringVar(&ops, "ops", "", "Inline JSON Patch operations")
	cmd.Flags().StringVar(&opsFile, "file", "", "Path to JSON Patch operations")
	return cmd
}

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
			idGen := ident.NewULIDGenerator()
			store := newGitStore(opts)
			service := docapp.NewDeleteService(
				store,
				store,
				txv3.Encoder{},
				txv3.Decoder{},
				hash.SHA256{},
				platform.RealClock{},
				idGen,
				opts.StreamLayout,
				opts.HistoryMode,
			)
			return runWithAutoSync(cmd, opts, store, func() error {
				result, err := service.Delete(cmd.Context(), opts.RepoPath, args[0], args[1])
				if err != nil {
					return err
				}
				return writePutResult(cmd, result, opts.JSONOutput)
			})
		},
	}
}

func newDocRevertCmd(opts *RootOptions) *cobra.Command {
	var txID string
	var txHash string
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
			idGen := ident.NewULIDGenerator()
			store := newGitStore(opts)
			service := docapp.NewRevertService(
				store,
				store,
				canonicaljson.Canonicalizer{},
				txv3.Encoder{},
				txv3.Decoder{},
				jsonpatch.Patcher{},
				hash.SHA256{},
				platform.RealClock{},
				idGen,
				opts.StreamLayout,
				opts.HistoryMode,
			).WithSchemaValidator(schema.NewDocumentValidator(store, opts.process().schemas))
			return runWithAutoSync(cmd, opts, store, func() error {
				result, err := service.Revert(cmd.Context(), opts.RepoPath, args[0], args[1], docapp.RevertOptions{
					TxID:   txID,
					TxHash: txHash,
				})
				if err != nil {
					return err
				}
				return writePutResult(cmd, result, opts.JSONOutput)
			})
		},
	}
	cmd.Flags().StringVar(&txID, "tx-id", "", "Target transaction ID from doc log")
	cmd.Flags().StringVar(&txHash, "tx-hash", "", "Target transaction hash from doc log")
	return cmd
}

func newDocLogCmd(opts *RootOptions) *cobra.Command {
	var limit int
	var cursor string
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
			service := docapp.NewLogService(newGitStore(opts), txv3.Decoder{}, hash.SHA256{}, opts.StreamLayout)
			page, err := service.LogPaginated(cmd.Context(), opts.RepoPath, args[0], args[1], docapp.LogOptions{
				Limit:  limit,
				Cursor: cursor,
			})
			if err != nil {
				return err
			}
			return writeLogPage(cmd, page, opts.JSONOutput)
		},
	}
	cmd.Flags().IntVar(&limit, "limit", docapp.DefaultLogPageLimit, "Maximum entries per page")
	cmd.Flags().StringVar(&cursor, "cursor", "", "Opaque cursor returned by a previous page")
	return cmd
}

type putOutput struct {
	Commit string `json:"commit"`
	TxHash string `json:"tx_hash"`
	TxID   string `json:"tx_id"`
}

type getOutput struct {
	Doc    json.RawMessage `json:"doc"`
	TxHash string          `json:"tx_hash,omitempty"`
	TxID   string          `json:"tx_id,omitempty"`
	Op     string          `json:"op,omitempty"`
}

type logOutput struct {
	Entries    []logEntryOutput `json:"entries"`
	NextCursor string           `json:"next_cursor,omitempty"`
}

type logEntryOutput struct {
	TxHash     string `json:"tx_hash"`
	TxID       string `json:"tx_id"`
	ParentHash string `json:"parent_hash,omitempty"`
	Timestamp  int64  `json:"timestamp"`
	Op         string `json:"op"`
}

func writePutResult(cmd *cobra.Command, result docapp.PutResult, asJSON bool) error {
	out := cmd.OutOrStdout()
	if asJSON {
		payload := putOutput{
			Commit: result.CommitHash,
			TxHash: result.TxHash,
			TxID:   result.TxID,
		}
		encoder := json.NewEncoder(out)
		encoder.SetIndent("", "  ")
		return encoder.Encode(payload)
	}

	ui := newRenderer(out, asJSON)
	if err := writeKV(out, ui, "Commit", result.CommitHash); err != nil {
		return err
	}
	if err := writeKV(out, ui, "Tx Hash", result.TxHash); err != nil {
		return err
	}
	if err := writeKV(out, ui, "Tx ID", result.TxID); err != nil {
		return err
	}
	return nil
}

func writeGetResult(cmd *cobra.Command, result docapp.GetResult, asJSON bool) error {
	out := cmd.OutOrStdout()
	if asJSON {
		payload := getOutput{
			Doc:    json.RawMessage(result.Payload),
			TxHash: result.TxHash,
			TxID:   result.TxID,
			Op:     result.Op.String(),
		}
		encoder := json.NewEncoder(out)
		encoder.SetIndent("", "  ")
		return encoder.Encode(payload)
	}

	if _, err := out.Write(result.Payload); err != nil {
		return err
	}
	if len(result.Payload) > 0 && result.Payload[len(result.Payload)-1] != '\n' {
		if _, err := fmt.Fprintln(out); err != nil {
			return err
		}
	}
	return nil
}

func writeLogPage(cmd *cobra.Command, page docapp.LogPage, asJSON bool) error {
	out := cmd.OutOrStdout()
	if asJSON {
		payload := logOutput{
			Entries:    make([]logEntryOutput, 0, len(page.Entries)),
			NextCursor: page.NextCursor,
		}
		for _, entry := range page.Entries {
			payload.Entries = append(payload.Entries, logEntryOutput{
				TxHash:     entry.TxHash,
				TxID:       entry.TxID,
				ParentHash: entry.ParentHash,
				Timestamp:  entry.Timestamp,
				Op:         entry.Op.String(),
			})
		}
		encoder := json.NewEncoder(out)
		encoder.SetIndent("", "  ")
		return encoder.Encode(payload)
	}

	ui := newRenderer(out, asJSON)
	for _, entry := range page.Entries {
		op := colorOp(ui, entry.Op.String())
		if _, err := fmt.Fprintf(out, "%s %s %s %d %s\n", entry.TxHash, entry.TxID, entry.ParentHash, entry.Timestamp, op); err != nil {
			return err
		}
	}
	if page.NextCursor != "" {
		if _, err := fmt.Fprintf(out, "%s %s\n", ui.dim("next-cursor:"), page.NextCursor); err != nil {
			return err
		}
	}
	return nil
}
