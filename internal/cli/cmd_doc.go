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
		Args:  cobra.ExactArgs(2),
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
			).WithSchemaValidator(schema.NewDocumentValidator(store))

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
		Args:  cobra.ExactArgs(2),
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
		Args:  cobra.ExactArgs(2),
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
			).WithSchemaValidator(schema.NewDocumentValidator(store))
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
		Args:  cobra.ExactArgs(2),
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
		Args:  cobra.ExactArgs(2),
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
			).WithSchemaValidator(schema.NewDocumentValidator(store))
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
		Args:  cobra.ExactArgs(2),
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
