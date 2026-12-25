package cli

import (
	"encoding/json"
	"fmt"

	inspectapp "github.com/osvaldoandrade/ledgerdb/internal/app/inspect"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/hash"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/txv3"
	"github.com/spf13/cobra"
)

func newInspectCmd(opts *RootOptions) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "inspect",
		Short: "Decode internal blobs",
		Args:  groupArgs,
		RunE:  runHelp,
	}
	cmd.AddCommand(newInspectBlobCmd(opts))
	return cmd
}

func newInspectBlobCmd(opts *RootOptions) *cobra.Command {
	return &cobra.Command{
		Use:   "blob <hash>",
		Short: "Decode a transaction blob by git object hash",
		Long: `Decode the TxV3 transaction stored in a git blob, given the blob's object
hash (as "git ls-tree" shows it), and print its fields: tx_hash, tx_id,
timestamp, collection, doc_id, op, parent_hash, schema_version, and the
snapshot or the patch.`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			service := inspectapp.NewService(newGitStore(opts), txv3.Decoder{}, hash.SHA256{})
			result, err := service.InspectBlob(cmd.Context(), opts.RepoPath, args[0])
			if err != nil {
				return err
			}
			return writeInspectResult(cmd, result, opts.JSONOutput)
		},
	}
}

type inspectOutput struct {
	ObjectHash    string          `json:"object_hash"`
	TxHash        string          `json:"tx_hash"`
	TxID          string          `json:"tx_id"`
	Timestamp     int64           `json:"timestamp"`
	Collection    string          `json:"collection"`
	DocID         string          `json:"doc_id"`
	Op            string          `json:"op"`
	ParentHash    string          `json:"parent_hash,omitempty"`
	SchemaVersion string          `json:"schema_version,omitempty"`
	Snapshot      json.RawMessage `json:"snapshot,omitempty"`
	Patch         json.RawMessage `json:"patch,omitempty"`
}

func writeInspectResult(cmd *cobra.Command, result inspectapp.BlobResult, asJSON bool) error {
	out := cmd.OutOrStdout()
	if asJSON {
		payload := inspectOutput{
			ObjectHash:    result.ObjectHash,
			TxHash:        result.TxHash,
			TxID:          result.Tx.TxID,
			Timestamp:     result.Tx.Timestamp,
			Collection:    result.Tx.Collection,
			DocID:         result.Tx.DocID,
			Op:            result.Tx.Op.String(),
			ParentHash:    result.Tx.ParentHash,
			SchemaVersion: result.Tx.SchemaVersion,
			Snapshot:      rawJSON(result.Tx.Snapshot),
			Patch:         rawJSON(result.Tx.Patch),
		}
		encoder := json.NewEncoder(out)
		encoder.SetIndent("", "  ")
		return encoder.Encode(payload)
	}

	ui := newRenderer(out, asJSON)
	if err := writeKV(out, ui, "Object Hash", result.ObjectHash); err != nil {
		return err
	}
	if err := writeKV(out, ui, "Tx Hash", result.TxHash); err != nil {
		return err
	}
	if err := writeKV(out, ui, "Tx ID", result.Tx.TxID); err != nil {
		return err
	}
	if err := writeKV(out, ui, "Timestamp", fmt.Sprintf("%d", result.Tx.Timestamp)); err != nil {
		return err
	}
	if err := writeKV(out, ui, "Collection", result.Tx.Collection); err != nil {
		return err
	}
	if err := writeKV(out, ui, "Doc ID", result.Tx.DocID); err != nil {
		return err
	}
	if err := writeKV(out, ui, "Op", colorOp(ui, result.Tx.Op.String())); err != nil {
		return err
	}
	if result.Tx.ParentHash != "" {
		if err := writeKV(out, ui, "Parent", result.Tx.ParentHash); err != nil {
			return err
		}
	}
	if result.Tx.SchemaVersion != "" {
		if err := writeKV(out, ui, "Schema Version", result.Tx.SchemaVersion); err != nil {
			return err
		}
	}
	if len(result.Tx.Snapshot) > 0 {
		if err := writeKV(out, ui, "Snapshot", string(result.Tx.Snapshot)); err != nil {
			return err
		}
	}
	if len(result.Tx.Patch) > 0 {
		if err := writeKV(out, ui, "Patch", string(result.Tx.Patch)); err != nil {
			return err
		}
	}
	return nil
}
