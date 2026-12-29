package cli

import (
	"context"
	"encoding/json"
	"strconv"

	inspectapp "github.com/osvaldoandrade/ledgerdb/internal/app/inspect"
	"github.com/spf13/cobra"
)

// newInspectCmd builds `inspect`, the group of the commands that decode
// what LedgerDB stores in git.
func newInspectCmd(*RootOptions) *cobra.Command {
	return groupCmd("inspect", "Decode internal blobs")
}

// BlobInspector is what `inspect blob` calls on its use case, which is
// bound to the repository of the invocation. inspectapp.Service implements
// it.
type BlobInspector interface {
	// InspectBlob reads the git blob objectHash names and decodes it as a
	// transaction.
	InspectBlob(ctx context.Context, objectHash string) (inspectapp.BlobResult, error)
}

// newInspectBlobCmd builds `inspect blob`, which decodes the TxV3
// transaction stored in a git blob (inspectapp.Service.InspectBlob) and
// prints its fields (writeInspectResult).
//
// Errors: inspectapp.ErrHashRequired and ErrInvalidHash (not a full SHA-1
// object id), exit 2; inspectapp.ErrBlobNotFound, exit 3; a blob that does
// not decode ("decode tx: ..."), exit 1.
// Concurrency: see RootOptions.
//
// Time: O(b) | Space: O(b), where b is the size of the blob, plus the read.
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
			result, err := opts.deps.Inspect.InspectService(opts.Config).InspectBlob(cmd.Context(), args[0])
			if err != nil {
				return err
			}
			return writeInspectResult(cmd, result, opts.JSONOutput)
		},
	}
}

// inspectOutput is the JSON of `inspect blob`: the object and transaction
// hashes and every field of the transaction, the snapshot and the patch
// embedded as the JSON they hold, each absent when the transaction has none.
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

// writeInspectResult prints a decoded blob on the stdout of cmd:
// inspectOutput with asJSON, else one "key: value" line per field, the
// operation styled (colorOp), and Parent, Schema Version, Snapshot and Patch
// only when the transaction has them.
//
// Errors: the writer's.
// Concurrency: see RootOptions.
//
// Time: O(b) | Space: O(b), where b is the size of the transaction.
func writeInspectResult(cmd *cobra.Command, result inspectapp.BlobResult, asJSON bool) error {
	out := cmd.OutOrStdout()
	tx := result.Tx
	if asJSON {
		return writeJSON(out, inspectOutput{
			ObjectHash:    result.ObjectHash,
			TxHash:        result.TxHash,
			TxID:          tx.TxID,
			Timestamp:     tx.Timestamp,
			Collection:    tx.Collection,
			DocID:         tx.DocID,
			Op:            tx.Op.String(),
			ParentHash:    tx.ParentHash,
			SchemaVersion: tx.SchemaVersion,
			Snapshot:      rawJSON(tx.Snapshot),
			Patch:         rawJSON(tx.Patch),
		})
	}

	ui := newRenderer(out, false)
	rows := make([][2]string, 0, 11)
	rows = append(rows,
		[2]string{"Object Hash", result.ObjectHash},
		[2]string{"Tx Hash", result.TxHash},
		[2]string{"Tx ID", tx.TxID},
		[2]string{"Timestamp", strconv.FormatInt(tx.Timestamp, 10)},
		[2]string{"Collection", tx.Collection},
		[2]string{"Doc ID", tx.DocID},
		[2]string{"Op", colorOp(ui, tx.Op.String())})
	optional := [...][2]string{
		{"Parent", tx.ParentHash},
		{"Schema Version", tx.SchemaVersion},
		{"Snapshot", string(tx.Snapshot)},
		{"Patch", string(tx.Patch)},
	}
	for _, row := range optional {
		if row[1] != "" {
			rows = append(rows, row)
		}
	}
	return writeRows(out, ui, rows)
}

// rawJSON returns data, a JSON value, to embed in the JSON output as it is,
// or nil, which encodes as null, when there is none (a delete carries no
// payload).
//
// Requires: data is empty or valid JSON; encoding/json rejects anything else
// when it encodes the output.
func rawJSON(data []byte) json.RawMessage {
	if len(data) == 0 {
		return nil
	}
	return json.RawMessage(data)
}
