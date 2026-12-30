package cli

import (
	"context"
	"strings"

	collectionapp "github.com/osvaldoandrade/ledgerdb/internal/app/collection"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/spf13/cobra"
)

// newCollectionCmd builds `collection`, the group of the commands on
// collection definitions.
func newCollectionCmd(*RootOptions) *cobra.Command {
	return groupCmd("collection", "Manage collections and schemas")
}

// CollectionApplier is what `collection apply` calls to store a schema, on a
// use case bound to the repository of the invocation.
// collectionapp.Service implements it.
type CollectionApplier interface {
	// Apply checks schema and stores it, with indexes, as the definition of
	// collection.
	Apply(ctx context.Context, collection string, schema []byte, indexes []domain.IndexSpec) error
}

// SchemaEnforcer is what `collection apply --enforce-schema` calls, on a use
// case bound to the repository of the invocation.
// collectionapp.PolicyService implements it.
type SchemaEnforcer interface {
	// SetSchemaEnforcement makes the writes of collection validate against
	// its schema, or stop validating.
	SetSchemaEnforcement(ctx context.Context, collection string, enforce bool) error
}

// newCollectionApplyCmd builds `collection apply`, which reads the schema
// file of --schema (loadSchema) and stores it with the index specs of the
// collection (collectionapp.Service.Apply) under auto-sync and, only when
// --enforce-schema is given, switches the schema enforcement of its writes
// (collectionapp.PolicyService). It prints nothing.
//
// Errors, the first four before anything is fetched or written: a usage
// error (exit 2) without --schema (requireFlags); --indexes that does not
// parse (collectionapp.ParseIndexSpecs), exit 1 as the characterization
// pins; those of loadSchema: collectionapp.ErrCollectionRequired,
// domain.ErrInvalidCollectionName and collectionapp.ErrSchemaPathRequired,
// then the error of reading the schema file. Then, between the fetch and
// the sync of auto-sync: those of collectionapp.Service.Apply,
// collectionapp.ErrSchemaInvalidJSON among them, and of the enforcement
// switch; and those of the automatic fetch and sync.
// Concurrency: see RootOptions.
// Why only an explicit flag changes enforcement: callers that apply their
// schemas again at every session keep the policy someone else set.
// Why the schema is read before the fetch: what the command can find wrong
// in its arguments and its file without the repository is reported before
// anything is exchanged with origin, and reading the file there costs what
// reading it after the fetch did. The content of the schema is the use
// case's to check, on the bytes it stores; checking it here first would
// parse every schema twice.
//
// Time: O(1) | Space: O(1) to build. RunE: O(x) | O(x), where x is the length
// of --indexes, plus the apply and the sync.
func newCollectionApplyCmd(opts *RootOptions) *cobra.Command {
	var f struct {
		schema, indexes string
		enforce         bool
	}
	cmd := &cobra.Command{
		Use:   "apply <name>",
		Short: "Create or update a collection schema",
		Long: `Create or update a collection. --schema is checked to be a valid JSON Schema
and stored as the collection's schema. --indexes declares the fields the
SQLite sidecar indexes: a comma-separated list of fields, or a JSON array of
{"name", "fields", "unique"} objects for composite and unique indexes. A
unique index does not block indexing: duplicates are recorded in the
sidecar's ledger_index_violations table.

Writes are not validated against the schema unless the collection enforces
it: --enforce-schema=true makes every put, patch and revert validate the
resulting document, --enforce-schema=false stops it, and leaving the flag
out keeps the current setting.

The definition is stored in collections/<name>/ in the repository directory,
outside the git history: backups include it, but clones do not.`,
		Args:        oneArg,
		Annotations: opts.marks[roleMutating],
		PreRunE:     requireFlags,
		RunE: func(cmd *cobra.Command, args []string) error {
			indexes, err := collectionapp.ParseIndexSpecs(f.indexes)
			if err != nil {
				return err
			}
			schema, err := loadSchema(cmd.Context(), args[0], f.schema)
			if err != nil {
				return err
			}
			return runWithAutoSync(cmd, opts, func() error {
				service := opts.deps.Collections.CollectionService(opts.Config)
				if err := service.Apply(cmd.Context(), args[0], schema, indexes); err != nil {
					return err
				}
				if !cmd.Flags().Changed("enforce-schema") {
					return nil
				}
				return opts.deps.Collections.PolicyService(opts.Config).SetSchemaEnforcement(cmd.Context(), args[0], f.enforce)
			})
		},
	}
	cmd.Flags().StringVar(&f.schema, "schema", "", "Path to JSON schema")
	cmd.Flags().StringVar(&f.indexes, "indexes", "", "Index fields: comma-separated names or JSON array of {name,fields[],unique?}")
	cmd.Flags().BoolVar(&f.enforce, "enforce-schema", false, "Validate every written document against the schema (true/false; unchanged when omitted)")
	// It fails only for a flag that does not exist.
	_ = cmd.MarkFlagRequired("schema")
	return cmd
}

// loadSchema is what `collection apply` does before it touches the
// repository or origin: it checks the collection and the schema path and
// reads the schema file (readSchema), whose bytes it returns for the use
// case to check and store.
//
// Errors, in this order (TestApplySchemaArgumentChecks and
// TestApplySchemaReadErrorComesFirst pin it, with the use case after it):
// those of collectionapp.CheckName for the collection (trimmed; required,
// then a valid name); collectionapp.ErrSchemaPathRequired for a blank
// schema path; those of readSchema.
// Concurrency: as readSchema.
// Why the repository path is not checked here: the pre-run refuses a blank
// --repo before any command that loads the manifest runs, so it never
// reaches this command; the use case still checks it, after the read.
//
// Time: O(b + s) | Space: O(b), where b is the size of the schema file and
// s the length of the arguments.
func loadSchema(ctx context.Context, collection, schemaPath string) ([]byte, error) {
	if _, err := collectionapp.CheckName(collection); err != nil {
		return nil, err
	}
	schemaPath = strings.TrimSpace(schemaPath)
	if schemaPath == "" {
		return nil, collectionapp.ErrSchemaPathRequired
	}
	return readSchema(ctx, schemaPath)
}
