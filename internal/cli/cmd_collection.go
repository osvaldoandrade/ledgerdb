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
// file of --schema (applySchema) and stores it with the index specs of the
// collection (collectionapp.Service.Apply) under auto-sync and, only when
// --enforce-schema is given, switches the schema enforcement of its writes
// (collectionapp.PolicyService). It prints nothing.
//
// Errors: --indexes that does not parse (collectionapp.ParseIndexSpecs),
// exit 1 as the characterization pins, before anything is fetched or
// written; a usage error (exit 2) without --schema (requireFlags); those of
// applySchema: collectionapp.ErrCollectionRequired,
// domain.ErrInvalidCollectionName, collectionapp.ErrSchemaPathRequired and
// collectionapp.ErrSchemaInvalidJSON, exit 2, and the error of reading the
// schema file, exit 1; those of the enforcement switch and of the automatic
// fetch and sync.
// Concurrency: see RootOptions.
// Why only an explicit flag changes enforcement: callers that apply their
// schemas again at every session keep the policy someone else set.
//
// Time: O(x) | Space: O(x) for the command, where x is the length of
// --indexes, plus the apply and the sync.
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
			return runWithAutoSync(cmd, opts, func() error {
				service := opts.deps.Collections.CollectionService(opts.Config)
				if err := applySchema(cmd.Context(), service, args[0], f.schema, indexes); err != nil {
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

// applySchema is the apply of `collection apply`: it checks the collection
// and the schema path, reads the schema file (readSchema) and has service
// store it with indexes, in the order the checks have always run: the
// collection (trimmed; required, then a valid name), the schema path
// (trimmed; required), the reading of the file, then the checks of the use
// case on the schema itself.
//
// Errors: those of collectionapp.CheckName;
// collectionapp.ErrSchemaPathRequired; those of readSchema; those of
// service.Apply.
// Concurrency: as service.
// Why the repository path is not checked here: the pre-run refuses a blank
// --repo before any command that loads the manifest runs, so it never
// reaches this command; service.Apply still checks it, after the read.
//
// Time: O(b + s) | Space: O(b), plus the apply, where b is the size of the
// schema file and s the length of the arguments.
func applySchema(ctx context.Context, service CollectionApplier, collection, schemaPath string, indexes []domain.IndexSpec) error {
	if _, err := collectionapp.CheckName(collection); err != nil {
		return err
	}
	schemaPath = strings.TrimSpace(schemaPath)
	if schemaPath == "" {
		return collectionapp.ErrSchemaPathRequired
	}
	schema, err := readSchema(ctx, schemaPath)
	if err != nil {
		return err
	}
	return service.Apply(ctx, collection, schema, indexes)
}
