package cli

import (
	collectionapp "github.com/osvaldoandrade/ledgerdb/internal/app/collection"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/filesystem"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/schema"
	"github.com/spf13/cobra"
)

func newCollectionCmd(opts *RootOptions) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "collection",
		Short: "Manage collections and schemas",
		RunE:  runHelp,
	}
	cmd.AddCommand(newCollectionApplyCmd(opts))
	return cmd
}

func newCollectionApplyCmd(opts *RootOptions) *cobra.Command {
	var schemaPath string
	var indexes string
	var enforceSchema bool
	cmd := &cobra.Command{
		Use:   "apply <name>",
		Short: "Create or update a collection schema",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			store := newGitStore(opts)
			service := collectionapp.NewService(store, filesystem.SchemaSource{}, schema.JSONSchemaValidator{})
			parsedIndexes, err := collectionapp.ParseIndexSpecs(indexes)
			if err != nil {
				return err
			}
			return runWithAutoSync(cmd, opts, store, func() error {
				if err := service.Apply(cmd.Context(), opts.RepoPath, args[0], schemaPath, parsedIndexes); err != nil {
					return err
				}
				// Only an explicit flag changes enforcement: callers that
				// re-apply schemas on every session keep the current policy.
				if cmd.Flags().Changed("enforce-schema") {
					return service.SetSchemaEnforcement(cmd.Context(), store, opts.RepoPath, args[0], enforceSchema)
				}
				return nil
			})
		},
	}
	cmd.Flags().StringVar(&schemaPath, "schema", "", "Path to JSON schema")
	cmd.Flags().StringVar(&indexes, "indexes", "", "Index fields: comma-separated names or JSON array of {name,fields[],unique?}")
	cmd.Flags().BoolVar(&enforceSchema, "enforce-schema", false, "Validate every written document against the schema (true/false; unchanged when omitted)")
	if err := cmd.MarkFlagRequired("schema"); err != nil {
		return cmd
	}
	return cmd
}
