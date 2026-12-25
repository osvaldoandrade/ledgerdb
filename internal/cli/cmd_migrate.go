package cli

import (
	"encoding/json"
	"fmt"

	migrateapp "github.com/osvaldoandrade/ledgerdb/internal/app/migrate"
	"github.com/spf13/cobra"
)

func newMigrateCmd(*RootOptions) *cobra.Command {
	return &cobra.Command{
		Use:   "migrate",
		Short: "Run ordered schema migrations",
		Args:  groupArgs,
		RunE:  runHelp,
	}
}

func newMigrateApplyCmd(opts *RootOptions) *cobra.Command {
	var target int
	var dryRun bool
	cmd := &cobra.Command{
		Use:   "apply",
		Short: "Apply pending migrations in order",
		Long: `Apply, in order, the migrations in the repository's migrations/ directory
that the manifest does not list as applied. Each migration is a file named
NNNN_slug.json holding {"collection", "schema", "indexes"}, and applying it
is a "ledgerdb collection apply" of that collection. The names of applied
migrations are recorded in db.yaml (applied_migrations). --target stops
after the migration with that number, and --dry-run only lists what would
run.`,
		Args: noArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			service := opts.deps.Collections.MigrateService(opts.Config)
			return runWithAutoSync(cmd, opts, func() error {
				result, err := service.Apply(cmd.Context(), opts.RepoPath, migrateapp.ApplyOptions{
					Target: target,
					DryRun: dryRun,
				})
				if err != nil {
					return err
				}
				return writeMigrateApplyResult(cmd, result, opts.JSONOutput)
			})
		},
	}
	cmd.Flags().IntVar(&target, "target", 0, "Apply up to this migration number (0 = apply all)")
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "Preview migrations that would be applied")
	return cmd
}

func newMigrateStatusCmd(opts *RootOptions) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "status",
		Short: "Report applied and pending migrations",
		Long: `List the migrations already applied, as recorded in db.yaml, and the ones
in the migrations/ directory that are still pending.`,
		Args: noArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			result, err := opts.deps.Collections.MigrateService(opts.Config).Status(cmd.Context(), opts.RepoPath)
			if err != nil {
				return err
			}
			return writeMigrateStatusResult(cmd, result, opts.JSONOutput)
		},
	}
	return cmd
}

type migrateApplyOutput struct {
	Applied []string `json:"applied"`
	Pending []string `json:"pending"`
	DryRun  bool     `json:"dry_run"`
}

type migrateStatusOutput struct {
	Applied []string `json:"applied"`
	Pending []string `json:"pending"`
}

func writeMigrateApplyResult(cmd *cobra.Command, result migrateapp.ApplyResult, asJSON bool) error {
	out := cmd.OutOrStdout()
	if asJSON {
		payload := migrateApplyOutput{
			Applied: result.Applied,
			Pending: result.Pending,
			DryRun:  result.DryRun,
		}
		if payload.Applied == nil {
			payload.Applied = []string{}
		}
		if payload.Pending == nil {
			payload.Pending = []string{}
		}
		encoder := json.NewEncoder(out)
		encoder.SetIndent("", "  ")
		return encoder.Encode(payload)
	}

	ui := newRenderer(out, asJSON)
	if result.DryRun {
		if _, err := fmt.Fprintf(out, "%s: %d pending migration(s)\n", ui.warn("Dry run"), len(result.Pending)); err != nil {
			return err
		}
		for _, name := range result.Pending {
			if _, err := fmt.Fprintf(out, "- %s\n", name); err != nil {
				return err
			}
		}
		return nil
	}

	if len(result.Applied) == 0 {
		_, err := fmt.Fprintf(out, "%s: nothing to apply\n", ui.ok("OK"))
		return err
	}
	if _, err := fmt.Fprintf(out, "%s: applied %d migration(s)\n", ui.ok("OK"), len(result.Applied)); err != nil {
		return err
	}
	for _, name := range result.Applied {
		if _, err := fmt.Fprintf(out, "- %s\n", name); err != nil {
			return err
		}
	}
	return nil
}

func writeMigrateStatusResult(cmd *cobra.Command, result migrateapp.StatusResult, asJSON bool) error {
	out := cmd.OutOrStdout()
	if asJSON {
		payload := migrateStatusOutput{
			Applied: result.Applied,
			Pending: result.Pending,
		}
		if payload.Applied == nil {
			payload.Applied = []string{}
		}
		if payload.Pending == nil {
			payload.Pending = []string{}
		}
		encoder := json.NewEncoder(out)
		encoder.SetIndent("", "  ")
		return encoder.Encode(payload)
	}

	ui := newRenderer(out, asJSON)
	if err := writeKV(out, ui, "Applied", fmt.Sprintf("%d", len(result.Applied))); err != nil {
		return err
	}
	for _, name := range result.Applied {
		if _, err := fmt.Fprintf(out, "  + %s\n", name); err != nil {
			return err
		}
	}
	if err := writeKV(out, ui, "Pending", fmt.Sprintf("%d", len(result.Pending))); err != nil {
		return err
	}
	for _, name := range result.Pending {
		if _, err := fmt.Fprintf(out, "  - %s\n", name); err != nil {
			return err
		}
	}
	return nil
}
