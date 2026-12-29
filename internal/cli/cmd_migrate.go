package cli

import (
	"context"
	"fmt"
	"io"
	"strconv"

	migrateapp "github.com/osvaldoandrade/ledgerdb/internal/app/migrate"
	"github.com/spf13/cobra"
)

// newMigrateCmd builds `migrate`, the group of the commands on the ordered
// migrations of a repository.
func newMigrateCmd(*RootOptions) *cobra.Command {
	return groupCmd("migrate", "Run ordered schema migrations")
}

// Migrator is what the migrate commands call on their use case, which is
// bound to the repository of the invocation: `migrate apply` calls Apply and
// `migrate status` calls Status. migrateapp.Service implements it.
type Migrator interface {
	// Apply applies the pending migrations in order, up to the target of
	// opts, or only lists them in a dry run.
	Apply(ctx context.Context, opts migrateapp.ApplyOptions) (migrateapp.ApplyResult, error)
	// Status lists the migrations db.yaml records as applied and those on
	// disk it does not name.
	Status(ctx context.Context) (migrateapp.StatusResult, error)
}

// newMigrateApplyCmd builds `migrate apply`, which applies the pending
// migrations in order (migrateapp.Service.Apply) under auto-sync and prints
// what it applied, or with --dry-run what it would apply
// (writeMigrateApplyResult).
//
// Errors: migrateapp.ErrAppliedMissing (db.yaml names a migration without
// its file), ErrTargetNotFound and ErrInvalidMigrationName, exit 2, before
// anything is applied; "apply <name>: <cause>" with the cause of the
// collection apply in its chain, its exit code the cause's; the errors of
// the automatic fetch and sync.
// Concurrency: see RootOptions.
// Why the flags write into migrateapp.ApplyOptions: they are its fields.
//
// Time: O(m) | Space: O(m) for the command, where m is the number of
// migrations listed, plus the migrations and the sync.
func newMigrateApplyCmd(opts *RootOptions) *cobra.Command {
	var f migrateapp.ApplyOptions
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
				result, err := service.Apply(cmd.Context(), f)
				if err != nil {
					return err
				}
				return writeMigrateApplyResult(cmd, result, opts.JSONOutput)
			})
		},
	}
	cmd.Flags().IntVar(&f.Target, "target", 0, "Apply up to this migration number (0 = apply all)")
	cmd.Flags().BoolVar(&f.DryRun, "dry-run", false, "Preview migrations that would be applied")
	return cmd
}

// newMigrateStatusCmd builds `migrate status`, which lists the migrations
// db.yaml records as applied and those still pending
// (migrateapp.Service.Status, writeMigrateStatusResult). It writes nothing.
//
// Errors: those of reading the manifest and the migrations directory, exit
// 1; migrateapp.ErrInvalidMigrationName, exit 2.
// Concurrency: see RootOptions.
//
// Time: O(m) | Space: O(m), where m is the number of migrations, plus the
// reads.
func newMigrateStatusCmd(opts *RootOptions) *cobra.Command {
	return &cobra.Command{
		Use:   "status",
		Short: "Report applied and pending migrations",
		Long: `List the migrations already applied, as recorded in db.yaml, and the ones
in the migrations/ directory that are still pending.`,
		Args: noArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			result, err := opts.deps.Collections.MigrateService(opts.Config).Status(cmd.Context())
			if err != nil {
				return err
			}
			return writeMigrateStatusResult(cmd, result, opts.JSONOutput)
		},
	}
}

// migrateApplyOutput is the JSON of `migrate apply`: the migrations applied
// and, for a dry run, those it would apply.
//
// Invariants: Applied and Pending are never nil, so they print [] when
// empty.
type migrateApplyOutput struct {
	Applied []string `json:"applied"`
	Pending []string `json:"pending"`
	DryRun  bool     `json:"dry_run"`
}

// migrateStatusOutput is the JSON of `migrate status`.
//
// Invariants: Applied and Pending are never nil, so they print [] when
// empty.
type migrateStatusOutput struct {
	Applied []string `json:"applied"`
	Pending []string `json:"pending"`
}

// writeMigrateApplyResult prints the outcome of an apply on the stdout of
// cmd: migrateApplyOutput with asJSON; else, for a dry run, the count and
// names of the pending migrations; otherwise "nothing to apply" or the count
// and names of the migrations applied.
//
// Errors: the writer's; no line is written after the first error.
// Concurrency: see RootOptions.
//
// Time: O(m) | Space: O(1), where m is the number of migrations listed.
func writeMigrateApplyResult(cmd *cobra.Command, result migrateapp.ApplyResult, asJSON bool) error {
	out := cmd.OutOrStdout()
	if asJSON {
		return writeJSON(out, migrateApplyOutput{Applied: orEmpty(result.Applied), Pending: orEmpty(result.Pending), DryRun: result.DryRun})
	}
	ui := newRenderer(out, false)
	if result.DryRun {
		if _, err := fmt.Fprintf(out, "%s: %d pending migration(s)\n", ui.warn("Dry run"), len(result.Pending)); err != nil {
			return err
		}
		return writeNames(out, "- ", result.Pending)
	}
	if len(result.Applied) == 0 {
		_, err := fmt.Fprintf(out, "%s: nothing to apply\n", ui.ok("OK"))
		return err
	}
	if _, err := fmt.Fprintf(out, "%s: applied %d migration(s)\n", ui.ok("OK"), len(result.Applied)); err != nil {
		return err
	}
	return writeNames(out, "- ", result.Applied)
}

// writeMigrateStatusResult prints the status of the migrations on the stdout
// of cmd: migrateStatusOutput with asJSON, else the count of applied
// migrations and their names, then the count of pending ones and theirs.
//
// Errors: the writer's; no line is written after the first error.
// Concurrency: see RootOptions.
//
// Time: O(m) | Space: O(1), where m is the number of migrations.
func writeMigrateStatusResult(cmd *cobra.Command, result migrateapp.StatusResult, asJSON bool) error {
	out := cmd.OutOrStdout()
	if asJSON {
		return writeJSON(out, migrateStatusOutput{Applied: orEmpty(result.Applied), Pending: orEmpty(result.Pending)})
	}
	ui := newRenderer(out, false)
	if err := writeKV(out, ui, "Applied", strconv.Itoa(len(result.Applied))); err != nil {
		return err
	}
	if err := writeNames(out, "  + ", result.Applied); err != nil {
		return err
	}
	if err := writeKV(out, ui, "Pending", strconv.Itoa(len(result.Pending))); err != nil {
		return err
	}
	return writeNames(out, "  - ", result.Pending)
}

// writeNames writes one line per migration name, after prefix.
//
// Errors: the writer's; no line is written after the first error.
// Concurrency: as safe as out.
//
// Time: O(n) | Space: O(1), where n is the total length of the names.
func writeNames(out io.Writer, prefix string, names []string) error {
	for _, name := range names {
		if _, err := fmt.Fprintf(out, "%s%s\n", prefix, name); err != nil {
			return err
		}
	}
	return nil
}
