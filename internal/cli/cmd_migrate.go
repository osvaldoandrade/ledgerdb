package cli

import (
	"context"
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
// (writeMigrateApplyResult), without any exchange with origin.
//
// Errors: migrateapp.ErrAppliedMissing (db.yaml names a migration without
// its file), ErrTargetNotFound and ErrInvalidMigrationName, before anything
// is applied; the failure of a migration, which names it and keeps the cause
// of its collection apply in the chain, so that the cause classifies it; the
// errors of the automatic fetch and sync.
// Concurrency: see RootOptions.
// Why the flags write into migrateapp.ApplyOptions: they are its fields.
// Why a --target that names no migration is still found after the fetch of
// auto-sync, where `maintenance snapshot` and `collection apply` find the
// mistakes of their arguments before it: the target is checked against the
// migrations on disk and the manifest, which the use case reads once, for
// its plan, when it runs between the fetch and the sync. A check before
// the fetch would read both a second time in every run with a valid
// --target (measured: 65 µs and 50 allocations for five migrations, 135 µs
// and 284 for fifty), and a plan made before the fetch and applied after
// it would stand on a manifest read seconds earlier.
//
// Time: O(1) | Space: O(1) to build. RunE: O(m) | O(m), where m is the number
// of migrations listed, plus the migrations and the sync.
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
		Args:        noArgs,
		Annotations: opts.marks[roleMutating],
		RunE: func(cmd *cobra.Command, _ []string) error {
			service := opts.deps.Collections.MigrateService(opts.Config)
			apply := func() error {
				result, err := service.Apply(cmd.Context(), f)
				if err != nil {
					return err
				}
				return writeMigrateApplyResult(cmd, result, opts.JSONOutput)
			}
			if f.DryRun {
				// A dry run writes nothing, so it has nothing to fetch for
				// and nothing to publish.
				return apply()
			}
			return runWithAutoSync(cmd, opts, apply)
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
// Errors: those of reading the manifest and the migrations directory;
// migrateapp.ErrInvalidMigrationName.
// Concurrency: see RootOptions.
//
// Time: O(1) | Space: O(1) to build. RunE: O(m) | O(m), where m is the number
// of migrations, plus the reads.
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
// Time: O(m) | Space: O(m) with asJSON, O(1) without, where m is the number
// of migrations listed.
func writeMigrateApplyResult(cmd *cobra.Command, result migrateapp.ApplyResult, asJSON bool) error {
	out := cmd.OutOrStdout()
	if asJSON {
		return writeJSON(out, migrateApplyOutput{Applied: orEmpty(result.Applied), Pending: orEmpty(result.Pending), DryRun: result.DryRun})
	}
	w := newLineWriter(out)
	switch {
	case result.DryRun:
		w.printf("%s: %d pending migration(s)\n", w.ui.warn("Dry run"), len(result.Pending))
		w.names("- ", result.Pending)
	case len(result.Applied) == 0:
		w.printf("%s: nothing to apply\n", w.ui.ok("OK"))
	default:
		w.printf("%s: applied %d migration(s)\n", w.ui.ok("OK"), len(result.Applied))
		w.names("- ", result.Applied)
	}
	return w.end()
}

// writeMigrateStatusResult prints the status of the migrations on the stdout
// of cmd: migrateStatusOutput with asJSON, else the count of applied
// migrations and their names, then the count of pending ones and theirs.
//
// Errors: the writer's; no line is written after the first error.
// Concurrency: see RootOptions.
//
// Time: O(m) | Space: O(m) with asJSON, O(1) without, where m is the number
// of migrations.
func writeMigrateStatusResult(cmd *cobra.Command, result migrateapp.StatusResult, asJSON bool) error {
	out := cmd.OutOrStdout()
	if asJSON {
		return writeJSON(out, migrateStatusOutput{Applied: orEmpty(result.Applied), Pending: orEmpty(result.Pending)})
	}
	w := newLineWriter(out)
	w.rows([][2]string{{"Applied", strconv.Itoa(len(result.Applied))}})
	w.names("  + ", result.Applied)
	w.rows([][2]string{{"Pending", strconv.Itoa(len(result.Pending))}})
	w.names("  - ", result.Pending)
	return w.end()
}

// names adds one line per migration name, after prefix.
//
// Time: O(n) | Space: O(1), where n is the total length of the names.
func (w *lineWriter) names(prefix string, names []string) {
	for _, name := range names {
		w.printf("%s%s\n", prefix, name)
	}
}
