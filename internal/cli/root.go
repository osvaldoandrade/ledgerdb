package cli

import (
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"strings"

	"github.com/osvaldoandrade/ledgerdb/internal/buildinfo"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/spf13/cobra"
)

// RootOptions is the state one command tree shares between its commands: the
// global flags, the Config they and the manifest decide, the dependencies of
// the invocation, and the logger its pre-run configured. Every command reads
// it through the pointer its constructor received.
//
// Invariants: newRootCmd makes one per tree and sets deps, which never
// changes; Config is final once the pre-run of the command that runs
// returned; log is nil until a pre-run configured logging.
// Concurrency: a tree runs one command at a time, from one goroutine, which
// owns its options.
type RootOptions struct {
	RepoPath   string // --repo: the repository, "." by default
	JSONOutput bool   // --json: JSON on stdout, and errors as JSON on stderr
	LogLevel   string // --log-level, as given; configure checks it
	LogFormat  string // --log-format, as given; configure checks it
	AutoSync   bool   // --sync: a fetch before every write and a sync after
	// Config holds --sign, --sign-key and --durability, and the stream
	// layout and history mode the pre-run reads from the manifest.
	Config

	deps Deps         // the dependencies of the invocation
	log  *slog.Logger // the logger configure set up
}

// commandEntry is one command of the CLI below the root: the name of its
// parent ("" for the root) and the constructor that builds it on the options
// of its tree.
type commandEntry struct {
	parent string
	build  func(*RootOptions) *cobra.Command
}

// newRootCmd builds the command tree of one invocation on deps: the root
// command with the global flags, whose defaults come from the LEDGERDB_*
// variables, and below it every command of the table. The root's pre-run
// (preRun) configures logging and loads the manifest of --repo into the
// Config of the tree.
//
// Guarantees: building calls no member of deps; every flag error of any
// command is a usage error (exit 2); the environment is read now, so --help
// shows the defaults every command of the tree gets.
// Concurrency: the tree belongs to the goroutine that runs it.
// Why a table: it is the one place that lists the whole CLI. The order of the
// entries is the order cobra adds the commands in, which decides the order
// of "Did you mean this?" suggestions (help lists commands sorted by name).
// Why not a package-level table: it would name the constructors of repl and
// serve, which build trees through this function, which reads the table; Go
// rejects that as an initialization cycle.
//
// Time: O(c) | Space: O(c), where c is the number of commands and flags.
func newRootCmd(deps Deps) *cobra.Command {
	opts := &RootOptions{
		LogLevel:  envDefault("LEDGERDB_LOG_LEVEL", "info"),
		LogFormat: envDefault("LEDGERDB_LOG_FORMAT", "text"),
		AutoSync:  envBoolDefault("LEDGERDB_AUTO_SYNC", true),
		Config: Config{
			SignCommits:  envBoolDefault("LEDGERDB_GIT_SIGN", false),
			SignKey:      envDefault("LEDGERDB_GIT_SIGN_KEY", ""),
			StreamLayout: domain.DefaultStreamLayout,
			HistoryMode:  domain.HistoryModeAppend,
			Durability:   domain.Durability(envDefault("LEDGERDB_DURABILITY", "full")),
		},
		deps: deps,
	}
	cmd := &cobra.Command{
		Use:               "ledgerdb",
		Short:             "LedgerDB CLI",
		Version:           buildinfo.ResolvedVersion(),
		SilenceErrors:     true,
		SilenceUsage:      true,
		PersistentPreRunE: opts.preRun,
	}

	flags := cmd.PersistentFlags()
	flags.StringVar(&opts.RepoPath, "repo", ".", "Path to the repository")
	flags.BoolVar(&opts.JSONOutput, "json", false, "Emit JSON output")
	flags.StringVar(&opts.LogLevel, "log-level", opts.LogLevel, "Log level (debug, info, warn, error)")
	flags.StringVar(&opts.LogFormat, "log-format", opts.LogFormat, "Log format (text, json)")
	flags.BoolVar(&opts.SignCommits, "sign", opts.SignCommits, "Sign git commits (requires gpg/ssh configuration)")
	flags.StringVar(&opts.SignKey, "sign-key", opts.SignKey, "Signing key id for git commit signing")
	flags.BoolVar(&opts.AutoSync, "sync", opts.AutoSync, "Auto-fetch before writes and auto-push after")
	// domain.Durability is a string, so the flag writes it in place.
	flags.StringVar((*string)(&opts.Durability), "durability", string(opts.Durability), "Write durability: full (every acknowledged write survives a power loss), ordered (never corrupts; a power loss may lose the last writes), relaxed (bulk imports)")
	cmd.SetVersionTemplate("{{.Version}}\n")

	attachCommands(cmd, opts, []commandEntry{
		{"", newCloneCmd},
		{"", newInitCmd},
		{"", newStatusCmd},
		{"", newPushCmd},
		{"", newCollectionCmd},
		{"", newSchemaCmd},
		{"", newMigrateCmd},
		{"", newDocCmd},
		{"", newIndexCmd},
		{"", newInspectCmd},
		{"", newMaintenanceCmd},
		{"", newIntegrityCmd},
		{"", newStatsCmd},
		{"", newDiffCmd},
		{"", newBackupCmd},
		{"", newRestoreCmd},
		{"", newTruncateCmd},
		{"", newQueryCmd},
		{"", newReplCmd},
		{"", newDoctorCmd},
		{"", newRepairCmd},
		{"", newServeCmd},
		{"", newSyncCmd},
		{"", newVersionCmd},
		{"collection", newCollectionApplyCmd},
		{"schema", newSchemaScaffoldCmd},
		{"migrate", newMigrateApplyCmd},
		{"migrate", newMigrateStatusCmd},
		{"doc", newDocPutCmd},
		{"doc", newDocGetCmd},
		{"doc", newDocPatchCmd},
		{"doc", newDocDeleteCmd},
		{"doc", newDocRevertCmd},
		{"doc", newDocLogCmd},
		{"index", newIndexSyncCmd},
		{"index", newIndexWatchCmd},
		{"inspect", newInspectBlobCmd},
		{"maintenance", newMaintenanceGCCmd},
		{"maintenance", newMaintenanceSnapshotCmd},
		{"maintenance", newMaintenanceRunCmd},
		{"integrity", newIntegrityVerifyCmd},
		{"backup", newBackupVerifyCmd},
		{"query", newQueryExplainCmd},
		{"repair", newRepairManifestCmd},
	})
	// Flag errors of every subcommand become validation errors (exit 2).
	cmd.SetFlagErrorFunc(markUsageError)
	return cmd
}

// attachCommands builds every command of table on opts and adds it below
// root: under root when its parent is "", else under the top-level command
// of that name.
//
// Requires: the top-level commands come first in table, then the
// subcommands, a run of entries per parent.
// Guarantees: each parent lists its children in table order.
// Errors: none; a parent that is not a top-level command of the table is a
// programming error and panics, which every test that builds the tree
// catches.
// Why runs, subcommands first: cobra grows the list of children of a parent
// with every call, and computes the path of every command it adds, one
// concatenation per level above it; adding a run at once, before its parent
// goes under the root, costs what the commands cost when each group added
// its own.
// Why it never calls Commands: cobra sorts the children of a parent in place
// when they are listed, and the insertion order must survive (newRootCmd).
//
// Time: O(t·g) | Space: O(t), where t is the number of entries and g the
// number of top-level commands, which a parent lookup scans.
func attachCommands(root *cobra.Command, opts *RootOptions, table []commandEntry) {
	built := make([]*cobra.Command, len(table))
	for i, entry := range table {
		built[i] = entry.build(opts)
	}
	top := 0
	for top < len(table) && table[top].parent == "" {
		top++
	}
	for i := top; i < len(table); {
		end := i + 1
		for end < len(table) && table[end].parent == table[i].parent {
			end++
		}
		k := 0
		for k < top && built[k].Name() != table[i].parent {
			k++
		}
		if k == top {
			panic(fmt.Sprintf("cli: parent command %q of a command in the table does not exist", table[i].parent))
		}
		built[k].AddCommand(built[i:end]...)
		i = end
	}
	root.AddCommand(built[:top]...)
}

// preRun is the pre-run of every command that has none of its own (cobra
// runs only the nearest one): configure, then the load of the manifest of
// --repo, whose stream layout and history mode go into the Config of the
// tree, unless the command runs without one (skipsManifest).
//
// Errors: configure's; those of Repository.LoadManifest, as they are (the
// problems of a damaged db.yaml, domain.ErrFormatAmbiguous wrapped).
// Concurrency: see RootOptions.
//
// Time: O(1) | Space: O(1), plus the load of the manifest.
func (o *RootOptions) preRun(cmd *cobra.Command, args []string) error {
	if err := o.configure(cmd, args); err != nil || skipsManifest(cmd) {
		return err
	}
	manifest, err := o.deps.Repo.LoadManifest(cmd.Context(), o.RepoPath)
	if err != nil {
		return err
	}
	o.StreamLayout, o.HistoryMode = manifest.StreamLayout, manifest.HistoryMode
	return nil
}

// configure does what every command does before it runs, whichever pre-run
// it has: a sign key turns signing on, and logging is configured from
// --log-level and --log-format. The commands that must run without the
// manifest (doctor, maintenance run, repair, serve) use it as their own
// pre-run, which cobra runs instead of the root's.
//
// Errors: a usage error for a log level or format that does not exist (see
// configureLogger).
// Concurrency: see RootOptions.
//
// Time: O(1) | Space: O(1).
func (o *RootOptions) configure(cmd *cobra.Command, _ []string) error {
	if strings.TrimSpace(o.SignKey) != "" {
		o.SignCommits = true
	}
	return configureLogger(cmd, o)
}

// envDefault returns the value of the environment variable key, trimmed, or
// fallback when it is unset or blank.
//
// Concurrency: reads the environment of the process; safe from any goroutine.
//
// Time: O(v) | Space: O(1), where v is the length of the value.
func envDefault(key, fallback string) string {
	if value := strings.TrimSpace(os.Getenv(key)); value != "" {
		return value
	}
	return fallback
}

// envBoolDefault returns the boolean the environment variable key holds, as
// strconv.ParseBool reads it after trimming, or fallback when it is unset,
// blank or not a boolean ("off" is not one, and is ignored).
//
// Concurrency: reads the environment of the process; safe from any goroutine.
// Why a blank value never reaches ParseBool: its error is allocated, and
// every tree reads two variables that are usually unset.
//
// Time: O(v) | Space: O(1), where v is the length of the value.
func envBoolDefault(key string, fallback bool) bool {
	if value := envDefault(key, ""); value != "" {
		if parsed, err := strconv.ParseBool(value); err == nil {
			return parsed
		}
	}
	return fallback
}

// skipsManifest reports whether cmd runs without the manifest of --repo:
// it, or the group it belongs to, creates a repository (init, clone,
// restore), touches none (version), or inspects or repairs one whose
// manifest may be damaged (doctor, repair; serve loads the manifest of each
// request instead).
//
// Why by name, with the commands that have a pre-run of their own: version,
// doctor, repair and serve install one, which cobra runs instead of preRun,
// so either mechanism alone keeps them off the manifest.
//
// Time: O(d) | Space: O(1), where d is the depth of cmd below the root.
func skipsManifest(cmd *cobra.Command) bool {
	for c := cmd; c.HasParent(); c = c.Parent() {
		switch c.Name() {
		case "init", "clone", "restore", "version", "doctor", "repair", "serve":
			return true
		}
	}
	return false
}
