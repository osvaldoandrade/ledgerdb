package cli

import (
	"fmt"
	"log/slog"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/osvaldoandrade/ledgerdb/internal/buildinfo"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
)

// RootOptions is the state one command tree shares between its commands: the
// global flags, the Config they and the manifest decide, the dependencies
// and the environment of the invocation, and the logger its pre-run
// configured. Every command reads it through the pointer its constructor
// received.
//
// Invariants: commandTree makes one per tree and sets deps, env and process,
// which never change; Config is final once the pre-run of the command that
// runs returned; log is nil until a pre-run configured logging; manifest is
// set by preRun alone, once it loaded the manifest of RepoPath.
// Concurrency: a tree runs one command at a time, from one goroutine, which
// owns its options.
// Why RepoFlag apart from Config.RepoPath: the use cases work on the path
// the pre-run resolved, while what derives from the flag as the user wrote
// it keeps the flag: the advice of a damaged db.yaml, the prompt of the
// REPL, the default sidecar of query explain, and serve, which resolves its
// own.
type RootOptions struct {
	RepoFlag   string // --repo as given: the repository, "." by default
	JSONOutput bool   // --json: JSON on stdout, and errors as JSON on stderr
	LogLevel   string // --log-level, as given; configure checks it
	LogFormat  string // --log-format, as given; configure checks it
	AutoSync   bool   // --sync: a fetch before every write and a sync after
	// Config holds the repository the pre-run resolves from --repo, --sign,
	// --sign-key and --durability, and the stream layout and history mode
	// the pre-run reads from the manifest.
	Config

	deps Deps         // the dependencies of the invocation
	log  *slog.Logger // the logger configure set up
	// env reads a variable of the environment of the invocation
	// (invocation.Env): the defaults of the global flags were read through
	// it, and the colour of every stream is decided through it
	// (colorEnabled).
	env func(string) string
	// process says that the tree is the one of the invocation the process
	// was started for (invocation.Process): its logger becomes the default
	// logger of the process, and the logger of what the process itself
	// logs (Deps.Log).
	process bool
	// manifest says that the pre-run of the command that ran loaded the
	// manifest of RepoPath (preRun), so StreamLayout and HistoryMode are
	// those of that repository and not the defaults. serve reads it after a
	// request: its write-through then needs no load of its own.
	manifest bool
}

// constructor builds one command of the CLI on the options of its tree.
type constructor = func(*RootOptions) *cobra.Command

// subcommands are the constructors of the commands below a command of the
// root, in the order cobra adds them; the first nil ends them.
//
// Why an array, with room for the commands of the largest group (doc), and
// not a slice: the names of a group go from the table of CommandTree into
// its command, on the heap, and a table that pointed to slices would then
// have to allocate each of them for every tree that is built.
type subcommands [6]constructor

// commandNode is one command of the root in the table of CommandTree, and
// the commands below it: either the constructor that builds it, or, for a
// command that only groups others and needs nothing else, its name and the
// line its help shows (groupCmd).
//
// Invariants: the commands below a command have none below them: the CLI is
// at most one group deep.
type commandNode struct {
	build      constructor // nil: a group of use and short
	use, short string
	sub        subcommands
}

// CommandTree is commandTree without the options of the tree: the command
// tree of one invocation on deps, in the environment env reads. The CLI
// reference generator (internal/tools/clidoc) builds one on the zero Deps,
// with the environment whose defaults it documents, and never runs it; the
// ledgerdb binary builds none but through the executor, which keeps the
// options (runInvocation).
//
// Requires, guarantees, concurrency and cost: see commandTree.
func CommandTree(deps Deps, env func(string) string, process bool) *cobra.Command {
	root, _ := commandTree(deps, env, process)
	return root
}

// commandTree builds the command tree of one invocation on deps: the root
// command with the global flags, whose defaults come from the LEDGERDB_*
// variables of env, and below it every command of the table. The root's
// pre-run (preRun) configures logging, resolves --repo and loads its
// manifest into the Config of the tree. env reads a variable of the
// environment of the invocation (invocation.Env), and process says that the
// invocation is the one the process was started for (invocation.Process).
// It returns the root with the options its commands share, which the
// executor reads once the command ran (invocationResult.Options).
//
// The executor builds one per invocation (runInvocation).
//
// Requires: env is not nil.
// Guarantees: building calls no member of deps, so a tree built on the zero
// Deps renders its help, and a command of it that ran would panic; every
// flag error of any command is a usage error (exit 2); the environment is
// read now, so --help shows the defaults every command of the tree gets.
// Concurrency: each call builds a tree of its own, which belongs to the
// goroutine that runs it.
// Why a table: it is the one place that lists the whole CLI, each group
// with its commands below it. The order of the entries of a level is the
// order cobra adds the commands in, which decides the order of "Did you mean
// this?" suggestions (help lists commands sorted by name).
// Why not a package-level table: it would name the constructors of repl and
// serve, which build trees through this function, which reads the table; Go
// rejects that as an initialization cycle.
//
// Time: O(c) | Space: O(c), where c is the number of commands and flags.
func commandTree(deps Deps, env func(string) string, process bool) (*cobra.Command, *RootOptions) {
	opts := &RootOptions{
		LogLevel:  envDefault(env, "LEDGERDB_LOG_LEVEL", "info"),
		LogFormat: envDefault(env, "LEDGERDB_LOG_FORMAT", "text"),
		AutoSync:  envBoolDefault(env, "LEDGERDB_AUTO_SYNC", true),
		Config: Config{
			SignCommits:  envBoolDefault(env, "LEDGERDB_GIT_SIGN", false),
			SignKey:      envDefault(env, "LEDGERDB_GIT_SIGN_KEY", ""),
			StreamLayout: domain.DefaultStreamLayout,
			HistoryMode:  domain.HistoryModeAppend,
			Durability:   domain.Durability(envDefault(env, "LEDGERDB_DURABILITY", "full")),
		},
		deps:    deps,
		env:     env,
		process: process,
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
	flags.StringVar(&opts.RepoFlag, "repo", ".", "Path to the repository")
	flags.BoolVar(&opts.JSONOutput, "json", false, "Emit JSON output")
	flags.StringVar(&opts.LogLevel, "log-level", opts.LogLevel, "Log level (debug, info, warn, error)")
	flags.StringVar(&opts.LogFormat, "log-format", opts.LogFormat, "Log format (text, json)")
	flags.BoolVar(&opts.SignCommits, "sign", opts.SignCommits, "Sign git commits (requires gpg/ssh configuration)")
	flags.StringVar(&opts.SignKey, "sign-key", opts.SignKey, "Signing key id for git commit signing")
	flags.BoolVar(&opts.AutoSync, "sync", opts.AutoSync, "Auto-fetch before writes and auto-push after")
	// domain.Durability is a string, so the flag writes it in place.
	flags.StringVar((*string)(&opts.Durability), "durability", string(opts.Durability), "Write durability: full (every acknowledged write survives a power loss), ordered (never corrupts; a power loss may lose the last writes), relaxed (bulk imports)")
	cmd.SetVersionTemplate("{{.Version}}\n")

	addCommands(cmd, opts, []commandNode{
		{build: newCloneCmd},
		{build: newInitCmd},
		{build: newStatusCmd},
		{build: newPushCmd},
		{use: "collection", short: "Manage collections and schemas", sub: subcommands{newCollectionApplyCmd}},
		{use: "schema", short: "Manage JSON Schema files", sub: subcommands{newSchemaScaffoldCmd}},
		{use: "migrate", short: "Run ordered schema migrations", sub: subcommands{newMigrateApplyCmd, newMigrateStatusCmd}},
		{use: "doc", short: "Operate on documents", sub: subcommands{
			newDocPutCmd, newDocGetCmd, newDocPatchCmd, newDocDeleteCmd, newDocRevertCmd, newDocLogCmd,
		}},
		{use: "index", short: "External index operations", sub: subcommands{newIndexSyncCmd, newIndexWatchCmd}},
		{use: "inspect", short: "Decode internal blobs", sub: subcommands{newInspectBlobCmd}},
		{use: "maintenance", short: "Repository maintenance operations", sub: subcommands{
			newMaintenanceGCCmd, newMaintenanceSnapshotCmd, newMaintenanceRunCmd,
		}},
		{use: "integrity", short: "Verify ledger integrity", sub: subcommands{newIntegrityVerifyCmd}},
		{build: newStatsCmd},
		{build: newDiffCmd},
		{build: newBackupCmd, sub: subcommands{newBackupVerifyCmd}},
		{build: newRestoreCmd},
		{build: newTruncateCmd},
		{use: "query", short: "Query the SQLite sidecar index", sub: subcommands{newQueryExplainCmd}},
		{build: newReplCmd},
		{build: newDoctorCmd},
		{build: newRepairCmd, sub: subcommands{newRepairManifestCmd}},
		{build: newServeCmd},
		{build: newSyncCmd},
		{build: newVersionCmd},
	})
	cmd.SetFlagErrorFunc(markUsageError)
	return cmd, opts
}

// addCommands builds every command of nodes on opts (a group without a
// constructor by groupCmd), with the commands below each one, and adds them
// to root in the order of nodes.
//
// Guarantees: each command lists its children in table order.
// Why a command gets its children before it goes under the root: cobra
// computes the path of every command it adds, one concatenation per level
// above it, so the children of a group cost one each, not two.
// Why it never calls Commands: cobra sorts the children of a parent in place
// when they are listed, and the insertion order must survive (CommandTree).
//
// Time: O(n) | Space: O(n), where n is the number of commands of nodes and
// below, with their flags, which it builds.
func addCommands(root *cobra.Command, opts *RootOptions, nodes []commandNode) {
	for i := range nodes {
		node := &nodes[i]
		var cmd *cobra.Command
		if node.build != nil {
			cmd = node.build(opts)
		} else {
			cmd = groupCmd(node.use, node.short)
		}
		for _, build := range node.sub {
			if build == nil {
				break
			}
			cmd.AddCommand(build(opts))
		}
		root.AddCommand(cmd)
	}
}

// commandEntry is one command of the flat table attachCommands reads: the
// name of its parent ("" for the root) and the constructor that builds it.
// Like attachCommands, it serves the tests of the table only.
type commandEntry struct {
	parent string
	build  func(*RootOptions) *cobra.Command
}

// attachCommands builds every command of table on opts and adds it below
// root: under root when its parent is "", else under the top-level command
// of that name. Only tests call it: TestCommandTableAttachesUnderParent and
// TestCommandTableUnknownParentPanics pin what it does with a parent given
// by name. CommandTree builds the command tree from a nested table
// (addCommands), where a command cannot name a parent that does not exist.
//
// Requires: the top-level commands come first in table, then the
// subcommands, a run of entries per parent.
// Guarantees: each parent lists its children in table order.
// Errors: none; a parent that is not a top-level command of the table is a
// programming error and panics.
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

// passedOn returns the global flags the invocation of cmd set itself, each
// as one argument "--<name>=<value>", in the order of their names: what
// serve hands to every request and the REPL to every line, which run as
// invocations of their own and would otherwise start from the defaults.
//
// Guarantees: a flag left at its default is not listed, so the tree of the
// request or line reads it from the environment as this one did; the value
// is the one the flag holds, as flag parsing printed it back.
// Concurrency: see RootOptions.
// Why every flag is visited and asked whether it changed: cobra parses the
// arguments on the flag set of the command that runs, which shares the
// flags of the root but keeps its own record of the ones that were set.
//
// Time: O(f) | Space: O(f), where f is the number of global flags.
func passedOn(cmd *cobra.Command) []string {
	var flags []string
	cmd.Root().PersistentFlags().VisitAll(func(f *pflag.Flag) {
		if f.Changed {
			flags = append(flags, "--"+f.Name+"="+f.Value.String())
		}
	})
	return flags
}

// preRun is the pre-run of every command that has none of its own (cobra
// runs only the nearest one): bind, then the load of the manifest of the
// repository, whose stream layout and history mode go into the Config of
// the tree. What a command works on decides its pre-run:
//
//	preRun     every command not named below: the repository of --repo and
//	           its manifest
//	bind       init, doctor, maintenance run and the repair group: the
//	           repository of --repo without its manifest, which init writes
//	           and the others must handle damaged or missing
//	configure  clone and restore, which create a repository at a path of
//	           their own, and serve, which resolves its --repo once
//	           (newServer) while each request resolves its own in the
//	           pre-run of its tree
//	logging    backup verify, which needs no repository
//	its own    version, which needs neither
//
// Errors: bind's; those of Repository.LoadManifest, as they are (the
// problems of a damaged db.yaml, whose advice quotes --repo as given,
// domain.ErrFormatAmbiguous wrapped).
// Concurrency: see RootOptions.
//
// Time: O(n) | Space: O(n), plus the load of the manifest, with n as in
// bind.
func (o *RootOptions) preRun(cmd *cobra.Command, args []string) error {
	if err := o.bind(cmd, args); err != nil {
		return err
	}
	manifest, err := o.deps.Repo.LoadManifest(cmd.Context(), o.Config, o.RepoFlag)
	if err != nil {
		return err
	}
	o.StreamLayout, o.HistoryMode, o.manifest = manifest.StreamLayout, manifest.HistoryMode, true
	return nil
}

// bind is configure, then the resolution of --repo into Config.RepoPath
// (resolveRepoPath): the one resolution of the tree, whose result every use
// case and adapter of the command works on as it is. It is the pre-run of
// the commands that work on the repository without its manifest, and the
// first step of preRun (see preRun for which command has which).
//
// Errors: configure's, before --repo is looked at; resolveRepoPath's.
// Concurrency: see RootOptions.
//
// Time: O(n) | Space: O(n), where n is the length of --repo, plus that of
// the working directory for a relative path, which costs one getcwd.
func (o *RootOptions) bind(cmd *cobra.Command, args []string) error {
	if err := o.configure(cmd, args); err != nil {
		return err
	}
	var err error
	o.RepoPath, err = resolveRepoPath(o.RepoFlag)
	return err
}

// configure does what every command does before it runs, whichever pre-run
// it has: a sign key turns signing on, and logging is configured (logging).
// It is the first step of bind, and the whole pre-run of clone, restore and
// serve, which do not work on the repository of --repo (see preRun).
//
// Why each command declares its pre-run, next to its definition: what a
// command works on is a property of the command, and a central list of
// names would have to be kept in step with the tree.
//
// Errors: logging's.
// Concurrency: see RootOptions.
func (o *RootOptions) configure(cmd *cobra.Command, args []string) error {
	if strings.TrimSpace(o.SignKey) != "" {
		o.SignCommits = true
	}
	return o.logging(cmd, args)
}

// logging sets up logging from --log-level (debug, info, warn or warning,
// error) and --log-format (text, json), each read in any case and without
// the white space around it, a blank one as its default (info, text), on
// the stderr of cmd, and keeps the logger in the options for the commands
// that log (serve). In the tree of the invocation of the process it also
// hands the logger to the process (Deps.Log), which logs through it what no
// command reports (a merge of packs that failed), and installs it as the
// default logger of the process, once: the standard log package then
// writes through it, and net/http (the metrics endpoint of index watch) and
// golang.org/x/crypto/ssh log there. It is the last step of configure, and
// the whole pre-run of backup verify, which works on no repository.
//
// Guarantees: the records of the logger carry the keys time, level and msg
// first, then their attributes, without the source location. The tree of a
// request of serve or of a line of the REPL never replaces the logger of
// the process it runs in; its logger writes to the stderr of that request
// or line.
// Errors: `invalid log level "<value>"`, then `invalid log format
// "<value>"`, each quoting the value trimmed and in lower case, as a
// validation error (exit 2), like any flag value a command refuses; the
// level is checked first.
// Concurrency: see RootOptions; the default logger is the process's, and
// only the one invocation of the process writes it.
// Why the default logger is still installed: programs that embed the CLI,
// and the libraries above, find their logger there.
//
// Time: O(n) | Space: O(n), where n is the length of the two values.
func (o *RootOptions) logging(cmd *cobra.Command, _ []string) error {
	options := &slog.HandlerOptions{}
	switch level := strings.TrimSpace(strings.ToLower(o.LogLevel)); level {
	case "", "info":
		options.Level = slog.LevelInfo
	case "debug":
		options.Level = slog.LevelDebug
	case "warn", "warning":
		options.Level = slog.LevelWarn
	case "error":
		options.Level = slog.LevelError
	default:
		return validationError(fmt.Errorf("invalid log level %q", level))
	}
	var handler slog.Handler
	switch format := strings.TrimSpace(strings.ToLower(o.LogFormat)); format {
	case "", "text":
		handler = slog.NewTextHandler(cmd.ErrOrStderr(), options)
	case "json":
		handler = slog.NewJSONHandler(cmd.ErrOrStderr(), options)
	default:
		return validationError(fmt.Errorf("invalid log format %q", format))
	}
	o.log = slog.New(handler)
	if o.process {
		slog.SetDefault(o.log)
		o.deps.Log.SetLogger(o.log)
	}
	return nil
}

// resolveRepoPath returns the repository path the commands of a tree work
// on, from flag, --repo as given: trimmed of surrounding white space
// (Unicode spaces included) and made absolute against the working directory
// of the process, with "." and "..", doubled and trailing separators
// resolved as text. A blank flag comes back as it is.
//
// Guarantees: nothing is expanded ("~" and "$HOME" are plain names), the
// path need not exist, and a symbolic link is kept, not resolved: the result
// is used as text further on (the git adapter keys its repository handles
// and its locks on it), so two spellings of one path reach it as one string.
// Errors: the failure to name the working directory, wrapped, which only a
// relative path needs; the path is then "". The error names the failed
// step.
// Concurrency: safe from any goroutine, as long as the process does not
// change its working directory meanwhile.
// Why a blank flag is not resolved: filepath.Abs("") is the working
// directory, and a blank --repo must fail as the characterization of the
// CLI pins it: the use case bound to it returns domain.ErrRepoPathRequired
// (init, exit 2), and the load of the manifest fails on the empty path
// (status, exit 1).
// Why no context: the only I/O is naming the working directory for a
// relative path, a short local system call that a context could not
// interrupt.
//
// Time: O(n) | Space: O(n), where n is len(flag) plus the length of the
// working directory.
func resolveRepoPath(flag string) (string, error) {
	repoPath := strings.TrimSpace(flag)
	if repoPath == "" {
		return flag, nil
	}
	repoPath, err := filepath.Abs(repoPath)
	if err != nil {
		return "", fmt.Errorf("resolve repo path: %w", err)
	}
	return repoPath, nil
}

// envDefault returns the value of the variable key of env, trimmed, or
// fallback when it is unset or blank.
//
// Concurrency: as safe as env; the environment of a process is safe to read
// from any goroutine.
//
// Time: O(v) | Space: O(1), where v is the length of the value.
func envDefault(env func(string) string, key, fallback string) string {
	if value := strings.TrimSpace(env(key)); value != "" {
		return value
	}
	return fallback
}

// envBoolDefault returns the boolean the variable key of env holds, as
// strconv.ParseBool reads it after trimming, or fallback when it is unset,
// blank or not a boolean ("off" is not one, and is ignored).
//
// Concurrency: as envDefault.
// Why a blank value never reaches ParseBool: its error is allocated, and
// every tree reads two variables that are usually unset.
//
// Time: O(v) | Space: O(1), where v is the length of the value.
func envBoolDefault(env func(string) string, key string, fallback bool) bool {
	if value := envDefault(env, key, ""); value != "" {
		if parsed, err := strconv.ParseBool(value); err == nil {
			return parsed
		}
	}
	return fallback
}
