package cli

import (
	"os"
	"strconv"
	"strings"

	"github.com/osvaldoandrade/ledgerdb/internal/buildinfo"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/spf13/cobra"
)

type RootOptions struct {
	RepoPath     string
	JSONOutput   bool
	LogLevel     string
	LogFormat    string
	SignCommits  bool
	SignKey      string
	AutoSync     bool
	StreamLayout domain.StreamLayout
	HistoryMode  domain.HistoryMode
	// Durability selects how writes reach stable storage: "full" flushes the
	// device before acknowledging a write; "ordered" never corrupts but a
	// power loss may lose the last writes; "relaxed" only makes the ref
	// update atomic (bulk imports, tests).
	Durability string

	// root is the command tree these options belong to: the context it runs
	// with carries the process of its invocation. proc is that process once
	// a command asked for it (see process).
	root *cobra.Command
	proc *process
}

func newRootCmd() *cobra.Command {
	opts := &RootOptions{
		LogLevel:     envDefault("LEDGERDB_LOG_LEVEL", "info"),
		LogFormat:    envDefault("LEDGERDB_LOG_FORMAT", "text"),
		SignCommits:  envBoolDefault("LEDGERDB_GIT_SIGN", false),
		SignKey:      envDefault("LEDGERDB_GIT_SIGN_KEY", ""),
		AutoSync:     envBoolDefault("LEDGERDB_AUTO_SYNC", true),
		Durability:   envDefault("LEDGERDB_DURABILITY", "full"),
		StreamLayout: domain.DefaultStreamLayout,
		HistoryMode:  domain.HistoryModeAppend,
	}
	cmd := &cobra.Command{
		Use:           "ledgerdb",
		Short:         "LedgerDB CLI",
		Version:       buildinfo.ResolvedVersion(),
		SilenceErrors: true,
		SilenceUsage:  true,
		PersistentPreRunE: func(cmd *cobra.Command, _ []string) error {
			if strings.TrimSpace(opts.SignKey) != "" {
				opts.SignCommits = true
			}
			if err := configureLogger(cmd, opts); err != nil {
				return err
			}
			if skipsManifest(cmd) {
				return nil
			}
			manifest, err := opts.process().git.LoadManifest(opts.RepoPath)
			if err != nil {
				return err
			}
			opts.StreamLayout = manifest.StreamLayout
			opts.HistoryMode = manifest.HistoryMode
			return nil
		},
	}
	opts.root = cmd

	cmd.PersistentFlags().StringVar(&opts.RepoPath, "repo", ".", "Path to the repository")
	cmd.PersistentFlags().BoolVar(&opts.JSONOutput, "json", false, "Emit JSON output")
	cmd.PersistentFlags().StringVar(&opts.LogLevel, "log-level", opts.LogLevel, "Log level (debug, info, warn, error)")
	cmd.PersistentFlags().StringVar(&opts.LogFormat, "log-format", opts.LogFormat, "Log format (text, json)")
	cmd.PersistentFlags().BoolVar(&opts.SignCommits, "sign", opts.SignCommits, "Sign git commits (requires gpg/ssh configuration)")
	cmd.PersistentFlags().StringVar(&opts.SignKey, "sign-key", opts.SignKey, "Signing key id for git commit signing")
	cmd.PersistentFlags().BoolVar(&opts.AutoSync, "sync", opts.AutoSync, "Auto-fetch before writes and auto-push after")
	cmd.PersistentFlags().StringVar(&opts.Durability, "durability", opts.Durability, "Write durability: full (every acknowledged write survives a power loss), ordered (never corrupts; a power loss may lose the last writes), relaxed (bulk imports)")
	cmd.SetVersionTemplate("{{.Version}}\n")

	cmd.AddCommand(
		newCloneCmd(opts),
		newInitCmd(opts),
		newStatusCmd(opts),
		newPushCmd(opts),
		newCollectionCmd(opts),
		newSchemaCmd(opts),
		newMigrateCmd(opts),
		newDocCmd(opts),
		newIndexCmd(opts),
		newInspectCmd(opts),
		newMaintenanceCmd(opts),
		newIntegrityCmd(opts),
		newStatsCmd(opts),
		newDiffCmd(opts),
		newBackupCmd(opts),
		newRestoreCmd(opts),
		newTruncateCmd(opts),
		newQueryCmd(opts),
		newReplCmd(opts),
	)
	attachRegisteredCommands(cmd, opts)
	// Flag errors of every subcommand become validation errors (exit 2).
	cmd.SetFlagErrorFunc(markUsageError)

	return cmd
}

func envDefault(key, fallback string) string {
	if value := strings.TrimSpace(os.Getenv(key)); value != "" {
		return value
	}
	return fallback
}

func envBoolDefault(key string, fallback bool) bool {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return fallback
	}
	parsed, err := strconv.ParseBool(value)
	if err != nil {
		return fallback
	}
	return parsed
}

// skipManifestAnnotation marks commands that must run without loading the
// repository manifest (they create repositories, inspect or repair broken
// ones, or do not touch a repository at all).
const skipManifestAnnotation = "ledgerdb/skip-manifest"

// skipsManifest reports whether cmd (or one of its parents) opts out of the
// manifest load performed by the root PersistentPreRunE.
func skipsManifest(cmd *cobra.Command) bool {
	for c := cmd; c != nil && c.HasParent(); c = c.Parent() {
		switch c.Name() {
		case "init", "clone", "restore", "version", "doctor", "repair", "serve":
			return true
		}
		if c.Annotations[skipManifestAnnotation] == "true" {
			return true
		}
	}
	return false
}
