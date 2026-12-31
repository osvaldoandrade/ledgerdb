package cli

import (
	"github.com/osvaldoandrade/ledgerdb/internal/buildinfo"
	"github.com/spf13/cobra"
)

// versionOutput is the JSON shape of `ledgerdb version --json`. Every key is
// always present (empty string when unknown) so callers can pin and compare
// versions without probing for optional fields.
//
// Invariants: converted from buildinfo.Info, whose fields it has in their
// order; unlike Info's tags, none omits an empty value.
type versionOutput struct {
	Version string `json:"version"`
	Commit  string `json:"commit"`
	Date    string `json:"date"`
}

// newVersionCmd builds `version`, which prints the version, source commit
// and build date stamped into the binary (writeVersion).
//
// Errors: the writer's only.
// Concurrency: see RootOptions.
// Why its own pre-run, which does nothing: version must work outside a
// repository and never fail because a manifest is missing or unreadable;
// cobra runs only the nearest persistent pre-run, so the root's is skipped.
//
// Time: O(1) | Space: O(1) to build; see writeVersion and buildinfo.Get to
// run.
func newVersionCmd(opts *RootOptions) *cobra.Command {
	return &cobra.Command{
		Use:   "version",
		Short: "Print the CLI version, source commit and build date",
		Long: `Print the version, the source commit and the build date stamped into the
binary. With --json it prints {"version", "commit", "date"}. "ledgerdb
--version" prints the version alone.`,
		Args:              noArgs,
		PersistentPreRunE: func(*cobra.Command, []string) error { return nil },
		RunE: func(cmd *cobra.Command, _ []string) error {
			return writeVersion(cmd, buildinfo.Get(), opts)
		},
	}
}

// writeVersion prints info on the stdout of cmd: versionOutput with --json,
// else the lines Version, Commit and Date, "(unknown)" for an empty commit
// or date.
//
// Errors: the writer's.
// Concurrency: see RootOptions.
//
// Time: O(v) | Space: O(v), where v is the length of the fields of info,
// plus one stat system call for the text when stdout is a file.
func writeVersion(cmd *cobra.Command, info buildinfo.Info, opts *RootOptions) error {
	out := cmd.OutOrStdout()
	if opts.JSONOutput {
		return writeJSON(out, versionOutput(info))
	}
	ui := newRenderer(out, false, opts.env)
	return writeRows(out, ui, [][2]string{
		{"Version", info.Version},
		{"Commit", valueOrUnknown(ui, info.Commit)},
		{"Date", valueOrUnknown(ui, info.Date)},
	})
}

// valueOrUnknown returns value, or "(unknown)", dimmed, when it is empty.
//
// Concurrency: pure; safe from any goroutine.
func valueOrUnknown(ui renderer, value string) string {
	if value == "" {
		return ui.dim("(unknown)")
	}
	return value
}
