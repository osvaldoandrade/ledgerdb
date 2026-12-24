package cli

import (
	"encoding/json"

	"github.com/osvaldoandrade/ledgerdb/internal/buildinfo"
	"github.com/spf13/cobra"
)

func init() {
	registerCommand("", newVersionCmd)
}

// versionOutput is the JSON shape of `ledgerdb version --json`. Every key is
// always present (empty string when unknown) so callers can
// pin and compare versions without probing for optional fields.
type versionOutput struct {
	Version string `json:"version"`
	Commit  string `json:"commit"`
	Date    string `json:"date"`
}

func newVersionCmd(opts *RootOptions) *cobra.Command {
	return &cobra.Command{
		Use:   "version",
		Short: "Print the CLI version, source commit and build date",
		Long: `Print the version, the source commit and the build date stamped into the
binary. With --json it prints {"version", "commit", "date"}. "ledgerdb
--version" prints the version alone.`,
		Args: cobra.NoArgs,
		// Overriding the root hook keeps `version` independent of --repo:
		// it must work outside a repository and must never fail because a
		// manifest is missing or unreadable (cobra runs only the nearest
		// persistent pre-run hook).
		PersistentPreRunE: func(*cobra.Command, []string) error { return nil },
		RunE: func(cmd *cobra.Command, _ []string) error {
			return writeVersion(cmd, buildinfo.Get(), opts.JSONOutput)
		},
	}
}

func writeVersion(cmd *cobra.Command, info buildinfo.Info, asJSON bool) error {
	out := cmd.OutOrStdout()
	if asJSON {
		encoder := json.NewEncoder(out)
		encoder.SetIndent("", "  ")
		return encoder.Encode(versionOutput{
			Version: info.Version,
			Commit:  info.Commit,
			Date:    info.Date,
		})
	}

	ui := newRenderer(out, asJSON)
	if err := writeKV(out, ui, "Version", info.Version); err != nil {
		return err
	}
	if err := writeKV(out, ui, "Commit", valueOrUnknown(ui, info.Commit)); err != nil {
		return err
	}
	return writeKV(out, ui, "Date", valueOrUnknown(ui, info.Date))
}

func valueOrUnknown(ui renderer, value string) string {
	if value == "" {
		return ui.dim("(unknown)")
	}
	return value
}
