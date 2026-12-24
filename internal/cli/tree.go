package cli

import "github.com/spf13/cobra"

// CommandTree returns a fresh command tree, built as for every CLI invocation,
// without running it. The CLI reference generator (internal/tools/clidoc)
// renders it; the ledgerdb binary itself never calls it.
//
// Flag defaults that come from LEDGERDB_* environment variables reflect the
// environment at the time of the call.
func CommandTree() *cobra.Command {
	return newRootCmd()
}
