package cli

import "github.com/spf13/cobra"

// CommandTree returns a fresh command tree, built as for every CLI invocation,
// without running it. The CLI reference generator (internal/tools/clidoc)
// renders it; the ledgerdb binary itself never calls it.
//
// Flag defaults that come from LEDGERDB_* environment variables reflect the
// environment at the time of the call.
// Guarantees: the tree is built on the zero Deps, which is enough because
// building a tree calls no dependency; running a command of it panics.
func CommandTree() *cobra.Command {
	return newRootCmd(Deps{})
}
