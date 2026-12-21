package cli

import (
	"fmt"
	"strings"

	"github.com/spf13/cobra"
)

// commandFactory builds a command bound to the shared root options.
type commandFactory func(opts *RootOptions) *cobra.Command

type registeredCommand struct {
	parent  string
	factory commandFactory
}

var commandRegistry []registeredCommand

// registerCommand adds a command to the CLI tree without editing root.go.
// parent is the space-separated path of the parent command below the root
// ("" for a top-level command, "maintenance" for `ledgerdb maintenance <x>`).
// Call it from an init function in the file that defines the command.
func registerCommand(parent string, factory commandFactory) {
	commandRegistry = append(commandRegistry, registeredCommand{parent: strings.TrimSpace(parent), factory: factory})
}

// attachRegisteredCommands adds every registered command to root. It panics
// when a parent path does not exist, which is a programming error caught by
// the CLI tests.
func attachRegisteredCommands(root *cobra.Command, opts *RootOptions) {
	for _, reg := range commandRegistry {
		parent := root
		if reg.parent != "" {
			found, rest, err := root.Find(strings.Fields(reg.parent))
			if err != nil || found == nil || found == root || len(rest) != 0 {
				panic(fmt.Sprintf("cli: parent command %q not found for registered command", reg.parent))
			}
			parent = found
		}
		parent.AddCommand(reg.factory(opts))
	}
}
