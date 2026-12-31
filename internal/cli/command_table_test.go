package cli

import (
	"testing"

	"github.com/spf13/cobra"
)

// These tests pin what attachCommands does with a flat table whose entries
// name their parent: an entry goes under the parent it names, and a parent
// that is not a top-level command is a programming error that panics. The
// command tree itself is built from the nested table of CommandTree
// (addCommands), not by attachCommands.

// TestCommandTableAttachesUnderParent checks that a subcommand of the
// table is attached under its parent: maintenance run in the tree of
// CommandTree, and an entry of a table of the test's own.
func TestCommandTableAttachesUnderParent(t *testing.T) {
	root := CommandTree(Deps{}, noEnv, false)
	if found, _, err := root.Find([]string{"maintenance", "run"}); err != nil || found == nil || found.Name() != "run" {
		t.Fatalf("maintenance run, a table entry under maintenance, is not attached: %v", err)
	}

	probe := &cobra.Command{Use: "table-probe", RunE: func(*cobra.Command, []string) error { return nil }}
	root = &cobra.Command{Use: "ledgerdb"}
	attachCommands(root, &RootOptions{}, []commandEntry{
		{"", func(*RootOptions) *cobra.Command { return groupCmd("maintenance", "Repository maintenance operations") }},
		{"maintenance", func(*RootOptions) *cobra.Command { return probe }},
	})
	found, _, err := root.Find([]string{"maintenance", "table-probe"})
	if err != nil || found != probe {
		t.Fatalf("table entry not attached under its parent: %v", err)
	}
}

// TestCommandTableUnknownParentPanics checks that attachCommands panics for
// an entry whose parent is not a top-level command of its table: a
// programming error.
func TestCommandTableUnknownParentPanics(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("expected panic for unknown parent")
		}
	}()
	attachCommands(&cobra.Command{Use: "ledgerdb"}, &RootOptions{}, []commandEntry{
		{"does-not-exist", func(*RootOptions) *cobra.Command { return &cobra.Command{Use: "orphan"} }},
	})
}
