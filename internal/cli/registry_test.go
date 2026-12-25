package cli

import (
	"testing"

	"github.com/spf13/cobra"
)

// The command table of newRootCmd replaced the registry that commands filled
// from init functions; these tests keep pinning what the registry promised,
// now through attachCommands, which builds the tree from the table.

// TestRegisteredCommandsAttachUnderParent checks that a subcommand of the
// table is attached under its parent: maintenance run in the tree of
// newRootCmd, and an entry of a table of the test's own.
func TestRegisteredCommandsAttachUnderParent(t *testing.T) {
	root := newRootCmd(Deps{})
	if found, _, err := root.Find([]string{"maintenance", "run"}); err != nil || found == nil || found.Name() != "run" {
		t.Fatalf("maintenance run, a table entry under maintenance, is not attached: %v", err)
	}

	probe := &cobra.Command{Use: "registry-probe", RunE: func(*cobra.Command, []string) error { return nil }}
	root = &cobra.Command{Use: "ledgerdb"}
	attachCommands(root, &RootOptions{}, []commandEntry{
		{"", newMaintenanceCmd},
		{"maintenance", func(*RootOptions) *cobra.Command { return probe }},
	})
	found, _, err := root.Find([]string{"maintenance", "registry-probe"})
	if err != nil || found != probe {
		t.Fatalf("table entry not attached under its parent: %v", err)
	}
}

// TestRegisteredCommandUnknownParentPanics checks that an entry whose parent
// is not a top-level command panics when the tree is built: a programming
// error every test that builds the tree then catches.
func TestRegisteredCommandUnknownParentPanics(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("expected panic for unknown parent")
		}
	}()
	attachCommands(&cobra.Command{Use: "ledgerdb"}, &RootOptions{}, []commandEntry{
		{"does-not-exist", func(*RootOptions) *cobra.Command { return &cobra.Command{Use: "orphan"} }},
	})
}
