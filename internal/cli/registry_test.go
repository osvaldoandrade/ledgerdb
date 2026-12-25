package cli

import (
	"testing"

	"github.com/spf13/cobra"
)

// The command table of newRootCmd replaced the registry that commands filled
// from init functions; these tests keep pinning what the registry promised.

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
