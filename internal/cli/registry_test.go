package cli

import (
	"testing"

	"github.com/spf13/cobra"
)

func TestRegisteredCommandsAttachUnderParent(t *testing.T) {
	saved := commandRegistry
	t.Cleanup(func() { commandRegistry = saved })

	registerCommand("maintenance", func(*RootOptions) *cobra.Command {
		return &cobra.Command{Use: "registry-probe", RunE: func(*cobra.Command, []string) error { return nil }}
	})
	root := newRootCmd()
	found, _, err := root.Find([]string{"maintenance", "registry-probe"})
	if err != nil || found == nil || found.Name() != "registry-probe" {
		t.Fatalf("registered subcommand not attached: %v", err)
	}
}

func TestRegisteredCommandUnknownParentPanics(t *testing.T) {
	saved := commandRegistry
	t.Cleanup(func() { commandRegistry = saved })

	registerCommand("does-not-exist", func(*RootOptions) *cobra.Command {
		return &cobra.Command{Use: "orphan"}
	})
	defer func() {
		if recover() == nil {
			t.Fatal("expected panic for unknown parent")
		}
	}()
	newRootCmd()
}
