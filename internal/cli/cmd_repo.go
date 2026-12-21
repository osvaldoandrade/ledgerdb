package cli

import (
	"encoding/json"
	"fmt"

	repoapp "github.com/osvaldoandrade/ledgerdb/internal/app/repo"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/platform"
	"github.com/spf13/cobra"
)

func newInitCmd(opts *RootOptions) *cobra.Command {
	var name string
	var layout string
	var historyMode string
	var remote string
	cmd := &cobra.Command{
		Use:   "init",
		Short: "Initialize a LedgerDB repository",
		RunE: func(cmd *cobra.Command, _ []string) error {
			parsedLayout, err := domain.ParseStreamLayout(layout)
			if err != nil {
				return err
			}
			parsedHistory, err := domain.ParseHistoryMode(historyMode)
			if err != nil {
				return err
			}
			service := repoapp.NewInitService(newGitStore(opts), platform.RealClock{})
			return service.Init(cmd.Context(), opts.RepoPath, repoapp.InitOptions{
				Name:         name,
				StreamLayout: parsedLayout,
				HistoryMode:  parsedHistory,
				RemoteURL:    remote,
			})
		},
	}
	cmd.Flags().StringVar(&name, "name", "", "Database name")
	cmd.Flags().StringVar(&layout, "layout", string(domain.DefaultStreamLayout), "Stream layout (flat, sharded)")
	cmd.Flags().StringVar(&historyMode, "history-mode", string(domain.DefaultHistoryMode), "History mode (append, amend)")
	cmd.Flags().StringVar(&remote, "remote", "", "Remote URL to configure as origin")
	return cmd
}

func newCloneCmd(opts *RootOptions) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "clone <url> [path]",
		Short: "Clone a LedgerDB repository",
		Args:  cobra.RangeArgs(1, 2),
		RunE: func(cmd *cobra.Command, args []string) error {
			path := ""
			if len(args) == 2 {
				path = args[1]
			}
			service := repoapp.NewCloneService(newGitStore(opts))
			return service.Clone(cmd.Context(), args[0], path)
		},
	}
	return cmd
}

func newStatusCmd(opts *RootOptions) *cobra.Command {
	return &cobra.Command{
		Use:   "status",
		Short: "Show repository status",
		RunE: func(cmd *cobra.Command, _ []string) error {
			service := repoapp.NewStatusService(newGitStore(opts))
			status, err := service.Status(cmd.Context(), opts.RepoPath)
			if err != nil {
				return err
			}
			return writeStatus(cmd, status, opts.JSONOutput)
		},
	}
}

func newPushCmd(opts *RootOptions) *cobra.Command {
	return &cobra.Command{
		Use:   "push",
		Short: "Push local commits to origin",
		RunE: func(cmd *cobra.Command, _ []string) error {
			store := newGitStore(opts)
			return autoPush(cmd, opts, store)
		},
	}
}

type statusOutput struct {
	Path     string          `json:"path"`
	Bare     bool            `json:"bare"`
	Head     string          `json:"head,omitempty"`
	Manifest *manifestOutput `json:"manifest,omitempty"`
}

type manifestOutput struct {
	Version      int    `json:"version"`
	Name         string `json:"name"`
	StreamLayout string `json:"stream_layout,omitempty"`
	HistoryMode  string `json:"history_mode,omitempty"`
	CreatedAt    string `json:"created_at,omitempty"`
}

func writeStatus(cmd *cobra.Command, status domain.RepoStatus, asJSON bool) error {
	out := cmd.OutOrStdout()
	if asJSON {
		output := statusOutput{
			Path: status.Path,
			Bare: status.IsBare,
		}
		if status.HasHead {
			output.Head = status.HeadHash
		}
		if status.HasManifest {
			manifest := manifestOutput{
				Version:      status.Manifest.Version,
				Name:         status.Manifest.Name,
				StreamLayout: string(status.Manifest.StreamLayout),
				HistoryMode:  string(status.Manifest.HistoryMode),
			}
			if !status.Manifest.CreatedAt.IsZero() {
				manifest.CreatedAt = status.Manifest.CreatedAt.Format("2006-01-02T15:04:05.999999999Z07:00")
			}
			output.Manifest = &manifest
		}

		encoder := json.NewEncoder(out)
		encoder.SetIndent("", "  ")
		return encoder.Encode(output)
	}

	ui := newRenderer(out, asJSON)
	if err := writeKV(out, ui, "Path", status.Path); err != nil {
		return err
	}
	if err := writeKV(out, ui, "Bare", fmt.Sprintf("%t", status.IsBare)); err != nil {
		return err
	}
	if status.HasHead {
		if err := writeKV(out, ui, "Head", status.HeadHash); err != nil {
			return err
		}
	} else {
		if err := writeKV(out, ui, "Head", ui.dim("(none)")); err != nil {
			return err
		}
	}
	if status.HasManifest {
		manifest := fmt.Sprintf("%s (v%d)", status.Manifest.Name, status.Manifest.Version)
		if err := writeKV(out, ui, "Manifest", manifest); err != nil {
			return err
		}
		if !status.Manifest.CreatedAt.IsZero() {
			if err := writeKV(out, ui, "Manifest Created", status.Manifest.CreatedAt.Format("2006-01-02T15:04:05.999999999Z07:00")); err != nil {
				return err
			}
		}
		if status.Manifest.StreamLayout != "" {
			if err := writeKV(out, ui, "Stream Layout", string(status.Manifest.StreamLayout)); err != nil {
				return err
			}
		}
		if status.Manifest.HistoryMode != "" {
			if err := writeKV(out, ui, "History Mode", string(status.Manifest.HistoryMode)); err != nil {
				return err
			}
		}
	} else {
		if err := writeKV(out, ui, "Manifest", ui.dim("(missing)")); err != nil {
			return err
		}
	}
	return nil
}
