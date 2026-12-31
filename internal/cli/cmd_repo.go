package cli

import (
	"context"
	"fmt"
	"strconv"
	"time"

	repoapp "github.com/osvaldoandrade/ledgerdb/internal/app/repo"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/spf13/cobra"
)

// newInitCmd builds `init`, which creates a bare repository at --repo with
// its db.yaml and, with --remote, its origin (repoapp.InitService.Init). It
// prints nothing.
//
// Errors: a validation error (exit 2) for a --layout or --history-mode that
// does not exist, before anything is created; domain.ErrRepoPathRequired for an
// empty --repo; the store's errors, exit 1 (that of a repository that
// already exists among them, as the characterization pins).
// Concurrency: see RootOptions.
// Why it has a pre-run of its own (bind, without the manifest load): it is
// the command that writes the manifest.
//
// Time: O(1) | Space: O(1) to build. RunE: O(1) | O(1), plus the writes.
func newInitCmd(opts *RootOptions) *cobra.Command {
	var f struct{ name, layout, historyMode, remote string }
	cmd := &cobra.Command{
		Use:   "init",
		Short: "Initialize a LedgerDB repository",
		Long: `Create a bare git repository at --repo and write its manifest, db.yaml.

The layout and the history mode are fixed for the life of the repository:

  --layout sharded       documents/<collection>/<aa>/<bb>/DOC_<hash>: two
                         levels of directories named after the hash (default)
  --layout flat          documents/<collection>/DOC_<hash>
  --history-mode append  every write adds a transaction file and a commit, so
                         the whole history stays readable (default)
  --history-mode amend   every write replaces the document's transaction and
                         makes a commit without parent: only the latest state
                         stays reachable

git does not version db.yaml: a clone recreates it from the documents (see
"ledgerdb clone"). init sets gc.auto=0, so git never starts a gc while
LedgerDB writes; "ledgerdb maintenance run" does that work. With --remote,
origin is configured, and writes then fetch from it and push to it (see
--sync).`,
		Args:              noArgs,
		PersistentPreRunE: opts.bind,
		RunE: func(cmd *cobra.Command, _ []string) error {
			layout, err := domain.ParseStreamLayout(f.layout)
			if err != nil {
				return validationError(err)
			}
			history, err := domain.ParseHistoryMode(f.historyMode)
			if err != nil {
				return validationError(err)
			}
			return opts.deps.Repo.InitService(opts.Config).Init(cmd.Context(), repoapp.InitOptions{
				Name:         f.name,
				StreamLayout: layout,
				HistoryMode:  history,
				RemoteURL:    f.remote,
			})
		},
	}
	flags := cmd.Flags()
	flags.StringVar(&f.name, "name", "", "Database name")
	flags.StringVar(&f.layout, "layout", string(domain.DefaultStreamLayout), "Stream layout (flat, sharded)")
	flags.StringVar(&f.historyMode, "history-mode", string(domain.DefaultHistoryMode), "History mode (append, amend)")
	flags.StringVar(&f.remote, "remote", "", "Remote URL to configure as origin")
	return cmd
}

// newCloneCmd builds `clone`, which clones a repository as a bare one into
// path, by default the last part of the URL, and writes its db.yaml
// (repoapp.CloneService.Clone). It prints nothing.
//
// Errors: repoapp.ErrRepoURLRequired for a blank URL and
// ErrClonePathRequired when no directory follows from it; the cloner's
// errors, among them one wrapping domain.ErrFormatAmbiguous, which asks for
// `repair manifest`, when the documents do not settle the format (the clone
// is kept).
// Concurrency: see RootOptions.
// Why it has a pre-run of its own (configure, which neither resolves --repo
// nor loads a manifest): the repository it creates is at path, not at
// --repo, and does not exist yet.
//
// Time: O(1) | Space: O(1) to build. RunE: O(1) | O(1), plus the clone.
func newCloneCmd(opts *RootOptions) *cobra.Command {
	return &cobra.Command{
		Use:   "clone <url> [path]",
		Short: "Clone a LedgerDB repository",
		Long: `Clone a LedgerDB repository as a bare repository into path, by default a
directory named after the last part of the URL. LedgerDB uses only main: the
clone takes refs/heads/main, or the remote's HEAD when it has no main.

git does not version db.yaml, so clone writes it from the format detected in
the documents, or with the defaults when there are no documents yet. When the
documents do not settle the format, the clone is kept and the command fails,
asking for "ledgerdb repair manifest". Collection definitions (collections/)
are not in git either: apply them again in the clone. The git settings are
the same as after "ledgerdb init". HTTPS remotes take their token from
LEDGERDB_GIT_TOKEN, GITHUB_TOKEN or GH_TOKEN. When the in-process client cannot
authenticate (an SSH remote that needs your SSH configuration, or credentials
only a git credential helper has), clone runs once more with the git command,
which never prompts.`,
		Args:              oneOrTwoArgs,
		PersistentPreRunE: opts.configure,
		RunE: func(cmd *cobra.Command, args []string) error {
			path := ""
			if len(args) == 2 {
				path = args[1]
			}
			return opts.deps.Repo.CloneService(opts.Config).Clone(cmd.Context(), args[0], path)
		},
	}
}

// StatusReader is what `status` reads the repository of the invocation
// through: its store, which the composition root hands over as it is.
type StatusReader interface {
	// LoadStatus returns whether the repository is bare, its HEAD and its
	// manifest, with Path left empty.
	LoadStatus(ctx context.Context) (domain.RepoStatus, error)
}

// newStatusCmd builds `status`, which prints where the repository is,
// whether it is bare, the commit of main and its manifest
// (StatusReader.LoadStatus, writeStatus).
//
// Guarantees: the path printed is the one the pre-run resolved --repo to,
// whatever the store said.
// Errors: those of loading the manifest in the root's pre-run (an empty
// --repo fails there, exit 1, as the characterization pins);
// domain.ErrRepoPathRequired for a blank repository that got past it,
// before the store is asked; the store's, as they are.
// Concurrency: see RootOptions.
// Why no use case: one would check the blank path, forward the read and
// set the path, which is all the command does.
//
// Time: O(p) | Space: O(1) to run, plus the read, where p is the length of
// the path; O(1) | O(1) to build.
func newStatusCmd(opts *RootOptions) *cobra.Command {
	return &cobra.Command{
		Use:   "status",
		Short: "Show repository status",
		Long: `Print the repository path, whether it is bare, the commit main points to,
and the manifest: name, version, layout, history mode and creation time.
There is no head before the first write, and the manifest is reported
missing when db.yaml does not exist.`,
		Args: noArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if err := domain.RequireRepoPath(opts.RepoPath); err != nil {
				return err
			}
			status, err := opts.deps.Repo.StatusReader(opts.Config).LoadStatus(cmd.Context())
			if err != nil {
				return err
			}
			status.Path = opts.RepoPath
			return writeStatus(cmd, status, opts)
		},
	}
}

// newPushCmd builds `push`, which pushes local main to origin as a
// fast-forward behind the spinner (autoPush). It prints nothing.
//
// Errors: domain.ErrSyncConflict when origin's main has moved (`ledgerdb
// sync` integrates both sides); the transport's errors. Without an origin
// there is nothing to do and no error.
// Concurrency: see RootOptions.
//
// Time: O(1) | Space: O(1) to build; see autoPush to run.
func newPushCmd(opts *RootOptions) *cobra.Command {
	return &cobra.Command{
		Use:   "push",
		Short: "Push local commits to origin",
		Long: `Push local main to origin as a fast-forward. Writes push by themselves
unless --sync=false is set; push publishes the commits made that way. A push
never overwrites origin: when origin's main has moved, it fails with a
conflict (exit 4), and "ledgerdb sync" integrates both sides. Without an
origin there is nothing to do.`,
		Args: noArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return autoPush(cmd, opts)
		},
	}
}

// statusOutput is the JSON of `status`: Head is absent before the first
// write, Manifest when db.yaml does not exist.
type statusOutput struct {
	Path     string          `json:"path"`
	Bare     bool            `json:"bare"`
	Head     string          `json:"head,omitempty"`
	Manifest *manifestOutput `json:"manifest,omitempty"`
}

// manifestOutput is db.yaml in the JSON of `status` and of `stats`. Its
// creation time, which only status prints, is RFC 3339 with nanoseconds, in
// the zone it was written in, absent when unknown.
type manifestOutput struct {
	Version      int    `json:"version"`
	Name         string `json:"name"`
	StreamLayout string `json:"stream_layout,omitempty"`
	HistoryMode  string `json:"history_mode,omitempty"`
	CreatedAt    string `json:"created_at,omitempty"`
}

// writeStatus prints status on the stdout of cmd: statusOutput with --json,
// else one "key: value" line per fact, a manifest field only when it is set.
//
// Errors: the writer's.
// Concurrency: see RootOptions.
//
// Time: O(1) | Space: O(1), plus the writes.
func writeStatus(cmd *cobra.Command, status domain.RepoStatus, opts *RootOptions) error {
	out := cmd.OutOrStdout()
	manifest := status.Manifest
	created := ""
	if !manifest.CreatedAt.IsZero() {
		created = manifest.CreatedAt.Format(time.RFC3339Nano)
	}
	if opts.JSONOutput {
		output := statusOutput{Path: status.Path, Bare: status.IsBare}
		if status.HasHead {
			output.Head = status.HeadHash
		}
		if status.HasManifest {
			output.Manifest = &manifestOutput{
				Version:      manifest.Version,
				Name:         manifest.Name,
				StreamLayout: string(manifest.StreamLayout),
				HistoryMode:  string(manifest.HistoryMode),
				CreatedAt:    created,
			}
		}
		return writeJSON(out, output)
	}

	ui := newRenderer(out, false, opts.env)
	head := status.HeadHash
	if !status.HasHead {
		head = ui.dim("(none)")
	}
	rows := make([][2]string, 0, 7)
	rows = append(rows, [2]string{"Path", status.Path}, [2]string{"Bare", strconv.FormatBool(status.IsBare)}, [2]string{"Head", head})
	if !status.HasManifest {
		return writeRows(out, ui, append(rows, [2]string{"Manifest", ui.dim("(missing)")}))
	}
	rows = append(rows, [2]string{"Manifest", fmt.Sprintf("%s (v%d)", manifest.Name, manifest.Version)})
	optional := [...][2]string{
		{"Manifest Created", created},
		{"Stream Layout", string(manifest.StreamLayout)},
		{"History Mode", string(manifest.HistoryMode)},
	}
	for _, row := range optional {
		if row[1] != "" {
			rows = append(rows, row)
		}
	}
	return writeRows(out, ui, rows)
}
