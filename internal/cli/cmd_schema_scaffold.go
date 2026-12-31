package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	collectionapp "github.com/osvaldoandrade/ledgerdb/internal/app/collection"
	"github.com/spf13/cobra"
)

// newSchemaScaffoldCmd builds `schema scaffold`, which writes a starter JSON
// Schema for a collection (collectionapp.ScaffoldSchema, the use case: the
// name rule and the schema) to schemas/<name>.json, to --output, or to
// stdout with --output -. It touches no repository; with --force it
// replaces the file through Collections.OverwriteFile.
//
// Errors: those of collectionapp.ScaffoldSchema (ErrInvalidScaffoldName,
// wrapped with the name, for a blank or invalid name); those of
// writeScaffoldFile (collectionapp.ErrScaffoldFileExists); the writer's for
// stdout.
// Concurrency: see RootOptions.
//
// Time: O(1) | Space: O(1) to build. RunE: O(n) | O(n), where n is the length
// of the name, plus the file system calls of writeScaffoldFile.
func newSchemaScaffoldCmd(opts *RootOptions) *cobra.Command {
	var f struct {
		output         string
		force, minimal bool
	}
	cmd := &cobra.Command{
		Use:   "scaffold <name>",
		Short: "Emit a starter JSON Schema for a collection",
		Long: `Write a starter JSON Schema for a collection to schemas/<name>.json, to
--output, or to stdout with --output -. The default schema requires id,
created_at and updated_at and allows no other properties than the ones it
lists; --minimal writes only "type": "object". An existing file is kept
unless --force is given. Edit the file, then pass it to "ledgerdb
collection apply --schema".`,
		Args: oneArg,
		RunE: func(cmd *cobra.Command, args []string) error {
			name, body, err := collectionapp.ScaffoldSchema(args[0], f.minimal)
			if err != nil {
				return err
			}
			target := strings.TrimSpace(f.output)
			switch target {
			case "-":
				_, err := io.WriteString(cmd.OutOrStdout(), body)
				return err
			case "":
				target = filepath.Join("schemas", name+".json")
			}
			return writeScaffoldFile(cmd.Context(), opts.deps.Collections, target, body, f.force)
		},
	}
	flags := cmd.Flags()
	flags.StringVarP(&f.output, "output", "o", "", "Output path (use '-' for stdout; default schemas/<name>.json)")
	flags.BoolVar(&f.force, "force", false, "Overwrite existing file")
	flags.BoolVar(&f.minimal, "minimal", false, "Emit a minimal schema (just type: object)")
	return cmd
}

// fileOverwriter is what writeScaffoldFile replaces a file through. The
// Collections family implements it (Collections.OverwriteFile).
type fileOverwriter interface {
	OverwriteFile(ctx context.Context, path string, data []byte) error
}

// writeScaffoldFile writes body to the file at path, creating its missing
// directories (0755) and the file (0644), and replacing an existing file
// only when force is set, through files.
//
// Guarantees: without force the file is created exclusively (O_EXCL), so of
// two scaffolds of one path exactly one writes it and the other is refused:
// the file that exists is never overwritten, whenever it appeared, and
// files is not called. With force the file is replaced as a whole
// (fileOverwriter): a reader, and whoever looks after a crash of the
// command, finds the old schema or the new one, where a write in place left
// a file cut at the point it had reached. As a write in place did, it keeps
// the mode of a file that exists and writes through a symbolic link at the
// path, to the file the link names.
// Errors: collectionapp.ErrScaffoldFileExists, wrapped with the path and the remedy, when
// the file exists without force. Other errors name the failed step and wrap
// the error of the file system.
// Concurrency: no shared state; safe from any goroutine and any process.
// Why the path is still looked at first: the look decides nothing (the
// exclusive creation does), but it reports, before a directory is made, a
// file that is there and a path that cannot be read.
// Why ctx is not consulted here: the file system calls take none, and
// checking it between them would let a cancelled command leave a directory
// without its file.
//
// Time: O(b) | Space: O(b), where b is the size of body.
func writeScaffoldFile(ctx context.Context, files fileOverwriter, path, body string, force bool) error {
	exists := func() error {
		return fmt.Errorf("%w: %s (use --force to overwrite)", collectionapp.ErrScaffoldFileExists, path)
	}
	if !force {
		if _, err := os.Stat(path); err == nil {
			return exists()
		} else if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("stat output: %w", err)
		}
	}
	if dir := filepath.Dir(path); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return fmt.Errorf("create output dir: %w", err)
		}
	}
	if force {
		if err := files.OverwriteFile(ctx, path, []byte(body)); err != nil {
			return fmt.Errorf("write schema: %w", err)
		}
		return nil
	}
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if errors.Is(err, os.ErrExist) {
		// Another scaffold created the file since the look above.
		return exists()
	}
	if err == nil {
		_, err = file.WriteString(body)
		if closeErr := file.Close(); err == nil {
			err = closeErr
		}
	}
	if err != nil {
		return fmt.Errorf("write schema: %w", err)
	}
	return nil
}
