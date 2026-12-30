package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/spf13/cobra"
)

// The errors of `schema scaffold` a caller can match with errors.Is. Both
// are validation errors (exit 2, see errorClasses), returned wrapped with
// what was refused; their texts never change.
var (
	// ErrScaffoldFileExists: the target file exists and --force was not
	// given.
	ErrScaffoldFileExists = errors.New("scaffold file already exists")
	// ErrInvalidScaffoldName: the collection name is blank or not one a
	// collection may have (domain.IsValidCollectionName).
	ErrInvalidScaffoldName = errors.New("invalid scaffold collection name")
)

// newSchemaCmd builds `schema`, the group of the commands on JSON Schema
// files.
func newSchemaCmd(*RootOptions) *cobra.Command {
	return groupCmd("schema", "Manage JSON Schema files")
}

// newSchemaScaffoldCmd builds `schema scaffold`, which writes a starter JSON
// Schema for a collection (scaffoldSchema) to schemas/<name>.json, to
// --output, or to stdout with --output -. It touches no repository.
//
// Errors: ErrInvalidScaffoldName, wrapped with the name, for a blank or
// invalid name, exit 2; those of writeScaffoldFile (ErrScaffoldFileExists,
// exit 2); the writer's for stdout.
// Concurrency: see RootOptions.
//
// Time: O(n) | Space: O(n), where n is the length of the name.
func newSchemaScaffoldCmd(_ *RootOptions) *cobra.Command {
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
			name := strings.TrimSpace(args[0])
			if name == "" {
				return fmt.Errorf("%w: name is empty", ErrInvalidScaffoldName)
			}
			if !domain.IsValidCollectionName(name) {
				return fmt.Errorf("%w: %q", ErrInvalidScaffoldName, name)
			}
			body := scaffoldSchema(name, f.minimal)
			target := strings.TrimSpace(f.output)
			switch target {
			case "-":
				_, err := io.WriteString(cmd.OutOrStdout(), body)
				return err
			case "":
				target = filepath.Join("schemas", name+".json")
			}
			return writeScaffoldFile(cmd.Context(), target, body, f.force)
		},
	}
	flags := cmd.Flags()
	flags.StringVarP(&f.output, "output", "o", "", "Output path (use '-' for stdout; default schemas/<name>.json)")
	flags.BoolVar(&f.force, "force", false, "Overwrite existing file")
	flags.BoolVar(&f.minimal, "minimal", false, "Emit a minimal schema (just type: object)")
	return cmd
}

// writeScaffoldFile writes body to the file at path, creating its missing
// directories (0755) and the file (0644), and replacing an existing file
// only when force is set.
//
// Guarantees: without force the file is created exclusively (O_EXCL), so of
// two scaffolds of one path exactly one writes it and the other is refused:
// the file that exists is never overwritten, whenever it appeared.
// Errors: ErrScaffoldFileExists, wrapped with the path and the remedy, when
// the file exists without force; "stat output: <cause>",
// "create output dir: <cause>" and "write schema: <cause>", each with the
// error of the file system wrapped.
// Concurrency: no shared state; safe from any goroutine and any process.
// Why the path is still looked at first: the look decides nothing (the
// exclusive creation does), but it reports what it always reported, before
// a directory is made: a file that is there, and a path that cannot be
// read.
// Why ctx is not consulted: the file system calls take none, and checking it
// between them would let a cancelled command leave a directory without its
// file.
//
// Time: O(b) | Space: O(1), where b is the size of body.
func writeScaffoldFile(_ context.Context, path, body string, force bool) error {
	exists := func() error {
		return fmt.Errorf("%w: %s (use --force to overwrite)", ErrScaffoldFileExists, path)
	}
	flag := os.O_WRONLY | os.O_CREATE | os.O_TRUNC
	if !force {
		flag = os.O_WRONLY | os.O_CREATE | os.O_EXCL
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
	file, err := os.OpenFile(path, flag, 0o644)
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

// scaffoldSchema returns the starter JSON Schema (draft 2020-12) of the
// collection name, indented by two spaces and ending with a newline: with
// minimal only "type": "object", else an object that requires id,
// created_at and updated_at and allows no other properties than the ones it
// lists.
//
// Requires: name is a valid collection name.
// Concurrency: pure; safe from any goroutine.
// Why the name goes through json.Marshal: it lands inside JSON strings, so
// a character JSON reserves would break the document; Marshal of a string
// cannot fail.
//
// Time: O(n) | Space: O(n), where n is the length of name.
func scaffoldSchema(name string, minimal bool) string {
	titleJSON, _ := json.Marshal(name)
	idJSON, _ := json.Marshal("https://ledgerdb.local/schemas/" + name + ".json")

	if minimal {
		return fmt.Sprintf(`{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "$id": %s,
  "title": %s,
  "type": "object"
}
`, idJSON, titleJSON)
	}
	return fmt.Sprintf(`{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "$id": %s,
  "title": %s,
  "type": "object",
  "additionalProperties": false,
  "required": ["id", "created_at", "updated_at"],
  "properties": {
    "id": {
      "type": "string",
      "description": "ULID identifier",
      "pattern": "^[0-9A-HJKMNP-TV-Z]{26}$"
    },
    "created_at": {
      "type": "string",
      "format": "date-time",
      "description": "RFC 3339 creation timestamp"
    },
    "updated_at": {
      "type": "string",
      "format": "date-time",
      "description": "RFC 3339 last-update timestamp"
    },
    "name": {
      "type": "string",
      "description": "Example optional field; replace with your domain fields (string, integer, number, boolean, object, array)."
    }
  }
}
`, idJSON, titleJSON)
}
