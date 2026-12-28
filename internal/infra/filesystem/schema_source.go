package filesystem

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
)

// SchemaSource implements collection.SchemaSource: it reads a JSON Schema
// file from the local file system.
//
// Concurrency: the zero value is ready to use and holds no state, so one
// value may serve any number of goroutines.
type SchemaSource struct{}

// ReadSchema returns the bytes of the file at path exactly as they are on
// disk: no trimming, no check that they are JSON (the collection use case
// checks them itself, with its own error). A path that is not empty is made
// absolute against the working directory of the process and cleaned first
// (filepath.Abs), so a relative path names the file from where the caller
// runs; an absolute, clean path is its own resolution. An empty path is read
// as it is.
//
// Errors, in this order: "resolve schema path: <cause>" when the working
// directory cannot be named, which only a relative path needs; ctx.Err() as
// it is when ctx has already ended, before the file is opened; "read schema:
// <cause>" with the error of os.ReadFile wrapped, so errors.Is matches
// fs.ErrNotExist for a missing file and errors.As finds the *fs.PathError
// with the resolved path.
// Concurrency: safe from any goroutine, as long as the process does not
// change its working directory meanwhile.
// Why the adapter resolves: naming the working directory is I/O, which the
// use cases leave to their ports; the path is resolved before the context
// is checked, the order the collection use case had when it resolved the
// path itself. Why an empty path is not resolved: filepath.Abs("") is the
// working directory, which would report a missing name as a directory.
//
// Time: O(b + n) | Space: O(b + n), where b is the size of the file and n
// the length of the path and of the working directory.
func (SchemaSource) ReadSchema(ctx context.Context, path string) ([]byte, error) {
	if path != "" {
		abs, err := filepath.Abs(path)
		if err != nil {
			return nil, fmt.Errorf("resolve schema path: %w", err)
		}
		path = abs
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read schema: %w", err)
	}
	return data, nil
}
