package filesystem

import (
	"context"
	"fmt"
	"os"
)

// SchemaSource implements collection.SchemaSource: it reads a JSON Schema
// file from the local file system.
//
// Concurrency: the zero value is ready to use and holds no state, so one
// value may serve any number of goroutines.
type SchemaSource struct{}

// ReadSchema returns the bytes of the file at path exactly as they are on
// disk: no trimming, no check that they are JSON (the collection use case
// checks them itself, with its own error).
//
// Errors: ctx.Err() as it is when ctx has already ended, before the file is
// opened; "read schema: <cause>" with the error of os.ReadFile wrapped, so
// errors.Is matches fs.ErrNotExist for a missing file and errors.As finds
// the *fs.PathError with the path as given.
// Concurrency: safe from any goroutine.
//
// Time: O(b) | Space: O(b), where b is the size of the file.
func (SchemaSource) ReadSchema(ctx context.Context, path string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read schema: %w", err)
	}
	return data, nil
}
