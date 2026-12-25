package filesystem

import (
	"context"
	"fmt"
	"os"
)

// SchemaSource implements the schema source of the collection use case: it
// reads a JSON Schema file from the local file system. The zero value is
// ready to use and holds no state.
type SchemaSource struct{}

// ReadSchema returns the bytes of the file at path exactly as they are on
// disk: no trimming, no check that they are JSON (the collection use case
// checks them itself).
//
// Errors: ctx.Err() when ctx has already ended; "read schema: <cause>" with
// the error of os.ReadFile wrapped.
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
