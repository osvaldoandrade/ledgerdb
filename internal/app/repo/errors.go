package repo

import "errors"

// Errors a caller can match with errors.Is. The CLI prints their texts (and
// appends its own remedy to the two repair refusals), so the texts never
// change.
var (
	// ErrRepoURLRequired rejects a blank clone URL.
	ErrRepoURLRequired = errors.New("repo url is required")
	// ErrClonePathRequired reports that no clone directory was given and
	// none can be derived from the URL.
	ErrClonePathRequired = errors.New("clone path is required")
	// ErrRepairNeedsForce: the manifest to write contradicts the documents
	// or the existing db.yaml; it is only written when forced.
	ErrRepairNeedsForce = errors.New("manifest repair contradicts the repository")
	// ErrRepairNeedsFormat: the documents mix stream formats, so the layout
	// and history mode must be chosen explicitly.
	ErrRepairNeedsFormat = errors.New("stream format cannot be inferred")
)
