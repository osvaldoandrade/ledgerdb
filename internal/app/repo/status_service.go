package repo

import (
	"context"

	"github.com/osvaldoandrade/ledgerdb/internal/app/paths"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// StatusService reports the state of a repository.
//
// Concurrency: the store is set by NewStatusService and never changes, so
// Status may run from any goroutine when the store allows it.
type StatusService struct {
	store StatusStore
}

// NewStatusService builds a StatusService over store.
func NewStatusService(store StatusStore) *StatusService {
	return &StatusService{store: store}
}

// Status returns the store's status of the repository at path, with Path set
// to the absolute path that was asked about, whatever the store said.
//
// Requires: path is not blank.
// Errors: paths.ErrRepoPathRequired before any call; the store's error as it
// is. Each comes with a zero status.
// Concurrency: see StatusService.
//
// Time: O(p), plus the store's read | Space: O(p), where p is the length of
// path.
func (s *StatusService) Status(ctx context.Context, path string) (domain.RepoStatus, error) {
	absPath, err := paths.NormalizeRepoPath(path)
	if err != nil {
		return domain.RepoStatus{}, err
	}
	status, err := s.store.LoadStatus(ctx, absPath)
	if err != nil {
		return domain.RepoStatus{}, err
	}
	status.Path = absPath
	return status, nil
}
