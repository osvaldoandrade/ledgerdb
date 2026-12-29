package repo

import (
	"context"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// StatusService reports the state of a repository.
//
// Invariants: repoPath is the repository the service is bound to, which the
// driver resolved; the store is bound to the same path.
// Concurrency: the fields are set by NewStatusService and never change, so
// Status may run from any goroutine when the store allows it.
type StatusService struct {
	repoPath string
	store    StatusStore
}

// NewStatusService builds a StatusService bound to the repository at
// repoPath, over store, which must be bound to the same path.
func NewStatusService(repoPath string, store StatusStore) *StatusService {
	return &StatusService{repoPath: repoPath, store: store}
}

// Status returns the store's status of the repository the service is bound
// to, with Path set to the bound path, whatever the store said.
//
// Errors: domain.ErrRepoPathRequired for a blank bound path, before any
// call; the store's error as it is. Each comes with a zero status.
// Concurrency: see StatusService.
//
// Time: O(p), plus the store's read | Space: O(1), where p is the length of
// the bound path.
func (s *StatusService) Status(ctx context.Context) (domain.RepoStatus, error) {
	if err := domain.RequireRepoPath(s.repoPath); err != nil {
		return domain.RepoStatus{}, err
	}
	status, err := s.store.LoadStatus(ctx)
	if err != nil {
		return domain.RepoStatus{}, err
	}
	status.Path = s.repoPath
	return status, nil
}
