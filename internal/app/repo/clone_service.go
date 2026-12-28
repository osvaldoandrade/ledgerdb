package repo

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
)

// CloneService copies a remote repository into a local directory. Unlike
// the other services of the package it is not bound to a repository: the
// clone's target is an argument.
//
// Concurrency: the cloner is set by NewCloneService and never changes, so
// Clone may run from any goroutine when the cloner allows it.
type CloneService struct {
	cloner Cloner
}

// NewCloneService builds a CloneService over cloner.
func NewCloneService(cloner Cloner) *CloneService {
	return &CloneService{cloner: cloner}
}

// Clone copies the repository at url into path or, when path is blank, into
// the directory named after the last component of url (see
// defaultCloneDir).
//
// Requires: url is not blank.
// Guarantees: the cloner gets the trimmed url and the trimmed path, or the
// derived directory, as they are, never blank: the cloner resolves a
// relative one against the working directory. It is not called when an
// argument is rejected.
// Errors: ErrRepoURLRequired, whatever the path; ErrClonePathRequired, bare
// or wrapped, when no directory can be derived from url; the cloner's error
// as it is (from the git adapter, "resolve repo path: <cause>" when the
// working directory a relative path needs cannot be named).
// Concurrency: see CloneService.
// Why the path is not resolved here: naming the working directory is I/O,
// which the use cases leave to their ports.
//
// Time: O(u + p), plus the clone | Space: O(u + p), where u is the length of
// url and p that of path.
func (s *CloneService) Clone(ctx context.Context, url, path string) error {
	url = strings.TrimSpace(url)
	if url == "" {
		return ErrRepoURLRequired
	}
	if path = strings.TrimSpace(path); path == "" {
		dir, err := defaultCloneDir(url)
		if err != nil {
			return err
		}
		path = dir
	}
	return s.cloner.Clone(ctx, url, path)
}

// defaultCloneDir derives the clone directory from url: its last component,
// after "/" or ":", without one trailing "/" and one ".git" suffix, trimmed.
//
// Requires: url is trimmed.
// Errors: ErrClonePathRequired when nothing is left; wrapped, with the
// candidate quoted, when the candidate is not a single path element (a URL
// with two trailing slashes). A URL ending in "/.." or "/." gives ".." or
// ".", so the clone goes into the parent or the current directory; the
// characterization tests pin both.
// Concurrency: pure; safe from any goroutine.
//
// Time: O(u) | Space: O(u), with u as in Clone.
func defaultCloneDir(url string) (string, error) {
	name := strings.TrimSuffix(url, "/")
	if i := strings.LastIndexAny(name, "/:"); i >= 0 && i < len(name)-1 {
		name = name[i+1:]
	}
	name = strings.TrimSpace(strings.TrimSuffix(name, ".git"))
	switch {
	case name == "":
		return "", ErrClonePathRequired
	case filepath.Base(name) != name:
		return "", fmt.Errorf("invalid clone dir %q: %w", name, ErrClonePathRequired)
	}
	return name, nil
}
