package remote

import (
	"context"
	"fmt"
	"os"
	"strings"

	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/config"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/transport"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/platform"
)

// CloneWithSystemGit clones url into path with the git binary, under the
// rules of the fetch and push fallbacks (gitexec.Program.RunRemote: no
// prompts, stdin closed, output captured into the error), then gives the
// clone the layout of a go-git clone. When it fails, nothing is left at
// path, or the error says what could not be removed. The clone of the
// adapter (gitrepo.Runtime.Clone) calls it when
// go-git's own clone failed in a way git may recover (SystemGitMayRecover).
//
// path did not exist when the clone started, so whatever is there now was
// left by the failed go-git attempt; it is removed first, as git refuses to
// clone into a directory that is not empty.
//
// Errors: the error of removing what the go-git attempt left, wrapped;
// those of RunRemote and adoptGoGitCloneLayout, with the error of removing
// the clone that failed joined to them ("... (remove failed clone: ...)")
// when it could not be removed: path then still holds what is left of it.
// Concurrency: as RunRemote.
//
// Time: O(t) | Space: O(o), where t is the size of the repository
// transferred and o the size of git's output; plus the cost of
// adoptGoGitCloneLayout.
func (o *Origin) CloneWithSystemGit(ctx context.Context, url, path string) error {
	if err := platform.RetrySharing(func() error { return os.RemoveAll(path) }); err != nil {
		return fmt.Errorf("remove failed clone: %w", err)
	}
	// --template= copies no hooks or other template files (go-git writes
	// none), and --origin names the remote origin whatever
	// clone.defaultRemoteName says.
	_, err := o.Git.RunRemote(ctx, "", "clone", "--bare", "--quiet", "--template=", "--origin", OriginName, "--", url, path)
	if err == nil {
		err = adoptGoGitCloneLayout(path)
	}
	if err == nil {
		return nil
	}
	// git removes a clone that fails, but not one it is killed in.
	if removeErr := platform.RetrySharing(func() error { return os.RemoveAll(path) }); removeErr != nil {
		return fmt.Errorf("%w (remove failed clone: %w)", err, removeErr)
	}
	return err
}

// adoptGoGitCloneLayout gives a repository cloned by `git clone --bare` the
// refs and configuration go-git's clone (cloneMain of package gitrepo)
// writes. git copies every remote branch to a local branch and records no
// fetch refspec. go-git keeps the remote branches under
// refs/remotes/origin/, with the refspec that maps them there, and creates
// one local branch, main or else the branch the remote's HEAD names, which
// HEAD points to and which tracks origin. The steps: list the branches git
// made (clonedBranches), pick the one that stays (clonedLocalBranch), turn
// the others into tracking refs (trackClonedBranches), and write the
// configuration of origin (configureClonedOrigin).
//
// Errors: go-git's error of opening the clone, wrapped; those of the four
// steps.
//
// Time: O(r + b·p + c) | Space: O(r + c), where r is the number of refs of
// the clone, b the number of its branches, p the size of its packed-refs
// and c the size of its configuration: the costs of the four steps.
func adoptGoGitCloneLayout(path string) error {
	repo, err := git.PlainOpen(path)
	if err != nil {
		return fmt.Errorf("open cloned repo: %w", err)
	}
	branches, err := clonedBranches(repo)
	if err != nil {
		return err
	}
	local, err := clonedLocalBranch(repo, branches)
	if err != nil {
		return err
	}
	if err := trackClonedBranches(repo, branches, local); err != nil {
		return err
	}
	return configureClonedOrigin(repo, local)
}

// clonedBranches returns the local branches of repo, a repository git has
// just cloned bare, each with the commit it points to: one for every branch
// of the remote.
//
// Errors: transport.ErrEmptyRemoteRepository for a remote without branches,
// as go-git's clone fails. Other errors name the failed step.
//
// Time: O(r) | Space: O(r), where r is the number of refs, which go-git
// lists whole before the branches are picked.
func clonedBranches(repo *git.Repository) (map[plumbing.ReferenceName]plumbing.Hash, error) {
	refs, err := repo.References()
	if err != nil {
		return nil, fmt.Errorf("read cloned refs: %w", err)
	}
	branches := make(map[plumbing.ReferenceName]plumbing.Hash)
	err = refs.ForEach(func(ref *plumbing.Reference) error {
		if ref.Name().IsBranch() && ref.Type() == plumbing.HashReference {
			branches[ref.Name()] = ref.Hash()
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("read cloned refs: %w", err)
	}
	if len(branches) == 0 {
		return nil, transport.ErrEmptyRemoteRepository
	}
	return branches, nil
}

// clonedLocalBranch returns the one branch a go-git clone keeps local: main
// when the remote has it, else the branch the remote's HEAD names.
//
// Errors: plumbing.ErrReferenceNotFound, wrapped, for a remote without main
// whose HEAD names no branch, as go-git's clone fails.
//
// Time: O(1) | Space: O(1): one read of HEAD, when the remote has no main.
func clonedLocalBranch(repo *git.Repository, branches map[plumbing.ReferenceName]plumbing.Hash) (plumbing.ReferenceName, error) {
	local := plumbing.ReferenceName(domain.MainRef)
	if _, ok := branches[local]; ok {
		return local, nil
	}
	head, err := repo.Storer.Reference(plumbing.HEAD)
	if err != nil || head.Type() != plumbing.SymbolicReference {
		return "", fmt.Errorf("remote HEAD: %w", plumbing.ErrReferenceNotFound)
	}
	local = head.Target()
	if _, ok := branches[local]; !ok {
		return "", fmt.Errorf("remote HEAD %s: %w", local, plumbing.ErrReferenceNotFound)
	}
	return local, nil
}

// trackClonedBranches gives every branch of branches its remote-tracking
// ref under refs/remotes/origin/, removes the local branches but local, and
// points HEAD at local.
//
// Errors: go-git's, wrapped, each naming the failed step and its ref; the
// refs written before one stay.
//
// Time: O(b·p) | Space: O(1), where b is len(branches) and p the size of
// packed-refs, which go-git scans, and rewrites when it lists the branch,
// for every branch it removes.
func trackClonedBranches(repo *git.Repository, branches map[plumbing.ReferenceName]plumbing.Hash, local plumbing.ReferenceName) error {
	for name, hash := range branches {
		tracking := plumbing.NewRemoteReferenceName(OriginName, strings.TrimPrefix(name.String(), "refs/heads/"))
		if err := repo.Storer.SetReference(plumbing.NewHashReference(tracking, hash)); err != nil {
			return fmt.Errorf("set %s: %w", tracking, err)
		}
		if name == local {
			continue
		}
		if err := repo.Storer.RemoveReference(name); err != nil {
			return fmt.Errorf("remove %s: %w", name, err)
		}
	}
	if err := repo.Storer.SetReference(plumbing.NewSymbolicReference(plumbing.HEAD, local)); err != nil {
		return fmt.Errorf("set HEAD: %w", err)
	}
	return nil
}

// configureClonedOrigin writes what go-git's clone records in the git
// configuration: the fetch refspec that maps origin's branches under
// refs/remotes/origin/, and the branch local as one that tracks origin.
//
// Errors: go-git's, wrapped under the failed step, the read or the write;
// one without a cause for a clone whose configuration has no origin.
//
// Time: O(c) | Space: O(c), where c is the size of the configuration.
func configureClonedOrigin(repo *git.Repository, local plumbing.ReferenceName) error {
	cfg, err := repo.Config()
	if err != nil {
		return fmt.Errorf("read git config: %w", err)
	}
	remote, ok := cfg.Remotes[OriginName]
	if !ok {
		return fmt.Errorf("cloned repository has no %s remote", OriginName)
	}
	remote.Fetch = []config.RefSpec{config.RefSpec(fmt.Sprintf(config.DefaultFetchRefSpec, OriginName))}
	branch := strings.TrimPrefix(local.String(), "refs/heads/")
	cfg.Branches[branch] = &config.Branch{Name: branch, Remote: OriginName, Merge: local}
	if err := repo.SetConfig(cfg); err != nil {
		return fmt.Errorf("write git config: %w", err)
	}
	return nil
}
