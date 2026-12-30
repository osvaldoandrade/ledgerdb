package gitrepo

import (
	"context"
	"fmt"
	"strings"

	"github.com/go-git/go-git/v5/config"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo/remote"
)

// SetRemote points the remote name of the repository of s at url in its git
// configuration, creating the remote when it does not exist; fetch, push
// and the credentials lookup read it there. Surrounding blanks are trimmed
// from both; an empty name means origin, and an empty url changes nothing.
// An http:// or https:// url gets the ".git" suffix when it lacks one.
//
// Guarantees: an existing remote keeps everything but its URLs, which become
// url alone; a new one gets go-git's default fetch refspec. The other
// settings of the configuration stay as they are.
// Errors: the context's error; those of opening the repository; "read git
// config: ..." and "write git config: ..." wrapping go-git's errors.
// Concurrency: holds the cached handle of the repository while it reads and
// writes the configuration, which serializes it with the other operations of
// the runtime on that repository.
//
// Time: O(g) | Space: O(g), where g is the size of the git configuration.
func (s *Store) SetRemote(ctx context.Context, name, url string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	name = strings.TrimSpace(name)
	if name == "" {
		name = remote.OriginName
	}
	url = strings.TrimSpace(url)
	if url == "" {
		return nil
	}
	if (strings.HasPrefix(url, "http://") || strings.HasPrefix(url, "https://")) && !strings.HasSuffix(url, ".git") {
		url += ".git"
	}

	repo, release, err := s.rt.acquireRepo(s.repoPath)
	if err != nil {
		return err
	}
	defer release()
	cfg, err := repo.Config()
	if err != nil {
		return fmt.Errorf("read git config: %w", err)
	}
	if remote, ok := cfg.Remotes[name]; ok {
		remote.URLs = []string{url}
	} else {
		cfg.Remotes[name] = &config.RemoteConfig{Name: name, URLs: []string{url}}
	}
	if err := repo.SetConfig(cfg); err != nil {
		return fmt.Errorf("write git config: %w", err)
	}
	return nil
}
