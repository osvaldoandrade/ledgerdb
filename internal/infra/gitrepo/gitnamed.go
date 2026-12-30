package gitrepo

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"

	formatcfg "github.com/go-git/go-git/v5/plumbing/format/config"
)

// asNamedGitDir returns the options that make a git which discovers the
// repository at repoPath treat it as git treated it when it was handed the
// git directory by name (--git-dir), which is how maintenance started git
// until it needed git's ownership check: "--work-tree=." when that git gave
// the repository its working directory, repoPath, as work tree, and nothing
// when it took the repository for what discovery takes it for.
//
// Requires: gitDir is the git directory requireGitDir found for repoPath
// (repoPath itself, or its .git), and git is started in repoPath; env is
// the environment git starts in.
// Guarantees: the rule is git's own for a git directory it is given
// (setup_explicit_git_dir), read from the configuration of the repository:
//   - gitDir is the .git of repoPath: nothing. Named or discovered, the
//     repository is a checkout whose work tree is repoPath (or bare, when
//     its configuration says so).
//   - env sets GIT_IMPLICIT_WORK_TREE to false, as git does for the hooks
//     of a bare repository: nothing. The named directory had no work tree,
//     and discovery gives none.
//   - the configuration declares a format version
//     (core.repositoryformatversion) and says core.bare: nothing when the
//     repository is bare, or names its work tree itself (core.worktree),
//     since discovery reads the same two keys; "--work-tree=." otherwise.
//   - the configuration declares no format version, or cannot be read:
//     "--work-tree=.". Git then does not look at core.bare before it gives
//     a named git directory the working directory as its work tree.
//
// Errors: none: a configuration that cannot be read or parsed counts as one
// that declares nothing, and git reports what is wrong with it.
// Why it matters: go-git writes a configuration without a format version,
// so every repository `ledgerdb init`, a clone or a restore created was a
// checkout of its own directory to the git of maintenance, never a bare
// repository. Git's discovery concludes bare for the same directory, and a
// bare repository gets other defaults: a full repack writes a bitmap of its
// pack. The option keeps what maintenance leaves on disk, and what it
// costs, as they were. A repository the git program created (a clone that
// fell back to it, `git init --bare`) declares its version, was bare to
// maintenance and stays so.
// What it does not read: config.worktree (extensions.worktreeConfig), and
// the difference between a key with an empty value, which git reads as
// false, and a key with no value at all, which it reads as true: both count
// as false (see gitBool).
//
// Time: O(c) | Space: O(c), where c is the size of the configuration: one
// file read.
func asNamedGitDir(repoPath, gitDir string, env []string) []string {
	if gitDir != repoPath || !gitEnvBool(env, "GIT_IMPLICIT_WORK_TREE", true) {
		return nil
	}
	file, err := os.Open(filepath.Join(gitDir, "config"))
	if err != nil {
		return []string{"--work-tree=."}
	}
	defer func() { _ = file.Close() }()
	config := formatcfg.New()
	if err := formatcfg.NewDecoder(file).Decode(config); err != nil {
		return []string{"--work-tree=."}
	}
	core := config.Section("core")
	version, err := strconv.Atoi(strings.TrimSpace(core.Option("repositoryformatversion")))
	declared := core.HasOption("repositoryformatversion") && (err != nil || version >= 0)
	if declared && core.HasOption("bare") && (gitBool(core.Option("bare")) || core.HasOption("worktree")) {
		return nil
	}
	return []string{"--work-tree=."}
}

// gitBool reads value as git reads a boolean of its configuration or of its
// environment: "true", "yes" and "on" in any letter case and a number that
// is not zero are true; everything else is false, the empty value included.
// (Only a configuration key written without a value is true to git and
// false here: the reader of the file gives it the empty value.)
//
// Time: O(n) | Space: O(n), where n is len(value).
func gitBool(value string) bool {
	switch value = strings.ToLower(strings.TrimSpace(value)); value {
	case "true", "yes", "on":
		return true
	}
	number, err := strconv.Atoi(value)
	return err == nil && number != 0
}

// gitEnvBool returns the boolean env gives the variable name, as gitBool
// reads it, or unset when env does not set it. Of several entries for name
// the last one counts, as for the process that starts from env.
//
// Time: O(v) | Space: O(1), where v is len(env).
func gitEnvBool(env []string, name string, unset bool) bool {
	for i := len(env) - 1; i >= 0; i-- {
		if key, value, _ := strings.Cut(env[i], "="); key == name {
			return gitBool(value)
		}
	}
	return unset
}
