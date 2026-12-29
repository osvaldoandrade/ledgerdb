package gitrepo

// ReadMainHead returns the commit refs/heads/main points to ("" when the
// repository has no commits). It reads the ref files directly, without the
// cached go-git handle, so it is cheap enough to call around every request
// (serve does).
//
// Guarantees: an empty loose ref reads as absent (see readRefValue): a torn
// main reads as "" here, and Inspect is what reports it.
// Errors: requireGitDir's; readRefValue's, "ref refs/heads/main holds an
// invalid value" among them.
// Concurrency: no lock and no handle, so it never waits for an operation; a
// ref being moved reads as its old or its new value.
//
// Time: O(1) | Space: O(1), plus a scan of packed-refs when main is not a
// loose ref.
func ReadMainHead(repoPath string) (string, error) {
	gitDir, err := requireGitDir(repoPath)
	if err != nil {
		return "", err
	}
	hash, err := readRefValue(gitDir, doctorMainRef)
	if err != nil {
		return "", err
	}
	if hash.IsZero() {
		return "", nil
	}
	return hash.String(), nil
}
