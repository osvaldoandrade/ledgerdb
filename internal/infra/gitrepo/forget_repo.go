package gitrepo

// ForgetRepo drops the handle rt caches for repoPath, for every store,
// maintainer and inspector of rt. Callers use it after deleting a repository
// directory, so a long-lived process never reuses a handle for data that no
// longer exists.
//
// Requires: repoPath is spelled as the stores of the repository spell it
// (the path the driver resolved): the cache keys on the path as given, so
// another spelling drops nothing (see repoCacheKey).
// Concurrency: waits for the operation that holds the handle, if any, to
// release it (see Runtime.invalidateRepo).
// Why on the runtime: the repository is the one the caller deleted, not one
// a store is bound to.
//
// Time: O(f) | Space: O(1), where f is the number of files the handle keeps
// open, which are closed.
func (rt *Runtime) ForgetRepo(repoPath string) {
	rt.invalidateRepo(repoPath)
}
