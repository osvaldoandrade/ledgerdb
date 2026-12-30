//go:build windows

package remote

import "context"

// lockPackDir lists objects/pack of gitDir and takes no lock: Windows locks
// byte ranges of files, not directories, so the fetches of two processes
// are not put in line there (those of one process are, by lockFetch). The
// function it returns does nothing, and the error is always nil.
//
// Time: O(f·log f) | Space: O(f), where f is the number of files in
// objects/pack (listPackFiles).
func lockPackDir(_ context.Context, gitDir string) (map[string]struct{}, func(), error) {
	return listPackFiles(gitDir), func() {}, nil
}
