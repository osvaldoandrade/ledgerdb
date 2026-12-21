//go:build windows

package integrity_test

import "github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo"

// Windows cannot remove a test's temporary repository while a cached
// repository handle keeps its pack files open: close them after every
// operation (production keeps them open between operations).
func init() { gitrepo.SetClosePackFilesWhenIdle(true) }
