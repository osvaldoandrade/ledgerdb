package platform

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// TestRetryWhileRetriesOnlyRetryableErrors checks the loop behind the
// shared-file helpers: an error the predicate accepts is retried until the
// operation succeeds; any other error comes back after the first attempt;
// and an accepted error that persists comes back after one attempt per delay
// plus the first. The retries absorb Windows sharing violations: retrying
// other errors would only delay a real failure, and retrying forever would
// hang a write.
func TestRetryWhileRetriesOnlyRetryableErrors(t *testing.T) {
	t.Parallel()
	busy := errors.New("busy")
	other := errors.New("other")
	isBusy := func(err error) bool { return errors.Is(err, busy) }
	delays := []time.Duration{0, 0, 0}

	attempts := 0
	err := retryWhile(func() error {
		attempts++
		if attempts < 3 {
			return busy
		}
		return nil
	}, isBusy, delays)
	if err != nil || attempts != 3 {
		t.Fatalf("transient errors: err=%v attempts=%d, want nil after 3", err, attempts)
	}

	attempts = 0
	err = retryWhile(func() error { attempts++; return other }, isBusy, delays)
	if !errors.Is(err, other) || attempts != 1 {
		t.Fatalf("other errors must not be retried: err=%v attempts=%d", err, attempts)
	}

	attempts = 0
	err = retryWhile(func() error { attempts++; return busy }, isBusy, delays)
	if !errors.Is(err, busy) || attempts != len(delays)+1 {
		t.Fatalf("persistent errors: err=%v attempts=%d, want busy after %d", err, attempts, len(delays)+1)
	}
}

// TestSharedFileHelpersKeepPlainErrors checks that the retrying wrappers of
// os calls keep their errors plain on a missing file: ReadFileShared and
// RenameShared return an error matching os.ErrNotExist, and RemoveShared
// returns nil, since a file already gone needs no removal. Their callers test
// for os.ErrNotExist (a ref or a lock that does not exist yet); a wrapper
// that hid it would turn an expected case into a failure.
func TestSharedFileHelpersKeepPlainErrors(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	if _, err := ReadFileShared(filepath.Join(dir, "missing")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("readFileShared(missing) = %v, want ErrNotExist", err)
	}
	if err := RemoveShared(filepath.Join(dir, "missing")); err != nil {
		t.Fatalf("removeShared(missing) = %v, want nil", err)
	}
	if err := RenameShared(filepath.Join(dir, "missing"), filepath.Join(dir, "other")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("renameShared(missing) = %v, want ErrNotExist", err)
	}
}
