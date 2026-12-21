package gitrepo

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestRetryWhileRetriesOnlyRetryableErrors(t *testing.T) {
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

func TestSharedFileHelpersKeepPlainErrors(t *testing.T) {
	dir := t.TempDir()
	if _, err := readFileShared(filepath.Join(dir, "missing")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("readFileShared(missing) = %v, want ErrNotExist", err)
	}
	if err := removeShared(filepath.Join(dir, "missing")); err != nil {
		t.Fatalf("removeShared(missing) = %v, want nil", err)
	}
	if err := renameShared(filepath.Join(dir, "missing"), filepath.Join(dir, "other")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("renameShared(missing) = %v, want ErrNotExist", err)
	}
}
