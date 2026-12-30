package objstore

import (
	"errors"

	"github.com/go-git/go-git/v5/storage"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
)

// refChangedError marks err as a lost compare-and-swap on a ref without
// changing its text: errors.Is matches err itself (and so go-git's
// storage.ErrReferenceHasChanged, which the compare-and-swap loops of the
// adapter test for) and domain.ErrRefChanged, which is what drivers
// classify. Drivers must not depend on go-git, so every error of that kind
// the adapter returns goes through it.
//
// Invariants: err is not nil.
// Concurrency: an immutable value; safe to share.
type refChangedError struct{ err error }

// Error returns the text of the marked error, unchanged.
func (e refChangedError) Error() string { return e.err.Error() }

// Unwrap exposes both causes to errors.Is and errors.As.
//
// Time: O(1) | Space: O(1): a slice of two.
func (e refChangedError) Unwrap() []error { return []error{e.err, domain.ErrRefChanged} }

// ErrRefChanged is the cause this package gives to the CAS failures it
// detects itself (refupdate.go). Its text is go-git's,
// "reference has changed concurrently".
var ErrRefChanged error = refChangedError{storage.ErrReferenceHasChanged}

// RefChanged makes an error of go-git that reports a lost compare-and-swap
// on a ref (fetch and push update tracking refs that way) also match
// domain.ErrRefChanged, keeping its text. Any other error, and nil, comes
// back as it is.
//
// Time: O(d) | Space: O(1), where d is the depth of err's wrapping chain.
func RefChanged(err error) error {
	if errors.Is(err, storage.ErrReferenceHasChanged) && !errors.Is(err, domain.ErrRefChanged) {
		return refChangedError{err}
	}
	return err
}
