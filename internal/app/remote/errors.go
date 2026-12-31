package remote

import "errors"

// ErrPushRejected marks a push origin refused because its main moved, or is
// not an ancestor of the commit pushed: fetching and integrating again
// settles it. Repository.PushMain returns it wrapped, with the reason origin
// gave; Sync answers it with another pass and Push with
// domain.ErrSyncConflict.
var ErrPushRejected = errors.New("push rejected: origin main moved")

// ErrMainMoved marks an integration that lost local main to a local writer:
// the compare-and-swap that would have moved main found another value.
// Nothing is lost, and another pass integrates on top of that write.
// Integration.MoveMain returns it joined to the lost swap, so the error also
// matches domain.ErrRefChanged.
var ErrMainMoved = errors.New("local main moved during sync")
