package domain

import "time"

// Backoff returns the wait before a retry: base doubled doublings times and
// capped at limit, min(base·2^doublings, limit). It is the one capped
// doubling of the retries (a sync that lost a race, a watch whose sync
// failed, a maintenance run that failed), which each call with its own
// base, cap and count.
//
// Requires: base > 0; a base that is not positive comes back as it is,
// capped.
// Guarantees: never above limit, for any doublings and any limit: the
// doubling stops at the cap, and before the step that would pass it, so
// neither a count of failures that grows without bound nor a cap near the
// largest Duration overflows. A doublings that is not positive doubles
// nothing.
// Concurrency: pure; safe from any goroutine.
// Why a loop and not a shift: a shift by a count that keeps growing
// overflows, and wraps to a wait of zero or less.
//
// Time: O(min(doublings, log(limit/base))) | Space: O(1).
func Backoff(base, limit time.Duration, doublings int) time.Duration {
	delay := base
	for ; doublings > 0 && delay > 0 && delay < limit; doublings-- {
		if delay > limit/2 {
			return limit
		}
		delay *= 2
	}
	return min(delay, limit)
}
