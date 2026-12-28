package platform

import "time"

// RealClock is the production clock: it implements the Clock port of every
// use case that reads the time (doc, maintenance, dr, repo, doctor), which
// their tests fill with fixed or scripted clocks instead.
//
// Concurrency: the zero value is ready and holds nothing; safe for
// concurrent use.
type RealClock struct{}

// Now returns the current wall-clock time in UTC.
//
// Guarantees: the location is time.UTC, so no time LedgerDB stores or names
// from it (a manifest's creation time, the start and end of a maintenance
// run, a backup's time and a restore target's name) carries the zone of the
// machine that wrote it; a transaction keeps only its Unix nanoseconds.
// Every call reads the clock anew, nothing cached or truncated, so writes
// close together get timestamps as distinct as the system clock's
// resolution allows. The result carries no monotonic reading (UTC strips
// it), so the difference of two results follows the wall clock and is
// negative if the clock is set back in between; a caller that times a step
// must allow for that.
// Concurrency: safe from any goroutine.
func (RealClock) Now() time.Time {
	return time.Now().UTC()
}

// MonotonicClock is the clock of the use cases that time a step instead of
// stamping a record (the index sync measures how long a sync took): its Now
// keeps the monotonic reading Go attaches to time.Now, so the difference of
// two results is the elapsed time even when the wall clock is set back or
// forward in between, which RealClock's UTC times cannot promise.
//
// Concurrency: the zero value is ready and holds nothing; safe for
// concurrent use.
type MonotonicClock struct{}

// Now returns the current time with its monotonic reading, in the local
// location: a value to subtract from another one, never to store or print.
//
// Concurrency: safe from any goroutine.
func (MonotonicClock) Now() time.Time {
	return time.Now()
}
