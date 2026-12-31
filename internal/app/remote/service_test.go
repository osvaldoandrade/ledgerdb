package remote

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/app/chain"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/fakes"
)

// errRejected is a push origin refused because its main moved, as the
// adapter returns it.
var errRejected = fmt.Errorf("%w: non-fast-forward update", ErrPushRejected)

// errMoved is an integration that lost local main to a local writer, as the
// adapter returns it: ErrMainMoved joined to the lost compare-and-swap.
var errMoved = fmt.Errorf("%w: %w", ErrMainMoved, domain.ErrRefChanged)

// errFetchRace is a fetch that lost a race on the tracking ref.
var errFetchRace = fmt.Errorf("fetch git repo: %w", domain.ErrRefChanged)

// TestSyncRejectsAnUnknownPolicyBeforeAnyPort checks that a conflict policy
// that does not exist fails with domain.ErrInvalidConflictPolicy before the
// repository is asked anything, and that a cancelled context does too.
func TestSyncRejectsAnUnknownPolicyBeforeAnyPort(t *testing.T) {
	t.Parallel()
	repo := &fakeRepo{}
	_, err := newTestService(repo, "").Sync(context.Background(), domain.SyncOptions{OnConflict: "mine"})
	if !errors.Is(err, domain.ErrInvalidConflictPolicy) || len(repo.log) != 0 {
		t.Fatalf("Sync with an unknown policy = %v after %v; want ErrInvalidConflictPolicy and no call", err, repo.log)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := newTestService(repo, "").Sync(ctx, domain.SyncOptions{}); !errors.Is(err, context.Canceled) || len(repo.log) != 0 {
		t.Fatalf("Sync with a cancelled context = %v after %v", err, repo.log)
	}
}

// TestSyncPasses is the table of the passes of a sync: what one pass does
// for each relation of the two histories, which failures run another pass
// (a push origin refused, a local main that moved, a fetch that lost a race
// on the tracking ref) and which end the sync, and what the sync says when
// the passes run out.
func TestSyncPasses(t *testing.T) {
	t.Parallel()
	origin := fakeFetch{fetched: Fetched{Origin: true, Tip: "remote"}}
	broken := errors.New("connection reset")
	cases := []struct {
		name     string
		repo     fakeRepo
		opts     domain.SyncOptions
		want     domain.SyncResult
		wantLog  []string
		wantErr  string  // the whole text; "" for none
		wantIs   []error // the error matches each
		wantIsnt []error // and none of these
	}{
		{
			name:    "no origin: nothing but the fetch runs",
			repo:    fakeRepo{main: "local", fetches: []fakeFetch{{}}},
			want:    domain.SyncResult{LocalHeadBefore: "local", LocalHead: "local", Attempts: 1},
			wantLog: []string{"main", "fetch-main"},
		},
		{
			name: "same: nothing moves",
			repo: fakeRepo{main: "remote", fetches: []fakeFetch{origin},
				integrations: []*fakeIntegration{{local: "remote", relation: Same}}},
			want:    domain.SyncResult{Remote: true, Fetched: true, LocalHeadBefore: "remote", LocalHead: "remote", RemoteHead: "remote", Attempts: 1},
			wantLog: []string{"main", "fetch-main", "integrate remote"},
		},
		{
			name: "behind: local main fast-forwards and nothing is pushed",
			repo: fakeRepo{main: "old", fetches: []fakeFetch{origin},
				integrations: []*fakeIntegration{{local: "old", relation: Behind, moved: "remote"}}},
			want:    domain.SyncResult{Remote: true, Fetched: true, LocalHeadBefore: "old", LocalHead: "remote", RemoteHead: "remote", FastForwarded: true, Attempts: 1},
			wantLog: []string{"main", "fetch-main", "integrate remote"},
		},
		{
			name: "ahead: local main is pushed, origin pinned at what was fetched",
			repo: fakeRepo{main: "local", fetches: []fakeFetch{origin},
				integrations: []*fakeIntegration{{local: "local", relation: Ahead}}, pushes: []fakePush{{pushed: Pushed{Origin: true}}}},
			want:    domain.SyncResult{Remote: true, Fetched: true, LocalHeadBefore: "local", LocalHead: "local", RemoteHead: "local", Pushed: true, Attempts: 1},
			wantLog: []string{"main", "fetch-main", "integrate remote", "push local expecting remote"},
		},
		{
			name: "ahead of an origin without main: pushed without a pin",
			repo: fakeRepo{main: "local", fetches: []fakeFetch{{fetched: Fetched{Origin: true}}},
				integrations: []*fakeIntegration{{local: "local", relation: Ahead}}, pushes: []fakePush{{pushed: Pushed{Origin: true}}}},
			want:    domain.SyncResult{Remote: true, Fetched: true, LocalHeadBefore: "local", LocalHead: "local", RemoteHead: "local", Pushed: true, Attempts: 1},
			wantLog: []string{"main", "fetch-main", "integrate ", "push local expecting "},
		},
		{
			name: "a push that finds origin up to date transferred nothing",
			repo: fakeRepo{main: "local", fetches: []fakeFetch{origin},
				integrations: []*fakeIntegration{{local: "local", relation: Ahead}}, pushes: []fakePush{{pushed: Pushed{Origin: true, UpToDate: true}}}},
			want: domain.SyncResult{Remote: true, Fetched: true, LocalHeadBefore: "local", LocalHead: "local", RemoteHead: "local", Attempts: 1},
		},
		{
			name: "diverged: the local commits are replayed and the result pushed",
			repo: fakeRepo{main: "local", fetches: []fakeFetch{origin},
				integrations: []*fakeIntegration{{local: "local", relation: Diverged, moved: "replayed",
					changes: []Change{{Unit: Unit{Key: "users/DOC_a"}, Untouched: true}}}},
				pushes: []fakePush{{pushed: Pushed{Origin: true}}}},
			want:    domain.SyncResult{Remote: true, Fetched: true, LocalHeadBefore: "local", LocalHead: "replayed", RemoteHead: "replayed", Replayed: 1, Pushed: true, Attempts: 1},
			wantLog: []string{"main", "fetch-main", "integrate remote", "push replayed expecting remote"},
		},
		{
			name: "diverged, and every local change is on origin already: main moves to origin's, nothing to push",
			repo: fakeRepo{main: "local", fetches: []fakeFetch{origin},
				integrations: []*fakeIntegration{{local: "local", relation: Diverged, moved: "remote",
					changes: []Change{{Unit: Unit{Key: "users/DOC_a"}, Applied: true}}}}},
			want:    domain.SyncResult{Remote: true, Fetched: true, LocalHeadBefore: "local", LocalHead: "remote", RemoteHead: "remote", Attempts: 1},
			wantLog: []string{"main", "fetch-main", "integrate remote"},
		},
		{
			name: "a rejected push runs another pass",
			repo: fakeRepo{main: "local", fetches: []fakeFetch{origin, {fetched: Fetched{Origin: true, Tip: "remote-2"}}},
				integrations: []*fakeIntegration{{local: "local", relation: Ahead}, {local: "local", relation: Diverged, moved: "replayed", replayed: 2}},
				pushes:       []fakePush{{err: errRejected}, {pushed: Pushed{Origin: true}}}},
			want:    domain.SyncResult{Remote: true, Fetched: true, LocalHeadBefore: "local", LocalHead: "replayed", RemoteHead: "replayed", Replayed: 2, Pushed: true, Attempts: 2},
			wantLog: []string{"main", "fetch-main", "integrate remote", "push local expecting remote", "fetch-main", "integrate remote-2", "push replayed expecting remote-2"},
		},
		{
			name: "origin moves before every push: the sync gives up with ErrRemoteChanged",
			repo: fakeRepo{main: "local", fetches: []fakeFetch{origin},
				integrations: []*fakeIntegration{{local: "local", relation: Ahead}}, pushes: []fakePush{{err: errRejected}}},
			opts:     domain.SyncOptions{MaxAttempts: 2},
			want:     domain.SyncResult{Remote: true, Fetched: true, LocalHeadBefore: "local", LocalHead: "local", RemoteHead: "remote", Attempts: 2},
			wantErr:  "remote changed during sync; retry (gave up after 2 attempts): push rejected: origin main moved: non-fast-forward update",
			wantIs:   []error{domain.ErrRemoteChanged},
			wantIsnt: []error{domain.ErrSyncConflict, ErrPushRejected},
		},
		{
			name: "a local writer moves main in every pass: the sync gives up after the default three",
			repo: fakeRepo{main: "local", fetches: []fakeFetch{origin},
				integrations: []*fakeIntegration{{local: "local", relation: Behind, moveErr: errMoved}}},
			want:    domain.SyncResult{Remote: true, Fetched: true, LocalHeadBefore: "local", LocalHead: "local", RemoteHead: "remote", Attempts: 3},
			wantErr: "sync gave up after 3 attempts: local main moved during sync: reference has changed concurrently",
			wantIs:  []error{domain.ErrRefChanged, ErrMainMoved},
		},
		{
			name: "a fetch that loses the race on the tracking ref runs another pass",
			repo: fakeRepo{main: "remote", fetches: []fakeFetch{{err: errFetchRace}, origin},
				integrations: []*fakeIntegration{{local: "remote", relation: Same}}},
			want:    domain.SyncResult{Remote: true, Fetched: true, LocalHeadBefore: "remote", LocalHead: "remote", RemoteHead: "remote", Attempts: 2},
			wantLog: []string{"main", "fetch-main", "fetch-main", "integrate remote"},
		},
		{
			name:    "a fetch that keeps losing that race gives up, retryable",
			repo:    fakeRepo{main: "local", fetches: []fakeFetch{{err: errFetchRace}}},
			opts:    domain.SyncOptions{MaxAttempts: 2},
			want:    domain.SyncResult{LocalHeadBefore: "local", LocalHead: "local", Attempts: 2},
			wantErr: "sync gave up after 2 attempts: fetch git repo: reference has changed concurrently",
			wantIs:  []error{domain.ErrRefChanged},
		},
		{
			name:    "any other failure of the fetch ends the sync at once",
			repo:    fakeRepo{main: "local", fetches: []fakeFetch{{err: broken}}},
			want:    domain.SyncResult{LocalHeadBefore: "local", LocalHead: "local", Attempts: 1},
			wantErr: "connection reset",
			wantLog: []string{"main", "fetch-main"},
		},
		{
			name:    "a repository that is busy ends the sync at once",
			repo:    fakeRepo{main: "local", fetches: []fakeFetch{origin}, integrateErr: domain.ErrRepoBusy},
			want:    domain.SyncResult{Remote: true, Fetched: true, LocalHeadBefore: "local", LocalHead: "local", RemoteHead: "remote", Attempts: 1},
			wantErr: domain.ErrRepoBusy.Error(),
			wantIs:  []error{domain.ErrRepoBusy},
		},
		{
			name: "any other failure of the push ends the sync at once",
			repo: fakeRepo{main: "local", fetches: []fakeFetch{origin},
				integrations: []*fakeIntegration{{local: "local", relation: Ahead}}, pushes: []fakePush{{err: broken}}},
			want:    domain.SyncResult{Remote: true, Fetched: true, LocalHeadBefore: "local", LocalHead: "local", RemoteHead: "remote", Attempts: 1},
			wantErr: "connection reset",
		},
		{
			name: "a main that does not read is no reason to stop a sync that fetches first",
			repo: fakeRepo{mainErr: broken, fetches: []fakeFetch{origin},
				integrations: []*fakeIntegration{{local: "remote", relation: Same}}},
			want: domain.SyncResult{Remote: true, Fetched: true, LocalHead: "remote", RemoteHead: "remote", Attempts: 1},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			repo := tc.repo
			got, err := newTestService(&repo, "").Sync(context.Background(), tc.opts)
			if !reflect.DeepEqual(got, tc.want) {
				t.Errorf("result = %+v\n     want %+v", got, tc.want)
			}
			if (err == nil) != (tc.wantErr == "") || (err != nil && err.Error() != tc.wantErr) {
				t.Errorf("error = %v, want %q", err, tc.wantErr)
			}
			for _, target := range tc.wantIs {
				if !errors.Is(err, target) {
					t.Errorf("error %v does not match %v", err, target)
				}
			}
			for _, target := range tc.wantIsnt {
				if errors.Is(err, target) {
					t.Errorf("error %v matches %v", err, target)
				}
			}
			if tc.wantLog != nil && !slices.Equal(repo.log, tc.wantLog) {
				t.Errorf("calls = %q\n   want %q", repo.log, tc.wantLog)
			}
		})
	}
}

// TestSyncPushFirst is the table of SyncOptions.PushFirst: a plain push,
// pinned at where the repository last saw origin, is tried before any
// fetch; it ends the sync when it goes through, and a refusal, like a
// repository without local main, falls back to the passes.
func TestSyncPushFirst(t *testing.T) {
	t.Parallel()
	origin := fakeFetch{fetched: Fetched{Origin: true, Tip: "remote"}}
	broken := errors.New("connection reset")
	same := []*fakeIntegration{{local: "local", relation: Same}}
	cases := []struct {
		name    string
		repo    fakeRepo
		want    domain.SyncResult
		wantLog []string
		wantErr error
	}{
		{
			name:    "pushed: no fetch at all",
			repo:    fakeRepo{main: "local", tracked: "seen", pushes: []fakePush{{pushed: Pushed{Origin: true}}}},
			want:    domain.SyncResult{Remote: true, LocalHeadBefore: "local", LocalHead: "local", RemoteHead: "local", Pushed: true, Attempts: 1},
			wantLog: []string{"main", "tracked", "push local expecting seen"},
		},
		{
			name:    "origin already has it: done, nothing pushed",
			repo:    fakeRepo{main: "local", tracked: "local", pushes: []fakePush{{pushed: Pushed{Origin: true, UpToDate: true}}}},
			want:    domain.SyncResult{Remote: true, LocalHeadBefore: "local", LocalHead: "local", RemoteHead: "local", Attempts: 1},
			wantLog: []string{"main", "tracked", "push local expecting local"},
		},
		{
			name:    "no origin: done, and the result says so",
			repo:    fakeRepo{main: "local", pushes: []fakePush{{}}},
			want:    domain.SyncResult{LocalHeadBefore: "local", LocalHead: "local", Attempts: 1},
			wantLog: []string{"main", "tracked", "push local expecting "},
		},
		{
			name: "refused: the passes run",
			repo: fakeRepo{main: "local", tracked: "seen", fetches: []fakeFetch{origin}, integrations: same,
				pushes: []fakePush{{err: errRejected}}},
			want:    domain.SyncResult{Remote: true, Fetched: true, LocalHeadBefore: "local", LocalHead: "local", RemoteHead: "remote", Attempts: 1},
			wantLog: []string{"main", "tracked", "push local expecting seen", "fetch-main", "integrate remote"},
		},
		{
			name:    "no local main: nothing to push first, the passes run",
			repo:    fakeRepo{fetches: []fakeFetch{origin}, integrations: []*fakeIntegration{{relation: Behind, moved: "remote"}}},
			want:    domain.SyncResult{Remote: true, Fetched: true, LocalHead: "remote", RemoteHead: "remote", FastForwarded: true, Attempts: 1},
			wantLog: []string{"main", "fetch-main", "integrate remote"},
		},
		{
			name:    "a main that does not read fails the sync",
			repo:    fakeRepo{mainErr: broken},
			want:    domain.SyncResult{Attempts: 1},
			wantLog: []string{"main"},
			wantErr: broken,
		},
		{
			name:    "a tracking ref that does not read fails the sync",
			repo:    fakeRepo{main: "local", trackedErr: broken},
			want:    domain.SyncResult{LocalHeadBefore: "local", LocalHead: "local", Attempts: 1},
			wantLog: []string{"main", "tracked"},
			wantErr: broken,
		},
		{
			name:    "any other failure of the push fails the sync",
			repo:    fakeRepo{main: "local", pushes: []fakePush{{err: broken}}},
			want:    domain.SyncResult{LocalHeadBefore: "local", LocalHead: "local", Attempts: 1},
			wantErr: broken,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			repo := tc.repo
			got, err := newTestService(&repo, "").Sync(context.Background(), domain.SyncOptions{PushFirst: true})
			if !reflect.DeepEqual(got, tc.want) {
				t.Errorf("result = %+v\n     want %+v", got, tc.want)
			}
			if err != tc.wantErr {
				t.Errorf("error = %v, want %v", err, tc.wantErr)
			}
			if tc.wantLog != nil && !slices.Equal(repo.log, tc.wantLog) {
				t.Errorf("calls = %q\n   want %q", repo.log, tc.wantLog)
			}
		})
	}
}

// TestBackoffIsCappedWhateverTheAttempts checks the wait before a pass: its
// bound doubles from 100 ms and stops at 6.4 s, so that a MaxAttempts of any
// size neither waits for hours nor overflows the shift (uncapped, the bound
// of pass 20 was seven hours, and that of pass 66 was negative, which the
// random source refuses with a panic).
func TestBackoffIsCappedWhateverTheAttempts(t *testing.T) {
	t.Parallel()
	s := newTestService(&fakeRepo{}, "")
	var limits, waits []time.Duration
	sleeper := s.sleeper.(*fakes.Sleeper)
	sleeper.Draw = func(n int64) int64 {
		limits = append(limits, time.Duration(n))
		return n - 1 // the longest wait the bound allows
	}
	sleeper.Wait = func(_ context.Context, d time.Duration) error {
		waits = append(waits, d)
		return nil
	}
	for attempt := 2; attempt <= 100; attempt++ {
		if err := s.backoff(context.Background(), attempt); err != nil {
			t.Fatal(err)
		}
	}
	ms := time.Millisecond
	want := []time.Duration{100 * ms, 200 * ms, 400 * ms, 800 * ms, 1600 * ms, 3200 * ms, 6400 * ms, 6400 * ms}
	if !slices.Equal(limits[:len(want)], want) {
		t.Fatalf("bounds of the first waits = %v, want %v", limits[:len(want)], want)
	}
	for i, limit := range limits {
		if i >= len(want) && limit != 6400*ms || waits[i] != limit {
			t.Fatalf("pass %d: bound %v, wait %v; want a bound of 6.4s and the wait at the bound", i+2, limit, waits[i])
		}
	}
	// On the timer of a process the wait ends when the context does.
	s.sleeper = chain.Timer{}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := s.backoff(ctx, 9); !errors.Is(err, context.Canceled) {
		t.Fatalf("backoff with a cancelled context = %v", err)
	}
}

// TestSyncStopsWhenTheContextEndsBetweenPasses checks that a sync whose
// context ends during the wait before a pass returns the context's error
// with what it did so far.
func TestSyncStopsWhenTheContextEndsBetweenPasses(t *testing.T) {
	t.Parallel()
	repo := &fakeRepo{main: "local", fetches: []fakeFetch{{fetched: Fetched{Origin: true, Tip: "remote"}}},
		integrations: []*fakeIntegration{{local: "local", relation: Ahead}}, pushes: []fakePush{{err: errRejected}}}
	s := newTestService(repo, "")
	s.sleeper.(*fakes.Sleeper).Wait = func(context.Context, time.Duration) error { return context.Canceled }
	result, err := s.Sync(context.Background(), domain.SyncOptions{})
	if !errors.Is(err, context.Canceled) || result.Attempts != 2 || repo.calls("fetch-main") != 1 {
		t.Fatalf("Sync = %+v, %v after %v; want the context's error before the second pass", result, err, repo.log)
	}
}

// TestPushAndFetch check the two exchanges that are one call of the
// repository: Fetch returns its error as it is, and Push turns a push
// origin refused because it moved into domain.ErrSyncConflict itself, the
// error that says "sync first", leaving every other error as it is.
func TestPushAndFetch(t *testing.T) {
	t.Parallel()
	broken := errors.New("connection reset")
	for _, tc := range []struct {
		name string
		push error
		want error
	}{
		{"pushed", nil, nil},
		{"origin moved", errRejected, domain.ErrSyncConflict},
		{"another failure", broken, broken},
	} {
		repo := &fakeRepo{pushes: []fakePush{{err: tc.push}}}
		if err := newTestService(repo, "").Push(context.Background()); err != tc.want {
			t.Errorf("%s: Push = %v, want %v itself", tc.name, err, tc.want)
		}
		if !slices.Equal(repo.log, []string{"push  expecting "}) {
			t.Errorf("%s: calls = %q; want one push of local main as it is, unpinned", tc.name, repo.log)
		}
	}
	repo := &fakeRepo{fetchErr: broken}
	_, err := newTestService(repo, "").WriteThenSync(context.Background(), func() (chain.PutResult, error) {
		t.Error("the write ran after a fetch that failed")
		return chain.PutResult{}, nil
	}, nil)
	if err != broken || !slices.Equal(repo.log, []string{"fetch"}) {
		t.Errorf("Fetch = %v after %q", err, repo.log)
	}
}

// TestWriteThenSync is the table of the one rule of the writes that publish
// themselves: the fetch comes first and a failed one stops everything; a
// failed write is not synced; and once the write is committed its result is
// returned whatever the sync does, a failed sync being reported as an
// *UnpublishedError that carries the commit and the transaction id, reads as
// the error of the sync and matches what it matches. A write that names
// nothing it committed gets the error of the sync as it is.
//
// Before the rule existed the two drivers each had their own: the SDK
// returned an empty result with the error of the sync, and the CLI reported
// that error as one to answer by running the write again.
func TestWriteThenSync(t *testing.T) {
	t.Parallel()
	origin := fakeFetch{fetched: Fetched{Origin: true, Tip: "remote"}}
	broken := errors.New("connection reset")
	written := chain.PutResult{CommitHash: "commit-1", TxHash: "hash-1", TxID: "tx-1"}
	cases := []struct {
		name       string
		repo       fakeRepo
		write      chain.PutResult
		writeErr   error
		want       chain.PutResult
		wantErr    string // the whole text; "" for none
		wantIs     error
		wantCommit string // of the UnpublishedError; "" when the error is not one
		wantTxID   string
		wantWrites int
		wantLog    []string
	}{
		{
			name:       "published by the push that comes first",
			repo:       fakeRepo{main: "commit-1", tracked: "seen", pushes: []fakePush{{pushed: Pushed{Origin: true}}}},
			write:      written,
			want:       written,
			wantWrites: 1,
			wantLog:    []string{"fetch", "main", "tracked", "push commit-1 expecting seen"},
		},
		{
			name:    "a failed fetch: the write does not run",
			repo:    fakeRepo{fetchErr: broken},
			write:   written,
			wantErr: "connection reset",
			wantIs:  broken,
			wantLog: []string{"fetch"},
		},
		{
			name:       "a failed write: nothing is synced, and no result comes back",
			repo:       fakeRepo{},
			write:      written,
			writeErr:   domain.ErrHeadChanged,
			wantErr:    domain.ErrHeadChanged.Error(),
			wantIs:     domain.ErrHeadChanged,
			wantWrites: 1,
			wantLog:    []string{"fetch"},
		},
		{
			name:       "a write committed while its last flush failed: its result comes back, and nothing is synced",
			repo:       fakeRepo{},
			write:      written,
			writeErr:   fmt.Errorf("update main ref: %w: flush refs/heads: %w", domain.ErrDurabilityUnknown, broken),
			want:       written,
			wantErr:    "update main ref: write committed, durability unknown: the ref moved but its flush to disk failed: flush refs/heads: connection reset",
			wantIs:     domain.ErrDurabilityUnknown,
			wantWrites: 1,
			wantLog:    []string{"fetch"},
		},
		{
			name: "origin keeps moving: the write is committed and not published",
			repo: fakeRepo{main: "commit-1", tracked: "seen", fetches: []fakeFetch{origin},
				integrations: []*fakeIntegration{{local: "commit-1", relation: Ahead}}, pushes: []fakePush{{err: errRejected}}},
			write:      written,
			want:       written,
			wantErr:    "remote changed during sync; retry (gave up after 3 attempts): push rejected: origin main moved: non-fast-forward update",
			wantIs:     domain.ErrRemoteChanged,
			wantCommit: "commit-1",
			wantTxID:   "tx-1",
			wantWrites: 1,
		},
		{
			name: "the sync stops on a conflict: committed, not published, and still a sync conflict",
			repo: fakeRepo{main: "commit-1", tracked: "seen", fetches: []fakeFetch{origin}, pushes: []fakePush{{err: errRejected}},
				integrations: []*fakeIntegration{{local: "commit-1", relation: Diverged, saved: "refs/ledgerdb/conflicts/x",
					changes: []Change{{Unit: Unit{Key: "NOTES.txt", Foreign: true}}}}}},
			write:      written,
			want:       written,
			wantErr:    "sync conflict: 1 document(s) changed both locally and remotely (NOTES.txt); local commits preserved at refs/ledgerdb/conflicts/x; resolve with `ledgerdb sync --on-conflict theirs|ours`",
			wantIs:     domain.ErrSyncConflict,
			wantCommit: "commit-1",
			wantTxID:   "tx-1",
			wantWrites: 1,
		},
		{
			name:       "a write that names nothing it committed: the error of the sync, as it is",
			repo:       fakeRepo{main: "head", pushes: []fakePush{{err: domain.ErrRepoBusy}}},
			want:       chain.PutResult{},
			wantErr:    domain.ErrRepoBusy.Error(),
			wantIs:     domain.ErrRepoBusy,
			wantWrites: 1,
		},
	}
	for _, tc := range cases {
		for _, withProgress := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/progress=%v", tc.name, withProgress), func(t *testing.T) {
				t.Parallel()
				repo := tc.repo
				writes := 0
				var stages []Stage
				var progress Progress
				if withProgress {
					progress = func(stage Stage, step func() error) error {
						stages = append(stages, stage)
						return step()
					}
				}
				got, err := newTestService(&repo, "").WriteThenSync(context.Background(), func() (chain.PutResult, error) {
					writes++
					return tc.write, tc.writeErr
				}, progress)
				if got != tc.want || writes != tc.wantWrites {
					t.Errorf("result = %+v after %d write(s), want %+v after %d", got, writes, tc.want, tc.wantWrites)
				}
				if (err == nil) != (tc.wantErr == "") || (err != nil && err.Error() != tc.wantErr) {
					t.Errorf("error = %v, want %q", err, tc.wantErr)
				}
				if tc.wantIs != nil && !errors.Is(err, tc.wantIs) {
					t.Errorf("error %v does not match %v", err, tc.wantIs)
				}
				var unpublished *UnpublishedError
				if errors.As(err, &unpublished) != (tc.wantCommit != "") {
					t.Fatalf("error %v: an UnpublishedError is wanted exactly when the write named its commit and the sync failed", err)
				}
				if unpublished == nil && tc.wantIs != nil && tc.writeErr == nil && tc.repo.fetchErr == nil && err != tc.wantIs {
					t.Errorf("error = %v, want %v itself", err, tc.wantIs)
				}
				if unpublished != nil && (unpublished.Commit != tc.wantCommit || unpublished.TxID != tc.wantTxID) {
					t.Errorf("unpublished = commit %q tx %q, want %q and %q", unpublished.Commit, unpublished.TxID, tc.wantCommit, tc.wantTxID)
				}
				if tc.wantLog != nil && !slices.Equal(repo.log, tc.wantLog) {
					t.Errorf("calls = %q\n   want %q", repo.log, tc.wantLog)
				}
				if withProgress {
					wantStages := []Stage{StageFetch, StageSync}[:min(1+writes, 2)]
					if tc.writeErr != nil {
						wantStages = wantStages[:1]
					}
					if !slices.Equal(stages, wantStages) {
						t.Errorf("stages = %v, want %v", stages, wantStages)
					}
				}
			})
		}
	}
}
