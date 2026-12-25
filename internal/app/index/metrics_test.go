package index

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

func TestMetricsObserverRecordsTxAndDuration(t *testing.T) {
	metrics := NewMetrics()
	metrics.OnTxApplied(TxEvent{Collection: "users", Op: "put"})
	metrics.OnTxApplied(TxEvent{Collection: "users", Op: "delete"})
	metrics.OnTxApplied(TxEvent{Collection: "orders", Op: "put"})
	metrics.OnSyncDuration(0.42)
	metrics.OnSyncError("users", "missing_document")
	metrics.OnSyncSuccess(SyncResult{UniqueViolations: 2})

	srv, err := metrics.Server(ServerConfig{Addr: "127.0.0.1:0"})
	if err != nil {
		t.Fatalf("Server(): %v", err)
	}
	_ = srv // we only need to confirm construction succeeds for loopback addr
}

func TestMetricsServerRejectsPublicBindByDefault(t *testing.T) {
	metrics := NewMetrics()
	if _, err := metrics.Server(ServerConfig{Addr: "0.0.0.0:9090"}); !errors.Is(err, ErrPublicBindRefused) {
		t.Fatalf("expected ErrPublicBindRefused, got %v", err)
	}
	if _, err := metrics.Server(ServerConfig{Addr: "example.com:9090"}); !errors.Is(err, ErrPublicBindRefused) {
		t.Fatalf("expected ErrPublicBindRefused for non-loopback host, got %v", err)
	}
	if _, err := metrics.Server(ServerConfig{Addr: "0.0.0.0:9090", AllowPublic: true}); err != nil {
		t.Fatalf("expected AllowPublic to bypass loopback check, got %v", err)
	}
}

func TestMetricsServerResolvesAutoToLoopback(t *testing.T) {
	srv, err := NewMetrics().Server(ServerConfig{Addr: "auto"})
	if err != nil {
		t.Fatalf("Server(auto): %v", err)
	}
	if srv.Addr != "127.0.0.1:9090" {
		t.Fatalf("auto should resolve to 127.0.0.1:9090, got %s", srv.Addr)
	}
}

func TestMetricsRunServerExposesPrometheusEndpoint(t *testing.T) {
	metrics := NewMetrics()
	metrics.OnTxApplied(TxEvent{Collection: "users", Op: "put"})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	addr, stop, err := metrics.RunServer(ctx, ServerConfig{Addr: "127.0.0.1:0"}, nil)
	if err != nil {
		t.Fatalf("RunServer: %v", err)
	}
	defer func() { _ = stop() }()

	deadline := time.Now().Add(2 * time.Second)
	var body string
	for time.Now().Before(deadline) {
		resp, err := http.Get("http://" + addr + "/metrics")
		if err == nil {
			defer func() { _ = resp.Body.Close() }()
			data, _ := io.ReadAll(resp.Body)
			body = string(data)
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !strings.Contains(body, "ledgerdb_tx_applied_total") {
		t.Fatalf("expected ledgerdb_tx_applied_total in /metrics response, got: %s", body)
	}
	if !strings.Contains(body, `collection="users"`) {
		t.Fatalf("expected collection label, got: %s", body)
	}
}

func TestAuditLoggerWritesJSONLines(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "audit.jsonl")
	logger, err := NewAuditLogger(AuditOptions{Path: path})
	if err != nil {
		t.Fatalf("NewAuditLogger: %v", err)
	}
	logger.OnTxApplied(TxEvent{TxID: "t1", Collection: "users", DocID: "u1", Op: "put"})
	logger.OnTxApplied(TxEvent{TxID: "t2", Collection: "users", DocID: "u1", Op: "delete"})
	if err := logger.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	contents, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read audit log: %v", err)
	}
	lines := strings.Split(strings.TrimRight(string(contents), "\n"), "\n")
	if len(lines) != 2 {
		t.Fatalf("expected 2 audit records, got %d: %q", len(lines), contents)
	}
	for _, line := range lines {
		if !strings.Contains(line, `"actor":"index-watch"`) {
			t.Fatalf("missing actor in line: %s", line)
		}
		if !strings.Contains(line, `"tx_id":`) {
			t.Fatalf("missing tx_id in line: %s", line)
		}
	}
}

func TestAuditLoggerRejectsEmptyPath(t *testing.T) {
	if _, err := NewAuditLogger(AuditOptions{Path: ""}); err == nil {
		t.Fatalf("expected error for empty path")
	}
}

func TestCombinedObserverFansOut(t *testing.T) {
	a := &countingObserver{}
	b := &countingObserver{}
	observer := NewCombinedObserver(a, nil, b)
	if observer == nil {
		t.Fatal("expected combined observer")
	}
	observer.OnTxApplied(TxEvent{Collection: "c"})
	observer.OnSyncError("c", "r")
	observer.OnSyncDuration(0.1)
	observer.OnSyncSuccess(SyncResult{Commits: 2})

	for _, observer := range []*countingObserver{a, b} {
		if observer.txEvents != 1 || observer.errs != 1 || observer.durations != 1 || observer.successes != 1 {
			t.Fatalf("observer not invoked once: %+v", observer)
		}
	}
}

func TestNewCombinedObserverReturnsNilWhenEmpty(t *testing.T) {
	if observer := NewCombinedObserver(nil, nil); observer != nil {
		t.Fatalf("expected nil for all-nil inputs, got %T", observer)
	}
}

func TestNewCombinedObserverUnwrapsSingle(t *testing.T) {
	only := &countingObserver{}
	if observer := NewCombinedObserver(only, nil); observer != only {
		t.Fatalf("expected single observer to be returned unwrapped")
	}
}

func TestClassifyErr(t *testing.T) {
	cases := map[error]string{
		nil:                       "",
		context.Canceled:          "canceled",
		ErrCommitNotFound:         "commit_not_found",
		ErrFetchUnavailable:       "fetch_unavailable",
		ErrMissingDocument:        "missing_document",
		ErrPatchUnsupported:       "patch_unsupported",
		ErrStateUnavailable:       "state_unavailable",
		ErrMergeCommitUnsupported: "merge_unsupported",
		errors.New("boom"):        "other",
	}
	for err, want := range cases {
		if got := classifyErr(err); got != want {
			t.Fatalf("classifyErr(%v) = %q, want %q", err, got, want)
		}
	}
}

type countingObserver struct {
	txEvents  int
	errs      int
	durations int
	successes int
}

func (c *countingObserver) OnTxApplied(TxEvent)        { c.txEvents++ }
func (c *countingObserver) OnSyncError(string, string) { c.errs++ }
func (c *countingObserver) OnSyncDuration(float64)     { c.durations++ }
func (c *countingObserver) OnSyncSuccess(SyncResult)   { c.successes++ }

// fakeClock is a manually advanced clock for lag assertions.
type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// gaugeValue reads a gauge from the registry the way a scrape would.
func gaugeValue(t *testing.T, metrics *Metrics, name string) float64 {
	t.Helper()
	families, err := metrics.Registry().Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
		if len(family.GetMetric()) != 1 || family.GetMetric()[0].GetGauge() == nil {
			t.Fatalf("metric %s is not a single gauge", name)
		}
		return family.GetMetric()[0].GetGauge().GetValue()
	}
	t.Fatalf("metric %s not registered", name)
	return 0
}

func TestMetricsReplicationLagMeasuresTimeSinceLastCatchUp(t *testing.T) {
	clock := &fakeClock{now: time.Unix(1_700_000_000, 0)}
	metrics := newMetrics(clock.Now)

	clock.Advance(30 * time.Second)
	if got := gaugeValue(t, metrics, "ledgerdb_replication_lag_seconds"); got != 30 {
		t.Fatalf("before the first success the lag counts from start, got %v", got)
	}

	metrics.OnSyncSuccess(SyncResult{Commits: 3})
	if got := gaugeValue(t, metrics, "ledgerdb_replication_lag_seconds"); got != 0 {
		t.Fatalf("a successful sync catches up, got lag %v", got)
	}

	// Failing syncs do not catch up: the lag keeps growing whatever was
	// fetched, and so does it while the watcher is idle between polls.
	clock.Advance(10 * time.Second)
	metrics.OnSyncError("", "other")
	clock.Advance(15 * time.Second)
	if got := gaugeValue(t, metrics, "ledgerdb_replication_lag_seconds"); got != 25 {
		t.Fatalf("expected 25s of lag after failures, got %v", got)
	}

	metrics.OnSyncSuccess(SyncResult{})
	if got := gaugeValue(t, metrics, "ledgerdb_replication_lag_seconds"); got != 0 {
		t.Fatalf("an idle successful sync is caught up too, got %v", got)
	}
}

func TestMetricsLastSuccessAndUniqueViolations(t *testing.T) {
	clock := &fakeClock{now: time.Unix(1_700_000_000, 500_000_000)}
	metrics := newMetrics(clock.Now)

	if got := gaugeValue(t, metrics, "ledgerdb_index_last_success_timestamp_seconds"); got != 0 {
		t.Fatalf("expected no success yet, got %v", got)
	}
	metrics.OnSyncSuccess(SyncResult{UniqueViolations: 3})
	if got := gaugeValue(t, metrics, "ledgerdb_index_last_success_timestamp_seconds"); got != 1_700_000_000.5 {
		t.Fatalf("unexpected last success timestamp %v", got)
	}
	if got := gaugeValue(t, metrics, "ledgerdb_index_unique_violations"); got != 3 {
		t.Fatalf("unexpected unique violations %v", got)
	}

	clock.Advance(time.Minute)
	metrics.OnSyncError("", "other")
	if got := gaugeValue(t, metrics, "ledgerdb_index_last_success_timestamp_seconds"); got != 1_700_000_000.5 {
		t.Fatalf("errors must not move the last success, got %v", got)
	}
	metrics.OnSyncSuccess(SyncResult{})
	if got := gaugeValue(t, metrics, "ledgerdb_index_unique_violations"); got != 0 {
		t.Fatalf("resolved violations must clear the gauge, got %v", got)
	}
}

func TestAuditLoggerDashWritesToInjectedStdout(t *testing.T) {
	var out bytes.Buffer
	logger, err := NewAuditLogger(AuditOptions{Path: "-", Stdout: &out})
	if err != nil {
		t.Fatalf("NewAuditLogger: %v", err)
	}
	logger.OnTxApplied(TxEvent{TxID: "t1", Collection: "users", DocID: "u1", Op: "put"})
	if err := logger.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if !strings.Contains(out.String(), `"tx_id":"t1"`) {
		t.Fatalf("expected the record on the injected writer, got %q", out.String())
	}
}

// TestSyncDurationBucketsReachMinutes: a sync over 10 s used to land in +Inf
// only (Prometheus' default buckets), so histogram_quantile and alerts on
// slow syncs could not see it. The default buckets stay, so existing queries
// keep their series.
func TestSyncDurationBucketsReachMinutes(t *testing.T) {
	metrics := NewMetrics()
	metrics.OnSyncDuration(45)
	families, err := metrics.Registry().Gather()
	if err != nil {
		t.Fatalf("Gather: %v", err)
	}
	for _, family := range families {
		if family.GetName() != "ledgerdb_index_sync_duration_seconds" {
			continue
		}
		bounds := map[float64]uint64{}
		for _, bucket := range family.GetMetric()[0].GetHistogram().GetBucket() {
			bounds[bucket.GetUpperBound()] = bucket.GetCumulativeCount()
		}
		for _, def := range prometheus.DefBuckets {
			if _, ok := bounds[def]; !ok {
				t.Errorf("default bucket %v is gone", def)
			}
		}
		if bounds[30] != 0 || bounds[60] != 1 || bounds[600] != 1 {
			t.Fatalf("a 45 s sync must fall between the 30 s and 60 s buckets, got %v", bounds)
		}
		return
	}
	t.Fatal("ledgerdb_index_sync_duration_seconds not registered")
}
