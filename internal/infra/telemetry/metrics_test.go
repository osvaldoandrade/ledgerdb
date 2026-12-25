package telemetry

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

	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
	"github.com/prometheus/client_golang/prometheus"
)

// TestMetricsObserverRecordsTxAndDuration drives every observer callback and
// checks that a server can still be built for a loopback address.
func TestMetricsObserverRecordsTxAndDuration(t *testing.T) {
	metrics := NewMetrics()
	metrics.OnTxApplied(indexapp.TxEvent{Collection: "users", Op: "put"})
	metrics.OnTxApplied(indexapp.TxEvent{Collection: "users", Op: "delete"})
	metrics.OnTxApplied(indexapp.TxEvent{Collection: "orders", Op: "put"})
	metrics.OnSyncDuration(0.42)
	metrics.OnSyncError("users", "missing_document")
	metrics.OnSyncSuccess(indexapp.SyncResult{UniqueViolations: 2})

	srv, err := metrics.Server(ServerConfig{Addr: "127.0.0.1:0"})
	if err != nil {
		t.Fatalf("Server(): %v", err)
	}
	_ = srv // we only need to confirm construction succeeds for loopback addr
}

// TestMetricsServerRejectsPublicBindByDefault checks that a host that is not
// loopback is refused with ErrPublicBindRefused unless AllowPublic is set.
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

// TestMetricsServerResolvesAutoToLoopback checks that the address "auto"
// becomes 127.0.0.1:9090.
func TestMetricsServerResolvesAutoToLoopback(t *testing.T) {
	srv, err := NewMetrics().Server(ServerConfig{Addr: "auto"})
	if err != nil {
		t.Fatalf("Server(auto): %v", err)
	}
	if srv.Addr != "127.0.0.1:9090" {
		t.Fatalf("auto should resolve to 127.0.0.1:9090, got %s", srv.Addr)
	}
}

// TestMetricsRunServerExposesPrometheusEndpoint checks that RunServer serves
// the collectors, with their labels, over a real socket.
func TestMetricsRunServerExposesPrometheusEndpoint(t *testing.T) {
	metrics := NewMetrics()
	metrics.OnTxApplied(indexapp.TxEvent{Collection: "users", Op: "put"})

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

// TestAuditLoggerWritesJSONLines checks that every applied tx becomes one
// line of the file, with its tx id and the watch command as actor.
func TestAuditLoggerWritesJSONLines(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "audit.jsonl")
	logger, err := NewAuditLogger(AuditOptions{Path: path})
	if err != nil {
		t.Fatalf("NewAuditLogger: %v", err)
	}
	logger.OnTxApplied(indexapp.TxEvent{TxID: "t1", Collection: "users", DocID: "u1", Op: "put"})
	logger.OnTxApplied(indexapp.TxEvent{TxID: "t2", Collection: "users", DocID: "u1", Op: "delete"})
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

// TestAuditLoggerRejectsEmptyPath checks that a logger needs a destination.
func TestAuditLoggerRejectsEmptyPath(t *testing.T) {
	if _, err := NewAuditLogger(AuditOptions{Path: ""}); err == nil {
		t.Fatalf("expected error for empty path")
	}
}

// fakeClock is a manually advanced clock: the metrics tests read the lag and
// the time of the last success from it, the audit tests the "ts" of their
// records.
//
// Concurrency: safe for concurrent use; Now and Advance take mu, because a
// scrape over a socket (RunServer) reads the clock on the server's
// goroutine, not the test's.
type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

// Now returns the clock's time; any goroutine may call it.
func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

// Advance moves the clock by d, backwards when d is negative.
func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// gaugeValue reads a gauge from the registry the way a scrape would. It
// fails the test when name is not registered or is not a single gauge.
//
// Time: O(f) | Space: O(f), where f is the number of metric families, all
// of which Gather collects.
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

// TestMetricsReplicationLagMeasuresTimeSinceLastCatchUp checks that the lag
// counts from the creation of Metrics until the first success, drops to zero
// on every success, and keeps growing while syncs fail.
func TestMetricsReplicationLagMeasuresTimeSinceLastCatchUp(t *testing.T) {
	clock := &fakeClock{now: time.Unix(1_700_000_000, 0)}
	metrics := newMetrics(clock.Now)

	clock.Advance(30 * time.Second)
	if got := gaugeValue(t, metrics, "ledgerdb_replication_lag_seconds"); got != 30 {
		t.Fatalf("before the first success the lag counts from start, got %v", got)
	}

	metrics.OnSyncSuccess(indexapp.SyncResult{Commits: 3})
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

	metrics.OnSyncSuccess(indexapp.SyncResult{})
	if got := gaugeValue(t, metrics, "ledgerdb_replication_lag_seconds"); got != 0 {
		t.Fatalf("an idle successful sync is caught up too, got %v", got)
	}
}

// TestMetricsLastSuccessAndUniqueViolations checks that only a successful
// sync moves the last-success timestamp and sets the unique violation gauge,
// back to zero once the violations are resolved.
func TestMetricsLastSuccessAndUniqueViolations(t *testing.T) {
	clock := &fakeClock{now: time.Unix(1_700_000_000, 500_000_000)}
	metrics := newMetrics(clock.Now)

	if got := gaugeValue(t, metrics, "ledgerdb_index_last_success_timestamp_seconds"); got != 0 {
		t.Fatalf("expected no success yet, got %v", got)
	}
	metrics.OnSyncSuccess(indexapp.SyncResult{UniqueViolations: 3})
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
	metrics.OnSyncSuccess(indexapp.SyncResult{})
	if got := gaugeValue(t, metrics, "ledgerdb_index_unique_violations"); got != 0 {
		t.Fatalf("resolved violations must clear the gauge, got %v", got)
	}
}

// TestAuditLoggerDashWritesToInjectedStdout checks that "-" writes to the
// stream the options give, not to the process's stdout.
func TestAuditLoggerDashWritesToInjectedStdout(t *testing.T) {
	var out bytes.Buffer
	logger, err := NewAuditLogger(AuditOptions{Path: "-", Stdout: &out})
	if err != nil {
		t.Fatalf("NewAuditLogger: %v", err)
	}
	logger.OnTxApplied(indexapp.TxEvent{TxID: "t1", Collection: "users", DocID: "u1", Op: "put"})
	if err := logger.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if !strings.Contains(out.String(), `"tx_id":"t1"`) {
		t.Fatalf("expected the record on the injected writer, got %q", out.String())
	}
}

// TestSyncDurationBucketsReachMinutes checks that a sync of 45 s falls
// between the 30 s and 60 s buckets and that every default bucket is still
// there. A sync over 10 s used to land in +Inf only (Prometheus' default
// buckets), so histogram_quantile and alerts on slow syncs could not see
// it; the default buckets stay, so existing queries keep their series.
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
