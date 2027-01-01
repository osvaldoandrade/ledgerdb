package telemetry

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil"
	"github.com/osvaldoandrade/ledgerdb/internal/testutil/fakes"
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

// gaugeValue reads a gauge from the families a scrape reports (gather). It
// fails the test when name is not reported or is not a single gauge.
//
// Time: O(s) | Space: O(s), where s is the number of series, all of which
// gather copies.
func gaugeValue(t *testing.T, metrics *Metrics, name string) float64 {
	t.Helper()
	for _, family := range metrics.gather() {
		if family.name != name {
			continue
		}
		if len(family.series) != 1 || family.kind != gaugeKind {
			t.Fatalf("metric %s is not a single gauge", name)
		}
		return family.series[0].value
	}
	t.Fatalf("metric %s not registered", name)
	return 0
}

// TestMetricsReplicationLagMeasuresTimeSinceLastCatchUp checks that the lag
// counts from the creation of Metrics until the first success, drops to zero
// on every success, and keeps growing while syncs fail.
func TestMetricsReplicationLagMeasuresTimeSinceLastCatchUp(t *testing.T) {
	clock := fakes.NewManualClock(time.Unix(1_700_000_000, 0))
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
	clock := fakes.NewManualClock(time.Unix(1_700_000_000, 500_000_000))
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

// TestMetricsConcurrentUpdatesAndScrapes runs the observer methods on many
// goroutines while others scrape, under the race detector in the gate, and
// checks that no update is lost.
func TestMetricsConcurrentUpdatesAndScrapes(t *testing.T) {
	metrics := NewMetrics()
	srv, err := metrics.Server(ServerConfig{Addr: "127.0.0.1:0"})
	if err != nil {
		t.Fatalf("Server: %v", err)
	}
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Go(func() {
			for i := range 500 {
				metrics.OnTxApplied(indexapp.TxEvent{Collection: "c" + strconv.Itoa((g+i)%5)})
				metrics.OnSyncError("", "other")
				metrics.OnSyncDuration(float64(i) / 100)
				metrics.OnSyncSuccess(indexapp.SyncResult{UniqueViolations: i})
			}
		})
		wg.Go(func() {
			for range 20 {
				rec := httptest.NewRecorder()
				srv.Handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
			}
		})
	}
	testutil.WaitGroup(t, "the observers and the scrapers", &wg)
	var applied float64
	for _, family := range metrics.gather() {
		switch family.name {
		case "ledgerdb_tx_applied_total":
			for _, s := range family.series {
				applied += s.value
			}
		case "ledgerdb_sync_errors_total":
			if family.series[0].value != 4000 {
				t.Errorf("sync errors = %v, want 4000", family.series[0].value)
			}
		case "ledgerdb_index_sync_duration_seconds":
			if family.series[0].count != 4000 {
				t.Errorf("observations = %v, want 4000", family.series[0].count)
			}
		}
	}
	if applied != 4000 {
		t.Fatalf("applied = %v, want 4000", applied)
	}
}

// TestMetricsHistogramSnapshotsAreWhole observes 1 s on several goroutines
// while another gathers again and again, and checks that every snapshot of
// the histogram is whole, as client_golang's were: its sum, its buckets and
// its count describe the same observations (sum equals count, the buckets
// below 1 s are empty, the others hold every observation), and none is lost
// at the end. The histogram takes no lock to observe, so this is what its
// two halves must guarantee.
func TestMetricsHistogramSnapshotsAreWhole(t *testing.T) {
	metrics := NewMetrics()
	stop := make(chan struct{})
	var observers, gatherer sync.WaitGroup
	for range 4 {
		observers.Go(func() {
			for range 20_000 {
				metrics.OnSyncDuration(1)
			}
		})
	}
	snapshots := 0
	gatherer.Go(func() {
		for {
			select {
			case <-stop:
				return
			default:
			}
			s := syncDurationOf(metrics)
			snapshots++
			for i, bound := range s.bounds {
				want := s.count
				if bound < 1 {
					want = 0
				}
				if s.counts[i] != want {
					t.Errorf("bucket %v holds %d of %d observations of 1 s", bound, s.counts[i], s.count)
					return
				}
			}
			if s.sum != float64(s.count) {
				t.Errorf("sum %v of %d observations of 1 s", s.sum, s.count)
				return
			}
		}
	})
	testutil.WaitGroup(t, "the observers", &observers)
	close(stop)
	testutil.WaitGroup(t, "the goroutine that scrapes", &gatherer)
	if s := syncDurationOf(metrics); s.count != 80_000 || s.sum != 80_000 {
		t.Fatalf("after the observers: count %d, sum %v, want 80000 (%d snapshots taken)", s.count, s.sum, snapshots)
	}
}

// syncDurationOf returns the series of the sync duration histogram of m as
// a scrape reports it now, or an empty series when gather has none (which
// the callers' checks then report).
func syncDurationOf(m *Metrics) series {
	for _, family := range m.gather() {
		if family.name == "ledgerdb_index_sync_duration_seconds" {
			return family.series[0]
		}
	}
	return series{}
}

// TestSyncDurationBucketsReachMinutes checks that a sync of 45 s falls
// between the 30 s and 60 s buckets and that every default bucket is still
// there. A sync over 10 s used to land in +Inf only (Prometheus' default
// buckets), so histogram_quantile and alerts on slow syncs could not see
// it; the default buckets stay, so existing queries keep their series.
func TestSyncDurationBucketsReachMinutes(t *testing.T) {
	metrics := NewMetrics()
	metrics.OnSyncDuration(45)
	for _, family := range metrics.gather() {
		if family.name != "ledgerdb_index_sync_duration_seconds" {
			continue
		}
		bounds := map[float64]uint64{}
		histogram := family.series[0]
		for i, bound := range histogram.bounds {
			bounds[bound] = histogram.counts[i]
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

// TestRunServerStopWaitsForTheServingGoroutine checks that RunServer owns
// the goroutine it starts to the end: when stop returns, that goroutine has
// ended, on every one of many servers. It is looked for among the stacks of
// all goroutines, by the function RunServer starts it with. stop used to
// return as soon as the listener was closed, with the goroutine still on
// its way out of Serve: a watch that ended could leave it behind.
func TestRunServerStopWaitsForTheServingGoroutine(t *testing.T) {
	const goroutine, serve = "telemetry.(*Metrics).RunServer.func", "net/http.(*Server).Serve("
	stacks := func() string {
		buf := make([]byte, 1<<20)
		return string(buf[:runtime.Stack(buf, true)])
	}
	serving := func() bool { return strings.Contains(stacks(), goroutine) }
	// The goroutine tells stop that it is done in its last statement, so a
	// stop that returned may still find it on that line, past Serve.
	inServe := func() bool {
		for stack := range strings.SplitSeq(stacks(), "\n\n") {
			if strings.Contains(stack, goroutine) && strings.Contains(stack, serve) {
				return true
			}
		}
		return false
	}
	if serving() {
		t.Fatal("a goroutine of RunServer runs before the test starts one")
	}
	for round := range 200 {
		_, stop, err := NewMetrics().RunServer(context.Background(), ServerConfig{Addr: "127.0.0.1:0"}, nil)
		if err != nil {
			t.Fatalf("RunServer: %v", err)
		}
		if !serving() {
			t.Fatalf("round %d: no goroutine of RunServer is found while the server runs: the test looks for the wrong function", round)
		}
		if err := stop(); err != nil {
			t.Fatalf("stop: %v", err)
		}
		if inServe() {
			t.Fatalf("round %d: stop returned while the goroutine that serves was still in Serve", round)
		}
	}
}
