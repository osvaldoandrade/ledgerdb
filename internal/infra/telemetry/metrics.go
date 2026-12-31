package telemetry

import (
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"net/http"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
)

// Metrics holds the Prometheus metrics of `ledgerdb index watch`,
// implements indexapp.Observer so the SyncService can drive them with
// per-tx events, and serves them on /metrics (Server, RunServer; the
// formats are in scrape.go and format.go).
//
// Metrics is opt-in: it is constructed only when --metrics-addr is provided
// on the watch command. Each Metrics owns its series, and nothing is shared
// between two of them, which keeps the CLI well behaved when embedded or
// invoked repeatedly in tests.
//
// Invariants: what a scraper receives is what client_golang (v1.25) and its
// promhttp handler served for the same collectors, byte for byte: the
// families, their names, help texts, types, labels and buckets, the series
// a family has (a labelled counter has a series for each combination of
// label values seen, created on first use), and the formats, headers and
// status codes of scrape.go. The characterization tests pin the text of a
// scrape, and the differential tests compare every response with what
// client_golang serves. One departure: a label value that is not valid
// UTF-8, on which client_golang panicked, is reported in a valid form (see
// inc), so every label value of a scrape is valid UTF-8.
// Concurrency: safe for concurrent use. mu guards the counters, the gauges
// and the catch-up time: an observer method holds it for a few field
// updates, a scrape only while gather copies the series, so neither waits
// on I/O. The histogram takes no lock to observe (see histogram).
// Why not client_golang: Go runs the init of every package a binary links,
// so client_golang's would run in every CLI process, although only `index
// watch --metrics-addr` serves metrics: about 550 allocations and 117 KB at
// start, and 0.4 ms and 1 MiB of peak memory per process, in a release build
// on darwin/arm64. So it is not linked, and this adapter implements the
// little of it that the endpoint needs.
type Metrics struct {
	clock        func() time.Time // time.Now, or a manual clock in tests
	gzips        sync.Pool        // *gzip.Writer, reused across compressed scrapes as promhttp did
	syncDuration histogram        // ledgerdb_index_sync_duration_seconds; gather holds mu to read it

	mu sync.Mutex // guards every field below
	// caughtUpAt is when the index last caught up with the head it observed:
	// the end of the last successful sync, or the creation of Metrics before
	// the first one.
	caughtUpAt       time.Time
	lastSuccess      float64  // ledgerdb_index_last_success_timestamp_seconds
	uniqueViolations float64  // ledgerdb_index_unique_violations
	casRetries       counters // ledgerdb_cas_retries_observed_total: deprecated, always 0
	syncErrors       counters // ledgerdb_sync_errors_total{collection,reason}
	txApplied        counters // ledgerdb_tx_applied_total{collection}
	// handlerErrors is promhttp_metric_handler_errors_total{cause}, nil until
	// the first Server call registers it, as promhttp registered it.
	handlerErrors counters
}

// counters is a counter family: one series per combination of label values,
// each created the first time it is incremented (as client_golang's
// CounterVec created its children). A key holds the values in the order of
// the family's label names and leaves the unused places empty; a family
// without labels keeps its one series under the empty key.
type counters map[[2]string]*counter

// counter is one series of a counter family.
type counter struct {
	value   uint64    // increments since the series was created
	created time.Time // when it was created: its created timestamp in the protobuf formats
}

// histogram is a histogram with fixed buckets that an observation updates
// without a lock and a scrape reads whole, with client_golang's scheme of
// two halves: observations go to the hot half, and a scrape makes the other
// half hot, waits for the observations still writing to the old one, reads
// it, and adds it into the new hot half, so that the hot half always ends
// up holding every observation.
//
// Invariants: countAndHot counts the observations begun, in its low 63
// bits, and its top bit names the hot half. Outside snapshot the other half
// is zero. An observation adds to the sum of its half, then to its bucket,
// so once the buckets of a half add up to the observations begun in it,
// its sum holds them all too.
// Concurrency: observe may run on any number of goroutines at once, and at
// once with snapshot; two snapshots must not run at once.
// Why not Metrics.mu: an observation under the lock took longer (15 ns on
// darwin/arm64) than client_golang's lock-free one (14 ns). This one makes
// three atomic operations, one fewer than client_golang, which kept a count
// of its own besides the buckets, and takes 12 ns.
type histogram struct {
	bounds      []float64        // upper bounds of the buckets, increasing; a bound is inclusive
	countAndHot atomic.Uint64    // observations begun, and the hot half in the top bit
	halves      [2]histogramHalf // the hot half and the other
	created     time.Time        // when the histogram was created: its created timestamp
}

// histogramHalf is the counts of one half of a histogram.
type histogramHalf struct {
	sum     atomic.Uint64   // the bits of the float64 sum of the half's observations, from +0
	buckets []atomic.Uint64 // observations per bucket, not cumulative; the last, past the bounds, has NaN and those above every bound
}

// kind is the type of a metric family. Its value is the type's number in the
// protobuf format (io.prometheus.client.MetricType), which the encoders
// write as it is.
type kind int32

const (
	counterKind   kind = 0
	gaugeKind     kind = 1
	histogramKind kind = 4
)

// String returns the name of the kind on the TYPE line of the text format.
func (k kind) String() string {
	return [...]string{counterKind: "counter", gaugeKind: "gauge", histogramKind: "histogram"}[k]
}

// family is one metric family of a scrape, as plain values: what the
// encoders of format.go write and what the tests read.
//
// Invariants: name, help and labels are fixed by gather; the names, those of
// the labels included, are valid in the legacy Prometheus syntax, so no
// format quotes or escapes them. labels is sorted, as client_golang sorted
// label pairs by name. series is not empty and is sorted by label values,
// which are valid UTF-8.
type family struct {
	name, help string
	kind       kind
	labels     []string // label names
	series     []series
}

// series is one series of a family: its label values and its sample.
type series struct {
	values  []string  // label values, one per name of family.labels
	value   float64   // the sample of a counter or a gauge
	created time.Time // counters and histograms: when the series was created; zero for a gauge
	bounds  []float64 // histograms: the upper bounds of the buckets
	counts  []uint64  // histograms: the cumulative count of each bucket, one per bound
	count   uint64    // histograms: the number of observations
	sum     float64   // histograms: their sum
}

// syncDurationBuckets returns the upper bounds, in seconds, of the buckets
// of ledgerdb_index_sync_duration_seconds: Prometheus' default buckets (5 ms
// to 10 s) followed by longer ones. An initial sync or a catch-up after
// downtime takes minutes, and with the default buckets alone every sync over
// 10 s would fall into +Inf, so an alert on slow syncs could never fire.
//
// Guarantees: a new slice on every call. The histogram keeps the slice it
// is given, so each Metrics owns its bounds and no package-level slice can
// change under a histogram. Dashboards and alerts are written against these
// bounds, and the characterization tests pin them.
func syncDurationBuckets() []float64 {
	return []float64{.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60, 120, 300, 600}
}

// NewMetrics returns a Metrics with no series beyond those of a fresh
// process (see gather). Construction does not bind any sockets; call
// (*Metrics).Server to obtain an HTTP server.
//
// Concurrency: safe from any goroutine; every call builds its own series.
func NewMetrics() *Metrics {
	return newMetrics(time.Now)
}

// newMetrics builds a Metrics that reads the time from clock: for the
// replication lag, the last-success timestamp and the created timestamps of
// its series. The lag counts from this call until the first successful
// sync, and the deprecated counter and the histogram are created now, as
// client_golang created its collectors in the constructor.
//
// Requires: clock may be called from the sync loop and a scrape at once
// (time.Now may).
// Guarantees: what dashboards and alerts are written against stays as it
// is; the characterization tests pin the full text of a scrape.
// Concurrency: safe from any goroutine.
// Why the clock is a parameter: tests drive a manual clock, so the lag and
// the timestamps can be pinned exactly; NewMetrics passes time.Now.
func newMetrics(clock func() time.Time) *Metrics {
	now := clock()
	bounds := syncDurationBuckets()
	return &Metrics{
		clock: clock,
		gzips: sync.Pool{New: func() any { return gzip.NewWriter(nil) }},
		syncDuration: histogram{bounds: bounds, created: now, halves: [2]histogramHalf{
			{buckets: make([]atomic.Uint64, len(bounds)+1)},
			{buckets: make([]atomic.Uint64, len(bounds)+1)},
		}},
		caughtUpAt: now,
		casRetries: counters{{}: {created: now}},
		syncErrors: counters{},
		txApplied:  counters{},
	}
}

// OnTxApplied increments ledgerdb_tx_applied_total for the tx's collection,
// "unknown" when the event has none, so that every series stays queryable.
// A collection name that is not valid UTF-8 is counted under a valid label
// value (see inc).
//
// Concurrency: safe from any goroutine; it takes mu.
//
// Time: O(c) | Space: O(1), plus one series the first time a collection is
// seen, where c is the length of the collection name.
func (m *Metrics) OnTxApplied(event indexapp.TxEvent) {
	collection := event.Collection
	if collection == "" {
		collection = "unknown"
	}
	m.inc(m.txApplied, [2]string{collection})
}

// OnSyncError increments ledgerdb_sync_errors_total. Empty collection or
// reason values are normalized to non-empty placeholders ("_" and
// "unknown") so the metric is always queryable, and values that are not
// valid UTF-8 are made valid (see inc).
//
// Concurrency: safe from any goroutine; it takes mu.
//
// Time: O(c + r) | Space: O(1), plus one series the first time a pair of
// collection and reason is seen, where c and r are their lengths.
func (m *Metrics) OnSyncError(collection, reason string) {
	if collection == "" {
		collection = "_"
	}
	if reason == "" {
		reason = "unknown"
	}
	m.inc(m.syncErrors, [2]string{collection, reason})
}

// inc adds one to the series of c that key names, and creates it first,
// with the clock's time as its creation, the first time the key is seen.
//
// Guarantees: every key of c is valid UTF-8. A key that is not is counted
// under its valid form, each run of invalid bytes replaced by U+FFFD
// (strings.ToValidUTF8), so that the exposition stays parseable and one
// name always lands in one series; names that differ only in their invalid
// bytes, or from a name with U+FFFD in their place, share it. A valid key
// is counted as it is.
// Concurrency: takes mu.
// Why the replacement: a collection name that is not UTF-8 is valid in
// LedgerDB (domain.IsValidCollectionName), and Prometheus refuses such a
// label value; client_golang panics on it, which would end `index watch`.
// Why only when the key is missing: only valid keys are stored, so a valid
// key that exists is found at once, and an invalid one never is.
//
// Time: O(k) | Space: O(1), plus one series for a new key and a copy of
// the values of an invalid one, where k is the length of the key's values.
func (m *Metrics) inc(c counters, key [2]string) {
	m.mu.Lock()
	s := c[key]
	if s == nil {
		for i, value := range key {
			key[i] = strings.ToValidUTF8(value, "\uFFFD")
		}
		if s = c[key]; s == nil {
			s = &counter{created: m.clock()}
			c[key] = s
		}
	}
	s.value++
	m.mu.Unlock()
}

// OnSyncDuration observes a sync iteration's wall time, in seconds (see
// histogram.observe).
//
// Concurrency: safe from any goroutine; it takes no lock.
//
// Time: O(b) | Space: O(1), where b is the number of buckets (16).
func (m *Metrics) OnSyncDuration(seconds float64) {
	m.syncDuration.observe(seconds)
}

// observe counts v in the first bucket whose bound it does not exceed (NaN
// and a value above the last bound in the bucket past the bounds, as
// client_golang counted them) and adds it to the sum, in the hot half.
//
// Concurrency: lock-free; see histogram.
//
// Time: O(b) | Space: O(1), where b is the number of buckets.
func (h *histogram) observe(v float64) {
	i := 0
	for i < len(h.bounds) && !(v <= h.bounds[i]) { // NaN fits under no bound
		i++
	}
	half := &h.halves[h.countAndHot.Add(1)>>63]
	addFloat(&half.sum, v)
	half.buckets[i].Add(1) // last: a snapshot waits for the buckets to add up
}

// addFloat adds v to the float64 whose bits a holds, atomically, as
// client_golang's atomicAddFloat did: the addition is retried until no other
// change of a came in between.
//
// Concurrency: lock-free; safe from any goroutine.
//
// Time: O(r) | Space: O(1), where r is the number of changes of a that
// race with it.
func addFloat(a *atomic.Uint64, v float64) {
	for {
		old := a.Load()
		if a.CompareAndSwap(old, math.Float64bits(math.Float64frombits(old)+v)) {
			return
		}
	}
}

// snapshot returns the histogram as a series of a scrape: every observation
// begun before it, with cumulative bucket counts, as client_golang's Write
// read them. It makes the other half hot, waits until the observations
// begun in the old hot half have all finished (its buckets add up to the
// count), reads that half, and adds it into the new hot half, resetting it.
//
// Requires: no other snapshot runs at once (gather holds Metrics.mu).
// Concurrency: observations keep going to the new hot half meanwhile; the
// wait yields the processor until the few that began before the switch
// have finished.
// Why the sum is added, not copied: the new hot half may already hold
// observations, so the sums add in the order client_golang added them.
//
// Time: O(b) | Space: O(b), plus the wait, where b is the number of
// buckets.
func (h *histogram) snapshot() series {
	n := h.countAndHot.Add(1 << 63)
	hot, old := &h.halves[n>>63], &h.halves[(^n)>>63]
	s := series{bounds: h.bounds, counts: make([]uint64, len(h.bounds)), count: n &^ (1 << 63), created: h.created}
	for {
		var done uint64
		for i := range old.buckets {
			done += old.buckets[i].Load()
		}
		if done == s.count {
			break
		}
		runtime.Gosched()
	}
	s.sum = math.Float64frombits(old.sum.Swap(0))
	addFloat(&hot.sum, s.sum)
	var cumulative uint64
	for i := range old.buckets {
		c := old.buckets[i].Swap(0)
		hot.buckets[i].Add(c)
		cumulative += c
		if i < len(s.counts) {
			s.counts[i] = cumulative
		}
	}
	return s
}

// OnSyncSuccess records that the index caught up with the head it observed:
// it resets ledgerdb_replication_lag_seconds and updates the last-success
// timestamp and the unique violation gauge.
//
// Concurrency: safe from any goroutine; it reads the clock, then takes mu,
// so a scrape sees the three values of one success together.
func (m *Metrics) OnSyncSuccess(result indexapp.SyncResult) {
	now := m.clock()
	m.mu.Lock()
	m.caughtUpAt = now
	m.lastSuccess = float64(now.UnixNano()) / float64(time.Second)
	m.uniqueViolations = float64(result.UniqueViolations)
	m.mu.Unlock()
}

// gather returns the families a scrape reports, in name order, with the
// values they hold now: what client_golang's Registry.Gather returned for
// these collectors. A counter family without any series is left out (the
// labelled counters until their first increment), and
// promhttp_metric_handler_errors_total is there once Server registered it.
// ledgerdb_replication_lag_seconds is computed here, at the scrape, so it
// keeps growing while syncs fail or hang, which is exactly when an alert on
// it must fire; a wall clock that steps back behind the last catch-up (NTP)
// reports 0, never a negative lag.
//
// Guarantees: the result shares nothing that m writes later; the bucket
// bounds, which never change, are shared.
// Concurrency: reads the clock, then holds mu while it copies the series,
// which also keeps two snapshots of the histogram from running at once.
//
// Time: O(s·log s + b) | Space: O(s + b), where s is the number of series
// and b the number of buckets.
func (m *Metrics) gather() []family {
	now := m.clock()
	m.mu.Lock()
	defer m.mu.Unlock()
	fams := make([]family, 0, 8)
	fams = appendCounters(fams, family{name: "ledgerdb_cas_retries_observed_total", help: "Deprecated: always 0, and removed in v0.5.0. index watch writes nothing, so it has no CAS retries to observe; a writer whose attempts run out exits 4 with retryable true."}, m.casRetries)
	fams = append(fams,
		gauge("ledgerdb_index_last_success_timestamp_seconds", "Unix time of the last successful index sync. Zero until the first success.", m.lastSuccess),
		family{name: "ledgerdb_index_sync_duration_seconds", help: "Wall time spent in a single index sync iteration.", kind: histogramKind,
			series: []series{m.syncDuration.snapshot()}},
		gauge("ledgerdb_index_unique_violations", "Duplicate keys recorded for unique index specs (table ledger_index_violations) after the last successful sync.", m.uniqueViolations),
		gauge("ledgerdb_replication_lag_seconds", "Seconds since the index last caught up with the head it observed (end of the last successful sync; process start before the first). Grows while syncs fail.", max(now.Sub(m.caughtUpAt).Seconds(), 0)))
	fams = appendCounters(fams, family{name: "ledgerdb_sync_errors_total", help: "Total errors encountered while syncing the index, labelled by collection and reason.", labels: []string{"collection", "reason"}}, m.syncErrors)
	fams = appendCounters(fams, family{name: "ledgerdb_tx_applied_total", help: "Total transactions applied to the SQLite index by ledgerdb index watch.", labels: []string{"collection"}}, m.txApplied)
	if m.handlerErrors != nil {
		fams = appendCounters(fams, family{name: "promhttp_metric_handler_errors_total", help: "Total number of internal errors encountered by the promhttp metric handler.", labels: []string{"cause"}}, m.handlerErrors)
	}
	return fams
}

// gauge returns the family of a gauge without labels and its one value.
func gauge(name, help string, value float64) family {
	return family{name: name, help: help, kind: gaugeKind, series: []series{{value: value}}}
}

// appendCounters appends f, a counter family with its name, help and label
// names, to fams with one series per counter of c, sorted by label values as
// client_golang sorted them; it appends nothing when c is empty.
//
// Time: O(s·log s) | Space: O(s), where s is len(c).
func appendCounters(fams []family, f family, c counters) []family {
	if len(c) == 0 {
		return fams
	}
	f.series = make([]series, 0, len(c))
	for key, s := range c {
		f.series = append(f.series, series{values: key[:len(f.labels)], value: float64(s.value), created: s.created})
	}
	slices.SortFunc(f.series, func(a, b series) int { return slices.Compare(a.values, b.values) })
	return append(fams, f)
}

// ServerConfig configures how Metrics.Server binds.
type ServerConfig struct {
	// Addr is the host:port to bind. The literal "auto" resolves to
	// 127.0.0.1:9090 as a convenience for users who do not care about the
	// exact port.
	Addr string
	// AllowPublic must be true to bind to a non-loopback address. By default
	// the metrics endpoint refuses to bind on 0.0.0.0 or any non-loopback
	// host to follow the loopback-only-by-default posture of LedgerDB v0.2.x.
	AllowPublic bool
}

// ErrPublicBindRefused is returned when ServerConfig.Addr resolves to a
// non-loopback host and AllowPublic was not set. The CLI prints its text as
// it is.
var ErrPublicBindRefused = errors.New("metrics endpoint refusing to bind on non-loopback host; pass --metrics-allow-public to override")

// Server returns an *http.Server pre-configured to serve /metrics. The
// listener is not started here, so the caller can integrate it with their
// context lifecycle: the caller starts it (ListenAndServe, or Serve on a
// listener of their own: pass srv.Addr to net.Listen("tcp", srv.Addr)) and
// stops it with Shutdown. RunServer does both.
//
// Guarantees: the only route is the exact path /metrics, for any method,
// and the only timeout a 5 s read-header timeout. srv.Addr is cfg.Addr
// trimmed, with "auto" (any case) replaced by 127.0.0.1:9090. Without
// AllowPublic the host must be "localhost" (any case) or a loopback IP;
// AllowPublic skips the check altogether, and the port is never checked
// here (binding fails later). The first call that returns a server
// registers promhttp_metric_handler_errors_total, with its two series
// created in promhttp's order (gathering, then encoding); later calls reuse
// it, so every server of one Metrics counts into the same series.
// Errors: a plain error, which matches no sentinel, for an empty address,
// checked first; those of assertLoopback, ErrPublicBindRefused among them.
// Nothing is bound in any case.
// Concurrency: safe from any goroutine; it takes mu to register.
// Why only a read-header timeout: it is the protection against a slow
// client, while a write timeout would cut a slow scrape.
//
// Time: O(n) | Space: O(n) to build, where n is len(cfg.Addr); see serve
// for a scrape.
func (m *Metrics) Server(cfg ServerConfig) (*http.Server, error) {
	addr := strings.TrimSpace(cfg.Addr)
	if strings.EqualFold(addr, "auto") {
		addr = "127.0.0.1:9090"
	}
	if addr == "" {
		return nil, fmt.Errorf("metrics addr is empty")
	}
	if !cfg.AllowPublic {
		if err := assertLoopback(addr); err != nil {
			return nil, err
		}
	}
	m.mu.Lock()
	if m.handlerErrors == nil {
		m.handlerErrors = counters{}
		for _, cause := range [...]string{"gathering", "encoding"} {
			m.handlerErrors[[2]string{cause}] = &counter{created: m.clock()}
		}
	}
	m.mu.Unlock()
	mux := http.NewServeMux()
	mux.Handle("/metrics", http.HandlerFunc(m.serve))
	return &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}, nil
}

// assertLoopback returns nil only when the host portion of addr is a loopback
// address (127.0.0.0/8 or ::1) or the conventional "localhost".
//
// Errors: the *net.AddrError of net.SplitHostPort, wrapped behind the
// address, for an address without a port or with too many colons;
// ErrPublicBindRefused for any other host, an empty one (every interface)
// included.
// Concurrency: pure; safe from any goroutine.
// Why names are not resolved: the check does no I/O, so a name other than
// "localhost" ("localhost." too) is refused, and --metrics-allow-public is
// the way to bind it.
//
// Time: O(n) | Space: O(n), where n is len(addr).
func assertLoopback(addr string) error {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("invalid metrics addr %q: %w", addr, err)
	}
	if strings.EqualFold(host, "localhost") {
		return nil
	}
	if ip := net.ParseIP(host); ip != nil && ip.IsLoopback() {
		return nil
	}
	return ErrPublicBindRefused
}

// RunServer binds the endpoint Server describes and serves it until stop is
// called or ctx ends, whichever comes first. It returns the address actually
// bound (a real port when port 0 was asked for) and stop.
//
// Guarantees: when RunServer returns without an error the listener is bound,
// so a scrape can connect at once. stop shuts the server down gracefully,
// giving open scrapes up to 2 s, waits for the serving goroutine to end,
// and returns the error of http.Server.Shutdown (nil after a clean
// shutdown); it may be called again, also after ctx already stopped the
// server. A shutdown is never reported through onError.
// Errors: those of Server, with nothing bound; the error of net.Listen,
// wrapped behind the step that failed. onError, when not nil, receives the
// error Serve ends with when it is not http.ErrServerClosed, on the serving
// goroutine.
// Concurrency: stop may be called from any goroutine, any number of times,
// but not from onError, which the serving goroutine calls and stop waits
// for. Serve runs on a goroutine of its own, which RunServer owns: it ends
// when Serve returns, after a shutdown or on a failure of its own (and then
// after onError), and stop returns only once it has. A shutdown comes from
// stop, or from the end of ctx, when context.AfterFunc runs one on another
// goroutine that ends within the 2 s timeout. stop unregisters that
// trigger, so once stop has returned nothing of the server is left running
// or waiting on ctx.
// Why stop does not wait for a shutdown that ctx already started: both wait
// for the same listener and connections, and the earlier one polls for idle
// connections at longer intervals, so waiting for it could only make stop
// return later.
// Why waiting for the serving goroutine costs stop nothing: Serve returns
// as soon as a shutdown closes its listener, before the shutdown is done
// waiting for the scrapes that are open.
//
// Time: O(n) | Space: O(n) to bind and launch, where n is len(cfg.Addr):
// the cost of Server and of net.Listen, which resolves the host and binds;
// see serve for a scrape. stop waits up to 2 s for the open scrapes.
func (m *Metrics) RunServer(ctx context.Context, cfg ServerConfig, onError func(error)) (string, func() error, error) {
	srv, err := m.Server(cfg)
	if err != nil {
		return "", nil, err
	}
	listener, err := net.Listen("tcp", srv.Addr)
	if err != nil {
		return "", nil, fmt.Errorf("bind metrics endpoint: %w", err)
	}
	served := make(chan struct{})
	go func() {
		defer close(served)
		if err := srv.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) && onError != nil {
			onError(err)
		}
	}()
	shutdown := func() error {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		return srv.Shutdown(shutdownCtx)
	}
	unwatch := context.AfterFunc(ctx, func() { _ = shutdown() })
	stop := func() error {
		unwatch()
		err := shutdown()
		<-served
		return err
	}
	return listener.Addr().String(), stop, nil
}
