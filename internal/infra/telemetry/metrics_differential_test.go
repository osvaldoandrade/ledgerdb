package telemetry

import (
	"bytes"
	"compress/gzip"
	"errors"
	"fmt"
	"go/parser"
	"go/token"
	"io"
	"math"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
	"unicode/utf8"

	indexapp "github.com/osvaldoandrade/ledgerdb/internal/app/index"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Differential tests of the metrics adapter against client_golang: the same
// collectors built with client_golang and served by promhttp, as this
// package did before it stopped linking them, must give every scraper the
// same response, byte for byte and write for write. The scenarios run in a
// synctest bubble, where time.Now is a fake clock that moves only on
// time.Sleep, so both sides read the same instants for the lag, the
// timestamps and the created timestamps of the protobuf formats.

// promMetrics is the reference: the collectors of index watch as
// client_golang held them, copied from the implementation this package had
// before (newMetrics and the observer methods of metrics.go at a711986).
//
// Concurrency: as that implementation: the collectors guard themselves, mu
// guards caughtUpAt.
type promMetrics struct {
	registry         *prometheus.Registry
	txApplied        *prometheus.CounterVec
	syncErrors       *prometheus.CounterVec
	lastSuccess      prometheus.Gauge
	uniqueViolations prometheus.Gauge
	syncDuration     prometheus.Histogram
	clock            func() time.Time
	mu               sync.Mutex
	caughtUpAt       time.Time
}

// newPromMetrics builds the reference collectors in a registry of their
// own, reading the time from clock, as newMetrics did.
func newPromMetrics(clock func() time.Time) *promMetrics {
	m := &promMetrics{registry: prometheus.NewRegistry(), clock: clock}
	m.txApplied = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "ledgerdb_tx_applied_total",
		Help: "Total transactions applied to the SQLite index by ledgerdb index watch.",
	}, []string{"collection"})
	m.syncErrors = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "ledgerdb_sync_errors_total",
		Help: "Total errors encountered while syncing the index, labelled by collection and reason.",
	}, []string{"collection", "reason"})
	m.lastSuccess = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "ledgerdb_index_last_success_timestamp_seconds",
		Help: "Unix time of the last successful index sync. Zero until the first success.",
	})
	m.uniqueViolations = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "ledgerdb_index_unique_violations",
		Help: "Duplicate keys recorded for unique index specs (table ledger_index_violations) after the last successful sync.",
	})
	m.syncDuration = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "ledgerdb_index_sync_duration_seconds",
		Help:    "Wall time spent in a single index sync iteration.",
		Buckets: syncDurationBuckets(),
	})
	casRetries := prometheus.NewCounter(prometheus.CounterOpts{
		Name: "ledgerdb_cas_retries_observed_total",
		Help: "Deprecated: always 0, and removed in v0.5.0. index watch writes nothing, so it has no CAS retries to observe; a writer whose attempts run out exits 4 with retryable true.",
	})
	m.caughtUpAt = clock()
	lag := prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "ledgerdb_replication_lag_seconds",
		Help: "Seconds since the index last caught up with the head it observed (end of the last successful sync; process start before the first). Grows while syncs fail.",
	}, m.lagSeconds)
	m.registry.MustRegister(m.txApplied, m.syncErrors, lag, m.lastSuccess, m.uniqueViolations, m.syncDuration, casRetries)
	return m
}

// handler returns what the old Server served: promhttp's handler for the
// registry, which registers its error counter in it, on the exact path
// /metrics.
func (m *promMetrics) handler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{Registry: m.registry}))
	return mux
}

// OnTxApplied counts a transaction, as the old OnTxApplied did.
func (m *promMetrics) OnTxApplied(event indexapp.TxEvent) {
	collection := event.Collection
	if collection == "" {
		collection = "unknown"
	}
	m.txApplied.WithLabelValues(collection).Inc()
}

// OnSyncError counts a failed sync, as the old OnSyncError did.
func (m *promMetrics) OnSyncError(collection, reason string) {
	if collection == "" {
		collection = "_"
	}
	if reason == "" {
		reason = "unknown"
	}
	m.syncErrors.WithLabelValues(collection, reason).Inc()
}

// OnSyncDuration observes a sync's wall time, as the old OnSyncDuration did.
func (m *promMetrics) OnSyncDuration(seconds float64) {
	m.syncDuration.Observe(seconds)
}

// OnSyncSuccess records a catch-up, as the old OnSyncSuccess did.
func (m *promMetrics) OnSyncSuccess(result indexapp.SyncResult) {
	now := m.clock()
	m.mu.Lock()
	m.caughtUpAt = now
	m.mu.Unlock()
	m.lastSuccess.Set(float64(now.UnixNano()) / float64(time.Second))
	m.uniqueViolations.Set(float64(result.UniqueViolations))
}

// lagSeconds is the reference's replication lag, as the old lagSeconds.
func (m *promMetrics) lagSeconds() float64 {
	m.mu.Lock()
	caughtUpAt := m.caughtUpAt
	m.mu.Unlock()
	lag := m.clock().Sub(caughtUpAt).Seconds()
	if lag < 0 {
		return 0
	}
	return lag
}

// errClientGone is what a recorder's write returns past its limit, as a
// write to a client that went away fails.
var errClientGone = errors.New("write: broken pipe")

// recorder is an http.ResponseWriter that keeps what a handler sent: the
// status, the header as it stood when the response started, and every
// write as a piece of its own, in order. Like net/http's response writer it
// has WriteString but neither WriteByte nor WriteRune, so expfmt and bufio
// write to it as they wrote to a real response. A write that would take the
// body past limit bytes fails (limit < 0: never).
type recorder struct {
	header  http.Header
	sent    http.Header
	status  int
	writes  [][]byte
	limit   int
	written int
}

// newRecorder returns a recorder whose writes fail past limit bytes.
func newRecorder(limit int) *recorder {
	return &recorder{header: http.Header{}, limit: limit}
}

// Header returns the header the handler sets.
func (r *recorder) Header() http.Header { return r.header }

// WriteHeader starts the response with status, once.
func (r *recorder) WriteHeader(status int) {
	if r.status == 0 {
		r.status, r.sent = status, r.header.Clone()
	}
}

// Write keeps p as one piece, or fails with errClientGone past the limit.
func (r *recorder) Write(p []byte) (int, error) {
	r.WriteHeader(http.StatusOK)
	if r.limit >= 0 && r.written+len(p) > r.limit {
		return 0, errClientGone
	}
	r.written += len(p)
	r.writes = append(r.writes, bytes.Clone(p))
	return len(p), nil
}

// WriteString writes s as Write writes it.
func (r *recorder) WriteString(s string) (int, error) { return r.Write([]byte(s)) }

// diffRequest is one request of the differential tests.
type diffRequest struct{ method, target, accept, encoding string }

// String names the request in a failure.
func (q diffRequest) String() string {
	return fmt.Sprintf("%s %s Accept=%q Accept-Encoding=%q", q.method, q.target, q.accept, q.encoding)
}

// serveDiff serves q with h into a recorder that fails past limit bytes.
func serveDiff(h http.Handler, q diffRequest, limit int) *recorder {
	req := httptest.NewRequest(q.method, q.target, nil)
	if q.accept != "" {
		req.Header.Set("Accept", q.accept)
	}
	if q.encoding != "" {
		req.Header.Set("Accept-Encoding", q.encoding)
	}
	rec := newRecorder(limit)
	h.ServeHTTP(rec, req)
	rec.WriteHeader(http.StatusOK) // a response without a body starts when the handler returns
	return rec
}

// diffAccepts returns the Accept headers of the differential tests: none, a
// client's, a browser's, those of Prometheus 2 and 3 (OpenMetrics first,
// with and without UTF-8 names, and protobuf first, as when they scrape
// native histograms) and the protobuf text formats.
func diffAccepts() []string {
	const proto = "application/vnd.google.protobuf;proto=io.prometheus.client.MetricFamily;encoding="
	return []string{
		"",
		"*/*",
		"text/plain",
		"text/plain;version=0.0.4",
		"text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
		"application/openmetrics-text;version=1.0.0,application/openmetrics-text;version=0.0.1;q=0.75,text/plain;version=0.0.4;q=0.5,*/*;q=0.25",
		"application/openmetrics-text;version=1.0.0;q=0.5,application/openmetrics-text;version=0.0.1;q=0.4,text/plain;version=0.0.4;q=0.3,*/*;q=0.2",
		"application/openmetrics-text;version=1.0.0;escaping=allow-utf-8;q=0.6,application/openmetrics-text;version=0.0.1;q=0.5,text/plain;version=1.0.0;escaping=allow-utf-8;q=0.4,text/plain;version=0.0.4;q=0.3,*/*;q=0.2",
		"application/openmetrics-text;version=1.0.0;escaping=underscores;q=0.6,application/openmetrics-text;version=0.0.1;q=0.5,text/plain;version=1.0.0;escaping=underscores;q=0.4,text/plain;version=0.0.4;q=0.3,*/*;q=0.2",
		proto + "delimited;q=0.7,text/plain;version=0.0.4;q=0.3,*/*;q=0.2",
		proto + "delimited;q=0.6,application/openmetrics-text;version=1.0.0;escaping=allow-utf-8;q=0.5,application/openmetrics-text;version=0.0.1;q=0.4,text/plain;version=1.0.0;escaping=allow-utf-8;q=0.3,text/plain;version=0.0.4;q=0.2,*/*;q=0.1",
		proto + "delimited;escaping=dots",
		proto + "text",
		proto + "compact-text",
	}
}

// diffRequests returns every GET of diffAccepts with each Accept-Encoding
// a scraper sends (none, gzip, identity, a browser's, gzip refused, any),
// on the whole endpoint and with name[] filters, and the other methods.
func diffRequests() []diffRequest {
	var out []diffRequest
	targets := []string{
		"/metrics",
		"/metrics?name[]=ledgerdb_tx_applied_total&name[]=promhttp_metric_handler_errors_total&name[]=ledgerdb_index_sync_duration_seconds",
		"/metrics?name[]=none",
	}
	for _, accept := range diffAccepts() {
		for _, encoding := range []string{"", "gzip", "identity", "gzip, deflate, br", "gzip;q=0", "*"} {
			for _, target := range targets {
				out = append(out, diffRequest{http.MethodGet, target, accept, encoding})
			}
		}
	}
	for _, method := range []string{http.MethodHead, http.MethodPost} {
		out = append(out, diffRequest{method, "/metrics", "", "gzip"}, diffRequest{method, "/metrics", diffAccepts()[9], ""})
	}
	return out
}

// diffPair is a Metrics and the reference, driven with the same calls, with
// the handler of each.
type diffPair struct {
	mine        *Metrics
	ref         *promMetrics
	mineHandler http.Handler
	refHandler  http.Handler
}

// newDiffPair builds both sides on time.Now and their handlers (which
// registers the handler error counter on both).
func newDiffPair(t *testing.T) *diffPair {
	t.Helper()
	p := &diffPair{mine: newMetrics(time.Now), ref: newPromMetrics(time.Now)}
	srv, err := p.mine.Server(ServerConfig{Addr: "127.0.0.1:0"})
	if err != nil {
		t.Fatalf("Server: %v", err)
	}
	p.mineHandler, p.refHandler = srv.Handler, p.ref.handler()
	return p
}

// each makes the same observer calls on both sides.
func (p *diffPair) each(calls func(o indexapp.Observer)) {
	calls(p.mine)
	calls(p.ref)
}

// compare serves every request of diffRequests on both sides and fails on
// the first difference of each.
func (p *diffPair) compare(t *testing.T, step string) {
	t.Helper()
	for _, q := range diffRequests() {
		diffResponse(t, step+": "+q.String(), serveDiff(p.mineHandler, q, -1), serveDiff(p.refHandler, q, -1))
	}
}

// diffResponse fails when got and want differ in status, header or writes.
// For the protobuf text formats it compares the bodies, uncompressed, with
// the reference's random extra spaces taken out (see textproto).
func diffResponse(t *testing.T, what string, got, want *recorder) {
	t.Helper()
	if got.status != want.status || !reflect.DeepEqual(got.sent, want.sent) {
		t.Errorf("%s:\n got %d %v\nwant %d %v", what, got.status, got.sent, want.status, want.sent)
		return
	}
	contentType := want.sent.Get("Content-Type")
	if multi := strings.Contains(contentType, "encoding=text"); multi || strings.Contains(contentType, "encoding=compact-text") {
		gotBody, wantBody := diffBody(t, got), diffBody(t, want)
		if multi {
			wantBody = strings.ReplaceAll(wantBody, ":  ", ": ")
		} else {
			wantBody = strings.ReplaceAll(wantBody, "  ", " ")
		}
		if gotBody != wantBody {
			t.Errorf("%s: body\n got %q\nwant %q", what, gotBody, wantBody)
		}
		return
	}
	if !slices.EqualFunc(got.writes, want.writes, bytes.Equal) {
		i := 0
		for i < min(len(got.writes), len(want.writes)) && bytes.Equal(got.writes[i], want.writes[i]) {
			i++
		}
		t.Errorf("%s: %d writes, want %d; write %d differs:\n got %q\nwant %q", what, len(got.writes), len(want.writes), i,
			diffPiece(got.writes, i), diffPiece(want.writes, i))
	}
}

// diffPiece returns write i of writes, cut to 300 bytes, or "" past the end.
func diffPiece(writes [][]byte, i int) []byte {
	if i >= len(writes) {
		return nil
	}
	return writes[i][:min(len(writes[i]), 300)]
}

// diffBody returns the body a recorder kept, uncompressed when it is gzip.
func diffBody(t *testing.T, r *recorder) string {
	t.Helper()
	body := bytes.Join(r.writes, nil)
	if r.sent.Get("Content-Encoding") != "gzip" {
		return string(body)
	}
	zr, err := gzip.NewReader(bytes.NewReader(body))
	if err != nil {
		t.Fatalf("gunzip: %v", err)
	}
	plain, err := io.ReadAll(zr)
	if err != nil {
		t.Fatalf("gunzip: %v", err)
	}
	return string(plain)
}

// diffCollections returns collection names that exercise every escape of
// the formats: quotes, backslashes, line feeds, tabs, DEL, a C1 control,
// UTF-8 beyond ASCII, a space, an empty name ("unknown"), and a name of 200
// bytes, whose label pair needs a two-byte length in protobuf.
func diffCollections() []string {
	return []string{"users", "users", "orders", "my docs", `quote"d`, `back\slash`, "new\nline", "tab\there", "del\x7f",
		"c1\u0085", "café", "日本語", "", strings.Repeat("x", 200)}
}

// TestDiffScrapesMatchClientGolang drives both sides through every observer
// call, with label values that need escaping, durations on a bound, below
// zero, beyond the last bound and infinite, a sum that becomes NaN, more
// than a million observations (counts in exponent form) and gauges large
// enough for exponents, and compares every request of diffRequests after
// each step: format, compression, headers, name[] filters and the bytes of
// every write.
func TestDiffScrapesMatchClientGolang(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newDiffPair(t)
		p.compare(t, "fresh")

		time.Sleep(1250*time.Millisecond + 7*time.Nanosecond)
		p.each(func(o indexapp.Observer) {
			for _, collection := range diffCollections() {
				o.OnTxApplied(indexapp.TxEvent{TxID: "t", Collection: collection, DocID: "d", Op: "put"})
			}
			o.OnSyncError("users", "missing_document")
			o.OnSyncError("", "other")
			o.OnSyncError("", "other")
			o.OnSyncError("", "")
			o.OnSyncError(`we"ird`, `x\y`)
			for _, seconds := range []float64{0.004, 0.005, 0.42, 45, 700, 0, -1, 1e21, 600} {
				o.OnSyncDuration(seconds)
			}
		})
		time.Sleep(90*time.Second + 500*time.Millisecond)
		p.each(func(o indexapp.Observer) {
			o.OnSyncSuccess(indexapp.SyncResult{UniqueViolations: 1234567, Commits: 7, TxsApplied: 9})
		})
		time.Sleep(12*time.Second + 500*time.Millisecond + 3*time.Nanosecond)
		p.compare(t, "after updates")

		p.each(func(o indexapp.Observer) {
			for range 1_000_001 {
				o.OnSyncDuration(0.003)
			}
			o.OnTxApplied(indexapp.TxEvent{Collection: "orders"})
		})
		time.Sleep(time.Hour)
		p.compare(t, "after a million observations")

		p.each(func(o indexapp.Observer) { o.OnSyncDuration(math.Inf(1)) })
		p.compare(t, "sum +Inf")
		p.each(func(o indexapp.Observer) { o.OnSyncDuration(math.Inf(-1)) })
		p.compare(t, "sum NaN")

		q := newDiffPair(t)
		q.each(func(o indexapp.Observer) { o.OnSyncDuration(math.Inf(-1)) })
		q.compare(t, "sum -Inf")
		r := newDiffPair(t)
		r.each(func(o indexapp.Observer) { o.OnSyncDuration(math.NaN()) })
		r.compare(t, "NaN observed")
	})
}

// TestDiffEncodingErrorsMatchClientGolang serves both sides into writers
// that fail after a number of bytes, in the text and the delimited protobuf
// formats, with and without gzip, and then compares a full scrape of each,
// which reports how many failed encodings
// promhttp_metric_handler_errors_total counted. The failing responses
// themselves must have written the same pieces. The protobuf text formats
// write their families the same way, but the reference's random extra
// spaces change where a byte limit falls, so they are left out.
func TestDiffEncodingErrorsMatchClientGolang(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newDiffPair(t)
		p.each(func(o indexapp.Observer) {
			for i := range 300 {
				o.OnTxApplied(indexapp.TxEvent{Collection: "collection-" + strconv.Itoa(i)})
			}
		})
		accepts := diffAccepts()
		for _, accept := range []string{accepts[0], accepts[9]} {
			for _, encoding := range []string{"", "gzip"} {
				for _, limit := range []int{0, 5, 9, 10, 100, 4095, 4096, 4097, 9000, 20000} {
					q := diffRequest{http.MethodGet, "/metrics", accept, encoding}
					what := fmt.Sprintf("%s, failing after %d bytes", q, limit)
					diffResponse(t, what, serveDiff(p.mineHandler, q, limit), serveDiff(p.refHandler, q, limit))
				}
			}
		}
		p.compare(t, "after failed writes")
	})
}

// TestDiffEncodersMatchExpfmt compares each encoder of format.go with what
// expfmt and protobuf-go write for the dto client_golang makes of the same
// family, on values no observer call reaches: every special float and a
// negative zero, a label value long enough for a three-byte length, empty
// label values, and created timestamps before 1970 and with nanoseconds.
func TestDiffEncodersMatchExpfmt(t *testing.T) {
	before1970 := time.Unix(-86_400*365, 123_456_789)
	values := []float64{0, math.Copysign(0, -1), 1, -1, 0.1, 1e-300, 5e-324, 1e21, 123456789, 1234567, math.MaxFloat64,
		math.Inf(1), math.Inf(-1), math.NaN()}
	var fams []family
	for _, v := range values {
		fams = append(fams,
			family{name: "g", help: "a gauge", kind: gaugeKind, series: []series{{value: v}}},
			family{name: "c", help: `help with \ and` + "\n", kind: counterKind, series: []series{{value: v, created: before1970}}},
			family{name: "h", help: "", kind: histogramKind, series: []series{{bounds: []float64{-1, 0, 2.5, math.MaxFloat64}, counts: []uint64{0, 1, 1 << 40, 1<<64 - 1}, count: 1<<64 - 1, sum: v, created: time.Unix(0, 1)}}},
		)
	}
	fams = append(fams, family{name: "l", help: "labels", kind: counterKind, labels: []string{"a", "b"}, series: []series{
		{values: []string{"", ""}, created: time.Unix(1, 0)},
		{values: []string{strings.Repeat("v", 20_000), "\x00\x01\x1f\t\r\n\"\\'\x7f\xff\xc3\u0080\u009f\u00a0é"}, value: 7, created: time.Unix(1_700_000_000, 999_999_999)},
	}})
	for i := range fams {
		fam := &fams[i]
		mf := familyDTO(fam)
		var text bytes.Buffer
		if _, err := expfmt.MetricFamilyToText(&text, mf); err != nil {
			t.Fatalf("MetricFamilyToText: %v", err)
		}
		if got := appendText(nil, fam); !bytes.Equal(got, text.Bytes()) {
			t.Errorf("text of %s %v:\n got %q\nwant %q", fam.name, fam.series[0].value, got, text.Bytes())
		}
		wire, err := proto.Marshal(mf)
		if err != nil {
			t.Fatalf("Marshal: %v", err)
		}
		if got := appendProto(nil, fam); !bytes.Equal(got, wire) {
			t.Errorf("protobuf of %s %v:\n got %x\nwant %x", fam.name, fam.series[0].value, got, wire)
		}
		if got, want := string(appendTextproto(nil, fam, true)), strings.ReplaceAll(prototext.Format(mf), ":  ", ": "); got != want {
			t.Errorf("protobuf text of %s %v:\n got %q\nwant %q", fam.name, fam.series[0].value, got, want)
		}
		if got, want := string(appendTextproto(nil, fam, false)), strings.ReplaceAll(mf.String(), "  ", " "); got != want {
			t.Errorf("compact protobuf text of %s %v:\n got %q\nwant %q", fam.name, fam.series[0].value, got, want)
		}
	}
}

// familyDTO builds the dto client_golang made for fam: every field its
// collectors set, a created timestamp on counters and histograms.
func familyDTO(fam *family) *dto.MetricFamily {
	mf := &dto.MetricFamily{Name: proto.String(fam.name), Help: proto.String(fam.help), Type: dto.MetricType(fam.kind).Enum()}
	for _, s := range fam.series {
		m := &dto.Metric{}
		for i, name := range fam.labels {
			m.Label = append(m.Label, &dto.LabelPair{Name: proto.String(name), Value: proto.String(s.values[i])})
		}
		switch fam.kind {
		case gaugeKind:
			m.Gauge = &dto.Gauge{Value: proto.Float64(s.value)}
		case counterKind:
			m.Counter = &dto.Counter{Value: proto.Float64(s.value), CreatedTimestamp: timestamppb.New(s.created)}
		default:
			h := &dto.Histogram{SampleCount: proto.Uint64(s.count), SampleSum: proto.Float64(s.sum), CreatedTimestamp: timestamppb.New(s.created)}
			for i, bound := range s.bounds {
				h.Bucket = append(h.Bucket, &dto.Bucket{CumulativeCount: proto.Uint64(s.counts[i]), UpperBound: proto.Float64(bound)})
			}
			m.Histogram = h
		}
		mf.Metric = append(mf.Metric, m)
	}
	return mf
}

// TestDiffNegotiateMatchesExpfmt compares negotiate with
// expfmt.NegotiateAccept and the default formats, promhttp's negotiation,
// on the Accept headers of diffAccepts, on headers that probe each rule of
// goautoneg's parser, and on 30,000 headers assembled at random from their
// pieces.
func TestDiffNegotiateMatchesExpfmt(t *testing.T) {
	headers := append(diffAccepts(),
		"text/*", "*/plain", "*/*;version=0.0.4", "text/*;version=0.0.4", "TEXT/PLAIN", " text / plain ", "text/plain/x", "text/",
		"*", "*;q=0.1", "text/plain;version=1.0.0", "text/plain;version= 0.0.4 ", "text/plain;version", "text/plain;version=0.0.4=x",
		"text/plain;version=0.0.4=", "text/plain;q=0", "application/vnd.google.protobuf;proto=io.prometheus.client.MetricFamily;encoding=delimited;q=0.1,text/plain",
		"text/plain;q=0.5,application/vnd.google.protobuf;proto=io.prometheus.client.MetricFamily;encoding=delimited",
		"*/*;proto=io.prometheus.client.MetricFamily;encoding=compact-text", "application/*;proto=io.prometheus.client.MetricFamily;encoding=text",
		"text/plain;escaping=values;escaping=bogus", "text/html;escaping=dots,text/plain", "text/plain;q= 0.5,*/*;escaping=allow-utf-8",
		"text/plain;q=1e50", "text/plain;q=NaN,*/*", "a/b;q=0.3,c/d;q=0.3,*/*;q=0.3,text/plain;q=0.3", ",,;,/,", "text/plain\t;version=0.0.4")
	pieces := []string{"text", "plain", "application", "vnd.google.protobuf", "openmetrics-text", "*", "html", " ", "/", ",", ";", "=",
		"version=0.0.4", "version=1.0.0", "version=", "proto=io.prometheus.client.MetricFamily", "encoding=delimited", "encoding=text",
		"encoding=compact-text", "escaping=allow-utf-8", "escaping=underscores", "escaping=dots", "escaping=values", "escaping=x",
		"q=0.5", "q=1", "q=0", "q=0.25", "q= 0.3", "q=x", "charset=utf-8", "\t"}
	rng := rand.New(rand.NewPCG(1, 2))
	for range 30_000 {
		var b strings.Builder
		for range 1 + rng.IntN(12) {
			b.WriteString(pieces[rng.IntN(len(pieces))])
		}
		headers = append(headers, b.String())
	}
	for _, accept := range headers {
		f, escaping := negotiate(accept)
		got := formats[f].contentType + "; escaping=" + escaping
		want := string(expfmt.NegotiateAccept(http.Header{"Accept": {accept}}, expfmt.DefaultAcceptedFormats()...))
		if got != want {
			t.Errorf("negotiate(%q) = %q, want %q", accept, got, want)
		}
	}
}

// TestDiffAcceptsGzipMatchesPromhttp compares acceptsGzip with the
// compression promhttp chose, read from its response, on Accept-Encoding
// headers that probe each rule of gddo's parser and on 5,000 sets of one to
// three header lines assembled at random from their pieces.
func TestDiffAcceptsGzipMatchesPromhttp(t *testing.T) {
	registry := prometheus.NewRegistry()
	handler := promhttp.HandlerFor(registry, promhttp.HandlerOpts{Registry: registry})
	sets := [][]string{
		nil, {""}, {"gzip"}, {"identity"}, {"*"}, {"gzip, *"}, {"*, gzip;q=0.5"}, {"gzip;q=0"}, {"gzip;q=0.5, identity;q=0.4"},
		{"gzip;q=0.4, identity;q=0.5"}, {"gzip;q=0.5, identity;q=0.5"}, {"identity;q=0, gzip;q=0"}, {"br, deflate"}, {" gzip"},
		{", gzip"}, {"gzip ;q=0.5"}, {"gzip; q=0.5"}, {"gzip;q =0.5"}, {"gzip;Q=0.5"}, {"gzip;q=1.5"}, {"gzip;q=2"}, {"gzip;q=.5"},
		{"gzip;q=0.99999999999999999999"}, {"gzip;q=0.12345678901234567890123"}, {"gzip;level=1"}, {"gzip/x"}, {"GZIP"},
		{"x-gzip"}, {"gzip;q=0.5;level=1"}, {"identity", "gzip"}, {"gzip;q=0", "gzip"}, {"bogus;", "gzip"}, {"gzip\t,\tidentity;q=0.1"},
		{"zstd"}, {"zstd, gzip;q=0.1"}, {"*;q=0.1, identity;q=0"},
	}
	pieces := []string{"gzip", "identity", "*", "deflate", "br", "zstd", "GZIP", ";q=0", ";q=1", ";q=0.5", ";q=1.0", ";q=0.001",
		"; q=0.5", ";q=", ";q=2", ";q=0.99999999999999999999", ";level=9", ",", ", ", " ", "\t", "/", ";", "q=0.5", "\"", "é"}
	rng := rand.New(rand.NewPCG(3, 4))
	for range 5_000 {
		var set []string
		for range 1 + rng.IntN(3) {
			var b strings.Builder
			for range 1 + rng.IntN(8) {
				b.WriteString(pieces[rng.IntN(len(pieces))])
			}
			set = append(set, b.String())
		}
		sets = append(sets, set)
	}
	for _, set := range sets {
		req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
		req.Header["Accept-Encoding"] = set
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if got, want := acceptsGzip(set), rec.Header().Get("Content-Encoding") == "gzip"; got != want {
			t.Errorf("acceptsGzip(%q) = %v, promhttp compressed: %v", set, got, want)
		}
	}
}

// TestMetricsMakeInvalidUTF8LabelValuesValid pins what the observer methods
// do with a label value that is not valid UTF-8, which a collection name
// may be (domain.IsValidCollectionName): they do not panic, as
// client_golang did, ending index watch, and they count the value in its
// valid form, each run of invalid bytes replaced by U+FFFD, in the same
// series every time; names that differ only in their invalid bytes share
// it. The Metrics stays usable.
func TestMetricsMakeInvalidUTF8LabelValuesValid(t *testing.T) {
	metrics := NewMetrics()
	panicOf := func(observe func()) (recovered any) {
		defer func() { recovered = recover() }()
		observe()
		return nil
	}
	for _, call := range []func(){
		func() { metrics.OnTxApplied(indexapp.TxEvent{Collection: "bad\xff"}) },
		func() { metrics.OnTxApplied(indexapp.TxEvent{Collection: "bad\xfe\xfd"}) },
		func() { metrics.OnTxApplied(indexapp.TxEvent{Collection: "bad\xff"}) },
		func() { metrics.OnSyncError("bad\xfe", "other") },
		func() { metrics.OnSyncError("_", "bad\xfd") },
	} {
		if recovered := panicOf(call); recovered != nil {
			t.Errorf("an observer method panicked on a label value that is not UTF-8: %v", recovered)
		}
	}
	metrics.OnTxApplied(indexapp.TxEvent{Collection: "users"})
	body, _ := charScrape(t, metrics)
	for _, line := range []string{
		"ledgerdb_sync_errors_total{collection=\"_\",reason=\"bad\uFFFD\"} 1\n",
		"ledgerdb_sync_errors_total{collection=\"bad\uFFFD\",reason=\"other\"} 1\n",
		"ledgerdb_tx_applied_total{collection=\"bad\uFFFD\"} 3\n",
		"ledgerdb_tx_applied_total{collection=\"users\"} 1\n",
	} {
		if !strings.Contains(body, line) {
			t.Errorf("the scrape lacks %q:\n%s", line, body)
		}
	}
}

// TestMetricsScrapeStaysValidWithInvalidUTF8Labels serves, through the
// handler of Server, the metrics of collections and a reason that are not
// valid UTF-8, some with characters the formats escape, in the text format
// and in the delimited protobuf format, compressed or not, and reads every
// response back with Prometheus' own decoders (expfmt), which refuse a
// label value that is not valid UTF-8. Every label value comes back in its
// valid form. With client_golang the observer methods panicked before any
// scrape.
func TestMetricsScrapeStaysValidWithInvalidUTF8Labels(t *testing.T) {
	metrics := NewMetrics()
	for _, collection := range []string{"bad\xff", "\xc3(quote\"d\\\xe2\x82", "ok", "\xed\xa0\x80surrogate"} {
		metrics.OnTxApplied(indexapp.TxEvent{Collection: collection})
	}
	metrics.OnSyncError("bad\xfe", "reason\x80")
	srv, err := metrics.Server(ServerConfig{Addr: "127.0.0.1:0"})
	if err != nil {
		t.Fatalf("Server: %v", err)
	}
	want := map[string][]string{
		"ledgerdb_tx_applied_total":  {"collection=bad\uFFFD", "collection=ok", "collection=\uFFFD(quote\"d\\\uFFFD", "collection=\uFFFDsurrogate"},
		"ledgerdb_sync_errors_total": {"collection=bad\uFFFD reason=reason\uFFFD"},
	}
	for _, accept := range []string{"text/plain;version=0.0.4", diffAccepts()[10]} {
		for _, encoding := range []string{"", "gzip"} {
			q := diffRequest{http.MethodGet, "/metrics", accept, encoding}
			rec := serveDiff(srv.Handler, q, -1)
			if rec.status != http.StatusOK {
				t.Fatalf("%s: status %d", q, rec.status)
			}
			body := []byte(diffBody(t, rec))
			format := expfmt.Format(rec.sent.Get("Content-Type"))
			if format.FormatType() == expfmt.TypeTextPlain && !utf8.Valid(body) {
				t.Errorf("%s: the text is not valid UTF-8:\n%q", q, body)
			}
			got := map[string][]string{}
			decoder := expfmt.NewDecoder(bytes.NewReader(body), format)
			for {
				mf := &dto.MetricFamily{}
				if err := decoder.Decode(mf); errors.Is(err, io.EOF) {
					break
				} else if err != nil {
					t.Fatalf("%s: Prometheus' decoder refuses the scrape: %v", q, err)
				}
				if _, labelled := want[mf.GetName()]; !labelled {
					continue
				}
				for _, m := range mf.GetMetric() {
					var pairs []string
					for _, pair := range m.GetLabel() {
						pairs = append(pairs, pair.GetName()+"="+pair.GetValue())
					}
					got[mf.GetName()] = append(got[mf.GetName()], strings.Join(pairs, " "))
				}
			}
			for name, series := range want {
				if !slices.Equal(got[name], series) {
					t.Errorf("%s: %s has the series\n %q\nwant %q", q, name, got[name], series)
				}
			}
		}
	}
}

// TestTelemetryDoesNotLinkClientGolang keeps client_golang, and every other
// module of Prometheus, out of the non-test files of this package: Go runs
// the init of every package a binary links, and client_golang's cost every
// CLI process time and memory although only index watch serves metrics.
func TestTelemetryDoesNotLinkClientGolang(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatalf("glob: %v", err)
	}
	fset := token.NewFileSet()
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		src, err := os.ReadFile(name)
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}
		file, err := parser.ParseFile(fset, name, src, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("parse %s: %v", name, err)
		}
		for _, spec := range file.Imports {
			if path, _ := strconv.Unquote(spec.Path.Value); strings.HasPrefix(path, "github.com/prometheus/") {
				t.Errorf("%s imports %s", name, path)
			}
		}
	}
}
