//go:build scale

package scale

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"math/rand"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	repoapp "github.com/osvaldoandrade/ledgerdb/internal/app/repo"
	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/txv3"
)

// Profile describes a synthetic workload. Sizes follow the distribution
// measured on a real team repository; PayloadScale shrinks or grows them so CI
// can exercise object-count effects without gigabytes of payload.
type Profile struct {
	Name          string  `json:"name"`
	Days          int     `json:"days"`
	CommitsPerDay int     `json:"commits_per_day"`
	PayloadScale  float64 `json:"payload_scale"`
	Seed          int64   `json:"seed"`
	Collection    string  `json:"collection"`
}

// GenStats summarizes a generated repository.
type GenStats struct {
	Commits   int           `json:"commits"`
	Docs      int           `json:"docs"`
	HotDocs   int           `json:"hot_docs"`
	MaxRevs   int           `json:"max_revisions_per_doc"`
	RawBytes  int64         `json:"raw_payload_bytes"`
	Duration  time.Duration `json:"generation_ns"`
	SampleIDs []string      `json:"-"`
	HotIDs    []string      `json:"-"`
}

var profiles = map[string]Profile{
	// smoke: two days of traffic, payloads at 10% size. Fast enough for PRs.
	"smoke": {Name: "smoke", Days: 2, CommitsPerDay: 1065, PayloadScale: 0.1, Seed: 1},
	// month: one month at measured rate, 10% payloads (nightly).
	"month": {Name: "month", Days: 30, CommitsPerDay: 1065, PayloadScale: 0.1, Seed: 1},
	// year: one year at measured rate (~6.5M objects), 5% payloads (weekly/manual).
	"year": {Name: "year", Days: 365, CommitsPerDay: 1065, PayloadScale: 0.05, Seed: 1},
	// three-years: ~19.5M objects (manual capacity planning).
	"three-years": {Name: "three-years", Days: 1095, CommitsPerDay: 1065, PayloadScale: 0.02, Seed: 1},
	// measured: same size as the measured 16-day sample, real payload sizes.
	"measured": {Name: "measured", Days: 16, CommitsPerDay: 1065, PayloadScale: 1, Seed: 1},
}

type docKind struct {
	prefix  string
	weight  float64 // share of newly created documents
	minRevs int
	maxRevs int
	hot     bool
	minSize int // bytes at PayloadScale=1
	maxSize int
}

// Category mix measured on the sample: small work items 42%, hot run records
// 11%, effort reports 4%, projects 1%, the rest small metadata/wiki documents.
var kinds = []docKind{
	{prefix: "app/flows/work/", weight: 0.48, minRevs: 1, maxRevs: 6, minSize: 300, maxSize: 2_000},
	{prefix: "app/flows/runs/RUN-", weight: 0.11, minRevs: 5, maxRevs: 400, hot: true, minSize: 140_000, maxSize: 260_000},
	{prefix: "app/flows/effort/", weight: 0.05, minRevs: 1, maxRevs: 10, minSize: 2_000, maxSize: 20_000},
	{prefix: "app/projects/", weight: 0.02, minRevs: 3, maxRevs: 40, minSize: 20_000, maxSize: 80_000},
	{prefix: "app/wiki/", weight: 0.34, minRevs: 1, maxRevs: 3, minSize: 300, maxSize: 5_000},
}

type genDoc struct {
	id        string
	kind      docKind
	target    int
	revisions int
	size      int
	parent    string
	base      []byte
}

// Generate creates a bare, sharded, append-mode LedgerDB repository at dir
// following p. It streams commits into `git fast-import`, so a year of traffic
// takes minutes instead of hours.
func Generate(ctx context.Context, dir string, p Profile) (GenStats, error) {
	start := time.Now()
	if p.Collection == "" {
		p.Collection = "app_documents"
	}
	if p.PayloadScale <= 0 {
		p.PayloadScale = 1
	}
	init := repoapp.NewInitService(gitrepo.NewRuntime().NewStore(gitrepo.StoreOptions{}), fixedClock{t: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)})
	if err := init.Init(ctx, dir, repoapp.InitOptions{
		Name: "scale-" + p.Name, StreamLayout: domain.StreamLayoutSharded, HistoryMode: domain.HistoryModeAppend,
	}); err != nil {
		return GenStats{}, fmt.Errorf("init: %w", err)
	}

	cmd := exec.CommandContext(ctx, "git", "-C", dir, "fast-import", "--quiet", "--done")
	cmd.Stderr = os.Stderr
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return GenStats{}, err
	}
	if err := cmd.Start(); err != nil {
		return GenStats{}, fmt.Errorf("start fast-import: %w", err)
	}
	w := bufio.NewWriterSize(stdin, 1<<20)

	rng := rand.New(rand.NewSource(p.Seed))
	total := p.Days * p.CommitsPerDay
	stats := GenStats{Commits: total}
	var docs []*genDoc
	var active []*genDoc // documents with revisions left
	var hotActive []*genDoc
	nextID := 0
	ts := time.Date(2026, 1, 1, 8, 0, 0, 0, time.UTC).UnixNano()
	step := int64(24*time.Hour) / int64(p.CommitsPerDay)

	newDoc := func(k docKind) *genDoc {
		nextID++
		d := &genDoc{
			id:     fmt.Sprintf("%s%07d.json", k.prefix, nextID),
			kind:   k,
			target: sampleRevisions(rng, k),
			size:   int(float64(k.minSize+rng.Intn(k.maxSize-k.minSize+1)) * p.PayloadScale),
		}
		if d.size < 64 {
			d.size = 64
		}
		d.base = makeText(rng, d.size)
		docs = append(docs, d)
		if k.hot {
			stats.HotDocs++
			hotActive = append(hotActive, d)
		} else {
			active = append(active, d)
		}
		return d
	}

	for i := 0; i < total; i++ {
		if err := ctx.Err(); err != nil {
			return stats, err
		}
		var d *genDoc
		switch {
		// Hot run records take ~75% of the traffic while a few runs are live.
		case len(hotActive) > 0 && rng.Float64() < 0.75:
			d = hotActive[rng.Intn(len(hotActive))]
		case len(hotActive) < 3 && rng.Float64() < 0.02:
			d = newDoc(kinds[1])
		case len(active) > 0 && rng.Float64() < 0.35:
			d = active[rng.Intn(len(active))]
		default:
			d = newDoc(pickKind(rng))
		}
		ts += step
		if err := writeRevision(w, p.Collection, d, i, ts, &stats); err != nil {
			return stats, err
		}
		if d.revisions >= d.target {
			if d.kind.hot {
				hotActive = remove(hotActive, d)
			} else {
				active = remove(active, d)
			}
		}
	}
	if _, err := io.WriteString(w, "done\n"); err != nil {
		return stats, err
	}
	if err := w.Flush(); err != nil {
		return stats, err
	}
	if err := stdin.Close(); err != nil {
		return stats, err
	}
	if err := cmd.Wait(); err != nil {
		return stats, fmt.Errorf("fast-import: %w", err)
	}

	stats.Docs = len(docs)
	for _, d := range docs {
		if d.revisions > stats.MaxRevs {
			stats.MaxRevs = d.revisions
		}
	}
	for i := 0; i < 64 && i < len(docs); i++ {
		stats.SampleIDs = append(stats.SampleIDs, docs[rng.Intn(len(docs))].id)
	}
	for _, d := range docs {
		if d.kind.hot && len(stats.HotIDs) < 16 {
			stats.HotIDs = append(stats.HotIDs, d.id)
		}
	}
	stats.Duration = time.Since(start)
	return stats, nil
}

func writeRevision(w *bufio.Writer, collection string, d *genDoc, i int, ts int64, stats *GenStats) error {
	d.revisions++
	payload := map[string]any{
		"path":       d.id,
		"kind":       strings.TrimSuffix(strings.Split(strings.TrimPrefix(d.id, "app/"), "/")[0], "/"),
		"updated_at": time.Unix(0, ts).UTC().Format(time.RFC3339Nano),
		"revision":   d.revisions,
		"content":    revisionText(d),
	}
	snapshot, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	stats.RawBytes += int64(len(snapshot))
	tx := domain.Transaction{
		TxID:       fmt.Sprintf("01J%023d", i),
		Timestamp:  ts,
		Collection: collection,
		DocID:      d.id,
		Op:         domain.TxOpPut,
		Snapshot:   snapshot,
		ParentHash: d.parent,
	}
	txBytes, err := txv3.Encode(tx)
	if err != nil {
		return err
	}
	stateTx := tx
	stateTx.ParentHash = ""
	stateBytes, err := txv3.Encode(stateTx)
	if err != nil {
		return err
	}
	sum := sha256.Sum256(txBytes)
	d.parent = hex.EncodeToString(sum[:])

	stream := filepath.ToSlash(domain.StreamPath(domain.StreamLayoutSharded, collection, d.id))
	state := filepath.ToSlash(domain.StatePath(domain.StreamLayoutSharded, collection, d.id))
	txName := fmt.Sprintf("tx/%d_put.txpb", ts)
	msg := "ledgerdb tx " + tx.TxID

	fmt.Fprintf(w, "commit refs/heads/main\ncommitter ledgerdb <ledgerdb@local> %d +0000\ndata %d\n%s\n", ts/1e9, len(msg), msg)
	writeInline(w, stream+"/"+txName, txBytes)
	writeInline(w, stream+"/HEAD", []byte(txName+"\n"))
	writeInline(w, state+"/tx/current.txpb", stateBytes)
	writeInline(w, state+"/HEAD", []byte("tx/current.txpb\n"))
	_, err = w.WriteString("\n")
	return err
}

func writeInline(w *bufio.Writer, path string, data []byte) {
	fmt.Fprintf(w, "M 100644 inline %s\ndata %d\n", path, len(data))
	_, _ = w.Write(data)
	_ = w.WriteByte('\n')
}

// revisionText mutates a small window of the document per revision, the way a
// run record gains a few steps at a time, so git delta compression behaves like
// production data.
func revisionText(d *genDoc) string {
	text := append([]byte(nil), d.base...)
	marker := fmt.Sprintf(" step-%05d-ok ", d.revisions)
	if len(text) > len(marker) {
		pos := (d.revisions * 7919) % (len(text) - len(marker))
		copy(text[pos:], marker)
	}
	return string(text)
}

var words = strings.Fields("campanha briefing roteiro criativo cliente marca entrega revisão aprovado " +
	"pending running completed step agent review asset slide piece prompt output context summary")

func makeText(rng *rand.Rand, size int) []byte {
	var b strings.Builder
	for b.Len() < size {
		b.WriteString(words[rng.Intn(len(words))])
		b.WriteByte(' ')
	}
	return []byte(b.String()[:size])
}

func sampleRevisions(rng *rand.Rand, k docKind) int {
	if !k.hot {
		// Geometric-ish: most documents get one revision.
		n := k.minRevs
		for n < k.maxRevs && rng.Float64() < 0.35 {
			n++
		}
		return n
	}
	// Heavy tail for hot run records (median ~25, capped).
	v := int(math.Exp(rng.NormFloat64()*0.9 + 3.2))
	if v < k.minRevs {
		v = k.minRevs
	}
	if v > k.maxRevs {
		v = k.maxRevs
	}
	return v
}

func pickKind(rng *rand.Rand) docKind {
	var total float64
	for _, k := range kinds {
		if !k.hot {
			total += k.weight
		}
	}
	x := rng.Float64() * total
	for _, k := range kinds {
		if k.hot {
			continue
		}
		if x < k.weight {
			return k
		}
		x -= k.weight
	}
	return kinds[0]
}

func remove(list []*genDoc, d *genDoc) []*genDoc {
	for i, item := range list {
		if item == d {
			list[i] = list[len(list)-1]
			return list[:len(list)-1]
		}
	}
	return list
}

type fixedClock struct{ t time.Time }

func (c fixedClock) Now() time.Time { return c.t }
