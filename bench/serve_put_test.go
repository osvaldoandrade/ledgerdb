package bench

import (
	"bufio"
	"bytes"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/osvaldoandrade/ledgerdb/pkg/ledgerdbsdk"
)

// serveIndexedIndexes are the indexes of the collection
// BenchmarkServeDocPutIndexed writes: a plain one and a unique one, whose
// duplicate keys the sidecar keeps exact after every sync.
const serveIndexedIndexes = `["name",{"name":"by_i","fields":["i"],"unique":true}]`

// BenchmarkServeDocPutIndexed sends `doc put` requests to one resident
// `ledgerdb serve --stdio --index-db` process on a fresh repository whose
// collection declares a plain and a unique index: the cost of a write and of
// the write-through that brings the sidecar to main after it, once process
// start and the opening of the repository are paid. Every response must
// report the write and a write-through that succeeded ("index_sync": ok).
// The collection is applied, and one document written, outside the timed
// loop: they create the sidecar and its table.
//
// It reports the median latency of the requests (p50-ms) and the peak
// resident memory of the serve process (peak-rss-B/op). Like
// BenchmarkServeDocGet it asks for no allocation figures: serve runs in
// another process. Run it with a fixed number of iterations (200x): a write
// costs more as the repository and the sidecar grow, so both sides of a
// comparison must do the same work. It is skipped for a binary whose serve
// has no --index-db.
func BenchmarkServeDocPutIndexed(b *testing.B) {
	bin := cliBinary(b)
	if help, err := exec.Command(bin, "serve", "--help").Output(); err != nil || !bytes.Contains(help, []byte("--index-db")) {
		b.Skip("this ledgerdb build has no serve mode with --index-db")
	}
	repo := b.TempDir()
	initRepo(b, repo, ledgerdbsdk.StreamLayoutSharded, ledgerdbsdk.HistoryModeAppend)
	work := b.TempDir()
	schema := filepath.Join(work, "schema.json")
	if err := os.WriteFile(schema, []byte(`{"type":"object"}`), 0o644); err != nil {
		b.Fatal(err)
	}

	cmd := exec.Command(bin, "serve", "--stdio", "--repo", repo, "--sync=false", "--durability", "relaxed",
		"--index-db", filepath.Join(work, "index.db"), "--auto-maintenance=false")
	stdin, err := cmd.StdinPipe()
	if err != nil {
		b.Fatal(err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		b.Fatal(err)
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		b.Fatalf("start serve: %v", err)
	}
	ended := false
	end := func() {
		if !ended {
			ended = true
			_ = stdin.Close()
			_ = cmd.Wait()
		}
	}
	defer end()
	responses := bufio.NewReaderSize(stdout, 1<<20)

	request := func(id int, args ...string) []byte {
		line, err := json.Marshal(map[string]any{"id": id, "args": append([]string{"--json"}, args...)})
		if err != nil {
			b.Fatal(err)
		}
		return append(line, '\n')
	}
	roundTrip := func(req []byte) {
		if _, err := stdin.Write(req); err != nil {
			b.Fatalf("serve write: %v\n%s", err, stderr.String())
		}
		line, err := responses.ReadBytes('\n')
		if err != nil {
			b.Fatalf("serve read: %v\n%s", err, stderr.String())
		}
		var resp struct {
			ExitCode  int `json:"exit_code"`
			IndexSync *struct {
				OK bool `json:"ok"`
			} `json:"index_sync"`
		}
		if err := json.Unmarshal(line, &resp); err != nil || resp.ExitCode != 0 || resp.IndexSync == nil || !resp.IndexSync.OK {
			b.Fatalf("serve response %q: %v\n%s", line, err, stderr.String())
		}
	}

	roundTrip(request(-2, "collection", "apply", benchCollection, "--schema", schema, "--indexes", serveIndexedIndexes))
	roundTrip(request(-1, "doc", "put", benchCollection, docKey(b.N), "--payload", string(samplePayload(b.N))))
	reqs := make([][]byte, b.N)
	for i := range reqs {
		reqs[i] = request(i, "doc", "put", benchCollection, docKey(i), "--payload", string(samplePayload(i)))
	}

	lat := newLatency(b.N)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		lat.time(func() { roundTrip(reqs[i]) })
	}
	b.StopTimer()
	end()
	b.ReportMetric(peakRSS(cmd.ProcessState), "peak-rss-B/op")
	lat.report(b)
}
