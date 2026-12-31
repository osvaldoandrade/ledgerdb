//go:build scale

package scale

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/osvaldoandrade/ledgerdb/pkg/ledgerdbsdk"
)

// Result is one measured metric.
type Result struct {
	Metric string  `json:"metric"`
	P50ms  float64 `json:"p50_ms,omitempty"`
	P95ms  float64 `json:"p95_ms,omitempty"`
	MaxMs  float64 `json:"max_ms,omitempty"`
	RSSMB  float64 `json:"max_rss_mb,omitempty"`
	Value  float64 `json:"value,omitempty"`
	Unit   string  `json:"unit,omitempty"`
	N      int     `json:"n,omitempty"`
}

// Report is written to LEDGERDB_SCALE_OUT when set.
type Report struct {
	Profile Profile   `json:"profile"`
	Gen     GenStats  `json:"generation"`
	Results []Result  `json:"results"`
	When    time.Time `json:"when"`
	GOOS    string    `json:"goos"`
	GOARCH  string    `json:"goarch"`
}

// TestScale generates (or reuses) a repository for LEDGERDB_SCALE_PROFILE and
// measures its size, cold CLI latency/RSS, warm in-process latency (writes
// with the SDK default durability and with full), resident serve mode
// (when available), a full sidecar rebuild and a no-op sync. Budgets come
// from LEDGERDB_SCALE_BUDGET_<METRIC>_MS (p95), from
// LEDGERDB_SCALE_BUDGET_<METRIC>_P50_MS (median) or from
// LEDGERDB_SCALE_BUDGET_<METRIC>_RSS_MIB (peak resident memory), and fail
// the test when exceeded (checkBudgets); LEDGERDB_SCALE_OUT receives the
// report as JSON. It is skipped without git on PATH.
func TestScale(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git binary required")
	}
	ctx := context.Background()
	name := envOr("LEDGERDB_SCALE_PROFILE", "smoke")
	profile, ok := profiles[name]
	if !ok {
		t.Fatalf("unknown profile %q", name)
	}
	if v := os.Getenv("LEDGERDB_SCALE_PAYLOAD_SCALE"); v != "" {
		f, err := strconv.ParseFloat(v, 64)
		if err != nil {
			t.Fatalf("LEDGERDB_SCALE_PAYLOAD_SCALE: %v", err)
		}
		profile.PayloadScale = f
	}
	profile.Collection = "app_documents"

	repoDir, gen := prepareRepo(t, ctx, profile)
	bin := buildCLI(t)
	// Generating the repository leaves hundreds of megabytes of dirty pages.
	// Flush them before measuring, or durable writes queue behind the
	// generator's write-back: a cold put once measured a 92 ms median
	// instead of 14 ms. Sync returns an error on darwin and the BSDs and
	// nothing on Linux, so it cannot be assigned portably; a failed flush
	// only makes the measurements noisier.
	syscall.Sync() //nolint:errcheck // see the comment above
	report := Report{Profile: profile, Gen: gen, When: time.Now().UTC(), GOOS: runtime.GOOS, GOARCH: runtime.GOARCH}

	objects, packBytes, idxBytes := repoSize(t, repoDir)
	report.Results = append(report.Results,
		Result{Metric: "git_objects", Value: float64(objects), Unit: "objects"},
		Result{Metric: "pack_bytes", Value: float64(packBytes) / (1 << 20), Unit: "MiB"},
		Result{Metric: "idx_bytes", Value: float64(idxBytes) / (1 << 20), Unit: "MiB"},
	)

	rng := rand.New(rand.NewSource(42))
	coll := profile.Collection

	// Cold path: one process per operation (how desktop consumers call the CLI today).
	var coldGet []sample
	for i := 0; i < 20; i++ {
		id := gen.SampleIDs[rng.Intn(len(gen.SampleIDs))]
		coldGet = append(coldGet, runCLI(t, bin, "--json", "--repo", repoDir, "--sync=false", "doc", "get", coll, id))
	}
	report.Results = append(report.Results, summarize("cold_cli_doc_get", coldGet))

	payloadFile := filepath.Join(t.TempDir(), "payload.json")
	var coldPut []sample
	for i := 0; i < 10; i++ {
		id := gen.HotIDs[rng.Intn(len(gen.HotIDs))]
		body := fmt.Sprintf(`{"path":%q,"content":"cold put %d","kind":"runs"}`, id, i)
		if err := os.WriteFile(payloadFile, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
		coldPut = append(coldPut, runCLI(t, bin, "--json", "--repo", repoDir, "--sync=false", "doc", "put", coll, id, "--file", payloadFile))
	}
	report.Results = append(report.Results, summarize("cold_cli_doc_put", coldPut))

	// Warm path: long-lived process with the cached repository handle (Go SDK).
	client, err := ledgerdbsdk.New(ledgerdbsdk.Config{RepoPath: repoDir})
	if err != nil {
		t.Fatalf("sdk: %v", err)
	}
	var warmGet, warmPut []sample
	for i := 0; i < 200; i++ {
		id := gen.SampleIDs[rng.Intn(len(gen.SampleIDs))]
		start := time.Now()
		if _, err := client.Get(ctx, coll, id); err != nil {
			t.Fatalf("warm get %s: %v", id, err)
		}
		warmGet = append(warmGet, sample{d: time.Since(start)})
	}
	for i := 0; i < 50; i++ {
		id := gen.HotIDs[rng.Intn(len(gen.HotIDs))]
		start := time.Now()
		if _, err := client.Put(ctx, coll, id, []byte(fmt.Sprintf(`{"path":%q,"content":"warm %d"}`, id, i))); err != nil {
			t.Fatalf("warm put: %v", err)
		}
		warmPut = append(warmPut, sample{d: time.Since(start)})
	}
	_ = client.Close()
	report.Results = append(report.Results, summarize("warm_sdk_doc_get", warmGet), summarize("warm_sdk_doc_put", warmPut))

	// Same writes with full durability (one device flush per write); the
	// SDK default above is ordered.
	full, err := ledgerdbsdk.New(ledgerdbsdk.Config{RepoPath: repoDir, Durability: ledgerdbsdk.DurabilityFull})
	if err != nil {
		t.Fatalf("sdk (full): %v", err)
	}
	var fullPut []sample
	for i := 0; i < 50; i++ {
		id := gen.HotIDs[rng.Intn(len(gen.HotIDs))]
		start := time.Now()
		if _, err := full.Put(ctx, coll, id, []byte(fmt.Sprintf(`{"path":%q,"content":"full %d"}`, id, i))); err != nil {
			t.Fatalf("full put: %v", err)
		}
		fullPut = append(fullPut, sample{d: time.Since(start)})
	}
	_ = full.Close()
	report.Results = append(report.Results, summarize("warm_sdk_doc_put_full", fullPut))

	// Resident serve mode, when the binary supports it.
	if serveGet, ok := measureServe(t, bin, repoDir, coll, gen.SampleIDs, rng); ok {
		report.Results = append(report.Results, summarize("serve_doc_get", serveGet))
	}

	// Full sidecar rebuild (what a new team member pays after cloning).
	dbPath := filepath.Join(t.TempDir(), "index.db")
	rebuild := runCLI(t, bin, "--json", "--repo", repoDir, "--sync=false", "index", "sync",
		"--db", dbPath, "--mode", "state", "--batch-commits", "200", "--fast", "--fetch=false")
	report.Results = append(report.Results, summarize("cli_index_sync_full", []sample{rebuild}))
	incremental := runCLI(t, bin, "--json", "--repo", repoDir, "--sync=false", "index", "sync",
		"--db", dbPath, "--mode", "state", "--batch-commits", "200", "--fast", "--fetch=false")
	report.Results = append(report.Results, summarize("cli_index_sync_noop", []sample{incremental}))

	logReport(t, report)
	if out := os.Getenv("LEDGERDB_SCALE_OUT"); out != "" {
		data, _ := json.MarshalIndent(report, "", "  ")
		if err := os.WriteFile(out, data, 0o644); err != nil {
			t.Fatalf("write report: %v", err)
		}
	}
	checkBudgets(t, report)
}

// sample is one measured operation: its duration and, for a CLI process, its
// peak resident memory in MiB (0 otherwise).
type sample struct {
	d     time.Duration
	rssMB float64
}

// prepareRepo returns the repository TestScale measures and the statistics
// of its generation. With LEDGERDB_SCALE_CACHE it reuses the repository
// generated there before for the same profile, payload scale and seed, reset
// to its generated state (resetToGenerated), or generates it there and
// records its sample ids and tip in scale-gen.json; without it, it
// generates one in a temporary directory of the test. It fails the test with
// t.Fatalf when generation fails.
//
// Time: O(g) | Space: O(g), where g is the cost of Generate, when nothing is
// cached; the cost of resetToGenerated otherwise.
func prepareRepo(t *testing.T, ctx context.Context, p Profile) (string, GenStats) {
	t.Helper()
	cache := os.Getenv("LEDGERDB_SCALE_CACHE")
	var dir string
	if cache != "" {
		dir = filepath.Join(cache, fmt.Sprintf("%s-%g-%d-v2", p.Name, p.PayloadScale, p.Seed))
		if data, err := os.ReadFile(filepath.Join(dir, "scale-gen.json")); err == nil {
			var gen GenStats
			var ids struct {
				Sample, Hot []string
				Tip         string
			}
			if json.Unmarshal(data, &ids) == nil && len(ids.Sample) > 0 && ids.Tip != "" {
				gen.SampleIDs, gen.HotIDs = ids.Sample, ids.Hot
				_ = json.Unmarshal(data, &gen)
				resetToGenerated(t, ctx, dir, ids.Tip)
				t.Logf("reusing cached repository %s (reset to %s)", dir, ids.Tip[:12])
				return dir, gen
			}
		}
		_ = os.RemoveAll(dir)
	} else {
		dir = filepath.Join(t.TempDir(), "repo")
	}
	gen, err := Generate(ctx, dir, p)
	if err != nil {
		t.Fatalf("generate: %v", err)
	}
	t.Logf("generated %d commits / %d docs in %s", gen.Commits, gen.Docs, gen.Duration)
	if cache != "" {
		tip, err := gitCommand(ctx, dir, "rev-parse", "refs/heads/main").Output()
		if err != nil {
			t.Fatalf("read generated tip: %v", err)
		}
		payload := map[string]any{"Sample": gen.SampleIDs, "Hot": gen.HotIDs, "Tip": strings.TrimSpace(string(tip)),
			"commits": gen.Commits, "docs": gen.Docs, "hot_docs": gen.HotDocs,
			"max_revisions_per_doc": gen.MaxRevs, "raw_payload_bytes": gen.RawBytes}
		data, _ := json.Marshal(payload)
		_ = os.WriteFile(filepath.Join(dir, "scale-gen.json"), data, 0o644)
	}
	return dir, gen
}

// buildCLI builds ./cmd/ledgerdb of the module into a temporary directory of
// the test and returns the path of the binary. It needs the go command on
// PATH, and fails the test with t.Fatalf when the build fails.
//
// Time: O(1) | Space: O(1), besides one go build.
func buildCLI(t *testing.T) string {
	t.Helper()
	root, err := exec.Command("go", "list", "-m", "-f", "{{.Dir}}").Output()
	if err != nil {
		t.Fatalf("locate module: %v", err)
	}
	bin := filepath.Join(t.TempDir(), "ledgerdb")
	if runtime.GOOS == "windows" {
		bin += ".exe"
	}
	cmd := exec.Command("go", "build", "-o", bin, "./cmd/ledgerdb")
	cmd.Dir = strings.TrimSpace(string(root))
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build cli: %v\n%s", err, out)
	}
	return bin
}

// runCLI runs one ledgerdb command to completion and returns its duration
// and peak resident memory. It fails the test with t.Fatalf, quoting the
// command's stderr, when the command fails; its stdout is discarded.
//
// Time: O(1) | Space: O(e), besides the process, where e is the size of
// its stderr.
func runCLI(t *testing.T, bin string, args ...string) sample {
	t.Helper()
	cmd := exec.Command(bin, args...)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	start := time.Now()
	if err := cmd.Run(); err != nil {
		t.Fatalf("%s %s: %v\n%s", filepath.Base(bin), strings.Join(args, " "), err, stderr.String())
	}
	return sample{d: time.Since(start), rssMB: maxRSSMB(cmd.ProcessState)}
}

// maxRSSMB returns the peak resident memory of a finished process in MiB,
// from its resource usage (ru_maxrss, which macOS reports in bytes and
// Linux in kilobytes), or 0 when the usage is not available.
func maxRSSMB(state *os.ProcessState) float64 {
	usage, ok := state.SysUsage().(*syscall.Rusage)
	if !ok || usage == nil {
		return 0
	}
	if runtime.GOOS == "darwin" {
		return float64(usage.Maxrss) / (1 << 20) // bytes
	}
	return float64(usage.Maxrss) / 1024 // kilobytes on Linux
}

// measureServe times 200 `doc get` round trips, of ids drawn from rng,
// through one resident `ledgerdb serve --stdio` process on repoDir. It
// returns false, having measured nothing, for a binary without serve, and
// fails the test with t.Fatal when serve does not start, a round trip fails
// or a response is not a success.
//
// Time: O(r) | Space: O(r), besides the serve process, where r is the
// number of round trips.
func measureServe(t *testing.T, bin, repoDir, coll string, ids []string, rng *rand.Rand) ([]sample, bool) {
	t.Helper()
	if err := exec.Command(bin, "serve", "--help").Run(); err != nil {
		t.Log("serve mode not available in this build; skipping")
		return nil, false
	}
	cmd := exec.Command(bin, "serve", "--stdio", "--repo", repoDir, "--auto-maintenance=false")
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatalf("start serve: %v", err)
	}
	defer func() {
		_ = stdin.Close()
		_ = cmd.Wait()
	}()
	reader := bufio.NewReaderSize(stdout, 1<<20)
	var out []sample
	for i := 0; i < 200; i++ {
		id := ids[rng.Intn(len(ids))]
		req, _ := json.Marshal(map[string]any{"id": i, "args": []string{"--json", "--sync=false", "doc", "get", coll, id}})
		start := time.Now()
		if _, err := stdin.Write(append(req, '\n')); err != nil {
			t.Fatalf("serve write: %v", err)
		}
		line, err := reader.ReadBytes('\n')
		if err != nil {
			t.Fatalf("serve read: %v", err)
		}
		var resp struct {
			ExitCode int    `json:"exit_code"`
			Stderr   string `json:"stderr"`
		}
		if err := json.Unmarshal(line, &resp); err != nil || resp.ExitCode != 0 {
			t.Fatalf("serve response %q: %v", line, err)
		}
		out = append(out, sample{d: time.Since(start)})
	}
	return out, true
}

// repoSize returns the number of objects of repoDir, loose and packed, as
// git count-objects counts them, and the bytes of its pack files and of its
// pack indexes. It fails the test with t.Fatalf when count-objects fails.
//
// Time: O(p) | Space: O(p), where p is the number of files in objects/pack.
func repoSize(t *testing.T, repoDir string) (objects int64, packBytes int64, idxBytes int64) {
	t.Helper()
	out, err := exec.Command("git", "-C", repoDir, "count-objects", "-v").Output()
	if err != nil {
		t.Fatalf("count-objects: %v", err)
	}
	for _, line := range strings.Split(string(out), "\n") {
		key, value, _ := strings.Cut(line, ":")
		n, _ := strconv.ParseInt(strings.TrimSpace(value), 10, 64)
		switch strings.TrimSpace(key) {
		case "count", "in-pack":
			objects += n
		}
	}
	matches, _ := filepath.Glob(filepath.Join(repoDir, "objects", "pack", "*"))
	for _, m := range matches {
		info, err := os.Stat(m)
		if err != nil {
			continue
		}
		switch filepath.Ext(m) {
		case ".pack":
			packBytes += info.Size()
		case ".idx":
			idxBytes += info.Size()
		}
	}
	return objects, packBytes, idxBytes
}

// summarize returns the result of metric over samples: the median, p95 and
// maximum durations in milliseconds (nearest rank) and the largest peak
// resident memory.
//
// Time: O(n log n) | Space: O(n), where n is len(samples).
func summarize(metric string, samples []sample) Result {
	ds := make([]float64, 0, len(samples))
	var rss float64
	for _, s := range samples {
		ds = append(ds, float64(s.d.Microseconds())/1000)
		if s.rssMB > rss {
			rss = s.rssMB
		}
	}
	sort.Float64s(ds)
	pick := func(q float64) float64 {
		if len(ds) == 0 {
			return 0
		}
		idx := int(q*float64(len(ds))+0.5) - 1
		if idx < 0 {
			idx = 0
		}
		if idx >= len(ds) {
			idx = len(ds) - 1
		}
		return ds[idx]
	}
	return Result{Metric: metric, P50ms: pick(0.5), P95ms: pick(0.95), MaxMs: pick(1), RSSMB: rss, N: len(ds)}
}

// logReport logs r as a Markdown table of its results, under a line on the
// generated repository.
//
// Time: O(m) | Space: O(m), where m is the number of results.
func logReport(t *testing.T, r Report) {
	var b strings.Builder
	fmt.Fprintf(&b, "\nprofile=%s commits=%d docs=%d hot=%d max_revs=%d raw=%.1fMiB gen=%s\n",
		r.Profile.Name, r.Gen.Commits, r.Gen.Docs, r.Gen.HotDocs, r.Gen.MaxRevs, float64(r.Gen.RawBytes)/(1<<20), r.Gen.Duration)
	fmt.Fprintf(&b, "| metric | p50 ms | p95 ms | max ms | max RSS MiB | value |\n|---|---|---|---|---|---|\n")
	for _, res := range r.Results {
		value := ""
		if res.Unit != "" {
			value = fmt.Sprintf("%.1f %s", res.Value, res.Unit)
		}
		fmt.Fprintf(&b, "| %s | %.1f | %.1f | %.1f | %.1f | %s |\n", res.Metric, res.P50ms, res.P95ms, res.MaxMs, res.RSSMB, value)
	}
	t.Log(b.String())
}

// checkBudgets fails the test with t.Errorf for every result over a budget
// set by LEDGERDB_SCALE_BUDGET_<METRIC>_MS (p95), _P50_MS (median) or
// _RSS_MIB (peak resident memory), so one run reports every budget it
// exceeds.
//
// Time: O(m) | Space: O(1), where m is the number of results.
func checkBudgets(t *testing.T, r Report) {
	for _, res := range r.Results {
		prefix := "LEDGERDB_SCALE_BUDGET_" + strings.ToUpper(res.Metric)
		if budget, ok := budgetFromEnv(t, prefix+"_MS"); ok && res.P95ms > budget {
			t.Errorf("%s p95 %.1fms exceeds budget %.1fms", res.Metric, res.P95ms, budget)
		}
		// Writes are bounded by their median: one write stalled behind the
		// disk of a shared runner is the p95 of a few samples.
		if budget, ok := budgetFromEnv(t, prefix+"_P50_MS"); ok && res.P50ms > budget {
			t.Errorf("%s p50 %.1fms exceeds budget %.1fms", res.Metric, res.P50ms, budget)
		}
		// Memory is the stable signal across machines: a one-shot process
		// whose memory grows with the repository is the regression to catch.
		if budget, ok := budgetFromEnv(t, prefix+"_RSS_MIB"); ok && res.RSSMB > budget {
			t.Errorf("%s max RSS %.1f MiB exceeds budget %.1f MiB", res.Metric, res.RSSMB, budget)
		}
	}
}

// budgetFromEnv returns the budget the environment variable key sets, and
// whether it sets one; a value that is not a number fails the test with
// t.Errorf and counts as unset.
//
// Time: O(n) | Space: O(1), where n is the length of the value.
func budgetFromEnv(t *testing.T, key string) (float64, bool) {
	raw := os.Getenv(key)
	if raw == "" {
		return 0, false
	}
	budget, err := strconv.ParseFloat(raw, 64)
	if err != nil {
		t.Errorf("%s: %v", key, err)
		return 0, false
	}
	return budget, true
}

// envOr returns the environment variable key without surrounding spaces, or
// fallback when it is unset or blank.
//
// Time: O(n) | Space: O(1), where n is the length of the value.
func envOr(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

// resetToGenerated puts a cached repository back in the state the generator
// left it: main at the generated tip, every object main reaches in one
// pack, and nothing else. So every run measures the same thing: the packs
// that the writes of earlier runs left, which no ref reaches once main is
// back, would otherwise stay (git prune removes loose objects only), and
// every lookup would search their indexes too. It also deletes the refs
// under refs/ledgerdb/ and the sidecar index.db that earlier runs left.
//
// The steps, in order: main back to tip; the refs of LedgerDB deleted; the
// reflogs expired, which still reach the commits of earlier runs; `git
// repack -a -d`, which writes one pack of what the refs reach and deletes
// every other pack, and with them the objects nothing reaches; `git prune`
// for a loose object a run may have left. git runs without the user's and
// the system's configuration (gitCommand), and the repository is checked
// afterwards: one pack, no loose object.
//
// Errors: t.Fatalf when a git command fails or the repository does not end
// in that state.
//
// Time: O(o + r) | Space: O(r) here, where o is the number of objects main
// reaches, which the repack copies into the new pack (it reuses their
// deltas), and r the number of refs and reflog entries.
func resetToGenerated(t *testing.T, ctx context.Context, dir, tip string) {
	t.Helper()
	git := func(stdin string, args ...string) string {
		cmd := gitCommand(ctx, dir, args...)
		cmd.Stdin = strings.NewReader(stdin)
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		out, err := cmd.Output()
		if err != nil {
			t.Fatalf("reset cached repository (git %s): %v\n%s", strings.Join(args, " "), err, stderr.String())
		}
		return string(out)
	}
	git("", "update-ref", "refs/heads/main", tip)
	if stale := git("", "for-each-ref", "--format=delete %(refname)", "refs/ledgerdb/"); strings.TrimSpace(stale) != "" {
		git(stale, "update-ref", "--stdin")
	}
	git("", "reflog", "expire", "--expire=now", "--all")
	git("", "repack", "-a", "-d", "-q")
	git("", "prune", "--expire=now")
	if packs, loose := countObjects(git("", "count-objects", "-v")); packs != 1 || loose != 0 {
		t.Fatalf("reset cached repository: %d packs and %d loose objects, want one pack and none", packs, loose)
	}
	_ = os.Remove(filepath.Join(dir, "index.db"))
}

// countObjects reads the output of `git count-objects -v` and returns the
// number of packs and of loose objects it reports ("packs" and "count"); a
// line it does not find counts as zero.
//
// Time: O(n) | Space: O(n), where n is the size of the output.
func countObjects(output string) (packs, loose int64) {
	for _, line := range strings.Split(output, "\n") {
		key, value, _ := strings.Cut(line, ":")
		n, _ := strconv.ParseInt(strings.TrimSpace(value), 10, 64)
		switch strings.TrimSpace(key) {
		case "packs":
			packs = n
		case "count":
			loose = n
		}
	}
	return packs, loose
}
