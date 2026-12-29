package cli

import (
	"context"
	"fmt"
	"strconv"
	"time"

	doctorapp "github.com/osvaldoandrade/ledgerdb/internal/app/doctor"
	"github.com/spf13/cobra"
)

// The exit codes of a doctor report. They overlap the generic error codes on
// purpose (the contract is "0 healthy, 1 warn, 2 critical"); a doctor that
// cannot inspect the repository at all prints an error JSON on stderr
// instead of a report.
const (
	doctorExitWarn     = 1
	doctorExitCritical = 2
)

// Diagnoser is what `doctor` calls on its use case, which is bound to the
// repository of the invocation. doctorapp.Service implements it.
type Diagnoser interface {
	// Diagnose inspects the repository and the sidecar of opts without
	// writing, and grades what it finds.
	Diagnose(ctx context.Context, opts doctorapp.Options) (doctorapp.Report, error)
}

// newDoctorCmd builds `doctor`, which grades the health of the repository
// (doctorapp.Service.Diagnose) without changing it, prints the report
// (writeDoctorReport) and exits with the code of its worst check.
//
// Errors: an exitStatusError of code doctorExitWarn or doctorExitCritical
// once the report is printed, which the executor turns into the exit code
// without printing anything else; those of Diagnose when the repository
// cannot be inspected at all (domain.ErrRepoPathRequired for a blank
// --repo, exit 2; the inspector's, exit 1), with no report.
// Concurrency: see RootOptions.
// Why its own pre-run (bind): doctor diagnoses a db.yaml that is damaged or
// missing, so it resolves --repo but must not load the manifest as the
// root's pre-run does.
// Why the help text is built at run time: it prints the thresholds of the
// doctor package, so they cannot drift apart.
//
// Time: O(k) | Space: O(k) for the command, where k is the number of checks
// and lock files reported, plus the diagnosis.
func newDoctorCmd(opts *RootOptions) *cobra.Command {
	var f doctorapp.Options
	cmd := &cobra.Command{
		Use:   "doctor",
		Short: "Report repository health (exit 0 ok, 1 warn, 2 critical)",
		Long: `Inspects the repository without modifying it and reports one line per check:

  main_ref           refs/heads/main readable and pointing to a commit
  manifest           db.yaml present and consistent with the documents tree
  loose_objects      warn >= ` + strconv.Itoa(doctorapp.LooseObjectsWarn) + `, critical >= ` + strconv.Itoa(doctorapp.LooseObjectsCritical) + ` (run "ledgerdb maintenance run")
  packs              warn >= ` + strconv.Itoa(doctorapp.PacksWarn) + `, critical >= ` + strconv.Itoa(doctorapp.PacksCritical) + ` pack files
  stale_locks        git *.lock files older than 30s (crashed git processes)
  gc_auto            gc.auto must be 0 so git never gcs concurrently with writers
  remote             ahead/behind refs/remotes/origin/main
  sidecar            ledger_index_state.last_commit vs main (with --db)
  maintenance        last "maintenance run" outcome

The report status is the worst check status. Exit code: 0 ok, 1 warn,
2 critical. When the repository cannot be inspected at all, an error is
printed on stderr (JSON with --json) and the usual error exit code is used.`,
		Args:              noArgs,
		PersistentPreRunE: opts.bind,
		RunE: func(cmd *cobra.Command, _ []string) error {
			report, err := opts.deps.Maintenance.DoctorService(opts.Config).Diagnose(cmd.Context(), f)
			if err != nil {
				return err
			}
			if err := writeDoctorReport(cmd, report, opts.JSONOutput); err != nil {
				return err
			}
			switch report.Status {
			case doctorapp.StatusCritical:
				return exitStatusError{code: doctorExitCritical, reason: "doctor: critical"}
			case doctorapp.StatusWarn:
				return exitStatusError{code: doctorExitWarn, reason: "doctor: warn"}
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&f.DBPath, "db", "", "Path to the SQLite index sidecar (enables the sidecar lag check)")
	return cmd
}

// doctorCheckOutput is one graded check in the JSON of doctor.
type doctorCheckOutput struct {
	Name    string `json:"name"`
	Status  string `json:"status"`
	Message string `json:"message"`
}

// doctorMainOutput is what doctor found of refs/heads/main.
//
// Invariants: converted from doctorapp.MainFacts, whose fields it has in
// their order.
type doctorMainOutput struct {
	Exists bool   `json:"exists"`
	Hash   string `json:"hash,omitempty"`
	Error  string `json:"error,omitempty"`
}

// doctorFormatOutput is the format doctor detected from the documents.
//
// Invariants: converted from doctorapp.FormatFacts, whose fields it has in
// their order.
type doctorFormatOutput struct {
	Found       bool   `json:"found"`
	Layout      string `json:"layout,omitempty"`
	HistoryMode string `json:"history_mode,omitempty"`
	Error       string `json:"error,omitempty"`
}

// doctorManifestOutput is what doctor found of db.yaml, and the format of
// the documents it is compared with.
type doctorManifestOutput struct {
	Present     bool               `json:"present"`
	Layout      string             `json:"layout,omitempty"`
	HistoryMode string             `json:"history_mode,omitempty"`
	Error       string             `json:"error,omitempty"`
	Detected    doctorFormatOutput `json:"detected"`
	// Consistent is omitted when there is nothing to compare.
	Consistent *bool `json:"consistent,omitempty"`
}

// doctorLockOutput is one stale git lock file, its age in whole seconds.
type doctorLockOutput struct {
	Path       string `json:"path"`
	AgeSeconds int64  `json:"age_seconds"`
}

// doctorGCAutoOutput is the gc.auto setting doctor read.
//
// Invariants: converted from doctorapp.GCAutoFacts, whose fields it has in
// their order.
type doctorGCAutoOutput struct {
	Set   bool   `json:"set"`
	Value string `json:"value,omitempty"`
	Error string `json:"error,omitempty"`
}

// doctorRemoteOutput compares main with its remote tracking ref.
//
// Invariants: converted from doctorapp.RemoteFacts, whose fields it has in
// their order.
type doctorRemoteOutput struct {
	TrackingRef  string `json:"tracking_ref"`
	Present      bool   `json:"present"`
	Hash         string `json:"hash,omitempty"`
	Ahead        int    `json:"ahead"`
	Behind       int    `json:"behind"`
	LocalMissing bool   `json:"local_missing,omitempty"`
	Error        string `json:"error,omitempty"`
}

// doctorSidecarOutput is the lag of the index sidecar behind main (-1 when
// it could not be measured).
//
// Invariants: converted from doctorapp.SidecarFacts, whose fields it has in
// their order.
type doctorSidecarOutput struct {
	Path          string `json:"path"`
	Exists        bool   `json:"exists"`
	LastCommit    string `json:"last_commit,omitempty"`
	BehindCommits int    `json:"behind_commits"`
	Error         string `json:"error,omitempty"`
}

// doctorMaintenanceOutput is the record of the last `maintenance run`, the
// times in UTC; every field is absent when maintenance never ran, and Error
// is set when the record cannot be read.
type doctorMaintenanceOutput struct {
	LastRunAt     *time.Time `json:"last_run_at,omitempty"`
	LastStatus    string     `json:"last_status,omitempty"`
	LastStrategy  string     `json:"last_strategy,omitempty"`
	LastError     string     `json:"last_error,omitempty"`
	LastSuccessAt *time.Time `json:"last_success_at,omitempty"`
	Error         string     `json:"error,omitempty"`
}

// doctorOutput is the JSON of doctor: the worst status, the checks in their
// fixed order and the facts each check graded.
//
// Invariants: Checks and StaleLocks are never nil, so none prints []; Sidecar
// is absent without --db.
type doctorOutput struct {
	Status      string                  `json:"status"`
	Repo        string                  `json:"repo"`
	CheckedAt   time.Time               `json:"checked_at"`
	Checks      []doctorCheckOutput     `json:"checks"`
	Main        doctorMainOutput        `json:"main"`
	Manifest    doctorManifestOutput    `json:"manifest"`
	Objects     objectStatsOutput       `json:"objects"`
	StaleLocks  []doctorLockOutput      `json:"stale_locks"`
	GCAuto      doctorGCAutoOutput      `json:"gc_auto"`
	Remote      doctorRemoteOutput      `json:"remote"`
	Sidecar     *doctorSidecarOutput    `json:"sidecar,omitempty"`
	Maintenance doctorMaintenanceOutput `json:"maintenance"`
}

// toDoctorOutput returns the JSON form of report, every time in UTC.
//
// Guarantees: manifest.consistent is set only when db.yaml is present and
// valid and the documents settle a format, and then says whether both name
// the same layout and history mode.
// Concurrency: pure; safe from any goroutine.
//
// Time: O(k) | Space: O(k), where k is the number of checks and lock files.
func toDoctorOutput(report doctorapp.Report) doctorOutput {
	payload := doctorOutput{
		Status:    string(report.Status),
		Repo:      report.RepoPath,
		CheckedAt: report.CheckedAt.UTC(),
		Checks:    make([]doctorCheckOutput, len(report.Checks)),
		Main:      doctorMainOutput(report.Main),
		Manifest: doctorManifestOutput{
			Present:     report.Manifest.Present,
			Layout:      report.Manifest.Layout,
			HistoryMode: report.Manifest.HistoryMode,
			Error:       report.Manifest.Error,
			Detected:    doctorFormatOutput(report.Format),
		},
		Objects:     objectStatsOutput(report.Objects),
		StaleLocks:  make([]doctorLockOutput, len(report.StaleLocks)),
		GCAuto:      doctorGCAutoOutput(report.GCAuto),
		Remote:      doctorRemoteOutput(report.Remote),
		Maintenance: doctorMaintenanceOutput{Error: report.MaintenanceError},
	}
	for i, check := range report.Checks {
		payload.Checks[i] = doctorCheckOutput{Name: check.Name, Status: string(check.Status), Message: check.Message}
	}
	if report.Manifest.Present && report.Manifest.Error == "" && report.Format.Found {
		consistent := report.Manifest.Layout == report.Format.Layout && report.Manifest.HistoryMode == report.Format.HistoryMode
		payload.Manifest.Consistent = &consistent
	}
	for i, lock := range report.StaleLocks {
		payload.StaleLocks[i] = doctorLockOutput{Path: lock.Path, AgeSeconds: int64(lock.Age / time.Second)}
	}
	if report.Sidecar != nil {
		sidecar := doctorSidecarOutput(*report.Sidecar)
		payload.Sidecar = &sidecar
	}
	if record := report.Maintenance; record != nil {
		finished := record.FinishedAt.UTC()
		payload.Maintenance.LastRunAt = &finished
		payload.Maintenance.LastStatus = record.Status
		payload.Maintenance.LastStrategy = record.Strategy
		payload.Maintenance.LastError = record.Error
		if !record.LastSuccessAt.IsZero() {
			success := record.LastSuccessAt.UTC()
			payload.Maintenance.LastSuccessAt = &success
		}
	}
	return payload
}

// writeDoctorReport prints report on the stdout of cmd: doctorOutput with
// asJSON, else a status line with the repository and one line per check,
// each status padded to eight columns and styled by its grade.
//
// Errors: the writer's; no line is written after the first error.
// Concurrency: see RootOptions.
//
// Time: O(k) | Space: O(k) with asJSON, O(1) without, where k is the number
// of checks and lock files.
func writeDoctorReport(cmd *cobra.Command, report doctorapp.Report, asJSON bool) error {
	out := cmd.OutOrStdout()
	if asJSON {
		return writeJSON(out, toDoctorOutput(report))
	}
	ui := newRenderer(out, false)
	paint := func(status doctorapp.Status) string {
		label := fmt.Sprintf("%-8s", status)
		switch status {
		case doctorapp.StatusCritical:
			return ui.err(label)
		case doctorapp.StatusWarn:
			return ui.warn(label)
		}
		return ui.ok(label)
	}
	if _, err := fmt.Fprintf(out, "%s %s (%s)\n", ui.key("Status:"), paint(report.Status), report.RepoPath); err != nil {
		return err
	}
	for _, check := range report.Checks {
		if _, err := fmt.Fprintf(out, "  %s %-18s %s\n", paint(check.Status), check.Name, check.Message); err != nil {
			return err
		}
	}
	return nil
}
