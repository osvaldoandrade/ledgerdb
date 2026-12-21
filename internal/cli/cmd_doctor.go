package cli

import (
	"encoding/json"
	"fmt"
	"time"

	doctorapp "github.com/osvaldoandrade/ledgerdb/internal/app/doctor"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/gitrepo"
	"github.com/osvaldoandrade/ledgerdb/internal/infra/sqlitemaint"
	"github.com/osvaldoandrade/ledgerdb/internal/platform"
	"github.com/spf13/cobra"
)

// Doctor exit codes. They overlap the generic error codes on purpose (the
// contract is "0 healthy, 1 warn, 2 critical"); a doctor that cannot inspect
// the repository at all prints an error JSON on stderr instead of a report.
const (
	doctorExitWarn     = 1
	doctorExitCritical = 2
)

func init() {
	registerCommand("", newDoctorCmd)
}

func newDoctorCmd(opts *RootOptions) *cobra.Command {
	var dbPath string
	cmd := &cobra.Command{
		Use:   "doctor",
		Short: "Report repository health (exit 0 ok, 1 warn, 2 critical)",
		Long: `Inspects the repository without modifying it and reports one line per check:

  main_ref           refs/heads/main readable and pointing to a commit
  manifest           db.yaml present and consistent with the documents tree
  loose_objects      warn >= ` + fmt.Sprint(doctorapp.LooseObjectsWarn) + `, critical >= ` + fmt.Sprint(doctorapp.LooseObjectsCritical) + ` (run "ledgerdb maintenance run")
  packs              warn >= ` + fmt.Sprint(doctorapp.PacksWarn) + `, critical >= ` + fmt.Sprint(doctorapp.PacksCritical) + ` pack files
  stale_locks        git *.lock files older than 30s (crashed git processes)
  gc_auto            gc.auto must be 0 so git never gcs concurrently with writers
  remote             ahead/behind refs/remotes/origin/main
  sidecar            ledger_index_state.last_commit vs main (with --db)
  maintenance        last "maintenance run" outcome

The report status is the worst check status. Exit code: 0 ok, 1 warn,
2 critical. When the repository cannot be inspected at all, an error is
printed on stderr (JSON with --json) and the usual error exit code is used.`,
		Args:              cobra.NoArgs,
		PersistentPreRunE: preRunWithoutManifest(opts),
		RunE: func(cmd *cobra.Command, _ []string) error {
			service := doctorapp.NewService(gitrepo.NewInspector(), sqlitemaint.New(), platform.RealClock{})
			report, err := service.Diagnose(cmd.Context(), opts.RepoPath, doctorapp.Options{DBPath: dbPath})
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
	cmd.Flags().StringVar(&dbPath, "db", "", "Path to the SQLite index sidecar (enables the sidecar lag check)")
	return cmd
}

type doctorCheckOutput struct {
	Name    string `json:"name"`
	Status  string `json:"status"`
	Message string `json:"message"`
}

type doctorMainOutput struct {
	Exists bool   `json:"exists"`
	Hash   string `json:"hash,omitempty"`
	Error  string `json:"error,omitempty"`
}

type doctorFormatOutput struct {
	Found       bool   `json:"found"`
	Layout      string `json:"layout,omitempty"`
	HistoryMode string `json:"history_mode,omitempty"`
	Error       string `json:"error,omitempty"`
}

type doctorManifestOutput struct {
	Present     bool               `json:"present"`
	Layout      string             `json:"layout,omitempty"`
	HistoryMode string             `json:"history_mode,omitempty"`
	Error       string             `json:"error,omitempty"`
	Detected    doctorFormatOutput `json:"detected"`
	// Consistent is omitted when there is nothing to compare.
	Consistent *bool `json:"consistent,omitempty"`
}

type doctorLockOutput struct {
	Path       string `json:"path"`
	AgeSeconds int64  `json:"age_seconds"`
}

type doctorGCAutoOutput struct {
	Set   bool   `json:"set"`
	Value string `json:"value,omitempty"`
	Error string `json:"error,omitempty"`
}

type doctorRemoteOutput struct {
	TrackingRef  string `json:"tracking_ref"`
	Present      bool   `json:"present"`
	Hash         string `json:"hash,omitempty"`
	Ahead        int    `json:"ahead"`
	Behind       int    `json:"behind"`
	LocalMissing bool   `json:"local_missing,omitempty"`
	Error        string `json:"error,omitempty"`
}

type doctorSidecarOutput struct {
	Path          string `json:"path"`
	Exists        bool   `json:"exists"`
	LastCommit    string `json:"last_commit,omitempty"`
	BehindCommits int    `json:"behind_commits"`
	Error         string `json:"error,omitempty"`
}

type doctorMaintenanceOutput struct {
	LastRunAt     *time.Time `json:"last_run_at,omitempty"`
	LastStatus    string     `json:"last_status,omitempty"`
	LastStrategy  string     `json:"last_strategy,omitempty"`
	LastError     string     `json:"last_error,omitempty"`
	LastSuccessAt *time.Time `json:"last_success_at,omitempty"`
	Error         string     `json:"error,omitempty"`
}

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

func toDoctorOutput(report doctorapp.Report) doctorOutput {
	payload := doctorOutput{
		Status:    string(report.Status),
		Repo:      report.RepoPath,
		CheckedAt: report.CheckedAt.UTC(),
		Checks:    make([]doctorCheckOutput, 0, len(report.Checks)),
		Main:      doctorMainOutput(report.Main),
		Manifest: doctorManifestOutput{
			Present:     report.Manifest.Present,
			Layout:      report.Manifest.Layout,
			HistoryMode: report.Manifest.HistoryMode,
			Error:       report.Manifest.Error,
			Detected:    doctorFormatOutput(report.Format),
		},
		Objects:    toObjectStatsOutput(report.Objects),
		StaleLocks: make([]doctorLockOutput, 0, len(report.StaleLocks)),
		GCAuto:     doctorGCAutoOutput(report.GCAuto),
		Remote: doctorRemoteOutput{
			TrackingRef:  report.Remote.TrackingRef,
			Present:      report.Remote.Present,
			Hash:         report.Remote.Hash,
			Ahead:        report.Remote.Ahead,
			Behind:       report.Remote.Behind,
			LocalMissing: report.Remote.LocalMissing,
			Error:        report.Remote.Error,
		},
		Maintenance: doctorMaintenanceOutput{Error: report.MaintenanceError},
	}
	for _, check := range report.Checks {
		payload.Checks = append(payload.Checks, doctorCheckOutput{Name: check.Name, Status: string(check.Status), Message: check.Message})
	}
	if report.Manifest.Present && report.Manifest.Error == "" && report.Format.Found {
		consistent := report.Manifest.Layout == report.Format.Layout && report.Manifest.HistoryMode == report.Format.HistoryMode
		payload.Manifest.Consistent = &consistent
	}
	for _, lock := range report.StaleLocks {
		payload.StaleLocks = append(payload.StaleLocks, doctorLockOutput{Path: lock.Path, AgeSeconds: int64(lock.Age / time.Second)})
	}
	if report.Sidecar != nil {
		payload.Sidecar = &doctorSidecarOutput{
			Path:          report.Sidecar.Path,
			Exists:        report.Sidecar.Exists,
			LastCommit:    report.Sidecar.LastCommit,
			BehindCommits: report.Sidecar.BehindCommits,
			Error:         report.Sidecar.Error,
		}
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

func writeDoctorReport(cmd *cobra.Command, report doctorapp.Report, asJSON bool) error {
	out := cmd.OutOrStdout()
	if asJSON {
		encoder := json.NewEncoder(out)
		encoder.SetIndent("", "  ")
		return encoder.Encode(toDoctorOutput(report))
	}
	ui := newRenderer(out, asJSON)
	paint := func(status doctorapp.Status) string {
		label := fmt.Sprintf("%-8s", status)
		switch status {
		case doctorapp.StatusCritical:
			return ui.err(label)
		case doctorapp.StatusWarn:
			return ui.warn(label)
		default:
			return ui.ok(label)
		}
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
