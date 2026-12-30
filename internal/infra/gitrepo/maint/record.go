package maint

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/osvaldoandrade/ledgerdb/internal/domain"
	"github.com/osvaldoandrade/ledgerdb/internal/platform"
)

// objectStatsFile is domain.ObjectStats as the maintenance record
// stores it. Its fields match ObjectStats one for one, in the same order, so
// the two convert into each other.
type objectStatsFile struct {
	LooseObjects int64 `json:"loose_objects"`
	LooseBytes   int64 `json:"loose_bytes"`
	Packs        int64 `json:"packs"`
	PackBytes    int64 `json:"pack_bytes"`
	IdxBytes     int64 `json:"idx_bytes"`
	// Absent from records written before pending objects were tracked.
	PendingObjects int64 `json:"pending_objects,omitempty"`
}

// fsckRecordFile is the "fsck" member of the record, present only when the
// connectivity check ran.
type fsckRecordFile struct {
	OK bool `json:"ok"`
}

// maintenanceRecordJSON is the on-disk format of MaintenanceRecordFile.
// Fields are only ever added, so other tools can read it; the names and the
// order of the keys are pinned by TestCharacterizationMaintenanceRecordBytes.
type maintenanceRecordJSON struct {
	Version       int             `json:"version"`
	Status        string          `json:"status"`
	Error         string          `json:"error,omitempty"`
	Strategy      string          `json:"strategy,omitempty"`
	StartedAt     time.Time       `json:"started_at"`
	FinishedAt    time.Time       `json:"finished_at"`
	DurationMS    int64           `json:"duration_ms"`
	Before        objectStatsFile `json:"before"`
	After         objectStatsFile `json:"after"`
	Fsck          *fsckRecordFile `json:"fsck,omitempty"`
	LastSuccessAt *time.Time      `json:"last_success_at,omitempty"`
}

// ReadRecord loads the maintenance record of the git directory gitDir; ok is
// false when there is none.
//
// Guarantees: keys missing from the file read as empty and unknown keys are
// ignored, so records of older and newer releases read; FsckRan reports that
// the file has an fsck member.
// Errors: each names the failed step, the read or the parse, and wraps its
// cause; a file that is not such a JSON object, an empty one included, fails
// the parse. Each comes with a zero record and ok false.
// Concurrency: no lock: the writer replaces the file by renaming
// (platform.WriteFileAtomic), so a reader sees the old record or the new
// one, never a mix.
//
// Time: O(s) | Space: O(s), where s is the size of the file.
func ReadRecord(gitDir string) (domain.MaintenanceRecord, bool, error) {
	data, err := os.ReadFile(filepath.Join(gitDir, domain.MaintenanceRecordFile))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return domain.MaintenanceRecord{}, false, nil
		}
		return domain.MaintenanceRecord{}, false, fmt.Errorf("read maintenance record: %w", err)
	}
	var raw maintenanceRecordJSON
	if err := json.Unmarshal(data, &raw); err != nil {
		return domain.MaintenanceRecord{}, false, fmt.Errorf("parse maintenance record: %w", err)
	}
	record := domain.MaintenanceRecord{
		Version:    raw.Version,
		Status:     raw.Status,
		Error:      raw.Error,
		Strategy:   raw.Strategy,
		StartedAt:  raw.StartedAt,
		FinishedAt: raw.FinishedAt,
		Before:     domain.ObjectStats(raw.Before),
		After:      domain.ObjectStats(raw.After),
	}
	if raw.Fsck != nil {
		record.FsckRan = true
		record.FsckOK = raw.Fsck.OK
	}
	if raw.LastSuccessAt != nil {
		record.LastSuccessAt = *raw.LastSuccessAt
	}
	return record, true, nil
}

// recordWriteTexts words a failed step of the record's write, by
// platform.WriteStep; TestAtomicWritersKeepTheirTemporaryNames pins the
// words of a failed create. Read-only.
//
// Invariants: every step platform.WriteFileAtomic can fail at has its
// words (TestWriteRecordWordsEveryStep): a step without them would index
// past the table, and a write that failed would panic instead of saying so.
var recordWriteTexts = [...]string{
	platform.WriteCreate: "create temp file",
	platform.WriteData:   "write " + domain.MaintenanceRecordFile,
	platform.WriteSync:   "sync " + domain.MaintenanceRecordFile,
	platform.WriteClose:  "close " + domain.MaintenanceRecordFile,
	platform.WriteRename: "replace " + domain.MaintenanceRecordFile,
	platform.WriteDir:    "sync directory of " + domain.MaintenanceRecordFile,
}

// WriteRecord replaces the maintenance record of the git directory gitDir
// with record, atomically, flushing as persist says.
//
// Guarantees: JSON indented by two spaces with a final newline; times in
// UTC; duration_ms is FinishedAt minus StartedAt in whole milliseconds; fsck
// and last_success_at left out when unset; replaced as
// platform.WriteFileAtomic says, with mode 0600: the file holds the old
// record or the new one, and no temporary file (".<name>.<random>.tmp")
// stays behind.
// Errors: each names the failed step and wraps its cause: the encoding,
// which no record fails, or a step of the write (recordWriteTexts). Only
// the last step, the flush of the directory persist asks for, fails with
// the new record already in place.
// Concurrency: two writers race and the last rename wins, whole.
//
// Time: O(1) | Space: O(1): the record has a bounded size.
func WriteRecord(gitDir string, record domain.MaintenanceRecord, persist platform.Persist) error {
	raw := maintenanceRecordJSON{
		Version:    record.Version,
		Status:     record.Status,
		Error:      record.Error,
		Strategy:   record.Strategy,
		StartedAt:  record.StartedAt.UTC(),
		FinishedAt: record.FinishedAt.UTC(),
		DurationMS: record.FinishedAt.Sub(record.StartedAt).Milliseconds(),
		Before:     objectStatsFile(record.Before),
		After:      objectStatsFile(record.After),
	}
	if record.FsckRan {
		raw.Fsck = &fsckRecordFile{OK: record.FsckOK}
	}
	if !record.LastSuccessAt.IsZero() {
		last := record.LastSuccessAt.UTC()
		raw.LastSuccessAt = &last
	}
	data, err := json.MarshalIndent(raw, "", "  ")
	if err != nil {
		return fmt.Errorf("encode maintenance record: %w", err)
	}
	step, err := platform.WriteFileAtomic(filepath.Join(gitDir, domain.MaintenanceRecordFile),
		"."+domain.MaintenanceRecordFile+".*.tmp", append(data, '\n'), 0o600, persist)
	if err != nil {
		return fmt.Errorf("%s: %w", recordWriteTexts[step], err)
	}
	return nil
}
