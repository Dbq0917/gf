// Copyright GoFrame Author(https://goframe.org). All Rights Reserved.
//
// This Source Code Form is subject to the terms of the MIT License.
// If a copy of the MIT was not distributed with this file,
// You can obtain one at https://github.com/gogf/gf.

// This file implements the checksummed manifest journal and atomic snapshot.

package gchunk

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"

	"github.com/gogf/gf/v2/errors/gcode"
	"github.com/gogf/gf/v2/errors/gerror"
	"github.com/gogf/gf/v2/internal/intlog"
)

const (
	// journalFrameHeaderSize is the length prefix plus CRC-32 checksum.
	journalFrameHeaderSize = 8

	// maxJournalFrameSize bounds one manifest journal frame.
	maxJournalFrameSize = 8 << 20
)

// journalEvent is one complete manifest revision stored in the journal.
type journalEvent struct {
	// Revision is the manifest revision carried by this event.
	Revision uint64 `json:"revision"`
	// Manifest is the complete manifest state at this revision.
	Manifest Manifest `json:"manifest"`
}

// writeManifestState appends the new revision to the journal before replacing
// the snapshot. The caller must hold the job lock.
func (m *Manager) writeManifestState(ctx context.Context, manifest *Manifest) error {
	if manifest == nil {
		return gerror.WrapCode(gcode.CodeInvalidParameter, ErrManifestCorrupt, `nil manifest`)
	}
	if err := validateManifest(manifest); err != nil {
		return err
	}
	jobDir := m.jobDir(manifest.JobID)
	if err := m.appendJournal(ctx, jobDir, manifest); err != nil {
		return err
	}
	if err := m.writeSnapshot(jobDir, manifest); err != nil {
		return err
	}
	return nil
}

// appendJournal appends one length-prefixed, CRC-32 protected manifest frame.
func (m *Manager) appendJournal(ctx context.Context, jobDir string, manifest *Manifest) error {
	payload, err := json.Marshal(journalEvent{
		Revision: manifest.Revision,
		Manifest: *manifest,
	})
	if err != nil {
		return gerror.Wrapf(err, `encode chunk manifest journal event failed`)
	}
	if len(payload) > maxJournalFrameSize {
		return gerror.WrapCode(
			gcode.CodeInvalidParameter,
			ErrInvalidParameter,
			`chunk manifest journal frame is too large`,
		)
	}
	frame := make([]byte, journalFrameHeaderSize+len(payload))
	binary.BigEndian.PutUint32(frame[:4], uint32(len(payload)))
	binary.BigEndian.PutUint32(frame[4:8], crc32.ChecksumIEEE(payload))
	copy(frame[journalFrameHeaderSize:], payload)

	journalPath := filepath.Join(jobDir, journalFileName)
	file, err := os.OpenFile(journalPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return gerror.Wrapf(err, `open chunk manifest journal %q failed`, journalPath)
	}
	offset, err := file.Seek(0, io.SeekEnd)
	if err != nil {
		if closeErr := file.Close(); closeErr != nil {
			intlog.Errorf(ctx, `close chunk manifest journal %q failed: %+v`, journalPath, closeErr)
		}
		return gerror.Wrapf(err, `seek chunk manifest journal %q failed`, journalPath)
	}
	if _, err = file.Write(frame); err != nil {
		truncateErr := file.Truncate(offset)
		closeErr := file.Close()
		if truncateErr != nil {
			return gerror.Wrapf(
				errors.Join(err, truncateErr, closeErr),
				`append and rollback chunk manifest journal %q failed`,
				journalPath,
			)
		}
		if closeErr != nil {
			return gerror.Wrapf(errors.Join(err, closeErr), `append chunk manifest journal %q failed`, journalPath)
		}
		return gerror.Wrapf(err, `append chunk manifest journal %q failed`, journalPath)
	}
	if err = file.Sync(); err != nil {
		closeErr := file.Close()
		if closeErr != nil {
			err = errors.Join(err, closeErr)
		}
		return gerror.Wrapf(err, `sync chunk manifest journal %q failed`, journalPath)
	}
	if err = file.Close(); err != nil {
		return gerror.Wrapf(err, `close chunk manifest journal %q failed`, journalPath)
	}
	return nil
}

// writeSnapshot writes manifest.json through a temporary file and replacement.
func (m *Manager) writeSnapshot(jobDir string, manifest *Manifest) error {
	payload, err := json.Marshal(manifest)
	if err != nil {
		return gerror.Wrapf(err, `encode chunk manifest snapshot failed`)
	}
	temp, err := os.CreateTemp(jobDir, ".manifest-*.tmp")
	if err != nil {
		return gerror.Wrapf(err, `create temporary chunk manifest snapshot failed`)
	}
	tempPath := temp.Name()
	if _, err = temp.Write(payload); err != nil {
		closeErr := temp.Close()
		removeErr := os.Remove(tempPath)
		return gerror.Wrapf(
			errors.Join(err, closeErr, removeErr),
			`write temporary chunk manifest snapshot failed`,
		)
	}
	if err = temp.Sync(); err != nil {
		closeErr := temp.Close()
		removeErr := os.Remove(tempPath)
		return gerror.Wrapf(
			errors.Join(err, closeErr, removeErr),
			`sync temporary chunk manifest snapshot failed`,
		)
	}
	if err = temp.Close(); err != nil {
		removeErr := os.Remove(tempPath)
		return gerror.Wrapf(errors.Join(err, removeErr), `close temporary chunk manifest snapshot failed`)
	}
	if err = replaceFile(tempPath, filepath.Join(jobDir, manifestFileName)); err != nil {
		removeErr := os.Remove(tempPath)
		return gerror.Wrapf(errors.Join(err, removeErr), `replace chunk manifest snapshot failed`)
	}
	return nil
}

// replaceFile renames temp over target, retaining a backup if the platform
// refuses to replace an existing path directly.
func replaceFile(tempPath, targetPath string) error {
	if err := os.Rename(tempPath, targetPath); err == nil {
		return nil
	}
	if _, statErr := os.Stat(targetPath); statErr != nil {
		if errors.Is(statErr, os.ErrNotExist) {
			return os.Rename(tempPath, targetPath)
		}
		return statErr
	}
	backupPath := targetPath + ".bak"
	if err := os.Remove(backupPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := os.Rename(targetPath, backupPath); err != nil {
		return err
	}
	if err := os.Rename(tempPath, targetPath); err != nil {
		restoreErr := os.Rename(backupPath, targetPath)
		return errors.Join(err, restoreErr)
	}
	if err := os.Remove(backupPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

// loadManifest rebuilds the latest manifest from the journal and snapshot.
// When repair is true and the caller holds the job lock, a torn journal tail is
// truncated and a corrupt snapshot is regenerated.
func (m *Manager) loadManifest(ctx context.Context, jobID string, repair bool) (*Manifest, error) {
	if err := validateJobID(jobID); err != nil {
		return nil, err
	}
	jobDir := m.jobDir(jobID)
	snapshot, snapshotPresent, snapshotErr := readSnapshot(jobDir)
	events, goodOffset, tailBroken, journalPresent, journalErr := readJournal(jobDir)

	var chosen *Manifest
	if snapshotErr == nil && snapshot != nil {
		chosen = snapshot
	}
	for index := range events {
		eventManifest := &events[index].Manifest
		if chosen == nil || eventManifest.Revision >= chosen.Revision {
			chosen = eventManifest
		}
	}
	if chosen == nil {
		switch {
		case journalPresent && journalErr == nil:
			return nil, gerror.WrapCodef(
				gcode.CodeInvalidParameter,
				ErrManifestCorrupt,
				`chunk job %q manifest journal contains no recoverable revision`,
				jobID,
			)
		case snapshotPresent:
			return nil, gerror.WrapCodef(
				gcode.CodeInvalidParameter,
				ErrManifestCorrupt,
				`chunk job %q manifest snapshot is corrupt: %v`,
				jobID,
				snapshotErr,
			)
		case journalErr != nil:
			return nil, gerror.WrapCodef(
				gcode.CodeInvalidParameter,
				ErrManifestCorrupt,
				`chunk job %q manifest journal is corrupt: %v`,
				jobID,
				journalErr,
			)
		default:
			hasArtifacts, artifactErr := jobDirHasArtifacts(jobDir)
			if artifactErr != nil {
				return nil, artifactErr
			}
			if hasArtifacts {
				return nil, gerror.WrapCodef(
					gcode.CodeInvalidParameter,
					ErrManifestCorrupt,
					`chunk job %q has data but no readable manifest`,
					jobID,
				)
			}
			return nil, gerror.WrapCodef(
				gcode.CodeInvalidParameter,
				ErrManifestNotFound,
				`chunk job %q manifest was not found`,
				jobID,
			)
		}
	}
	if repair {
		if journalErr != nil {
			return nil, gerror.WrapCodef(
				gcode.CodeInvalidParameter,
				ErrManifestCorrupt,
				`chunk job %q manifest journal is unreadable: %v`,
				jobID,
				journalErr,
			)
		}
		if tailBroken {
			if err := truncateJournal(jobDir, goodOffset); err != nil {
				return nil, err
			}
			intlog.Print(ctx, `truncated torn chunk manifest journal for job `, jobID)
		}
		if snapshotErr != nil || snapshot == nil || snapshot.Revision < chosen.Revision {
			if err := m.writeSnapshot(jobDir, chosen); err != nil {
				return nil, err
			}
		}
	}
	return chosen, nil
}

// jobDirHasArtifacts reports whether a job directory contains data beyond the
// transient job lock. Such data without a manifest is treated as corruption so
// a new declaration cannot silently reuse old chunks.
func jobDirHasArtifacts(jobDir string) (bool, error) {
	entries, err := os.ReadDir(jobDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, gerror.Wrapf(err, `read chunk job directory %q failed`, jobDir)
	}
	for _, entry := range entries {
		if entry.Name() == jobLockName {
			continue
		}
		if entry.IsDir() && entry.Name() == chunksDirName {
			chunkEntries, readErr := os.ReadDir(filepath.Join(jobDir, chunksDirName))
			if readErr != nil {
				return false, gerror.Wrapf(readErr, `read chunk directory of job %q failed`, jobDir)
			}
			if len(chunkEntries) == 0 {
				continue
			}
		}
		return true, nil
	}
	return false, nil
}

// readSnapshot reads and validates manifest.json, falling back to a backup left
// by an interrupted replacement.
func readSnapshot(jobDir string) (manifest *Manifest, present bool, err error) {
	var firstErr error
	for _, name := range []string{manifestFileName, manifestBackupFileName} {
		path := filepath.Join(jobDir, name)
		data, readErr := os.ReadFile(path)
		if readErr != nil {
			if errors.Is(readErr, os.ErrNotExist) {
				continue
			}
			if firstErr == nil {
				firstErr = gerror.Wrapf(readErr, `read chunk manifest snapshot %q failed`, path)
			}
			present = true
			continue
		}
		present = true
		parsed := new(Manifest)
		if unmarshalErr := json.Unmarshal(data, parsed); unmarshalErr != nil {
			if firstErr == nil {
				firstErr = gerror.Wrapf(unmarshalErr, `decode chunk manifest snapshot %q failed`, path)
			}
			continue
		}
		if validateErr := validateManifest(parsed); validateErr != nil {
			if firstErr == nil {
				firstErr = gerror.Wrapf(validateErr, `validate chunk manifest snapshot %q failed`, path)
			}
			continue
		}
		return parsed, true, nil
	}
	return nil, present, firstErr
}

// readJournal scans all complete journal frames and reports the offset after the
// last valid frame. A torn or corrupt tail is reported through tailBroken.
func readJournal(jobDir string) (events []journalEvent, goodOffset int64, tailBroken bool, present bool, err error) {
	path := filepath.Join(jobDir, journalFileName)
	data, readErr := os.ReadFile(path)
	if readErr != nil {
		if errors.Is(readErr, os.ErrNotExist) {
			return nil, 0, false, false, nil
		}
		return nil, 0, false, true, gerror.Wrapf(readErr, `read chunk manifest journal %q failed`, path)
	}
	present = true
	for offset := 0; offset < len(data); {
		if len(data)-offset < journalFrameHeaderSize {
			tailBroken = true
			break
		}
		length := int(binary.BigEndian.Uint32(data[offset : offset+4]))
		if length <= 0 || length > maxJournalFrameSize || len(data)-offset-journalFrameHeaderSize < length {
			tailBroken = true
			break
		}
		payloadStart := offset + journalFrameHeaderSize
		payloadEnd := payloadStart + length
		payload := data[payloadStart:payloadEnd]
		if crc32.ChecksumIEEE(payload) != binary.BigEndian.Uint32(data[offset+4:offset+8]) {
			tailBroken = true
			break
		}
		var event journalEvent
		if unmarshalErr := json.Unmarshal(payload, &event); unmarshalErr != nil {
			tailBroken = true
			break
		}
		if event.Revision != event.Manifest.Revision {
			tailBroken = true
			break
		}
		if validateErr := validateManifest(&event.Manifest); validateErr != nil {
			tailBroken = true
			break
		}
		events = append(events, event)
		offset = payloadEnd
		goodOffset = int64(offset)
	}
	return events, goodOffset, tailBroken, true, nil
}

// truncateJournal removes a torn journal tail after the last valid frame.
func truncateJournal(jobDir string, offset int64) error {
	path := filepath.Join(jobDir, journalFileName)
	file, err := os.OpenFile(path, os.O_WRONLY, 0o600)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return gerror.Wrapf(err, `open chunk manifest journal %q for repair failed`, path)
	}
	if err = file.Truncate(offset); err != nil {
		closeErr := file.Close()
		return gerror.Wrapf(errors.Join(err, closeErr), `truncate chunk manifest journal %q failed`, path)
	}
	if err = file.Sync(); err != nil {
		closeErr := file.Close()
		return gerror.Wrapf(errors.Join(err, closeErr), `sync chunk manifest journal %q failed`, path)
	}
	if err = file.Close(); err != nil {
		return gerror.Wrapf(err, `close chunk manifest journal %q failed`, path)
	}
	return nil
}
