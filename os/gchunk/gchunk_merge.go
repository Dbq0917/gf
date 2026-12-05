// Copyright GoFrame Author(https://goframe.org). All Rights Reserved.
//
// This Source Code Form is subject to the terms of the MIT License.
// If a copy of the MIT was not distributed with this file,
// You can obtain one at https://github.com/gogf/gf.

// This file implements completeness verification, atomic publication and batch isolation.

package gchunk

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/gogf/gf/v2/errors/gerror"
	"github.com/gogf/gf/v2/internal/intlog"
)

// Merge verifies every declared chunk and atomically publishes the final file.
// One per-job lock serializes publication, so concurrent mergers cannot both
// publish different versions of the same job. A missing or short chunk returns
// IncompleteError and leaves no final file behind.
func (m *Manager) Merge(ctx context.Context, jobID string) (*MergeResult, error) {
	if err := validateJobID(jobID); err != nil {
		return nil, err
	}
	jobDir := m.jobDir(jobID)
	lock, err := m.acquireLock(ctx, filepath.Join(jobDir, jobLockName))
	if err != nil {
		return nil, err
	}
	defer func() {
		if releaseErr := lock.Release(); releaseErr != nil {
			intlog.Errorf(ctx, `release chunk merge lock for "%s" failed: %+v`, jobID, releaseErr)
		}
	}()
	manifest, err := m.loadManifest(ctx, jobID, true)
	if err != nil {
		return nil, err
	}
	if manifest.Status == StatusCompleted {
		result, verifyErr := m.verifyPublishedOutput(ctx, manifest)
		if verifyErr == nil {
			return result, nil
		}
		if quarantineErr := m.quarantineOutput(ctx, manifest.OutputPath); quarantineErr != nil {
			return nil, gerror.Wrapf(
				errors.Join(verifyErr, quarantineErr),
				`quarantine corrupt output of chunk job %q failed`,
				jobID,
			)
		}
		manifest.Status = StatusUploading
		manifest.CompletedAt = time.Time{}
		manifest.OutputPath = ""
		manifest.OutputSize = 0
		manifest.OutputSHA256 = ""
		manifest.Revision++
		manifest.UpdatedAt = time.Now()
		if err = m.writeManifestState(ctx, manifest); err != nil {
			return nil, err
		}
	}
	outputPath := m.outputPath(manifest)
	if _, statErr := os.Lstat(outputPath); statErr == nil {
		if quarantineErr := m.quarantineOutput(ctx, outputPath); quarantineErr != nil {
			return nil, gerror.Wrapf(
				quarantineErr,
				`quarantine incomplete output of chunk job %q failed`,
				jobID,
			)
		}
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return nil, gerror.Wrapf(statErr, `inspect existing output %q failed`, outputPath)
	}
	incomplete, err := m.inspectChunks(manifest)
	if err != nil {
		return nil, err
	}
	if len(incomplete.Missing) != 0 || len(incomplete.Mismatched) != 0 {
		return nil, incomplete
	}
	mergedPath, mergedSize, mergedDigest, err := m.mergeChunksToTemp(ctx, manifest)
	if err != nil {
		return nil, err
	}
	if err = os.MkdirAll(filepath.Dir(outputPath), 0o755); err != nil {
		removeErr := os.Remove(mergedPath)
		return nil, gerror.Wrapf(errors.Join(err, removeErr), `create output directory for %q failed`, outputPath)
	}
	if err = replaceFile(mergedPath, outputPath); err != nil {
		removeErr := os.Remove(mergedPath)
		return nil, gerror.Wrapf(errors.Join(err, removeErr), `publish merged chunk job %q failed`, jobID)
	}
	manifest.Status = StatusCompleted
	manifest.CompletedAt = time.Now()
	manifest.OutputPath = outputPath
	manifest.OutputSize = mergedSize
	manifest.OutputSHA256 = mergedDigest
	manifest.Revision++
	manifest.UpdatedAt = manifest.CompletedAt
	if err = m.writeManifestState(ctx, manifest); err != nil {
		return nil, err
	}
	if err = os.RemoveAll(filepath.Join(jobDir, chunksDirName)); err != nil {
		intlog.Errorf(ctx, `remove received chunks for completed job "%s" failed: %+v`, jobID, err)
	}
	return &MergeResult{
		JobID:  jobID,
		Path:   outputPath,
		Size:   mergedSize,
		SHA256: mergedDigest,
	}, nil
}

// MergeAll attempts every job independently. A corrupt manifest or an incomplete
// job is reported in BatchResult.Failed without stopping later jobs.
func (m *Manager) MergeAll(ctx context.Context) (*BatchResult, error) {
	result := &BatchResult{}
	if _, cleanupErr := m.Cleanup(ctx); cleanupErr != nil {
		result.MaintenanceError = cleanupErr
	}
	entries, err := os.ReadDir(m.jobsDir)
	if err != nil {
		return nil, gerror.Wrapf(err, `read chunk jobs directory %q failed`, m.jobsDir)
	}
	for _, entry := range entries {
		if entry.IsDir() == false {
			continue
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return result, gerror.Wrapf(ctxErr, `chunk merge batch canceled`)
		}
		jobID := entry.Name()
		merged, mergeErr := m.Merge(ctx, jobID)
		if mergeErr == nil {
			result.Merged = append(result.Merged, *merged)
			continue
		}
		if errors.Is(mergeErr, ErrManifestCorrupt) && m.config.QuarantineCorruptJobs {
			quarantineErr := m.quarantineJob(ctx, jobID)
			if quarantineErr != nil {
				mergeErr = errors.Join(mergeErr, quarantineErr)
			}
		}
		result.Failed = append(result.Failed, JobFailure{
			JobID: jobID,
			Err:   mergeErr,
		})
	}
	return result, nil
}

// inspectChunks reports missing and size-mismatched chunks without reading data.
func (m *Manager) inspectChunks(manifest *Manifest) (*IncompleteError, error) {
	incomplete := &IncompleteError{JobID: manifest.JobID}
	for _, chunk := range manifest.Chunks {
		path := m.chunkPath(manifest.JobID, chunk.Index)
		info, err := os.Lstat(path)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				incomplete.Missing = append(incomplete.Missing, chunk.Index)
				continue
			}
			return nil, gerror.Wrapf(err, `inspect chunk %d of job %q failed`, chunk.Index, manifest.JobID)
		}
		if !info.Mode().IsRegular() || info.Size() != chunk.Size {
			incomplete.Mismatched = append(incomplete.Mismatched, chunk.Index)
		}
	}
	return incomplete, nil
}

// mergeChunksToTemp concatenates all chunks into a temporary output file and
// verifies every per-chunk digest plus the total size before returning.
func (m *Manager) mergeChunksToTemp(
	ctx context.Context,
	manifest *Manifest,
) (path string, size int64, digest string, err error) {
	outputDir := filepath.Dir(m.outputPath(manifest))
	if err = os.MkdirAll(outputDir, 0o755); err != nil {
		return "", 0, "", gerror.Wrapf(err, `create chunk output directory %q failed`, outputDir)
	}
	temp, err := os.CreateTemp(outputDir, ".merge-*.tmp")
	if err != nil {
		return "", 0, "", gerror.Wrapf(err, `create temporary merged file for job %q failed`, manifest.JobID)
	}
	tempPath := temp.Name()
	overallHasher := sha256.New()
	for _, chunk := range manifest.Chunks {
		chunkPath := m.chunkPath(manifest.JobID, chunk.Index)
		chunkFile, openErr := os.Open(chunkPath)
		if openErr != nil {
			closeErr := temp.Close()
			removeErr := os.Remove(tempPath)
			return "", 0, "", gerror.Wrapf(
				errors.Join(openErr, closeErr, removeErr),
				`open chunk %d of job %q failed`,
				chunk.Index,
				manifest.JobID,
			)
		}
		info, statErr := chunkFile.Stat()
		if statErr != nil {
			closeChunkErr := chunkFile.Close()
			closeErr := temp.Close()
			removeErr := os.Remove(tempPath)
			return "", 0, "", gerror.Wrapf(
				errors.Join(statErr, closeChunkErr, closeErr, removeErr),
				`stat chunk %d of job %q failed`,
				chunk.Index,
				manifest.JobID,
			)
		}
		if !info.Mode().IsRegular() || info.Size() != chunk.Size {
			closeChunkErr := chunkFile.Close()
			closeErr := temp.Close()
			removeErr := os.Remove(tempPath)
			return "", 0, "", gerror.Wrapf(
				errors.Join(ErrChunkSizeMismatch, closeChunkErr, closeErr, removeErr),
				`chunk %d of job %q changed size before merge`,
				chunk.Index,
				manifest.JobID,
			)
		}
		chunkHasher := sha256.New()
		copied, copyErr := io.Copy(
			io.MultiWriter(temp, overallHasher, chunkHasher),
			&contextReader{ctx: ctx, reader: chunkFile},
		)
		closeChunkErr := chunkFile.Close()
		if copyErr != nil {
			closeErr := temp.Close()
			removeErr := os.Remove(tempPath)
			return "", 0, "", gerror.Wrapf(
				errors.Join(copyErr, closeChunkErr, closeErr, removeErr),
				`copy chunk %d of job %q failed`,
				chunk.Index,
				manifest.JobID,
			)
		}
		if closeChunkErr != nil {
			closeErr := temp.Close()
			removeErr := os.Remove(tempPath)
			return "", 0, "", gerror.Wrapf(
				errors.Join(closeChunkErr, closeErr, removeErr),
				`close chunk %d of job %q failed`,
				chunk.Index,
				manifest.JobID,
			)
		}
		if copied != chunk.Size {
			closeErr := temp.Close()
			removeErr := os.Remove(tempPath)
			return "", 0, "", gerror.Wrapf(
				errors.Join(ErrChunkSizeMismatch, closeErr, removeErr),
				`chunk %d of job %q copied %d bytes, expected %d`,
				chunk.Index,
				manifest.JobID,
				copied,
				chunk.Size,
			)
		}
		if chunk.SHA256 != "" && strings.ToLower(hex.EncodeToString(chunkHasher.Sum(nil))) != chunk.SHA256 {
			closeErr := temp.Close()
			removeErr := os.Remove(tempPath)
			return "", 0, "", gerror.Wrapf(
				errors.Join(ErrChunkChecksumMismatch, closeErr, removeErr),
				`chunk %d of job %q failed digest verification`,
				chunk.Index,
				manifest.JobID,
			)
		}
		size += copied
	}
	if size != manifest.TotalSize {
		closeErr := temp.Close()
		removeErr := os.Remove(tempPath)
		return "", 0, "", gerror.Wrapf(
			errors.Join(ErrChunkSizeMismatch, closeErr, removeErr),
			`merged job %q has size %d, expected %d`,
			manifest.JobID,
			size,
			manifest.TotalSize,
		)
	}
	if err = temp.Sync(); err != nil {
		closeErr := temp.Close()
		removeErr := os.Remove(tempPath)
		return "", 0, "", gerror.Wrapf(
			errors.Join(err, closeErr, removeErr),
			`sync merged job %q failed`,
			manifest.JobID,
		)
	}
	if err = temp.Close(); err != nil {
		removeErr := os.Remove(tempPath)
		return "", 0, "", gerror.Wrapf(errors.Join(err, removeErr), `close merged job %q failed`, manifest.JobID)
	}
	digest = strings.ToLower(hex.EncodeToString(overallHasher.Sum(nil)))
	return tempPath, size, digest, nil
}

// verifyPublishedOutput confirms that a completed job still has a complete,
// uncorrupted final file.
func (m *Manager) verifyPublishedOutput(ctx context.Context, manifest *Manifest) (*MergeResult, error) {
	info, err := os.Stat(manifest.OutputPath)
	if err != nil {
		return nil, gerror.Wrapf(
			errors.Join(ErrOutputCorrupt, err),
			`stat completed output %q failed`,
			manifest.OutputPath,
		)
	}
	if !info.Mode().IsRegular() || info.Size() != manifest.OutputSize {
		return nil, gerror.Wrapf(
			ErrOutputCorrupt,
			`completed output %q has size %d, expected %d`,
			manifest.OutputPath,
			info.Size(),
			manifest.OutputSize,
		)
	}
	file, err := os.Open(manifest.OutputPath)
	if err != nil {
		return nil, gerror.Wrapf(errors.Join(ErrOutputCorrupt, err), `open completed output %q failed`, manifest.OutputPath)
	}
	hasher := sha256.New()
	_, copyErr := io.Copy(hasher, &contextReader{ctx: ctx, reader: file})
	closeErr := file.Close()
	if copyErr != nil {
		return nil, gerror.Wrapf(
			errors.Join(ErrOutputCorrupt, copyErr, closeErr),
			`hash completed output %q failed`,
			manifest.OutputPath,
		)
	}
	if closeErr != nil {
		return nil, gerror.Wrapf(errors.Join(ErrOutputCorrupt, closeErr), `close completed output %q failed`, manifest.OutputPath)
	}
	digest := strings.ToLower(hex.EncodeToString(hasher.Sum(nil)))
	if digest != manifest.OutputSHA256 {
		return nil, gerror.Wrapf(
			ErrOutputCorrupt,
			`completed output %q has digest %s, expected %s`,
			manifest.OutputPath,
			digest,
			manifest.OutputSHA256,
		)
	}
	return &MergeResult{
		JobID:  manifest.JobID,
		Path:   manifest.OutputPath,
		Size:   manifest.OutputSize,
		SHA256: digest,
	}, nil
}

// outputPath returns the deterministic final file path of a job.
func (m *Manager) outputPath(manifest *Manifest) string {
	return filepath.Join(m.filesDir, manifest.JobID, manifest.FileName)
}

// quarantineOutput moves an existing output file out of the publication path.
func (m *Manager) quarantineOutput(ctx context.Context, outputPath string) error {
	if outputPath == "" {
		return nil
	}
	if _, err := os.Lstat(outputPath); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return gerror.Wrapf(err, `inspect output %q for quarantine failed`, outputPath)
	}
	if err := os.MkdirAll(m.quarantineDir, 0o755); err != nil {
		return gerror.Wrapf(err, `create chunk quarantine directory %q failed`, m.quarantineDir)
	}
	name := fmt.Sprintf(
		"%s-%d-%s",
		filepath.Base(filepath.Dir(outputPath)),
		time.Now().UnixNano(),
		filepath.Base(outputPath),
	)
	destination := filepath.Join(m.quarantineDir, name)
	if err := os.Rename(outputPath, destination); err != nil {
		return gerror.Wrapf(err, `quarantine output %q failed`, outputPath)
	}
	intlog.Printf(ctx, `quarantined chunk output "%s" to "%s"`, outputPath, destination)
	return nil
}

// quarantineJob moves a corrupt job directory out of the active jobs directory.
func (m *Manager) quarantineJob(ctx context.Context, jobID string) error {
	if err := validateJobID(jobID); err != nil {
		return err
	}
	if err := os.MkdirAll(m.quarantineDir, 0o755); err != nil {
		return gerror.Wrapf(err, `create chunk quarantine directory %q failed`, m.quarantineDir)
	}
	source := m.jobDir(jobID)
	destination := filepath.Join(
		m.quarantineDir,
		fmt.Sprintf("%s-%d", jobID, time.Now().UnixNano()),
	)
	if err := os.Rename(source, destination); err != nil {
		return gerror.Wrapf(err, `quarantine chunk job %q failed`, jobID)
	}
	intlog.Printf(ctx, `quarantined chunk job "%s" to "%s"`, jobID, destination)
	return nil
}
