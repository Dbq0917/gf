// Copyright GoFrame Author(https://goframe.org). All Rights Reserved.
//
// This Source Code Form is subject to the terms of the MIT License.
// If a copy of the MIT was not distributed with this file,
// You can obtain one at https://github.com/gogf/gf.

// This file implements bounded reclamation of stale incomplete jobs.

package gchunk

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"time"

	"github.com/gogf/gf/v2/errors/gerror"
	"github.com/gogf/gf/v2/internal/intlog"
)

// cleanupCandidate describes one incomplete job during reclamation.
type cleanupCandidate struct {
	jobID        string
	size         int64
	lastActivity time.Time
}

// Cleanup removes inactive incomplete jobs older than TempTTL, then removes the
// oldest remaining incomplete jobs until both MaxIncompleteBytes and
// MaxIncompleteJobs are satisfied. Completed jobs and their published files are
// never removed.
func (m *Manager) Cleanup(ctx context.Context) (CleanupResult, error) {
	return m.cleanupAt(ctx, time.Now())
}

// cleanupAt is the time-injectable implementation used by Cleanup and tests.
func (m *Manager) cleanupAt(ctx context.Context, now time.Time) (CleanupResult, error) {
	var (
		result     CleanupResult
		failures   []error
		candidates []cleanupCandidate
	)
	entries, err := os.ReadDir(m.jobsDir)
	if err != nil {
		return result, gerror.Wrapf(err, `read chunk jobs directory %q failed`, m.jobsDir)
	}
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			failures = append(failures, gerror.Wrapf(ctxErr, `chunk cleanup canceled`))
			break
		}
		jobID := entry.Name()
		size, lastActivity, sizeErr := m.jobUsage(filepath.Join(m.jobsDir, jobID))
		if sizeErr != nil {
			failures = append(failures, sizeErr)
			continue
		}
		if !m.jobIsIncomplete(ctx, jobID) {
			continue
		}
		candidates = append(candidates, cleanupCandidate{
			jobID:        jobID,
			size:         size,
			lastActivity: lastActivity,
		})
	}
	// Remove jobs that exceeded the inactivity TTL first.
	retained := make([]cleanupCandidate, 0, len(candidates))
	for _, candidate := range candidates {
		if now.Sub(candidate.lastActivity) > m.config.TempTTL {
			removed, removeErr := m.removeJob(ctx, candidate.jobID, candidate.size)
			if removeErr != nil {
				failures = append(failures, removeErr)
				retained = append(retained, candidate)
				continue
			}
			result.RemovedJobs += removed.RemovedJobs
			result.FreedBytes += removed.FreedBytes
			continue
		}
		retained = append(retained, candidate)
	}
	// Enforce the count budget by removing the least recently active jobs.
	sort.Slice(retained, func(i, j int) bool {
		return retained[i].lastActivity.Before(retained[j].lastActivity)
	})
	for len(retained) > m.config.MaxIncompleteJobs {
		candidate := retained[0]
		retained = retained[1:]
		removed, removeErr := m.removeJob(ctx, candidate.jobID, candidate.size)
		if removeErr != nil {
			failures = append(failures, removeErr)
			retained = append(retained, candidate)
			break
		}
		result.RemovedJobs += removed.RemovedJobs
		result.FreedBytes += removed.FreedBytes
	}
	// Enforce the byte budget against the remaining least recently active jobs.
	var retainedBytes int64
	for _, candidate := range retained {
		retainedBytes += candidate.size
	}
	sort.Slice(retained, func(i, j int) bool {
		return retained[i].lastActivity.Before(retained[j].lastActivity)
	})
	for retainedBytes > m.config.MaxIncompleteBytes && len(retained) != 0 {
		candidate := retained[0]
		retained = retained[1:]
		removed, removeErr := m.removeJob(ctx, candidate.jobID, candidate.size)
		if removeErr != nil {
			failures = append(failures, removeErr)
			retained = append(retained, candidate)
			break
		}
		retainedBytes -= candidate.size
		result.RemovedJobs += removed.RemovedJobs
		result.FreedBytes += removed.FreedBytes
	}
	if err = errors.Join(failures...); err != nil {
		return result, gerror.Wrap(err, `chunk cleanup completed with failures`)
	}
	return result, nil
}

// jobIsIncomplete reports whether a job has not published its final file.
func (m *Manager) jobIsIncomplete(ctx context.Context, jobID string) bool {
	manifest, err := m.loadManifest(ctx, jobID, false)
	if err != nil {
		// A corrupt manifest is exactly the kind of half-finished work that must
		// remain reclaimable instead of pinning the whole batch forever.
		return true
	}
	return manifest.Status != StatusCompleted
}

// jobUsage returns the total regular-file size and latest file modification time.
func (m *Manager) jobUsage(jobDir string) (size int64, lastActivity time.Time, err error) {
	walkErr := filepath.WalkDir(jobDir, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		info, infoErr := entry.Info()
		if infoErr != nil {
			return infoErr
		}
		if info.ModTime().After(lastActivity) {
			lastActivity = info.ModTime()
		}
		if entry.IsDir() {
			return nil
		}
		if info.Mode().IsRegular() {
			size += info.Size()
		}
		return nil
	})
	if walkErr != nil {
		if errors.Is(walkErr, os.ErrNotExist) {
			return 0, time.Time{}, nil
		}
		return 0, time.Time{}, gerror.Wrapf(walkErr, `measure chunk job directory %q failed`, jobDir)
	}
	return size, lastActivity, nil
}

// removeJob removes one incomplete job under its publication lock.
func (m *Manager) removeJob(ctx context.Context, jobID string, size int64) (CleanupResult, error) {
	var result CleanupResult
	jobDir := m.jobDir(jobID)
	lock, err := m.acquireLock(ctx, filepath.Join(jobDir, jobLockName))
	if err != nil {
		return result, gerror.Wrapf(err, `lock stale chunk job %q for removal failed`, jobID)
	}
	removeErr := os.RemoveAll(jobDir)
	releaseErr := lock.Release()
	if removeErr != nil || releaseErr != nil {
		return result, gerror.Wrapf(
			errors.Join(removeErr, releaseErr),
			`remove stale chunk job %q failed`,
			jobID,
		)
	}
	intlog.Printf(ctx, `removed stale chunk job "%s" reclaiming %d bytes`, jobID, size)
	result.RemovedJobs = 1
	result.FreedBytes = size
	return result, nil
}
