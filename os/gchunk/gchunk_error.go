// Copyright GoFrame Author(https://goframe.org). All Rights Reserved.
//
// This Source Code Form is subject to the terms of the MIT License.
// If a copy of the MIT was not distributed with this file,
// You can obtain one at https://github.com/gogf/gf.

// This file defines the public result and error types of gchunk.

package gchunk

import (
	"errors"
	"fmt"
)

var (
	// ErrInvalidParameter marks an invalid job option or configuration value.
	ErrInvalidParameter = errors.New("invalid chunk job parameter")
	// ErrManifestNotFound marks a job without a readable manifest snapshot or journal.
	ErrManifestNotFound = errors.New("chunk job manifest not found")
	// ErrManifestCorrupt marks a manifest that cannot be rebuilt from its snapshot or journal.
	ErrManifestCorrupt = errors.New("chunk job manifest is corrupt")
	// ErrManifestConflict marks an attempt to redefine an existing job with different options.
	ErrManifestConflict = errors.New("chunk job manifest conflicts with existing job")
	// ErrChunkIndex marks an out-of-range chunk index.
	ErrChunkIndex = errors.New("chunk index is out of range")
	// ErrChunkSizeMismatch marks a chunk whose byte size differs from the manifest.
	ErrChunkSizeMismatch = errors.New("chunk size does not match manifest")
	// ErrChunkChecksumMismatch marks a chunk whose digest differs from the manifest.
	ErrChunkChecksumMismatch = errors.New("chunk checksum does not match manifest")
	// ErrIncompleteJob marks a merge rejected because chunks are missing or short.
	ErrIncompleteJob = errors.New("chunk job is incomplete")
	// ErrJobCompleted marks an attempt to write a chunk to a completed job.
	ErrJobCompleted = errors.New("chunk job already completed")
	// ErrOutputCorrupt marks a completed job whose published file is missing or damaged.
	ErrOutputCorrupt = errors.New("published chunk job output is corrupt")
)

// IncompleteError reports exactly which chunks prevent a job from being merged.
type IncompleteError struct {
	// JobID is the incomplete job identifier.
	JobID string
	// Missing contains chunk indexes with no readable file.
	Missing []int
	// Mismatched contains chunk indexes whose size differs from the manifest.
	Mismatched []int
}

// Error implements the error interface.
func (e *IncompleteError) Error() string {
	return fmt.Sprintf(
		`chunk job %q is incomplete: missing chunks %v, mismatched chunks %v`,
		e.JobID,
		sortedIndexes(e.Missing),
		sortedIndexes(e.Mismatched),
	)
}

// Is allows errors.Is(err, ErrIncompleteJob) to match.
func (e *IncompleteError) Is(target error) bool {
	return target == ErrIncompleteJob
}

// MergeResult describes one successfully published job.
type MergeResult struct {
	// JobID is the merged job identifier.
	JobID string
	// Path is the published final file path.
	Path string
	// Size is the published file size in bytes.
	Size int64
	// SHA256 is the lowercase SHA-256 digest of the published file.
	SHA256 string
}

// JobFailure describes one job that could not be merged during a batch run.
type JobFailure struct {
	// JobID is the failed job identifier.
	JobID string
	// Err is the merge failure.
	Err error
}

// BatchResult is the outcome of MergeAll. A failure for one job never stops the
// remaining jobs from being attempted.
type BatchResult struct {
	// Merged contains the successfully published jobs.
	Merged []MergeResult
	// Failed contains per-job failures.
	Failed []JobFailure
	// MaintenanceError reports a stale-job cleanup failure that did not stop
	// the merge attempts.
	MaintenanceError error
}

// CleanupResult reports how many stale incomplete jobs were removed.
type CleanupResult struct {
	// RemovedJobs is the number of removed incomplete job directories.
	RemovedJobs int
	// FreedBytes is the approximate number of bytes reclaimed.
	FreedBytes int64
}
