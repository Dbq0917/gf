// Copyright GoFrame Author(https://goframe.org). All Rights Reserved.
//
// This Source Code Form is subject to the terms of the MIT License.
// If a copy of the MIT was not distributed with this file,
// You can obtain one at https://github.com/gogf/gf.

// Package gchunk implements resumable chunked uploads whose final files are
// published only after every declared chunk has been received and verified.
//
// A job has one immutable manifest declaring the expected chunk count, total
// size, per-chunk sizes and optional per-chunk SHA-256 digests. Manifest
// updates are appended to a checksummed journal before an atomic snapshot is
// written, so a corrupt snapshot can be rebuilt from the journal.
//
// Chunks are written independently under per-chunk locks, merged under one
// per-job publication lock, and published with an atomic rename. Incomplete
// jobs never produce a final file. Stale incomplete jobs can be reclaimed with
// Cleanup using both an age limit and a bounded amount of retained data.
package gchunk

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/gogf/gf/v2/errors/gcode"
	"github.com/gogf/gf/v2/errors/gerror"
	"github.com/gogf/gf/v2/internal/intlog"
)

const (
	// manifestVersion is the current on-disk manifest format version.
	manifestVersion = 1

	// defaultTempTTL is how long an incomplete job is retained by default.
	defaultTempTTL = 24 * time.Hour

	// defaultMaxIncompleteBytes is the default byte budget for incomplete jobs.
	defaultMaxIncompleteBytes int64 = 1 << 30

	// defaultMaxIncompleteJobs is the default count budget for incomplete jobs.
	defaultMaxIncompleteJobs = 1024

	// defaultLockTimeout is the default wait time for a per-job or per-chunk lock.
	defaultLockTimeout = 30 * time.Second

	// defaultLockStaleAfter is when an abandoned lock directory is forcibly reclaimed.
	defaultLockStaleAfter = 30 * time.Minute

	// jobsDirName is the directory containing all upload jobs.
	jobsDirName = "jobs"

	// filesDirName is the directory containing published files.
	filesDirName = "files"

	// quarantineDirName is the directory containing isolated broken jobs or outputs.
	quarantineDirName = "quarantine"

	// chunksDirName is the directory containing received chunk files.
	chunksDirName = "chunks"

	// manifestFileName is the atomic manifest snapshot file name.
	manifestFileName = "manifest.json"

	// manifestBackupFileName is the previous snapshot retained during replacement.
	manifestBackupFileName = "manifest.json.bak"

	// journalFileName is the append-only checksummed manifest journal.
	journalFileName = "manifest.journal"

	// jobLockName is the publication lock directory guarding manifest changes.
	jobLockName = "job.lock"
)

// Status is the lifecycle state of a chunked upload job.
type Status string

const (
	// StatusUploading means chunks are still being received.
	StatusUploading Status = "uploading"
	// StatusCompleted means every chunk was verified and the final file published.
	StatusCompleted Status = "completed"
)

// Chunk describes one expected chunk declared by a job manifest.
type Chunk struct {
	// Index is the zero-based chunk position.
	Index int
	// Size is the exact expected byte size of this chunk.
	Size int64
	// SHA256 is the optional lowercase hexadecimal digest of this chunk.
	SHA256 string
}

// Manifest is the authoritative description of one chunked upload job.
type Manifest struct {
	// Version is the manifest format version.
	Version int
	// JobID is the caller supplied job identifier.
	JobID string
	// FileName is the original file name used when publishing the final file.
	FileName string
	// TotalSize is the exact expected size of the complete file.
	TotalSize int64
	// ChunkSize is the maximum byte size of any chunk.
	ChunkSize int64
	// ChunkCount is the authoritative number of expected chunks.
	ChunkCount int
	// Chunks lists the expected size and optional digest of every chunk.
	Chunks []Chunk
	// CreatedAt is when the job was created.
	CreatedAt time.Time
	// UpdatedAt is when the manifest last changed.
	UpdatedAt time.Time
	// Status is the job lifecycle state.
	Status Status
	// CompletedAt is when the final file was published; zero before completion.
	CompletedAt time.Time
	// OutputPath is the published final file path; empty before completion.
	OutputPath string
	// OutputSize is the published final file size; zero before completion.
	OutputSize int64
	// OutputSHA256 is the lowercase SHA-256 digest of the published final file.
	OutputSHA256 string
	// Revision is a monotonically increasing manifest revision.
	Revision uint64
}

// JobOptions declares the immutable properties of a new chunked upload job.
type JobOptions struct {
	// JobID identifies the job. It must be a single local path component.
	JobID string
	// FileName is the original file name of the complete file.
	FileName string
	// TotalSize is the exact expected size of the complete file.
	TotalSize int64
	// ChunkSize is the maximum byte size of a chunk.
	ChunkSize int64
	// ChunkCount is the expected number of chunks.
	ChunkCount int
	// ChunkSHA256 optionally declares one digest per chunk. When supplied, every
	// chunk is verified against its digest before the job can complete.
	ChunkSHA256 []string
}

// Config controls a Manager.
type Config struct {
	// Dir is the root directory for job metadata, chunks and published files.
	Dir string
	// OutputDir overrides where published files are stored. It defaults to
	// Dir/files when empty.
	OutputDir string
	// TempTTL is how long an inactive incomplete job is retained.
	TempTTL time.Duration
	// MaxIncompleteBytes bounds the total bytes retained by incomplete jobs.
	MaxIncompleteBytes int64
	// MaxIncompleteJobs bounds the number of retained incomplete jobs.
	MaxIncompleteJobs int
	// LockTimeout is how long to wait for a job or chunk lock.
	LockTimeout time.Duration
	// LockStaleAfter is when an abandoned lock directory may be reclaimed.
	LockStaleAfter time.Duration
	// QuarantineCorruptJobs moves jobs with unrecoverable manifests out of the
	// active job directory so one broken manifest cannot block a whole batch.
	QuarantineCorruptJobs bool
}

// Manager owns a chunked upload storage directory.
type Manager struct {
	config        Config
	root          string
	jobsDir       string
	filesDir      string
	quarantineDir string
}

// New creates a Manager rooted at dir and panics if the directory is invalid.
func New(dir string) *Manager {
	manager, err := NewWithConfig(Config{Dir: dir})
	if err != nil {
		panic(gerror.Wrapf(err, `initialize chunk manager at directory %q failed`, dir))
	}
	return manager
}

// NewWithConfig creates a Manager with the given configuration.
func NewWithConfig(config Config) (*Manager, error) {
	if config.Dir == "" {
		return nil, gerror.WrapCode(
			gcode.CodeInvalidParameter,
			ErrInvalidParameter,
			`chunk manager requires a non-empty Config.Dir`,
		)
	}
	root, err := filepath.Abs(config.Dir)
	if err != nil {
		return nil, gerror.Wrapf(err, `resolve chunk directory %q failed`, config.Dir)
	}
	if config.OutputDir == "" {
		config.OutputDir = filepath.Join(root, filesDirName)
	}
	if config.TempTTL <= 0 {
		config.TempTTL = defaultTempTTL
	}
	if config.MaxIncompleteBytes < 0 {
		return nil, gerror.WrapCode(
			gcode.CodeInvalidParameter,
			ErrInvalidParameter,
			`Config.MaxIncompleteBytes cannot be negative`,
		)
	}
	if config.MaxIncompleteBytes == 0 {
		config.MaxIncompleteBytes = defaultMaxIncompleteBytes
	}
	if config.MaxIncompleteJobs <= 0 {
		config.MaxIncompleteJobs = defaultMaxIncompleteJobs
	}
	if config.LockTimeout <= 0 {
		config.LockTimeout = defaultLockTimeout
	}
	if config.LockStaleAfter <= 0 {
		config.LockStaleAfter = defaultLockStaleAfter
	}
	manager := &Manager{
		config:        config,
		root:          root,
		jobsDir:       filepath.Join(root, jobsDirName),
		filesDir:      config.OutputDir,
		quarantineDir: filepath.Join(root, quarantineDirName),
	}
	for _, dir := range []string{manager.jobsDir, manager.filesDir, manager.quarantineDir} {
		if err = os.MkdirAll(dir, 0o755); err != nil {
			return nil, gerror.Wrapf(err, `create chunk directory %q failed`, dir)
		}
	}
	return manager, nil
}

// Dir returns the absolute root directory of the manager.
func (m *Manager) Dir() string {
	return m.root
}

// Begin creates a job, or returns the existing job when the options are
// identical. Changing the chunk count or total size of an existing job is
// rejected, which prevents a smaller chunk list from being merged as if it
// were the original file.
func (m *Manager) Begin(ctx context.Context, options JobOptions) (*Manifest, error) {
	expected, err := manifestFromOptions(options)
	if err != nil {
		return nil, err
	}
	jobDir := m.jobDir(expected.JobID)
	// The job lock serializes creation, status changes and publication.
	lock, err := m.acquireLock(ctx, filepath.Join(jobDir, jobLockName))
	if err != nil {
		return nil, err
	}
	defer func() {
		if releaseErr := lock.Release(); releaseErr != nil {
			intlog.Errorf(ctx, `release chunk job lock for "%s" failed: %+v`, expected.JobID, releaseErr)
		}
	}()
	if err = os.MkdirAll(jobDir, 0o755); err != nil {
		return nil, gerror.Wrapf(err, `create chunk job directory %q failed`, jobDir)
	}
	existing, loadErr := m.loadManifest(ctx, expected.JobID, true)
	switch {
	case loadErr == nil:
		if !sameJobOptions(existing, options) {
			return nil, gerror.WrapCodef(
				gcode.CodeInvalidParameter,
				ErrManifestConflict,
				`chunk job "%s" already declares a different file`,
				options.JobID,
			)
		}
		return existing, nil

	case errors.Is(loadErr, ErrManifestNotFound):
		expected.Revision = 1
		expected.CreatedAt = time.Now()
		expected.UpdatedAt = expected.CreatedAt
		expected.Status = StatusUploading
		expected.CompletedAt = time.Time{}
		expected.OutputPath = ""
		expected.OutputSize = 0
		expected.OutputSHA256 = ""
		if err = m.writeManifestState(ctx, expected); err != nil {
			return nil, err
		}
		return expected, nil

	default:
		return nil, loadErr
	}
}

// Status returns the current manifest plus the received and missing chunk list.
func (m *Manager) Status(ctx context.Context, jobID string) (*JobStatus, error) {
	manifest, err := m.loadManifest(ctx, jobID, false)
	if err != nil {
		return nil, err
	}
	status := &JobStatus{
		Manifest: manifest,
	}
	for _, chunk := range manifest.Chunks {
		info, statErr := os.Stat(m.chunkPath(jobID, chunk.Index))
		if statErr == nil && info.Mode().IsRegular() && info.Size() == chunk.Size {
			status.ReceivedChunks = append(status.ReceivedChunks, chunk.Index)
			status.ReceivedSize += info.Size()
			continue
		}
		status.MissingChunks = append(status.MissingChunks, chunk.Index)
	}
	return status, nil
}

// JobStatus is a point-in-time view of a chunked upload job.
type JobStatus struct {
	// Manifest is the authoritative job manifest.
	Manifest *Manifest
	// ReceivedChunks contains the zero-based indexes of fully received chunks.
	ReceivedChunks []int
	// MissingChunks contains the zero-based indexes of missing or short chunks.
	MissingChunks []int
	// ReceivedSize is the total byte size of currently received chunks.
	ReceivedSize int64
}

// Complete reports whether the job has published a final file.
func (s *JobStatus) Complete() bool {
	return s.Manifest != nil && s.Manifest.Status == StatusCompleted
}

// jobDir returns the directory of a job after validating the job identifier.
func (m *Manager) jobDir(jobID string) string {
	return filepath.Join(m.jobsDir, jobID)
}

// chunkPath returns the path of one chunk after validating the job identifier.
func (m *Manager) chunkPath(jobID string, index int) string {
	return filepath.Join(m.jobsDir, jobID, chunksDirName, chunkFileName(index))
}

// chunkFileName returns the stable name of a chunk file.
func chunkFileName(index int) string {
	return fmt.Sprintf("%08d.part", index)
}

// validateJobID rejects identifiers that could escape the job directory.
func validateJobID(jobID string) error {
	if jobID == "" || jobID == "." || jobID == ".." || !filepath.IsLocal(jobID) {
		return gerror.WrapCodef(
			gcode.CodeInvalidParameter,
			ErrInvalidParameter,
			`chunk job id %q must be a single local path component`,
			jobID,
		)
	}
	return nil
}

// validateFileName rejects names that could escape the output directory.
func validateFileName(fileName string) error {
	if fileName == "" || fileName == "." || fileName == ".." || filepath.Base(fileName) != fileName {
		return gerror.WrapCodef(
			gcode.CodeInvalidParameter,
			ErrInvalidParameter,
			`chunk file name %q must be a single local path component`,
			fileName,
		)
	}
	return nil
}

// manifestFromOptions validates options and derives the immutable manifest.
func manifestFromOptions(options JobOptions) (*Manifest, error) {
	if err := validateJobID(options.JobID); err != nil {
		return nil, err
	}
	if err := validateFileName(options.FileName); err != nil {
		return nil, err
	}
	if options.TotalSize <= 0 {
		return nil, gerror.WrapCode(
			gcode.CodeInvalidParameter,
			ErrInvalidParameter,
			`chunk job requires a positive TotalSize`,
		)
	}
	if options.ChunkSize <= 0 {
		return nil, gerror.WrapCode(
			gcode.CodeInvalidParameter,
			ErrInvalidParameter,
			`chunk job requires a positive ChunkSize`,
		)
	}
	if options.ChunkCount <= 0 {
		return nil, gerror.WrapCode(
			gcode.CodeInvalidParameter,
			ErrInvalidParameter,
			`chunk job requires a positive ChunkCount`,
		)
	}
	if len(options.ChunkSHA256) != 0 && len(options.ChunkSHA256) != options.ChunkCount {
		return nil, gerror.WrapCode(
			gcode.CodeInvalidParameter,
			ErrInvalidParameter,
			`ChunkSHA256 must be empty or contain one digest per chunk`,
		)
	}
	expectedCount := (options.TotalSize + options.ChunkSize - 1) / options.ChunkSize
	if int64(options.ChunkCount) != expectedCount {
		return nil, gerror.WrapCodef(
			gcode.CodeInvalidParameter,
			ErrInvalidParameter,
			`ChunkCount %d does not match TotalSize %d and ChunkSize %d`,
			options.ChunkCount,
			options.TotalSize,
			options.ChunkSize,
		)
	}
	manifest := &Manifest{
		Version:    manifestVersion,
		JobID:      options.JobID,
		FileName:   options.FileName,
		TotalSize:  options.TotalSize,
		ChunkSize:  options.ChunkSize,
		ChunkCount: options.ChunkCount,
		Chunks:     make([]Chunk, options.ChunkCount),
	}
	for index := 0; index < options.ChunkCount; index++ {
		size := options.ChunkSize
		if index == options.ChunkCount-1 {
			size = options.TotalSize - int64(index)*options.ChunkSize
		}
		var digest string
		if len(options.ChunkSHA256) != 0 {
			digest = strings.ToLower(options.ChunkSHA256[index])
			if len(digest) != sha256.Size*2 {
				return nil, gerror.WrapCodef(
					gcode.CodeInvalidParameter,
					ErrInvalidParameter,
					`chunk %d has an invalid SHA-256 digest %q`,
					index,
					options.ChunkSHA256[index],
				)
			}
			if _, err := hex.DecodeString(digest); err != nil {
				return nil, gerror.WrapCodef(
					gcode.CodeInvalidParameter,
					ErrInvalidParameter,
					`chunk %d has an invalid SHA-256 digest %q`,
					index,
					options.ChunkSHA256[index],
				)
			}
		}
		manifest.Chunks[index] = Chunk{
			Index:  index,
			Size:   size,
			SHA256: digest,
		}
	}
	if err := validateManifest(manifest); err != nil {
		return nil, err
	}
	return manifest, nil
}

// sameJobOptions compares the immutable declaration of two jobs.
func sameJobOptions(manifest *Manifest, options JobOptions) bool {
	if manifest == nil {
		return false
	}
	if manifest.FileName != options.FileName ||
		manifest.TotalSize != options.TotalSize ||
		manifest.ChunkSize != options.ChunkSize ||
		manifest.ChunkCount != options.ChunkCount {
		return false
	}
	if len(options.ChunkSHA256) == 0 {
		for _, chunk := range manifest.Chunks {
			if chunk.SHA256 != "" {
				return false
			}
		}
		return true
	}
	if len(options.ChunkSHA256) != len(manifest.Chunks) {
		return false
	}
	for index, digest := range options.ChunkSHA256 {
		if strings.ToLower(digest) != manifest.Chunks[index].SHA256 {
			return false
		}
	}
	return true
}

// validateManifest verifies that the immutable manifest fields are consistent.
func validateManifest(manifest *Manifest) error {
	if manifest == nil {
		return gerror.WrapCode(gcode.CodeInvalidParameter, ErrManifestCorrupt, `nil manifest`)
	}
	if manifest.Version != manifestVersion {
		return gerror.WrapCodef(
			gcode.CodeInvalidParameter,
			ErrManifestCorrupt,
			`unsupported chunk manifest version %d`,
			manifest.Version,
		)
	}
	if err := validateJobID(manifest.JobID); err != nil {
		return gerror.WrapCode(gcode.CodeInvalidParameter, ErrManifestCorrupt, err.Error())
	}
	if err := validateFileName(manifest.FileName); err != nil {
		return gerror.WrapCode(gcode.CodeInvalidParameter, ErrManifestCorrupt, err.Error())
	}
	if manifest.Revision == 0 {
		return gerror.WrapCode(gcode.CodeInvalidParameter, ErrManifestCorrupt, `manifest revision is zero`)
	}
	if manifest.Status != StatusUploading && manifest.Status != StatusCompleted {
		return gerror.WrapCodef(
			gcode.CodeInvalidParameter,
			ErrManifestCorrupt,
			`invalid chunk job status %q`,
			manifest.Status,
		)
	}
	if manifest.TotalSize <= 0 || manifest.ChunkSize <= 0 || manifest.ChunkCount <= 0 {
		return gerror.WrapCode(gcode.CodeInvalidParameter, ErrManifestCorrupt, `manifest sizes are invalid`)
	}
	if len(manifest.Chunks) != manifest.ChunkCount {
		return gerror.WrapCode(gcode.CodeInvalidParameter, ErrManifestCorrupt, `manifest chunk count is inconsistent`)
	}
	var expectedCount = (manifest.TotalSize + manifest.ChunkSize - 1) / manifest.ChunkSize
	if int64(manifest.ChunkCount) != expectedCount {
		return gerror.WrapCode(gcode.CodeInvalidParameter, ErrManifestCorrupt, `manifest chunk count is inconsistent`)
	}
	for index, chunk := range manifest.Chunks {
		if chunk.Index != index {
			return gerror.WrapCodef(
				gcode.CodeInvalidParameter,
				ErrManifestCorrupt,
				`manifest chunk %d declares index %d`,
				index,
				chunk.Index,
			)
		}
		expectedSize := manifest.ChunkSize
		if index == manifest.ChunkCount-1 {
			expectedSize = manifest.TotalSize - int64(index)*manifest.ChunkSize
		}
		if chunk.Size != expectedSize {
			return gerror.WrapCodef(
				gcode.CodeInvalidParameter,
				ErrManifestCorrupt,
				`manifest chunk %d declares size %d, expected %d`,
				index,
				chunk.Size,
				expectedSize,
			)
		}
		if chunk.SHA256 != "" {
			if len(chunk.SHA256) != sha256.Size*2 {
				return gerror.WrapCodef(
					gcode.CodeInvalidParameter,
					ErrManifestCorrupt,
					`manifest chunk %d has an invalid digest`,
					index,
				)
			}
			if _, err := hex.DecodeString(chunk.SHA256); err != nil {
				return gerror.WrapCodef(
					gcode.CodeInvalidParameter,
					ErrManifestCorrupt,
					`manifest chunk %d has an invalid digest`,
					index,
				)
			}
		}
	}
	if manifest.Status == StatusCompleted {
		if manifest.CompletedAt.IsZero() || manifest.OutputPath == "" ||
			manifest.OutputSize <= 0 || manifest.OutputSHA256 == "" {
			return gerror.WrapCode(gcode.CodeInvalidParameter, ErrManifestCorrupt, `completed manifest is missing output fields`)
		}
	} else if !manifest.CompletedAt.IsZero() || manifest.OutputPath != "" ||
		manifest.OutputSize != 0 || manifest.OutputSHA256 != "" {
		return gerror.WrapCode(gcode.CodeInvalidParameter, ErrManifestCorrupt, `incomplete manifest has output fields`)
	}
	return nil
}

// ChunkSizeAt returns the exact expected size of the chunk at index.
func (m *Manifest) ChunkSizeAt(index int) (int64, error) {
	if m == nil || index < 0 || index >= len(m.Chunks) {
		return 0, gerror.WrapCodef(
			gcode.CodeInvalidParameter,
			ErrChunkIndex,
			`chunk index %d is outside [0, %d)`,
			index,
			len(m.Chunks),
		)
	}
	return m.Chunks[index].Size, nil
}

// ChunkDigestAt returns the optional expected digest of the chunk at index.
func (m *Manifest) ChunkDigestAt(index int) string {
	if m == nil || index < 0 || index >= len(m.Chunks) {
		return ""
	}
	return m.Chunks[index].SHA256
}

// sortedIndexes returns a stable ascending copy of indexes.
func sortedIndexes(indexes []int) []int {
	sorted := append([]int(nil), indexes...)
	sort.Ints(sorted)
	return sorted
}
