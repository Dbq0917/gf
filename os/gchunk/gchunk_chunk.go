// Copyright GoFrame Author(https://goframe.org). All Rights Reserved.
//
// This Source Code Form is subject to the terms of the MIT License.
// If a copy of the MIT was not distributed with this file,
// You can obtain one at https://github.com/gogf/gf.

// This file implements independent per-chunk receipt and atomic replacement.

package gchunk

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/gogf/gf/v2/errors/gcode"
	"github.com/gogf/gf/v2/errors/gerror"
	"github.com/gogf/gf/v2/internal/intlog"
)

// WriteChunk receives one chunk from reader and atomically replaces its part
// file after exact size and optional digest verification. Different chunk
// indexes use different lock directories, so receipt is not serialized across
// the whole job.
func (m *Manager) WriteChunk(
	ctx context.Context,
	jobID string,
	index int,
	reader io.Reader,
) (*Chunk, error) {
	if err := validateJobID(jobID); err != nil {
		return nil, err
	}
	if reader == nil {
		return nil, gerror.WrapCode(
			gcode.CodeInvalidParameter,
			ErrInvalidParameter,
			`chunk reader cannot be nil`,
		)
	}
	manifest, err := m.loadManifest(ctx, jobID, false)
	if err != nil {
		return nil, err
	}
	if manifest.Status == StatusCompleted {
		return nil, gerror.WrapCodef(
			gcode.CodeInvalidParameter,
			ErrJobCompleted,
			`chunk job %q is already completed`,
			jobID,
		)
	}
	expectedSize, err := manifest.ChunkSizeAt(index)
	if err != nil {
		return nil, err
	}
	chunksDir := filepath.Join(m.jobDir(jobID), chunksDirName)
	if err = os.MkdirAll(chunksDir, 0o755); err != nil {
		return nil, gerror.Wrapf(err, `create chunk directory %q failed`, chunksDir)
	}
	lock, err := m.acquireLock(ctx, filepath.Join(chunksDir, fmt.Sprintf(".%08d.lock", index)))
	if err != nil {
		return nil, err
	}
	defer func() {
		if releaseErr := lock.Release(); releaseErr != nil {
			intlog.Errorf(ctx, `release chunk lock for job "%s" chunk %d failed: %+v`, jobID, index, releaseErr)
		}
	}()
	// The manifest is immutable, but a concurrent merge can complete the job
	// while this writer waits for the chunk lock.
	manifest, err = m.loadManifest(ctx, jobID, false)
	if err != nil {
		return nil, err
	}
	if manifest.Status == StatusCompleted {
		return nil, gerror.WrapCodef(
			gcode.CodeInvalidParameter,
			ErrJobCompleted,
			`chunk job %q is already completed`,
			jobID,
		)
	}
	temp, err := os.CreateTemp(chunksDir, fmt.Sprintf(".%08d-*.tmp", index))
	if err != nil {
		return nil, gerror.Wrapf(err, `create temporary chunk file for job %q chunk %d failed`, jobID, index)
	}
	tempPath := temp.Name()
	hasher := sha256.New()
	limit := expectedSize + 1
	written, copyErr := io.Copy(
		io.MultiWriter(temp, hasher),
		io.LimitReader(&contextReader{ctx: ctx, reader: reader}, limit),
	)
	if copyErr != nil {
		closeErr := temp.Close()
		removeErr := os.Remove(tempPath)
		return nil, gerror.Wrapf(
			errors.Join(copyErr, closeErr, removeErr),
			`receive chunk %d of job %q failed`,
			index,
			jobID,
		)
	}
	if written != expectedSize {
		closeErr := temp.Close()
		removeErr := os.Remove(tempPath)
		return nil, gerror.Wrapf(
			errors.Join(ErrChunkSizeMismatch, closeErr, removeErr),
			`chunk %d of job %q has size %d, expected %d`,
			index,
			jobID,
			written,
			expectedSize,
		)
	}
	digest := strings.ToLower(hex.EncodeToString(hasher.Sum(nil)))
	expectedDigest := manifest.ChunkDigestAt(index)
	if expectedDigest != "" && digest != expectedDigest {
		closeErr := temp.Close()
		removeErr := os.Remove(tempPath)
		return nil, gerror.Wrapf(
			errors.Join(ErrChunkChecksumMismatch, closeErr, removeErr),
			`chunk %d of job %q has digest %s, expected %s`,
			index,
			jobID,
			digest,
			expectedDigest,
		)
	}
	if err = temp.Sync(); err != nil {
		closeErr := temp.Close()
		removeErr := os.Remove(tempPath)
		return nil, gerror.Wrapf(
			errors.Join(err, closeErr, removeErr),
			`sync chunk %d of job %q failed`,
			index,
			jobID,
		)
	}
	if err = temp.Close(); err != nil {
		removeErr := os.Remove(tempPath)
		return nil, gerror.Wrapf(errors.Join(err, removeErr), `close chunk %d of job %q failed`, index, jobID)
	}
	chunkPath := m.chunkPath(jobID, index)
	if err = replaceFile(tempPath, chunkPath); err != nil {
		removeErr := os.Remove(tempPath)
		return nil, gerror.Wrapf(
			errors.Join(err, removeErr),
			`publish chunk %d of job %q failed`,
			index,
			jobID,
		)
	}
	return &Chunk{
		Index:  index,
		Size:   written,
		SHA256: digest,
	}, nil
}

// WriteChunkBytes is a convenience wrapper for WriteChunk with a byte slice.
func (m *Manager) WriteChunkBytes(ctx context.Context, jobID string, index int, data []byte) (*Chunk, error) {
	return m.WriteChunk(ctx, jobID, index, bytes.NewReader(data))
}

// contextReader checks context cancellation before each underlying read.
type contextReader struct {
	ctx    context.Context
	reader io.Reader
}

// Read implements io.Reader with context cancellation checks.
func (r *contextReader) Read(buffer []byte) (int, error) {
	select {
	case <-r.ctx.Done():
		return 0, r.ctx.Err()
	default:
		return r.reader.Read(buffer)
	}
}
