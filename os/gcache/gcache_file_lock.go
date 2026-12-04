// Copyright GoFrame Author(https://goframe.org). All Rights Reserved.
//
// This Source Code Form is subject to the terms of the MIT License.
// If a copy of the MIT was not distributed with this file,
// You can obtain one at https://github.com/gogf/gf.

// This file provides context-aware cross-process advisory file locks used to
// coordinate log appends and per-key cache claims between processes.

package gcache

import (
	"context"
	"errors"
	"os"
	"time"

	"github.com/gogf/gf/v2/errors/gerror"
	"github.com/gogf/gf/v2/internal/intlog"
)

// fileLockRetryInterval is the polling interval for non-blocking lock attempts
// when the lock is currently held by another process or goroutine.
const fileLockRetryInterval = 10 * time.Millisecond

// errFileLockBusy marks a non-blocking lock attempt that lost to another holder.
var errFileLockBusy = errors.New("file lock is held by another process")

// fileLockHandle represents an acquired cross-process advisory lock.
// The underlying file descriptor is closed on Release, which also releases the lock.
type fileLockHandle struct {
	file *os.File
}

// acquireFileLock opens (creating if needed) the lock file at path and acquires
// an advisory lock. When exclusive is false a shared lock is requested. The
// call retries until the lock is acquired or ctx is canceled.
func acquireFileLock(ctx context.Context, path string, exclusive bool) (*fileLockHandle, error) {
	lockFile, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, gerror.Wrapf(err, `open file lock "%s" failed`, path)
	}
	for {
		if err = tryLockFileLock(lockFile, exclusive); err == nil {
			return &fileLockHandle{file: lockFile}, nil
		} else if !errors.Is(err, errFileLockBusy) {
			if closeErr := lockFile.Close(); closeErr != nil {
				intlog.Errorf(ctx, `close lock file "%s" after lock failure: %+v`, path, closeErr)
			}
			return nil, gerror.Wrapf(err, `acquire file lock "%s" failed`, path)
		}
		select {
		case <-ctx.Done():
			if closeErr := lockFile.Close(); closeErr != nil {
				intlog.Errorf(ctx, `close lock file "%s" after context cancellation: %+v`, path, closeErr)
			}
			return nil, gerror.Wrapf(ctx.Err(), `wait for file lock "%s" canceled`, path)
		case <-time.After(fileLockRetryInterval):
		}
	}
}

// Release unlocks the lock and closes the underlying file. Lock/close errors
// are logged because release runs in deferred cleanup paths.
func (handle *fileLockHandle) Release(ctx context.Context) {
	if handle == nil || handle.file == nil {
		return
	}
	if err := unlockFileLock(handle.file); err != nil && !errors.Is(err, os.ErrClosed) {
		intlog.Errorf(ctx, `release file lock on "%s" failed: %+v`, handle.file.Name(), err)
	}
	if err := handle.file.Close(); err != nil && !errors.Is(err, os.ErrClosed) {
		intlog.Errorf(ctx, `close file lock "%s" failed: %+v`, handle.file.Name(), err)
	}
}
