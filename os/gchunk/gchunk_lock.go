// Copyright GoFrame Author(https://goframe.org). All Rights Reserved.
//
// This Source Code Form is subject to the terms of the MIT License.
// If a copy of the MIT was not distributed with this file,
// You can obtain one at https://github.com/gogf/gf.

// This file implements cross-process lock directories used by gchunk.

package gchunk

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"time"

	"github.com/gogf/gf/v2/errors/gerror"
)

const (
	// lockPollInterval is how often a waiter retries acquiring a lock directory.
	lockPollInterval = 20 * time.Millisecond
)

// dirLock is an exclusive cross-process lock represented by an atomic directory.
type dirLock struct {
	path string
}

// acquireLock creates an exclusive lock directory, waiting up to the configured
// timeout. Lock directories left behind by a crashed process are reclaimed once
// they exceed Config.LockStaleAfter.
func (m *Manager) acquireLock(ctx context.Context, path string) (*dirLock, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, gerror.Wrapf(err, `create chunk lock parent directory for %q failed`, path)
	}
	deadline := time.Now().Add(m.config.LockTimeout)
	for {
		err := os.Mkdir(path, 0o700)
		if err == nil {
			return &dirLock{path: path}, nil
		}
		if !errors.Is(err, os.ErrExist) {
			return nil, gerror.Wrapf(err, `create chunk lock directory %q failed`, path)
		}
		if staleErr := m.removeStaleLock(path); staleErr != nil {
			return nil, staleErr
		}
		if time.Now().After(deadline) {
			return nil, gerror.Wrapf(
				context.DeadlineExceeded,
				`wait for chunk lock %q timed out after %s`,
				path,
				m.config.LockTimeout,
			)
		}
		select {
		case <-ctx.Done():
			return nil, gerror.Wrapf(ctx.Err(), `wait for chunk lock %q canceled`, path)
		case <-time.After(lockPollInterval):
		}
	}
}

// removeStaleLock reclaims a lock directory only when its modification time is
// older than Config.LockStaleAfter.
func (m *Manager) removeStaleLock(path string) error {
	info, err := os.Stat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return gerror.Wrapf(err, `stat chunk lock directory %q failed`, path)
	}
	if time.Since(info.ModTime()) < m.config.LockStaleAfter {
		return nil
	}
	if err = os.RemoveAll(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return gerror.Wrapf(err, `remove stale chunk lock directory %q failed`, path)
	}
	return nil
}

// Release removes the lock directory, making the lock available to waiters.
func (l *dirLock) Release() error {
	if l == nil || l.path == "" {
		return nil
	}
	if err := os.RemoveAll(l.path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return gerror.Wrapf(err, `release chunk lock directory %q failed`, l.path)
	}
	return nil
}
