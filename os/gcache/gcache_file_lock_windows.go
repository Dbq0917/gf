//go:build windows

// Copyright GoFrame Author(https://goframe.org). All Rights Reserved.
//
// This Source Code Form is subject to the terms of the MIT License.
// If a copy of the MIT was not distributed with this file,
// You can obtain one at https://github.com/gogf/gf.

// This file implements cross-process advisory locks with LockFileEx on Windows.

package gcache

import (
	"errors"
	"os"

	"golang.org/x/sys/windows"
)

// tryLockFileLock performs a non-blocking LockFileEx over the first byte of the
// lock file. It returns errFileLockBusy when the range is already locked.
func tryLockFileLock(file *os.File, exclusive bool) error {
	flags := uint32(windows.LOCKFILE_FAIL_IMMEDIATELY)
	if exclusive {
		flags |= windows.LOCKFILE_EXCLUSIVE_LOCK
	}
	var overlapped windows.Overlapped
	err := windows.LockFileEx(windows.Handle(file.Fd()), flags, 0, 1, 0, &overlapped)
	if err != nil {
		if errors.Is(err, windows.ERROR_LOCK_VIOLATION) {
			return errFileLockBusy
		}
		return err
	}
	return nil
}

// unlockFileLock releases the byte range locked by tryLockFileLock.
func unlockFileLock(file *os.File) error {
	var overlapped windows.Overlapped
	return windows.UnlockFileEx(windows.Handle(file.Fd()), 0, 1, 0, &overlapped)
}
