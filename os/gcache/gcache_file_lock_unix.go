//go:build unix

// Copyright GoFrame Author(https://goframe.org). All Rights Reserved.
//
// This Source Code Form is subject to the terms of the MIT License.
// If a copy of the MIT was not distributed with this file,
// You can obtain one at https://github.com/gogf/gf.

// This file implements cross-process advisory locks with flock on Unix-like systems.

package gcache

import (
	"errors"
	"os"
	"syscall"
)

// tryLockFileLock performs a non-blocking flock. It returns errFileLockBusy
// when another process or file description already holds the lock.
func tryLockFileLock(file *os.File, exclusive bool) error {
	flag := syscall.LOCK_NB
	if exclusive {
		flag |= syscall.LOCK_EX
	} else {
		flag |= syscall.LOCK_SH
	}
	if err := syscall.Flock(int(file.Fd()), flag); err != nil {
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return errFileLockBusy
		}
		return err
	}
	return nil
}

// unlockFileLock releases an flock held on the file.
func unlockFileLock(file *os.File) error {
	return syscall.Flock(int(file.Fd()), syscall.LOCK_UN)
}
