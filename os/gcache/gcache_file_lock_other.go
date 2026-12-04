//go:build !unix && !windows

// Copyright GoFrame Author(https://goframe.org). All Rights Reserved.
//
// This Source Code Form is subject to the terms of the MIT License.
// If a copy of the MIT was not distributed with this file,
// You can obtain one at https://github.com/gogf/gf.

// This file provides no-op lock primitives for platforms without flock or
// LockFileEx; the adapter still works with in-process synchronization there.

package gcache

import "os"

// tryLockFileLock always succeeds on platforms without advisory file locks.
func tryLockFileLock(_ *os.File, _ bool) error {
	return nil
}

// unlockFileLock is a no-op on platforms without advisory file locks.
func unlockFileLock(_ *os.File) error {
	return nil
}
