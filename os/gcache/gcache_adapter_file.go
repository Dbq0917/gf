// Copyright GoFrame Author(https://goframe.org). All Rights Reserved.
//
// This Source Code Form is subject to the terms of the MIT License.
// If a copy of the MIT was not distributed with this file,
// You can obtain one at https://github.com/gogf/gf.

// This file implements AdapterFile, a cross-process file-backed cache adapter
// built on an append-only checksummed frame log and per-key process claims.

package gcache

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/gogf/gf/v2/errors/gerror"
	"github.com/gogf/gf/v2/internal/intlog"
	"github.com/gogf/gf/v2/internal/json"
)

// AdapterFileConfig is the configuration of the file-backed cache adapter.
type AdapterFileConfig struct {
	// Dir is the shared directory storing the append-only frame log
	// (gcache.log), the global coordination lock (gcache.lock) and the
	// per-key claim locks (locks/). Multiple processes may share one Dir.
	Dir string
}

// fileCacheEntry is the in-memory view of the latest frame of one key.
type fileCacheEntry struct {
	key      any   // Original key, used for Keys/Data output.
	value    any   // Latest value: the in-process original value or a JSON-decoded value.
	expireAt int64 // Absolute expiration as Unix nanoseconds; zero means the key never expires.
}

// AdapterFile is a file-backed Adapter that can be shared by multiple processes
// through one directory.
//
// Every mutation is appended to gcache.log as a length-prefixed frame carrying
// a CRC-32 digest. Before serving a read, the adapter tails frames appended by
// other processes and replays them into memory, so writes committed by another
// process become visible immediately. On construction it replays the whole log
// and truncates a torn or corrupt tail, keeping every complete earlier frame
// and repairing the log automatically.
//
// The *Lock variants use a cross-process exclusive claim per key: only the
// claiming process executes the source function and writes the result back;
// other processes wait for the claim and then read the committed value.
// Expiration is persisted as an absolute Unix timestamp, so keys expire at the
// same original moment after a restart.
//
// The adapter is safe for concurrent use by multiple goroutines and processes.
type AdapterFile struct {
	config         AdapterFileConfig // Resolved configuration.
	dir            string            // Absolute shared cache directory.
	logPath        string            // Path of the append-only frame log.
	globalLockPath string            // Path of the global log coordination lock file.
	keyLockDir     string            // Directory of per-key claim lock files.

	readFile   *os.File // Read-only handle used for replay and incremental tailing.
	appendFile *os.File // Append-only handle used for frame writes and tail truncation.

	ioMu    sync.Mutex                 // Serializes log tailing, recovery and appends within this instance.
	stateMu sync.RWMutex               // Guards entries.
	entries map[string]*fileCacheEntry // Canonical JSON key text -> latest entry.
	readPos int64                      // Log offset already replayed by this instance; guarded by ioMu.

	closeOnce sync.Once // Ensures the file handles are closed exactly once.
}

// errFileTailBroken marks a tail that is incomplete or fails frame validation,
// requiring truncation and full recovery.
var errFileTailBroken = errors.New("cache log tail is incomplete or corrupt")

var _ Adapter = (*AdapterFile)(nil)

// NewAdapterFile creates and returns a file-backed cache adapter rooted at dir.
// It opens the frame log, replays all complete frames and repairs a broken tail
// before returning. It panics when the directory or log cannot be initialized;
// use NewAdapterFileWithConfig when an error return is preferred.
func NewAdapterFile(dir string) *AdapterFile {
	adapter, err := NewAdapterFileWithConfig(AdapterFileConfig{Dir: dir})
	if err != nil {
		panic(gerror.Wrapf(err, `initialize file cache adapter at directory %q failed`, dir))
	}
	return adapter
}

// NewAdapterFileWithConfig creates and returns a file-backed cache adapter with
// the given configuration. It performs the initial replay and tail repair and
// returns an error if the storage directory cannot be created or opened.
func NewAdapterFileWithConfig(config AdapterFileConfig) (*AdapterFile, error) {
	if config.Dir == "" {
		return nil, gerror.New(`file cache adapter requires a non-empty Config.Dir`)
	}
	dir, err := filepath.Abs(config.Dir)
	if err != nil {
		return nil, gerror.Wrapf(err, `resolve file cache directory %q failed`, config.Dir)
	}
	if err = os.MkdirAll(dir, 0o755); err != nil {
		return nil, gerror.Wrapf(err, `create file cache directory %q failed`, dir)
	}
	keyLockDir := filepath.Join(dir, fileKeyLockDirName)
	if err = os.MkdirAll(keyLockDir, 0o755); err != nil {
		return nil, gerror.Wrapf(err, `create per-key lock directory %q failed`, keyLockDir)
	}
	adapter := &AdapterFile{
		config:         config,
		dir:            dir,
		logPath:        filepath.Join(dir, fileLogFileName),
		globalLockPath: filepath.Join(dir, fileGlobalLockFileName),
		keyLockDir:     keyLockDir,
		entries:        make(map[string]*fileCacheEntry),
	}
	adapter.readFile, err = os.OpenFile(adapter.logPath, os.O_RDONLY|os.O_CREATE, 0o600)
	if err != nil {
		return nil, gerror.Wrapf(err, `open cache frame log %q failed`, adapter.logPath)
	}
	adapter.appendFile, err = os.OpenFile(adapter.logPath, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o600)
	if err != nil {
		if closeErr := adapter.readFile.Close(); closeErr != nil {
			intlog.Errorf(context.Background(), `close cache log read handle %q failed: %+v`, adapter.logPath, closeErr)
		}
		return nil, gerror.Wrapf(err, `open cache frame log %q for append failed`, adapter.logPath)
	}
	if err = adapter.recoverFromDisk(context.Background()); err != nil {
		if closeErr := adapter.readFile.Close(); closeErr != nil {
			intlog.Errorf(context.Background(), `close cache log read handle %q after recovery failure: %+v`, adapter.logPath, closeErr)
		}
		if closeErr := adapter.appendFile.Close(); closeErr != nil {
			intlog.Errorf(context.Background(), `close cache log append handle %q after recovery failure: %+v`, adapter.logPath, closeErr)
		}
		return nil, err
	}
	return adapter, nil
}

// Dir returns the absolute shared directory of this adapter.
func (a *AdapterFile) Dir() string {
	return a.dir
}

// Close closes the underlying log file handles.
func (a *AdapterFile) Close(_ context.Context) error {
	var closeErr error
	a.closeOnce.Do(func() {
		closeErr = errors.Join(a.readFile.Close(), a.appendFile.Close())
	})
	return closeErr
}

// recoverFromDisk replays the whole log under the global exclusive lock,
// truncates any torn or corrupt tail and rebuilds the in-memory state.
func (a *AdapterFile) recoverFromDisk(ctx context.Context) error {
	a.ioMu.Lock()
	defer a.ioMu.Unlock()
	lock, err := acquireFileLock(ctx, a.globalLockPath, true)
	if err != nil {
		return err
	}
	defer lock.Release(ctx)
	return a.repairAndRebuildLocked(ctx)
}

// recoverWithGlobalLock runs a full recovery while the caller already holds a.ioMu.
func (a *AdapterFile) recoverWithGlobalLock(ctx context.Context) error {
	lock, err := acquireFileLock(ctx, a.globalLockPath, true)
	if err != nil {
		return err
	}
	defer lock.Release(ctx)
	return a.repairAndRebuildLocked(ctx)
}

// repairAndRebuildLocked truncates the log at the last valid frame boundary and
// rebuilds the in-memory state from all valid frames. The caller must hold
// a.ioMu and the exclusive global lock.
func (a *AdapterFile) repairAndRebuildLocked(ctx context.Context) error {
	data, err := os.ReadFile(a.logPath)
	if err != nil {
		return gerror.Wrapf(err, `read cache frame log %q for recovery failed`, a.logPath)
	}
	validEnd, status, scanErr := scanFileFrames(data, nil)
	if scanErr != nil {
		return scanErr
	}
	repairEnd := int64(validEnd)
	if status != fileTailComplete {
		// Torn/incomplete or checksum-broken tail: cut at the last structurally
		// valid frame boundary and keep every preceding complete frame.
		if err = a.truncateLogTail(ctx, repairEnd, status.String(), len(data)); err != nil {
			return err
		}
		data = data[:repairEnd]
	}
	a.stateMu.Lock()
	a.entries = make(map[string]*fileCacheEntry)
	a.stateMu.Unlock()

	// Rebuild state by applying frames. A frame with a valid frame envelope but
	// an undecodable payload is treated as the start of a bad tail: cut it and
	// everything after it, then rebuild from the preceding frames.
	appliedConsumed, _, applyErr := scanFileFrames(data, a.applyFrame)
	if applyErr != nil {
		badFrameEnd := int64(appliedConsumed)
		if err = a.truncateLogTail(ctx, badFrameEnd, "undecodable-frame", len(data)); err != nil {
			return err
		}
		data = data[:badFrameEnd]
		a.stateMu.Lock()
		a.entries = make(map[string]*fileCacheEntry)
		a.stateMu.Unlock()
		if _, _, rebuildErr := scanFileFrames(data, a.applyFrame); rebuildErr != nil {
			return rebuildErr
		}
		repairEnd = badFrameEnd
	}

	// Do not resurrect keys whose absolute deadline already passed while the
	// process was down; they are absent from the live view after restart.
	nowUnixNano := time.Now().UnixNano()
	a.stateMu.Lock()
	for canonical, entry := range a.entries {
		if entry.expireAt != 0 && nowUnixNano >= entry.expireAt {
			delete(a.entries, canonical)
		}
	}
	a.stateMu.Unlock()

	a.readPos = repairEnd
	return nil
}

// truncateLogTail truncates the log to validEnd bytes, fsyncs it and records
// the automatic repair. The caller must hold a.ioMu and the exclusive global lock.
func (a *AdapterFile) truncateLogTail(ctx context.Context, validEnd int64, reason string, totalLength int) error {
	if err := a.appendFile.Truncate(validEnd); err != nil {
		return gerror.Wrapf(err, `truncate broken cache log tail at offset %d failed`, validEnd)
	}
	if err := a.appendFile.Sync(); err != nil {
		return gerror.Wrapf(err, `sync repaired cache log %q failed`, a.logPath)
	}
	intlog.Errorf(
		ctx,
		`file cache log %q has a %s tail (total %d bytes); truncated to %d valid bytes`,
		a.logPath, reason, totalLength, validEnd,
	)
	return nil
}

// syncFromDisk tails frames appended by other processes or adapter instances and
// applies them to the in-memory state. It is invoked before every read so that
// commits from other processes become visible.
func (a *AdapterFile) syncFromDisk(ctx context.Context) error {
	a.ioMu.Lock()
	defer a.ioMu.Unlock()

	info, err := a.readFile.Stat()
	if err != nil {
		return gerror.Wrap(err, `stat cache frame log failed`)
	}
	if info.Size() < a.readPos {
		// The log was truncated or replaced externally; replay it from scratch.
		return a.recoverWithGlobalLock(ctx)
	}
	if info.Size() == a.readPos {
		return nil
	}

	lock, err := acquireFileLock(ctx, a.globalLockPath, false)
	if err != nil {
		return err
	}

	// Refresh the size while holding the shared lock so a commit cannot append
	// between the fast-path stat and the tail read; writers hold the exclusive
	// lock across their whole append critical section.
	info, err = a.readFile.Stat()
	if err != nil {
		lock.Release(ctx)
		return gerror.Wrap(err, `stat cache frame log under shared lock failed`)
	}
	size := info.Size()
	if size < a.readPos {
		lock.Release(ctx)
		// The log was truncated or replaced externally; replay it from scratch.
		return a.recoverWithGlobalLock(ctx)
	}
	if size == a.readPos {
		lock.Release(ctx)
		return nil
	}
	tailErr := a.readTailLocked(ctx, size)
	lock.Release(ctx)
	if tailErr == nil {
		return nil
	}
	if errors.Is(tailErr, errFileTailBroken) {
		return a.recoverWithGlobalLock(ctx)
	}
	return tailErr
}

// readTailLocked reads and applies new frames in the range [a.readPos, size).
// The caller must hold a.ioMu and a global lock (shared for sync, exclusive
// for commit).
func (a *AdapterFile) readTailLocked(ctx context.Context, size int64) error {
	buffer := make([]byte, size-a.readPos)
	n, err := a.readFile.ReadAt(buffer, a.readPos)
	if err != nil && !errors.Is(err, io.EOF) {
		return gerror.Wrapf(err, `read new cache frames at offset %d failed`, a.readPos)
	}
	if n != len(buffer) {
		return gerror.Newf(
			`read cache frame log short: expected %d bytes at offset %d, got %d`,
			len(buffer), a.readPos, n,
		)
	}
	consumed, status, scanErr := scanFileFrames(buffer, a.applyFrame)
	if scanErr != nil {
		intlog.Errorf(
			ctx,
			`apply cache frame near log offset %d failed: %+v; repairing the tail`,
			a.readPos+int64(consumed), scanErr,
		)
		return errFileTailBroken
	}
	a.readPos += int64(consumed)
	if status != fileTailComplete {
		intlog.Errorf(
			ctx,
			`cache frame log %q stops at a %s tail near offset %d; the broken tail will be repaired`,
			a.logPath, status.String(), a.readPos,
		)
		return errFileTailBroken
	}
	return nil
}

// commitLocked catches up with remote frames and appends one encoded frame
// durably. The caller must hold a.ioMu.
func (a *AdapterFile) commitLocked(ctx context.Context, frame []byte) error {
	lock, err := acquireFileLock(ctx, a.globalLockPath, true)
	if err != nil {
		return err
	}
	defer lock.Release(ctx)

	info, err := a.readFile.Stat()
	if err != nil {
		return gerror.Wrap(err, `stat cache frame log before append failed`)
	}
	size := info.Size()
	switch {
	case size < a.readPos:
		if err = a.repairAndRebuildLocked(ctx); err != nil {
			return err
		}
	case size > a.readPos:
		tailErr := a.readTailLocked(ctx, size)
		switch {
		case errors.Is(tailErr, errFileTailBroken):
			if err = a.repairAndRebuildLocked(ctx); err != nil {
				return err
			}
		case tailErr != nil:
			return tailErr
		}
	}

	if err = writeAllBytes(a.appendFile, frame); err != nil {
		return gerror.Wrapf(err, `append frame to cache log %q failed`, a.logPath)
	}
	if err = a.appendFile.Sync(); err != nil {
		return gerror.Wrapf(err, `fsync cache log %q failed`, a.logPath)
	}
	a.readPos += int64(len(frame))
	return nil
}

// applyFrame applies one replayed frame to the in-memory state.
func (a *AdapterFile) applyFrame(op fileFrameOp, body []byte) error {
	switch op {
	case fileFrameOpSet:
		var envelope fileFrameEnvelope
		if err := json.Unmarshal(body, &envelope); err != nil {
			return gerror.Wrap(err, `decode set frame envelope failed`)
		}
		entry := &fileCacheEntry{
			key:      decodeJSONKey(envelope.Key),
			value:    decodeJSONValue(envelope.Value),
			expireAt: envelope.ExpireAt,
		}
		a.stateMu.Lock()
		a.entries[string(envelope.Key)] = entry
		a.stateMu.Unlock()
	case fileFrameOpDelete:
		var envelope fileFrameEnvelope
		if err := json.Unmarshal(body, &envelope); err != nil {
			return gerror.Wrap(err, `decode delete frame envelope failed`)
		}
		a.stateMu.Lock()
		delete(a.entries, string(envelope.Key))
		a.stateMu.Unlock()
	case fileFrameOpClear:
		a.stateMu.Lock()
		a.entries = make(map[string]*fileCacheEntry)
		a.stateMu.Unlock()
	}
	return nil
}

// lookupActiveEntry returns the latest live entry for the canonical key. An
// expired entry is evicted from the map and treated as absent, matching the
// memory adapter's expiration semantics. Entries are replaced rather than
// mutated after creation, so the returned pointer is safe to read after the
// lock is released.
func (a *AdapterFile) lookupActiveEntry(canonical string) *fileCacheEntry {
	now := time.Now().UnixNano()
	a.stateMu.Lock()
	defer a.stateMu.Unlock()
	entry := a.entries[canonical]
	if entry == nil {
		return nil
	}
	if entry.expireAt != 0 && now >= entry.expireAt {
		delete(a.entries, canonical)
		return nil
	}
	return entry
}

// validSnapshot returns all currently non-expired entries and evicts expired
// ones from the map so dead keys do not accumulate in process memory.
func (a *AdapterFile) validSnapshot() []*fileCacheEntry {
	now := time.Now().UnixNano()
	a.stateMu.Lock()
	defer a.stateMu.Unlock()
	snapshot := make([]*fileCacheEntry, 0, len(a.entries))
	for canonical, entry := range a.entries {
		if entry.expireAt != 0 && now >= entry.expireAt {
			delete(a.entries, canonical)
			continue
		}
		snapshot = append(snapshot, entry)
	}
	return snapshot
}

// keyLockPath returns the per-key claim lock file path for a canonical key.
func (a *AdapterFile) keyLockPath(canonical string) string {
	sum := sha256.Sum256([]byte(canonical))
	return filepath.Join(a.keyLockDir, hex.EncodeToString(sum[:])+".lock")
}

// claimKey acquires the cross-process exclusive claim for the given key. The
// returned handle must be released by the caller.
func (a *AdapterFile) claimKey(ctx context.Context, key any) (*fileLockHandle, string, error) {
	canonical, _, err := encodeCacheKey(key)
	if err != nil {
		return nil, "", gerror.Wrap(err, `encode cache key for claim failed`)
	}
	lock, err := acquireFileLock(ctx, a.keyLockPath(canonical), true)
	if err != nil {
		return nil, "", err
	}
	return lock, canonical, nil
}

// expireRemaining converts an absolute expiration timestamp to the remaining
// duration. A zero expireAt means the key never expires and returns zero.
func expireRemaining(expireAt int64, now time.Time) time.Duration {
	if expireAt == 0 {
		return 0
	}
	return time.Unix(0, expireAt).Sub(now)
}

// writeAllBytes writes all bytes to writer, retrying short writes.
func writeAllBytes(writer io.Writer, data []byte) error {
	for len(data) > 0 {
		written, err := writer.Write(data)
		if err != nil {
			return err
		}
		if written <= 0 {
			return io.ErrShortWrite
		}
		data = data[written:]
	}
	return nil
}

// appendSetFrame encodes and commits a Set frame with the given absolute
// expiration and updates the local state with the original value.
func (a *AdapterFile) appendSetFrame(ctx context.Context, key any, value any, expireAt int64) error {
	canonical, keyRaw, err := encodeCacheKey(key)
	if err != nil {
		return gerror.Wrap(err, `marshal cache key failed`)
	}
	valueRaw, err := json.Marshal(value)
	if err != nil {
		return gerror.Wrapf(err, `marshal cache value for key %s failed`, canonical)
	}
	body, err := json.Marshal(fileFrameEnvelope{
		Key:      keyRaw,
		Value:    valueRaw,
		ExpireAt: expireAt,
	})
	if err != nil {
		return gerror.Wrap(err, `marshal set frame envelope failed`)
	}
	frame := encodeFileFrame(fileFrameOpSet, body)

	a.ioMu.Lock()
	defer a.ioMu.Unlock()
	if err = a.commitLocked(ctx, frame); err != nil {
		return err
	}
	a.stateMu.Lock()
	a.entries[canonical] = &fileCacheEntry{
		key:      key,
		value:    value,
		expireAt: expireAt,
	}
	a.stateMu.Unlock()
	return nil
}

// appendDeleteFrame encodes and commits a Delete frame and removes the local entry.
func (a *AdapterFile) appendDeleteFrame(ctx context.Context, key any) error {
	canonical, keyRaw, err := encodeCacheKey(key)
	if err != nil {
		return gerror.Wrap(err, `marshal cache key failed`)
	}
	body, err := json.Marshal(fileFrameEnvelope{Key: keyRaw})
	if err != nil {
		return gerror.Wrap(err, `marshal delete frame envelope failed`)
	}
	frame := encodeFileFrame(fileFrameOpDelete, body)

	a.ioMu.Lock()
	defer a.ioMu.Unlock()
	if err = a.commitLocked(ctx, frame); err != nil {
		return err
	}
	a.stateMu.Lock()
	delete(a.entries, canonical)
	a.stateMu.Unlock()
	return nil
}

// appendClearFrame commits a Clear frame and resets the local state.
func (a *AdapterFile) appendClearFrame(ctx context.Context) error {
	frame := encodeFileFrame(fileFrameOpClear, nil)
	a.ioMu.Lock()
	defer a.ioMu.Unlock()
	if err := a.commitLocked(ctx, frame); err != nil {
		return err
	}
	a.stateMu.Lock()
	a.entries = make(map[string]*fileCacheEntry)
	a.stateMu.Unlock()
	return nil
}
