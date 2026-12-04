// Copyright GoFrame Author(https://goframe.org). All Rights Reserved.
//
// This Source Code Form is subject to the terms of the MIT License.
// If a copy of the MIT was not distributed with this file,
// You can obtain one at https://github.com/gogf/gf.

// This file contains white-box tests for the file cache frame codec and the
// log recovery/repair internals of AdapterFile.

package gcache

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/gogf/gf/v2/internal/json"
	"github.com/gogf/gf/v2/test/gtest"
)

// TestFileFrame_EncodeParseRoundTrip verifies a frame survives encode/parse
// with its operation, body and total length intact.
func TestFileFrame_EncodeParseRoundTrip(t *testing.T) {
	gtest.C(t, func(t *gtest.T) {
		body := []byte(`{"k":"product:1","v":{"price":9900},"e":123}`)
		frame := encodeFileFrame(fileFrameOpSet, body)
		op, gotBody, total, status := parseFileFrameAt(frame)
		t.Assert(status, fileTailComplete)
		t.Assert(op, fileFrameOpSet)
		t.Assert(total, len(frame))
		t.Assert(bytes.Equal(gotBody, body), true)

		clearFrame := encodeFileFrame(fileFrameOpClear, nil)
		op, gotBody, total, status = parseFileFrameAt(clearFrame)
		t.Assert(status, fileTailComplete)
		t.Assert(op, fileFrameOpClear)
		t.Assert(len(gotBody), 0)
		t.Assert(total, fileFrameHeaderSize+fileFrameChecksumSize)
	})
}

// TestFileFrame_DetectsBrokenTail verifies truncation, checksum, magic,
// version and implausible length failures are all classified as corruption
// or incompleteness instead of being accepted.
func TestFileFrame_DetectsBrokenTail(t *testing.T) {
	gtest.C(t, func(t *gtest.T) {
		frame := encodeFileFrame(fileFrameOpSet, []byte(`{"k":"a"}`))

		_, _, _, status := parseFileFrameAt(frame[:len(frame)-3])
		t.Assert(status, fileTailIncomplete)

		corruptChecksum := append([]byte(nil), frame...)
		corruptChecksum[fileFrameHeaderSize+1] ^= 0xff
		_, _, _, status = parseFileFrameAt(corruptChecksum)
		t.Assert(status, fileTailCorrupt)

		badMagic := append([]byte(nil), frame...)
		badMagic[0] = 'X'
		_, _, _, status = parseFileFrameAt(badMagic)
		t.Assert(status, fileTailCorrupt)

		badVersion := append([]byte(nil), frame...)
		badVersion[4] = fileFrameVersion + 1
		_, _, _, status = parseFileFrameAt(badVersion)
		t.Assert(status, fileTailCorrupt)

		badLength := encodeFileFrame(fileFrameOpSet, nil)
		badLength[6] = 0xff
		badLength[7] = 0xff
		badLength[8] = 0xff
		badLength[9] = 0xff
		_, _, _, status = parseFileFrameAt(badLength)
		t.Assert(status, fileTailCorrupt)
	})
}

// TestAdapterFile_RecoverPartialTail simulates a power-loss torn append and
// verifies reopen trims only the partial tail while every complete frame stays.
func TestAdapterFile_RecoverPartialTail(t *testing.T) {
	gtest.C(t, func(t *gtest.T) {
		dir := t.TempDir()
		ctx := context.Background()
		adapter := NewAdapterFile(dir)
		t.AssertNil(adapter.Set(ctx, "k1", "v1", 0))
		t.AssertNil(adapter.Set(ctx, "k2", "v2", 0))
		t.AssertNil(adapter.Set(ctx, "k3", "v3", 0))
		logPath := adapter.logPath
		goodInfo, err := os.Stat(logPath)
		t.AssertNil(err)
		goodSize := goodInfo.Size()
		t.AssertNil(adapter.Close(ctx))

		tornFrame := encodeFileFrame(fileFrameOpSet, []byte(`{"k":"k4","v":"v4"}`))
		tornTail := tornFrame[:fileFrameHeaderSize+2]
		tornFile, err := os.OpenFile(logPath, os.O_WRONLY|os.O_APPEND, 0o600)
		t.AssertNil(err)
		_, err = tornFile.Write(tornTail)
		t.AssertNil(err)
		t.AssertNil(tornFile.Close())

		reopened := NewAdapterFile(dir)
		t.Cleanup(func() {
			if closeErr := reopened.Close(ctx); closeErr != nil {
				t.Errorf("close reopened adapter failed: %v", closeErr)
			}
		})
		for key, want := range map[string]string{"k1": "v1", "k2": "v2", "k3": "v3"} {
			value, getErr := reopened.Get(ctx, key)
			t.AssertNil(getErr)
			t.Assert(value, want)
		}
		value, getErr := reopened.Get(ctx, "k4")
		t.AssertNil(getErr)
		t.Assert(value, nil)

		repairedInfo, statErr := os.Stat(logPath)
		t.AssertNil(statErr)
		t.Assert(repairedInfo.Size(), goodSize)

		t.AssertNil(reopened.Set(ctx, "k4", "v4-fixed", 0))
		t.AssertNil(reopened.Close(ctx))
		restarted := NewAdapterFile(dir)
		t.Cleanup(func() {
			if closeErr := restarted.Close(ctx); closeErr != nil {
				t.Errorf("close restarted adapter failed: %v", closeErr)
			}
		})
		value, getErr = restarted.Get(ctx, "k4")
		t.AssertNil(getErr)
		t.Assert(value, "v4-fixed")
	})
}

// TestAdapterFile_RecoverCorruptLastFrame verifies a checksum-broken last frame
// is cut at its boundary and the preceding complete frames remain usable.
func TestAdapterFile_RecoverCorruptLastFrame(t *testing.T) {
	gtest.C(t, func(t *gtest.T) {
		dir := t.TempDir()
		ctx := context.Background()
		adapter := NewAdapterFile(dir)
		t.AssertNil(adapter.Set(ctx, "k1", "v1", 0))
		t.AssertNil(adapter.Set(ctx, "k2", "v2", 0))
		logPath := adapter.logPath
		data, err := os.ReadFile(logPath)
		t.AssertNil(err)
		_, _, firstFrameLength, status := parseFileFrameAt(data)
		t.Assert(status, fileTailComplete)
		secondFrameStart := int64(firstFrameLength)
		t.AssertNil(adapter.Close(ctx))

		data[secondFrameStart+fileFrameHeaderSize+1] ^= 0xff
		t.AssertNil(os.WriteFile(logPath, data, 0o600))

		reopened := NewAdapterFile(dir)
		t.Cleanup(func() {
			if closeErr := reopened.Close(ctx); closeErr != nil {
				t.Errorf("close reopened adapter failed: %v", closeErr)
			}
		})
		value, getErr := reopened.Get(ctx, "k1")
		t.AssertNil(getErr)
		t.Assert(value, "v1")
		value, getErr = reopened.Get(ctx, "k2")
		t.AssertNil(getErr)
		t.Assert(value, nil)

		info, statErr := os.Stat(logPath)
		t.AssertNil(statErr)
		t.Assert(info.Size(), secondFrameStart)
	})
}

// TestAdapterFile_SyncRepairsCorruptTailAtRuntime verifies a corruption
// discovered on the read path is repaired without restarting the adapter.
func TestAdapterFile_SyncRepairsCorruptTailAtRuntime(t *testing.T) {
	gtest.C(t, func(t *gtest.T) {
		dir := t.TempDir()
		ctx := context.Background()
		adapter := NewAdapterFile(dir)
		t.Cleanup(func() {
			if closeErr := adapter.Close(ctx); closeErr != nil {
				t.Errorf("close adapter failed: %v", closeErr)
			}
		})
		t.AssertNil(adapter.Set(ctx, "k1", "v1", 0))
		validSize := adapter.readPos

		corruptFile, err := os.OpenFile(adapter.logPath, os.O_WRONLY|os.O_APPEND, 0o600)
		t.AssertNil(err)
		_, err = corruptFile.WriteString("not-a-frame-at-all")
		t.AssertNil(err)
		t.AssertNil(corruptFile.Close())

		value, getErr := adapter.Get(ctx, "k1")
		t.AssertNil(getErr)
		t.Assert(value, "v1")

		info, statErr := os.Stat(adapter.logPath)
		t.AssertNil(statErr)
		t.Assert(info.Size(), validSize)

		t.AssertNil(adapter.Set(ctx, "k2", "v2", 0))
		value, getErr = adapter.Get(ctx, "k2")
		t.AssertNil(getErr)
		t.Assert(value, "v2")
	})
}

// TestAdapterFile_FramePersistsAbsoluteExpiry verifies TTL is written as an
// absolute Unix-nano deadline and zero means no expiration.
func TestAdapterFile_FramePersistsAbsoluteExpiry(t *testing.T) {
	gtest.C(t, func(t *gtest.T) {
		dir := t.TempDir()
		ctx := context.Background()
		adapter := NewAdapterFile(dir)
		t.Cleanup(func() {
			if closeErr := adapter.Close(ctx); closeErr != nil {
				t.Errorf("close adapter failed: %v", closeErr)
			}
		})

		ttl := time.Hour
		before := time.Now().Add(ttl).UnixNano()
		t.AssertNil(adapter.Set(ctx, "ttl-key", "v", ttl))
		after := time.Now().Add(ttl).UnixNano()

		data, err := os.ReadFile(adapter.logPath)
		t.AssertNil(err)
		op, body, _, status := parseFileFrameAt(data)
		t.Assert(status, fileTailComplete)
		t.Assert(op, fileFrameOpSet)
		var envelope fileFrameEnvelope
		t.AssertNil(json.Unmarshal(body, &envelope))
		t.Assert(envelope.ExpireAt >= before, true)
		t.Assert(envelope.ExpireAt <= after, true)

		t.AssertNil(adapter.Set(ctx, "forever-key", "v", 0))
		data, err = os.ReadFile(adapter.logPath)
		t.AssertNil(err)
		_, _, firstLength, status := parseFileFrameAt(data)
		t.Assert(status, fileTailComplete)
		op, body, _, status = parseFileFrameAt(data[firstLength:])
		t.Assert(status, fileTailComplete)
		t.Assert(op, fileFrameOpSet)
		var foreverEnvelope fileFrameEnvelope
		t.AssertNil(json.Unmarshal(body, &foreverEnvelope))
		t.Assert(foreverEnvelope.ExpireAt, 0)
	})
}

// TestAcquireFileLock_ContextCancel verifies a blocked lock acquisition honors
// context cancellation and that the lock can be acquired after release.
func TestAcquireFileLock_ContextCancel(t *testing.T) {
	gtest.C(t, func(t *gtest.T) {
		lockPath := filepath.Join(t.TempDir(), "test.lock")
		holder, err := acquireFileLock(context.Background(), lockPath, true)
		t.AssertNil(err)

		cancelCtx, cancel := context.WithCancel(context.Background())
		cancel()
		_, err = acquireFileLock(cancelCtx, lockPath, true)
		t.AssertNE(err, nil)

		holder.Release(context.Background())
		shared, err := acquireFileLock(context.Background(), lockPath, false)
		t.AssertNil(err)
		shared.Release(context.Background())
	})
}

// TestAdapterFile_CommitRepairsBrokenTail verifies an append triggered while a
// broken tail exists first repairs the log inside the commit critical section
// and then writes the new frame successfully.
func TestAdapterFile_CommitRepairsBrokenTail(t *testing.T) {
	gtest.C(t, func(t *gtest.T) {
		dir := t.TempDir()
		ctx := context.Background()
		adapter := NewAdapterFile(dir)
		t.Cleanup(func() {
			if closeErr := adapter.Close(ctx); closeErr != nil {
				t.Errorf("close adapter failed: %v", closeErr)
			}
		})
		t.AssertNil(adapter.Set(ctx, "k1", "v1", 0))
		validSize := adapter.readPos

		brokenFile, err := os.OpenFile(adapter.logPath, os.O_WRONLY|os.O_APPEND, 0o600)
		t.AssertNil(err)
		_, err = brokenFile.Write([]byte{0x00, 0x01, 0x02, 0x03})
		t.AssertNil(err)
		t.AssertNil(brokenFile.Close())

		// The Set path commits without a preceding read sync; it must repair first.
		t.AssertNil(adapter.Set(ctx, "k2", "v2", 0))
		value, getErr := adapter.Get(ctx, "k1")
		t.AssertNil(getErr)
		t.Assert(value, "v1")
		value, getErr = adapter.Get(ctx, "k2")
		t.AssertNil(getErr)
		t.Assert(value, "v2")

		info, statErr := os.Stat(adapter.logPath)
		t.AssertNil(statErr)
		// The four broken bytes were removed and the new frame appended after k1.
		t.Assert(info.Size() > validSize, true)

		reopened := NewAdapterFile(dir)
		t.Cleanup(func() {
			if closeErr := reopened.Close(ctx); closeErr != nil {
				t.Errorf("close reopened adapter failed: %v", closeErr)
			}
		})
		value, getErr = reopened.Get(ctx, "k2")
		t.AssertNil(getErr)
		t.Assert(value, "v2")
	})
}

// TestAdapterFile_RecoverUndecodableFrame verifies a frame whose framing and
// CRC are valid but whose JSON payload cannot be decoded is treated as the
// start of a bad tail: reopening succeeds, preceding frames survive and the
// poison frame is truncated.
func TestAdapterFile_RecoverUndecodableFrame(t *testing.T) {
	gtest.C(t, func(t *gtest.T) {
		dir := t.TempDir()
		ctx := context.Background()
		adapter := NewAdapterFile(dir)
		t.AssertNil(adapter.Set(ctx, "good", "v1", 0))
		goodSize := adapter.readPos
		logPath := adapter.logPath
		t.AssertNil(adapter.Close(ctx))

		// Structurally valid frame with a semantically invalid JSON body.
		poisonFrame := encodeFileFrame(fileFrameOpSet, []byte(`{this is not json`))
		poisonFile, err := os.OpenFile(logPath, os.O_WRONLY|os.O_APPEND, 0o600)
		t.AssertNil(err)
		_, err = poisonFile.Write(poisonFrame)
		t.AssertNil(err)
		t.AssertNil(poisonFile.Close())

		reopened, err := NewAdapterFileWithConfig(AdapterFileConfig{Dir: dir})
		t.AssertNil(err)
		t.Cleanup(func() {
			if closeErr := reopened.Close(ctx); closeErr != nil {
				t.Errorf("close reopened adapter failed: %v", closeErr)
			}
		})
		value, getErr := reopened.Get(ctx, "good")
		t.AssertNil(getErr)
		t.Assert(value, "v1")

		info, statErr := os.Stat(logPath)
		t.AssertNil(statErr)
		t.Assert(info.Size(), goodSize)
	})
}

// TestAdapterFile_RuntimeRepairsUndecodableFrame verifies the read path repairs
// a poison frame appended after the adapter opened without requiring restart.
func TestAdapterFile_RuntimeRepairsUndecodableFrame(t *testing.T) {
	gtest.C(t, func(t *gtest.T) {
		dir := t.TempDir()
		ctx := context.Background()
		adapter := NewAdapterFile(dir)
		t.Cleanup(func() {
			if closeErr := adapter.Close(ctx); closeErr != nil {
				t.Errorf("close adapter failed: %v", closeErr)
			}
		})
		t.AssertNil(adapter.Set(ctx, "good", "v1", 0))
		goodSize := adapter.readPos

		poisonFrame := encodeFileFrame(fileFrameOpSet, []byte(`{"k":"bad","v":`))
		poisonFile, err := os.OpenFile(adapter.logPath, os.O_WRONLY|os.O_APPEND, 0o600)
		t.AssertNil(err)
		_, err = poisonFile.Write(poisonFrame)
		t.AssertNil(err)
		t.AssertNil(poisonFile.Close())

		value, getErr := adapter.Get(ctx, "good")
		t.AssertNil(getErr)
		t.Assert(value, "v1")

		info, statErr := os.Stat(adapter.logPath)
		t.AssertNil(statErr)
		t.Assert(info.Size(), goodSize)

		t.AssertNil(adapter.Set(ctx, "next", "v2", 0))
		value, getErr = adapter.Get(ctx, "next")
		t.AssertNil(getErr)
		t.Assert(value, "v2")
	})
}
