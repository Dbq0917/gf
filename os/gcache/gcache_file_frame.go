// Copyright GoFrame Author(https://goframe.org). All Rights Reserved.
//
// This Source Code Form is subject to the terms of the MIT License.
// If a copy of the MIT was not distributed with this file,
// You can obtain one at https://github.com/gogf/gf.

// This file defines the binary frame format of the append-only file cache log,
// including frame encoding, checksum verification and sequential frame scanning.

package gcache

import (
	"encoding/binary"
	"hash/crc32"

	"github.com/gogf/gf/v2/internal/json"
)

const (
	// fileLogFileName is the name of the append-only frame log inside the cache directory.
	fileLogFileName = "gcache.log"
	// fileGlobalLockFileName is the name of the cross-process lock coordinating log access.
	fileGlobalLockFileName = "gcache.lock"
	// fileKeyLockDirName is the sub-directory holding one claim lock file per cache key.
	fileKeyLockDirName = "locks"

	// fileFrameMagic is the fixed 4-byte marker prefix of every frame ("GFC1").
	fileFrameMagic string = "GFC1"
	// fileFrameVersion is the supported frame format version.
	fileFrameVersion byte = 1

	// fileFrameHeaderSize is the fixed header size: magic(4) + version(1) + op(1) + body length(4).
	fileFrameHeaderSize = 10
	// fileFrameChecksumSize is the trailing CRC-32 digest size in bytes.
	fileFrameChecksumSize = 4
	// fileFrameMaxBodySize guards against implausible length fields from corrupt tails (64 MiB).
	fileFrameMaxBodySize int = 64 << 20
)

// fileFrameOp identifies the mutation carried by a frame.
type fileFrameOp byte

const (
	// fileFrameOpSet writes (upserts) a key-value entry with an absolute expiration timestamp.
	fileFrameOpSet fileFrameOp = 1
	// fileFrameOpDelete removes one key.
	fileFrameOpDelete fileFrameOp = 2
	// fileFrameOpClear removes every key by resetting the whole cache view.
	fileFrameOpClear fileFrameOp = 3
)

// fileTailStatus describes why a sequential scan stopped at the tail of a byte buffer.
type fileTailStatus int

const (
	// fileTailComplete means every byte was consumed by complete valid frames.
	fileTailComplete fileTailStatus = iota
	// fileTailIncomplete means the trailing frame is truncated and needs more bytes.
	fileTailIncomplete
	// fileTailCorrupt means a frame fails its magic/version/length/checksum validation.
	fileTailCorrupt
)

// String returns the textual name of the tail status for logging.
func (status fileTailStatus) String() string {
	switch status {
	case fileTailComplete:
		return "complete"
	case fileTailIncomplete:
		return "incomplete"
	case fileTailCorrupt:
		return "corrupt"
	default:
		return "unknown"
	}
}

// fileFrameEnvelope is the JSON payload carried by Set and Delete frames.
// ExpireAt is the absolute expiration time as Unix nanoseconds; zero means no expiration.
type fileFrameEnvelope struct {
	Key      json.RawMessage `json:"k"`           // Key is the JSON-encoded cache key.
	Value    json.RawMessage `json:"v,omitempty"` // Value is the JSON-encoded cache value; absent for deletes.
	ExpireAt int64           `json:"e"`           // ExpireAt is the absolute expiration timestamp in Unix nanoseconds.
}

// encodeFileFrame builds one complete frame:
// magic(4) | version(1) | op(1) | bodyLen(4, big-endian) | body | crc32(4, big-endian).
// The CRC-32-IEEE digest covers the header and the body.
func encodeFileFrame(op fileFrameOp, body []byte) []byte {
	frame := make([]byte, 0, fileFrameHeaderSize+len(body)+fileFrameChecksumSize)
	frame = append(frame, fileFrameMagic...)
	frame = append(frame, fileFrameVersion)
	frame = append(frame, byte(op))
	lengthBytes := make([]byte, 4)
	binary.BigEndian.PutUint32(lengthBytes, uint32(len(body)))
	frame = append(frame, lengthBytes...)
	frame = append(frame, body...)

	checksum := crc32.ChecksumIEEE(frame)
	checksumBytes := make([]byte, fileFrameChecksumSize)
	binary.BigEndian.PutUint32(checksumBytes, checksum)
	frame = append(frame, checksumBytes...)
	return frame
}

// parseFileFrameAt validates and parses the frame starting at data[0].
// It returns the operation, the body slice (aliasing data), the total frame
// length including header and checksum, and the tail status. A non-complete
// status means no frame could be consumed at this position.
func parseFileFrameAt(data []byte) (op fileFrameOp, body []byte, frameLength int, status fileTailStatus) {
	if len(data) < fileFrameHeaderSize+fileFrameChecksumSize {
		return 0, nil, 0, fileTailIncomplete
	}
	if string(data[:len(fileFrameMagic)]) != fileFrameMagic {
		return 0, nil, 0, fileTailCorrupt
	}
	if data[4] != fileFrameVersion {
		return 0, nil, 0, fileTailCorrupt
	}
	op = fileFrameOp(data[5])
	switch op {
	case fileFrameOpSet, fileFrameOpDelete, fileFrameOpClear:
	default:
		return 0, nil, 0, fileTailCorrupt
	}

	bodyLength := int(binary.BigEndian.Uint32(data[6:10]))
	if bodyLength < 0 || bodyLength > fileFrameMaxBodySize {
		return 0, nil, 0, fileTailCorrupt
	}
	frameLength = fileFrameHeaderSize + bodyLength + fileFrameChecksumSize
	if len(data) < frameLength {
		return op, nil, 0, fileTailIncomplete
	}

	body = data[fileFrameHeaderSize : fileFrameHeaderSize+bodyLength]
	expectedChecksum := binary.BigEndian.Uint32(data[fileFrameHeaderSize+bodyLength : frameLength])
	actualChecksum := crc32.ChecksumIEEE(data[:fileFrameHeaderSize+bodyLength])
	if expectedChecksum != actualChecksum {
		return op, nil, 0, fileTailCorrupt
	}
	return op, body, frameLength, fileTailComplete
}

// scanFileFrames walks a byte buffer frame by frame and invokes onFrame for
// every valid frame in order. It returns the number of bytes consumed by
// complete frames and the status that stopped the scan.
func scanFileFrames(data []byte, onFrame func(op fileFrameOp, body []byte) error) (consumed int, status fileTailStatus, err error) {
	offset := 0
	for offset < len(data) {
		op, body, frameLength, frameStatus := parseFileFrameAt(data[offset:])
		if frameStatus != fileTailComplete {
			return offset, frameStatus, nil
		}
		if onFrame != nil {
			if err = onFrame(op, body); err != nil {
				return offset, fileTailComplete, err
			}
		}
		offset += frameLength
	}
	return offset, fileTailComplete, nil
}

// encodeCacheKey canonicalizes a cache key to its JSON text and raw JSON bytes.
// The canonical text is used as the in-memory map key and the per-key lock name.
func encodeCacheKey(key any) (canonical string, raw json.RawMessage, err error) {
	raw, err = json.Marshal(key)
	if err != nil {
		return "", nil, err
	}
	return string(raw), raw, nil
}

// decodeJSONValue decodes a frame JSON value into generic Go data, using
// json.Number for numbers so numeric keys/values keep their literal text.
func decodeJSONValue(raw json.RawMessage) any {
	if len(raw) == 0 || string(raw) == "null" {
		return nil
	}
	var value any
	if err := json.UnmarshalUseNumber(raw, &value); err != nil {
		return nil
	}
	return value
}

// decodeJSONKey decodes a frame key, falling back to the raw JSON text on error.
func decodeJSONKey(raw json.RawMessage) any {
	value := decodeJSONValue(raw)
	if value == nil && len(raw) > 0 && string(raw) != "null" {
		return string(raw)
	}
	return value
}
