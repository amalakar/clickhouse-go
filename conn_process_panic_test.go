package clickhouse

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"log/slog"
	"testing"
	"time"

	chproto "github.com/ClickHouse/ch-go/proto"
	"github.com/ClickHouse/clickhouse-go/v2/lib/proto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// buildCorruptedServerDataPacket constructs a binary payload that mimics a valid
// ClickHouse native-protocol ServerData packet, but embeds a corrupt Array(UInt8)
// column whose offset is an impossibly large number. When the client tries to
// decode the inner UInt8 column with that row count, ch-go's proto.Buffer.Ensure
// calls make([]byte, hugeNumber) and the Go runtime panics with
// "makeslice: len out of range".
//
// Wire layout (all values little-endian / unsigned-varint where noted):
//
//	[ServerData packet byte]
//	[block name — empty string]
//	[block info]
//	[numCols = 1]  [numRows = 1]
//	[column name = "x"]
//	[column type = "Array(UInt8)"]
//	[hasCustomSerialization = false]
//	[array offset UInt64 = 0x7FFFFFFFFFFFFFFF]   ← corrupted
//	(reader runs out of data here — the point is the panic from the allocation)
func buildCorruptedServerDataPacket() []byte {
	var buf chproto.Buffer

	// ---- packet type ----
	buf.PutUInt8(proto.ServerData)

	// ---- block name (empty string) ----
	buf.PutString("")

	// ---- block info (mirrors encodeBlockInfo) ----
	buf.PutUVarInt(1)
	buf.PutBool(false)
	buf.PutUVarInt(2)
	buf.PutInt32(-1)
	buf.PutUVarInt(0)

	// ---- numCols = 1, numRows = 1 ----
	buf.PutUVarInt(1)
	buf.PutUVarInt(1)

	// ---- column: name "x", type "Array(UInt8)" ----
	buf.PutString("x")
	buf.PutString("Array(UInt8)")

	// ---- hasCustomSerialization = false ----
	buf.PutBool(false)

	// ---- array offset data ----
	// Array(UInt8) with 1 row reads one UInt64 offset.  We write an
	// impossibly large value so that col.values.Decode(reader, hugeRows)
	// causes ch-go to panic in proto.(*Buffer).Ensure → make([]byte, n).
	var offsetBytes [8]byte
	binary.LittleEndian.PutUint64(offsetBytes[:], 0x7FFFFFFFFFFFFFFF)
	buf.Buf = append(buf.Buf, offsetBytes[:]...)

	// Append a ServerEndOfStream so that the process loop terminates
	// cleanly after handling the data packet (only reached if the panic
	// is properly recovered).
	buf.PutUInt8(proto.ServerEndOfStream)

	return buf.Buf
}

// TestProcessPanicRecovery verifies that a panic deep inside ch-go's proto
// decode layer (triggered by corrupted column data) does NOT crash the process.
// Instead, the error must be propagated back to the caller of process().
//
// Before the fix this test would exit the entire test binary with a panic.
func TestProcessPanicRecovery(t *testing.T) {
	payload := buildCorruptedServerDataPacket()
	reader := chproto.NewReader(io.NopCloser(bytes.NewReader(payload)))

	c := &connect{
		id:          1,
		conn:        &mockNetConn{},
		reader:      reader,
		buffer:      new(chproto.Buffer),
		logger:      slog.New(slog.NewTextHandler(io.Discard, nil)),
		opt:         &Options{},
		revision:    proto.DBMS_TCP_PROTOCOL_VERSION,
		readTimeout: 5 * time.Second,
	}

	on := &onProcess{
		data:          func(*proto.Block) {},
		logs:          func([]Log) {},
		progress:      func(*Progress) {},
		profileInfo:   func(*ProfileInfo) {},
		profileEvents: func([]ProfileEvent) {},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// This must return an error, not panic.
	err := c.process(ctx, on)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "panic")
}

// TestFirstBlockPanicRecovery is the same scenario but through the firstBlock
// code path, which uses a separate goroutine.
func TestFirstBlockPanicRecovery(t *testing.T) {
	payload := buildCorruptedServerDataPacket()
	reader := chproto.NewReader(io.NopCloser(bytes.NewReader(payload)))

	c := &connect{
		id:          1,
		conn:        &mockNetConn{},
		reader:      reader,
		buffer:      new(chproto.Buffer),
		logger:      slog.New(slog.NewTextHandler(io.Discard, nil)),
		opt:         &Options{},
		revision:    proto.DBMS_TCP_PROTOCOL_VERSION,
		readTimeout: 5 * time.Second,
	}

	on := &onProcess{
		data:          func(*proto.Block) {},
		logs:          func([]Log) {},
		progress:      func(*Progress) {},
		profileInfo:   func(*ProfileInfo) {},
		profileEvents: func([]ProfileEvent) {},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// This must return an error, not panic.
	_, err := c.firstBlock(ctx, on)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "panic")
}
