package rosedb

import (
	"bytes"
	"encoding/binary"
	"testing"
	"time"

	"github.com/rosedblabs/wal"
	"github.com/valyala/bytebufferpool"
)

func encodeForTest(t *testing.T, lr *LogRecord) []byte {
	t.Helper()

	header := make([]byte, maxLogRecordHeaderSize)
	buf := bytebufferpool.Get()
	buf.Reset()
	defer bytebufferpool.Put(buf)

	enc := encodeLogRecord(lr, header, buf)
	// 注意：encodeLogRecord 返回的是 buf.Bytes()（指向 ByteBuffer 内部切片）。
	// 这里拷贝一份，避免后续复用 ByteBuffer 时数据被覆盖。
	out := make([]byte, len(enc))
	copy(out, enc)
	return out
}

func TestLogRecordCodec_RoundTrip_Normal(t *testing.T) {
	lr := &LogRecord{
		Key:     []byte("k"),
		Value:   []byte("v"),
		Type:    LogRecordNormal,
		BatchId: 123,
		Expire:  0,
	}

	enc := encodeForTest(t, lr)
	got := decodeLogRecord(enc)

	if got.Type != lr.Type {
		t.Fatalf("Type mismatch: got=%v want=%v", got.Type, lr.Type)
	}
	if got.BatchId != lr.BatchId {
		t.Fatalf("BatchId mismatch: got=%d want=%d", got.BatchId, lr.BatchId)
	}
	if got.Expire != lr.Expire {
		t.Fatalf("Expire mismatch: got=%d want=%d", got.Expire, lr.Expire)
	}
	if !bytes.Equal(got.Key, lr.Key) {
		t.Fatalf("Key mismatch: got=%q want=%q", got.Key, lr.Key)
	}
	if !bytes.Equal(got.Value, lr.Value) {
		t.Fatalf("Value mismatch: got=%q want=%q", got.Value, lr.Value)
	}
}

func TestLogRecordCodec_RoundTrip_Deleted(t *testing.T) {
	lr := &LogRecord{
		Key:     []byte("k_del"),
		Value:   nil,
		Type:    LogRecordDeleted,
		BatchId: 999,
		Expire:  0,
	}

	enc := encodeForTest(t, lr)
	got := decodeLogRecord(enc)

	if got.Type != LogRecordDeleted {
		t.Fatalf("Type mismatch: got=%v want=%v", got.Type, LogRecordDeleted)
	}
	if got.BatchId != lr.BatchId {
		t.Fatalf("BatchId mismatch: got=%d want=%d", got.BatchId, lr.BatchId)
	}
	if !bytes.Equal(got.Key, lr.Key) {
		t.Fatalf("Key mismatch: got=%q want=%q", got.Key, lr.Key)
	}
	// Deleted 记录 value 在当前 record.go 里没有强约束；这里按我们写入的断言为空
	if len(got.Value) != 0 {
		t.Fatalf("Value should be empty for deleted record in this test, got=%d bytes", len(got.Value))
	}
}

func TestLogRecordCodec_RoundTrip_BatchFinished(t *testing.T) {
	lr := &LogRecord{
		Key:     nil,
		Value:   nil,
		Type:    LogRecordBatchFinished,
		BatchId: 42,
		Expire:  0,
	}

	enc := encodeForTest(t, lr)
	got := decodeLogRecord(enc)

	if got.Type != LogRecordBatchFinished {
		t.Fatalf("Type mismatch: got=%v want=%v", got.Type, LogRecordBatchFinished)
	}
	if got.BatchId != lr.BatchId {
		t.Fatalf("BatchId mismatch: got=%d want=%d", got.BatchId, lr.BatchId)
	}
	if len(got.Key) != 0 {
		t.Fatalf("Key should be empty for BatchFinished in this test, got=%d bytes", len(got.Key))
	}
	if len(got.Value) != 0 {
		t.Fatalf("Value should be empty for BatchFinished in this test, got=%d bytes", len(got.Value))
	}
}

func TestLogRecordCodec_EmptyKeyAndValue(t *testing.T) {
	lr := &LogRecord{
		Key:     []byte{},
		Value:   []byte{},
		Type:    LogRecordNormal,
		BatchId: 0,
		Expire:  0,
	}

	enc := encodeForTest(t, lr)
	got := decodeLogRecord(enc)

	if got.Type != lr.Type || got.BatchId != lr.BatchId || got.Expire != lr.Expire {
		t.Fatalf("Header mismatch: got=%+v want=%+v", got, lr)
	}
	if len(got.Key) != 0 || len(got.Value) != 0 {
		t.Fatalf("Expected empty key/value, got key=%d value=%d", len(got.Key), len(got.Value))
	}
}

func TestLogRecordCodec_LargeKeyAndValue(t *testing.T) {
	// 控制在合理范围，避免测试过慢
	largeKey := bytes.Repeat([]byte("k"), 64*1024)  // 64KB
	largeVal := bytes.Repeat([]byte("v"), 256*1024) // 256KB

	lr := &LogRecord{
		Key:     largeKey,
		Value:   largeVal,
		Type:    LogRecordNormal,
		BatchId: 7,
		Expire:  0,
	}

	enc := encodeForTest(t, lr)
	got := decodeLogRecord(enc)

	if got.Type != lr.Type || got.BatchId != lr.BatchId || got.Expire != lr.Expire {
		t.Fatalf("Header mismatch: got(Type=%v,BatchId=%d,Expire=%d) want(Type=%v,BatchId=%d,Expire=%d)",
			got.Type, got.BatchId, got.Expire, lr.Type, lr.BatchId, lr.Expire)
	}
	if !bytes.Equal(got.Key, largeKey) {
		t.Fatalf("Large key mismatch: got=%d want=%d", len(got.Key), len(largeKey))
	}
	if !bytes.Equal(got.Value, largeVal) {
		t.Fatalf("Large value mismatch: got=%d want=%d", len(got.Value), len(largeVal))
	}
}

func TestLogRecord_IsExpired(t *testing.T) {
	now := time.Now().Unix()

	t.Run("Expire=0 not expired", func(t *testing.T) {
		lr := &LogRecord{Expire: 0}
		if lr.IsExpired(now) {
			t.Fatalf("expected not expired when Expire=0")
		}
	})

	t.Run("Expire in future not expired", func(t *testing.T) {
		lr := &LogRecord{Expire: now + 10}
		if lr.IsExpired(now) {
			t.Fatalf("expected not expired when Expire > now")
		}
	})

	t.Run("Expire==now expired", func(t *testing.T) {
		lr := &LogRecord{Expire: now}
		if !lr.IsExpired(now) {
			t.Fatalf("expected expired when Expire == now")
		}
	})

	t.Run("Expire in past expired", func(t *testing.T) {
		lr := &LogRecord{Expire: now - 1}
		if !lr.IsExpired(now) {
			t.Fatalf("expected expired when Expire < now")
		}
	})
}

func TestHintRecordCodec_RoundTrip(t *testing.T) {
	key := []byte("hint-key-1")
	pos := &wal.ChunkPosition{
		SegmentId:   wal.SegmentID(12345),
		BlockNumber: 678,
		ChunkOffset: 91011,
		ChunkSize:   1213,
	}

	enc := encodeHintRecord(key, pos)
	gotKey, gotPos := decodeHintRecord(enc)

	if !bytes.Equal(gotKey, key) {
		t.Fatalf("key mismatch: got=%q want=%q", gotKey, key)
	}
	if gotPos.SegmentId != pos.SegmentId {
		t.Fatalf("SegmentId mismatch: got=%v want=%v", gotPos.SegmentId, pos.SegmentId)
	}
	if gotPos.BlockNumber != pos.BlockNumber {
		t.Fatalf("BlockNumber mismatch: got=%v want=%v", gotPos.BlockNumber, pos.BlockNumber)
	}
	if gotPos.ChunkOffset != pos.ChunkOffset {
		t.Fatalf("ChunkOffset mismatch: got=%v want=%v", gotPos.ChunkOffset, pos.ChunkOffset)
	}
	if gotPos.ChunkSize != pos.ChunkSize {
		t.Fatalf("ChunkSize mismatch: got=%v want=%v", gotPos.ChunkSize, pos.ChunkSize)
	}
}

func TestEncodeMergeFinRecord_LittleEndian(t *testing.T) {
	seg := wal.SegmentID(0xA1B2C3D4)
	b := encodeMergeFinRecord(seg)

	if len(b) != 4 {
		t.Fatalf("expected 4 bytes, got %d", len(b))
	}
	got := binary.LittleEndian.Uint32(b)
	if got != uint32(seg) {
		t.Fatalf("little endian mismatch: got=0x%08X want=0x%08X", got, uint32(seg))
	}
}

func TestDecodeLogRecord_ShortBufferPanics(t *testing.T) {
	// 反映当前实现行为：decodeLogRecord 没有边界检查，短 buf 会 panic。
	// 这个测试的意义是：让你明确“record 层 decode 不是安全 API”，上层依赖 wal 的 framing/校验。
	defer func() {
		if r := recover(); r == nil {
			t.Fatalf("expected panic on short buffer, but did not panic")
		}
	}()

	_ = decodeLogRecord([]byte{}) // buf[0] 会 panic
}
