package rosedb

import (
	"fmt"
	"testing"

	"github.com/suoheqiu777/bitcask_kv_db/v2/utils"
)

func BenchmarkAscendRange(b *testing.B) {
	db, cleanup := prepareScanBenchmarkDB(b, 10, 2000, 128)
	defer cleanup()

	startKey := scanBenchmarkKey(3, 500)
	endKey := scanBenchmarkKey(3, 1500)
	expected := 1000

	b.ReportAllocs()
	b.SetBytes(int64(expected * 128))
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		var visited int
		db.AscendRange(startKey, endKey, func(_, _ []byte) (bool, error) {
			visited++
			return true, nil
		})
		if visited != expected {
			b.Fatalf("unexpected range size: got %d want %d", visited, expected)
		}
	}
}

func BenchmarkAscendKeysPrefix(b *testing.B) {
	db, cleanup := prepareScanBenchmarkDB(b, 10, 2000, 128)
	defer cleanup()

	prefix := []byte(scanBenchmarkPrefix(3))
	expected := 2000

	b.ReportAllocs()
	b.SetBytes(int64(expected * 128))
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		var visited int
		db.AscendKeys(prefix, false, func(_ []byte) (bool, error) {
			visited++
			return true, nil
		})
		if visited != expected {
			b.Fatalf("unexpected prefix size: got %d want %d", visited, expected)
		}
	}
}

func BenchmarkIteratorPrefixScan(b *testing.B) {
	db, cleanup := prepareScanBenchmarkDB(b, 10, 2000, 128)
	defer cleanup()

	prefix := []byte(scanBenchmarkPrefix(3))
	expected := 2000

	b.ReportAllocs()
	b.SetBytes(int64(expected * 128))
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		iter := db.NewIterator(IteratorOptions{Prefix: prefix})
		var visited int
		for ; iter.Valid(); iter.Next() {
			item := iter.Item()
			if item == nil {
				b.Fatal("iterator returned nil item")
			}
			visited++
		}
		if err := iter.Err(); err != nil {
			iter.Close()
			b.Fatal(err)
		}
		iter.Close()
		if visited != expected {
			b.Fatalf("unexpected iterator prefix size: got %d want %d", visited, expected)
		}
	}
}

func prepareScanBenchmarkDB(b *testing.B, prefixes, keysPerPrefix, valueSize int) (*DB, func()) {
	b.Helper()

	options := DefaultOptions
	db, err := Open(options)
	if err != nil {
		b.Fatal(err)
	}

	value := utils.RandomValue(valueSize)
	for p := 0; p < prefixes; p++ {
		for i := 0; i < keysPerPrefix; i++ {
			key := scanBenchmarkKey(p, i)
			if err := db.Put(key, value); err != nil {
				_ = db.Close()
				b.Fatal(err)
			}
		}
	}

	return db, func() {
		destroyDB(db)
	}
}

func scanBenchmarkPrefix(bucket int) string {
	return fmt.Sprintf("tenant:%02d:", bucket)
}

func scanBenchmarkKey(bucket, item int) []byte {
	return []byte(fmt.Sprintf("%sitem:%05d", scanBenchmarkPrefix(bucket), item))
}
