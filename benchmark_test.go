package rosedb

import (
	"math/rand"
	"testing"
	"time"

	"github.com/suoheqiu777/bitcask_kv_db/v2/utils"
)

// BenchmarkPut 基准测试：写入性能
func BenchmarkPut(b *testing.B) {
	options := DefaultOptions
	db, err := Open(options)
	if err != nil {
		b.Fatal(err)
	}
	defer destroyDB(db)

	value := utils.RandomValue(100)
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		key := utils.GetTestKey(i)
		err := db.Put(key, value)
		if err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkGet 基准测试：读取性能
func BenchmarkGet(b *testing.B) {
	options := DefaultOptions
	db, err := Open(options)
	if err != nil {
		b.Fatal(err)
	}
	defer destroyDB(db)

	// 先写入数据
	n := 10000
	value := utils.RandomValue(100)
	for i := 0; i < n; i++ {
		key := utils.GetTestKey(i)
		_ = db.Put(key, value)
	}

	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		key := utils.GetTestKey(i % n)
		_, err := db.Get(key)
		if err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkDelete 基准测试：删除性能
func BenchmarkDelete(b *testing.B) {
	options := DefaultOptions
	db, err := Open(options)
	if err != nil {
		b.Fatal(err)
	}
	defer destroyDB(db)

	// 先写入数据
	n := 10000
	value := utils.RandomValue(100)
	for i := 0; i < n; i++ {
		key := utils.GetTestKey(i)
		_ = db.Put(key, value)
	}

	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		key := utils.GetTestKey(i % n)
		_ = db.Delete(key)
	}
}

// BenchmarkBatchPut 基准测试：批量写入性能
func BenchmarkBatchPut(b *testing.B) {
	options := DefaultOptions
	db, err := Open(options)
	if err != nil {
		b.Fatal(err)
	}
	defer destroyDB(db)

	batchSize := 100
	value := utils.RandomValue(100)
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		batch := db.NewBatch(DefaultBatchOptions)
		for j := 0; j < batchSize; j++ {
			key := utils.GetTestKey(i*batchSize + j)
			_ = batch.Put(key, value)
		}
		_ = batch.Commit()
	}
}

// BenchmarkPut100Bytes 基准测试：100 字节值写入
func BenchmarkPut100Bytes(b *testing.B) {
	options := DefaultOptions
	db, err := Open(options)
	if err != nil {
		b.Fatal(err)
	}
	defer destroyDB(db)

	value := utils.RandomValue(100)
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		key := utils.GetTestKey(i)
		err := db.Put(key, value)
		if err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkPut1KB 基准测试：1KB 值写入
func BenchmarkPut1KB(b *testing.B) {
	options := DefaultOptions
	db, err := Open(options)
	if err != nil {
		b.Fatal(err)
	}
	defer destroyDB(db)

	value := utils.RandomValue(1024)
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		key := utils.GetTestKey(i)
		err := db.Put(key, value)
		if err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkPut10KB 基准测试：10KB 值写入
func BenchmarkPut10KB(b *testing.B) {
	options := DefaultOptions
	db, err := Open(options)
	if err != nil {
		b.Fatal(err)
	}
	defer destroyDB(db)

	value := utils.RandomValue(10 * 1024)
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		key := utils.GetTestKey(i)
		err := db.Put(key, value)
		if err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkConcurrentPut 基准测试：并发写入性能
func BenchmarkConcurrentPut(b *testing.B) {
	options := DefaultOptions
	db, err := Open(options)
	if err != nil {
		b.Fatal(err)
	}
	defer destroyDB(db)

	value := utils.RandomValue(100)
	b.ResetTimer()

	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			key := utils.GetTestKey(i)
			err := db.Put(key, value)
			if err != nil {
				b.Fatal(err)
			}
			i++
		}
	})
}

// BenchmarkConcurrentGet 基准测试：并发读取性能
func BenchmarkConcurrentGet(b *testing.B) {
	options := DefaultOptions
	db, err := Open(options)
	if err != nil {
		b.Fatal(err)
	}
	defer destroyDB(db)

	// 先写入数据
	n := 10000
	value := utils.RandomValue(100)
	for i := 0; i < n; i++ {
		key := utils.GetTestKey(i)
		_ = db.Put(key, value)
	}

	b.ResetTimer()

	b.RunParallel(func(pb *testing.PB) {
		r := rand.New(rand.NewSource(time.Now().UnixNano()))
		for pb.Next() {
			key := utils.GetTestKey(r.Intn(n))
			_, err := db.Get(key)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
}
