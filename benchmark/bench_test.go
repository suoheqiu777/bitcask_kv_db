package benchmark

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/suoheqiu777/bitcask_kv_db/v2"
	"github.com/suoheqiu777/bitcask_kv_db/v2/utils"
)

func createTestDB() (*rosedb.DB, func()) {
	options := rosedb.DefaultOptions
	// 使用系统临时目录，跨平台兼容
	tempDir := os.TempDir()
	options.DirPath = filepath.Join(tempDir, "rosedb_bench_test")

	// 清理可能存在的旧数据
	os.RemoveAll(options.DirPath)

	db, err := rosedb.Open(options)
	if err != nil {
		panic(err)
	}

	return db, func() {
		_ = db.Close()
		_ = os.RemoveAll(options.DirPath)
	}
}

func BenchmarkPut(b *testing.B) {
	db, cleanup := createTestDB()
	defer cleanup()

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		key := utils.GetTestKey(i)
		value := utils.RandomValue(1024) // 1KB 值
		err := db.Put(key, value)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkGet(b *testing.B) {
	db, cleanup := createTestDB()
	defer cleanup()

	// 先写入 10000 条测试数据
	for i := 0; i < 10000; i++ {
		key := utils.GetTestKey(i)
		value := utils.RandomValue(1024)
		err := db.Put(key, value)
		if err != nil {
			b.Fatal(err)
		}
	}

	b.ResetTimer()
	b.ReportAllocs()

	// 随机读取
	for i := 0; i < b.N; i++ {
		// 使用 b.N 取模确保键存在
		key := utils.GetTestKey(i % 10000)
		_, err := db.Get(key)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkBatchPut(b *testing.B) {
	db, cleanup := createTestDB()
	defer cleanup()

	b.ResetTimer()
	b.ReportAllocs()

	// 测试批处理写入，每批100条
	batchSize := 100
	for i := 0; i < b.N; i++ {
		batch := db.NewBatch(rosedb.DefaultBatchOptions)
		for j := 0; j < batchSize; j++ {
			key := utils.GetTestKey(i*batchSize + j)
			value := utils.RandomValue(512) // 512B 值
			err := batch.Put(key, value)
			if err != nil {
				b.Fatal(err)
			}
		}
		err := batch.Commit()
		if err != nil {
			b.Fatal(err)
		}
	}
}
