package rosedb

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/suoheqiu777/bitcask_kv_db/v2/utils"
)

// TestPerformanceReport 生成性能报告（用于面试展示）
func TestPerformanceReport(t *testing.T) {
	fmt.Println("\n========== RoseDB 性能测试报告 ==========")
	fmt.Printf("测试时间：%s\n", time.Now().Format("2006-01-02 15:04:05"))
	fmt.Printf("Go 版本：%s\n", runtime.Version())
	fmt.Printf("CPU 核心数：%d\n", runtime.NumCPU())

	// 测试配置
	testCases := []struct {
		name      string
		valueSize int
		count     int
	}{
		{"小值 (100B)", 100, 10000},
		{"中值 (1KB)", 1024, 10000},
		{"大值 (10KB)", 10 * 1024, 5000},
	}

	for _, tc := range testCases {
		fmt.Printf("\n--- 测试场景：%s ---\n", tc.name)
		runPerformanceTest(t, tc.valueSize, tc.count)
	}

	// 并发性能测试
	fmt.Println("\n--- 并发性能测试 ---")
	runConcurrentPerformanceTest(t)

	// 批量操作测试
	fmt.Println("\n--- 批量操作测试 ---")
	runBatchPerformanceTest(t)

	// 混合读写测试
	fmt.Println("\n--- 混合读写测试 ---")
	runMixedReadWriteTest(t)

	fmt.Println("\n========== 性能测试完成 ==========")
}

func runPerformanceTest(t *testing.T, valueSize, count int) {
	options := DefaultOptions
	db, err := Open(options)
	if err != nil {
		t.Fatal(err)
	}
	defer destroyDB(db)

	value := utils.RandomValue(valueSize)

	// 写入测试
	start := time.Now()
	for i := 0; i < count; i++ {
		key := utils.GetTestKey(i)
		err := db.Put(key, value)
		if err != nil {
			t.Fatal(err)
		}
	}
	writeDuration := time.Since(start)
	writeQPS := float64(count) / writeDuration.Seconds()

	fmt.Printf("写入性能:\n")
	fmt.Printf("  - 总耗时：%v\n", writeDuration)
	fmt.Printf("  - 写入条数：%d\n", count)
	fmt.Printf("  - QPS: %.2f ops/s\n", writeQPS)
	fmt.Printf("  - 平均延迟：%v\n", writeDuration/time.Duration(count))

	// 读取测试
	start = time.Now()
	for i := 0; i < count; i++ {
		key := utils.GetTestKey(i)
		_, err := db.Get(key)
		if err != nil {
			t.Fatal(err)
		}
	}
	readDuration := time.Since(start)
	readQPS := float64(count) / readDuration.Seconds()

	fmt.Printf("读取性能:\n")
	fmt.Printf("  - 总耗时：%v\n", readDuration)
	fmt.Printf("  - 读取条数：%d\n", count)
	fmt.Printf("  - QPS: %.2f ops/s\n", readQPS)
	fmt.Printf("  - 平均延迟：%v\n", readDuration/time.Duration(count))

	// 内存使用
	var memStats runtime.MemStats
	runtime.ReadMemStats(&memStats)
	memUsed := float64(memStats.Alloc) / 1024 / 1024
	fmt.Printf("内存使用：%.2f MB\n", memUsed)
}

func runConcurrentPerformanceTest(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	if err != nil {
		t.Fatal(err)
	}
	defer destroyDB(db)

	value := utils.RandomValue(100)
	count := 50000
	concurrency := 10

	// 并发写入
	start := time.Now()
	var wg sync.WaitGroup
	perGoroutine := count / concurrency

	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func(base int) {
			defer wg.Done()
			for j := 0; j < perGoroutine; j++ {
				key := utils.GetTestKey(base*perGoroutine + j)
				_ = db.Put(key, value)
			}
		}(i)
	}

	wg.Wait()
	writeDuration := time.Since(start)
	writeQPS := float64(count) / writeDuration.Seconds()

	fmt.Printf("并发写入 (%d goroutines):\n", concurrency)
	fmt.Printf("  - 总耗时：%v\n", writeDuration)
	fmt.Printf("  - 写入条数：%d\n", count)
	fmt.Printf("  - QPS: %.2f ops/s\n", writeQPS)
	fmt.Printf("  - 平均延迟：%v\n", writeDuration/time.Duration(count))

	// 并发读取
	start = time.Now()
	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func(base int) {
			defer wg.Done()
			for j := 0; j < perGoroutine; j++ {
				key := utils.GetTestKey(base*perGoroutine + j)
				_, _ = db.Get(key)
			}
		}(i)
	}

	wg.Wait()
	readDuration := time.Since(start)
	readQPS := float64(count) / readDuration.Seconds()

	fmt.Printf("并发读取 (%d goroutines):\n", concurrency)
	fmt.Printf("  - 总耗时：%v\n", readDuration)
	fmt.Printf("  - 读取条数：%d\n", count)
	fmt.Printf("  - QPS: %.2f ops/s\n", readQPS)
	fmt.Printf("  - 平均延迟：%v\n", readDuration/time.Duration(count))
}

func runBatchPerformanceTest(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	if err != nil {
		t.Fatal(err)
	}
	defer destroyDB(db)

	value := utils.RandomValue(100)
	batchSize := 1000
	totalBatches := 100

	start := time.Now()
	for i := 0; i < totalBatches; i++ {
		batch := db.NewBatch(DefaultBatchOptions)
		for j := 0; j < batchSize; j++ {
			key := utils.GetTestKey(i*batchSize + j)
			_ = batch.Put(key, value)
		}
		err := batch.Commit()
		if err != nil {
			t.Fatal(err)
		}
	}
	duration := time.Since(start)
	totalRecords := totalBatches * batchSize
	qps := float64(totalRecords) / duration.Seconds()

	fmt.Printf("批量写入 (batch=%d):\n", batchSize)
	fmt.Printf("  - 总耗时：%v\n", duration)
	fmt.Printf("  - 总记录数：%d\n", totalRecords)
	fmt.Printf("  - QPS: %.2f ops/s\n", qps)
	fmt.Printf("  - 每批次平均耗时：%v\n", duration/time.Duration(totalBatches))
}

func runMixedReadWriteTest(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	if err != nil {
		t.Fatal(err)
	}
	defer destroyDB(db)

	// 先预写入数据
	preCount := 10000
	value := utils.RandomValue(100)
	for i := 0; i < preCount; i++ {
		key := utils.GetTestKey(i)
		_ = db.Put(key, value)
	}

	// 混合操作：50% 读，30% 写，20% 删除
	readCount := preCount * 50 / 100
	writeCount := preCount * 30 / 100
	deleteCount := preCount * 20 / 100

	start := time.Now()

	// 读操作
	for i := 0; i < readCount; i++ {
		key := utils.GetTestKey(i)
		_, _ = db.Get(key)
	}

	// 写操作
	for i := readCount; i < readCount+writeCount; i++ {
		key := utils.GetTestKey(i)
		value := utils.RandomValue(100)
		_ = db.Put(key, value)
	}

	// 删除操作
	for i := 0; i < deleteCount; i++ {
		key := utils.GetTestKey(i)
		_ = db.Delete(key)
	}

	duration := time.Since(start)
	totalOps := readCount + writeCount + deleteCount
	qps := float64(totalOps) / duration.Seconds()

	fmt.Printf("混合读写 (读 50%% + 写 30%% + 删除 20%%):\n")
	fmt.Printf("  - 总耗时：%v\n", duration)
	fmt.Printf("  - 总操作数：%d\n", totalOps)
	fmt.Printf("  - QPS: %.2f ops/s\n", qps)
	fmt.Printf("  - 平均延迟：%v\n", duration/time.Duration(totalOps))
}

// TestPerformanceWithDifferentSizes 测试不同数据大小的性能
func TestPerformanceWithDifferentSizes(t *testing.T) {
	fmt.Println("\n========== 不同数据大小性能测试 ==========")

	sizes := []int{100, 500, 1024, 5 * 1024, 10 * 1024, 50 * 1024, 100 * 1024}
	count := 1000

	for _, size := range sizes {
		options := DefaultOptions
		db, err := Open(options)
		if err != nil {
			t.Fatal(err)
		}

		value := utils.RandomValue(size)

		start := time.Now()
		for i := 0; i < count; i++ {
			key := utils.GetTestKey(i)
			err := db.Put(key, value)
			if err != nil {
				t.Fatal(err)
			}
		}
		duration := time.Since(start)
		qps := float64(count) / duration.Seconds()

		fmt.Printf("值大小：%6d B | 写入 %4d 条 | 耗时：%6v | QPS: %8.2f ops/s | 平均延迟：%v\n",
			size, count, duration, qps, duration/time.Duration(count))

		destroyDB(db)
	}
}

// TestPerformanceDiskUsage 测试磁盘空间使用情况
func TestPerformanceDiskUsage(t *testing.T) {
	fmt.Println("\n========== 磁盘空间使用测试 ==========")

	options := DefaultOptions
	db, err := Open(options)
	if err != nil {
		t.Fatal(err)
	}

	count := 10000
	value := utils.RandomValue(100)

	for i := 0; i < count; i++ {
		key := utils.GetTestKey(i)
		err := db.Put(key, value)
		if err != nil {
			t.Fatal(err)
		}
	}

	// 计算目录大小
	dirSize, err := getDirSize(options.DirPath)
	if err != nil {
		t.Fatal(err)
	}

	fmt.Printf("写入 %d 条记录 (值大小 100B):\n", count)
	fmt.Printf("  - 磁盘使用：%v KB\n", dirSize/1024)
	fmt.Printf("  - 每条记录平均：%v B\n", dirSize*1024/int64(count))

	destroyDB(db)
}

func getDirSize(path string) (int64, error) {
	var size int64
	err := filepath.Walk(path, func(_ string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if !info.IsDir() {
			size += info.Size()
		}
		return err
	})
	return size, err
}
