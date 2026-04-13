package rosedb

import (
	"fmt"
	"runtime"
	"testing"
	"time"

	"github.com/rosedblabs/rosedb/v2/utils"
	"github.com/stretchr/testify/assert"
)

// TestMemory_MemoryUsage 内存使用测试
func TestMemory_MemoryUsage(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping test in short mode")
	}

	options := DefaultOptions
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

	// 获取初始内存
	var memStatsBefore runtime.MemStats
	runtime.ReadMemStats(&memStatsBefore)

	// 写入 10 万条数据
	n := 100000
	for i := 0; i < n; i++ {
		key := utils.GetTestKey(i)
		value := utils.RandomValue(100)
		err := db.Put(key, value)
		assert.NoError(t, err)
	}

	// 强制 GC
	runtime.GC()

	// 获取最终内存
	var memStatsAfter runtime.MemStats
	runtime.ReadMemStats(&memStatsAfter)

	usedMB := float64(memStatsAfter.Alloc) / 1024 / 1024
	t.Logf("总内存使用：%0.2f MB (%d 条记录)", usedMB, n)

	// 验证内存使用在合理范围内（总内存应该 < 600MB）
	// 考虑到 B-tree 索引、Go runtime 等开销
	assert.Less(t, usedMB, float64(600.0), "内存使用过高")
}

// TestMemory_MemoryGrowth 内存增长测试
func TestMemory_MemoryGrowth(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping test in short mode")
	}

	options := DefaultOptions
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

	measurements := make([]uint64, 10)

	// 分 10 次测量内存增长
	for round := 0; round < 10; round++ {
		// 每轮写入 1 万条
		for i := 0; i < 10000; i++ {
			key := utils.GetTestKey(round*10000 + i)
			value := utils.RandomValue(100)
			_ = db.Put(key, value)
		}

		// 强制 GC
		runtime.GC()

		var memStats runtime.MemStats
		runtime.ReadMemStats(&memStats)
		measurements[round] = memStats.Alloc

		t.Logf("第 %d 轮内存：%0.2f MB", round+1, float64(memStats.Alloc)/1024/1024)
	}

	// 检查内存增长是否线性
	initialMem := measurements[0]
	finalMem := measurements[9]
	growthRate := float64(finalMem-initialMem) / float64(initialMem) * 100

	t.Logf("内存增长率：%.2f%%", growthRate)

	// 内存增长应该 < 1000%（10 倍数据量）
	// 由于索引等因素，内存增长是正常的，但不应该指数增长
	assert.Less(t, growthRate, 1000.0, "内存增长异常")
}

// TestMemory_LargeValue 大值内存测试
func TestMemory_LargeValue(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping test in short mode")
	}

	options := DefaultOptions
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

	// 写入 100 个大值（每个 10KB）
	largeValue := utils.RandomValue(10 * 1024)
	n := 100

	for i := 0; i < n; i++ {
		key := utils.GetTestKey(i)
		err := db.Put(key, largeValue)
		assert.NoError(t, err)
	}

	runtime.GC()

	var memStatsAfter runtime.MemStats
	runtime.ReadMemStats(&memStatsAfter)

	usedMB := float64(memStatsAfter.Alloc) / 1024 / 1024
	t.Logf("总内存：%0.2f MB", usedMB)

	// 内存使用应该在合理范围内（考虑到索引开销和 GC 等因素）
	// 允许更大的容差
	assert.Less(t, usedMB, float64(200.0), "大值内存使用过高")
}

// TestMemory_ManySmallKeys 大量小键内存测试
func TestMemory_ManySmallKeys(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping test in short mode")
	}

	options := DefaultOptions
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

	// 写入 10 万个非常小的键值对
	n := 100000

	var memStatsBefore runtime.MemStats
	runtime.ReadMemStats(&memStatsBefore)

	for i := 0; i < n; i++ {
		key := []byte(fmt.Sprintf("k%d", i)) // 非常短的键
		value := []byte("v")                 // 非常短的值
		err := db.Put(key, value)
		assert.NoError(t, err)
	}

	runtime.GC()

	var memStatsAfter runtime.MemStats
	runtime.ReadMemStats(&memStatsAfter)

	usedMB := float64(memStatsAfter.Alloc-memStatsBefore.Alloc) / 1024 / 1024
	t.Logf("内存使用：%0.2f MB (%d 条小记录)", usedMB, n)
	t.Logf("每千条记录内存：%0.4f MB", usedMB/float64(n)*1000)

	// 验证内存使用在合理范围内
	assert.Less(t, usedMB, 100.0, "小键值内存使用过高")
}

// TestMemory_DeleteAndReuse 删除后内存复用测试
func TestMemory_DeleteAndReuse(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

	// 先写入 1 万条
	n := 10000
	for i := 0; i < n; i++ {
		key := utils.GetTestKey(i)
		value := utils.RandomValue(100)
		err := db.Put(key, value)
		assert.NoError(t, err)
	}

	runtime.GC()
	var memStatsAfterWrite runtime.MemStats
	runtime.ReadMemStats(&memStatsAfterWrite)

	// 删除一半
	for i := 0; i < n/2; i++ {
		_ = db.Delete(utils.GetTestKey(i))
	}

	runtime.GC()
	var memStatsAfterDelete runtime.MemStats
	runtime.ReadMemStats(&memStatsAfterDelete)

	// 再写入 5 千条新的
	for i := n; i < n+n/2; i++ {
		key := utils.GetTestKey(i)
		value := utils.RandomValue(100)
		err := db.Put(key, value)
		assert.NoError(t, err)
	}

	runtime.GC()
	var memStatsAfterRewrite runtime.MemStats
	runtime.ReadMemStats(&memStatsAfterRewrite)

	t.Logf("写入后内存：%0.2f MB", float64(memStatsAfterWrite.Alloc)/1024/1024)
	t.Logf("删除后内存：%0.2f MB", float64(memStatsAfterDelete.Alloc)/1024/1024)
	t.Logf("重写后内存：%0.2f MB", float64(memStatsAfterRewrite.Alloc)/1024/1024)

	// 删除后内存应该减少或保持不变（不会增加太多）
	assert.LessOrEqual(t, memStatsAfterDelete.Alloc, memStatsAfterWrite.Alloc+memStatsAfterWrite.Alloc/10)
}

// TestMemory_ConcurrentMemory 并发内存测试
func TestMemory_ConcurrentMemory(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping test in short mode")
	}

	options := DefaultOptions
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

	var memStatsBefore runtime.MemStats
	runtime.ReadMemStats(&memStatsBefore)

	// 并发写入
	done := make(chan bool, 10)
	for i := 0; i < 10; i++ {
		go func(base int) {
			for j := 0; j < 10000; j++ {
				key := utils.GetTestKey(base*10000 + j)
				value := utils.RandomValue(100)
				_ = db.Put(key, value)
			}
			done <- true
		}(i)
	}

	for i := 0; i < 10; i++ {
		<-done
	}

	runtime.GC()

	var memStatsAfter runtime.MemStats
	runtime.ReadMemStats(&memStatsAfter)

	usedMB := float64(memStatsAfter.Alloc-memStatsBefore.Alloc) / 1024 / 1024
	t.Logf("并发写入后内存：%0.2f MB (10 万条记录)", usedMB)

	// 验证内存使用在合理范围内
	assert.Less(t, usedMB, 200.0, "并发内存使用过高")
}

// TestMemory_MergeMemory 合并操作内存测试
func TestMemory_MergeMemory(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping test in short mode")
	}

	options := DefaultOptions
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

	// 写入 5 万条数据
	n := 50000
	for i := 0; i < n; i++ {
		key := utils.GetTestKey(i)
		value := utils.RandomValue(100)
		err := db.Put(key, value)
		assert.NoError(t, err)
	}

	// 更新一半的数据
	for i := 0; i < n/2; i++ {
		key := utils.GetTestKey(i)
		value := utils.RandomValue(100)
		err := db.Put(key, value)
		assert.NoError(t, err)
	}

	runtime.GC()
	var memStatsBeforeMerge runtime.MemStats
	runtime.ReadMemStats(&memStatsBeforeMerge)

	// 执行合并
	err = db.Merge(false)
	assert.NoError(t, err)

	runtime.GC()
	var memStatsAfterMerge runtime.MemStats
	runtime.ReadMemStats(&memStatsAfterMerge)

	t.Logf("合并前内存：%0.2f MB", float64(memStatsBeforeMerge.Alloc)/1024/1024)
	t.Logf("合并后内存：%0.2f MB", float64(memStatsAfterMerge.Alloc)/1024/1024)

	// 合并后内存不应该大幅增加
	memIncrease := float64(memStatsAfterMerge.Alloc-memStatsBeforeMerge.Alloc) / 1024 / 1024
	assert.Less(t, memIncrease, 50.0, "合并操作内存增加过多")
}

// TestMemory_TTLMemory TTL 内存测试
func TestMemory_TTLMemory(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

	// 写入 1 万条带 TTL 的数据
	n := 10000
	for i := 0; i < n; i++ {
		key := utils.GetTestKey(i)
		value := utils.RandomValue(100)
		err := db.PutWithTTL(key, value, time.Second*2)
		assert.NoError(t, err)
	}

	runtime.GC()
	var memStatsBefore runtime.MemStats
	runtime.ReadMemStats(&memStatsBefore)

	// 等待过期
	time.Sleep(time.Second * 3)

	// 删除过期键
	err = db.DeleteExpiredKeys(time.Second * 10)
	assert.NoError(t, err)

	runtime.GC()
	var memStatsAfter runtime.MemStats
	runtime.ReadMemStats(&memStatsAfter)

	t.Logf("TTL 删除前内存：%0.2f MB", float64(memStatsBefore.Alloc)/1024/1024)
	t.Logf("TTL 删除后内存：%0.2f MB", float64(memStatsAfter.Alloc)/1024/1024)

	// 删除过期键后内存应该减少
	assert.LessOrEqual(t, memStatsAfter.Alloc, memStatsBefore.Alloc)
}
