package rosedb

import (
	"fmt"
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/suoheqiu777/bitcask_kv_db/v2/utils"
)

func allocDeltaMB(after, before uint64) float64 {
	if after <= before {
		return 0
	}
	return float64(after-before) / 1024 / 1024
}

// TestMemory_MemoryUsage verifies the incremental memory footprint of 100k records.
func TestMemory_MemoryUsage(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping test in short mode")
	}

	options := DefaultOptions
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

	var memStatsBefore runtime.MemStats
	runtime.ReadMemStats(&memStatsBefore)

	n := 100000
	for i := 0; i < n; i++ {
		key := utils.GetTestKey(i)
		value := utils.RandomValue(100)
		err := db.Put(key, value)
		assert.NoError(t, err)
	}

	runtime.GC()

	var memStatsAfter runtime.MemStats
	runtime.ReadMemStats(&memStatsAfter)

	usedMB := allocDeltaMB(memStatsAfter.Alloc, memStatsBefore.Alloc)
	t.Logf("incremental memory usage: %0.2f MB (%d records)", usedMB, n)

	assert.Less(t, usedMB, float64(600.0), "memory usage is too high")
}

// TestMemory_MemoryGrowth checks whether memory growth remains roughly linear.
func TestMemory_MemoryGrowth(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping test in short mode")
	}

	options := DefaultOptions
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

	measurements := make([]uint64, 10)

	for round := 0; round < 10; round++ {
		for i := 0; i < 10000; i++ {
			key := utils.GetTestKey(round*10000 + i)
			value := utils.RandomValue(100)
			_ = db.Put(key, value)
		}

		runtime.GC()

		var memStats runtime.MemStats
		runtime.ReadMemStats(&memStats)
		measurements[round] = memStats.Alloc

		t.Logf("round %d memory: %0.2f MB", round+1, float64(memStats.Alloc)/1024/1024)
	}

	initialMem := measurements[0]
	finalMem := measurements[9]
	growthRate := float64(finalMem-initialMem) / float64(initialMem) * 100

	t.Logf("memory growth rate: %.2f%%", growthRate)

	assert.Less(t, growthRate, 1000.0, "memory growth is abnormal")
}

// TestMemory_LargeValue verifies memory usage with larger values.
func TestMemory_LargeValue(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping test in short mode")
	}

	options := DefaultOptions
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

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
	t.Logf("total memory: %0.2f MB", usedMB)

	assert.Less(t, usedMB, float64(200.0), "large-value memory usage is too high")
}

// TestMemory_ManySmallKeys verifies memory usage for many tiny key-value pairs.
func TestMemory_ManySmallKeys(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping test in short mode")
	}

	options := DefaultOptions
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

	n := 100000

	var memStatsBefore runtime.MemStats
	runtime.ReadMemStats(&memStatsBefore)

	for i := 0; i < n; i++ {
		key := []byte(fmt.Sprintf("k%d", i))
		value := []byte("v")
		err := db.Put(key, value)
		assert.NoError(t, err)
	}

	runtime.GC()

	var memStatsAfter runtime.MemStats
	runtime.ReadMemStats(&memStatsAfter)

	usedMB := allocDeltaMB(memStatsAfter.Alloc, memStatsBefore.Alloc)
	t.Logf("memory usage: %0.2f MB (%d small records)", usedMB, n)
	t.Logf("memory per 1000 records: %0.4f MB", usedMB/float64(n)*1000)

	assert.Less(t, usedMB, 100.0, "small-key memory usage is too high")
}

// TestMemory_DeleteAndReuse verifies memory reuse after deletes and rewrites.
func TestMemory_DeleteAndReuse(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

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

	for i := 0; i < n/2; i++ {
		_ = db.Delete(utils.GetTestKey(i))
	}

	runtime.GC()
	var memStatsAfterDelete runtime.MemStats
	runtime.ReadMemStats(&memStatsAfterDelete)

	for i := n; i < n+n/2; i++ {
		key := utils.GetTestKey(i)
		value := utils.RandomValue(100)
		err := db.Put(key, value)
		assert.NoError(t, err)
	}

	runtime.GC()
	var memStatsAfterRewrite runtime.MemStats
	runtime.ReadMemStats(&memStatsAfterRewrite)

	t.Logf("memory after write: %0.2f MB", float64(memStatsAfterWrite.Alloc)/1024/1024)
	t.Logf("memory after delete: %0.2f MB", float64(memStatsAfterDelete.Alloc)/1024/1024)
	t.Logf("memory after rewrite: %0.2f MB", float64(memStatsAfterRewrite.Alloc)/1024/1024)

	assert.LessOrEqual(t, memStatsAfterDelete.Alloc, memStatsAfterWrite.Alloc+memStatsAfterWrite.Alloc/10)
}

// TestMemory_ConcurrentMemory verifies memory usage under concurrent writes.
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

	usedMB := allocDeltaMB(memStatsAfter.Alloc, memStatsBefore.Alloc)
	t.Logf("memory after concurrent writes: %0.2f MB (100k records)", usedMB)

	assert.Less(t, usedMB, 200.0, "concurrent memory usage is too high")
}

// TestMemory_MergeMemory verifies merge memory overhead.
func TestMemory_MergeMemory(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping test in short mode")
	}

	options := DefaultOptions
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

	n := 50000
	for i := 0; i < n; i++ {
		key := utils.GetTestKey(i)
		value := utils.RandomValue(100)
		err := db.Put(key, value)
		assert.NoError(t, err)
	}

	for i := 0; i < n/2; i++ {
		key := utils.GetTestKey(i)
		value := utils.RandomValue(100)
		err := db.Put(key, value)
		assert.NoError(t, err)
	}

	runtime.GC()
	var memStatsBeforeMerge runtime.MemStats
	runtime.ReadMemStats(&memStatsBeforeMerge)

	err = db.Merge(false)
	assert.NoError(t, err)

	runtime.GC()
	var memStatsAfterMerge runtime.MemStats
	runtime.ReadMemStats(&memStatsAfterMerge)

	t.Logf("memory before merge: %0.2f MB", float64(memStatsBeforeMerge.Alloc)/1024/1024)
	t.Logf("memory after merge: %0.2f MB", float64(memStatsAfterMerge.Alloc)/1024/1024)

	memIncrease := float64(memStatsAfterMerge.Alloc-memStatsBeforeMerge.Alloc) / 1024 / 1024
	assert.Less(t, memIncrease, 50.0, "merge memory growth is too high")
}

// TestMemory_TTLMemory verifies memory usage after TTL cleanup.
func TestMemory_TTLMemory(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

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

	time.Sleep(time.Second * 3)

	err = db.DeleteExpiredKeys(time.Second * 10)
	assert.NoError(t, err)

	runtime.GC()
	var memStatsAfter runtime.MemStats
	runtime.ReadMemStats(&memStatsAfter)

	t.Logf("memory before TTL cleanup: %0.2f MB", float64(memStatsBefore.Alloc)/1024/1024)
	t.Logf("memory after TTL cleanup: %0.2f MB", float64(memStatsAfter.Alloc)/1024/1024)

	assert.LessOrEqual(t, memStatsAfter.Alloc, memStatsBefore.Alloc)
}
