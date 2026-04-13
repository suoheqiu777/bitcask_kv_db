package rosedb

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/suoheqiu777/bitcask_kv_db/v2/utils"
)

// TestRecovery_NormalRestart 正常重启恢复测试
func TestRecovery_NormalRestart(t *testing.T) {
	options := DefaultOptions

	// 第一次打开并写入数据
	db1, err := Open(options)
	assert.NoError(t, err)

	n := 1000
	for i := 0; i < n; i++ {
		key := utils.GetTestKey(i)
		value := utils.RandomValue(100)
		err := db1.Put(key, value)
		assert.NoError(t, err)
	}

	// 正常关闭
	err = db1.Close()
	assert.NoError(t, err)

	// 第二次打开
	db2, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db2)

	// 验证数据
	for i := 0; i < n; i++ {
		key := utils.GetTestKey(i)
		value, err := db2.Get(key)
		assert.NoError(t, err)
		assert.NotEmpty(t, value)
	}

	stat := db2.Stat()
	assert.Equal(t, n, stat.KeysNum)
}

// TestRecovery_WithBatch 批处理恢复测试
func TestRecovery_WithBatch(t *testing.T) {
	options := DefaultOptions

	// 第一次打开
	db1, err := Open(options)
	assert.NoError(t, err)

	// 写入一些数据
	for i := 0; i < 100; i++ {
		key := utils.GetTestKey(i)
		value := utils.RandomValue(100)
		err := db1.Put(key, value)
		assert.NoError(t, err)
	}

	// 使用批处理写入
	batch := db1.NewBatch(DefaultBatchOptions)
	for i := 100; i < 200; i++ {
		key := utils.GetTestKey(i)
		value := utils.RandomValue(100)
		err := batch.Put(key, value)
		assert.NoError(t, err)
	}
	err = batch.Commit()
	assert.NoError(t, err)

	err = db1.Close()
	assert.NoError(t, err)

	// 第二次打开
	db2, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db2)

	// 验证所有数据
	for i := 0; i < 200; i++ {
		key := utils.GetTestKey(i)
		value, err := db2.Get(key)
		assert.NoError(t, err)
		assert.NotEmpty(t, value)
	}
}

// TestRecovery_WithTTL TTL 数据恢复测试
func TestRecovery_WithTTL(t *testing.T) {
	options := DefaultOptions

	// 第一次打开
	db1, err := Open(options)
	assert.NoError(t, err)

	// 写入带 TTL 的数据
	for i := 0; i < 100; i++ {
		key := utils.GetTestKey(i)
		value := utils.RandomValue(100)
		err := db1.PutWithTTL(key, value, time.Hour*1)
		assert.NoError(t, err)
	}

	// 写入不带 TTL 的数据
	for i := 100; i < 200; i++ {
		key := utils.GetTestKey(i)
		value := utils.RandomValue(100)
		err := db1.Put(key, value)
		assert.NoError(t, err)
	}

	err = db1.Close()
	assert.NoError(t, err)

	// 第二次打开
	db2, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db2)

	// 验证所有数据都存在
	for i := 0; i < 200; i++ {
		key := utils.GetTestKey(i)
		value, err := db2.Get(key)
		assert.NoError(t, err)
		assert.NotEmpty(t, value)
	}
}

// TestRecovery_AfterMerge 合并后恢复测试
func TestRecovery_AfterMerge(t *testing.T) {
	options := DefaultOptions

	// 第一次打开
	db1, err := Open(options)
	assert.NoError(t, err)

	// 写入数据
	n := 500
	for i := 0; i < n; i++ {
		key := utils.GetTestKey(i)
		value := utils.RandomValue(100)
		err := db1.Put(key, value)
		assert.NoError(t, err)
	}

	// 更新一半数据
	for i := 0; i < n/2; i++ {
		key := utils.GetTestKey(i)
		value := utils.RandomValue(100)
		err := db1.Put(key, value)
		assert.NoError(t, err)
	}

	// 删除一些数据
	for i := n / 2; i < n; i++ {
		_ = db1.Delete(utils.GetTestKey(i))
	}

	// 执行合并
	err = db1.Merge(false)
	assert.NoError(t, err)

	err = db1.Close()
	assert.NoError(t, err)

	// 第二次打开
	db2, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db2)

	// 验证数据
	for i := 0; i < n/2; i++ {
		key := utils.GetTestKey(i)
		value, err := db2.Get(key)
		assert.NoError(t, err)
		assert.NotEmpty(t, value)
	}

	// 验证被删除的数据
	for i := n / 2; i < n; i++ {
		key := utils.GetTestKey(i)
		_, err := db2.Get(key)
		assert.Error(t, err)
	}
}

// TestRecovery_MultipleRestarts 多次重启恢复测试
func TestRecovery_MultipleRestarts(t *testing.T) {
	options := DefaultOptions

	// 写入 - 重启 - 验证 循环 5 次
	for round := 0; round < 5; round++ {
		db, err := Open(options)
		assert.NoError(t, err)

		// 每轮写入 100 条
		base := round * 100
		for i := 0; i < 100; i++ {
			key := utils.GetTestKey(base + i)
			value := utils.RandomValue(100)
			err := db.Put(key, value)
			assert.NoError(t, err)
		}

		err = db.Close()
		assert.NoError(t, err)

		t.Logf("第 %d 轮完成", round+1)
	}

	// 最后一次打开验证所有数据
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

	totalKeys := 5 * 100
	for i := 0; i < totalKeys; i++ {
		key := utils.GetTestKey(i)
		value, err := db.Get(key)
		assert.NoError(t, err)
		assert.NotEmpty(t, value)
	}

	stat := db.Stat()
	assert.Equal(t, totalKeys, stat.KeysNum)
}

// TestRecovery_CorruptedWAL 损坏的 WAL 恢复测试（简化版）
func TestRecovery_CorruptedWAL(t *testing.T) {
	// 这个测试需要更复杂的 WAL 损坏模拟
	// 目前只测试正常情况下的恢复
	t.Skip("WAL 损坏恢复测试需要更复杂的实现")
}

// TestRecovery_EmptyDB 空数据库恢复测试
func TestRecovery_EmptyDB(t *testing.T) {
	options := DefaultOptions

	// 第一次打开，不写入任何数据
	db1, err := Open(options)
	assert.NoError(t, err)
	err = db1.Close()
	assert.NoError(t, err)

	// 第二次打开
	db2, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db2)

	// 验证数据库可用
	err = db2.Put([]byte("key"), []byte("value"))
	assert.NoError(t, err)

	value, err := db2.Get([]byte("key"))
	assert.NoError(t, err)
	assert.Equal(t, []byte("value"), value)
}

// TestRecovery_LargeDataset 大数据量恢复测试
func TestRecovery_LargeDataset(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping test in short mode")
	}

	options := DefaultOptions

	// 第一次打开
	db1, err := Open(options)
	assert.NoError(t, err)

	// 写入 1 万条数据
	n := 10000
	for i := 0; i < n; i++ {
		key := utils.GetTestKey(i)
		value := utils.RandomValue(100)
		err := db1.Put(key, value)
		assert.NoError(t, err)
	}

	err = db1.Close()
	assert.NoError(t, err)

	// 第二次打开
	db2, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db2)

	// 验证所有数据
	for i := 0; i < n; i++ {
		key := utils.GetTestKey(i)
		value, err := db2.Get(key)
		assert.NoError(t, err)
		assert.NotEmpty(t, value)
	}

	stat := db2.Stat()
	assert.Equal(t, n, stat.KeysNum)
}

// TestRecovery_WithDelete 删除操作恢复测试
func TestRecovery_WithDelete(t *testing.T) {
	options := DefaultOptions

	// 第一次打开
	db1, err := Open(options)
	assert.NoError(t, err)

	// 写入 200 条数据
	for i := 0; i < 200; i++ {
		key := utils.GetTestKey(i)
		value := utils.RandomValue(100)
		err := db1.Put(key, value)
		assert.NoError(t, err)
	}

	// 删除 100 条
	for i := 0; i < 100; i++ {
		_ = db1.Delete(utils.GetTestKey(i))
	}

	err = db1.Close()
	assert.NoError(t, err)

	// 第二次打开
	db2, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db2)

	// 验证被删除的数据不存在
	for i := 0; i < 100; i++ {
		key := utils.GetTestKey(i)
		_, err := db2.Get(key)
		assert.Error(t, err)
	}

	// 验证未被删除的数据存在
	for i := 100; i < 200; i++ {
		key := utils.GetTestKey(i)
		value, err := db2.Get(key)
		assert.NoError(t, err)
		assert.NotEmpty(t, value)
	}

	stat := db2.Stat()
	assert.Equal(t, 100, stat.KeysNum)
}

// TestRecovery_RapidOpenClose 快速开关恢复测试
func TestRecovery_RapidOpenClose(t *testing.T) {
	options := DefaultOptions

	// 快速开关 10 次
	for i := 0; i < 10; i++ {
		db, err := Open(options)
		assert.NoError(t, err)

		// 每次写入一些数据
		key := utils.GetTestKey(i)
		value := utils.RandomValue(100)
		err = db.Put(key, value)
		assert.NoError(t, err)

		err = db.Close()
		assert.NoError(t, err)
	}

	// 最后一次打开验证
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

	// 验证所有数据
	for i := 0; i < 10; i++ {
		key := utils.GetTestKey(i)
		value, err := db.Get(key)
		assert.NoError(t, err)
		assert.NotEmpty(t, value)
	}
}

// TestRecovery_DirCleanup 目录清理后恢复测试
func TestRecovery_DirCleanup(t *testing.T) {
	dir := filepath.Join(os.TempDir(), "rosedb-test-recovery-cleanup")
	_ = os.RemoveAll(dir)

	options := Options{
		DirPath:     dir,
		SegmentSize: 1024 * 1024, // 1MB
	}

	// 第一次打开
	db1, err := Open(options)
	assert.NoError(t, err)

	for i := 0; i < 100; i++ {
		key := utils.GetTestKey(i)
		value := utils.RandomValue(100)
		err := db1.Put(key, value)
		assert.NoError(t, err)
	}

	err = db1.Close()
	assert.NoError(t, err)

	// 清理目录
	err = os.RemoveAll(dir)
	assert.NoError(t, err)

	// 重新打开（应该是全新的数据库）
	db2, err := Open(options)
	assert.NoError(t, err)
	defer func() {
		_ = db2.Close()
		_ = os.RemoveAll(dir)
	}()

	// 验证是空数据库
	stat := db2.Stat()
	assert.Equal(t, 0, stat.KeysNum)

	// 写入新数据
	err = db2.Put([]byte("newkey"), []byte("newvalue"))
	assert.NoError(t, err)

	value, err := db2.Get([]byte("newkey"))
	assert.NoError(t, err)
	assert.Equal(t, []byte("newvalue"), value)
}
