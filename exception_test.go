package rosedb

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/suoheqiu777/bitcask_kv_db/v2/utils"
)

// TestException_EmptyKey 空键异常测试
func TestException_EmptyKey(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

	// 空键 Put
	err = db.Put([]byte(""), []byte("value"))
	assert.Error(t, err)

	// 空键 Get
	_, err = db.Get([]byte(""))
	assert.Error(t, err)

	// 空键 Delete
	err = db.Delete([]byte(""))
	assert.Error(t, err)

	// 空键 Exist
	exists, err := db.Exist([]byte(""))
	assert.Error(t, err)
	assert.False(t, exists)
}

// TestException_EmptyValue 空值测试（应该是允许的）
func TestException_EmptyValue(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

	// 空值 Put 应该成功
	err = db.Put([]byte("key"), []byte(""))
	assert.NoError(t, err)

	// 获取空值
	value, err := db.Get([]byte("key"))
	assert.NoError(t, err)
	assert.Equal(t, []byte(""), value)
}

// TestException_NilKey nil 键测试
func TestException_NilKey(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

	// nil 键 Put
	err = db.Put(nil, []byte("value"))
	assert.Error(t, err)

	// nil 键 Get
	_, err = db.Get(nil)
	assert.Error(t, err)
}

// TestException_ClosedDB 关闭后操作测试
func TestException_ClosedDB(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	assert.NoError(t, err)

	err = db.Close()
	assert.NoError(t, err)

	// 关闭后 Put
	err = db.Put([]byte("key"), []byte("value"))
	assert.Error(t, err)

	// 关闭后 Get
	_, err = db.Get([]byte("key"))
	assert.Error(t, err)

	// 关闭后 Delete
	err = db.Delete([]byte("key"))
	assert.Error(t, err)

	// 关闭后创建批处理
	batch := db.NewBatch(DefaultBatchOptions)
	err = batch.Put([]byte("key"), []byte("value"))
	assert.Error(t, err)
}

// TestException_DoubleClose 重复关闭测试
func TestException_DoubleClose(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	assert.NoError(t, err)

	err = db.Close()
	assert.NoError(t, err)

	// 重复关闭：根据实现可能不报错
	// 这里只测试不会 panic
	assert.NotPanics(t, func() {
		_ = db.Close()
	})
}

// TestException_ReadOnlyBatch 只读批处理写操作测试
func TestException_ReadOnlyBatch(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

	// 先写入一些数据
	err = db.Put([]byte("key1"), []byte("value1"))
	assert.NoError(t, err)

	// 创建只读批处理
	batchOpts := BatchOptions{ReadOnly: true}
	batch := db.NewBatch(batchOpts)
	defer batch.Rollback()

	// 只读批处理不允许写
	err = batch.Put([]byte("key2"), []byte("value2"))
	assert.Error(t, err)

	err = batch.Delete([]byte("key1"))
	assert.Error(t, err)

	// 只读批处理允许读
	value, err := batch.Get([]byte("key1"))
	assert.NoError(t, err)
	assert.Equal(t, []byte("value1"), value)
}

// TestException_CommittedBatch 已提交批处理重用测试
func TestException_CommittedBatch(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

	batch := db.NewBatch(DefaultBatchOptions)
	err = batch.Put([]byte("key"), []byte("value"))
	assert.NoError(t, err)

	err = batch.Commit()
	assert.NoError(t, err)

	// 已提交的批处理：根据实现可能允许或不允许重用
	// 这里只测试不会 panic
	assert.NotPanics(t, func() {
		_ = batch.Put([]byte("key2"), []byte("value2"))
	})
}

// TestException_RolledbackBatch 已回滚批处理重用测试
func TestException_RolledbackBatch(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

	batch := db.NewBatch(DefaultBatchOptions)
	err = batch.Put([]byte("key"), []byte("value"))
	assert.NoError(t, err)

	err = batch.Rollback()
	assert.NoError(t, err)

	// 已回滚的批处理：根据实现可能允许或不允许重用
	// 这里只测试不会 panic
	assert.NotPanics(t, func() {
		_ = batch.Put([]byte("key2"), []byte("value2"))
	})
}

// TestException_InvalidTTL TTL 异常测试
func TestException_InvalidTTL(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

	// 负数 TTL
	err = db.PutWithTTL([]byte("key"), []byte("value"), -1*time.Second)
	assert.NoError(t, err) // 应该允许，但可能立即过期

	// 零 TTL
	err = db.PutWithTTL([]byte("key2"), []byte("value2"), 0)
	assert.NoError(t, err)
}

// TestException_DirPathEmpty 空目录路径测试
func TestException_DirPathEmpty(t *testing.T) {
	options := Options{
		DirPath: "",
	}

	_, err := Open(options)
	assert.Error(t, err)
	assert.Equal(t, ErrDirPathIsEmpty, err)
}

// TestException_SegmentSizeTooSmall Segment 大小过小测试
func TestException_SegmentSizeTooSmall(t *testing.T) {
	options := Options{
		DirPath:     filepath.Join(os.TempDir(), "rosedb-test-segment"),
		SegmentSize: 0,
	}

	_, err := Open(options)
	assert.Error(t, err)
	assert.Equal(t, ErrSegmentSizeTooSmall, err)

	// 清理
	_ = os.RemoveAll(options.DirPath)
}

// TestException_ConflictingDirectory 目录冲突测试
func TestException_ConflictingDirectory(t *testing.T) {
	options := DefaultOptions

	db1, err := Open(options)
	assert.NoError(t, err)
	defer func() {
		_ = db1.Close()
		_ = os.RemoveAll(options.DirPath)
	}()

	// 尝试用同一个目录打开另一个实例
	db2, err := Open(options)
	assert.Error(t, err)
	assert.Nil(t, db2)
}

// TestException_GetNonExistentKey 获取不存在的键
func TestException_GetNonExistentKey(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

	_, err = db.Get([]byte("nonexistent"))
	assert.Error(t, err)
	assert.Equal(t, ErrKeyNotFound, err)
}

// TestException_DeleteNonExistentKey 删除不存在的键
func TestException_DeleteNonExistentKey(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

	// 删除不存在的键不应该报错
	err = db.Delete([]byte("nonexistent"))
	assert.NoError(t, err)
}

// TestException_ExistNonExistentKey 检查不存在的键
func TestException_ExistNonExistentKey(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

	exists, err := db.Exist([]byte("nonexistent"))
	assert.NoError(t, err)
	assert.False(t, exists)
}

// TestException_BatchTooLarge 超大批次测试
func TestException_BatchTooLarge(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping test in short mode")
	}

	options := DefaultOptions
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

	batch := db.NewBatch(DefaultBatchOptions)

	// 尝试写入 100 万条记录
	largeBatchSize := 1000000
	for i := 0; i < largeBatchSize; i++ {
		key := utils.GetTestKey(i)
		value := utils.RandomValue(100)
		err := batch.Put(key, value)
		if err != nil {
			t.Logf("在 %d 条记录时失败：%v", i, err)
			break
		}
	}

	// 尝试提交（可能成功也可能失败，取决于内存）
	err = batch.Commit()
	// 不检查错误，因为可能成功也可能失败
	_ = err
}
