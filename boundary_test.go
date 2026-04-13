package rosedb

import (
	"math/rand"
	"strings"
	"testing"
	"time"

	"github.com/rosedblabs/rosedb/v2/utils"
	"github.com/stretchr/testify/assert"
)

// TestBoundary_MaxKeySize 最大键大小测试
func TestBoundary_MaxKeySize(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

	// 测试不同大小的键
	sizes := []int{1, 10, 100, 1000, 10000}
	for _, size := range sizes {
		key := utils.RandomValue(size)
		value := []byte("value")
		err := db.Put(key, value)
		assert.NoError(t, err)

		got, err := db.Get(key)
		assert.NoError(t, err)
		assert.Equal(t, value, got)
	}
}

// TestBoundary_MaxValueSize 最大值大小测试
func TestBoundary_MaxValueSize(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping test in short mode")
	}

	options := DefaultOptions
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

	// 测试不同大小的值
	sizes := []int{1, 10, 100, 1000, 10000, 100000, 1000000} // 最大 1MB
	for _, size := range sizes {
		key := utils.GetTestKey(size)
		value := utils.RandomValue(size)
		err := db.Put(key, value)
		assert.NoError(t, err)

		got, err := db.Get(key)
		assert.NoError(t, err)
		assert.Equal(t, value, got)
		t.Logf("大小 %d 字节：成功", size)
	}
}

// TestBoundary_SpecialCharacters 特殊字符键测试
func TestBoundary_SpecialCharacters(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

	// 测试特殊字符键
	specialKeys := []string{
		"",                    // 空字符串（应该失败）
		"key with spaces",
		"key/with/slashes",
		"key\\with\\backslashes",
		"key:with:colons",
		"key;with;semicolons",
		"key,with,commas",
		"key.with.dots",
		"key-with-dashes",
		"key_with_underscores",
		"key=with=equals",
		"key+with+plus",
		"key*with*asterisks",
		"key&with&ampersands",
		"key|with|pipes",
		"key(with)parens",
		"key[with]brackets",
		"key{with}braces",
		"key<with>angle",
		"key\"with\"quotes",
		"key'with'apostrophes",
		"key`with`backticks",
		"key~with~tilde",
		"key!with!exclaim",
		"key@with@at",
		"key#with#hash",
		"key$with$dollar",
		"key%with%percent",
		"key^with^caret",
		"key?with?question",
		"key 中文 key",
		"key 日本語 key",
		"key 한국어 key",
		"key\twith\ttabs",
		"key\nwith\nnewlines",
		"key\rwith\rcarriage",
	}

	for i, keyStr := range specialKeys {
		key := []byte(keyStr)
		value := utils.RandomValue(100)

		if keyStr == "" {
			// 空键应该失败
			err := db.Put(key, value)
			assert.Error(t, err, "空键应该失败")
			continue
		}

		err := db.Put(key, value)
		assert.NoError(t, err, "键 %d (%s) 应该成功", i, keyStr)

		got, err := db.Get(key)
		assert.NoError(t, err)
		assert.Equal(t, value, got)
	}
}

// TestBoundary_BinaryData 二进制数据测试
func TestBoundary_BinaryData(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

	// 生成包含所有字节值的二进制数据
	binaryData := make([]byte, 256)
	for i := 0; i < 256; i++ {
		binaryData[i] = byte(i)
	}

	// 使用二进制数据作为键和值
	key := binaryData[0:100]
	value := binaryData[100:200]

	err = db.Put(key, value)
	assert.NoError(t, err)

	got, err := db.Get(key)
	assert.NoError(t, err)
	assert.Equal(t, value, got)
}

// TestBoundary_NullBytes 包含空字节的键值测试
func TestBoundary_NullBytes(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

	// 包含空字节的键和值
	key := []byte("key\x00with\x00nulls")
	value := []byte("value\x00with\x00nulls")

	err = db.Put(key, value)
	assert.NoError(t, err)

	got, err := db.Get(key)
	assert.NoError(t, err)
	assert.Equal(t, value, got)
}

// TestBoundary_VeryLongKey 超长键测试
func TestBoundary_VeryLongKey(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping test in short mode")
	}

	options := DefaultOptions
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

	// 测试超长键（10KB）
	longKey := strings.Repeat("a", 10*1024)
	value := []byte("value")

	err = db.Put([]byte(longKey), value)
	assert.NoError(t, err)

	got, err := db.Get([]byte(longKey))
	assert.NoError(t, err)
	assert.Equal(t, value, got)
}

// TestBoundary_VeryLargeBatch 超大批次测试
func TestBoundary_VeryLargeBatch(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping test in short mode")
	}

	options := DefaultOptions
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

	batch := db.NewBatch(DefaultBatchOptions)

	// 10 万条记录的批次
	n := 100000
	for i := 0; i < n; i++ {
		key := utils.GetTestKey(i)
		value := utils.RandomValue(100)
		err := batch.Put(key, value)
		assert.NoError(t, err)
	}

	err = batch.Commit()
	assert.NoError(t, err)

	// 验证部分数据
	for i := 0; i < 1000; i++ {
		idx := rand.Intn(n)
		key := utils.GetTestKey(idx)
		_, err := db.Get(key)
		assert.NoError(t, err)
	}
}

// TestBoundary_ZeroValue 零值测试
func TestBoundary_ZeroValue(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

	// 零长度值
	key := []byte("zero-value")
	value := []byte{}

	err = db.Put(key, value)
	assert.NoError(t, err)

	got, err := db.Get(key)
	assert.NoError(t, err)
	assert.Equal(t, value, got)
	assert.Len(t, got, 0)
}

// TestBoundary_SingleKey 单键测试
func TestBoundary_SingleKey(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

	// 只写入一个键
	key := []byte("single-key")
	value := []byte("single-value")

	err = db.Put(key, value)
	assert.NoError(t, err)

	got, err := db.Get(key)
	assert.NoError(t, err)
	assert.Equal(t, value, got)

	stat := db.Stat()
	assert.Equal(t, 1, stat.KeysNum)
}

// TestBoundary_AlternatingOperations 交替操作测试
func TestBoundary_AlternatingOperations(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

	// 交替进行写和读操作
	n := 1000
	for i := 0; i < n; i++ {
		key := utils.GetTestKey(i)
		value := utils.RandomValue(100)

		// 写
		err := db.Put(key, value)
		assert.NoError(t, err)

		// 立即读
		got, err := db.Get(key)
		assert.NoError(t, err)
		assert.Equal(t, value, got)
	}
}

// TestBoundary_RapidPutDelete 快速写入删除测试
func TestBoundary_RapidPutDelete(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

	n := 1000

	// 快速写入
	for i := 0; i < n; i++ {
		key := utils.GetTestKey(i)
		value := utils.RandomValue(100)
		err := db.Put(key, value)
		assert.NoError(t, err)
	}

	// 立即删除
	for i := 0; i < n; i++ {
		key := utils.GetTestKey(i)
		_ = db.Delete(key)
	}

	// 验证都被删除了
	for i := 0; i < n; i++ {
		key := utils.GetTestKey(i)
		_, err := db.Get(key)
		assert.Error(t, err)
	}

	stat := db.Stat()
	assert.Equal(t, 0, stat.KeysNum)
}

// TestBoundary_SameKeyMultipleUpdates 同键多次更新测试
func TestBoundary_SameKeyMultipleUpdates(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

	key := []byte("same-key")

	// 多次更新同一个键
	updates := 100
	for i := 0; i < updates; i++ {
		value := utils.RandomValue(100)
		err := db.Put(key, value)
		assert.NoError(t, err)

		// 立即验证
		got, err := db.Get(key)
		assert.NoError(t, err)
		assert.Equal(t, value, got)
	}
}

// TestBoundary_ConcurrentSameKey 并发同键测试
func TestBoundary_ConcurrentSameKey(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

	key := []byte("concurrent-same-key")
	iterations := 1000

	done := make(chan bool, 10)

	// 10 个 goroutine 同时更新同一个键
	for i := 0; i < 10; i++ {
		go func() {
			for j := 0; j < iterations; j++ {
				value := utils.RandomValue(100)
				_ = db.Put(key, value)
			}
			done <- true
		}()
	}

	for i := 0; i < 10; i++ {
		<-done
	}

	// 验证键仍然存在（值不确定）
	value, err := db.Get(key)
	assert.NoError(t, err)
	assert.NotEmpty(t, value)
}

// TestBoundary_ImmediateReadAfterWrite 写后立即读测试
func TestBoundary_ImmediateReadAfterWrite(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

	n := 1000

	for i := 0; i < n; i++ {
		key := utils.GetTestKey(i)
		value := utils.RandomValue(100)

		// 写入
		err := db.Put(key, value)
		assert.NoError(t, err)

		// 立即读取（测试可见性）
		got, err := db.Get(key)
		assert.NoError(t, err)
		assert.Equal(t, value, got)
	}
}

// TestBoundary_TTLBoundary TTL 边界测试
func TestBoundary_TTLBoundary(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

	// 测试非常短的 TTL
	key := []byte("short-ttl")
	value := []byte("value")

	err = db.PutWithTTL(key, value, time.Millisecond*10)
	assert.NoError(t, err)

	// 立即读取应该成功
	got, err := db.Get(key)
	assert.NoError(t, err)
	assert.Equal(t, value, got)

	// 等待过期
	time.Sleep(time.Millisecond * 20)

	// 读取应该失败
	_, err = db.Get(key)
	assert.Error(t, err)
}

// TestBoundary_ExactSegmentSize 精确 Segment 大小测试
func TestBoundary_ExactSegmentSize(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping test in short mode")
	}

	options := DefaultOptions
	// 设置很小的 segment 大小来测试边界
	options.SegmentSize = 1024 * 1024 // 1MB

	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

	// 写入数据直到超过 segment 大小
	value := utils.RandomValue(10 * 1024) // 10KB
	i := 0
	for i = 0; i < 200; i++ { // 写入约 2MB
		key := utils.GetTestKey(i)
		err := db.Put(key, value)
		assert.NoError(t, err)
	}

	t.Logf("写入了 %d 条记录", i)

	// 验证所有数据
	for j := 0; j < i; j++ {
		key := utils.GetTestKey(j)
		_, err := db.Get(key)
		assert.NoError(t, err)
	}
}
