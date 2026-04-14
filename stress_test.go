package rosedb

import (
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/suoheqiu777/bitcask_kv_db/v2/utils"
)

// TestStress_LargeDataset 大数据量压力测试
func TestStress_LargeDataset(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

	// 写入 10 万条数据
	n := 100000
	for i := 0; i < n; i++ {
		key := utils.GetTestKey(i)
		value := utils.RandomValue(100)
		err := db.Put(key, value)
		assert.NoError(t, err)
	}

	// 验证所有数据
	for i := 0; i < n; i++ {
		key := utils.GetTestKey(i)
		value, err := db.Get(key)
		assert.NoError(t, err)
		assert.NotEmpty(t, value)
	}

	// 验证统计信息
	stat := db.Stat()
	assert.Equal(t, n, stat.KeysNum)
}

// TestStress_MillionKeys 百万级键压力测试
func TestStress_MillionKeys(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping test in short mode")
	}

	options := DefaultOptions
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

	// 写入 100 万条数据
	n := 1000000
	for i := 0; i < n; i++ {
		key := fmt.Sprintf("key-%d", i)
		value := fmt.Sprintf("value-%d", i)
		err := db.Put([]byte(key), []byte(value))
		assert.NoError(t, err)

		// 每 10 万条打印进度
		if (i+1)%100000 == 0 {
			t.Logf("写入进度：%d/%d", i+1, n)
		}
	}

	// 随机验证 1000 条数据
	rand.Seed(time.Now().UnixNano())
	for i := 0; i < 1000; i++ {
		idx := rand.Intn(n)
		key := fmt.Sprintf("key-%d", idx)
		value, err := db.Get([]byte(key))
		assert.NoError(t, err)
		expected := fmt.Sprintf("value-%d", idx)
		assert.Equal(t, []byte(expected), value)
	}
}

// TestStress_HighConcurrency 高并发压力测试
func TestStress_HighConcurrency(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

	concurrency := 100
	opsPerGoroutine := 1000
	totalOps := concurrency * opsPerGoroutine

	wg := sync.WaitGroup{}
	errChan := make(chan error, concurrency)

	// 启动 100 个 goroutine 并发写入
	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func(base int) {
			defer wg.Done()
			for j := 0; j < opsPerGoroutine; j++ {
				key := utils.GetTestKey(base*opsPerGoroutine + j)
				value := utils.RandomValue(100)
				if err := db.Put(key, value); err != nil {
					errChan <- err
					return
				}
			}
		}(i)
	}

	wg.Wait()
	close(errChan)

	// 检查错误
	if len(errChan) > 0 {
		assert.Fail(t, "并发写入失败", <-errChan)
	}

	// 验证部分数据
	for i := 0; i < 1000; i++ {
		key := utils.GetTestKey(rand.Intn(totalOps))
		_, err := db.Get(key)
		// 可能因为并发被覆盖，不验证具体值
		assert.NoError(t, err)
	}
}

// TestStress_MixedOperations 混合操作压力测试
func TestStress_MixedOperations(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

	ops := 10000
	rand.Seed(time.Now().UnixNano())

	// 70% 读，20% 写，10% 删除
	for i := 0; i < ops; i++ {
		r := rand.Float32()
		key := utils.GetTestKey(rand.Intn(1000))

		if r < 0.2 {
			// 写操作
			value := utils.RandomValue(100)
			err := db.Put(key, value)
			assert.NoError(t, err)
		} else if r < 0.3 {
			// 删除操作
			_ = db.Delete(key)
		} else {
			// 读操作
			_, _ = db.Get(key)
		}
	}

	// 验证数据库仍然可用
	key := utils.GetTestKey(0)
	value := utils.RandomValue(100)
	err = db.Put(key, value)
	assert.NoError(t, err)

	got, err := db.Get(key)
	assert.NoError(t, err)
	assert.Equal(t, value, got)
}

// TestStress_LargeBatch 大批次操作压力测试
func TestStress_LargeBatch(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

	// 创建一个包含 1 万条记录的批处理
	batch := db.NewBatch(DefaultBatchOptions)

	batchSize := 10000
	for i := 0; i < batchSize; i++ {
		key := utils.GetTestKey(i)
		value := utils.RandomValue(100)
		err := batch.Put(key, value)
		assert.NoError(t, err)
	}

	err = batch.Commit()
	assert.NoError(t, err)

	// 验证所有数据
	for i := 0; i < batchSize; i++ {
		key := utils.GetTestKey(i)
		value, err := db.Get(key)
		assert.NoError(t, err)
		assert.NotEmpty(t, value)
	}
}

// TestStress_ConcurrentBatch 并发批处理压力测试
func TestStress_ConcurrentBatch(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

	concurrency := 50
	wg := sync.WaitGroup{}
	errChan := make(chan error, concurrency)

	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func(base int) {
			defer wg.Done()

			batch := db.NewBatch(DefaultBatchOptions)
			for j := 0; j < 100; j++ {
				key := utils.GetTestKey(base*100 + j)
				value := utils.RandomValue(50)
				if err := batch.Put(key, value); err != nil {
					errChan <- err
					return
				}
			}

			if err := batch.Commit(); err != nil {
				errChan <- err
			}
		}(i)
	}

	wg.Wait()
	close(errChan)

	if len(errChan) > 0 {
		assert.Fail(t, "并发批处理失败", <-errChan)
	}
}

// TestStress_LongRunning 长时间运行稳定性测试（简化版）
func TestStress_LongRunning(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping test in short mode")
	}

	options := DefaultOptions
	db, err := Open(options)
	assert.NoError(t, err)
	defer destroyDB(db)

	duration := 10 * time.Second
	startTime := time.Now()
	var ops int64

	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-done:
				return
			default:
				// 持续写入
				currentOps := atomic.LoadInt64(&ops)
				key := utils.GetTestKey(int(currentOps))
				value := utils.RandomValue(100)
				if err := db.Put(key, value); err == nil {
					currentOps = atomic.AddInt64(&ops, 1)
				}

				// 定期读取
				if currentOps > 0 && currentOps%100 == 0 {
					readKey := utils.GetTestKey(int(currentOps % 1000))
					_, _ = db.Get(readKey)
				}

				// 定期删除
				if currentOps > 0 && currentOps%500 == 0 {
					deleteKey := utils.GetTestKey(int(currentOps % 500))
					_ = db.Delete(deleteKey)
				}

				time.Sleep(time.Millisecond)
			}
		}
	}()

	<-time.After(duration)
	close(done)
	wg.Wait()

	elapsed := time.Since(startTime)
	t.Logf("运行时间：%v, 总操作数：%d, QPS: %.2f",
		elapsed, ops, float64(ops)/elapsed.Seconds())

	// 验证数据库仍然可用
	key := utils.GetTestKey(999999)
	value := utils.RandomValue(100)
	err = db.Put(key, value)
	assert.NoError(t, err)
}
