package rosedb

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"sync"
	"time"

	"github.com/bwmarrin/snowflake"
	"github.com/gofrs/flock"
	"github.com/robfig/cron/v3"
	"github.com/rosedblabs/wal"
	"github.com/suoheqiu777/bitcask_kv_db/v2/index"
)

const (
	fileLockName       = "FLOCK"
	dataFileNameSuffix = ".SEG"
	hintFileNameSuffix = ".HINT"
	mergeFinNameSuffix = ".MERGEFIN"
)

// DB 代表一个 ROSEDB 数据库实例
// 它基于 bitcask 模型构建，是一种日志结构化存储
// 使用 WAL（Write-Ahead Log）写入数据，并使用内存索引存储键和数据在 WAL 中的位置
// 在数据库打开时会重建索引
//
// ROSEDB 的主要优势是写入、读取和删除数据非常快
// 因为它只需要一次磁盘 I/O 即可完成单个操作
//
// 但由于我们需要将所有键及其位置（索引）存储在内存中
// 总数据大小受内存大小限制
//
// 如果内存几乎可以容纳所有键，那么 ROSEDB 是完美的存储引擎
type DB struct {
	dataFiles        *wal.WAL // 数据文件是 WAL 中的一组 segment 文件
	hintFile         *wal.WAL // hint 文件用于存储键和位置，以实现快速启动
	index            index.Indexer
	options          Options
	fileLock         *flock.Flock
	mu               sync.RWMutex
	closed           bool
	mergeRunning     uint32 // 表示数据库是否正在合并
	batchPool        sync.Pool
	recordPool       sync.Pool
	encodeHeader     []byte
	watchCh          chan *Event // 用户消费事件的通道
	watcher          *Watcher
	expiredCursorKey []byte     // DeleteExpiredKeys 执行的位置
	cronScheduler    *cron.Cron // 自动合并任务的 cron 调度器
}

// Stat 代表数据库的统计信息
type Stat struct {
	// 键的总数
	KeysNum int
	// 数据库目录的总磁盘大小
	DiskSize int64
}

// 检查选项是否有效
func checkOptions(options Options) error {
	if options.DirPath == "" {
		return ErrDirPathIsEmpty
	}
	if options.SegmentSize <= 0 {
		return ErrSegmentSizeTooSmall
	}
	return nil
}

// Open 使用指定的选项打开数据库
// 如果数据库目录不存在，将自动创建
//
// 多个进程不能同时使用同一个数据库目录，否则将返回 ErrDatabaseIsUsing
//
// 它将打开数据库目录中的 wal 文件并从其中加载索引
// 返回 DB 实例，如果有错误则返回错误
func Open(options Options) (*DB, error) {
	// 检查选项
	if err := checkOptions(options); err != nil {
		return nil, err
	}

	// 如果不存在则创建数据目录
	if _, err := os.Stat(options.DirPath); err != nil {
		if err := os.MkdirAll(options.DirPath, os.ModePerm); err != nil {
			return nil, err
		}
	}

	// 创建文件锁，防止多个进程使用同一个数据库目录
	fileLock := flock.New(filepath.Join(options.DirPath, fileLockName))
	hold, err := fileLock.TryLock()
	if err != nil {
		return nil, err
	}
	if !hold {
		return nil, ErrDatabaseIsUsing
	}

	// 如果存在则加载合并文件
	if err = loadMergeFiles(options.DirPath); err != nil {
		return nil, err
	}

	// 初始化 DB 实例
	db := &DB{
		index:        index.NewIndexer(),
		options:      options,
		fileLock:     fileLock,
		batchPool:    sync.Pool{New: newBatch},
		recordPool:   sync.Pool{New: newRecord},
		encodeHeader: make([]byte, maxLogRecordHeaderSize),
	}

	// 打开数据文件
	if db.dataFiles, err = db.openWalFiles(); err != nil {
		return nil, err
	}

	// 加载索引
	if err = db.loadIndex(); err != nil {
		return nil, err
	}

	// 启用 watch 功能
	if options.WatchQueueSize > 0 {
		db.watchCh = make(chan *Event, 100)
		db.watcher = NewWatcher(options.WatchQueueSize)
		// 运行一个 goroutine 同步事件信息
		go db.watcher.sendEvent(db.watchCh)
	}

	// 启用自动合并任务
	if len(options.AutoMergeCronExpr) > 0 {
		db.cronScheduler = cron.New(
			cron.WithParser(
				cron.NewParser(cron.SecondOptional | cron.Minute | cron.Hour |
					cron.Dom | cron.Month | cron.Dow | cron.Descriptor),
			),
		)
		_, err = db.cronScheduler.AddFunc(options.AutoMergeCronExpr, func() {
			// 我们可能需要对不同错误进行不同处理，
			// 但后台任务不能忽略其错误。
			// 合并完成后，我们应该关闭并重新打开数据库。
			_ = db.Merge(true)
		})
		if err != nil {
			return nil, err
		}
		db.cronScheduler.Start()
	}

	return db, nil
}

// openWalFiles 从 WAL 打开数据文件
func (db *DB) openWalFiles() (*wal.WAL, error) {
	// 从 WAL 打开数据文件
	walFiles, err := wal.Open(wal.Options{
		DirPath:        db.options.DirPath,
		SegmentSize:    db.options.SegmentSize,
		SegmentFileExt: dataFileNameSuffix,
		Sync:           db.options.Sync,
		BytesPerSync:   db.options.BytesPerSync,
	})
	if err != nil {
		return nil, err
	}
	return walFiles, nil
}

// loadIndex 从 hint 文件和 WAL 加载索引
func (db *DB) loadIndex() error {
	// 从 hint 文件加载索引
	if err := db.loadIndexFromHintFile(); err != nil {
		return err
	}
	// 从数据文件加载索引
	if err := db.loadIndexFromWAL(); err != nil {
		return err
	}
	return nil
}

// Close 关闭数据库，关闭所有数据文件并释放文件锁
// 设置 closed 标志为 true
// 关闭后 DB 实例不能再使用
func (db *DB) Close() error {
	db.mu.Lock()
	defer db.mu.Unlock()

	if err := db.closeFiles(); err != nil {
		return err
	}

	// 释放文件锁
	if err := db.fileLock.Unlock(); err != nil {
		return err
	}

	// 关闭 watch 通道
	if db.options.WatchQueueSize > 0 {
		close(db.watchCh)
	}

	// 关闭自动合并 cron 调度器
	if db.cronScheduler != nil {
		db.cronScheduler.Stop()
	}

	db.closed = true
	return nil
}

// closeFiles 关闭所有数据文件和 hint 文件
func (db *DB) closeFiles() error {
	// 关闭 wal
	if err := db.dataFiles.Close(); err != nil {
		return err
	}
	// 关闭 hint 文件
	if db.hintFile != nil {
		if err := db.hintFile.Close(); err != nil {
			return err
		}
	}
	return nil
}

// Sync 将所有数据同步到磁盘
// 这会调用底层 WAL 的 Sync 方法，确保所有写入的数据都持久化到磁盘
func (db *DB) Sync() error {
	db.mu.RLock()
	defer db.mu.RUnlock()

	if db.closed {
		return ErrDBClosed
	}

	return db.dataFiles.Sync()
}

// Persist 移除键的 TTL
func (db *DB) Persist(key []byte) error {
	batch := db.batchPool.Get().(*Batch)
	defer func() {
		batch.reset()
		db.batchPool.Put(batch)
	}()
	batch.init(false, false, db)
	if err := batch.Persist(key); err != nil {
		_ = batch.Rollback()
		return err
	}
	return batch.Commit()
}

// Put 将键值对写入数据库
// 实际上，它会打开一个新的批处理并提交它
// 可以认为批处理只包含一个 Put 操作
func (db *DB) Put(key, value []byte) error {
	batch := db.batchPool.Get().(*Batch)
	defer func() {
		batch.reset()
		db.batchPool.Put(batch)
	}()
	// 这是一个单次 put 操作，我们可以将 Sync 设置为 false
	// 因为数据将被写入 WAL，并且 WAL 文件将根据 DB 选项同步到磁盘
	batch.init(false, false, db)
	if err := batch.Put(key, value); err != nil {
		_ = batch.Rollback()
		return err
	}
	return batch.Commit()
}

// PutWithTTL 将键值对（带 TTL）写入数据库
// 实际上，它会打开一个新的批处理并提交它
// 可以认为批处理只包含一个 PutWithTTL 操作
func (db *DB) PutWithTTL(key, value []byte, ttl time.Duration) error {
	batch := db.batchPool.Get().(*Batch)
	defer func() {
		batch.reset()
		db.batchPool.Put(batch)
	}()
	// 这是一个单次 put 操作，我们可以将 Sync 设置为 false
	// 因为数据将被写入 WAL，并且 WAL 文件将根据 DB 选项同步到磁盘
	batch.init(false, false, db)
	if err := batch.PutWithTTL(key, value, ttl); err != nil {
		_ = batch.Rollback()
		return err
	}
	return batch.Commit()
}

// Get 从数据库获取指定键的值
// 实际上，它会打开一个新的批处理并提交它
// 可以认为批处理只包含一个 Get 操作
func (db *DB) Get(key []byte) ([]byte, error) {
	batch := db.batchPool.Get().(*Batch)
	batch.init(true, false, db)
	defer func() {
		_ = batch.Commit()
		batch.reset()
		db.batchPool.Put(batch)
	}()
	return batch.Get(key)
}

// Delete 从数据库删除指定键
// 实际上，它会打开一个新的批处理并提交它
// 您可以认为批处理只包含一个 Delete 操作
func (db *DB) Delete(key []byte) error {
	batch := db.batchPool.Get().(*Batch)
	defer func() {
		batch.reset()
		db.batchPool.Put(batch)
	}()
	batch.init(false, false, db)
	if err := batch.Delete(key); err != nil {
		_ = batch.Rollback()
		return err
	}
	return batch.Commit()
}

// Exist 检查指定键是否存在于数据库中
// 实际上，它会打开一个新的批处理并提交它
// 可以认为批处理只包含一个 Exist 操作
func (db *DB) Exist(key []byte) (bool, error) {
	batch := db.batchPool.Get().(*Batch)
	batch.init(true, false, db)
	defer func() {
		_ = batch.Commit()
		batch.reset()
		db.batchPool.Put(batch)
	}()
	return batch.Exist(key)
}

// Batch 返回具有指定选项的新批处理
// 批处理可用于原子地执行多个操作
func (db *DB) Batch(options BatchOptions) *Batch {
	batch := db.batchPool.Get().(*Batch)
	batch.init(options.ReadOnly, options.Sync, db)
	return batch
}

// GetMulti 在单个只读批处理中返回多个键的值
// 缺失或过期的键将从结果映射中省略
func (db *DB) GetMulti(keys [][]byte) (map[string][]byte, error) {
	batch := db.batchPool.Get().(*Batch)
	batch.init(true, false, db)
	defer func() {
		_ = batch.Commit()
		batch.reset()
		db.batchPool.Put(batch)
	}()
	result := make(map[string][]byte, len(keys))
	for _, key := range keys {
		val, err := batch.Get(key)
		if err == ErrKeyNotFound {
			continue
		}
		if err != nil {
			return nil, err
		}
		result[string(key)] = val
	}
	return result, nil
}

// PutMulti 在单个批处理中原子地写入多个键值对
func (db *DB) PutMulti(kvs map[string][]byte) error {
	batch := db.batchPool.Get().(*Batch)
	defer func() {
		batch.reset()
		db.batchPool.Put(batch)
	}()
	batch.init(false, false, db)
	for k, v := range kvs {
		if err := batch.Put([]byte(k), v); err != nil {
			_ = batch.Rollback()
			return err
		}
	}
	return batch.Commit()
}

// Watch 返回可用于接收数据库事件的通道
// 当数据库关闭时，通道将被关闭
// 如果禁用 watch，将返回 ErrWatchDisabled
func (db *DB) Watch() (<-chan *Event, error) {
	if db.options.WatchQueueSize <= 0 {
		return nil, ErrWatchDisabled
	}
	return db.watchCh, nil
}

// Ascend 以升序对数据库中的每个键/值对调用 handleFn
func (db *DB) Ascend(handleFn func(k, v []byte) (bool, error)) {
	db.mu.RLock()
	defer db.mu.RUnlock()

	db.index.Ascend(func(key []byte, pos *wal.ChunkPosition) (bool, error) {
		chunk, err := db.dataFiles.Read(pos)
		if err != nil {
			return false, err
		}
		record := decodeLogRecord(chunk)
		if record.Type == LogRecordDeleted || record.IsExpired(time.Now().UnixNano()) {
			return true, nil
		}
		cont, err := handleFn(record.Key, record.Value)
		if err != nil || !cont {
			return false, err
		}
		return true, nil
	})
}

// AscendRange 以升序对数据库中 [startKey, endKey] 范围内的每个键/值对调用 handleFn
func (db *DB) AscendRange(startKey, endKey []byte, handleFn func(k, v []byte) (bool, error)) {
	db.mu.RLock()
	defer db.mu.RUnlock()

	db.index.AscendRange(startKey, endKey, func(key []byte, pos *wal.ChunkPosition) (bool, error) {
		chunk, err := db.dataFiles.Read(pos)
		if err != nil {
			return false, err
		}
		record := decodeLogRecord(chunk)
		if record.Type == LogRecordDeleted || record.IsExpired(time.Now().UnixNano()) {
			return true, nil
		}
		cont, err := handleFn(record.Key, record.Value)
		if err != nil || !cont {
			return false, err
		}
		return true, nil
	})
}

// AscendGreaterOrEqual 以升序对数据库中的每个键/值对调用 handleFn，从 key >= 给定键开始
func (db *DB) AscendGreaterOrEqual(key []byte, handleFn func(k, v []byte) (bool, error)) {
	db.mu.RLock()
	defer db.mu.RUnlock()

	db.index.AscendGreaterOrEqual(key, func(key []byte, pos *wal.ChunkPosition) (bool, error) {
		chunk, err := db.dataFiles.Read(pos)
		if err != nil {
			return false, err
		}
		record := decodeLogRecord(chunk)
		if record.Type == LogRecordDeleted || record.IsExpired(time.Now().UnixNano()) {
			return true, nil
		}
		cont, err := handleFn(record.Key, record.Value)
		if err != nil || !cont {
			return false, err
		}
		return true, nil
	})
}

// Descend 以降序对数据库中的每个键/值对调用 handleFn
func (db *DB) Descend(handleFn func(k, v []byte) (bool, error)) {
	db.mu.RLock()
	defer db.mu.RUnlock()

	db.index.Descend(func(key []byte, pos *wal.ChunkPosition) (bool, error) {
		chunk, err := db.dataFiles.Read(pos)
		if err != nil {
			return false, err
		}
		record := decodeLogRecord(chunk)
		if record.Type == LogRecordDeleted || record.IsExpired(time.Now().UnixNano()) {
			return true, nil
		}
		cont, err := handleFn(record.Key, record.Value)
		if err != nil || !cont {
			return false, err
		}
		return true, nil
	})
}

// DescendRange 以降序对数据库中 [startKey, endKey] 范围内的每个键/值对调用 handleFn
func (db *DB) DescendRange(startKey, endKey []byte, handleFn func(k, v []byte) (bool, error)) {
	db.mu.RLock()
	defer db.mu.RUnlock()

	db.index.DescendRange(startKey, endKey, func(key []byte, pos *wal.ChunkPosition) (bool, error) {
		chunk, err := db.dataFiles.Read(pos)
		if err != nil {
			return false, err
		}
		record := decodeLogRecord(chunk)
		if record.Type == LogRecordDeleted || record.IsExpired(time.Now().UnixNano()) {
			return true, nil
		}
		cont, err := handleFn(record.Key, record.Value)
		if err != nil || !cont {
			return false, err
		}
		return true, nil
	})
}

// DescendLessOrEqual 以降序对数据库中的每个键/值对调用 handleFn，从 key <= 给定键开始
func (db *DB) DescendLessOrEqual(key []byte, handleFn func(k, v []byte) (bool, error)) {
	db.mu.RLock()
	defer db.mu.RUnlock()

	db.index.DescendLessOrEqual(key, func(key []byte, pos *wal.ChunkPosition) (bool, error) {
		chunk, err := db.dataFiles.Read(pos)
		if err != nil {
			return false, err
		}
		record := decodeLogRecord(chunk)
		if record.Type == LogRecordDeleted || record.IsExpired(time.Now().UnixNano()) {
			return true, nil
		}
		cont, err := handleFn(record.Key, record.Value)
		if err != nil || !cont {
			return false, err
		}
		return true, nil
	})
}

// AscendKeys 以升序对数据库中的每个键调用 handleFn
// filterExpired 参数控制是否过滤过期键（true 表示过滤过期键）
func (db *DB) AscendKeys(prefix []byte, filterExpired bool, handleFn func(k []byte) (bool, error)) {
	db.mu.RLock()
	defer db.mu.RUnlock()

	now := time.Now().UnixNano()
	db.index.Ascend(func(key []byte, pos *wal.ChunkPosition) (bool, error) {
		if len(prefix) > 0 && !bytes.HasPrefix(key, prefix) {
			return true, nil
		}
		// 如果需要过滤过期键，检查键是否过期
		if filterExpired {
			chunk, err := db.dataFiles.Read(pos)
			if err != nil {
				return false, err
			}
			record := decodeLogRecord(chunk)
			if record.Type == LogRecordDeleted || record.IsExpired(now) {
				return true, nil
			}
		}
		cont, err := handleFn(key)
		if err != nil || !cont {
			return false, err
		}
		return true, nil
	})
}

// AscendKeysRange 以升序对数据库中指定范围内的每个键调用 handleFn
// 如果提供了 pattern，则只处理匹配正则表达式的键
// reverse 参数控制是否过滤过期键（true 表示过滤过期键）
func (db *DB) AscendKeysRange(startKey, endKey, pattern []byte, filterExpired bool, handleFn func(k []byte) (bool, error)) error {
	db.mu.RLock()
	defer db.mu.RUnlock()

	var matcher func([]byte) bool
	if len(pattern) > 0 {
		re, err := regexp.Compile(string(pattern))
		if err != nil {
			return err
		}
		matcher = func(key []byte) bool {
			return re.Match(key)
		}
	}

	now := time.Now().UnixNano()
	db.index.AscendRange(startKey, endKey, func(key []byte, pos *wal.ChunkPosition) (bool, error) {
		if matcher != nil && !matcher(key) {
			return true, nil
		}
		// 如果需要过滤过期键，检查键是否过期
		if filterExpired {
			chunk, err := db.dataFiles.Read(pos)
			if err != nil {
				return false, err
			}
			record := decodeLogRecord(chunk)
			if record.Type == LogRecordDeleted || record.IsExpired(now) {
				return true, nil
			}
		}
		cont, err := handleFn(key)
		if err != nil || !cont {
			return false, err
		}
		return true, nil
	})
	return nil
}

// DescendKeysRange 以降序对数据库中指定范围内的每个键调用 handleFn
// 如果提供了 pattern，则只处理匹配正则表达式的键
// reverse 参数控制是否过滤过期键（true 表示过滤过期键）
func (db *DB) DescendKeysRange(startKey, endKey, pattern []byte, filterExpired bool, handleFn func(k []byte) (bool, error)) error {
	db.mu.RLock()
	defer db.mu.RUnlock()

	var matcher func([]byte) bool
	if len(pattern) > 0 {
		re, err := regexp.Compile(string(pattern))
		if err != nil {
			return err
		}
		matcher = func(key []byte) bool {
			return re.Match(key)
		}
	}

	now := time.Now().UnixNano()
	db.index.DescendRange(startKey, endKey, func(key []byte, pos *wal.ChunkPosition) (bool, error) {
		if matcher != nil && !matcher(key) {
			return true, nil
		}
		// 如果需要过滤过期键，检查键是否过期
		if filterExpired {
			chunk, err := db.dataFiles.Read(pos)
			if err != nil {
				return false, err
			}
			record := decodeLogRecord(chunk)
			if record.Type == LogRecordDeleted || record.IsExpired(now) {
				return true, nil
			}
		}
		cont, err := handleFn(key)
		if err != nil || !cont {
			return false, err
		}
		return true, nil
	})
	return nil
}

// DescendKeys 以降序对数据库中的每个键调用 handleFn
// filterExpired 参数控制是否过滤过期键（true 表示过滤过期键）
func (db *DB) DescendKeys(prefix []byte, filterExpired bool, handleFn func(k []byte) (bool, error)) {
	db.mu.RLock()
	defer db.mu.RUnlock()

	now := time.Now().UnixNano()
	db.index.Descend(func(key []byte, pos *wal.ChunkPosition) (bool, error) {
		if len(prefix) > 0 && !bytes.HasPrefix(key, prefix) {
			return true, nil
		}
		// 如果需要过滤过期键，检查键是否过期
		if filterExpired {
			chunk, err := db.dataFiles.Read(pos)
			if err != nil {
				return false, err
			}
			record := decodeLogRecord(chunk)
			if record.Type == LogRecordDeleted || record.IsExpired(now) {
				return true, nil
			}
		}
		cont, err := handleFn(key)
		if err != nil || !cont {
			return false, err
		}
		return true, nil
	})
}

// Stat 返回数据库的统计信息
func (db *DB) Stat() Stat {
	db.mu.RLock()
	defer db.mu.RUnlock()

	stat := Stat{
		KeysNum: db.index.Size(),
	}

	_ = filepath.Walk(db.options.DirPath, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if !info.IsDir() {
			stat.DiskSize += info.Size()
		}
		return nil
	})

	return stat
}

// TTL 返回键的剩余生存时间
// 如果键不存在，返回 ErrKeyNotFound
// 如果键存在但没有关联的过期时间，返回 -1
func (db *DB) TTL(key []byte) (time.Duration, error) {
	batch := db.batchPool.Get().(*Batch)
	batch.init(true, false, db)
	defer func() {
		_ = batch.Commit()
		batch.reset()
		db.batchPool.Put(batch)
	}()
	return batch.TTL(key)
}

// Expire 设置键的过期时间
// 如果键不存在，返回 ErrKeyNotFound
func (db *DB) Expire(key []byte, ttl time.Duration) error {
	batch := db.batchPool.Get().(*Batch)
	defer func() {
		batch.reset()
		db.batchPool.Put(batch)
	}()
	batch.init(false, false, db)
	if err := batch.Expire(key, ttl); err != nil {
		_ = batch.Rollback()
		return err
	}
	return batch.Commit()
}

// DeleteExpiredKeys 以升序扫描整个索引以删除过期键
// 这是一个耗时操作，因此需要指定超时时间
// 以防止数据库长时间不可用
func (db *DB) DeleteExpiredKeys(timeout time.Duration) error {
	// 设置超时
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	done := make(chan struct{}, 1)

	var innerErr error
	now := time.Now().UnixNano()
	go func(ctx context.Context) {
		db.mu.Lock()
		defer db.mu.Unlock()
		for {
			// 从 db.index 中选择 100 个键
			type keyPos struct {
				key []byte
				pos *wal.ChunkPosition
			}
			positions := make([]keyPos, 0, 100)
			db.index.AscendGreaterOrEqual(db.expiredCursorKey, func(k []byte, pos *wal.ChunkPosition) (bool, error) {
				positions = append(positions, keyPos{key: k, pos: pos})
				if len(positions) >= 100 {
					return false, nil
				}
				return true, nil
			})

			if len(positions) == 0 {
				db.expiredCursorKey = nil
				done <- struct{}{}
				break
			}

			// 更新游标
			db.expiredCursorKey = positions[len(positions)-1].key

			// 删除过期键
			for _, kp := range positions {
				chunk, err := db.dataFiles.Read(kp.pos)
				if err != nil {
					innerErr = err
					done <- struct{}{}
					return
				}
				record := decodeLogRecord(chunk)
				if record.IsExpired(now) {
					db.index.Delete(kp.key)
				}
			}
		}
	}(ctx)

	select {
	case <-done:
		return innerErr
	case <-ctx.Done():
		return ctx.Err()
	}
}

// loadIndexFromWAL 从 WAL 加载索引
// 它将遍历所有 WAL 文件并从中读取数据以重建索引
func (db *DB) loadIndexFromWAL() error {
	mergeFinSegmentId, err := getMergeFinSegmentId(db.options.DirPath)
	if err != nil {
		return err
	}
	indexRecords := make(map[uint64][]*IndexRecord)
	now := time.Now().UnixNano()
	// 获取 WAL 的 reader
	reader := db.dataFiles.NewReader()
	db.dataFiles.SetIsStartupTraversal(true)
	for {
		// 如果当前 segment id 小于等于 mergeFinSegmentId，
		// 我们可以跳过这个 segment，因为它已经被合并，
		// 我们可以直接从 hint 文件加载索引
		if reader.CurrentSegmentId() <= mergeFinSegmentId {
			reader.SkipCurrentSegment()
			continue
		}

		chunk, position, err := reader.Next()
		if err != nil {
			if err == io.EOF {
				break
			}
			return err
		}
		// 解码并获取日志记录
		record := decodeLogRecord(chunk)

		// 如果我们到达了批处理的末尾，
		// 那么该批处理中的所有记录都准备好被索引
		if record.Type == LogRecordBatchFinished {
			batchId, err := snowflake.ParseBytes(record.Key)
			if err != nil {
				return err
			}
			for _, idxRecord := range indexRecords[uint64(batchId)] {
				if idxRecord.recordType == LogRecordNormal {
					db.index.Put(idxRecord.key, idxRecord.position)
				}
				if idxRecord.recordType == LogRecordDeleted {
					db.index.Delete(idxRecord.key)
				}
			}
			// 索引后根据 batchId 删除 indexRecords
			delete(indexRecords, uint64(batchId))
		} else if record.Type == LogRecordNormal && record.BatchId == mergeFinishedBatchID {
			// 如果记录是正常记录且 batch id 为 0，
			// 这意味着该记录参与了合并操作。
			// 因此直接将记录放入索引
			db.index.Put(record.Key, position)
		} else {
			// 过期记录不应被索引
			if record.IsExpired(now) {
				db.index.Delete(record.Key)
				continue
			}
			// 将记录放入临时 indexRecords
			indexRecords[record.BatchId] = append(indexRecords[record.BatchId],
				&IndexRecord{
					key:        record.Key,
					recordType: record.Type,
					position:   position,
				})
		}
	}
	db.dataFiles.SetIsStartupTraversal(false)
	return nil
}
