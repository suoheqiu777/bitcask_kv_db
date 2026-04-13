package rosedb

import (
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sync/atomic"
	"time"

	"github.com/rosedblabs/wal"
	"github.com/suoheqiu777/bitcask_kv_db/v2/index"
	"github.com/valyala/bytebufferpool"
)

const (
	mergeDirSuffixName   = "-merge"
	mergeFinishedBatchID = 0
)

// Merge 合并数据库中的所有数据文件
// 它将遍历所有数据文件，找到有效数据
// 并将数据重写到新的数据文件中
//
// 当数据库较大时，合并操作可能非常耗时
// 因此建议在数据库空闲时执行此操作
//
// 如果 reopenAfterDone 为 true，原始文件将被合并文件替换
// 合并完成后将重建 db 的索引
func (db *DB) Merge(reopenAfterDone bool) error {
	if err := db.doMerge(); err != nil {
		return err
	}
	if !reopenAfterDone {
		return nil
	}

	db.mu.Lock()
	defer db.mu.Unlock()

	// 关闭当前文件
	_ = db.closeFiles()

	// 替换原始文件
	err := loadMergeFiles(db.options.DirPath)
	if err != nil {
		return err
	}

	// 打开数据文件
	if db.dataFiles, err = db.openWalFiles(); err != nil {
		return err
	}

	// 首先丢弃旧索引
	db.index = index.NewIndexer()
	// 重建索引
	if err = db.loadIndex(); err != nil {
		return err
	}

	return nil
}

func (db *DB) doMerge() error { // 生成新数据
	db.mu.Lock()
	// 检查数据库是否已关闭
	if db.closed {
		db.mu.Unlock()
		return ErrDBClosed
	}
	// 检查数据文件是否为空
	if db.dataFiles.IsEmpty() {
		db.mu.Unlock()
		return nil
	}
	// 检查合并操作是否正在运行
	if atomic.LoadUint32(&db.mergeRunning) == 1 {
		db.mu.Unlock()
		return ErrMergeRunning
	}
	// 将 mergeRunning 标志设置为 true
	atomic.StoreUint32(&db.mergeRunning, 1)
	// 合并操作完成时将 mergeRunning 标志设置为 false
	defer atomic.StoreUint32(&db.mergeRunning, 0)

	prevActiveSegId := db.dataFiles.ActiveSegmentID()
	// 旋转预写日志，创建新的活动 segment 文件
	// 因此所有较旧的 segment 文件都将被合并
	if err := db.dataFiles.OpenNewActiveSegment(); err != nil {
		db.mu.Unlock()
		return err
	}

	// 我们可以在这里释放互斥锁，因为预写日志文件已经旋转
	// 新的活动 segment 文件将用于后续写入
	// 我们的合并操作只会从较旧的 segment 文件中读取
	db.mu.Unlock()

	// 打开一个合并数据库，将数据写入新数据文件
	// 如果存在则删除合并目录并创建一个新的
	mergeDB, err := db.openMergeDB()
	if err != nil {
		return err
	}
	defer func() {
		_ = mergeDB.Close()
	}()

	buf := bytebufferpool.Get()
	now := time.Now().UnixNano()
	defer bytebufferpool.Put(buf)

	// 遍历所有数据文件，并将有效数据写入新数据文件
	reader := db.dataFiles.NewReaderWithMax(prevActiveSegId)
	for {
		buf.Reset()
		chunk, position, err := reader.Next()
		if err != nil {
			if err == io.EOF {
				break
			}
			return err
		}
		record := decodeLogRecord(chunk)
		// 仅处理普通日志记录，LogRecordDeleted 和 LogRecordBatchFinished
		// 将被忽略，因为它们不是有效数据
		if record.Type == LogRecordNormal && (record.Expire == 0 || record.Expire > now) {
			db.mu.RLock()
			indexPos := db.index.Get(record.Key)
			db.mu.RUnlock()
			if indexPos != nil && positionEquals(indexPos, position) {
				// 清除记录的 batch id
				// 合并后的所有数据都是有效数据，因此 batch id 应为 0
				record.BatchId = mergeFinishedBatchID
				// 由于 mergeDB 永远不会用于任何读写操作
				// 因此不需要更新索引
				newPosition, err := mergeDB.dataFiles.Write(encodeLogRecord(record, mergeDB.encodeHeader, buf))
				if err != nil {
					return err
				}
				// 现在我们应该将新位置写入预写日志
				// 这就是 bitcask 论文中所谓的 HINT FILE（提示文件）
				// HINT FILE 将在数据库重启时用于快速重建索引
				_, err = mergeDB.hintFile.Write(encodeHintRecord(record.Key, newPosition))
				if err != nil {
					return err
				}
			}
		}
	}

	// 重写所有数据后，我们应该添加一个文件以指示合并操作已完成
	// 因此当数据库重启时，如果文件存在，我们可以知道合并已完成
	// 否则，我们将删除合并目录并再次执行合并操作
	mergeFinFile, err := mergeDB.openMergeFinishedFile()
	if err != nil {
		return err
	}
	_, err = mergeFinFile.Write(encodeMergeFinRecord(prevActiveSegId))
	if err != nil {
		return err
	}
	// 关闭合并完成文件
	if err := mergeFinFile.Close(); err != nil {
		return err
	}

	// 全部成功完成，返回 nil
	return nil
}

func (db *DB) openMergeDB() (*DB, error) {
	mergePath := mergeDirPath(db.options.DirPath)
	// 如果存在则删除合并目录
	if err := os.RemoveAll(mergePath); err != nil {
		return nil, err
	}
	options := db.options
	// 我们不需要使用原始的同步策略
	// 因为我们可以在合并操作完成后手动同步数据文件
	options.Sync, options.BytesPerSync = false, 0
	options.DirPath = mergePath
	mergeDB, err := Open(options)
	if err != nil {
		return nil, err
	}

	// 打开 hint 文件以写入数据的新位置
	hintFile, err := wal.Open(wal.Options{
		DirPath: options.DirPath,
		// 我们不需要旋转 hint 文件，只需将所有数据写入单个文件
		SegmentSize:    math.MaxInt64,
		SegmentFileExt: hintFileNameSuffix,
		Sync:           false,
		BytesPerSync:   0,
	})
	if err != nil {
		return nil, err
	}
	mergeDB.hintFile = hintFile
	return mergeDB, nil
}

func mergeDirPath(dirPath string) string {
	dir := filepath.Dir(filepath.Clean(dirPath))
	base := filepath.Base(dirPath)
	return filepath.Join(dir, base+mergeDirSuffixName)
}

func (db *DB) openMergeFinishedFile() (*wal.WAL, error) {
	return wal.Open(wal.Options{
		DirPath:        db.options.DirPath,
		SegmentSize:    GB,
		SegmentFileExt: mergeFinNameSuffix,
		Sync:           false,
		BytesPerSync:   0,
	})
}

func positionEquals(a, b *wal.ChunkPosition) bool {
	return a.SegmentId == b.SegmentId &&
		a.BlockNumber == b.BlockNumber &&
		a.ChunkOffset == b.ChunkOffset
}

// loadMergeFiles 加载所有合并文件，并将数据复制到原始数据目录
// 如果没有合并文件，或者合并操作未完成，它将返回 nil
func loadMergeFiles(dirPath string) error {
	// 检查是否存在合并目录
	mergeDirPath := mergeDirPath(dirPath)
	if _, err := os.Stat(mergeDirPath); err != nil {
		// 不存在，直接返回
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}

	// 最后删除合并目录
	defer func() {
		_ = os.RemoveAll(mergeDirPath)
	}()

	copyFile := func(suffix string, fileId uint32, force bool) {
		srcFile := wal.SegmentFileName(mergeDirPath, suffix, fileId)
		stat, err := os.Stat(srcFile)
		if os.IsNotExist(err) {
			return
		}
		if err != nil {
			panic(fmt.Sprintf("loadMergeFiles: failed to get src file stat %v", err))
		}
		if !force && stat.Size() == 0 {
			return
		}
		destFile := wal.SegmentFileName(dirPath, suffix, fileId)
		_ = os.Rename(srcFile, destFile)
	}

	// 获取合并完成的 segment id
	mergeFinSegmentId, err := getMergeFinSegmentId(mergeDirPath)
	if err != nil {
		return err
	}
	// 现在我们获取了合并完成的 segment id，因此所有 segment id 小于合并完成 segment id
	// 的文件都应该移动到原始数据目录，并且应该删除原始数据文件
	for fileId := uint32(1); fileId <= mergeFinSegmentId; fileId++ {
		destFile := wal.SegmentFileName(dirPath, dataFileNameSuffix, fileId)
		// 如果继续这里可能会有 bug，稍后检查。

		// 如果我们多次调用 Merge，某些 segment 文件可能会更早被删除，因此直接跳过
		// if _, err = os.Stat(destFile); os.IsNotExist(err) {
		// 	continue
		// } else if err != nil {
		// 	return err
		// }

		// 删除原始数据文件
		if _, err = os.Stat(destFile); err == nil {
			if err = os.Remove(destFile); err != nil {
				return err
			}
		}
		// 将合并数据文件移动到原始数据目录
		copyFile(dataFileNameSuffix, fileId, false)
	}

	// 将 MERGEFINISHED 和 HINT 文件复制到原始数据目录
	// 只有一个合并完成文件，因此文件 id 始终为 1
	// hint 文件也是如此
	copyFile(mergeFinNameSuffix, 1, true)
	copyFile(hintFileNameSuffix, 1, true)

	return nil
}

func getMergeFinSegmentId(mergePath string) (wal.SegmentID, error) {
	// 检查合并操作是否完成
	mergeFinFile, err := os.Open(wal.SegmentFileName(mergePath, mergeFinNameSuffix, 1))
	if err != nil {
		// 如果合并完成文件不存在，表示合并操作未完成
		// 因此我们应该删除合并目录并返回 nil
		return 0, nil
	}
	defer func() {
		_ = mergeFinFile.Close()
	}()

	// 仅需 4 个字节即可存储 segment id
	// 并且前 7 个字节是 chunk 头
	mergeFinBuf := make([]byte, 4)
	if _, err := mergeFinFile.ReadAt(mergeFinBuf, 7); err != nil {
		return 0, err
	}
	mergeFinSegmentId := binary.LittleEndian.Uint32(mergeFinBuf)
	return mergeFinSegmentId, nil
}

func (db *DB) loadIndexFromHintFile() error {
	hintFile, err := wal.Open(wal.Options{
		DirPath: db.options.DirPath,
		// 我们不需要旋转 hint 文件，只需将所有数据写入同一文件
		SegmentSize:    math.MaxInt64,
		SegmentFileExt: hintFileNameSuffix,
	})
	if err != nil {
		return err
	}
	defer func() {
		_ = hintFile.Close()
	}()

	// 从 hint 文件读取所有 hint 记录
	reader := hintFile.NewReader()
	hintFile.SetIsStartupTraversal(true)
	for {
		chunk, _, err := reader.Next()
		if err != nil {
			if err == io.EOF {
				break
			}
			return err
		}

		key, position := decodeHintRecord(chunk)
		// 所有 hint 记录都是有效的，因为它们是由合并操作生成的
		// 因此直接将它们放入索引中，无需检查
		db.index.Put(key, position)
	}
	hintFile.SetIsStartupTraversal(false)
	return nil
}
