package rosedb

import (
	"bytes"
	"log"
	"time"

	"github.com/suoheqiu777/bitcask_kv_db/v2/index"
)

// Item 表示数据库中的键值对
type Item struct {
	Key   []byte
	Value []byte
}

// Iterator 表示数据库级别的迭代器
// 提供遍历数据库中键值对的方法
// 它包装了索引迭代器，并添加了从数据库检索实际值的功能
type Iterator struct {
	indexIter index.IndexIterator // 用于遍历键的索引迭代器
	db        *DB                 // 用于检索值的数据库实例
	options   IteratorOptions     // 用户定义的配置选项
	lastError error               // 存储迭代期间遇到的最后一个错误
}

// NewIterator 使用指定的选项初始化并返回一个新的数据库迭代器
// 迭代器将自动定位到第一个有效条目
func (db *DB) NewIterator(opts IteratorOptions) *Iterator {
	indexIter := db.index.Iterator(opts.Reverse)
	iterator := &Iterator{
		db:        db,
		indexIter: indexIter,
		options:   opts,
	}
	_ = iterator.skipToNext()
	return iterator
}

// Rewind 根据迭代顺序将迭代器定位到其初始状态
// 定位后自动跳过任何无效或过期的条目
func (it *Iterator) Rewind() {
	if it.db == nil || it.indexIter == nil {
		return
	}
	it.indexIter.Rewind()
}

// Seek 将迭代器定位到数据库中的特定键
// 定位后自动跳过任何无效或过期的条目
func (it *Iterator) Seek(key []byte) {
	if it.db == nil || it.indexIter == nil {
		return
	}
	it.indexIter.Seek(key)
}

// Next 将迭代器推进到数据库中的下一个有效条目
func (it *Iterator) Next() {
	if it.db == nil || it.indexIter == nil {
		return
	}
	it.indexIter.Next()
	_ = it.skipToNext()
}

// Valid 检查迭代器当前是否定位在有效条目上
func (it *Iterator) Valid() bool {
	if it.db == nil || it.indexIter == nil {
		return false
	}
	return it.indexIter.Valid()
}

// Item 以 Item 的形式检索当前键值对
func (it *Iterator) Item() *Item {
	if it.db == nil || it.indexIter == nil || !it.Valid() {
		return nil
	}

	record := it.skipToNext()
	if record == nil {
		return nil
	}
	return &Item{
		Key:   record.Key,
		Value: record.Value,
	}
}

// Close 释放与迭代器关联的所有资源
func (it *Iterator) Close() {
	if it.db == nil || it.indexIter == nil {
		return
	}

	it.indexIter.Close()
	it.indexIter = nil
	it.db = nil
}

// Err 返回迭代期间遇到的最后一个错误
func (it *Iterator) Err() error {
	return it.lastError
}

// skipToNext 将迭代器推进到满足所有条件的下一个有效条目：
// - 如果指定了前缀，则匹配前缀过滤器
// - 未过期
// - 未标记为删除
// 返回有效条目的 LogRecord 或在找不到有效条目时返回错误
func (it *Iterator) skipToNext() *LogRecord {
	prefixLen := len(it.options.Prefix)

	for it.indexIter.Valid() {
		key := it.indexIter.Key()
		// 如果指定了前缀，检查前缀条件
		if prefixLen > 0 {
			if prefixLen > len(key) || !bytes.Equal(it.options.Prefix, key[:prefixLen]) {
				it.indexIter.Next()
				continue
			}
		}

		position := it.indexIter.Value()
		if position == nil {
			it.indexIter.Next()
			continue
		}

		// 从数据文件读取记录
		chunk, err := it.db.dataFiles.Read(position)
		if err != nil {
			it.lastError = err
			if !it.options.ContinueOnError {
				it.Close()
				return nil
			}
			log.Printf("Error reading data file at key %q: %v", key, err)
			it.indexIter.Next()
			continue
		}

		// 如果记录已删除或过期则跳过
		record := decodeLogRecord(chunk)
		now := time.Now().UnixNano()
		if record.Type == LogRecordDeleted || record.IsExpired(now) {
			it.indexIter.Next()
			continue
		}

		return record
	}
	return nil
}
