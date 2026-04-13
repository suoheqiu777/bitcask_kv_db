package index

import "github.com/rosedblabs/wal"

// Indexer 是索引键和位置的接口
// 用于存储键和数据在 WAL 中的位置
// 数据库打开时会重建索引
// 您可以通过实现此接口来实现自己的索引器
type Indexer interface {
	// Put 将键和位置放入索引
	Put(key []byte, position *wal.ChunkPosition) *wal.ChunkPosition

	// Get 获取键在索引中的位置
	Get(key []byte) *wal.ChunkPosition

	// Delete 删除键的索引
	Delete(key []byte) (*wal.ChunkPosition, bool)

	// Size 表示索引中键的数量
	Size() int

	// Ascend 以升序迭代项目，为每个项目调用处理函数
	// 如果处理函数返回 false，则迭代停止
	Ascend(handleFn func(key []byte, position *wal.ChunkPosition) (bool, error))

	// AscendRange 在 [startKey, endKey] 范围内以升序迭代，调用 handleFn
	// 如果 handleFn 返回 false 则停止
	AscendRange(startKey, endKey []byte, handleFn func(key []byte, position *wal.ChunkPosition) (bool, error))

	// AscendGreaterOrEqual 以升序迭代，从 key >= 给定键开始
	// 调用 handleFn。如果 handleFn 返回 false 则停止
	AscendGreaterOrEqual(key []byte, handleFn func(key []byte, position *wal.ChunkPosition) (bool, error))

	// Descend 以降序迭代项目，为每个项目调用处理函数
	// 如果处理函数返回 false，则迭代停止
	Descend(handleFn func(key []byte, pos *wal.ChunkPosition) (bool, error))

	// DescendRange 在 [startKey, endKey] 范围内以降序迭代，调用 handleFn
	// 如果 handleFn 返回 false 则停止
	DescendRange(startKey, endKey []byte, handleFn func(key []byte, position *wal.ChunkPosition) (bool, error))

	// DescendLessOrEqual 以降序迭代，从 key <= 给定键开始
	// 调用 handleFn。如果 handleFn 返回 false 则停止
	DescendLessOrEqual(key []byte, handleFn func(key []byte, position *wal.ChunkPosition) (bool, error))

	// IndexIterator 返回索引迭代器
	Iterator(reverse bool) IndexIterator
}

type IndexerType = byte

const (
	BTree IndexerType = iota
)

// 根据实现更改索引类型
var indexType = BTree

func NewIndexer() Indexer {
	switch indexType {
	case BTree:
		return newBTree()
	default:
		panic("unexpected index type")
	}
}

// IndexIterator 表示通用索引迭代器接口
type IndexIterator interface {
	// Rewind 将迭代器重置到其初始位置
	Rewind()

	// Seek 将光标定位到具有指定键的元素
	Seek(key []byte)

	// Next 将光标移动到下一个元素
	Next()

	// Valid 检查迭代器是否仍可用于读取
	Valid() bool

	// Key 返回当前元素的键
	Key() []byte

	// Value 返回当前元素的值（chunk 位置）
	Value() *wal.ChunkPosition

	// Close 释放与迭代器关联的资源
	Close()
}
