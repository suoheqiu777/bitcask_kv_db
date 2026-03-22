# index.go / btree.go / iterator.go / watch.go 代码解析

---

# 1 index.go 的作用

index.go 定义了数据库内存索引的统一接口。

数据库索引存储：

```
key -> WAL position
```

而不是：

```
key -> value
```

value 永远存储在 WAL 中。

index 的作用：

```
快速定位 key 对应的数据位置
```

---

# 2 Indexer 接口

index.go 定义：

```
type Indexer interface
```

主要方法分为四类：

---

## 2.1 基本操作

```
Put(key, position)
Get(key)
Delete(key)
```

说明：

```
index 本质是 key -> position
```

---

## 2.2 索引大小

```
Size()
```

返回索引中 key 数量。

---

## 2.3 有序遍历

```
Ascend
AscendRange
AscendGreaterOrEqual
Descend
DescendRange
DescendLessOrEqual
```

说明：

index 支持：

```
有序遍历
范围查询
```

---

## 2.4 迭代器

```
Iterator(reverse bool)
```

返回：

```
IndexIterator
```

用于遍历索引。

---

# 3 IndexIterator 接口

IndexIterator 提供游标式访问。

方法：

```
Rewind()
Seek(key)
Next()
Valid()
Key()
Value()
Close()
```

其中：

```
Key() -> key
Value() -> WAL position
```

返回的不是 value。

---

# 4 index 的默认实现

当前 rosedb 只实现了一种 index：

```
BTree
```

定义：

```
const (
    BTree IndexerType = iota
)
```

创建索引：

```
NewIndexer()
```

返回：

```
MemoryBTree
```

---

# 5 btree.go 实现

btree.go 是 index 的真实实现。

基于：

```
github.com/google/btree
```

实现内存有序索引。

---

## 5.1 MemoryBTree 结构

```
type MemoryBTree struct {
    tree *btree.BTree
    lock *sync.RWMutex
}
```

说明：

```
btree + 读写锁
```

保证线程安全。

---

## 5.2 item 结构

```
type item struct {
    key []byte
    pos *wal.ChunkPosition
}
```

说明：

BTree 节点保存：

```
key
position
```

不保存 value。

---

## 5.3 Less() 方法

```
bytes.Compare(key1, key2)
```

说明：

BTree 按 key 字节序排序。

---

## 5.4 Put

```
ReplaceOrInsert
```

作用：

```
key 存在 -> 更新 position
key 不存在 -> 插入
```

---

## 5.5 Get

```
tree.Get(item)
```

返回：

```
*wal.ChunkPosition
```

---

## 5.6 Delete

```
tree.Delete(item)
```

从索引中删除 key。

---

# 6 iterator.go 的作用

iterator.go 的作用：

```
把 index iterator 升级为数据库 iterator
```

index iterator 返回：

```
key -> position
```

数据库 iterator 返回：

```
key -> value
```

实现方式：

```
index iterator
↓
根据 position 读取 WAL
↓
得到 value
```

---

# 7 Iterator 结构

```
type Iterator struct {
    db        *DB
    indexIter IndexIterator
    options   IteratorOptions
    lastError error
}
```

关键字段：

```
indexIter
```

来自：

```
db.index.Iterator()
```

---

# 8 创建 Iterator

函数：

```
NewIterator(opts)
```

流程：

```
1 获取 index iterator
2 创建数据库 iterator
3 调用 skipToNext()
```

---

# 9 skipToNext()

这是 iterator.go 最核心的函数。

逻辑：

```
循环：

    position := indexIter.Value()

    record := WAL.Read(position)

    if record deleted
        skip

    if record expired
        skip

    找到有效记录
```

作用：

```
过滤无效记录
```

---

# 10 为什么需要 skipToNext()

因为 index 中可能存在：

```
已删除记录
已过期记录
```

例如：

```
Put(a,1)
Delete(a)
```

WAL：

```
a=1
Delete(a)
```

iterator 不能返回：

```
Delete(a)
```

所以必须过滤。

---

# 11 Iterator.Next()

流程：

```
indexIter.Next()
↓
skipToNext()
```

作用：

```
移动到下一条有效记录
```

---

# 12 Iterator.Rewind()

流程：

```
indexIter.Rewind()
↓
skipToNext()
```

作用：

```
移动到第一条有效记录
```

---

# 13 Iterator.Seek()

流程：

```
indexIter.Seek(key)
↓
skipToNext()
```

作用：

```
定位到 >= key 的记录
```

---

# 14 Item()

返回数据库记录：

```
Item{
    Key
    Value
}
```

流程：

```
position := indexIter.Value()

chunk := db.dataFiles.Read(position)

record := decodeLogRecord(chunk)
```

---

# 15 iterator 遍历流程

完整流程：

```
index iterator
↓
获取 position
↓
WAL.Read(position)
↓
decode record
↓
过滤 deleted / expired
↓
返回 key,value
```

---

# 16 watch.go 的作用

watch 提供：

```
数据变化通知
```

不是数据库核心功能。

用于监听：

```
Put
Delete
```

---

# 17 WatchEvent

结构：

```
type WatchEvent struct {
    Action
    Key
    Value
    BatchId
}
```

Action 类型：

```
WatchActionPut
WatchActionDelete
```

---

# 18 Watcher 结构

```
type Watcher struct {
    queue eventQueue
    mu    sync.RWMutex
}
```

本质：

```
带锁的环形队列
```

---

# 19 putEvent()

逻辑：

```
queue.push(event)

如果队列满：

    frontTakeAStep()
```

说明：

```
丢弃最旧事件
```

---

# 20 getEvent()

从队列取事件。

如果为空：

```
返回 nil
```

---

# 21 sendEvent()

循环：

```
取 event
↓
发送到 channel
↓
没有事件 sleep
```

实现：

```
简单轮询事件通知
```

---

# 22 watch 机制特点

特点：

```
非持久化
非强一致
可能丢事件
```

作用：

```
轻量级数据变更通知
```

---

# 23 本模块总结

index.go：

```
定义 key -> position 索引接口
```

btree.go：

```
实现基于 google/btree 的内存索引
```

iterator.go：

```
通过 index 遍历 + WAL 读取
实现数据库记录遍历
```

watch.go：

```
提供简单的数据变更事件通知
```