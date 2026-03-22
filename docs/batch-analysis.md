# batch.go 代码解析

## 1. Batch 的作用

`Batch` 是 RoseDB 的核心批处理机制，负责：

- **暂存一组写操作**：在内存中积累多个数据操作
- **原子性保证**：确保一组操作要么全部成功，要么全部失败
- **延迟执行**：操作不立即写入磁盘，而是等待 `Commit()` 时批量处理
- **性能优化**：将多次小 I/O 合并为一次大 I/O，提高写入吞吐量

**核心执行流程**：text
Put / Delete / Expire
↓
pendingWrites 暂存（内存）
↓
Commit() 触发
↓
批量写入 WAL + BatchFinished 标记 + 更新索引

---

## 2. Batch 结构体
### 字段详细说明

| 字段 | 类型 | 作用 |
|------|------|------|
| `db` | `*DB` | 所属数据库实例，用于访问 WAL 和索引 |
| `pendingWrites` | `[]*LogRecord` | 本次批处理的待提交记录列表（按写入顺序存储） |
| `pendingWritesMap` | `map[uint64][]int` | 辅助索引，用于快速查找某个 key 是否已在批处理中 |
| `options` | `BatchOptions` | 批处理配置（只读/可写、同步选项等） |
| `mu` | `sync.RWMutex` | 保护批处理内部状态的读写锁 |
| `committed` | `bool` | 标记批处理是否已提交，防止重复提交 |
| `rollbacked` | `bool` | 标记批处理是否已回滚，防止重复回滚 |
| `batchId` | `*snowflake.Node` | 生成当前批次的唯一 ID（基于 Snowflake 算法） |
| `buffers` | `[]*bytebufferpool.ByteBuffer` | 保存编码 WAL 记录时使用的临时缓冲区，防止提前被复用 |

---

## 3. pendingWrites 机制

这是 `batch.go` 最核心的基础结构，实现内存中的操作缓冲。

### 3.1 `pendingWrites` 数组
pendingWrites []*LogRecord
**作用**：
- 按操作顺序存储本次批处理最终要提交的记录
- 保留写入顺序，确保 `Commit()` 时按相同顺序写入 WAL
- 用于最终批量写入磁盘

### 3.2 `pendingWritesMap` 映射
pendingWritesMap map[uint64][]int
**作用**：
- 快速判断某个 key 是否已经存在于 `pendingWrites`
- 使用 `utils.MemHash(key)` 作为键，避免直接存储 `[]byte`
- 值是 `[]int` 切片，因为哈希可能冲突，需要精确比较

### 3.3 `lookupPendingWrites(key)` 查找逻辑
1.计算 hash = utils.MemHash(key) // 快速哈希计算
2.获取 candidates = pendingWritesMap[hash] // 获取候选索引
3.遍历 candidates 中的每个索引 i：
如果 bytes.Equal(pendingWrites[i].Key, key) // 精确比较
则返回 pendingWrites[i] // 找到对应记录
4.返回 nil // 未找到
**作用**：查找当前批处理中某个 key 是否已有待写记录

### 3.4 `appendPendingWrites(key, record)` 添加逻辑
1.将 record 追加到 pendingWrites 末尾
2.计算 hash = utils.MemHash(key)
3.获取 currentIdx = len(pendingWrites) - 1
4.将 currentIdx 追加到 pendingWritesMap[hash]
**作用**：向批处理添加一条新的待提交记录

### 3.5 设计目的
1. **同一批处理内，同 key 只保留最终状态**
Put(a, 1)
Put(a, 2) → 最终只保留 a=2
Delete(a) → 最终只保留删除记录
2. **保留稳定顺序**
Commit() 时，WriteAll() 返回的 chunkPositions[i] 必须与 pendingWrites[i] 一一对应
用于后续正确更新索引
---

## 4. buffers 的作用

### 4.1 为什么需要 buffers
`Commit()` 编码每条记录时：
buf := bytebufferpool.Get() // 从池中获取缓冲区
encRecord := encodeLogRecord(record, ..., buf) // 编码到缓冲区
但 `Commit()` 不是"编码一条立即写一条"，而是：
1.编码所有记录到临时缓冲区
2.将缓冲区内容加入 WAL 待写队列
3.调用 WriteAll() 一次性写入磁盘
在 `WriteAll()` 之前，缓冲区不能归还到池中，否则内存可能被其他操作复用，导致数据被覆盖。

### 4.2 buffers 的真实作用
> 保存本次批处理编码阶段从 `bytebufferpool` 借来的所有临时缓冲区，在批处理生命周期结束后统一归还。

**生命周期管理**：
- `Commit()` 期间：保存所有编码缓冲区到 `buffers` 切片
- `reset()` 或 `Rollback()` 时：统一将 `buffers` 中的所有缓冲区放回 `bytebufferpool`

---

## 5. 写操作

### 5.1 `Put(key, value)` 写入流程
1.检查：key 非空、数据库未关闭、批处理非只读
2.调用 lookupPendingWrites(key) 查找是否已存在
3.如果存在：
直接修改找到的 record
Type = LogRecordNormal, Value = value, Expire = 0
4.如果不存在：
从 recordPool 获取新的 LogRecord
设置 Key, Value, Type, Expire
调用 appendPendingWrites 添加到缓冲

### 5.2 `PutWithTTL(key, value, ttl)` 带过期时间的写入
与 `Put` 流程相同，只是设置：
Expire = time.Now().Add(ttl).UnixNano()

### 5.3 `Delete(key)` 删除操作
1.检查：key 非空、数据库未关闭、批处理非只读
2.调用 lookupPendingWrites(key) 查找是否已存在
3.如果存在：
修改找到的 record: Type = LogRecordDeleted, Value = nil, Expire = 0
4.如果不存在：
创建新的 LogRecord
设置 Key, Type = LogRecordDeleted
调用 appendPendingWrites 添加到缓冲
**注意**：删除是逻辑删除，只写入删除标记记录，物理数据在后续合并时清理。

---

## 6. 读取操作

### 6.1 `Get(key)` 读取流程
**读取优先级**：内存缓冲 → 索引 → 磁盘
1.优先在 pendingWrites 中查找
找到：检查是否删除/过期 → 返回相应结果
未找到：继续第2步
2.在索引中查找
index.Get(key) 获取位置信息
如果位置为空 → ErrKeyNotFound
3.从 WAL 读取
dataFiles.Read(position) 读取数据块
decodeLogRecord(chunk) 解码记录
检查是否删除/过期 → 返回相应结果
**特殊处理**：
- 如果读到过期记录，会顺手调用 `index.Delete(key)` 清理索引
- 如果读到删除记录，代码中会 panic（因为正常情况下索引不应指向删除记录）

### 6.2 `Exist(key)` 存在性检查
逻辑与 `Get` 相同，只是最终返回 `bool` 而非具体值。

---

## 7. Commit 核心流程

`Commit()` 是整个批处理机制最重要的函数，实现原子性提交。

**核心目标**：
1. 把所有待写记录写入 WAL
2. 写入 `LogRecordBatchFinished` 结束标记
3. 更新内存索引
4. 清理临时资源

---

## 8. Commit 逐步流程

### 8.1 释放数据库锁（延迟执行）
defer b.unlock()  // 确保批处理结束后释放数据库锁

### 8.2 前置检查
if b.options.ReadOnly || len(b.pendingWrites) == 0 {
return nil // 只读或空批处理直接返回
}
### 8.3 锁住批处理内部状态
b.mu.Lock()
defer b.mu.Unlock() // 确保函数结束时释放批处理内部锁
**保护对象**：`pendingWrites`、`buffers`、`committed`、`rollbacked` 状态

### 8.4 检查终结状态
if b.committed { return ErrBatchCommitted }
if b.rollbacked { return ErrBatchRollbacked }
**一个批处理只能终结一次**，防止重复提交或回滚。

### 8.5 生成唯一 batchId
batchId := b.batchId.Generate()  // 基于 Snowflake 算法生成
**作用**：
- 为当前提交生成全局唯一标识
- 本批次所有记录都会标记这个 `batchId`
- 用于崩溃恢复时识别完整的批处理

### 8.6 记录当前时间
now := time.Now().UnixNano()  // 用于后续过期判断

### 8.7 遍历 pendingWrites，编码并加入 WAL 待写队列
for _, record := range b.pendingWrites {
// 1. 获取编码缓冲区
buf := bytebufferpool.Get()
b.buffers = append(b.buffers, buf) // 保存以备后续归还
// 2. 设置批次 ID
record.BatchId = uint64(batchId)

// 3. 编码记录
encRecord := encodeLogRecord(record, b.db.encodeHeader, buf)

// 4. 加入 WAL 待写队列（内存中）
b.db.dataFiles.PendingWrites(encRecord)}
**注意**：此时数据仍在内存中，未写入磁盘。

### 8.8 追加 BatchFinished 结束标记
endRecord := &LogRecord{
Key: batchId.Bytes(), // 使用 batchId 作为键
Type: LogRecordBatchFinished,
}
// 编码并加入待写队列...
**关键作用**：作为当前批处理的结束标记，恢复时只有看到此标记，整个批处理才被视为有效。

### 8.9 一次性写入 WAL
chunkPositions, err := b.db.dataFiles.WriteAll()
**这是第一次真正的磁盘 I/O**，将内存中的所有待写记录（包括 `BatchFinished`）一次性写入磁盘。

**重要关系**：
if len(chunkPositions) != len(b.pendingWrites) + 1 {
panic("chunk positions length mismatch")
}
`+1` 是因为多了一条 `BatchFinished` 记录。

### 8.10 可选同步刷盘
if b.options.Sync && !b.db.options.Sync {
b.db.dataFiles.Sync() // 强制刷盘
}
**作用**：确保数据真正持久化到磁盘，提供更强的持久性保证。

### 8.11 更新内存索引
for i, record := range b.pendingWrites {
if record.Type == LogRecordDeleted || record.IsExpired(now) {
b.db.index.Delete(record.Key) // 删除索引
} else {
b.db.index.Put(record.Key, chunkPositions[i]) // 更新索引
}
}
**关键顺序**：**先写 WAL，再更新索引**，防止出现"脏索引"（索引指向未持久化的数据）。

### 8.12 发送 Watch 事件（如果开启）
if b.db.options.WatchQueueSize > 0 {
e := &Event{Key: record.Key, Value: record.Value, BatchId: record.BatchId}
if record.Type == LogRecordDeleted {
e.Action = WatchActionDelete
} else {
e.Action = WatchActionPut
}
b.db.watcher.putEvent(e) // 发送事件
}

### 8.13 归还 LogRecord 到对象池
b.db.recordPool.Put(record)  // 复用对象，减少内存分配

### 8.14 标记已提交
b.committed = true  // 防止重复提交
---

## 9. Rollback 流程

`Rollback()` 的作用是放弃本次批处理的所有操作。

**流程**：
1.释放数据库锁
2.检查状态（不能回滚已提交或已回滚的批处理）
3.归还所有编码缓冲区到 bytebufferpool
4.归还 pendingWrites 中的所有 LogRecord 到 recordPool
5.清空 pendingWrites 和 pendingWritesMap
6.标记 rollbacked = true
**注意**：`Rollback` 不会写入任何数据到 WAL，只是清理内存中的暂存状态。

---

## 10. Batch 生命周期

**完整生命周期流程**：
NewBatch / init // 创建/初始化
↓
Put / Delete / Expire / Persist // 积累操作
↓
pendingWrites 累积 // 内存缓冲
↓
Commit 或 Rollback // 提交或回滚
↓
unlock DB // 释放数据库锁
---

## 11. Batch 原子性保证机制

原子性的核心不是"写之前加锁"，而是通过 **WAL 日志顺序** 和 **BatchFinished 标记** 实现。

**写入顺序**：
record1 (操作1)
record2 (操作2)
...
recordN (操作N)
BatchFinished (批次结束标记)

**崩溃恢复逻辑**：
- 如果扫描到了 `BatchFinished` 标记 → 整个批次有效，应用到索引
- 如果只有部分记录，没有 `BatchFinished` → 整个批次无效，跳过不应用

**崩溃场景示例**：
正常提交： record1, record2, BatchFinished ← 全部生效
崩溃场景1： record1, record2 ← 全部不生效（缺少结束标记）
崩溃场景2： record1 ← 全部不生效（缺少结束标记）
---

## 12. 最关键的 3 个记忆点

### 1) **pendingWrites 是主表，pendingWritesMap 是辅助查找索引**
- 实际数据存储在 `pendingWrites` 切片中，保持写入顺序
- `pendingWritesMap` 是哈希映射，用于快速判断 key 是否已存在
- 两者协同工作，既支持快速查找，又保持写入顺序

### 2) **buffers 是 Commit 编码阶段的临时内存保护**
- 编码记录时需要临时缓冲区，这些缓冲区来自 `bytebufferpool`
- 在 `WriteAll()` 完成前，缓冲区不能归还，否则数据可能被覆盖
- `buffers` 切片保存所有临时缓冲区，在批处理结束时统一归还

### 3) **Commit 的顺序绝对不能反**
**正确顺序**：
1.编码所有记录到内存
2.一次性写入 WAL（包括 BatchFinished）
3.更新内存索引

**错误顺序的风险**：
如果先更新索引，再写 WAL：
崩溃时索引指向不存在/不完整的数据
导致数据不一致
---

## 13. 总结

`batch.go` 实现了 RoseDB 的批处理机制，具有以下核心价值：

1. **原子性保证**：通过 `BatchFinished` 标记确保一组操作的原子性
2. **高性能写入**：批量 I/O 减少磁盘访问，提高吞吐量
3. **内存优先**：操作在内存中缓冲，读取时优先检查内存状态
4. **资源优化**：对象池和缓冲区池减少内存分配开销
5. **并发安全**：细粒度锁控制，支持读写并发

这是 RoseDB 能够实现高性能、原子性操作的核心组件，体现了数据库设计中在性能、一致性和资源效率之间的精细平衡。