# RoseDB 核心引擎 (db.go) 分析文档

## 1. 数据库概述

RoseDB 是一个基于 **Bitcask 模型** 的日志结构化键值数据库。其主要设计特点包括：

- **写入高效**：所有写操作都是顺序追加到 WAL（预写日志），避免随机 I/O
- **读取快速**：通过内存索引定位数据位置，只需一次磁盘 I/O 即可完成读取
- **内存索引**：所有键及其在 WAL 中的位置信息存储在内存中，确保快速查找
- **数据限制**：总数据量受内存容量限制，因为所有键必须存储在内存索引中

## 2. 核心数据结构

### 2.1 DB 结构体
### 2.2 核心组件说明

| 组件 | 类型 | 作用 |
|------|------|------|
| `dataFiles` | `*wal.WAL` | 主数据文件，使用 WAL 格式存储所有键值对 |
| `hintFile` | `*wal.WAL` | 提示文件，存储键和位置信息，加速数据库启动 |
| `index` | `index.Indexer` | 内存索引，存储键到 WAL 位置的映射 |
| `fileLock` | `*flock.Flock` | 文件锁，防止多进程同时访问同一数据库 |
| `mu` | `sync.RWMutex` | 读写锁，保护数据库并发访问 |
| `batchPool` | `sync.Pool` | Batch 对象池，复用 Batch 实例减少分配 |
| `recordPool` | `sync.Pool` | LogRecord 对象池，复用记录对象 |
| `watchCh` | `chan *Event` | Watch 事件通道，用于数据变更监听 |
| `cronScheduler` | `*cron.Cron` | 定时任务调度器，用于自动合并 |

## 3. 数据库生命周期管理

### 3.1 打开数据库 (`Open`)
**执行流程**：
1. **检查配置**：验证选项合法性
2. **创建目录**：如果数据库目录不存在则自动创建
3. **获取文件锁**：使用 `flock` 防止多进程同时访问
4. **加载合并文件**：如果存在合并目录，加载合并结果
5. **初始化 DB 实例**：创建 DB 结构体并设置默认值
6. **打开 WAL 文件**：打开数据文件和可能的提示文件
7. **加载索引**：从 hintFile 或 WAL 重建内存索引
8. **启动后台任务**：初始化 Watch 和自动合并定时任务

**关键设计**：
- 使用文件锁确保同一时间只有一个进程访问数据库
- 支持从合并目录恢复，确保合并操作的原子性
- 通过对象池优化内存分配性能

### 3.2 关闭数据库 (`Close`)
**清理操作**：
1. 关闭所有 WAL 文件（数据和提示文件）
2. 释放文件锁
3. 关闭 Watch 通道
4. 停止定时任务调度器
5. 设置关闭标志防止后续操作

## 4. 数据操作接口

### 4.1 基本操作

所有单条操作都通过 Batch 机制实现：

| 方法 | 功能 | 实现方式 |
|------|------|----------|
| `Put` | 写入键值对 | 创建单操作 Batch → 执行 Put → 提交 |
| `PutWithTTL` | 写入带过期时间的键值对 | 创建单操作 Batch → 执行 PutWithTTL → 提交 |
| `Get` | 读取键值对 | 创建只读 Batch → 执行 Get → 提交 |
| `Delete` | 删除键值对 | 创建单操作 Batch → 执行 Delete → 提交 |
| `Exist` | 检查键是否存在 | 创建只读 Batch → 执行 Exist → 提交 |

**设计优势**：
- 统一的操作路径，简化错误处理
- 单条操作也能享受批处理的优化
- 自动的资源管理（对象池复用）

### 4.2 过期相关操作

| 方法 | 功能 | 说明 |
|------|------|------|
| `Expire` | 设置键的过期时间 | 为已有键设置 TTL |
| `TTL` | 获取剩余生存时间 | 返回键的剩余 TTL |
| `Persist` | 移除过期时间 | 将键设为永不过期 |

**过期判断逻辑**：
## 5. 迭代器与范围查询

### 5.1 升序迭代系列

| 方法 | 功能 | 特点 |
|------|------|------|
| `Ascend` | 全量升序迭代 | 从最小键到最大键 |
| `AscendRange` | 范围升序迭代 | [startKey, endKey) 区间 |
| `AscendGreaterOrEqual` | 单边边界迭代 | 从 ≥ key 的键开始 |
| `AscendKeys` | 仅迭代键（支持正则过滤） | 可过滤过期键，性能有影响 |
| `AscendKeysRange` | 范围键迭代（支持正则过滤） | 结合范围和正则过滤 |

### 5.2 降序迭代系列

| 方法 | 功能 | 特点 |
|------|------|------|
| `Descend` | 全量降序迭代 | 从最大键到最小键 |
| `DescendRange` | 范围降序迭代 | [startKey, endKey) 区间 |
| `DescendLessOrEqual` | 单边边界迭代 | 从 ≤ key 的键开始 |
| `DescendKeys` | 仅迭代键（支持正则过滤） | 可过滤过期键，性能有影响 |
| `DescendKeysRange` | 范围键迭代（支持正则过滤） | 结合范围和正则过滤 |

### 5.3 迭代器设计特点

1. **惰性加载**：值在回调函数中才从磁盘读取，减少内存占用
2. **自动过滤**：自动跳过已删除和已过期的记录
3. **并发安全**：迭代期间持有读锁，保护数据一致性
4. **正则支持**：可通过正则表达式过滤键名

**典型实现模式**：
db.index.Ascend(func(key []byte, pos *wal.ChunkPosition) (bool, error) {
    chunk, err := db.dataFiles.Read(pos)  // 按需读取
    if err != nil {
        return false, err
    }
    if value := db.checkValue(chunk); value != nil {  // 过滤无效记录
        return handleFn(key, value)
    }
    return true, nil
})
## 6. 索引管理与启动恢复

### 6.1 索引加载流程
**双重加载策略**：
1. **优先从 hintFile 加载**（如果存在）
   - 更快，因为 hintFile 只包含键和位置信息
   - 体积小，扫描速度快
2. **回退到 WAL 完整扫描**（如果 hintFile 不存在或损坏）
   - 扫描所有数据文件
   - 解码每条记录重建索引
   - 性能较差但保证数据完整性

### 6.2 索引重建逻辑
**关键处理**：
1. **跳过已合并段**：如果段 ID ≤ mergeFinSegmentId，跳过该段
2. **批处理原子性**：通过 `LogRecordBatchFinished` 标记确保批处理完整性
3. **过期记录过滤**：启动时不将过期记录加入索引
4. **临时索引映射**：使用 `map[uint64][]*IndexRecord` 按批处理 ID 分组记录

**IndexRecord 结构**：
## 7. 高级功能

### 7.1 Watch 监听
func (db *DB) Watch() (<-chan *Event, error)
**特性**：
- 可配置的 Watch 队列大小
- 独立的后台协程同步事件
- 数据库关闭时自动关闭通道
- 支持 Put 和 Delete 事件类型

### 7.2 自动合并
// 在 Open 函数中初始化
if len(options.AutoMergeCronExpr) > 0 {
db.cronScheduler = cron.New(...)
_, err = db.cronScheduler.AddFunc(options.AutoMergeCronExpr, func() {
_ = db.Merge(true)
})
}
**特点**：
- 基于 cron 表达式配置执行时间
- 后台执行，错误可容忍
- 合并后可能需要重启数据库

### 7.3 过期键清理
func (db *DB) DeleteExpiredKeys(timeout time.Duration) error
**设计考虑**：
- **超时控制**：防止长时间阻塞数据库
- **分批处理**：每次处理 100 个键，减少内存压力
- **游标记录**：使用 `expiredCursorKey` 记录进度，支持中断恢复
- **并发安全**：在独立协程中执行，主协程监控超时

## 8. 性能优化策略

### 8.1 内存管理优化

1. **对象池**：
   - `batchPool`：复用 Batch 对象
   - `recordPool`：复用 LogRecord 对象
   - 减少 GC 压力，提高性能

2. **缓冲区复用**：
   - `encodeHeader`：预分配编码头部缓冲区
   - 避免每次编码都分配新内存

### 8.2 并发控制优化

1. **读写锁分离**：
   - 读操作：共享锁 (`RLock`)
   - 写操作：独占锁 (`Lock`)
   - 提高读并发性能

2. **细粒度锁**：
   - 数据库级锁保护整体状态
   - Batch 内部锁保护临时状态
   - 最小化锁竞争

### 8.3 I/O 优化

1. **顺序写入**：所有写操作追加到 WAL
2. **批量提交**：通过 Batch 机制合并小操作
3. **一次读取**：通过索引直接定位，只需一次磁盘 I/O

## 9. 与 WAL 的集成

### 9.1 数据定位机制

RoseDB 通过 `wal.ChunkPosition` 精确定位 WAL 中的数据：
type ChunkPosition struct {
SegmentId wal.SegmentID // 段文件 ID
BlockNumber uint32 // 块编号
ChunkOffset int64 // 块内偏移量
ChunkSize uint32 // 数据块大小
}
### 9.2 读取流程
// 典型的数据读取路径
func (db *DB) Get(key []byte) ([]byte, error) {
// 1. 从内存索引获取位置
pos := db.index.Get(key)
if pos == nil {
return nil, ErrKeyNotFound
}
// 2. 从 WAL 读取数据块
data, err := db.dataFiles.Read(pos)
if err != nil {
    return nil, err
}

// 3. 解码并验证数据
record := decodeLogRecord(data)
if record.Type == LogRecordDeleted || record.IsExpired(time.Now().UnixNano()) {
    return nil, ErrKeyNotFound
}

return record.Value, nil}

## 10. 配置与统计

### 10.1 配置选项

通过 `Options` 结构体配置数据库行为：
- `DirPath`：数据库目录路径
- `SegmentSize`：段文件大小
- `Sync`：是否同步写入
- `WatchQueueSize`：Watch 队列大小
- `AutoMergeCronExpr`：自动合并 cron 表达式

### 10.2 统计信息
type Stat struct {
KeysNum int // 总键数量
DiskSize int64 // 磁盘总大小
}
func (db *DB) Stat() *Stat
## 11. 错误处理与恢复

### 11.1 错误类型

- `ErrDatabaseIsUsing`：数据库正在被其他进程使用
- `ErrKeyNotFound`：键不存在
- `ErrKeyIsEmpty`：键为空
- `ErrWatchDisabled`：Watch 功能未启用

### 11.2 崩溃恢复

1. **WAL 完整性**：通过 CRC 校验检测部分写入
2. **批处理原子性**：通过 `LogRecordBatchFinished` 确保批处理完整性
3. **合并恢复**：通过 `loadMergeFiles` 恢复合并操作
4. **索引重建**：启动时从磁盘重建内存索引

## 12. 总结

RoseDB 的 `db.go` 实现了以下核心价值：

1. **高性能设计**：基于 Bitcask 模型，优化读写路径
2. **完整功能**：支持 TTL、Watch、范围查询等高级特性
3. **强一致性**：通过 WAL 和批处理机制保证数据一致性
4. **资源高效**：通过对象池和缓冲区复用优化内存使用
5. **可扩展架构**：索引接口抽象支持多种索引实现

这个实现展示了如何在保持简洁性的同时，构建一个功能完备、性能优秀的键值存储引擎。