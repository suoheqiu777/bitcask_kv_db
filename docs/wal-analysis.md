# WAL (Write Ahead Log)概述
WAL (Write Ahead Log) 是一个用Go语言实现的高性能预写日志库，主要用于LSM树或Bitcask存储引擎的数据持久化。提供磁盘级存储、高性能追加写入和快速读取能力。

## Block 级布局
- 文件按固定32KB块进行逻辑分块
- 记录可以跨块边界（通过Padding对齐） Padding是填充
- 支持可变长度记录存储
- 追加写入模式，最大化顺序IO性能

## Record Header 字段表

| 字段 | 字节数 | 含义 | 说明 |
|------|--------|------|------|
| CRC | 4字节 | 32位校验和 | 基于Payload计算的CRC32校验码，确保数据完整性 |
| Length | 2字节 | 载荷长度 | Payload数据的实际长度（最大64KB） |
| Type | 1字节 | 记录类型 | 标识记录分片状态（Full/First/Middle/Last） |
| Payload | 变长 | 实际数据 | 用户写入的原始数据内容 |

**头部总大小**：固定7字节 + 变长Payload

## 记录分片类型与触发条件

### 记录类型定义
### 分片触发条件

#### FullType（完整记录）
- **触发条件**：`len(Payload) <= BlockSize - 7`（单块可容纳）
- **特点**：单个记录完全在一个块内，无分片
- **适用场景**：小数据量写入（≤32KB）

#### FirstType（首分片）
- **触发条件**：大记录的第一个分片
- **特点**：标记分片开始，后续有Middle/Last分片
- **数据布局**：占用当前块的剩余空间

#### MiddleType（中间分片）
- **触发条件**：大记录的中间部分
- **特点**：位于First和Last之间的连续分片
- **数据布局**：占用完整块空间（32KB）

#### LastType（末分片）
- **触发条件**：大记录的最后一个分片
- **特点**：标记分片结束，完成大记录存储
- **数据布局**：占用部分块空间，剩余部分填充

### 分片决策流程
写入数据 → 计算所需块数 →
if 只需1块: FullType
else:
第一块: FirstType（占用块剩余空间）
中间块: MiddleType（占满整个块）
最后块: LastType（占用部分空间）

## CRC 校验机制与崩溃恢复

### CRC 校验原理
写入时：对整个Payload计算CRC32 → 存储到头部CRC字段
读取时：重新计算接收到的Payload的CRC → 与存储值比较

### 为什么能检测尾部半条写入
正常写入流程：
计算完整Payload的CRC值
将CRC写入头部
写入Length和Type
写入Payload数据
崩溃场景：
写入中途断电 → Payload数据不完整
读取时重新计算CRC → 与存储的CRC不匹配
系统检测到CRC错误 → 判定为部分写入记录

### 崩溃恢复保护机制
- **部分写入检测**：CRC校验失败表明写入未完成
- **数据完整性保证**：任何位翻转或截断都会被检测
- **自动恢复**：损坏记录可被安全跳过，保证系统一致性
- **原子性保证**：要么整个记录写入成功，要么完全失败

## 与 RoseDB 的集成架构

### 核心连接机制
**一句话总结**：RoseDB 的内存索引通过 `wal.ChunkPosition` 精确定位 WAL 中的数据块位置，实现快速的键值查询。

### 具体实现流程
// RoseDB 索引结构wal
type IndexEntry struct {
Key []byte
Pos *wal.ChunkPosition // 指向WAL中的具体位置
}
// 数据读取流程
func (db *DB) Get(key []byte) ([]byte, error) {
// 1. 内存索引查询
pos := db.index.Get(key)
if pos == nil {
return nil, ErrKeyNotFound
}
// 2. 一次磁盘寻址读取
data, err := db.wal.Read(pos)
if err != nil {
    return nil, err
}

// 3. 解码并返回数据
record := decodeLogRecord(data)
return record.Value, nil

### 位置信息结构
type ChunkPosition struct {
SegmentId wal.SegmentID // 段文件ID
BlockNumber uint32 // 块编号
ChunkOffset int64 // 块内偏移量
ChunkSize uint32 // 数据块大小
}

## 核心特性实现

### 高性能写入设计
- **追加写入**：所有写操作都是顺序追加，避免随机IO
- **批量写入**：支持批量操作，减少磁盘寻道时间
- **内存缓冲**：可能的写缓冲机制优化吞吐量

### 快速读取优化
- **一次磁盘寻道**：通过位置信息直接定位数据
- **位置索引**：`ChunkPosition`包含精确的文件偏移量信息
- **零拷贝读取**：可能的内存映射优化

### 并发安全设计
- **读写锁**：使用`sync.RWMutex`实现细粒度锁控制
- **线程安全**：所有公共方法都保证并发安全
- **原子操作**：关键数据结构的原子更新

这个WAL实现是一个典型的高性能日志存储解决方案，设计简洁但功能完备，特别适合需要高吞吐量写入的存储系统，为RoseDB等数据库引擎提供了可靠的底层持久化支持。