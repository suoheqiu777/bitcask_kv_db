# RoseDB LogRecord 二进制格式详解

## LogRecord 二进制布局

LogRecord 采用紧凑的二进制格式，字段顺序如下：

| 字段 | 编码方式 | 字节数 | 说明 |
|------|----------|--------|------|
| Type | 固定1字节 | 1 | 记录类型（0=Normal, 1=Deleted, 2=BatchFinished） |
| BatchId | uvarint | 1-10字节 | 批处理ID（无符号变长编码） |
| KeySize | varint | 1-5字节 | 键长度（有符号变长编码） |
| ValueSize | varint | 1-5字节 | 值长度（有符号变长编码） |
| Expire | varint | 1-10字节 | 过期时间戳（有符号变长编码） |
| Key | 原始字节 | KeySize字节 | 键的原始数据 |
| Value | 原始字节 | ValueSize字节 | 值的原始数据 |

**总头部大小**：最大 31 字节（1 + 10 + 5 + 5 + 10）

## 三种 Type 的语义

### LogRecordNormal (0)
- **语义**：正常数据记录
- **行为**：写入或更新键值对，在索引中创建/更新指向该记录的指针
- **使用场景**：`Put`、`PutWithTTL` 操作

### LogRecordDeleted (1)  
- **语义**：逻辑删除标记
- **行为**：从索引中移除该键的指针，但物理数据仍保留在WAL中
- **使用场景**：`Delete` 操作，合并时清理物理数据

### LogRecordBatchFinished (2)
- **语义**：批处理完成标记
- **行为**：标记一个批处理的结束，确保批处理的原子性提交
- **使用场景**：`Batch.Commit` 操作

## Expire 判断规则

**判断公式**：`isExpired = (Expire > 0) && (Expire <= currentTime)`


## IndexRecord 存什么

**存储内容**：`key + recordType + wal.ChunkPosition`

**一句话解释**：索引记录包含键、记录类型和在WAL中的具体位置信息，用于快速定位数据块。

## 🔑 关键点备忘

### 易混淆点
1. **BatchId 与 记录类型无关**：BatchId标识事务批次，Type标识操作类型
2. **删除记录仍有数据**：LogRecordDeleted在WAL中有实体，只是索引中标记为删除
3. **变长编码边界**：varint用于有符号数（长度、过期时间），uvarint用于无符号数（BatchId）
4. **头部预分配**：encodeHeader预分配31字节，避免运行时动态分配

### 性能优化点
- 变长编码对小数值极其友好（BatchId=0只用1字节）
- 固定头部缓冲区复用减少GC压力
- 键值数据零拷贝直接引用原始切片

### 设计哲学
- **空间效率**：优先使用变长编码，牺牲少量CPU换存储空间
- **崩溃安全**：BatchFinished标记确保批处理原子性
- **扩展性**：Type字段预留了未来记录类型扩展空间



# RoseDB Record 测试用例证明分析

## T1: TestLogRecordCodec_RoundTrip_Normal
**证明**：正常 LogRecord 的编码-解码往返过程保持数据一致性，验证了基本序列化功能的正确性。

## T2: TestLogRecordCodec_RoundTrip_Deleted
**证明**：删除记录类型的特殊处理正确，Value 为空的边界情况得到妥善处理。

## T3: TestLogRecordCodec_RoundTrip_BatchFinished
**证明**：批处理完成标记（无键值数据）的序列化正确，验证了最小化记录的编码能力。

## T4: TestLogRecordCodec_EmptyKeyAndValue
**证明**：空键值对的边界情况处理正确，零长度数据的编码解码无异常。

## T5: TestLogRecordCodec_LargeKeyAndValue
**证明**：大容量数据（64KB键+256KB值）的序列化性能稳定，无内存或性能问题。

## T6: TestLogRecord_IsExpired
**证明**：过期判断逻辑正确，覆盖了永不过期、未来过期、立即过期、已过期四种场景。

## T7: TestHintRecordCodec_RoundTrip
**证明**：HintRecord 的编解码正确，wal.ChunkPosition 各字段的变长编码保存完整。

## T8: TestEncodeMergeFinRecord_LittleEndian
**证明**：合并完成记录使用小端序固定长度编码，确保跨平台一致性。

## T9: TestDecodeLogRecord_ShortBufferPanics
**证明**：解码函数对异常输入（空缓冲区）有防御性设计，通过 panic 快速失败。