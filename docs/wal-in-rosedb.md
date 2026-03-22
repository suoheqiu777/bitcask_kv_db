# WAL in RoseDB：从“日志文件”到“数据库引擎”的衔接说明

> 目的：把 RoseDB 里 **WAL（Write Ahead Log）** 的使用链路讲清楚：  
> - 写入时：LogRecord 如何编码 → 写入 WAL → 得到 ChunkPosition → 更新内存索引  
> - 读取时：根据 ChunkPosition 从 WAL 读出 → 解码 LogRecord → 校验类型/过期  
> - 启动时：如何遍历 WAL 重建索引、如何处理 **半写/尾部损坏**、如何保证 **Batch 原子性**  
> - Merge/Compaction：如何把有效数据重写、生成 hint、以及“merge 完成标记”的用途  
>
> 说明：本文件中关于 **LogRecord 编解码** 的细节是直接基于你当前 checkout 里的 `record.go`（项目根目录）写的；  
> 其它“衔接点（函数名）”部分，我给的是 **定位方法 + 你应该得到的结论形态**，避免因为你本地分支/版本差异导致我写死函数名而误导你。

---

## 1. RoseDB 使用 WAL 的整体结构

RoseDB 是 Bitcask 模型：  
- 磁盘上：只追加（append-only）的日志文件（RoseDB v2 里用 `github.com/rosedblabs/wal` 组件实现）。  
- 内存中：索引结构（通常是 BTree/Map 等）保存 **key → 位置（ChunkPosition）**，并附带 recordType / expire 信息。

**关键点：WAL 里存的是“LogRecord 的字节序列”，RoseDB 内存索引存的是“LogRecord 在 WAL 里的位置”。**

简化示意：

```
Put/Delete/Expire/...     (encode LogRecord)        WAL.Append() -> ChunkPosition
        │                         │                         │
        └────── update index ◄────┴────────────── store position (key -> pos, type, expire)
```

读取路径：

```
Get(key) -> index lookup (pos, type, expire) -> WAL.Read(pos) -> decode LogRecord -> return value / Err
```

---

## 2. LogRecord 在 WAL 中的编码格式（来自 record.go）

文件：`record.go`

### 2.1 LogRecord 结构

```go
type LogRecord struct {
    Key     []byte
    Value   []byte
    Type    LogRecordType
    BatchId uint64
    Expire  int64
}
```

- `Type`：
  - `LogRecordNormal`
  - `LogRecordDeleted`
  - `LogRecordBatchFinished`（Batch 原子性关键标记）
- `BatchId`：
  - 非 batch 写入一般为 0（或固定值，具体以调用方实现为准）
  - batch commit 时会给本批次写入分配一个 batchId
- `Expire`：
  - `<=0`：不过期
  - `>0`：过期时间戳（一般为 Unix 秒或纳秒，需看调用方写入时的约定）

过期判断：

```go
func (lr *LogRecord) IsExpired(now int64) bool {
    return lr.Expire > 0 && lr.Expire <= now
}
```

### 2.2 编码布局

在 `record.go` 里，LogRecord 的编码布局是：

```
+-------------+-------------+-------------+--------------+---------------+---------+--------------+
|    type     |  batch id   |   key size  |   value size |     expire    |  key    |      value   |
+-------------+-------------+-------------+--------------+---------------+---------+--------------+
  1 byte       uvarint       varint         varint          varint         bytes      bytes
```

对应实现：`encodeLogRecord` / `decodeLogRecord`

要点：
- Header 最大长度定义为 `maxLogRecordHeaderSize`，用 varint 系列编码（节省空间）。
- `type` 固定 1 byte。
- 其余字段分别用：
  - `binary.PutUvarint`：batchId
  - `binary.PutVarint`：keySize / valueSize / expire

### 2.3 IndexRecord（仅用于启动重建索引）

```go
type IndexRecord struct {
    key        []byte
    recordType LogRecordType
    position   *wal.ChunkPosition
}
```

你会在“启动扫描 WAL”时，把 WAL reader 读到的每条 LogRecord 转成 IndexRecord，用来更新内存索引。

---

## 3. ChunkPosition：RoseDB 读写 WAL 的“地址”

在 `record.go` 里，RoseDB 依赖 WAL 的 `ChunkPosition` 来定位一条记录：

```go
position *wal.ChunkPosition
```

并且 `encodeHintRecord` 说明 ChunkPosition 至少包含：

- `SegmentId`（`wal.SegmentID`）
- `BlockNumber`（uint32）
- `ChunkOffset`（int64）
- `ChunkSize`（uint32）

这意味着：RoseDB 的“数据定位”不是简单的 `fileID + offset`，而是 **Segment + Block + Chunk** 的多级定位（WAL 内部有 block/chunk 的组织结构）。

---

## 4. RoseDB ↔ WAL 的衔接点

import了wal：.\merge.go .\db.go  .\record.go .\index\btree.go .\index\index.go


> 你最终要产出的结果是：  
> - **wal.Open 时**：.\db.go
157:    walFiles, err := wal.Open(wal.Options{

.\index\btree_test.go
16:     w, _ := wal.Open(wal.DefaultOptions)
36:     w, _ := wal.Open(wal.DefaultOptions)
65:     w, _ := wal.Open(wal.DefaultOptions)
78:     w, _ := wal.Open(wal.DefaultOptions)
132:    w, _ := wal.Open(wal.DefaultOptions)
167:    w, _ := wal.Open(wal.DefaultOptions)

.\merge.go
192:    hintFile, err := wal.Open(wal.Options{
214:    return wal.Open(wal.Options{
323:    hintFile, err := wal.Open(wal.Options{  

  dataFiles        *wal.WAL // data files are a sets of segment files in WAL.
	hintFile         *wal.WAL // hint file is used to store the key and the position for fast startup.

> - **wal.Write 时**：哪里调用 wal.Write？写完后怎么更新索引？  
> - **Read 时**：哪里调用 wal.Read？读完后怎么 decode？  
> - **Startup rebuild 时**：哪里遍历 wal？如何处理 batch finished？如何处理损坏尾部？  
> - **Merge 时**：哪里重新写 wal？hint 文件怎么写？merge fin 标记怎么写？

### 4.1 一键定位所有 WAL 相关引用

在项目根目录：

```bash
rg -n "github.com/rosedblabs/wal"
rg -n "\\bwal\\." .
```

你应该能看到：
- `record.go`（你已经有）
- 以及 DB/merge/batch 等文件里对 `wal.Open` / `Write` / `Read` / `NewReader` / `Close` / `Sync` 等调用。

### 4.2 精确定位“open wal”的函数名

```bash
rg -n "wal\\.Open\\(" .
```

通常会命中一个“open 数据库”入口（例如 `Open(options Options)` 或类似名称的函数）内部。

你要记录：
- open wal 的函数名（例如 `Open` 内部调用的私有函数 `openWAL` / `initWAL`）
- wal 的目录 path（通常由 `options.DirPath` 拼接出子目录）
- wal 的配置来自哪里（RoseDB Options -> wal.Options）

### 4.3 精确定位“写入 wal”的函数名

```bash
rg -n "\\.Write\\(" .
```

然后逐个排除非 wal 的 Write（你可以结合上下文 3~5 行）。

你需要最终确认这些写入点：
- **单条写入路径**：Put/Delete/Expire/Persist 等最终落到哪个函数写入 WAL？
- **Batch 写入路径**：Batch.Commit() 里写入 WAL 的循环在哪里？最后写 `LogRecordBatchFinished` 的函数名在哪里？

建议再加两个聚焦搜索：

```bash
rg -n "LogRecordBatchFinished" .
rg -n "encodeLogRecord\\(" .
```

你会得到“写入发生在哪些函数”以及“写入前编码发生在哪些函数”的完整闭环。

### 4.4 精确定位“从 wal 读取”的函数名

```bash
rg -n "\\.Read\\(" .
rg -n "decodeLogRecord\\(" .
```

把命中的读取函数按调用链串起来：

```
DB.Get/TTL/Exist/... -> (index lookup) -> wal.Read(pos) -> decodeLogRecord -> 校验/返回
```

你应该最终能写出一条 call path（函数名序列），这就是你面试时最有价值的“我读懂了项目”的证明。

### 4.5 精确定位“启动扫描 WAL 重建索引”的函数名

这一步一般发生在 DB.Open() 流程中。

定位方法：

```bash
rg -n "rebuild|load.*index|build.*index|load.*data|hint" .
rg -n "NewReader\\(" .
```

你需要确认：
- 是否存在 **hint 文件**（通常是 merge 后生成）加速启动：  
  - 若存在：启动优先读 hint 来重建索引（只读 key + position，不读 value）
  - 若不存在：启动遍历 WAL 全量重建索引（读每条 LogRecord）
- 遍历 WAL 时，如何处理：
  - `LogRecordDeleted`：删除 key
  - `LogRecordNormal`：更新 key 最新 position（覆盖旧值）
  - `LogRecordBatchFinished`：标记 batch 完整，批量 apply
  - tail 损坏：WAL reader 通常会在 CRC/长度校验失败时停止或返回特殊错误，DB 需要决定“容忍尾部损坏并完成启动”

---

## 5. Hint 文件：为什么需要 encodeHintRecord / decodeHintRecord

`record.go` 里提供：

- `encodeHintRecord(key, pos)`：把 `ChunkPosition` + key 编到一个字节串
- `decodeHintRecord(buf)`：解析出 key + ChunkPosition

Hint 文件的核心目的：

- **启动更快**：重建索引只需要 key->pos，不需要读 value。
- **merge 之后更重要**：merge 会生成全新的数据文件（新的 WAL 段），hint 可以避免下一次启动再扫描全部 data 文件。

你需要在代码里定位：
- hint 文件在哪里生成（通常在 merge 过程中）
- hint 文件在哪里读取（通常在启动 rebuild index 阶段）

---

## 6. Merge “完成标记”：encodeMergeFinRecord 的用途

`record.go` 里还有：

```go
func encodeMergeFinRecord(segmentId wal.SegmentID) []byte
```

这通常用于 **merge 完成记录**，典型用途：

- merge 过程中会生成新的数据目录/文件
- merge 完成后写一个 “fin” 标记文件/记录，内容是 “已 merge 到哪个 segmentId”
- 重启时如果发现 fin 标记存在且完整，说明 merge 可被认为完成；否则可能需要清理临时目录或回滚到旧数据

你需要在代码里定位：
- 这个 fin record 被写在哪里（哪个文件/哪个 wal/hint 里）
- 启动时如何使用该标记（跳过重复 merge/清理残留目录等）

---

## 7. Batch 原子性：为什么需要 LogRecordBatchFinished

RoseDB 的 batch 要达成“原子提交”，通常使用这种模式：

1. 对同一个 `batchId`，把 batch 中的所有操作都写为 LogRecord（Type normal/deleted…）
2. 最后再追加一条特殊记录：`Type=LogRecordBatchFinished, BatchId=batchId`
3. 只有当启动恢复时看到这条 finished 记录，才认为该 batch 完整可见；否则丢弃该 batch 的所有写入（防止“写了一半就宕机”造成不一致）。

你在源码里需要验证的点：

- Batch.Commit() 里是否确实是“写数据 → 写 finished → 再更新索引/刷盘”
- 启动恢复时是否按 batchId 暂存记录，直到看到 finished 才 apply

---

## 8. “尾部截断（tail truncation）实验”与恢复行为（你要能讲清楚）

你之前要做的实验大体是：

- 正常写入若干条记录，关闭 DB
- 直接对 WAL 最后一个 segment 文件做 `truncate`（截掉最后 N 字节）
- 再次 Open DB，观察：
  - DB 能否成功启动
  - 被截断的最后一条（或几条）记录是否丢失
  - 之前完整写入的记录是否仍能读取到
  - batch 的写入是否“要么全有、要么全无”

你需要在源码里把恢复策略讲清楚（面试高频追问点）：

- WAL reader 在遇到尾部不完整 chunk 时，是：
  - 直接报错并终止（DB 选择容忍该错误并结束扫描）
  - 还是内部做了 truncate/跳过（看 wal 实现）
- DB 的 rebuild index 是否把“扫描到的最后位置”作为有效边界

---

## 9. 你最终应该能背出来的一段“面试表述”（模板）

> RoseDB 是 Bitcask 思路：数据写入只追加到 WAL，写入后 WAL 返回一个 ChunkPosition（包含 segment/block/chunk 的定位信息），DB 立刻把 key->position 更新到内存索引。读取时先走内存索引定位，再用 WAL 的 Read 按 ChunkPosition 直接读出一条 LogRecord 并 decode。  
> 启动恢复时会遍历 WAL 重建索引，并且通过 LogRecordBatchFinished 来保证 batch 的原子性：只有扫描到 finished 才把同 batchId 的记录 apply，否则整批丢弃。尾部截断场景下，WAL 的 CRC/长度校验会让扫描在损坏点停止，因此只会丢失尾部不完整的记录，已落盘的完整记录仍可恢复。

你只需要把上面这段话里的“遍历 WAL 的函数名 / 写入 WAL 的函数名 / 读 WAL 的函数名”替换成你代码里实际定位到的函数名即可。

---

## 10. 附：你写 docs 时建议附上的“你自己产出的证据”

当你真的“吃透”项目后，这些东西很加分：

- 关键链路的 call graph（函数名序列）
- tail truncation 的实验日志：截断前后读写结果对比
- batch 原子性实验：截断在 finished 前/后，最终可见性差异
- merge 前后目录结构对比：hint/fin 标记文件是否出现，启动是否走 hint 快速加载

---

## 11. 和后续 cmd/wal-playground 的衔接

你实现 `cmd/wal-playground` 时，建议把它做成“可复现的实验工具”，并在 README/输出中明确：

- 写入 N 条 record 后打印最后一条的 ChunkPosition
- 支持 `--truncate-bytes` 对最后一个 segment 做截断
- reopen 后验证：key 是否存在、value 是否正确、batch 原子性是否保持
- 输出耗时：启动 rebuild index 花了多久（验证 wal read 优化带来的收益）

