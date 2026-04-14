# wal 组件架构与在 RoseDB 中的作用复习

本文分成两部分：

1. `github.com/rosedblabs/wal` 这个组件本身是怎么设计的
2. 它在 RoseDB 里承担了什么职责，RoseDB 又在它上面补了哪些语义

## 1. 先给一个结论

可以把 wal 理解成：

> 一个只负责“字节级日志落盘与按位置读取”的通用磁盘组件。

而 RoseDB 是在 wal 之上再增加：

- `LogRecord` 业务格式
- 内存索引
- TTL
- tombstone 删除
- 批次原子提交
- Merge / Hint / 启动恢复

所以二者关系是：

- wal 负责“怎么把字节安全、顺序、高效地写到段文件里”
- RoseDB 负责“这些字节在 KV 数据库里代表什么语义”

## 2. wal 的整体架构

```mermaid
flowchart TD
    A["WAL"] --> B["activeSegment"]
    A --> C["olderSegments"]
    A --> D["pendingWrites"]
    A --> E["Reader"]
    B --> F["segment file"]
    C --> F
    F --> G["Block(32KB)"]
    G --> H["Chunk Header(7B) + Payload"]
    H --> I["ChunkPosition"]
```

## 3. wal 的核心对象

| 对象 | 文件 | 作用 |
| --- | --- | --- |
| `WAL` | `wal.go` | 管理 active/older segments、读写、旋转、同步 |
| `segment` | `segment.go` | 表示单个段文件，负责块/chunk 编码和文件 I/O |
| `Reader` | `wal.go` | 跨多个 segment 顺序扫描数据 |
| `segmentReader` | `segment.go` | 顺序读取单个 segment 中的 chunk |
| `ChunkPosition` | `segment.go` | 记录一条数据在 WAL 中的精确位置 |
| `Options` | `options.go` | WAL 配置项 |

## 4. wal 的磁盘格式

## 4.1 Segment 文件

wal 不是一个大文件，而是多个 segment 文件：

- `000000001.SEG`
- `000000002.SEG`
- `000000003.SEG`

这样做的好处：

- 便于按大小切分日志
- 便于后续压缩/替换
- 便于按段读取

## 4.2 Block

每个 segment 逻辑上按 `32KB` block 组织。

如果一条记录跨 block，就会拆成多个 chunk。

## 4.3 Chunk

每个 chunk 的头部固定 7 字节：

- `CRC` 4 字节
- `Length` 2 字节
- `Type` 1 字节

其中 `Type` 有四种：

- `Full`
- `First`
- `Middle`
- `Last`

这意味着 wal 可以支持：

- 小记录直接单块存储
- 大记录跨块拆分后再拼装

## 4.4 `ChunkPosition`

RoseDB 最依赖 wal 的地方，就是 `ChunkPosition`：

- `SegmentId`
- `BlockNumber`
- `ChunkOffset`
- `ChunkSize`

它本质上就是“磁盘地址描述符”。

RoseDB 的内存索引并不保存 value，只保存：

> `key -> ChunkPosition`

## 5. wal 的写入流程

wal 提供两种写法：

- `Write`
  单条写
- `PendingWrites + WriteAll`
  批量写

RoseDB 主要使用第二种，因为它更适合 `Batch.Commit`。

### 5.1 单条写 `Write`

```mermaid
sequenceDiagram
    participant User as 调用方
    participant WAL as WAL
    participant Seg as activeSegment

    User->>WAL: Write(data)
    WAL->>WAL: 判断 activeSegment 是否已满
    WAL->>WAL: 必要时 rotateActiveSegment
    WAL->>Seg: Write(data)
    Seg->>Seg: 按 block/chunk 编码
    Seg->>Disk: fd.Write(...)
    WAL->>WAL: 根据 Sync/BytesPerSync 决定是否 fsync
    WAL-->>User: 返回 ChunkPosition
```

### 5.2 批量写 `PendingWrites + WriteAll`

RoseDB 的 `Batch.Commit` 会先把多条编码后的 `LogRecord` 放到 wal 的 `pendingWrites` 中，再一次性 `WriteAll`。

这个流程的意义是：

- 减少系统调用次数
- 提高写入吞吐
- 让一批记录尽量顺序刷入同一个 active segment

注意：

> `WriteAll()` 只负责把 pending buffer 写到文件，不会自动根据 `Options` 再补一次 `Sync()`；显式刷盘由上层决定。

## 6. wal 的读取流程

wal 的读取很直接：

1. 根据 `ChunkPosition` 找到对应 `segment`
2. 从 `BlockNumber + ChunkOffset` 开始读
3. 校验 CRC
4. 如果是多块记录，就把 `First/Middle/Last` 拼起来
5. 返回原始 payload

也就是说，wal 自己只知道“字节流”。

它不知道：

- 这是 Put 还是 Delete
- 这个 key 有没有 TTL
- 这个记录属于哪个 batch

这些都由 RoseDB 自己解释。

## 7. wal 的迭代能力

wal 提供 `Reader` 用于顺序扫描全部日志：

- `NewReader()`
- `NewReaderWithMax(segId)`
- `NewReaderWithStart(position)`

这对 RoseDB 很重要，因为：

- 启动恢复要顺序回放 WAL
- Merge 要扫描旧 segment 中的所有记录

可以说：

> wal 提供“全日志遍历能力”，RoseDB 在此基础上做恢复和压缩。

## 8. wal 的段切换与刷盘

## 8.1 为什么会 rotate

当 active segment 快写满时，wal 会：

1. `Sync` 当前 active segment
2. 打开新 segment
3. 把旧 active 放进 `olderSegments`
4. 把新文件设为新的 active

这样后续写入就始终追加在当前 active segment。

## 8.2 `Sync` 和 `BytesPerSync`

`Options` 里有两个和持久化强度相关的参数：

- `Sync`
  每次写完都尽快同步到底层磁盘
- `BytesPerSync`
  累积写到一定字节数后再做一次 `fsync`

这两个参数是在 wal 层生效的，RoseDB 只是把自己的配置透传进去。

## 9. wal 在 RoseDB 里的落点

## 9.1 数据主日志 `dataFiles`

在 RoseDB 里：

- `dataFiles *wal.WAL`
  负责真实业务数据 `.SEG` 文件

所有 Put/Delete/TTL/Persist 等最终都会编码成 `LogRecord` 并写入这里。

## 9.2 Hint 文件 `hintFile`

Merge 后 RoseDB 会再打开一个独立 wal：

- 文件扩展名是 `.HINT`
- 内容不是 value 本体，而是 `key + ChunkPosition`

作用是：

- 下次启动时优先恢复索引
- 避免每次都完整回放历史 `.SEG`

## 9.3 Merge 完成标记 `MERGEFIN`

RoseDB 还会借助 wal 风格的文件组织方式维护：

- `.MERGEFIN`

它用来标记：

- merge 已经覆盖到哪个 segment id

这样启动时就知道：

- 哪些旧 segment 已经可以通过 Hint 直接跳过

## 10. RoseDB 在 wal 之上补的语义

这是复习时最容易搞混的地方。

### wal 原生提供

- append-only segment 文件
- block/chunk 切分
- CRC 校验
- `ChunkPosition`
- 单条写、批量写
- 顺序遍历
- segment 旋转
- 刷盘控制

### RoseDB 额外补充

- `LogRecord` 编解码
- `Type=Normal/Deleted/BatchFinished`
- `BatchId`
- `Expire`
- 内存索引
- 根据批次完成标记恢复索引
- Merge 压缩
- Hint 加速恢复

所以可以这么记：

> wal 只负责“运输字节”，RoseDB 负责“解释语义”。

## 11. 端到端流程：wal 在 RoseDB 中怎么参与

## 11.1 写入

```mermaid
flowchart TD
    A["db.Put"] --> B["Batch.Put"]
    B --> C["encodeLogRecord"]
    C --> D["wal.PendingWrites"]
    D --> E["wal.WriteAll"]
    E --> F["返回 ChunkPosition"]
    F --> G["index.Put(key, pos)"]
```

## 11.2 读取

```mermaid
flowchart TD
    A["db.Get(key)"] --> B["index.Get(key)"]
    B --> C["ChunkPosition"]
    C --> D["wal.Read(pos)"]
    D --> E["decodeLogRecord"]
    E --> F["检查 deleted / expired"]
    F --> G["返回 value"]
```

## 11.3 启动恢复

```mermaid
flowchart TD
    A["Open"] --> B["loadIndexFromHintFile"]
    B --> C["loadIndexFromWAL"]
    C --> D["wal.NewReader"]
    D --> E["逐条解码 LogRecord"]
    E --> F["按 BatchId 暂存或提交"]
    F --> G["重建 index"]
```

## 11.4 Merge

```mermaid
flowchart TD
    A["db.Merge"] --> B["wal.OpenNewActiveSegment"]
    B --> C["冻结旧 segment 范围"]
    C --> D["wal.NewReaderWithMax(prevActiveSegId)"]
    D --> E["筛选最新有效记录"]
    E --> F["写入 mergeDB.dataFiles"]
    F --> G["写入 mergeDB.hintFile"]
```

## 12. 为什么 RoseDB 要引入 wal，而不是自己直接用文件 I/O

原因主要有三点：

1. 职责分离
   RoseDB 可以专注在 KV 语义，不必重复实现 segment、chunk、CRC、reader 等底层细节。

2. 降低实现复杂度
   直接对文件做随机管理会让 DB 逻辑和磁盘细节强耦合；而 wal 已经把这些通用机制抽象掉了。

3. 便于扩展
   RoseDB 后续只要继续基于 `ChunkPosition` 和 `Reader` 就能实现 Merge、Hint、恢复等能力。

## 13. 复习时建议重点记住的 5 句话

1. wal 是通用的 append-only 磁盘日志组件，不是完整数据库。
2. wal 通过 `ChunkPosition` 让上层可以按位置回读数据。
3. RoseDB 用 `LogRecord` 让 wal 里的字节拥有 KV 语义。
4. RoseDB 的内存索引保存的是 `key -> ChunkPosition`，不是 `key -> value`。
5. Hint、Merge、启动回放，都是建立在 wal 的顺序遍历和按位置读取能力之上的。

