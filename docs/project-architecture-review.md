# RoseDB 项目整体架构与模块流程复习

本文面向“复习项目实现”的目标来写，不追求面面俱到，而是优先把系统怎么组织、模块怎么协作、关键流程怎么跑通讲清楚。

## 1. 项目定位

RoseDB 是一个基于 Bitcask 思想实现的轻量级嵌入式 KV 存储引擎，核心设计可以概括为：

- 磁盘层使用 append-only WAL 顺序写入，保证写路径简单且高吞吐。
- 内存层维护 `key -> ChunkPosition` 的 B-Tree 索引，保证按 key 快速定位。
- 启动时通过 `hint + WAL` 回放重建内存索引。
- 通过 tombstone、TTL、Merge 解决删除、过期和日志膨胀问题。

一句话理解：

> RoseDB 把“数据本体”放在 WAL 段文件中，把“最新位置”放在内存索引中，用启动恢复和后台 Merge 保证长期可用。

## 2. 总体架构图

```mermaid
flowchart TD
    A["业务调用 Put/Get/Delete/Scan"] --> B["DB 层<br/>db.go"]
    B --> C["Batch 层<br/>batch.go"]
    C --> D["LogRecord 编码<br/>record.go"]
    D --> E["WAL 段文件<br/>.SEG / github.com/rosedblabs/wal"]
    C --> F["内存索引<br/>index/ B-Tree"]
    F --> G["ChunkPosition"]
    G --> E
    B --> H["Iterator / Range Scan"]
    B --> I["TTL / Persist / Expire"]
    B --> J["Watcher 事件队列"]
    B --> K["Merge 压缩"]
    K --> L["Merge 目录 + Hint 文件"]
    L --> B
```

## 3. 目录与模块职责

| 模块 | 主要文件 | 作用 |
| --- | --- | --- |
| 数据库入口层 | `db.go` | 定义 `DB`、负责打开数据库、基础 API、扫描、TTL、恢复、统计等 |
| 批处理层 | `batch.go` | 封装原子写入、读写锁控制、提交/回滚、批量语义 |
| 记录编解码 | `record.go` | 定义 `LogRecord` 格式、编码/解码、Hint 记录编码 |
| 索引层 | `index/index.go` `index/btree.go` | 抽象 `Indexer` 接口，并用内存 B-Tree 实现 |
| 迭代器 | `iterator.go` | 封装按顺序、倒序、前缀过滤的记录遍历 |
| 事件通知 | `watch.go` | 在写入后把变更事件投递到 ring queue |
| 日志压缩 | `merge.go` | 合并旧段、生成 Hint、替换旧文件、辅助快速重启 |
| 配置项 | `options.go` | 定义 DB、Batch、Iterator 的配置 |
| 工具函数 | `utils/` | 测试 key/value 生成、哈希、文件辅助 |
| 示例与测试 | `examples/` `*_test.go` | 展示用法、覆盖功能与性能行为 |

## 4. 核心数据结构

### 4.1 `DB`

`DB` 是系统总控对象，核心字段有：

- `dataFiles *wal.WAL`
  用于保存真正的数据日志文件，即 `.SEG` 段文件。
- `hintFile *wal.WAL`
  Merge 后生成的 `.HINT` 文件，用于启动时快速恢复索引。
- `index index.Indexer`
  内存索引，当前实现是 B-Tree。
- `fileLock *flock.Flock`
  防止多个进程同时打开同一个数据库目录。
- `batchPool / recordPool`
  复用对象，降低频繁分配带来的 GC 压力。
- `watchCh / watcher`
  负责把写入变更异步暴露给上层。
- `cronScheduler`
  支持自动 Merge。

### 4.2 `Batch`

`Batch` 是 RoseDB 写路径的关键封装：

- 维护当前批次的 `pendingWrites`
- 通过 `BatchId + BatchFinished` 实现原子批量提交
- 在 `Commit` 中统一写 WAL、统一更新索引
- 用读写锁区分只读批次和写批次

注意：

- 它支持原子批量提交，但不是完整关系型事务。
- 单条 `db.Put / db.Delete / db.Get` 底层也会走一个轻量 `Batch`。

### 4.3 `LogRecord`

`LogRecord` 是 RoseDB 存在 WAL 中的逻辑记录格式，字段包括：

- `Key`
- `Value`
- `Type`
- `BatchId`
- `Expire`

它是 RoseDB 加在底层 wal 之上的“业务记录格式”。底层 wal 只知道字节块，不知道 TTL、删除、批次完成这些业务语义。

### 4.4 `Indexer`

索引层只关心：

- `key -> ChunkPosition`

当前采用 B-Tree 的好处是：

- 支持按 key 排序
- 支持范围扫描
- 支持前缀遍历时的有序基础

### 4.5 `Iterator`

`Iterator` 是对索引迭代器的再封装，额外负责：

- 根据位置去 WAL 里取出真实 value
- 过滤前缀
- 跳过 tombstone
- 跳过已过期记录

### 4.6 `Watcher`

Watcher 本质是一个内存 ring queue：

- 写操作完成后投递 `Event`
- 后台 goroutine 把事件送入 `watchCh`
- 上层业务可以订阅变更流

## 5. 核心流程

## 5.1 启动流程 `Open`

`Open` 是项目最重要的入口，流程如下：

```mermaid
flowchart TD
    A["Open(options)"] --> B["检查参数 checkOptions"]
    B --> C["创建数据目录"]
    C --> D["加文件锁 FLOCK"]
    D --> E["检测并加载 merge 结果"]
    E --> F["初始化 DB 结构体"]
    F --> G["打开 dataFiles WAL"]
    G --> H["loadIndexFromHintFile"]
    H --> I["loadIndexFromWAL"]
    I --> J["初始化 Watcher"]
    J --> K["初始化 AutoMerge cron"]
```

几个关键点：

- 如果有未完成或已完成的 Merge 目录，会先调用 `loadMergeFiles` 整理磁盘状态。
- 启动恢复优先读 `.HINT`，再读未被 Hint 覆盖的 `.SEG`。
- 内存索引不是持久化保存的，而是启动时重建。

## 5.2 写入流程 `Put/Delete/PutWithTTL`

以 `db.Put` 为例：

```mermaid
sequenceDiagram
    participant User as 业务代码
    participant DB as DB
    participant Batch as Batch
    participant WAL as dataFiles(WAL)
    participant Index as B-Tree Index

    User->>DB: Put(key, value)
    DB->>Batch: 从 batchPool 获取批次并 init
    Batch->>Batch: 生成/复用 LogRecord
    Batch->>WAL: PendingWrites(编码后的记录)
    Batch->>WAL: PendingWrites(BatchFinished)
    Batch->>WAL: WriteAll()
    Batch->>WAL: 可选 Sync()
    Batch->>Index: Put/Delete 最新位置
    Batch->>DB: 可选投递 Watch 事件
    DB-->>User: 返回结果
```

这里最关键的设计是：

1. 所有修改先变成 `LogRecord`
2. 每个批次写完后，会额外写入一条 `LogRecordBatchFinished`
3. 只有启动恢复时遇到 `BatchFinished`，该批次里的记录才会真正应用到索引

这就是 RoseDB 批量原子提交的核心。

## 5.3 读取流程 `Get`

读取流程非常短：

1. 先查 `pendingWrites`
   如果当前批次里已经改过这个 key，优先返回批次内视图。
2. 再查内存索引 `index.Get(key)`
3. 拿到 `ChunkPosition` 后调用 `dataFiles.Read(position)`
4. 解码出 `LogRecord`
5. 判断是否被删除、是否已过期
6. 返回 value

这个过程体现了 Bitcask 风格的典型特点：

- 内存里只放 key 和位置
- 真正的 value 放在磁盘日志中
- 读路径通常只需要一次索引查询 + 一次日志读取

## 5.4 批处理提交流程 `Batch.Commit`

`Commit` 是项目中最关键的函数之一，可以重点复习：

1. 检查批次状态
2. 为当前批次生成唯一 `BatchId`
3. 把所有 `pendingWrites` 编码进 wal pending buffer
4. 追加一条 `BatchFinished` 记录
5. 调用底层 `WriteAll()` 一次性写入
6. 如果需要则 `Sync()`
7. 遍历提交结果，更新内存索引
8. 发送 watch 事件
9. 把 record 放回对象池

这说明：

- 磁盘写入是先于索引更新的
- 索引始终代表“已经成功写入 WAL 的最新状态”

## 5.5 启动恢复流程 `loadIndexFromWAL`

启动恢复时并不是简单把所有记录都塞进索引，而是分批处理：

1. 遍历 WAL 中所有 chunk
2. 把普通记录先按 `BatchId` 暂存到 `indexRecords`
3. 遇到 `BatchFinished` 时，才把该 `BatchId` 下的记录应用到索引
4. 删除记录会从索引中移除 key
5. 过期记录不会放入索引

这个设计保证了：

- 进程如果在批次中间崩溃，没有结束标记的半批数据不会污染索引

## 5.6 范围查询与迭代流程

RoseDB 的扫描是“索引有序遍历 + WAL 回读”的组合：

1. B-Tree 按 key 顺序遍历出位置
2. 对于每个位置，从 WAL 读出真实记录
3. 过滤 tombstone 和 expired 记录
4. 返回 key/value 或只返回 key

支持的能力包括：

- 全量升序/降序遍历
- 范围扫描
- `>= key` / `<= key`
- 前缀扫描
- 迭代器 `Seek`

其中：

- `AscendKeys / DescendKeys` 更轻，只扫 key
- `Ascend / Iterator.Item()` 会回读 value，成本更高

## 5.7 过期清理流程 `DeleteExpiredKeys`

过期数据不是到时间自动从 WAL 中物理删除，而是：

- 逻辑上通过 `Expire` / `PutWithTTL` 写入过期时间
- 读取时检查 TTL
- 定期调用 `DeleteExpiredKeys` 从索引中清掉已过期 key
- 最终由 Merge 把旧的无效日志真正压缩掉

`DeleteExpiredKeys` 采用了“分批 100 条 + 游标”的扫描方式，避免一次性长时间阻塞整个数据库。

## 5.8 Merge 流程

Merge 是项目中另一个必须掌握的流程。

```mermaid
flowchart TD
    A["触发 Merge"] --> B["旋转 active segment"]
    B --> C["冻结旧 segment 范围"]
    C --> D["创建 mergeDB 目录"]
    D --> E["遍历旧 WAL 数据"]
    E --> F["只复制最新且有效的 Normal 记录"]
    F --> G["写入 merge 目录的数据文件"]
    G --> H["写入 Hint 文件"]
    H --> I["写入 MERGEFIN 标记"]
    I --> J["替换原目录文件"]
    J --> K["重建索引"]
```

为什么要先旋转 active segment：

- 给 Merge 划定一个稳定边界
- 让旧文件只读，新的写入进入新段
- 避免前台写请求和压缩任务同时操作同一段文件

Merge 结束后：

- 数据文件更紧凑
- 启动恢复可以优先走 Hint
- 旧的无效记录被清掉

## 6. 模块之间的边界

可以用一句话记忆每层职责：

- `db.go`
  对外 API 和流程编排层
- `batch.go`
  写入原子性和锁控制层
- `record.go`
  业务记录格式层
- `index/`
  内存定位层
- `wal`
  磁盘段文件读写层
- `merge.go`
  存量数据整理层
- `iterator.go`
  顺序访问层
- `watch.go`
  变更通知层

一个很重要的边界是：

> wal 不知道 TTL、删除、批次完成这些业务语义；这些语义全部由 RoseDB 自己的 `LogRecord` 和恢复逻辑提供。

## 7. 关键设计点

### 7.1 为什么数据和索引分离

因为这样可以兼顾：

- 顺序写日志的高吞吐
- 基于内存索引的快速定位

代价是：

- 索引要常驻内存
- 启动时需要恢复索引

### 7.2 为什么删除只是写 tombstone

因为 append-only 日志不适合原地删改。

删除时只需要：

- 写一条删除记录
- 更新索引移除 key

真正的空间回收留给 Merge。

### 7.3 为什么 TTL 只是逻辑过期

因为这样实现简单，写路径不需要做复杂的定时任务协调。

当前方案是：

- 写入时记录过期时间
- 读时判定是否过期
- 清理索引时批量移除
- Merge 时回收空间

## 8. 推荐复习顺序

如果要重新把项目吃透，建议按下面顺序看源码：

1. `options.go`
2. `record.go`
3. `index/index.go` 和 `index/btree.go`
4. `db.go` 的 `Open / Put / Get / Delete / loadIndexFromWAL`
5. `batch.go` 的 `Put / Get / Commit`
6. `iterator.go`
7. `merge.go`
8. `watch.go`

## 9. 面试时可以怎么概括

可以把 RoseDB 概括为：

> 这是一个基于 append-only WAL 和内存 B-Tree 索引实现的嵌入式 KV 存储引擎。写入走顺序日志，读取通过索引定位到日志位置；通过 `BatchId + BatchFinished` 保证批量提交的原子性，通过启动回放重建索引，通过 Merge 压缩无效记录并生成 Hint 文件优化恢复速度。

