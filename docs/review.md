# RoseDB 项目总复习笔记

## 1. 项目定位

RoseDB 是一个基于 WAL 的嵌入式 KV 存储引擎。

核心特点：

- 数据写入采用追加写
- 内存中维护索引
- 索引中保存的是 key 到 WAL 位置的映射
- 真实 value 存储在 WAL 中
- 支持 batch 原子提交
- 支持 merge 压缩
- 支持 hint 文件加速恢复

---

## 2. 项目整体架构

整体结构：

```
Client API
   ↓
db.go
   ↓
batch.go
   ↓
record.go
   ↓
WAL
   ↓
index
```

更准确地说：

```
写入：
Batch -> WAL -> index

读取：
index -> WAL -> record

恢复：
WAL -> scan -> index rebuild

压缩：
旧 WAL -> merge -> 新 WAL + hint
```

---

## 3. 核心数据流

### 3.1 写入数据流

```text
Put / Delete / Expire
    ↓
创建 Batch
    ↓
记录放入 pendingWrites
    ↓
Commit()
    ↓
encodeLogRecord
    ↓
写 WAL
    ↓
写 BatchFinished
    ↓
更新 index
```

---

### 3.2 读取数据流

```text
Get(key)
    ↓
先查 batch 内 pendingWrites
    ↓
再查 index
    ↓
得到 WAL position
    ↓
WAL.Read(position)
    ↓
decodeLogRecord
    ↓
返回 value
```

---

### 3.3 启动恢复数据流

```text
Open()
   ↓
openWalFiles()
   ↓
loadIndex()
   ├─ loadIndexFromHintFile()
   └─ loadIndexFromWAL()
           ↓
      rebuild index
```

---

### 3.4 merge 压缩数据流

```text
Merge()
   ↓
rotate active segment
   ↓
扫描旧 WAL
   ↓
判断 live record
   ↓
写入 mergeDB.dataFiles
   ↓
写 hint 文件
   ↓
写 merge finished 文件
   ↓
替换旧文件
   ↓
重新 loadIndex()
```

---

## 4. 各文件作用

## 4.1 record.go

作用：

- 定义 `LogRecord`
- 定义日志记录编码与解码格式
- 定义 `IndexRecord`
- 定义 hint record 编码
- 定义 merge finished record 编码

### 核心结构

```text
LogRecord:
    Key
    Value
    Type
    BatchId
    Expire
```

### 三种核心 Type

- `LogRecordNormal`
- `LogRecordDeleted`
- `LogRecordBatchFinished`

### 编码格式

```text
type | batchId | keySize | valueSize | expire | key | value
```

### 作用总结

record.go 解决的是：

> WAL 中一条业务记录长什么样。

---

## 4.2 batch.go

作用：

- 暂存一组写操作
- 保证一组操作原子提交
- 负责写 WAL 和更新 index

### 核心结构

```text
pendingWrites
pendingWritesMap
buffers
```

### 核心流程

```text
Put/Delete/Expire
    ↓
pendingWrites
    ↓
Commit()
    ↓
记录全部写入 WAL
    ↓
写 BatchFinished
    ↓
更新 index
```

### 原子性来源

恢复时：

- 普通记录先按 `BatchId` 暂存
- 只有遇到 `BatchFinished` 才真正写入 index
- 没有 `BatchFinished` 的 batch 不生效

### 作用总结

batch.go 解决的是：

> 一组修改如何安全、原子地写入数据库。

---

## 4.3 db.go

作用：

- 数据库启动与关闭
- 资源管理
- 打开 WAL
- 加载 index
- 对外 API 封装
- 调用 batch 执行读写

### Open 流程

```text
checkOptions
↓
create dir
↓
file lock
↓
loadMergeFiles
↓
init DB
↓
openWalFiles
↓
loadIndex
↓
return db
```

### loadIndex 流程

```text
loadIndexFromHintFile()
↓
loadIndexFromWAL()
```

### loadIndexFromWAL 核心逻辑

```text
扫描 WAL
↓
普通记录按 BatchId 暂存
↓
遇到 BatchFinished
↓
批量更新 index
```

### db.go 中 API 的本质

`Put/Get/Delete/Exist/Expire/TTL/Persist` 本质上都只是：

```text
从 batchPool 取一个 Batch
↓
调用 batch.go 中的对应方法
↓
Commit 或结束
↓
reset
↓
放回 pool
```

### 作用总结

db.go 解决的是：

> 数据库如何启动、恢复、关闭，以及如何把外部 API 组织成 Batch 流程。

---

## 4.4 merge.go

作用：

- 压缩历史 WAL
- 删除旧版本记录
- 删除已过期记录
- 生成 hint 文件
- 生成 merge finished 文件
- 替换旧 segment

### merge 为什么存在

因为 WAL 是追加写。

例如：

```text
a=1
a=2
a=3
```

实际只有最后一条是有效的。

merge 的目标就是：

> 只保留当前仍然有效的最终记录。

### merge 核心步骤

```text
记录当前 active segment
↓
OpenNewActiveSegment()
↓
创建 mergeDB
↓
扫描旧 segment
↓
判断 live record
↓
写入 mergeDB.dataFiles
↓
写 hintFile
↓
写 merge finished
```

### live record 判定规则

只有同时满足：

- `record.Type == LogRecordNormal`
- 未过期
- `db.index` 当前仍指向这条记录的位置

才会被保留。

### hint 文件作用

保存：

```text
key -> position
```

用于下次启动时快速恢复 index。

### merge finished 文件作用

保存：

```text
merge 覆盖到哪个 segment
```

用于：

- 判断 merge 是否完整
- 启动时跳过已 merge 的旧段

### 作用总结

merge.go 解决的是：

> 如何把旧 WAL 压缩成更小、更干净的新数据文件。

---

## 4.5 index.go

作用：

- 定义内存索引接口
- 抽象 index 的能力

### Indexer 的本质

```text
key -> position
```

### 支持的能力

- Put
- Get
- Delete
- Size
- Ascend / Descend
- Range
- Iterator

### 作用总结

index.go 解决的是：

> 索引层应该提供哪些统一能力。

---

## 4.6 btree.go

作用：

- 使用 `google/btree` 实现 index

### 节点内容

```text
key
position
```

### 排序规则

```text
按 key 的字节序排序
```

### 为什么用 BTree

因为它天然支持：

- 有序遍历
- 范围查询
- seek
- iterator

### 作用总结

btree.go 解决的是：

> 当前 rosedb 的 index 具体是怎么实现的。

---

## 4.7 iterator.go

作用：

- 把 index 的遍历能力升级为数据库记录遍历能力

### 核心思想

index iterator 返回：

```text
key -> position
```

数据库 iterator 需要返回：

```text
key -> value
```

所以 iterator.go 做的是：

```text
遍历 index
↓
拿到 position
↓
去 WAL 读取 record
↓
过滤 deleted / expired
↓
返回 key,value
```

### skipToNext 的作用

不断跳过无效记录，直到找到下一条真正可见的记录。

### 作用总结

iterator.go 解决的是：

> 如何基于 index 和 WAL 实现数据库遍历。

---

## 4.8 watch.go

作用：

- 提供数据变更事件通知

### 本质

- 一个带锁的环形队列
- 保存 Put/Delete 事件
- 后台轮询发送到 channel

### 特点

- 非持久化
- 可能丢事件
- 不是数据库核心逻辑

### 作用总结

watch.go 解决的是：

> 如何把数据变更事件通知给外部使用者。

---

## 5. RoseDB 最核心的 4 个设计点

## 5.1 index 不存 value，只存 position

这是整个项目的核心设计。

```text
index:
key -> WAL position
```

优势：

- index 更小
- value 全部留在磁盘
- merge 时只需要比较 position 就能知道记录是否仍然有效

---

## 5.2 WAL 是 append-only

所有写入都不会原地修改旧数据。

所有修改都是：

```text
追加新记录
```

包括：

- Put
- Delete
- Expire
- Persist

---

## 5.3 BatchFinished 保证原子性

WAL 中的一个完整 batch：

```text
record1
record2
record3
BatchFinished
```

恢复时：

- 只有看到 `BatchFinished`
- 这批记录才真正写入 index

所以：

```text
没有 finished
= 整批不生效
```

---

## 5.4 merge 的 live record 判定依赖 index

merge 不是简单地“读到 normal 就复制”，而是：

```text
当前 index 是否仍指向这条 record 的 WAL 位置
```

只有当前最新版本才会被保留。

---

## 6. 三条主链路（必须会）

## 6.1 写入链路

```text
db.Put
↓
batch.Put
↓
pendingWrites
↓
Commit
↓
encodeLogRecord
↓
WAL.WriteAll
↓
BatchFinished
↓
index.Put
```

---

## 6.2 启动恢复链路

```text
Open
↓
openWalFiles
↓
loadIndex
↓
loadIndexFromHintFile
↓
loadIndexFromWAL
↓
普通记录按 BatchId 暂存
↓
遇到 BatchFinished
↓
写入 index
```

---

## 6.3 merge 链路

```text
Merge
↓
rotate active segment
↓
open mergeDB
↓
scan old WAL
↓
copy live records
↓
write hint
↓
write merge finished
↓
replace old files
↓
reload index
```

---

## 7. 各模块之间的关系

## 写入时

```text
record.go    定义 WAL 中记录格式
batch.go     组织一批写操作并提交
db.go        对外暴露 Put/Delete 等 API
index.go     保存 key -> position
```

## 恢复时

```text
db.go        扫描 WAL，重建 index
record.go    负责 decodeLogRecord
batch.go     通过 BatchFinished 设计间接提供恢复原子性
merge.go     提供 merge 边界与 hint 支持
```

## 压缩时

```text
merge.go     扫描旧 WAL，重写 live records
index.go     提供当前最新 position
record.go    提供 hint / merge-finished 编码
```

---

## 8. 整个项目的一句话总结构

RoseDB 的本质可以总结成一句话：

> 一个基于 append-only WAL 的 KV 存储引擎，内存索引只保存 key 到 WAL 位置的映射，依靠 BatchFinished 保证原子性，依靠 merge 和 hint 维持空间效率与恢复速度。

---

## 9. 最后复习时只看这 8 句话

1. `record.go` 定义 WAL 中一条业务记录的格式。  
2. `batch.go` 负责把一组修改原子地写入 WAL。  
3. `db.go` 负责启动、恢复、关闭和对外 API。  
4. `index.go` 定义 key 到 position 的索引接口。  
5. `btree.go` 用 BTree 实现有序内存索引。  
6. `iterator.go` 通过 index + WAL 实现数据库遍历。  
7. `merge.go` 只保留当前仍然有效的最新记录，并生成 hint。  
8. `watch.go` 只是一个简单事件通知模块，不是数据库核心。  