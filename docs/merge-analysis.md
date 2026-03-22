# merge.go 代码解析

## 1. Merge 的作用

merge 用于压缩 WAL 中的历史记录，只保留当前仍然有效的数据。

示例：

原 WAL：

```
a=1
a=2
a=3
b=1
b=2
```

index 中：

```
a -> pos3
b -> pos5
```

merge 后：

```
a=3
b=2
```

作用：

- 删除被覆盖的旧版本记录
- 删除已过期记录
- 减小 WAL 体积
- 加快启动恢复速度

---

# 2. Merge 整体流程

Merge 的主流程：

```
Merge()
↓
doMerge()
↓
旋转 active segment
↓
创建 mergeDB
↓
扫描旧 WAL
↓
拷贝仍然有效的记录
↓
写 hint 文件
↓
写 merge finished 文件
↓
替换旧数据文件
↓
重新加载 index
```

---

# 3. Merge() 函数

函数：

```
func (db *DB) Merge(reopenAfterDone bool)
```

流程：

```
1 调用 doMerge()
2 如果 reopenAfterDone == false
    直接返回
3 关闭当前数据文件
4 loadMergeFiles() 替换旧文件
5 重新 open WAL
6 重新创建 index
7 重新 loadIndex()
```

本质：

```
Merge(true) = merge完成后重新启动数据库
```

---

# 4. doMerge() 核心流程

doMerge 才是真正执行 merge 的函数。

主要步骤：

```
1 检查 merge 状态
2 记录当前 active segment
3 打开新的 active segment
4 创建 mergeDB
5 扫描旧 WAL
6 判断记录是否仍然有效
7 写入 mergeDB 的 WAL
8 写入 hint 文件
9 写 merge finished 文件
```

---

# 5. 防止多个 merge 同时执行

代码逻辑：

```
if mergeRunning == true
    return error
```

实现方式：

```
atomic.LoadUint32(&db.mergeRunning)
atomic.StoreUint32(&db.mergeRunning)
```

保证：

```
同一时间只能有一个 merge 运行
```

---

# 6. 旋转 active segment

代码逻辑：

```
prevActiveSegId := db.dataFiles.ActiveSegmentID()
db.dataFiles.OpenNewActiveSegment()
```

作用：

```
旧 segment    -> merge 处理
新 segment    -> 接收新写入
```

效果：

```
merge 只处理历史数据
新写入不会影响 merge
```

---

# 7. 创建 mergeDB

函数：

```
openMergeDB()
```

流程：

```
1 创建 merge 目录
2 删除旧 merge 目录
3 复制 DB options
4 关闭 Sync
5 Open 新数据库
6 打开 hintFile
```

merge 目录：

```
原目录
/data/db

merge目录
/data/db-merge
```

mergeDB 中包含：

```
mergeDB.dataFiles
mergeDB.hintFile
```

---

# 8. 扫描旧 WAL

代码：

```
reader := db.dataFiles.NewReaderWithMax(prevActiveSegId)

for {
    chunk, position, err := reader.Next()
}
```

含义：

```
只扫描 prevActiveSegId 之前的 segment
```

不会扫描：

```
新的 active segment
```

---

# 9. 判断记录是否有效

第一层过滤：

```
record.Type == LogRecordNormal
```

第二层过滤：

```
record 未过期
```

第三层过滤：

```
db.index 当前仍然指向这条记录
```

代码逻辑：

```
indexPos := db.index.Get(record.Key)

if indexPos != nil &&
   positionEquals(indexPos, position)
```

说明：

```
只有 index 中记录的位置
等于当前 WAL 位置
才说明它是最新记录
```

---

# 10. positionEquals

函数：

```
positionEquals(a, b)
```

比较：

```
SegmentId
BlockNumber
ChunkOffset
```

目的：

```
判断 WAL 位置是否相同
```

---

# 11. 写入 mergeDB

有效记录会被重写到 mergeDB。

代码：

```
record.BatchId = mergeFinishedBatchID
mergeDB.dataFiles.Write(encodeLogRecord(record))
```

说明：

```
merge后的记录
BatchId = 0
```

原因：

```
merge生成的数据不属于普通 batch
```

---

# 12. hint 文件生成

代码：

```
mergeDB.hintFile.Write(
    encodeHintRecord(key, newPosition)
)
```

hint 文件保存：

```
key -> position
```

作用：

```
启动时快速恢复 index
```

恢复时：

```
loadIndexFromHintFile()
```

流程：

```
读取 hint
↓
db.index.Put(key, position)
```

不需要扫描 WAL。

---

# 13. merge finished 文件

merge 完成后会写：

```
merge finished file
```

内容：

```
prevActiveSegId
```

作用：

```
记录 merge 覆盖到哪个 segment
```

用途：

```
1 启动时跳过已 merge 的 segment
2 判断 merge 是否完整
```

---

# 14. loadMergeFiles()

作用：

```
把 merge 结果替换为正式数据
```

流程：

```
1 检查 merge 目录
2 读取 merge finished
3 删除旧 segment 文件
4 移动 merge 新文件
5 移动 hint 文件
6 删除 merge 目录
```

替换过程：

```
data-merge
↓
move
↓
data
```

---

# 15. merge 完整流程

```
旧 WAL
a=1
a=2
a=3
b=1
b=2

扫描 WAL
↓
只保留 index 指向记录
↓
写入 merge WAL
↓
生成 hint
↓
写 merge finished
↓
替换旧 WAL
```

结果：

```
a=3
b=2
```

---

# 16. merge 与 index 的关系

merge 判断有效记录的依据：

```
db.index
```

index 保存：

```
key -> 最新 WAL position
```

merge 只复制：

```
index 当前指向的记录
```

---

# 17. merge 与启动恢复

启动恢复流程：

```
Open()
↓
loadMergeFiles()
↓
loadIndexFromHintFile()
↓
loadIndexFromWAL()
```

说明：

```
hint 恢复大部分 index
WAL 扫描补充剩余记录
```

---

# 18. merge 的核心思想

```
扫描旧 WAL
↓
根据 index 判断有效记录
↓
重写有效记录
↓
生成 hint
↓
替换旧 WAL
```

---

# 19. merge 的三个关键点

1）merge 前必须旋转 active segment

```
避免 merge 期间新写入数据
```

2）有效记录由 index 决定

```
不是按 key 判断
而是按 WAL position 判断
```

3）hint 文件用于快速恢复 index

```
避免启动时扫描全部 WAL
```