
# RoseDB 学习与面试准备总画布

## 1 目标
准备 Go 后端暑期实习，通过深入理解开源 KV 存储引擎 RoseDB 来提升项目深度与系统设计能力。

每日投入时间：4–5 小时
学习周期：约 2 周

目标：
- 吃透 RoseDB 核心架构
- 能从系统角度讲清写入 / 读取 / 恢复 / merge
- 能回答面试深挖问题
- 在简历中形成可信的项目经验

---

# 2 项目整体架构

RoseDB 核心结构：

WAL + 内存索引

写入流程：
client -> WAL append -> 更新 index

读取流程：
client -> index -> WAL -> value

启动恢复：
restart -> scan WAL -> rebuild index

压缩：
merge -> 重写有效记录

---

# 3 核心模块

## record.go
作用：定义 WAL 日志记录格式

核心结构：
logRecord

字段：
- key
- value
- type

核心功能：
- 编码记录
- 解码记录

---

## batch.go
作用：实现批量写入

核心思想：
批量写入必须保证原子性

实现方式：
写入多条 record
最后写入 BatchFinished

恢复时：
只有存在 finished record 该 batch 才生效

---

## db.go
数据库主入口

核心职责：
- 管理 WAL 文件
- 管理内存索引
- 写入数据
- 读取数据
- 启动恢复

关键流程：
Open
Put
Get
Delete

---

## merge.go
作用：压缩 WAL

原因：
WAL append-only 会产生旧版本数据

Merge 逻辑：
扫描旧 WAL
判断是否为当前有效记录
写入新 WAL
生成 hint 文件

---

## index.go
作用：抽象索引接口

实现：
BTree

保存：
key -> position

---

## iterator.go
作用：实现数据库遍历

流程：
iterator -> index -> WAL -> value

---

# 4 关键设计思想

## 1 append-only
所有写入只追加

优点：
顺序写
恢复简单

---

## 2 index 不存 value
只保存位置

key -> position

减少内存占用

---

## 3 index 可重建
日志是事实来源

启动时扫描 WAL
重建 index

---

## 4 merge 清理历史
只保留最新记录

减少磁盘占用
加快恢复

---

# 5 面试重点

必须能讲清楚：

1 为什么使用 WAL
2 为什么 index 不存 value
3 batch 为什么需要 finish record
4 merge 为什么要判断最新记录
5 hint 文件作用
6 启动恢复流程
7 append-only 的 trade-off

---

# 6 简历项目经验

项目名称：
RoseDB 开源 KV 存储引擎主链路分析与实践

技术栈：
Go / WAL / BTree / KV Storage

项目描述：
基于开源 KV 存储引擎 RoseDB，对其写入、恢复和日志压缩三条核心链路进行系统分析，理解追加写日志架构、内存索引设计和数据库恢复机制。

项目要点：
- 梳理数据库写入流程，从日志追加写入到内存索引更新的完整路径
- 分析批量写入的原子性实现，通过结束标记保证崩溃恢复后的整体可见性
- 分析数据库启动恢复流程，理解通过扫描 WAL 重建内存索引的机制
- 分析日志压缩流程，理解如何筛选有效记录并生成 hint 文件加速恢复

---

# 7 面试回答框架

介绍项目：
这是一个基于 WAL 的嵌入式 KV 存储引擎

核心结构：
WAL + 内存索引

写入：
append WAL -> 更新 index

读取：
index -> WAL

恢复：
scan WAL -> rebuild index

压缩：
merge 重写有效数据

---

# 8 学习成果

通过源码分析理解了单机 KV 存储引擎核心设计，包括：

- WAL 日志结构
- 内存索引设计
- 崩溃恢复机制
- 日志压缩机制

为 Go 后端存储类系统设计打下基础
