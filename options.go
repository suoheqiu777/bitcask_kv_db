package rosedb

import (
	"math/rand"
	"os"
	"path/filepath"
	"strconv"
	"time"
)

// Options 指定打开数据库的选项
type Options struct {
	// DirPath 指定存储 WAL segment 文件的目录路径
	DirPath string

	// SegmentSize 指定每个 segment 文件的最大大小（字节）
	SegmentSize int64

	// Sync 是否通过操作系统缓冲区同步写入到底层磁盘
	// 设置 sync 是单个写操作持久性的必要条件，但也会导致写入速度变慢
	//
	// 如果为 false，并且机器崩溃，则某些最近的写入可能会丢失
	// 请注意，如果只是进程崩溃（机器没有崩溃），则不会丢失任何写入
	//
	// 换句话说，Sync 为 false 的语义与写入系统调用相同
	// Sync 为 true 表示写入后跟 fsync
	Sync bool

	// BytesPerSync 指定调用 fsync 之前写入的字节数
	BytesPerSync uint32

	// WatchQueueSize watch 队列的缓存长度
	// 如果大小大于 0，则表示启用 watch 功能
	WatchQueueSize uint64

	// AutoMergeEnable 启用自动合并
	// 当 cron 表达式满足条件时会触发自动合并
	// cron 表达式遵循标准 cron 表达式格式
	// 例如 "0 0 * * *" 表示每天 00:00:00 执行合并
	// 它还可选地支持秒字段
	// 启用秒字段时，cron 表达式如下所示："0/10 * * * * *"（每 10 秒）
	// 启用自动合并后，合并完成时会关闭并重新打开数据库
	// 不要将此计划设置得太频繁，否则会影响性能
	// 请参阅 https://en.wikipedia.org/wiki/Cron
	AutoMergeCronExpr string
}

// BatchOptions 指定创建批处理的选项
type BatchOptions struct {
	// Sync 与 Options.Sync 具有相同的语义
	Sync bool
	// ReadOnly 指定批处理是否为只读
	ReadOnly bool
}

// IteratorOptions 定义创建新迭代器的配置选项
type IteratorOptions struct {
	// Prefix 指定用于过滤的键前缀。如果设置，迭代器将只遍历以该前缀开头的键
	// 默认为空（不进行过滤）
	Prefix []byte

	// Reverse 确定遍历顺序。如果为 true，迭代器将以降序遍历
	// 默认为 false（升序）
	Reverse bool

	// ContinueOnError 确定迭代器在迭代期间如何处理错误
	// 如果为 true，迭代器将记录错误并继续处理下一条记录
	// 如果为 false，当发生错误时迭代器将停止并变为无效
	ContinueOnError bool
}

const (
	B  = 1
	KB = 1024 * B
	MB = 1024 * KB
	GB = 1024 * MB
)

var DefaultOptions = Options{
	DirPath:           tempDBDir(),
	SegmentSize:       1 * GB,
	Sync:              false,
	BytesPerSync:      0,
	WatchQueueSize:    0,
	AutoMergeCronExpr: "",
}

var DefaultBatchOptions = BatchOptions{
	Sync:     true,
	ReadOnly: false,
}

var DefaultIteratorOptions = IteratorOptions{
	Prefix:          nil,
	Reverse:         false,
	ContinueOnError: false,
}

var nameRand = rand.NewSource(time.Now().UnixNano())

func tempDBDir() string {
	return filepath.Join(os.TempDir(), "rosedb-temp"+strconv.Itoa(int(nameRand.Int63())))
}
