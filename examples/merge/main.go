package main

import (
	"runtime"

	"github.com/suoheqiu777/bitcask_kv_db/v2"
	"github.com/suoheqiu777/bitcask_kv_db/v2/utils"
)

// 此文件展示如何使用 rosedb 的 Merge 功能
// Merge 用于合并数据库中的数据文件
// 建议在数据库不忙时使用

func main() {
	// 指定选项
	options := rosedb.DefaultOptions
	sysType := runtime.GOOS
	if sysType == "windows" {
		options.DirPath = "C:\\rosedb_merge"
	} else {
		options.DirPath = "/tmp/rosedb_merge"
	}

	// 打开数据库
	db, err := rosedb.Open(options)
	if err != nil {
		panic(err)
	}
	defer func() {
		_ = db.Close()
	}()

	// 写入一些数据
	for i := 0; i < 100000; i++ {
		_ = db.Put(utils.GetTestKey(i), utils.RandomValue(128))
	}
	// 删除一些数据
	for i := 0; i < 100000/2; i++ {
		_ = db.Delete(utils.GetTestKey(i))
	}

	// 然后合并数据文件
	// 所有无效数据将被移除，有效数据将被合并到新的数据文件中
	_ = db.Merge(true)
}
