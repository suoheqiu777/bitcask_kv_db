package main

import (
	"bytes"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/suoheqiu777/bitcask_kv_db/v2"
)

func main() {
	var (
		mode      = flag.String("mode", "prepare", "mode: prepare|recover")
		dir       = flag.String("dir", filepath.Join(os.TempDir(), "rosedb_recover_demo"), "db dir")
		n         = flag.Int("n", 100000, "number of records")
		valueSize = flag.Int("value-size", 100, "value size in bytes")
		syncWrite = flag.Bool("sync", false, "enable sync writes")
	)
	flag.Parse()

	switch *mode {
	case "prepare":
		if err := runPrepare(*dir, *n, *valueSize, *syncWrite); err != nil {
			fmt.Printf("prepare failed: %v\n", err)
			os.Exit(1)
		}
	case "recover":
		if err := runRecover(*dir, *n, *syncWrite); err != nil {
			fmt.Printf("recover failed: %v\n", err)
			os.Exit(1)
		}
	default:
		fmt.Printf("unsupported mode: %s\n", *mode)
		os.Exit(1)
	}
}

func runPrepare(dir string, n, valueSize int, syncWrite bool) error {
	_ = os.RemoveAll(dir)

	opts := rosedb.DefaultOptions
	opts.DirPath = dir
	opts.Sync = syncWrite

	db, err := rosedb.Open(opts)
	if err != nil {
		return err
	}

	value := bytes.Repeat([]byte("v"), valueSize)
	start := time.Now()

	for i := 0; i < n; i++ {
		key := genKey(i)
		if err := db.Put(key, value); err != nil {
			return err
		}
	}

	elapsed := time.Since(start)
	fmt.Printf("prepare_done records=%d value_size=%dB duration=%s\n", n, valueSize, elapsed)
	fmt.Println("simulating crash: exit without Close()")

	// 故意不调用 db.Close()，模拟异常退出
	os.Exit(1)
	return nil
}

func runRecover(dir string, n int, syncWrite bool) error {
	opts := rosedb.DefaultOptions
	opts.DirPath = dir
	opts.Sync = syncWrite

	start := time.Now()
	db, err := rosedb.Open(opts)
	elapsed := time.Since(start)
	if err != nil {
		return err
	}
	defer db.Close()

	// 随机校验几个 key，确认恢复成功
	checkIDs := []int{0, n / 2, n - 1}
	okCount := 0
	for _, id := range checkIDs {
		if id < 0 {
			continue
		}
		_, err := db.Get(genKey(id))
		if err == nil {
			okCount++
		}
	}

	fmt.Printf("recover_done records=%d recover_time=%s verified_keys=%d/%d\n",
		n, elapsed, okCount, len(checkIDs))
	return nil
}

func genKey(i int) []byte {
	return []byte(fmt.Sprintf("recover-key-%09d", i))
}
