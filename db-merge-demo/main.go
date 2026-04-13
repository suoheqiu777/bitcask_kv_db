package main

import (
	"bytes"
	"flag"
	"fmt"
	"os"
	"path/filepath"

	"github.com/suoheqiu777/bitcask_kv_db/v2"
)

func main() {
	var (
		dir       = flag.String("dir", filepath.Join(os.TempDir(), "rosedb_merge_demo"), "db dir")
		mode      = flag.String("mode", "overwrite", "mode: overwrite|delete")
		n         = flag.Int("n", 100000, "number of keys")
		repeat    = flag.Int("repeat", 10, "overwrite repeat times")
		valueSize = flag.Int("value-size", 128, "value size in bytes")
	)
	flag.Parse()

	_ = os.RemoveAll(*dir)

	opts := rosedb.DefaultOptions
	opts.DirPath = *dir

	db, err := rosedb.Open(opts)
	if err != nil {
		panic(err)
	}
	defer func() {
		_ = db.Close()
	}()

	value := bytes.Repeat([]byte("v"), *valueSize)

	switch *mode {
	case "overwrite":
		for i := 0; i < *n; i++ {
			key := []byte(fmt.Sprintf("merge-key-%09d", i))
			for j := 0; j < *repeat; j++ {
				if err := db.Put(key, append(value, byte(j))); err != nil {
					panic(err)
				}
			}
		}
	case "delete":
		for i := 0; i < *n; i++ {
			key := []byte(fmt.Sprintf("merge-key-%09d", i))
			if err := db.Put(key, value); err != nil {
				panic(err)
			}
		}
		for i := 0; i < *n; i += 2 {
			key := []byte(fmt.Sprintf("merge-key-%09d", i))
			if err := db.Delete(key); err != nil {
				panic(err)
			}
		}
	default:
		panic("unsupported mode")
	}

	beforeSize, err := dirSize(*dir)
	if err != nil {
		panic(err)
	}

	if err := db.Merge(true); err != nil {
		panic(err)
	}

	afterSize, err := dirSize(*dir)
	if err != nil {
		panic(err)
	}

	reduction := 0.0
	if beforeSize > 0 {
		reduction = float64(beforeSize-afterSize) / float64(beforeSize) * 100
	}

	fmt.Printf("mode=%s n=%d before=%d after=%d reduction=%.2f%%\n",
		*mode, *n, beforeSize, afterSize, reduction)
}

func dirSize(root string) (int64, error) {
	var size int64
	err := filepath.Walk(root, func(_ string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if !info.IsDir() {
			size += info.Size()
		}
		return nil
	})
	return size, err
}
