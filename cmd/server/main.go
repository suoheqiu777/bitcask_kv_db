package main

import (
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	rosedb "github.com/suoheqiu777/bitcask_kv_db/v2"
)

func main() {
	dataDir := os.Getenv("ROSEDB_DIR")
	if dataDir == "" {
		dataDir = "/data"
	}

	opts := rosedb.DefaultOptions
	opts.DirPath = dataDir

	db, err := rosedb.Open(opts)
	if err != nil {
		log.Fatalf("open db: %v", err)
	}
	defer db.Close()

	// 示例：PutMulti 然后 GetMulti
	if err := db.PutMulti(map[string][]byte{
		"hello": []byte("rosedb"),
		"env":   []byte(dataDir),
	}); err != nil {
		log.Fatalf("PutMulti: %v", err)
	}

	vals, err := db.GetMulti([][]byte{[]byte("hello"), []byte("env")})
	if err != nil {
		log.Fatalf("GetMulti: %v", err)
	}
	for k, v := range vals {
		fmt.Printf("%s => %s\n", k, v)
	}

	stat := db.Stat()
	fmt.Printf("keys=%d  disk=%d bytes\n", stat.KeysNum, stat.DiskSize)

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	log.Println("rosedb server running, press Ctrl+C to stop")
	<-quit
	log.Println("shutting down")
}
