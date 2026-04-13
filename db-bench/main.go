package main

import (
	"bytes"
	"flag"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/suoheqiu777/bitcask_kv_db/v2"
)

func main() {
	var (
		mode       = flag.String("mode", "put", "bench mode: put|get")
		n          = flag.Int("n", 100000, "total operations")
		c          = flag.Int("c", 8, "concurrency")
		valueSize  = flag.Int("value-size", 100, "value size in bytes")
		preload    = flag.Int("preload", 100000, "preload keys for get mode")
		dir        = flag.String("dir", filepath.Join(os.TempDir(), "rosedb_bench_cli"), "db dir")
		keep       = flag.Bool("keep", false, "keep db dir after benchmark")
		seed       = flag.Int64("seed", time.Now().UnixNano(), "random seed")
		syncWrites = flag.Bool("sync", false, "enable sync writes")
	)
	flag.Parse()

	if *n <= 0 || *c <= 0 || *valueSize <= 0 {
		fmt.Println("invalid arguments: n/c/value-size must be > 0")
		os.Exit(1)
	}

	_ = os.RemoveAll(*dir)

	opts := rosedb.DefaultOptions
	opts.DirPath = *dir
	opts.Sync = *syncWrites

	db, err := rosedb.Open(opts)
	if err != nil {
		fmt.Printf("open db failed: %v\n", err)
		os.Exit(1)
	}
	defer func() {
		_ = db.Close()
		if !*keep {
			_ = os.RemoveAll(*dir)
		}
	}()

	value := bytes.Repeat([]byte("v"), *valueSize)

	switch *mode {
	case "put":
		runPut(db, *n, *c, value)
	case "get":
		if err := preloadData(db, *preload, value); err != nil {
			fmt.Printf("preload failed: %v\n", err)
			os.Exit(1)
		}
		runGet(db, *n, *c, *preload, *seed)
	default:
		fmt.Printf("unsupported mode: %s\n", *mode)
		os.Exit(1)
	}
}

func runPut(db *rosedb.DB, totalOps, concurrency int, value []byte) {
	var counter uint64
	start := time.Now()

	var wg sync.WaitGroup
	wg.Add(concurrency)

	for worker := 0; worker < concurrency; worker++ {
		go func() {
			defer wg.Done()
			for {
				i := int(atomic.AddUint64(&counter, 1)) - 1
				if i >= totalOps {
					return
				}
				key := genKey(i)
				if err := db.Put(key, value); err != nil {
					fmt.Printf("put failed at %d: %v\n", i, err)
					os.Exit(1)
				}
			}
		}()
	}

	wg.Wait()
	elapsed := time.Since(start)

	throughput := float64(totalOps) / elapsed.Seconds()
	avgLatencyMs := elapsed.Seconds() * 1000 / float64(totalOps)

	fmt.Printf("mode=put\n")
	fmt.Printf("cpu=%d\n", runtime.NumCPU())
	fmt.Printf("total_ops=%d\n", totalOps)
	fmt.Printf("concurrency=%d\n", concurrency)
	fmt.Printf("value_size=%dB\n", len(value))
	fmt.Printf("duration=%s\n", elapsed)
	fmt.Printf("throughput=%.2f ops/s\n", throughput)
	fmt.Printf("avg_latency=%.6f ms/op\n", avgLatencyMs)
}

func runGet(db *rosedb.DB, totalOps, concurrency, keyspace int, seed int64) {
	latencies := make([]int64, totalOps)
	var opCounter uint64
	var latIdx uint64

	startAll := time.Now()

	var wg sync.WaitGroup
	wg.Add(concurrency)

	for worker := 0; worker < concurrency; worker++ {
		go func(workerID int) {
			defer wg.Done()
			r := rand.New(rand.NewSource(seed + int64(workerID+1)*10007))

			for {
				i := int(atomic.AddUint64(&opCounter, 1)) - 1
				if i >= totalOps {
					return
				}

				keyID := r.Intn(keyspace)
				key := genKey(keyID)

				start := time.Now()
				_, err := db.Get(key)
				latency := time.Since(start)

				if err != nil {
					fmt.Printf("get failed at op=%d key=%d: %v\n", i, keyID, err)
					os.Exit(1)
				}

				idx := int(atomic.AddUint64(&latIdx, 1)) - 1
				latencies[idx] = latency.Nanoseconds()
			}
		}(worker)
	}

	wg.Wait()
	elapsedAll := time.Since(startAll)

	sort.Slice(latencies, func(i, j int) bool {
		return latencies[i] < latencies[j]
	})

	var sum int64
	for _, v := range latencies {
		sum += v
	}

	avgNs := float64(sum) / float64(totalOps)
	p50Ns := percentile(latencies, 0.50)
	p95Ns := percentile(latencies, 0.95)
	p99Ns := percentile(latencies, 0.99)
	throughput := float64(totalOps) / elapsedAll.Seconds()

	fmt.Printf("mode=get\n")
	fmt.Printf("cpu=%d\n", runtime.NumCPU())
	fmt.Printf("total_ops=%d\n", totalOps)
	fmt.Printf("concurrency=%d\n", concurrency)
	fmt.Printf("keyspace=%d\n", keyspace)
	fmt.Printf("duration=%s\n", elapsedAll)
	fmt.Printf("throughput=%.2f ops/s\n", throughput)
	fmt.Printf("avg_latency=%.6f ms/op\n", nsToMs(avgNs))
	fmt.Printf("p50_latency=%.6f ms\n", nsToMs(float64(p50Ns)))
	fmt.Printf("p95_latency=%.6f ms\n", nsToMs(float64(p95Ns)))
	fmt.Printf("p99_latency=%.6f ms\n", nsToMs(float64(p99Ns)))
}

func preloadData(db *rosedb.DB, count int, value []byte) error {
	fmt.Printf("preloading %d keys...\n", count)
	for i := 0; i < count; i++ {
		if err := db.Put(genKey(i), value); err != nil {
			return err
		}
	}
	return nil
}

func genKey(i int) []byte {
	return []byte(fmt.Sprintf("bench-key-%09d", i))
}

func percentile(data []int64, p float64) int64 {
	if len(data) == 0 {
		return 0
	}
	if p <= 0 {
		return data[0]
	}
	if p >= 1 {
		return data[len(data)-1]
	}
	idx := int(float64(len(data)-1) * p)
	return data[idx]
}

func nsToMs(ns float64) float64 {
	return ns / 1e6
}
