package main

import (
	"context"
	"math/rand"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/bloom"
	"github.com/cockroachdb/pebble/vfs"
	"github.com/dgraph-io/badger/v4"
	"github.com/dgraph-io/ristretto/v2"
	lru "github.com/hashicorp/golang-lru/v2"
	"github.com/redis/rueidis"
)

// Global counter for deterministic goroutine seeding
var goroutineCounter int64

const (
	updateRatio = 0.20
	deleteRatio = 0.1

	// Reproducibility configuration
	deterministicSeeding = false // Set to true for identical results across runs (slower benchmarks)

	// Zipf distribution configuration - Easy tuning guide:
	// zipfS = 1.01 → Mild skew (60/40 distribution)
	// zipfS = 1.1  → Strong skew (~80/20 distribution)
	// zipfS = 1.5  → Extreme skew (95/5 distribution)
	zipfS    = 1.005 // Zipf parameter s (higher = more skewed)
	zipfV    = 1.0   // Zipf parameter v (usually keep at 1.0)
	zipfSeed = 12345 // Fixed seed for reproducible results (only used if deterministicSeeding = true)
)

// ZipfGenerator generates Zipf-distributed integers
type ZipfGenerator struct {
	zipf *rand.Zipf
}

func NewZipfGenerator(seed int64, imax uint64) *ZipfGenerator {
	var source rand.Source
	if deterministicSeeding {
		source = rand.NewSource(seed)
	} else {
		source = rand.NewSource(rand.Int63())
	}
	return &ZipfGenerator{
		zipf: rand.NewZipf(rand.New(source), zipfS, zipfV, imax),
	}
}

func (z *ZipfGenerator) Next() int {
	return int(z.zipf.Uint64())
}

func runBenchmark(b *testing.B, opts *pebble.Options, name string) {
	data := generateBenchmarkData()

	dir, err := os.MkdirTemp("", "pebble-bench-*")
	if err != nil {
		b.Fatalf("Failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(dir)

	db, err := pebble.Open(dir, opts)
	if err != nil {
		b.Fatalf("Failed to open DB: %v", err)
	}
	defer db.Close()

	// Operation timing metrics
	var (
		readCount, writeCount, deleteCount int64
		readTime, writeTime, deleteTime    int64 // in nanoseconds
		writtenBytes                       int64 // total bytes written
	)

	// Set parallelism to desired number of workers
	b.SetParallelism(getNumWorkers())

	// Reset counter for deterministic seeding if enabled
	if deterministicSeeding {
		atomic.StoreInt64(&goroutineCounter, 0)
	}

	b.ResetTimer()
	start := time.Now()

	b.RunParallel(func(pb *testing.PB) {
		// Create Zipf generator with optional deterministic seeding
		var goroutineID int64
		if deterministicSeeding {
			goroutineID = atomic.AddInt64(&goroutineCounter, 1)
		} else {
			goroutineID = rand.Int63()
		}
		zipf := NewZipfGenerator(zipfSeed+goroutineID, uint64(numKeys-1))

		// Create deterministic random generator for operation types
		var opRand *rand.Rand
		if deterministicSeeding {
			opRand = rand.New(rand.NewSource(zipfSeed + goroutineID + 1000))
		} else {
			opRand = rand.New(rand.NewSource(rand.Int63()))
		}

		for pb.Next() {
			// Pick a Zipf-distributed key (hot keys accessed more frequently)
			keyIdx := zipf.Next()
			key := data.keys[keyIdx]

			opType := opRand.Float64()

			if opType < deleteRatio {
				opStart := time.Now()
				if err := db.Delete(key, pebble.NoSync); err != nil {
					b.Errorf("Failed to delete key: %v", err)
					return
				}
				atomic.AddInt64(&deleteTime, time.Since(opStart).Nanoseconds())
				atomic.AddInt64(&deleteCount, 1)
			} else if opType < deleteRatio+updateRatio {
				value := data.getValueForKey(keyIdx)
				opStart := time.Now()
				if err := db.Set(key, value, pebble.NoSync); err != nil {
					b.Errorf("Failed to set key: %v", err)
					return
				}
				atomic.AddInt64(&writeTime, time.Since(opStart).Nanoseconds())
				atomic.AddInt64(&writeCount, 1)
				atomic.AddInt64(&writtenBytes, int64(len(value)))
			} else {
				opStart := time.Now()
				_, closer, err := db.Get(key)
				if err != nil && err != pebble.ErrNotFound {
					b.Errorf("Failed to get key: %v", err)
					return
				}
				if closer != nil {
					closer.Close()
				}
				atomic.AddInt64(&readTime, time.Since(opStart).Nanoseconds())
				atomic.AddInt64(&readCount, 1)
			}
		}
	})

	// Calculate and report ops/sec first (most important metric)
	duration := time.Since(start)
	opsPerSec := float64(b.N) / duration.Seconds()
	b.ReportMetric(opsPerSec, "ops/sec")

	// Report per-operation average latencies
	if readCount > 0 {
		avgReadLatency := float64(readTime) / float64(readCount) / 1000000 // convert to ms
		b.ReportMetric(avgReadLatency, "read-ms")
	}
	if writeCount > 0 {
		avgWriteLatency := float64(writeTime) / float64(writeCount) / 1000000 // convert to ms
		b.ReportMetric(avgWriteLatency, "write-ms")
	}
	if deleteCount > 0 {
		avgDeleteLatency := float64(deleteTime) / float64(deleteCount) / 1000000 // convert to ms
		b.ReportMetric(avgDeleteLatency, "delete-ms")
	}

	// Report write throughput
	if writtenBytes > 0 {
		writeMBperSec := float64(writtenBytes) / duration.Seconds() / (1024 * 1024)
		b.ReportMetric(writeMBperSec, "write-MB/s")
	}

	// Report PebbleDB cache hit/miss ratio
	metrics := db.Metrics()
	pebbleHits := metrics.BlockCache.Hits
	pebbleMisses := metrics.BlockCache.Misses
	pebbleTotal := pebbleHits + pebbleMisses
	if pebbleTotal > 0 {
		pebbleHitRate := float64(pebbleHits) / float64(pebbleTotal) * 100
		b.ReportMetric(pebbleHitRate, "pebble-hit-%")
		b.ReportMetric(float64(pebbleHits), "pebble-hits")
		b.ReportMetric(float64(pebbleMisses), "pebble-miss")
	}

}

func BenchmarkPebbleDefault(b *testing.B) {
	opts := &pebble.Options{
		Cache: pebble.NewCache(8 << 20), // 8MB cache (default)
	}
	defer opts.Cache.Unref()

	runBenchmark(b, opts, "Default")
}

func BenchmarkPebbleDisableWAL(b *testing.B) {
	opts := &pebble.Options{
		Cache:      pebble.NewCache(8 << 20), // 8MB cache (default)
		DisableWAL: true,
	}
	defer opts.Cache.Unref()

	runBenchmark(b, opts, "DisableWAL")
}

func BenchmarkPebbleLargeMemtable(b *testing.B) {
	opts := &pebble.Options{
		Cache:        pebble.NewCache(8 << 20), // 8MB cache (default)
		MemTableSize: 128 << 20,                // 128MB memtable (vs default ~4MB)
	}
	defer opts.Cache.Unref()

	runBenchmark(b, opts, "LargeMemtable")
}

func BenchmarkPebbleLargeCache(b *testing.B) {
	opts := &pebble.Options{
		Cache: pebble.NewCache(4 << 30), // 4GB cache
	}
	defer opts.Cache.Unref()

	runBenchmark(b, opts, "LargeCache")
}

func BenchmarkPebbleLargeCacheDisableWAL(b *testing.B) {
	opts := &pebble.Options{
		Cache:      pebble.NewCache(4 << 30), // 4GB cache
		DisableWAL: true,
	}
	defer opts.Cache.Unref()

	runBenchmark(b, opts, "LargeCacheDisableWAL")
}

func BenchmarkPebbleLargeMemtableAndCacheWithNoWAL(b *testing.B) {
	opts := &pebble.Options{
		Cache:        pebble.NewCache(4 << 30), // 4GB cache
		MemTableSize: 128 << 20,                // 128MB memtable (vs default ~4MB)
		DisableWAL:   true,
	}
	defer opts.Cache.Unref()

	runBenchmark(b, opts, "LargeMemtableAndCacheWithNoWAL")
}

func BenchmarkPebbleOptimizedForWrites(b *testing.B) {
	opts := &pebble.Options{
		Cache:                       pebble.NewCache(4 << 30), // 4GB cache
		MemTableSize:                256 << 20,                // 256MB memtable (very large)
		MemTableStopWritesThreshold: 4,                        // Allow more memtables before blocking
		DisableWAL:                  true,                     // No WAL for maximum write speed
		MaxOpenFiles:                10000,                    // Increase file handles
		L0CompactionThreshold:       8,                        // More L0 files before compaction
		L0StopWritesThreshold:       16,                       // Even more L0 files before blocking
		LBaseMaxBytes:               512 << 20,                // 512MB for L1
		MaxConcurrentCompactions:    func() int { return 4 },  // More concurrent compactions
		Levels:                      make([]pebble.LevelOptions, 7),
	}
	defer opts.Cache.Unref()

	// Configure each level for write optimization
	for i := 0; i < len(opts.Levels); i++ {
		l := &opts.Levels[i]
		l.BlockSize = 32 << 10                   // 32KB blocks (larger for better compression)
		l.IndexBlockSize = 256 << 10             // 256KB index blocks
		l.FilterPolicy = bloom.FilterPolicy(10)  // Bloom filters to reduce reads during compaction
		l.Compression = pebble.SnappyCompression // Fast compression
		if i > 0 {
			l.TargetFileSize = 64 << 20 // 64MB files in upper levels
		}
	}

	runBenchmark(b, opts, "OptimizedForWrites")
}

// Extremely fast but likely won't work for large payloads
func BenchmarkPebbleInMemory(b *testing.B) {
	opts := &pebble.Options{
		Cache:        pebble.NewCache(2 << 30), // 2GB cache for larger values
		MemTableSize: 128 << 20,                // 128MB memtable
		DisableWAL:   true,                     // No WAL for maximum write speed
		FS:           vfs.NewMem(),             // In-memory filesystem
		Levels:       make([]pebble.LevelOptions, 7),
	}
	defer opts.Cache.Unref()

	// Configure each level with no compression
	for i := 0; i < len(opts.Levels); i++ {
		l := &opts.Levels[i]
		l.FilterPolicy = bloom.FilterPolicy(10)   // Bloom filters
		l.Compression = pebble.DefaultCompression // No compression for maximum speed
	}

	runBenchmark(b, opts, "InMemoryNoCompression")
}

func BenchmarkRedisWithRistretto(b *testing.B) {
	data := generateBenchmarkData()

	// Connect to Redis/Valkey
	client, err := rueidis.NewClient(rueidis.ClientOption{
		InitAddress: []string{"localhost:6379"},
	})
	if err != nil {
		b.Fatalf("Failed to connect to Redis/Valkey: %v", err)
	}
	defer client.Close()

	// Test connection and clear database
	ctx := context.Background()
	if err := client.Do(ctx, client.B().Ping().Build()).Error(); err != nil {
		b.Fatalf("Failed to ping Redis/Valkey: %v", err)
	}
	if err := client.Do(ctx, client.B().Flushall().Build()).Error(); err != nil {
		b.Fatalf("Failed to flush Redis/Valkey: %v", err)
	}

	// Create Ristretto cache - 4GB equivalent
	cache, err := ristretto.NewCache(&ristretto.Config[string, []byte]{
		NumCounters: 1e8,     // 100M counters
		MaxCost:     4 << 30, // 4GB cache
		BufferItems: 64,      // 64 items per buffer
	})
	if err != nil {
		b.Fatalf("Failed to create Ristretto cache: %v", err)
	}
	defer cache.Close()

	var (
		cacheHits, cacheMisses             int64
		readCount, writeCount, deleteCount int64
		readTime, writeTime, deleteTime    int64 // in nanoseconds
		writtenBytes                       int64 // total bytes written
	)

	// Set parallelism to desired number of workers
	b.SetParallelism(getNumWorkers())

	// Reset counter for deterministic seeding if enabled
	if deterministicSeeding {
		atomic.StoreInt64(&goroutineCounter, 0)
	}

	b.ResetTimer()
	start := time.Now()

	b.RunParallel(func(pb *testing.PB) {
		// Create Zipf generator with optional deterministic seeding
		var goroutineID int64
		if deterministicSeeding {
			goroutineID = atomic.AddInt64(&goroutineCounter, 1)
		} else {
			goroutineID = rand.Int63()
		}
		zipf := NewZipfGenerator(zipfSeed+goroutineID, uint64(numKeys-1))

		// Create deterministic random generator for operation types
		var opRand *rand.Rand
		if deterministicSeeding {
			opRand = rand.New(rand.NewSource(zipfSeed + goroutineID + 1000))
		} else {
			opRand = rand.New(rand.NewSource(rand.Int63()))
		}

		for pb.Next() {
			// Pick a Zipf-distributed key (hot keys accessed more frequently)
			keyIdx := zipf.Next()
			key := data.keys[keyIdx]
			keyStr := string(key)

			opType := opRand.Float64()

			if opType < deleteRatio {
				opStart := time.Now()
				cache.Del(keyStr)
				if err := client.Do(ctx, client.B().Del().Key(keyStr).Build()).Error(); err != nil {
					b.Errorf("Failed to delete key: %v", err)
					return
				}
				atomic.AddInt64(&deleteTime, time.Since(opStart).Nanoseconds())
				atomic.AddInt64(&deleteCount, 1)
			} else if opType < deleteRatio+updateRatio {
				value := data.getValueForKey(keyIdx)
				opStart := time.Now()
				cache.Set(keyStr, value, 1)
				if err := client.Do(ctx, client.B().Set().Key(keyStr).Value(string(value)).Build()).Error(); err != nil {
					b.Errorf("Failed to set key: %v", err)
					return
				}
				atomic.AddInt64(&writeTime, time.Since(opStart).Nanoseconds())
				atomic.AddInt64(&writeCount, 1)
				atomic.AddInt64(&writtenBytes, int64(len(value)))
			} else {
				opStart := time.Now()
				if cachedValue, found := cache.Get(keyStr); found && cachedValue != nil {
					atomic.AddInt64(&cacheHits, 1)
				} else {
					result := client.Do(ctx, client.B().Get().Key(keyStr).Build())
					if result.Error() == nil {
						value, _ := result.AsBytes()
						if value != nil {
							atomic.AddInt64(&cacheMisses, 1)
							cache.Set(keyStr, value, 1)
						}
					} else if !rueidis.IsRedisNil(result.Error()) {
						b.Errorf("Failed to get key: %v", result.Error())
						return
					}
				}
				atomic.AddInt64(&readTime, time.Since(opStart).Nanoseconds())
				atomic.AddInt64(&readCount, 1)
			}
		}
	})

	// Calculate and report ops/sec first (most important metric)
	duration := time.Since(start)
	opsPerSec := float64(b.N) / duration.Seconds()
	b.ReportMetric(opsPerSec, "ops/sec")

	// Report per-operation average latencies
	if readCount > 0 {
		avgReadLatency := float64(readTime) / float64(readCount) / 1000000 // convert to ms
		b.ReportMetric(avgReadLatency, "read-ms")
	}
	if writeCount > 0 {
		avgWriteLatency := float64(writeTime) / float64(writeCount) / 1000000 // convert to ms
		b.ReportMetric(avgWriteLatency, "write-ms")
	}
	if deleteCount > 0 {
		avgDeleteLatency := float64(deleteTime) / float64(deleteCount) / 1000000 // convert to ms
		b.ReportMetric(avgDeleteLatency, "delete-ms")
	}

	// Report write throughput
	if writtenBytes > 0 {
		writeMBperSec := float64(writtenBytes) / duration.Seconds() / (1024 * 1024)
		b.ReportMetric(writeMBperSec, "write-MB/s")
	}

	// Report LRU cache hit/miss ratio
	totalReads := cacheHits + cacheMisses
	if totalReads > 0 {
		hitRatio := float64(cacheHits) / float64(totalReads) * 100
		b.ReportMetric(hitRatio, "lru-hit-%")
		b.ReportMetric(float64(cacheHits), "lru-hits")
		b.ReportMetric(float64(cacheMisses), "lru-miss")
	}

}

func BenchmarkRedisWithHashicorpLRU(b *testing.B) {
	data := generateBenchmarkData()

	// Connect to Redis/Valkey
	client, err := rueidis.NewClient(rueidis.ClientOption{
		InitAddress: []string{"localhost:6379"},
	})
	if err != nil {
		b.Fatalf("Failed to connect to Redis/Valkey: %v", err)
	}
	defer client.Close()

	// Test connection and clear database
	ctx := context.Background()
	if err := client.Do(ctx, client.B().Ping().Build()).Error(); err != nil {
		b.Fatalf("Failed to ping Redis/Valkey: %v", err)
	}
	if err := client.Do(ctx, client.B().Flushall().Build()).Error(); err != nil {
		b.Fatalf("Failed to flush Redis/Valkey: %v", err)
	}

	cache, err := lru.New[string, []byte](1_000_000)
	if err != nil {
		b.Fatalf("Failed to create LRU cache: %v", err)
	}

	var (
		cacheHits, cacheMisses             int64
		readCount, writeCount, deleteCount int64
		readTime, writeTime, deleteTime    int64 // in nanoseconds
		writtenBytes                       int64 // total bytes written
	)

	// Set parallelism to desired number of workers
	b.SetParallelism(getNumWorkers())

	// Reset counter for deterministic seeding if enabled
	if deterministicSeeding {
		atomic.StoreInt64(&goroutineCounter, 0)
	}

	b.ResetTimer()
	start := time.Now()

	b.RunParallel(func(pb *testing.PB) {
		// Create Zipf generator with optional deterministic seeding
		var goroutineID int64
		if deterministicSeeding {
			goroutineID = atomic.AddInt64(&goroutineCounter, 1)
		} else {
			goroutineID = rand.Int63()
		}
		zipf := NewZipfGenerator(zipfSeed+goroutineID, uint64(numKeys-1))

		// Create deterministic random generator for operation types
		var opRand *rand.Rand
		if deterministicSeeding {
			opRand = rand.New(rand.NewSource(zipfSeed + goroutineID + 1000))
		} else {
			opRand = rand.New(rand.NewSource(rand.Int63()))
		}

		for pb.Next() {
			// Pick a Zipf-distributed key (hot keys accessed more frequently)
			keyIdx := zipf.Next()
			key := data.keys[keyIdx]
			keyStr := string(key)

			opType := opRand.Float64()

			if opType < deleteRatio {
				opStart := time.Now()
				cache.Remove(keyStr)
				if err := client.Do(ctx, client.B().Del().Key(keyStr).Build()).Error(); err != nil {
					b.Errorf("Failed to delete key: %v", err)
					return
				}
				atomic.AddInt64(&deleteTime, time.Since(opStart).Nanoseconds())
				atomic.AddInt64(&deleteCount, 1)
			} else if opType < deleteRatio+updateRatio {
				value := data.getValueForKey(keyIdx)
				opStart := time.Now()
				cache.Add(keyStr, value)
				if err := client.Do(ctx, client.B().Set().Key(keyStr).Value(string(value)).Build()).Error(); err != nil {
					b.Errorf("Failed to set key: %v", err)
					return
				}
				atomic.AddInt64(&writeTime, time.Since(opStart).Nanoseconds())
				atomic.AddInt64(&writeCount, 1)
				atomic.AddInt64(&writtenBytes, int64(len(value)))
			} else {
				opStart := time.Now()
				if cachedValue, found := cache.Get(keyStr); found && cachedValue != nil {
					atomic.AddInt64(&cacheHits, 1)
				} else {
					result := client.Do(ctx, client.B().Get().Key(keyStr).Build())
					if result.Error() == nil {
						value, _ := result.AsBytes()
						atomic.AddInt64(&cacheMisses, 1)
						if value != nil {
							cache.Add(keyStr, value)
						}
					} else if !rueidis.IsRedisNil(result.Error()) {
						b.Errorf("Failed to get key: %v", result.Error())
						return
					}
				}
				atomic.AddInt64(&readTime, time.Since(opStart).Nanoseconds())
				atomic.AddInt64(&readCount, 1)
			}
		}
	})

	// Calculate and report ops/sec first (most important metric)
	duration := time.Since(start)
	opsPerSec := float64(b.N) / duration.Seconds()
	b.ReportMetric(opsPerSec, "ops/sec")

	// Report per-operation average latencies
	if readCount > 0 {
		avgReadLatency := float64(readTime) / float64(readCount) / 1000000 // convert to ms
		b.ReportMetric(avgReadLatency, "read-ms")
	}
	if writeCount > 0 {
		avgWriteLatency := float64(writeTime) / float64(writeCount) / 1000000 // convert to ms
		b.ReportMetric(avgWriteLatency, "write-ms")
	}
	if deleteCount > 0 {
		avgDeleteLatency := float64(deleteTime) / float64(deleteCount) / 1000000 // convert to ms
		b.ReportMetric(avgDeleteLatency, "delete-ms")
	}

	// Report write throughput
	if writtenBytes > 0 {
		writeMBperSec := float64(writtenBytes) / duration.Seconds() / (1024 * 1024)
		b.ReportMetric(writeMBperSec, "write-MB/s")
	}

	// Report LRU cache hit/miss ratio
	totalReads := cacheHits + cacheMisses
	if totalReads > 0 {
		hitRatio := float64(cacheHits) / float64(totalReads) * 100
		b.ReportMetric(hitRatio, "lru-hit-%")
		b.ReportMetric(float64(cacheHits), "lru-hits")
		b.ReportMetric(float64(cacheMisses), "lru-miss")
	}

}

func BenchmarkRueidis(b *testing.B) {
	data := generateBenchmarkData()

	// Connect to Redis/Valkey (assumes running on localhost:6379)
	client, err := rueidis.NewClient(rueidis.ClientOption{
		InitAddress: []string{"localhost:6379"},
	})
	if err != nil {
		b.Fatalf("Failed to connect to Redis/Valkey: %v", err)
	}
	defer client.Close()

	// Test connection
	ctx := context.Background()
	if err := client.Do(ctx, client.B().Ping().Build()).Error(); err != nil {
		b.Fatalf("Failed to ping Redis/Valkey: %v", err)
	}

	// Clear the database
	if err := client.Do(ctx, client.B().Flushall().Build()).Error(); err != nil {
		b.Fatalf("Failed to flush Redis/Valkey: %v", err)
	}

	// Operation timing metrics
	var (
		readCount, writeCount, deleteCount int64
		readTime, writeTime, deleteTime    int64 // in nanoseconds
		writtenBytes                       int64 // total bytes written
	)

	// Set parallelism to desired number of workers
	b.SetParallelism(getNumWorkers())

	// Reset counter for deterministic seeding if enabled
	if deterministicSeeding {
		atomic.StoreInt64(&goroutineCounter, 0)
	}

	b.ResetTimer()
	start := time.Now()

	b.RunParallel(func(pb *testing.PB) {
		// Create Zipf generator with optional deterministic seeding
		var goroutineID int64
		if deterministicSeeding {
			goroutineID = atomic.AddInt64(&goroutineCounter, 1)
		} else {
			goroutineID = rand.Int63()
		}
		zipf := NewZipfGenerator(zipfSeed+goroutineID, uint64(numKeys-1))

		// Create deterministic random generator for operation types
		var opRand *rand.Rand
		if deterministicSeeding {
			opRand = rand.New(rand.NewSource(zipfSeed + goroutineID + 1000))
		} else {
			opRand = rand.New(rand.NewSource(rand.Int63()))
		}

		for pb.Next() {
			// Pick a Zipf-distributed key (hot keys accessed more frequently)
			keyIdx := zipf.Next()
			key := data.keys[keyIdx]
			keyStr := string(key)

			opType := opRand.Float64()

			if opType < deleteRatio {
				opStart := time.Now()
				if err := client.Do(ctx, client.B().Del().Key(keyStr).Build()).Error(); err != nil {
					b.Errorf("Failed to delete key: %v", err)
					return
				}
				atomic.AddInt64(&deleteTime, time.Since(opStart).Nanoseconds())
				atomic.AddInt64(&deleteCount, 1)
			} else if opType < deleteRatio+updateRatio {
				value := data.getValueForKey(keyIdx)
				opStart := time.Now()
				if err := client.Do(ctx, client.B().Set().Key(keyStr).Value(string(value)).Build()).Error(); err != nil {
					b.Errorf("Failed to set key: %v", err)
					return
				}
				atomic.AddInt64(&writeTime, time.Since(opStart).Nanoseconds())
				atomic.AddInt64(&writeCount, 1)
				atomic.AddInt64(&writtenBytes, int64(len(value)))
			} else {
				opStart := time.Now()
				result := client.Do(ctx, client.B().Get().Key(keyStr).Build())
				if result.Error() == nil {
					result.ToString() // consume the result
				} else if rueidis.IsRedisNil(result.Error()) {
				} else {
					b.Errorf("Failed to get key: %v", result.Error())
					return
				}
				atomic.AddInt64(&readTime, time.Since(opStart).Nanoseconds())
				atomic.AddInt64(&readCount, 1)
			}
		}
	})

	// Calculate and report ops/sec first (most important metric)
	duration := time.Since(start)
	opsPerSec := float64(b.N) / duration.Seconds()
	b.ReportMetric(opsPerSec, "ops/sec")

	// Report per-operation average latencies
	if readCount > 0 {
		avgReadLatency := float64(readTime) / float64(readCount) / 1000000 // convert to ms
		b.ReportMetric(avgReadLatency, "read-ms")
	}
	if writeCount > 0 {
		avgWriteLatency := float64(writeTime) / float64(writeCount) / 1000000 // convert to ms
		b.ReportMetric(avgWriteLatency, "write-ms")
	}
	if deleteCount > 0 {
		avgDeleteLatency := float64(deleteTime) / float64(deleteCount) / 1000000 // convert to ms
		b.ReportMetric(avgDeleteLatency, "delete-ms")
	}

	// Report write throughput
	if writtenBytes > 0 {
		writeMBperSec := float64(writtenBytes) / duration.Seconds() / (1024 * 1024)
		b.ReportMetric(writeMBperSec, "write-MB/s")
	}

}

func BenchmarkBadgerDefault(b *testing.B) {
	data := generateBenchmarkData()

	dir, err := os.MkdirTemp("", "badger-bench-*")
	if err != nil {
		b.Fatalf("Failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(dir)

	opts := badger.DefaultOptions(dir).WithLogger(nil)
	db, err := badger.Open(opts)
	if err != nil {
		b.Fatalf("Failed to open BadgerDB: %v", err)
	}
	defer db.Close()

	// Operation timing metrics
	var (
		readCount, writeCount, deleteCount int64
		readTime, writeTime, deleteTime    int64 // in nanoseconds
		writtenBytes                       int64 // total bytes written
	)

	// Set parallelism to desired number of workers
	b.SetParallelism(getNumWorkers())

	// Reset counter for deterministic seeding if enabled
	if deterministicSeeding {
		atomic.StoreInt64(&goroutineCounter, 0)
	}

	b.ResetTimer()
	start := time.Now()

	b.RunParallel(func(pb *testing.PB) {
		// Create Zipf generator with optional deterministic seeding
		var goroutineID int64
		if deterministicSeeding {
			goroutineID = atomic.AddInt64(&goroutineCounter, 1)
		} else {
			goroutineID = rand.Int63()
		}
		zipf := NewZipfGenerator(zipfSeed+goroutineID, uint64(numKeys-1))

		// Create deterministic random generator for operation types
		var opRand *rand.Rand
		if deterministicSeeding {
			opRand = rand.New(rand.NewSource(zipfSeed + goroutineID + 1000))
		} else {
			opRand = rand.New(rand.NewSource(rand.Int63()))
		}

		for pb.Next() {
			// Pick a Zipf-distributed key (hot keys accessed more frequently)
			keyIdx := zipf.Next()
			key := data.keys[keyIdx]

			opType := opRand.Float64()

			if opType < deleteRatio {
				opStart := time.Now()
				err := db.Update(func(txn *badger.Txn) error {
					return txn.Delete(key)
				})
				if err != nil {
					b.Errorf("Failed to delete key: %v", err)
					return
				}
				atomic.AddInt64(&deleteTime, time.Since(opStart).Nanoseconds())
				atomic.AddInt64(&deleteCount, 1)
			} else if opType < deleteRatio+updateRatio {
				value := data.getValueForKey(keyIdx)
				opStart := time.Now()
				err := db.Update(func(txn *badger.Txn) error {
					return txn.Set(key, value)
				})
				db.IndexCacheMetrics()
				if err != nil {
					b.Errorf("Failed to set key: %v", err)
					return
				}
				atomic.AddInt64(&writeTime, time.Since(opStart).Nanoseconds())
				atomic.AddInt64(&writeCount, 1)
				atomic.AddInt64(&writtenBytes, int64(len(value)))
			} else {
				opStart := time.Now()
				err := db.View(func(txn *badger.Txn) error {
					item, err := txn.Get(key)
					if err != nil {
						if err == badger.ErrKeyNotFound {
							return nil
						}
						return err
					}
					return item.Value(func(val []byte) error {
						// Just consume the value
						_ = val
						return nil
					})
				})
				if err != nil {
					b.Errorf("Failed to get key: %v", err)
					return
				}
				atomic.AddInt64(&readTime, time.Since(opStart).Nanoseconds())
				atomic.AddInt64(&readCount, 1)
			}
		}
	})

	// Calculate and report ops/sec first (most important metric)
	duration := time.Since(start)
	opsPerSec := float64(b.N) / duration.Seconds()
	b.ReportMetric(opsPerSec, "ops/sec")

	// Report per-operation average latencies
	if readCount > 0 {
		avgReadLatency := float64(readTime) / float64(readCount) / 1000000 // convert to ms
		b.ReportMetric(avgReadLatency, "read-ms")
	}
	if writeCount > 0 {
		avgWriteLatency := float64(writeTime) / float64(writeCount) / 1000000 // convert to ms
		b.ReportMetric(avgWriteLatency, "write-ms")
	}
	if deleteCount > 0 {
		avgDeleteLatency := float64(deleteTime) / float64(deleteCount) / 1000000 // convert to ms
		b.ReportMetric(avgDeleteLatency, "delete-ms")
	}

	// Report write throughput
	if writtenBytes > 0 {
		writeMBperSec := float64(writtenBytes) / duration.Seconds() / (1024 * 1024)
		b.ReportMetric(writeMBperSec, "write-MB/s")
	}
}
