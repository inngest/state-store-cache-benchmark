//go:build !bench

package main

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"sort"
	"sync/atomic"
	"testing"

	"github.com/cockroachdb/pebble"
	"github.com/dgraph-io/badger/v4"
	"github.com/dgraph-io/ristretto/v2"
	lru "github.com/hashicorp/golang-lru/v2"
	"github.com/redis/rueidis"
)

// ============================================================================
// DETERMINISTIC TEST CONFIGURATION - Easily tweakable parameters
// ============================================================================
const (
	// Test scale configuration
	detTestNumKeys = 50_000  // Number of keys in test dataset (increase for more realistic testing)
	detTestNumOps  = 100_000 // Number of operations to perform (increase for longer tests)

	// Random number generation seeds (should match main benchmark constants for consistency)
	detTestZipfSeed   = 12345 // Base seed for Zipf key distribution (matches zipfSeed)
	detTestOpRandSeed = 13345 // Seed for operation type randomization (zipfSeed + 1000)

	// LRU cache configuration (adjust for different cache memory targets)
	detTestRistrettoCounters = 1e8        // 100M counters for Ristretto admission policy
	detTestRistrettoMaxCost  = 4 << 30    // 4GB max cost for Ristretto cache
	detTestRistrettoBuffers  = 64         // 64 items per ring buffer in Ristretto
	detTestHashicorpLRUSize  = 34_000_000 // ~34M entries ≈ 4GB for Hashicorp LRU (116 bytes/entry)

	// PebbleDB cache sizes for different test configurations
	detTestDefaultCacheSize = 8 << 20 // 8MB cache (matches default benchmarks)
	detTestLargeCacheSize   = 4 << 30 // 4GB cache (matches large cache benchmarks)
)

func TestDeterministicBehavior(t *testing.T) {
	fmt.Printf("Running deterministic test with numKeys=%d, numOps=%d\n",
		detTestNumKeys, detTestNumOps)

	// Generate shared test data once for all benchmarks (using deterministic seeding)
	sharedData := generateTestBenchmarkData(detTestNumKeys)

	// Define benchmarks to test
	benchmarks := []struct {
		name string
		run  func() ([]string, int)
	}{
		{"Default", func() ([]string, int) {
			return runMiniPebbleBenchmark(t, &pebble.Options{Cache: pebble.NewCache(detTestDefaultCacheSize)}, sharedData)
		}},
		{"DisableWAL", func() ([]string, int) {
			opts := &pebble.Options{Cache: pebble.NewCache(detTestDefaultCacheSize), DisableWAL: true}
			return runMiniPebbleBenchmark(t, opts, sharedData)
		}},
		{"LargeCache", func() ([]string, int) {
			return runMiniPebbleBenchmark(t, &pebble.Options{Cache: pebble.NewCache(detTestLargeCacheSize)}, sharedData)
		}},
		{"BadgerDefault", func() ([]string, int) {
			return runMiniBadgerBenchmark(t, sharedData)
		}},
		{"Ristretto", func() ([]string, int) {
			return runMiniRistrettoBenchmark(t, sharedData)
		}},
		{"HashicorpLRU", func() ([]string, int) {
			return runMiniHashicorpLRUBenchmark(t, sharedData)
		}},
		{"Redis", func() ([]string, int) {
			return runMiniRedisBenchmark(t, sharedData)
		}},
	}

	var allKeys [][]string
	var allCounts []int

	// Run each benchmark and collect results
	for _, bench := range benchmarks {
		fmt.Printf("\nRunning %s...\n", bench.name)
		keys, count := bench.run()
		allKeys = append(allKeys, keys)
		allCounts = append(allCounts, count)
		fmt.Printf("%s: %d final keys\n", bench.name, count)
	}

	// Compare results
	fmt.Printf("\nDeterminism check:\n")
	baselineKeys := allKeys[0]
	baselineCount := allCounts[0]
	fmt.Printf("Baseline (%s): %d keys\n", benchmarks[0].name, baselineCount)

	allIdentical := true
	for i := 1; i < len(allKeys); i++ {
		currentKeys := allKeys[i]
		currentCount := allCounts[i]

		identical := currentCount == baselineCount && compareKeySlices(baselineKeys, currentKeys)

		fmt.Printf("%s: %d keys - ", benchmarks[i].name, currentCount)
		if identical {
			fmt.Println("✓ IDENTICAL")
		} else {
			fmt.Println("✗ DIFFERENT")
			allIdentical = false

			if currentCount != baselineCount {
				fmt.Printf("  Key count differs: baseline=%d, current=%d\n", baselineCount, currentCount)
			}

			// Show detailed key differences for debugging
			if len(baselineKeys) > 0 && len(currentKeys) > 0 {
				maxShow := 5
				if len(baselineKeys) < maxShow {
					maxShow = len(baselineKeys)
				}
				fmt.Printf("  First %d baseline keys: ", maxShow)
				for j := 0; j < maxShow; j++ {
					fmt.Printf("%x ", baselineKeys[j])
				}
				fmt.Printf("\n  First %d current keys:  ", maxShow)
				for j := 0; j < maxShow && j < len(currentKeys); j++ {
					fmt.Printf("%x ", currentKeys[j])
				}
				fmt.Println()

				// Find first differing key
				diffAt := -1
				for j := 0; j < len(baselineKeys) && j < len(currentKeys); j++ {
					if baselineKeys[j] != currentKeys[j] {
						diffAt = j
						break
					}
				}
				if diffAt >= 0 {
					fmt.Printf("  First difference at index %d: baseline=%x, current=%x\n",
						diffAt, baselineKeys[diffAt], currentKeys[diffAt])
				}

				// Check if any keys are missing or extra
				baselineSet := make(map[string]bool)
				for _, key := range baselineKeys {
					baselineSet[key] = true
				}

				missing := 0
				extra := 0
				for _, key := range currentKeys {
					if !baselineSet[key] {
						extra++
					}
				}

				currentSet := make(map[string]bool)
				for _, key := range currentKeys {
					currentSet[key] = true
				}
				for _, key := range baselineKeys {
					if !currentSet[key] {
						missing++
					}
				}

				if missing > 0 || extra > 0 {
					fmt.Printf("  Key differences: %d missing from current, %d extra in current\n", missing, extra)
				}
			}
		}
	}

	if !allIdentical {
		t.Error("Benchmarks produced different key sets - deterministic seeding is not working correctly")
	} else {
		fmt.Println("\n✓ All benchmarks produced identical key sets - deterministic behavior confirmed!")
	}
}

// Generate test data with custom numKeys using deterministic seeding
func generateTestBenchmarkData(testNumKeys int) *benchmarkData {
	data := &benchmarkData{
		keys:         make([][]byte, testNumKeys),
		values:       make([][]byte, testNumKeys),
		existingKeys: make(map[string]bool),
	}

	// Use deterministic random source for key/value generation
	rng :=rand.New(rand.NewSource(detTestZipfSeed + 2000)) // Fixed seed for data generation 

	for i := 0; i < testNumKeys; i++ {
		key := make([]byte, keySize)
		value := make([]byte, 1024) // Use fixed size for deterministic test

		// Generate deterministic random bytes
		for j := range key {
			key[j] = byte(rng.Intn(256))
		}
		for j := range value {
			value[j] = byte(rng.Intn(256))
		}

		data.keys[i] = key
		data.values[i] = value
		data.existingKeys[string(key)] = true
	}

	return data
}

// Simplified benchmark runner that mimics the main benchmark logic
func runMiniPebbleBenchmark(t *testing.T, opts *pebble.Options, data *benchmarkData) ([]string, int) {
	defer opts.Cache.Unref()

	dir, err := os.MkdirTemp("", "pebble-bench-deterministic-*")
	if err != nil {
		t.Fatalf("Failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(dir)

	db, err := pebble.Open(dir, opts)
	if err != nil {
		t.Fatalf("Failed to open DB: %v", err)
	}
	defer db.Close()

	// Run a small number of operations to simulate the benchmark
	// Create deterministic generators using configurable seeds
	zipf := &ZipfGenerator{
		zipf: rand.NewZipf(rand.New(rand.NewSource(detTestZipfSeed)), zipfS, zipfV, uint64(detTestNumKeys-1)),
	}
	// Use *rand.Rand for operation types to match original benchmark exactly
	opRand := rand.New(rand.NewSource(detTestOpRandSeed))

	fmt.Printf("  Using seeds: zipf=%d, opRand=%d\n", detTestZipfSeed, detTestOpRandSeed)

	// Track operations for debugging
	var writes, deletes, reads int

	for i := 0; i < detTestNumOps; i++ {
		keyIdx := zipf.Next()
		key := data.keys[keyIdx]

		// Use Float64() to match original benchmark exactly
		opType := opRand.Float64()

		if opType < deleteRatio {
			// Delete
			db.Delete(key, pebble.NoSync)
			deletes++
		} else if opType < deleteRatio+updateRatio {
			// Write
			db.Set(key, data.values[keyIdx], pebble.NoSync)
			writes++
		} else {
			// Read
			_, closer, err := db.Get(key)
			if err != nil && err != pebble.ErrNotFound {
				t.Errorf("Failed to get key: %v", err)
			}
			if closer != nil {
				closer.Close()
			}
			reads++
		}
	}

	fmt.Printf("  Operations: %d writes, %d deletes, %d reads\n", writes, deletes, reads)

	// Debug: Check how many unique keys were accessed
	uniqueKeysAccessed := make(map[string]bool)

	// Re-run the same sequence to track unique keys (since we use same seeds)
	zipfDebug := &ZipfGenerator{
		zipf: rand.NewZipf(rand.New(rand.NewSource(detTestZipfSeed)), zipfS, zipfV, uint64(detTestNumKeys-1)),
	}

	for i := 0; i < detTestNumOps; i++ {
		keyIdx := zipfDebug.Next()
		key := data.keys[keyIdx]
		uniqueKeysAccessed[string(key)] = true
	}

	fmt.Printf("  Unique keys accessed: %d out of %d total keys\n", len(uniqueKeysAccessed), detTestNumKeys)
	fmt.Printf("  Expected remaining keys (writes - deletes): %d, actual: waiting...\n", writes-deletes)

	// Force flush to ensure all operations are persisted
	if err := db.Flush(); err != nil {
		t.Errorf("Failed to flush database: %v", err)
	}

	// Collect all keys in the database
	var keys []string
	iter, err := db.NewIter(nil)
	if err != nil {
		t.Fatalf("Failed to create iterator: %v", err)
	}
	defer iter.Close()

	for iter.First(); iter.Valid(); iter.Next() {
		key := make([]byte, len(iter.Key()))
		copy(key, iter.Key())
		keys = append(keys, string(key))
	}

	sort.Strings(keys) // Sort for consistent comparison

	fmt.Printf("  Final result: %d keys in database\n", len(keys))

	return keys, len(keys)
}

// Ristretto benchmark that mirrors BenchmarkPebbleWithRistretto
func runMiniRistrettoBenchmark(t *testing.T, data *benchmarkData) ([]string, int) {
	dir, err := os.MkdirTemp("", "pebble-bench-deterministic-ristretto-*")
	if err != nil {
		t.Fatalf("Failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(dir)

	opts := &pebble.Options{
		Cache: pebble.NewCache(detTestDefaultCacheSize),
	}
	defer opts.Cache.Unref()

	db, err := pebble.Open(dir, opts)
	if err != nil {
		t.Fatalf("Failed to open DB: %v", err)
	}
	defer db.Close()

	// Create Ristretto cache using configurable parameters
	cache, err := ristretto.NewCache(&ristretto.Config[string, []byte]{
		NumCounters: detTestRistrettoCounters,
		MaxCost:     detTestRistrettoMaxCost,
		BufferItems: detTestRistrettoBuffers,
	})
	if err != nil {
		t.Fatalf("Failed to create Ristretto cache: %v", err)
	}
	defer cache.Close()

	var cacheHits, cacheMisses int64

	// Create deterministic generators directly (bypass global deterministicSeeding check)
	zipf := &ZipfGenerator{
		zipf: rand.NewZipf(rand.New(rand.NewSource(detTestZipfSeed)), zipfS, zipfV, uint64(detTestNumKeys-1)),
	}
	// Use *rand.Rand for operation types to match original benchmark exactly
	opRand := rand.New(rand.NewSource(detTestOpRandSeed))

	fmt.Printf("  Using seeds: zipf=%d, opRand=%d\n", detTestZipfSeed, detTestOpRandSeed)

	// Track operations for debugging
	var writes, deletes, reads int

	for i := 0; i < detTestNumOps; i++ {
		keyIdx := zipf.Next()
		key := data.keys[keyIdx]
		keyStr := string(key)

		// Use Float64() to match original benchmark exactly
		opType := opRand.Float64()

		if opType < deleteRatio {
			// 15% deletes
			cache.Del(keyStr)
			if err := db.Delete(key, pebble.NoSync); err != nil {
				t.Errorf("Failed to delete key: %v", err)
			}
			deletes++
		} else if opType < deleteRatio+updateRatio {
			// 25% writes
			cache.Set(keyStr, data.values[keyIdx], 1)
			if err := db.Set(key, data.values[keyIdx], pebble.NoSync); err != nil {
				t.Errorf("Failed to set key: %v", err)
			}
			writes++
		} else {
			// Read - check cache first
			if cachedValue, found := cache.Get(keyStr); found && cachedValue != nil {
				atomic.AddInt64(&cacheHits, 1)
			} else {
				atomic.AddInt64(&cacheMisses, 1)
				value, closer, err := db.Get(key)
				if err != nil && err != pebble.ErrNotFound {
					t.Errorf("Failed to get key: %v", err)
				}
				if closer != nil {
					if value != nil {
						cache.Set(keyStr, value, 1)
					}
					closer.Close()
				}
			}
			reads++
		}
	}

	fmt.Printf("  Operations: %d writes, %d deletes, %d reads (cache: %d hits, %d misses)\n",
		writes, deletes, reads, cacheHits, cacheMisses)

	// Force flush to ensure all operations are persisted
	if err := db.Flush(); err != nil {
		t.Errorf("Failed to flush database: %v", err)
	}

	// Collect all keys in the database
	var keys []string
	iter, err := db.NewIter(nil)
	if err != nil {
		t.Fatalf("Failed to create iterator: %v", err)
	}
	defer iter.Close()

	for iter.First(); iter.Valid(); iter.Next() {
		key := make([]byte, len(iter.Key()))
		copy(key, iter.Key())
		keys = append(keys, string(key))
	}

	sort.Strings(keys) // Sort for consistent comparison

	fmt.Printf("  Final result: %d keys in database\n", len(keys))

	return keys, len(keys)
}

// Hashicorp LRU benchmark that mirrors BenchmarkPebbleWithHashicorpLRU
func runMiniHashicorpLRUBenchmark(t *testing.T, data *benchmarkData) ([]string, int) {
	dir, err := os.MkdirTemp("", "pebble-bench-deterministic-hashicorp-*")
	if err != nil {
		t.Fatalf("Failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(dir)

	opts := &pebble.Options{
		Cache: pebble.NewCache(detTestDefaultCacheSize),
	}
	defer opts.Cache.Unref()

	db, err := pebble.Open(dir, opts)
	if err != nil {
		t.Fatalf("Failed to open DB: %v", err)
	}
	defer db.Close()

	// Create Hashicorp LRU cache using configurable size
	cache, err := lru.New[string, []byte](detTestHashicorpLRUSize)
	if err != nil {
		t.Fatalf("Failed to create LRU cache: %v", err)
	}

	var cacheHits, cacheMisses int64

	// Create deterministic generators directly (bypass global deterministicSeeding check)
	zipf := &ZipfGenerator{
		zipf: rand.NewZipf(rand.New(rand.NewSource(detTestZipfSeed)), zipfS, zipfV, uint64(detTestNumKeys-1)),
	}
	// Use *rand.Rand for operation types to match original benchmark exactly
	opRand := rand.New(rand.NewSource(detTestOpRandSeed))

	fmt.Printf("  Using seeds: zipf=%d, opRand=%d\n", detTestZipfSeed, detTestOpRandSeed)

	// Track operations for debugging
	var writes, deletes, reads int

	for i := 0; i < detTestNumOps; i++ {
		keyIdx := zipf.Next()
		key := data.keys[keyIdx]
		keyStr := string(key)

		// Use Float64() to match original benchmark exactly
		opType := opRand.Float64()

		if opType < deleteRatio {
			// 15% deletes
			cache.Remove(keyStr)
			if err := db.Delete(key, pebble.NoSync); err != nil {
				t.Errorf("Failed to delete key: %v", err)
			}
			deletes++
		} else if opType < deleteRatio+updateRatio {
			// 25% writes
			cache.Add(keyStr, data.values[keyIdx])
			if err := db.Set(key, data.values[keyIdx], pebble.NoSync); err != nil {
				t.Errorf("Failed to set key: %v", err)
			}
			writes++
		} else {
			// Read - check cache first
			if cachedValue, found := cache.Get(keyStr); found && cachedValue != nil {
				atomic.AddInt64(&cacheHits, 1)
			} else {
				atomic.AddInt64(&cacheMisses, 1)
				value, closer, err := db.Get(key)
				if err != nil && err != pebble.ErrNotFound {
					t.Errorf("Failed to get key: %v", err)
				}
				if closer != nil {
					if value != nil {
						cache.Add(keyStr, value)
					}
					closer.Close()
				}
			}
			reads++
		}
	}

	fmt.Printf("  Operations: %d writes, %d deletes, %d reads (cache: %d hits, %d misses)\n",
		writes, deletes, reads, cacheHits, cacheMisses)

	// Force flush to ensure all operations are persisted
	if err := db.Flush(); err != nil {
		t.Errorf("Failed to flush database: %v", err)
	}

	// Collect all keys in the database
	var keys []string
	iter, err := db.NewIter(nil)
	if err != nil {
		t.Fatalf("Failed to create iterator: %v", err)
	}
	defer iter.Close()

	for iter.First(); iter.Valid(); iter.Next() {
		key := make([]byte, len(iter.Key()))
		copy(key, iter.Key())
		keys = append(keys, string(key))
	}

	sort.Strings(keys) // Sort for consistent comparison

	fmt.Printf("  Final result: %d keys in database\n", len(keys))

	return keys, len(keys)
}

// Redis benchmark that mirrors BenchmarkRueidis
func runMiniRedisBenchmark(t *testing.T, data *benchmarkData) ([]string, int) {
	// Connect to Redis/Valkey (assumes running on localhost:6379)
	client, err := rueidis.NewClient(rueidis.ClientOption{
		InitAddress: []string{"localhost:6379"},
	})
	if err != nil {
		t.Fatalf("Failed to connect to Redis/Valkey: %v", err)
	}
	defer client.Close()

	// Test connection and clear database
	ctx := context.Background()
	if err := client.Do(ctx, client.B().Ping().Build()).Error(); err != nil {
		t.Fatalf("Failed to ping Redis/Valkey: %v", err)
	}
	if err := client.Do(ctx, client.B().Flushall().Build()).Error(); err != nil {
		t.Fatalf("Failed to flush Redis/Valkey: %v", err)
	}

	// Create deterministic generators
	zipf := &ZipfGenerator{
		zipf: rand.NewZipf(rand.New(rand.NewSource(detTestZipfSeed)), zipfS, zipfV, uint64(detTestNumKeys-1)),
	}
	opRand := rand.New(rand.NewSource(detTestOpRandSeed))

	fmt.Printf("  Using seeds: zipf=%d, opRand=%d\n", detTestZipfSeed, detTestOpRandSeed)

	// Track operations for debugging
	var writes, deletes, reads int

	for i := 0; i < detTestNumOps; i++ {
		keyIdx := zipf.Next()
		key := data.keys[keyIdx]
		keyStr := string(key)

		opType := opRand.Float64()

		if opType < deleteRatio {
			// Delete
			if err := client.Do(ctx, client.B().Del().Key(keyStr).Build()).Error(); err != nil {
				t.Errorf("Failed to delete key: %v", err)
			}
			deletes++
		} else if opType < deleteRatio+updateRatio {
			// Write
			value := data.values[keyIdx]
			if err := client.Do(ctx, client.B().Set().Key(keyStr).Value(string(value)).Build()).Error(); err != nil {
				t.Errorf("Failed to set key: %v", err)
			}
			writes++
		} else {
			// Read
			result := client.Do(ctx, client.B().Get().Key(keyStr).Build())
			if result.Error() != nil && !rueidis.IsRedisNil(result.Error()) {
				t.Errorf("Failed to get key: %v", result.Error())
			}
			if result.Error() == nil {
				result.ToString() // consume the result
			}
			reads++
		}
	}

	fmt.Printf("  Operations: %d writes, %d deletes, %d reads\n", writes, deletes, reads)

	// Collect all keys in Redis
	var keys []string
	scanResult := client.Do(ctx, client.B().Scan().Cursor(0).Build())
	if scanResult.Error() != nil {
		t.Fatalf("Failed to scan Redis keys: %v", scanResult.Error())
	}

	scanData, err := scanResult.AsScanEntry()
	if err != nil {
		t.Fatalf("Failed to parse scan result: %v", err)
	}

	for _, key := range scanData.Elements {
		keys = append(keys, key)
	}

	// Handle case where there are more keys (cursor-based scanning)
	cursor := scanData.Cursor
	for cursor != 0 {
		scanResult := client.Do(ctx, client.B().Scan().Cursor(cursor).Build())
		if scanResult.Error() != nil {
			t.Fatalf("Failed to continue scan: %v", scanResult.Error())
		}
		
		scanData, err := scanResult.AsScanEntry()
		if err != nil {
			t.Fatalf("Failed to parse scan continuation: %v", err)
		}
		
		for _, key := range scanData.Elements {
			keys = append(keys, key)
		}
		cursor = scanData.Cursor
	}

	sort.Strings(keys) // Sort for consistent comparison

	fmt.Printf("  Final result: %d keys in database\n", len(keys))

	return keys, len(keys)
}

// BadgerDB benchmark that mirrors BenchmarkBadgerDefault
func runMiniBadgerBenchmark(t *testing.T, data *benchmarkData) ([]string, int) {
	dir, err := os.MkdirTemp("", "badger-bench-deterministic-*")
	if err != nil {
		t.Fatalf("Failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(dir)

	opts := badger.DefaultOptions(dir).WithLogger(nil)
	db, err := badger.Open(opts)
	if err != nil {
		t.Fatalf("Failed to open BadgerDB: %v", err)
	}
	defer db.Close()

	// Create deterministic generators using configurable seeds
	zipf := &ZipfGenerator{
		zipf: rand.NewZipf(rand.New(rand.NewSource(detTestZipfSeed)), zipfS, zipfV, uint64(detTestNumKeys-1)),
	}
	// Use *rand.Rand for operation types to match original benchmark exactly
	opRand := rand.New(rand.NewSource(detTestOpRandSeed))

	fmt.Printf("  Using seeds: zipf=%d, opRand=%d\n", detTestZipfSeed, detTestOpRandSeed)

	// Track operations for debugging
	var writes, deletes, reads int

	for i := 0; i < detTestNumOps; i++ {
		keyIdx := zipf.Next()
		key := data.keys[keyIdx]

		// Use Float64() to match original benchmark exactly
		opType := opRand.Float64()

		if opType < deleteRatio {
			// Delete
			err := db.Update(func(txn *badger.Txn) error {
				return txn.Delete(key)
			})
			if err != nil {
				t.Errorf("Failed to delete key: %v", err)
			}
			deletes++
		} else if opType < deleteRatio+updateRatio {
			// Write
			value := data.values[keyIdx]
			err := db.Update(func(txn *badger.Txn) error {
				return txn.Set(key, value)
			})
			if err != nil {
				t.Errorf("Failed to set key: %v", err)
			}
			writes++
		} else {
			// Read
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
				t.Errorf("Failed to get key: %v", err)
			}
			reads++
		}
	}

	fmt.Printf("  Operations: %d writes, %d deletes, %d reads\n", writes, deletes, reads)

	// Debug: Check how many unique keys were accessed
	uniqueKeysAccessed := make(map[string]bool)

	// Re-run the same sequence to track unique keys (since we use same seeds)
	zipfDebug := &ZipfGenerator{
		zipf: rand.NewZipf(rand.New(rand.NewSource(detTestZipfSeed)), zipfS, zipfV, uint64(detTestNumKeys-1)),
	}

	for i := 0; i < detTestNumOps; i++ {
		keyIdx := zipfDebug.Next()
		key := data.keys[keyIdx]
		uniqueKeysAccessed[string(key)] = true
	}

	fmt.Printf("  Unique keys accessed: %d out of %d total keys\n", len(uniqueKeysAccessed), detTestNumKeys)
	fmt.Printf("  Expected remaining keys (writes - deletes): %d, actual: waiting...\n", writes-deletes)

	// Collect all keys in the database using BadgerDB iterator
	var keys []string
	err = db.View(func(txn *badger.Txn) error {
		it := txn.NewIterator(badger.DefaultIteratorOptions)
		defer it.Close()

		for it.Rewind(); it.Valid(); it.Next() {
			item := it.Item()
			key := make([]byte, len(item.Key()))
			copy(key, item.Key())
			keys = append(keys, string(key))
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Failed to iterate BadgerDB: %v", err)
	}

	sort.Strings(keys) // Sort for consistent comparison

	fmt.Printf("  Final result: %d keys in database\n", len(keys))

	return keys, len(keys)
}

func compareKeySlices(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}

	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}

	return true
}
