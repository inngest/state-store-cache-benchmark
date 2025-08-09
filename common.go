package main

import (
	"crypto/rand"
	"fmt"
	mrand "math/rand"
	"os"
	"strconv"
)

const (
	keySize       = 16
	numKeys       = 500_000
	numValues     = 10000
	staticDBName  = "pebble-bench-static.db"
	valueSizeSeed = 54321 // Fixed seed for consistent value sizes across runs

	// Benchmark configuration
	defaultNumWorkers = 5 // Default number of concurrent goroutines

	minValueSize = 512             // 512B minimum value size
	maxValueSize = 4 * 1024 * 1024 // 4MB maximum value size

	// Weight distribution - heavily biased toward small values
	smallValueWeight = 900 // 90.0% of values will be small (512B-8KB)
	medValueWeight   = 99  // 9.9% of values will be medium (8KB-512KB)
	largeValueWeight = 1   // 0.1% of values will be large (512KB-4MB)
)

type benchmarkData struct {
	keys         [][]byte
	values       [][]byte // Preloaded values pool
	existingKeys map[string]bool
}

var sharedBenchmarkData *benchmarkData

// getNumWorkers returns the number of workers from environment variable or default
func getNumWorkers() int {
	if envWorkers := os.Getenv("NUM_WORKERS"); envWorkers != "" {
		if workers, err := strconv.Atoi(envWorkers); err == nil && workers > 0 {
			return workers
		}
	}
	return defaultNumWorkers
}

func generateBenchmarkData() *benchmarkData {
	// Return cached data if already generated
	if sharedBenchmarkData != nil {
		return sharedBenchmarkData
	}
	data := &benchmarkData{
		keys:         make([][]byte, numKeys),
		values:       make([][]byte, numValues),
		existingKeys: make(map[string]bool),
	}

	// Generate keys
	for i := 0; i < numKeys; i++ {
		key := make([]byte, keySize)
		rand.Read(key)

		data.keys[i] = key
		data.existingKeys[string(key)] = true
	}

	// Generate values with exponential distribution favoring smaller sizes
	rng := mrand.New(mrand.NewSource(valueSizeSeed))
	var totalSize int64
	minObserved := maxValueSize
	maxObserved := 0

	// Size buckets with strong bias toward small values
	smallMin, smallMax := minValueSize, 8*1024   // 512B-8KB (80%)
	medMin, medMax := 8*1024, 512*1024           // 8KB-512KB (19.9%)
	largeMin, largeMax := 512*1024, maxValueSize // 512KB-4MB (0.1%)

	for i := 0; i < numValues; i++ {
		var size int

		// Use weighted random selection
		r := rng.Intn(1000) // Using 1000 for 0.1% precision
		if r < smallValueWeight {
			// Small value (80.0% chance)
			size = smallMin + rng.Intn(smallMax-smallMin)
		} else if r < smallValueWeight+medValueWeight {
			// Medium value (19.9% chance)
			size = medMin + rng.Intn(medMax-medMin)
		} else {
			// Large value (0.1% chance)
			size = largeMin + rng.Intn(largeMax-largeMin)
		}

		// Track statistics
		totalSize += int64(size)
		if size < minObserved {
			minObserved = size
		}
		if size > maxObserved {
			maxObserved = size
		}

		value := make([]byte, size)
		rand.Read(value)
		data.values[i] = value
	}

	// Print value size statistics and worker count (only once when data is generated)
	avgSize := totalSize / int64(numValues)
	fmt.Printf("Generated %d values: avg=%d bytes (%.1fKB), min=%d, max=%d. Using %d workers.\n",
		numValues, avgSize, float64(avgSize)/1024.0, minObserved, maxObserved, getNumWorkers())

	// Cache the generated data
	sharedBenchmarkData = data
	return data
}

// getValueForKey returns a deterministic value from the pool for a given key index
func (d *benchmarkData) getValueForKey(keyIdx int) []byte {
	// Use key index to deterministically select from value pool
	valueIdx := keyIdx % numValues
	return d.values[valueIdx]
}
