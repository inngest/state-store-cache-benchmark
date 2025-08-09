package main

import (
	"fmt"
	"os"

	"github.com/cockroachdb/pebble"
)

func main() {
	fmt.Printf("Generating static DB: %s\n", staticDBName)
	
	// Remove existing DB if it exists
	os.RemoveAll(staticDBName)
	
	data := generateBenchmarkData()

	opts := &pebble.Options{
		Cache: pebble.NewCache(64 << 20),
	}
	defer opts.Cache.Unref()

	db, err := pebble.Open(staticDBName, opts)
	if err != nil {
		fmt.Printf("Error opening DB: %v\n", err)
		os.Exit(1)
	}
	defer db.Close()

	batch := db.NewBatch()
	defer batch.Close()

	preloadCount := int(float64(len(data.keys)) * 0.7)
	for i := 0; i < preloadCount; i++ {
		value := data.getValueForKey(i)
		if err := batch.Set(data.keys[i], value, pebble.NoSync); err != nil {
			fmt.Printf("Error setting key: %v\n", err)
			os.Exit(1)
		}
		if batch.Count() >= 1000 {
			if err := batch.Commit(pebble.NoSync); err != nil {
				fmt.Printf("Error committing batch: %v\n", err)
				os.Exit(1)
			}
			batch.Reset()
		}
		if i%50000 == 0 {
			fmt.Printf("Progress: %d/%d keys (%.1f%%)\n", i, preloadCount, float64(i)*100/float64(preloadCount))
		}
	}

	if batch.Count() > 0 {
		if err := batch.Commit(pebble.Sync); err != nil {
			fmt.Printf("Error final commit: %v\n", err)
			os.Exit(1)
		}
	}

	if err := db.Flush(); err != nil {
		fmt.Printf("Error flushing: %v\n", err)
		os.Exit(1)
	}

	fmt.Printf("Successfully created static DB with %d keys\n", preloadCount)
}