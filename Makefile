.PHONY: gen bench pebble lru deterministic clean help up down bench_all

gen:
	@echo "Generating static test data..."
	go run main.go common.go

bench:
	@echo "Running benchmarks..."
	go test -bench=. -tags=bench -benchtime=5s -count=3 -benchmem

pebble:
	@echo "Running PebbleDB benchmarks..."
	go test -bench=BenchmarkPebble -benchtime=5s

lru:
	@echo "Running LRU cache benchmarks..."
	go test -bench=BenchmarkPebbleWith -benchtime=5s

deterministic:
	@echo "Testing deterministic behavior..."
	go test -v -run TestDeterministicBehavior

clean:
	@echo "Cleaning up..."
	rm -rf pebble-bench-static.db

up:
	@echo "Starting Valkey with Docker Compose..."
	docker-compose up -d

down:
	@echo "Stopping Valkey and cleaning up..."
	docker-compose down -v

bench_all:
	@echo "Running benchmarks with different worker counts..."
	@for workers in 1 5 20; do \
		echo ""; \
		echo "==================== $$workers WORKERS ===================="; \
		NUM_WORKERS=$$workers $(MAKE) bench; \
	done

help:
	@echo "Available targets:"
	@echo "  bench        - Run all benchmarks"
	@echo "  pebble       - Run only PebbleDB benchmarks"
	@echo "  lru          - Run only LRU cache benchmarks"
	@echo "  deterministic - Test deterministic seeding behavior"
	@echo "  up           - Start Valkey with Docker Compose"
	@echo "  down         - Stop Valkey and clean up"
	@echo "  bench_all    - Run benchmarks with worker matrix (1,5,20,100)"
	@echo "  clean        - Remove generated data"
	@echo "  help         - Show this help"
