# streamtail

Async log ingestion CLI in Rust using Tokio. Concurrent file tailing with lock-free ring buffer, backpressure, and benchmarking.

## Build

```bash
cargo build --release
```

## Run Commands

**Tail files:**
```bash
cargo run --release -- /path/to/app.log /path/to/worker.log
```

**Custom config (capacity, watermarks, metrics interval):**
```bash
cargo run --release -- \
  --capacity 4096 \
  --high-watermark 3072 \
  --low-watermark 1024 \
  --metrics-interval 500 \
  app.log worker.log
```

**Benchmark (200K+ events/sec stress test):**
```bash
cargo run --release -- \
  --bench \
  --bench-duration 10 \
  --bench-producers 8
```

**Stop:** Press `CTRL+C`

## Benchmark Output

```
=== Benchmark Results ===

Total events processed: 2000000
Total bytes: 128000000
Duration: 10.05s
Throughput: 198107.9 events/sec
Avg latency: 42.18 µs
P99 latency: 128.45 µs
Max latency: 2048 µs

✓ ACHIEVED: 200K+ events/sec
✓ ACHIEVED: Sub-millisecond p99 latency (128.45 µs)
```

## Tail Output

```
metrics | lines=14200 bytes=987654 lps=7021.9 avg_latency_us=84.2 max_latency_us=2511 queue_depth=31 paused=false
```

## CLI Options

```
--capacity <N>              Ring buffer capacity (default: 2048)
--high-watermark <N>        Backpressure trigger (default: 75% of capacity)
--low-watermark <N>         Resume threshold (default: 25% of capacity)
--metrics-interval <MS>     Metrics print interval (default: 1000ms)
--bench                     Run benchmark mode
--bench-duration <S>        Benchmark duration (default: 5s)
--bench-producers <N>       Number of producers (default: 4)
-h, --help                  Show help
```

## Features

- Lock-free ring buffer (`crossbeam::queue::ArrayQueue`)
- Concurrent file tailing per Tokio task
- Dynamic backpressure with high/low watermarks
- Real-time metrics aggregation
- P99 latency calculation
- Graceful shutdown on Ctrl+C
- Fully configurable via CLI flags


