# Performance Benchmarks (`v1.0.0`)

All numbers measured verbatim via:

```bash
go test -run=^$ -bench=. -benchmem -benchtime=1s ./internal/crypto ./internal/wal ./internal/orchestrator
```

## Environment

- **Go**: `go1.24.3 linux/amd64`
- **CPU**: `Intel(R) Xeon(R) CPU @ 2.30GHz` (`4` vCPUs, `GOMAXPROCS=4`)
- **Storage**: Virtualized remote VM disk (`ext4` overlay; synchronous `fsync` reflects container storage latency)

## Measured Results

| Benchmark | Iterations | Latency (`ns/op`) | Approx. Throughput | Memory (`B/op`) | Allocs (`allocs/op`) |
| :--- | ---: | ---: | ---: | ---: | ---: |
| `BenchmarkCryptoConditionVerify-4` | 2,923,039 | **402.6 ns** (`0.40 µs`) | ~2,484,000 checks/sec | 32 B | 1 |
| `BenchmarkWALReplay1000Events-4` | 247 | **5,052,549 ns** (`5.05 ms`) | ~198,000 events/sec | 1,079,318 B | 17,759 |
| `BenchmarkAtomicPvPOrchestrationMemoryWAL-4` | 6,903 | **153,094 ns** (`153 µs`) | ~6,532 sagas/sec | 54,786 B | 339 |
| `BenchmarkAtomicPvPOrchestrationFsyncWAL-4` | 9 | **123,329,897 ns** (`123.3 ms`) | ~8.1 sagas/sec | 58,808 B | 379 |
| `BenchmarkParallelShardedPvP64Shards-4` | 7,902 | **145,707 ns** (`146 µs`) | ~6,863 sagas/sec | 57,149 B | 340 |

## Engineering Notes

1. **Pure-Crypto Overhead Is Negligible (`402.6 ns/op`)**: Constant-time XRPL `PREIMAGE-SHA-256` DER parsing + SHA-256 verification allocates only 32 bytes (the extracted preimage).
2. **Memory WAL vs. Synchronous `fsync` WAL**: Every atomic PvP saga appends ~20 durable WAL records (idempotency reservation, genesis snapshot, transitions, leg updates). On this VM's virtualized disk, per-append `fsync` takes ~6 ms/write (`123.3 ms/saga`). In production, **group commit** (batching concurrent shards' appends into one `fsync` per 1–2 ms) or NVMe-backed replicated logs removes the `fsync` bottleneck while keeping crash-safe durability.
3. **Sharding Scales Beyond Mutex Contention**: With 64 independent FNV-1a shards, parallel cross-account sagas complete in **`145.7 µs/op`**, slightly faster per-op than single-threaded memory WAL (`153.1 µs/op`) despite concurrent shard synchronization.

## Reproduce

```bash
make bench
# or:
go test -run=^$ -bench=. -benchmem -benchtime=1s ./internal/crypto ./internal/wal ./internal/orchestrator
```
