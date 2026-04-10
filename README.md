# FerroKV 🦀

**A high-performance, single-node Key-Value store written in Rust.**

FerroKV features a custom **Log-Structured Merge-Tree (LSM-Tree)** storage engine optimized for high-throughput writes using a **group-commit Write-Ahead Log (WAL)**. It serves clients over a clean gRPC API and includes a built-in lease-based distributed lock manager.

---

## Project Architecture

FerroKV is organized into clean, modular crates — each responsible for a distinct layer of the system:

| Crate               | Responsibility                                             |
| ------------------- | ---------------------------------------------------------- |
| `ferrokv-storage`   | Core LSM-Tree engine (WAL, MemTable, SSTables, compaction) |
| `ferrokv-lock`      | Lightweight in-memory lease-based lock manager             |
| `ferrokv-server`    | gRPC server + HTTP Prometheus metrics endpoint             |
| `ferrokv-proto`     | Protobuf / gRPC service definitions                        |
| `ferrokv-clientSDK` | Rust client with retry logic                               |
| `ferrokv-bench`     | Performance benchmarking tool                              |

### System Architecture Diagram

```mermaid
graph TD
    subgraph Clients["Clients & Observability"]
        C["KvClient / bench"]
        P["Prometheus"]
    end

    subgraph Server["ferrokv-server"]
        GRPC["gRPC Server (Tonic)"]
        MS["Metrics Server (HTTP)"]
        GRPC --- KS["KvService"]
        GRPC --- LS["LockService"]
    end

    subgraph Lock["ferrokv-lock"]
        LM["In-Memory Leases"]
    end

    subgraph Storage["ferrokv-storage (LSM Engine)"]
        subgraph WritePath["Group-Commit Write Path"]
            WL["WAL Writers"]
            MPSC["mpsc Channel"]
            CL["WAL Commit Loop (Batched fsync)"]
            RW["Engine RwLock"]
        end
        MT["MemTable (BTreeMap)"]

        WL -- "1. Send Record" --> MPSC
        MPSC -- "2. Batch" --> CL
        CL -- "3. Confirm Durability" --> WL
        WL -- "4. Acquire Lock" --> RW
        RW -- "5. Insert" --> MT
    end

    subgraph Disk["Disk Storage"]
        WAL["wal.log"]
        SST0["SSTables (Level 0)"]
        SSTN["SSTables (Level 1..N)"]
    end

    C -- "gRPC" --> GRPC
    P -- "HTTP /metrics" --> MS

    LS --> LM
    KS --> WL
    KS -- "Read: MemTable" --> MT
    KS -- "Read: Fallback" --> SST0
    KS -- "Read: Fallback" --> SSTN

    CL -- "fsync" --> WAL
    MT -- "Background Flush" --> SST0
    SST0 -- "Background Compaction" --> SSTN
```

### Write Path — Step by Step

1. A writer serializes its payload and sends it to the WAL commit loop over an `mpsc` channel — **no engine lock held yet**.
2. The WAL commit loop **batches** all pending records from concurrent writers into a single buffer.
3. One combined `fdatasync` is issued for the entire batch.
4. The commit loop **confirms durability** back to each waiting writer.
5. Each writer then acquires the engine `RwLock` and inserts into the in-memory **MemTable**.

### Read Path — Step by Step

1. Check the active **MemTable** (in-memory BTreeMap).
2. If not found, scan **Level-0 SSTables** (most recent flushes).
3. If not found, scan **Level-1..N SSTables** (compacted tiers).

---

## Key Design Trade-offs & Optimizations

### 1. Group-Commit WAL Batching

**Problem:** A naive WAL implementation calls `fdatasync` per write. On a typical NVMe drive, each `fdatasync` takes ~1–2 ms, capping throughput at roughly **800 ops/s** regardless of concurrency.

**Solution:** FerroKV's WAL commit loop collects all concurrent write requests, flushes them together in one buffer, and issues a **single `fdatasync`** per batch — amortizing the syscall cost across N concurrent writers.

| Dimension     | Impact                                                                  |
| ------------- | ----------------------------------------------------------------------- |
| **Trade-off** | Marginally higher single-threaded latency (channel round-trip overhead) |
| **Gain**      | Order-of-magnitude throughput improvement under concurrent load         |

---

### 2. Lock-Free WAL Appends → Hot MemTable

**Problem:** Traditional engines hold a global write lock during both the WAL append and the MemTable insert. This serializes all writes, wasting time on the slow `fdatasync` while holding the lock.

**Solution:** WAL durability is confirmed _before_ the engine `RwLock` is acquired. The lock's critical section is reduced strictly to the in-memory BTreeMap insertion (~1 µs).

| Dimension     | Impact                                                                                                                                             |
| ------------- | -------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Trade-off** | Requires safe WAL truncation logic: a `committed_seq` pointer ensures no deferred-but-durable writes are pruned before being flushed to an SSTable |
| **Gain**      | Near-zero engine lock contention; critical section is a pure in-memory operation                                                                   |

---

### 3. Single-Node Standalone Architecture

FerroKV deliberately omits distributed consensus (e.g., Raft). Replication and failover are external concerns.

| Dimension     | Impact                                                             |
| ------------- | ------------------------------------------------------------------ |
| **Trade-off** | No automatic multi-node replication or high-availability failover  |
| **Gain**      | Dramatically simpler codebase; latency is bounded only by hardware |

---

## Usage

### 1. Build & Run

```bash
cargo build --release
cargo run --release -p ferrokv-server
```

### 2. Configuration (`ferrokv.toml`)

```toml
kv_addr      = "0.0.0.0:6379"
metrics_addr = "0.0.0.0:9090"
data_dir     = "./data"
```

### 3. Client SDK

```rust
use ferrokv_clientSDK::KvClient;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let client = KvClient::connect("http://127.0.0.1:6379").await?;

    client.put(b"hello", b"world", None).await?;
    let value = client.get(b"hello").await?;

    Ok(())
}
```

### 4. Run the Benchmark

```bash
cargo run --release -p ferrokv-bench -- \
  --addr 127.0.0.1:6379 \
  --ops 1000000 \
  --concurrency 32
```

#### Benchmark Results (1,000,000 ops · concurrency = 32)

**PUT** — group-commit batching active

```
┌── PUT ─────────────────────────────
│ throughput  : 7640 ops/s
│ latency (µs):
│   p50       : 5091
│   p90       : 6095
│   p95       : 6847
│   p99       : 9263
│   p99.9     : 14247
│   max       : 303103
└────────────────────────────────────
```

**GET** — direct MemTable / SSTable reads

```
┌── GET ─────────────────────────────
│ throughput  : 19263 ops/s
│ latency (µs):
│   p50       : 1526
│   p90       : 2008
│   p95       : 2211
│   p99       : 3021
│   p99.9     : 6151
│   max       : 39519
└────────────────────────────────────
```

**DELETE** — tombstone writes via group-commit

```
┌── DELETE ──────────────────────────
│ throughput  : 8707 ops/s
│ latency (µs):
│   p50       : 2393
│   p90       : 5771
│   p95       : 6027
│   p99       : 8303
│   p99.9     : 12383
│   max       : 359423
└────────────────────────────────────
```

> **Note:** Maximum sustained throughput is primarily bound by NVMe/SSD `fdatasync` speed for WAL batching groups.

---

## Metrics

FerroKV exposes a Prometheus metrics endpoint at `http://0.0.0.0:9090/metrics` (configurable via `metrics_addr` in `ferrokv.toml`).

### Available Metrics

| Metric                                | Type      | Description                                      |
| ------------------------------------- | --------- | ------------------------------------------------ |
| `ferrokv_requests_total`              | Counter   | Total gRPC requests, labeled by `method`         |
| `ferrokv_request_duration_seconds`    | Histogram | Request latency, labeled by `method`             |
| `ferrokv_wal_writes_total`            | Counter   | Total WAL write operations                       |
| `ferrokv_wal_batch_size`              | Histogram | Operations batched per group-commit cycle        |
| `ferrokv_wal_commit_latency_seconds`  | Histogram | WAL commit + `fsync` duration                    |
| `ferrokv_memtable_entries`            | Gauge     | Current number of entries in the active MemTable |
| `ferrokv_memtable_size_bytes`         | Gauge     | Approximate MemTable memory usage                |
| `ferrokv_sstables_total`              | Gauge     | Total SSTable files across all levels            |
| `ferrokv_compaction_running`          | Gauge     | Number of currently running compaction jobs      |
| `ferrokv_compaction_duration_seconds` | Histogram | Duration of compaction jobs                      |
| `ferrokv_lock_acquires_total`         | Counter   | Lock acquire attempts, labeled by `status`       |
| `ferrokv_lock_holds`                  | Gauge     | Currently held distributed locks                 |
| `ferrokv_active_connections`          | Gauge     | Active gRPC connections                          |

### Example PromQL Queries

```promql
# Requests per second by gRPC method
rate(ferrokv_requests_total[1m])

# P99 latency for Put operations
histogram_quantile(
  0.99,
  sum(rate(ferrokv_request_duration_seconds_bucket{method="Put"}[5m])) by (le)
)

# Average WAL batch size over the last 5 minutes
rate(ferrokv_wal_batch_size_sum[5m]) / rate(ferrokv_wal_batch_size_count[5m])
```

---

## Future Work

- **Multi-node replication** via Raft consensus for HA and horizontal scale-out
- **Native TTL support** in the storage layer (key expiry without tombstone accumulation)
- **Range scan / iteration API** over key prefixes
- **Snapshot, backup, and restore** utilities for operational safety
- **Multi-language client SDKs** — Go, Python, Node.js
- **Grafana dashboard templates** for out-of-the-box observability

---

## License

This project is licensed under the [MIT License](LICENSE).

---

_FerroKV — High-performance Rust LSM Key-Value Store with gRPC and distributed locking._  
_Made with ❤️ and careful `fsync` calls._
