# Spark vs Flink vs Beam/Dataflow — Architecture Deep Dive

Notes from a working session on processing a 20GB CSV (140M rows) through Spark into an Iceberg lakehouse. The questions evolved from "how does Spark handle files larger than RAM" into a full architectural comparison of the three major stream/batch processing frameworks.

---

## 1. How Spark Partitions a Large CSV

When you call `spark.read.csv("20gb_file.csv")`, Spark **does not load the file into memory**. Instead:

1. **Hadoop's `TextInputFormat`** scans the file and splits it at **line boundaries** into chunks called **input splits**
2. The split size defaults to `spark.sql.files.maxPartitionBytes` = **128MB**
3. So a 20GB file becomes **~156 partitions** (20,480MB / 128MB)

Each partition is just a byte-range pointer (e.g., "bytes 0–128MB"). No data is read yet — Spark is **lazy**.

### How Partitions Map to CPU Cores

With `local[*]` on a machine with 8 cores:

```
20GB CSV → 156 partitions

Core 1: [partition 1] → [partition 9]  → [partition 17] → ...
Core 2: [partition 2] → [partition 10] → [partition 18] → ...
Core 3: [partition 3] → [partition 11] → [partition 19] → ...
...
Core 8: [partition 8] → [partition 16] → [partition 24] → ...
```

- Each core processes **one partition at a time** (one Spark **task**)
- When a task finishes, the core picks up the next unprocessed partition
- With 8 cores and 156 partitions, each core processes ~20 partitions **sequentially**
- At any moment, only **8 x 128MB = ~1GB** of raw CSV data is in memory

### What Happens When Memory Is Tight

If a partition's processed data exceeds available execution memory:

1. Spark **spills to local disk** (serializes excess data to temp files)
2. When needed again, it reads back from disk
3. This is automatic and transparent — just slower

Key memory config:

- `spark.driver.memory` — total JVM heap (default 1GB)
- `spark.memory.fraction` — 60% of heap for execution + caching
- So with 4GB heap → ~2.4GB for execution → ~300MB per core for 8 concurrent tasks

### Why This Works With 20GB on a 16GB RAM Machine

| What | Size |
|------|------|
| Full CSV file | 20GB |
| Partitions in memory at once | 8 x 128MB = 1GB raw |
| After parsing to columnar format | Even smaller (~400-600MB) |
| Spark JVM overhead | ~1.5GB |
| **Total RAM needed** | **~3-4GB** |

The key insight: **Spark never needs the whole file in memory**. It streams through partitions, processes them one at a time per core, and writes results incrementally. The file size is limited by **disk space**, not RAM.

### How Spark Knows the File Is Fully Read

Spark doesn't "keep reading until EOF." The splits are **pre-computed before any reading begins**:

```
Step 1: Driver calls FileInputFormat.getSplits()
        ┌──────────────────────────────────────────┐
        │  File: users_bulk_20gb.csv (18 GB)       │
        │  Block size: 128 MB                      │
        │                                          │
        │  Split 0:  bytes [0 .. 128MB)            │
        │  Split 1:  bytes [128MB .. 256MB)        │
        │  ...                                     │
        │  Split 139: bytes [17.8GB .. 18GB)       │
        └──────────────────────────────────────────┘
        Driver knows EXACTLY how many splits exist
        before any executor reads a single byte.

Step 2: Each split becomes a Task on the DAG scheduler
        Driver tracks: 140 tasks total, N completed, M running

Step 3: Each task's LineRecordReader reads its byte range
        ┌─────────────────────────────────────┐
        │ Task 0: LineRecordReader            │
        │   start = 0, end = 128MB            │
        │                                     │
        │   while (pos < end):                │
        │       line = readLine()             │
        │       emit(line)                    │
        │                                     │
        │   // Reader hits byte offset >= end │
        │   // → this split is DONE           │
        │   // (reads one extra line past     │
        │   //  boundary to avoid splitting   │
        │   //  a row in half)                │
        └─────────────────────────────────────┘

Step 4: When ALL 140 tasks report "complete" → Stage 1 is done
```

The file size is known upfront from the filesystem metadata. The driver pre-computes all splits, assigns them as tasks, and tracks completion.

---

## 2. Spark vs Flink vs Beam — Architecture Comparison

### The Core Philosophical Difference

| Framework | Mental Model | Core Abstraction |
|-----------|-------------|-----------------|
| **Spark** | Batch-first, streaming bolted on | RDD / DataFrame (bounded dataset) |
| **Flink** | Stream-first, batch is a special case | DataStream (unbounded stream) |
| **Beam** | Programming model only, no engine | PCollection + Pipeline (portable API) |

### Apache Spark — Micro-Batch Architecture

```
                        Driver (JVM)
                            │
                    ┌───────┼───────┐
                    ▼       ▼       ▼
                Executor  Executor  Executor    ← Worker JVMs
                  │         │         │
               [Task]    [Task]    [Task]       ← One task per partition
                  │         │         │
               Partition  Partition  Partition   ← 128MB chunks of CSV
```

Key architectural trait — **stage barriers**:

```
Stage 1: Read CSV + Clean        Stage 2: Repartition + Write
┌──────────────────────┐         ┌──────────────────────┐
│ Task 1: read part 0  │         │ Task 1: write part 0 │
│ Task 2: read part 1  │──Shuffle──▶ Task 2: write part 1 │
│ Task 3: read part 2  │         │ Task 3: write part 2 │
│ ...                  │         │ ...                  │
└──────────────────────┘         └──────────────────────┘
         ALL tasks in Stage 1 must finish
         before Stage 2 begins
```

Spark **materializes intermediate data** between stages (shuffle write to disk). This is why it's resilient — if a task fails, only that partition is recomputed. But it also means **latency**, because no pipelining happens across stage boundaries.

### Apache Flink — Continuous Streaming Architecture

```
                     JobManager
                         │
                 ┌───────┼───────┐
                 ▼       ▼       ▼
            TaskManager TaskManager TaskManager  ← Worker processes
                 │       │       │
              [Slot]  [Slot]  [Slot]             ← Fixed resource containers
                 │       │       │
            ┌────┴────┐  │  ┌───┴────┐
            ▼         ▼  ▼  ▼        ▼
         Source →  Map → KeyBy → Sink            ← Operator chain (pipelined)
```

Key architectural trait — **pipelined execution**:

```
         No barrier! Records flow continuously
         ─────────────────────────────────────▶

Source(CSV)  →  Clean/Validate  →  Repartition  →  Iceberg Sink
   │                │                   │               │
   record 1 ──▶  validate 1 ──▶   shuffle 1 ──▶   write 1
   record 2 ──▶  validate 2 ──▶   shuffle 2 ──▶   write 2
   record 3 ──▶  validate 3 ──▶   shuffle 3 ──▶   write 3
```

Records don't wait for all peers. As soon as record 1 is cleaned, it flows to the next operator:

- **Lower latency** — first records hit the sink while the source is still reading
- **Continuous memory recycling** — no need to hold an entire stage's output
- **But** — fault recovery is more complex (requires **checkpointing** the entire stream state)

### Apache Beam — Portable Programming Model (Not an Engine)

```
┌──────────────────────────────────────────────┐
│              Beam Pipeline (SDK)              │
│                                              │
│  CSV ──▶ ParDo(Clean) ──▶ GroupByKey ──▶ Sink │
│                                              │
│              Beam Model / API                │
└──────────────┬───────────────────────────────┘
               │  Translates to
       ┌───────┼───────┬───────────┐
       ▼       ▼       ▼           ▼
    Spark   Flink   Dataflow    Samza      ← Runners (actual engines)
   Runner   Runner   Runner    Runner
```

Beam is **not an execution engine**. It's a unified API that compiles to different runners. The tradeoff: **portability vs optimization**. Beam's abstraction sits above the engines, so you lose access to engine-specific optimizations (Spark's Catalyst optimizer, Flink's managed state tuning).

### Side-by-Side for a Bulk CSV Insert Task

| Aspect | Spark | Flink | Beam |
|--------|-------|-------|------|
| **Execution model** | Micro-batch (stage barriers) | Continuous pipelining | Depends on runner |
| **How CSV is read** | Hadoop InputFormat splits (128MB) | Source operator emits records continuously | `ReadFromText` → runner decides |
| **Clean/validate step** | Transforms per-partition, materialized before shuffle | Records flow through operator chain without barrier | `ParDo` / `Filter` → runner decides |
| **Dedup by ID** | Full shuffle + window function | Keyed state (local, no global shuffle) | `GroupByKey` → runner decides |
| **Write to Iceberg** | Batch commit after all partitions complete | Continuous commits at checkpoint intervals | Via Iceberg Beam sink |
| **Fault tolerance** | Recompute lost partition (lineage) | Restore from checkpoint (snapshot state) | Runner-dependent |
| **Memory model** | Partition must fit in memory (or spill) | Record-by-record, bounded buffers | Runner-dependent |
| **Latency** | Higher (wait for stage completion) | Lower (pipelined) | Runner-dependent |
| **GCP native** | Dataproc (managed Spark) | No managed Flink on GCP | **Dataflow** (fully managed, autoscaling) |

---

## 3. Full Shuffle + Window Function (Spark) vs Keyed State (Flink)

### Spark: Full Shuffle + Window Function

This is what happens with:

```python
window = Window.partitionBy("id").orderBy(F.monotonically_increasing_id())
df.withColumn("_rn", F.row_number().over(window)).filter("_rn = 1")
```

**Phase 1: Map Side (before shuffle)**

Each partition computes which shuffle bucket each row belongs to:

```
Partition 0 (128MB of CSV)              Partition 1 (128MB of CSV)
┌────────────────────────┐              ┌────────────────────────┐
│ id=1, Alice, MY        │              │ id=1, Alice Dup, MY    │
│ id=2, Bob, SG          │              │ id=3, Carol, US        │
│ id=4, Dave, JP         │              │ id=5, Eve, AU          │
└────────────────────────┘              └────────────────────────┘
        │                                       │
        ▼ hash(id) % num_partitions             ▼
┌──────────────────┐                    ┌──────────────────┐
│ Shuffle Write:   │                    │ Shuffle Write:   │
│  bucket 0: id=4  │                    │  bucket 0: id=3,5│
│  bucket 1: id=1,2│                    │  bucket 1: id=1  │
└──────────────────┘                    └──────────────────┘
        │                                       │
        └──── Written to LOCAL DISK ────────────┘
              (shuffle files)
```

**Phase 2: Shuffle (network transfer)**

Every row with the same `id` must end up on the same machine:

```
                    NETWORK SHUFFLE

Shuffle bucket 0 from ALL partitions → Reducer 0
Shuffle bucket 1 from ALL partitions → Reducer 1

Reducer 0 receives:              Reducer 1 receives:
┌──────────────────┐             ┌──────────────────────────┐
│ id=4, Dave       │             │ id=1, Alice    (from P0) │
│ id=3, Carol      │             │ id=1, Alice Dup (from P1)│ ← BOTH copies
│ id=5, Eve        │             │ id=2, Bob      (from P0) │    now LOCAL
└──────────────────┘             └──────────────────────────┘
```

**Phase 3: Window Function (per reducer)**

Now that all rows with the same `id` are co-located, the window function runs locally:

```
Reducer 1 — Window.partitionBy("id"):

  Group id=1:
    ┌──────────────────────────────┐
    │ row_number() over orderBy:   │
    │   Alice       → _rn = 1  ✓  │
    │   Alice Dup   → _rn = 2  ✗  │ ← filtered out
    └──────────────────────────────┘
```

**Why this is expensive**: For 140M rows, every single row must be serialized, written to disk, read by the reducer, deserialized, and sorted by `id`. That's a full data movement of the entire 18GB.

### Flink: Keyed State

No shuffle phase. Records are routed and deduped record-by-record.

**Setup: Key partitioning at deploy time**

```
JobManager pre-computes (at DAG deploy time):
  key-group 0 (id % 160 == 0) → TaskManager A, Slot 0
  key-group 1 (id % 160 == 1) → TaskManager A, Slot 1
  ...
  This mapping is FIXED for the lifetime of the job.
```

**Runtime: Record-by-record routing**

```
Source reads CSV record-by-record:
  record {id=1, Alice} ──hash(1)──▶ Slot 1
  record {id=2, Bob}   ──hash(2)──▶ Slot 2
  record {id=1, Dup}   ──hash(1)──▶ Slot 1  ← same slot as first id=1
```

**At the slot: Local state lookup**

```
Slot 1 receives record {id=1, Alice}:
┌─────────────────────────────────────┐
│  State Backend (RocksDB):           │
│  key=1 → NOT FOUND                  │
│  Action: PUT(key=1, seen=true)      │
│          EMIT record downstream     │  ← Alice goes to Iceberg sink
└─────────────────────────────────────┘

Slot 1 receives record {id=1, Alice Dup}:
┌─────────────────────────────────────┐
│  State Backend (RocksDB):           │
│  key=1 → FOUND (seen)              │
│  Action: DROP record                │  ← Duplicate discarded
└─────────────────────────────────────┘
```

### Comparison

| | Spark Shuffle | Flink Keyed State |
|---|---|---|
| **Data movement** | ALL 140M rows shuffled to disk then read back | Records routed once to correct slot |
| **Storage** | Full rows materialized on disk | Only state key (`id → seen`) in RocksDB |
| **Memory for dedup** | Must hold entire id-group for window sort | One key lookup per record (O(1)) |
| **Blocking** | Stage 2 cannot start until ALL of Stage 1 finishes | Record flows through immediately |
| **State size for 140M unique IDs** | 18GB shuffle files on disk | ~2GB in RocksDB (just id → boolean) |

---

## 4. The "Newer Duplicate" Problem in Flink

### The Problem

With naive Flink dedup, if a row with a duplicate `id` has a **newer `updated_at`**, it gets discarded because the older row was already streamed and sunk:

```
Record 1: {id=1, Alice, updated_at="2025-01-01"}
    → Slot 1: state[1] = NOT FOUND → EMIT → written to Iceberg ✓

Record 2: {id=1, Alice, updated_at="2025-06-01"}  ← NEWER
    → Slot 1: state[1] = FOUND → DROP ✗  ← WRONG!
```

In Spark, the window function sees ALL rows at once and can pick the best one. Flink processes record-by-record and can't look ahead.

### Approach 1: Store Value in State, Not Just a Boolean

Compare `updated_at` against state. If newer, emit the update too:

```
Slot 1 receives {id=1, updated_at="2025-06-01"}:
  State: key=1 → updated_at="2025-01-01"
  "2025-06-01" > "2025-01-01" → NEWER!
  Update state, EMIT the newer record
```

But now **both rows were emitted**. The sink must handle upserts.

### Approach 2: Sink-Level Upsert

The Iceberg sink buffers records between checkpoints:

```
Checkpoint interval: 60 seconds

Buffer (in memory):
  id=1 → {Alice, "2025-01-01"}     ← first arrival
  id=1 → {Alice, "2025-06-01"}     ← OVERWRITES in buffer

On checkpoint trigger:
  Flush buffer → Iceberg MERGE INTO
  Only {id=1, "2025-06-01"} is written  ← Newest wins
```

### Approach 3: Timer-Based Window

Buffer per key for N seconds, then emit only the best:

```
onRecord({id=1, "2025-01-01"}):
  state.best = {id=1, "2025-01-01"}
  registerTimer(now + 5 seconds)

onRecord({id=1, "2025-06-01"}):       ← arrives 2s later
  "2025-06-01" > state.best → replace
  state.best = {id=1, "2025-06-01"}

onTimer(fires at +5s):
  EMIT state.best → {id=1, "2025-06-01"}  ✓
```

Trades **latency** (the 5-second wait) for **correctness** (only best row emitted).

### Summary

| | Spark | Flink (naive) | Flink (stateful compare) | Flink (timer-based) |
|---|---|---|---|---|
| **Correctness** | Always correct for batch | Wrong for "keep newest" | Correct, sink must support upsert | Correct, single emit |
| **Latency** | High (full stage) | Low | Low | Medium (buffer window) |
| **Complexity** | Simple | Simple | Medium | Medium |

The fundamental tradeoff: Spark knows it has seen **all** rows (bounded). Flink **never** knows if more rows are coming (stream is unbounded), so it must use workarounds.

---

## 5. Bounded vs Unbounded Data

Flink **can** process bounded data — it has a dedicated `BATCH` execution mode. But it's not what it was built for.

| | Bounded (CSV file) | Unbounded (streams) |
|---|---|---|
| **Spark** | Native strength | Works via micro-batch (1-5s latency) |
| **Flink** | Works but overkill | Native strength (millisecond latency) |

### Real-World Unbounded Data Examples

#### CDC Pipeline (What This Project Does)

```
PostgreSQL WAL → Debezium → Pub/Sub → ??? → Iceberg

This stream NEVER ends:
  Monday 09:00  → INSERT user id=500001
  Monday 09:01  → UPDATE user id=234
  Tuesday 02:00 → INSERT user id=500002
  ...forever...
```

#### Fraud Detection (Time-Critical)

```
Credit card transactions:
  09:00:01.234  {card=4111, amount=$5,    location=KL}
  09:00:01.456  {card=4111, amount=$2000, location=London}  ← 0.2s later!

Flink with keyed state can detect impossible travel in <10ms.
By the time Spark's micro-batch fires (1-5s), the fraudster
has already completed 3 transactions.
```

#### Real-Time Clickstream Analytics

```
Flink session windows:
  User A: [09:00 - 09:25] → session with purchase ✓
  User B: [09:05 - 09:08] → session, abandoned    ✗

Session closes 30 min after last event. Flink remembers
each user's ongoing session in RocksDB state.
```

#### IoT Sensor Monitoring

```
10,000 sensors reporting every second:
  Flink sliding window: compute avg temp over last 5 min per sensor
  Alert if deviation > 3 std deviations
  Sub-second latency at 10K msg/sec
```

---

## 6. Scaling Comparison

### Spark Scaling

**Static** (default): Resources fixed for job lifetime.

**Dynamic allocation**: Executors added/removed between stages:

```
Stage 1 (CPU heavy): 2 → 5 → 10 → 20 executors (scales UP)
  ── Shuffle barrier ──
Stage 2 (I/O heavy): 20 → 15 → 5 executors (scales DOWN)
```

Scaling only happens **between stages or during idle periods**. Cannot add an executor mid-task.

**Spark on Dataproc**: VM-level scaling takes 3-4 minutes (detect 90s + spin up VM 60-90s + install Spark 30s + register 10s).

### Flink Scaling

Flink rescaling requires **state redistribution**:

```
1. Trigger checkpoint (save ALL state to durable storage)
2. STOP the entire pipeline  ← downtime!
3. Redistribute key-groups across new slots
4. Each new slot loads its state subset from checkpoint
5. RESUME pipeline from checkpoint position
```

**Flink on Kubernetes**: K8s HPA detects backpressure → new pod in 15-30s → checkpoint + restart ~15s → **total ~1 min, ~15s downtime**.

### Beam on Dataflow (Liquid Sharding)

Dataflow's unique advantage — **mid-processing partition splitting**:

```
Traditional (Spark/Flink):
  If partition 3 takes 10x longer (data skew), everyone waits.

Dataflow Liquid Sharding:
  Detects: Worker 2 behind, Workers 0,1,3 idle
  Action: SPLIT the slow partition at current read position
  Remaining bytes given to idle worker
  No checkpoint, no restart, no downtime.
```

Autoscaling is continuous — workers added/removed from a warm pool in 15-30 seconds, zero pipeline downtime.

### Side-by-Side

| | Spark on Dataproc | Flink on K8s | Flink on Dataproc | Dataflow |
|---|---|---|---|---|
| **Scale trigger** | YARN pending containers | K8s HPA (backpressure) | YARN pending containers | Built-in autoscaler |
| **VM provisioning** | 2-4 min | 15-30s (pod) | 2-4 min | 15-30s (warm pool) |
| **Pipeline downtime** | 0 (between micro-batches) | ~15s (checkpoint) | ~15s (checkpoint) | 0 (liquid sharding) |
| **Total time to scale** | 3-4 min | ~1 min | ~5 min | 30-60s |
| **Automatic?** | Yes (policy) | Yes (K8s HPA) | Partially | Fully automatic |
| **Your burden** | Autoscaling policy | K8s HPA + Flink config | Policy + Adaptive Scheduler | None |

---

## 7. Flink on Dataproc — The Two-Layer Scaling Problem

Flink on Dataproc runs **on YARN**, not natively. This creates two independent scaling systems that don't coordinate well:

```
┌──────────────────────────────────────┐
│         Your Flink Job               │
├──────────────────────────────────────┤
│      Flink Runtime                   │
├──────────────────────────────────────┤
│      YARN Containers                 │  ← Layer 1: Flink asks YARN for slots
├──────────────────────────────────────┤
│      Dataproc (VM management)        │  ← Layer 2: YARN asks Dataproc for VMs
├──────────────────────────────────────┤
│      GCE VMs                         │
└──────────────────────────────────────┘
```

### Full Scaling Timeline During a Traffic Spike

```
0:00  Traffic spike begins (10x normal CDC events)
      Flink backpressure rises, Pub/Sub lag grows

0:00  Flink requests more YARN containers (Adaptive Scheduler)

1:30  YARN: "No capacity, pending containers > 90s"
      YARN signals Dataproc: "Need more resources"

2:00  Dataproc autoscaler: "Adding 2 worker VMs"

4:00  VMs ready, YARN NodeManagers registered

4:30  Flink detects new slots, triggers checkpoint

5:00  Checkpoint complete, pipeline STOPS

5:15  State redistributed, pipeline RESUMES

      TOTAL: ~5 MINUTES, ~15s DOWNTIME
```

### Where Flink on Dataproc Makes Sense

```
Good fit:
  ✓ Team already uses Dataproc (don't want to manage K8s)
  ✓ Running Flink batch jobs (no streaming state concerns)
  ✓ Mixed workloads: Spark batch + Flink streaming on same cluster
  ✓ Migration path: test Flink on Dataproc, move to K8s later

Bad fit:
  ✗ Need sub-second scaling (use Dataflow or Flink on GKE)
  ✗ Large stateful streaming (YARN overhead hurts)
  ✗ Cost-sensitive (paying for always-on Dataproc cluster)
```

| Flink Strength | How Dataproc Limits It |
|---|---|
| Sub-second latency | YARN container overhead adds ~100ms per task scheduling |
| Fast rescaling on K8s (1 min) | Dataproc VM provisioning adds 2-4 min |
| RocksDB state on local SSD | Dataproc workers use network-attached PD by default |
| Reactive mode | YARN doesn't expose Flink backpressure to Dataproc autoscaler natively |

---

## 8. When to Use Which — Decision Guide

| Use Case | Recommended | Why |
|---|---|---|
| Batch ETL / CSV processing | **Spark** | Mature batch optimizer, best Iceberg integration |
| Low-latency streaming (<1s) | **Flink on GKE** | True record-by-record processing, managed state |
| Stateful event processing | **Flink** | First-class state management, session windows |
| Portable across clouds | **Beam** | Write once, run on any runner |
| Fully managed, no ops | **Dataflow** | Autoscaling, liquid sharding, zero config |
| GCP batch analytics | **Spark on Dataproc** | Native integration, managed cluster |
| Mixed batch + stream on GCP | **Spark Structured Streaming on Dataproc** | Good enough latency (1-5s), simpler operations |

For this POC (CDC pipeline on GCP into Iceberg), Spark on Dataproc is the right choice — Iceberg's Spark runtime is the most feature-complete, and the existing components already work.

---

## 9. Lessons Learned — Local Spark Bulk Insert into Iceberg

### What We Built

A 3-step DAG in `bases/cdc_pipeline/csv_bulk_loader/core.py`:

1. **Read** — `spark.read.csv()` with explicit `StructType` schema (no `inferSchema` scan)
2. **Clean & Validate** — Drop null IDs, trim whitespace, filter invalid status/country, deduplicate by ID
3. **Write** — `df.writeTo(fqn).append()` with dynamic repartitioning

Partitions and driver memory are computed dynamically from file size:

| CSV Size | Partitions | Driver Memory |
|----------|-----------|---------------|
| 10 MB | 4 (min) | 1024m (min) |
| 1 GB | 8 | 1124m |
| 1.77 GB | 15 | 1200m |
| 5 GB | 40 | 1524m |
| 18 GB | 144 | 2819m |

### Successful Run

| Metric | Value |
|--------|-------|
| CSV size | 1.77 GB (14M rows) |
| Partitions | 15 (dynamically computed) |
| Driver memory | 1200m (dynamically computed) |
| Rows after clean | 14,000,000 (0 dropped) |
| Iceberg table total | 15,100,000 rows (14M new + 1.1M existing) |
| Total time | 1.3 min |

### Disk Space Problem with Large Files

Attempts with 18GB and 5GB CSV files both failed with `No space left on device` on a 228GB disk (MacBook). The failure occurred during **Step 3 (Write to Iceberg)**, not during read or clean.

**Root cause**: Three things consume disk simultaneously during the write phase:

```
Source CSV on disk:                    18 GB
Spark shuffle files (dedup + repartition):  ~18 GB  (full data movement)
Iceberg sort spill (WRITE ORDERED BY):     ~10 GB  (per-partition sort)
Parquet output files (local staging):       ~5 GB
────────────────────────────────────────────────
Total disk needed:                         ~51 GB
Available:                                  29 GB  ← NOT ENOUGH
```

**Why the sort spill is so large**: The Iceberg table has `WRITE ORDERED BY department, country`. During `writeTo().append()`, the Iceberg Spark runtime applies a sort on every partition before writing Parquet. With `local[*]` (10 cores), 10 partitions sort simultaneously, each spilling to `/tmp` when memory is insufficient. This multiplied by 144 partitions creates massive temp file usage.

**Why the dedup shuffle is expensive**: The `Window.partitionBy("id")` dedup in `clean_and_validate()` triggers a full shuffle — all 140M rows are serialized, written to local shuffle files, then read back by reducers. For a file with unique IDs (like our generated CSV), this shuffle is a no-op that still costs ~18GB of disk I/O.

### Disk Space Rule of Thumb

For local Spark with Iceberg sorted writes:

```
Required free disk ≈ 3× CSV file size
```

| CSV Size | Minimum Free Disk | Recommended Free Disk |
|----------|------------------|-----------------------|
| 1 GB | 3 GB | 5 GB |
| 2 GB | 6 GB | 10 GB |
| 5 GB | 15 GB | 25 GB |
| 18 GB | 54 GB | 70 GB |

### Why This Isn't a Problem on Dataproc

On a Dataproc cluster, the disk constraints disappear:

| Local (`local[*]`) | Dataproc Cluster |
|---------------------|-----------------|
| Single machine, shared disk | Each worker has its own local SSD |
| Shuffle files + sort spill on same disk as source CSV | Shuffle is distributed across worker disks |
| 10 cores sharing one `/tmp` | Each executor's spill goes to its own local disk |
| ~3× CSV free space needed | Workers auto-provision with adequate disk |

A 20GB CSV on a 4-worker Dataproc cluster (each with 375GB local SSD) would use ~5GB of spill per worker — trivial.

### Potential Optimizations for Local Runs

1. **Skip dedup when IDs are known unique** — Avoids the most expensive shuffle stage. The generated CSV has sequential IDs, so dedup is a no-op that costs a full data movement.
2. **Reduce parallelism** — Use `local[4]` instead of `local[*]` to limit concurrent sort spills (fewer temp files alive simultaneously).
3. **Increase `spark.sql.files.maxPartitionBytes`** — Larger partitions mean fewer tasks, fewer shuffle files, less overhead.
4. **Disable sort order for bulk loads** — If the Iceberg table's `WRITE ORDERED BY` isn't needed for query performance, removing it eliminates the sort spill entirely.

---

## 10. Spark Structured Streaming — Not Truly Unbounded

Spark Structured Streaming **simulates** unbounded processing by running an **infinite loop of bounded jobs**. Each micro-batch is a regular Spark batch job with a clear start and end:

```
Micro-batch 1: [read 0-1000] → plan → schedule → execute → commit
Micro-batch 2: [read 1001-2500] → plan → schedule → execute → commit
Micro-batch 3: [read 2501-3200] → plan → schedule → execute → commit
...forever
```

Every micro-batch goes through the full Spark lifecycle — query planning, DAG optimization, task scheduling, stage barriers, shuffle. It just happens automatically in a loop.

### Flink Is Truly Unbounded

Flink's operators are **long-running threads** that never stop:

```
Source operator: continuously reads records, emits downstream
    ↓ (record by record, no batch boundary)
Process operator: processes each record, updates local state
    ↓
Sink operator: writes each result
```

There's no "batch N" concept. Records flow like water through a pipe — continuously, one at a time.

### Why the Distinction Matters

| | Spark Streaming | Flink |
|---|---|---|
| **Mental model** | Loop of batch jobs | Continuous dataflow |
| **Processing unit** | Micro-batch (many records) | Single record |
| **Latency floor** | Batch overhead (~100ms+) | Network hop (~10-50ms) |
| **State access** | Load/save per batch | Always in memory |
| **Scheduling** | Per batch | Once at job start |

When people say "Spark supports streaming," it's more accurate to say **Spark supports continuous micro-batching over unbounded input**. The execution model is fundamentally bounded — it just never stops creating new batches.

---

## 11. State Management and CDC Spikes in Spark Streaming

### Schema Caching as State

If you need to cache dataset schemas (column names + types) in state, Spark Streaming handles this easily. Schemas are **tiny** — even 1,000 table schemas is only a few KB. The checkpoint-based state store's serialize/deserialize overhead is negligible for small state.

### When Spark State Becomes a Problem

| State Type | Size | Spark Handles It? |
|---|---|---|
| Schema cache | KB | Yes, easily |
| Dedup flags for 10K keys | MB | Yes, fine |
| Dedup flags for 100M keys | GB | Starts struggling — checkpoint I/O dominates |
| Session windows for 50M active users | 10s of GB | Painful — every micro-batch reads/writes all active state |

The moment Spark state becomes the wrong tool is when you have **millions of keys × frequent state updates × low-latency requirements** — that's when Flink's local RocksDB state gives you an order-of-magnitude advantage.

For lightweight state like schema caching, a **broadcast variable** (loaded once, refreshed periodically) is often better than a stateful operator — it avoids the state store entirely and every executor gets a local copy.

### CDC Spikes During Bulk Updates or Patches

When a bulk update/patch hits PostgreSQL and Debezium pushes 500K events into Pub/Sub in seconds, Spark Streaming handles it naturally:

1. **The next micro-batch just gets bigger** — instead of processing 1K events, it processes 500K
2. **Spark's batch engine is designed for exactly this** — more data = more parallelism across partitions
3. **Pub/Sub acts as the buffer** — events queue durably while Spark works through the backlog

The spike creates **temporary lag** (seconds to minutes depending on volume), not failure. Once the spike subsides, Spark catches up.

### Built-In Protection in This Architecture

```
PostgreSQL → Debezium → Pub/Sub (buffer) → Spark Streaming → Iceberg
                              ↑
                     Absorbs the spike (7-day retention)
```

- **Pub/Sub has 7-day retention** — even if Spark falls behind for hours, nothing is lost
- **Spark MERGE INTO is idempotent** — if a micro-batch retries, you get correct results
- **Iceberg snapshot isolation** — readers see consistent state regardless of write backlog

### The One Thing to Watch: Fixed Executor Count

During a spike on Dataproc, if your cluster is sized for steady-state throughput, the backlog grows until the spike ends. Options:

| Strategy | Tradeoff |
|---|---|
| **Oversize the cluster** | Wasteful but simple |
| **Dataproc autoscaling** | Adds workers in ~3-5 min (too slow for short spikes, fine for sustained load) |
| **`maxOffsetsPerTrigger`** | Cap records per micro-batch to prevent OOM, at the cost of longer catch-up time |

### When Latency SLA Dictates the Choice

| Scenario | Acceptable Lag | Spark OK? |
|---|---|---|
| Analytics dashboard refreshes every 5 min | Minutes | Yes |
| Downstream service needs data within 30s | 30s | Risky during large spikes |
| Fraud detection must process every event in <1s | <1s | No — Flink territory |

For this POC where the goal is near-real-time analytics (not sub-second), Spark Streaming + Pub/Sub buffering handles spikes well.
