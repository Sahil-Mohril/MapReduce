# Distributed MapReduce Engine

A distributed MapReduce framework built from scratch in Java 21 — no Hadoop, no Spark, no external libraries. Implements the full Google MapReduce programming model: custom wire protocol, fault-tolerant task scheduling, peer-to-peer shuffle, in-memory sort, and pluggable Mapper/Reducer interfaces loaded at runtime via Java Reflection.

---

## Table of Contents

- [Architecture Overview](#architecture-overview)
- [Project Structure](#project-structure)
- [Class Reference](#class-reference)
  - [Common Layer](#common-layer)
  - [API Layer](#api-layer)
  - [Coordinator](#coordinator)
  - [Worker](#worker)
  - [Examples](#examples)
- [Four-Phase Pipeline](#four-phase-pipeline)
- [Wire Protocol](#wire-protocol)
- [Fault Tolerance](#fault-tolerance)
- [Performance Statistics](#performance-statistics)
- [How to Run](#how-to-run)
- [Extending the Engine](#extending-the-engine)

---

## Architecture Overview

```
┌────────────────────────────────────────────────────────────────────┐
│                          COORDINATOR (9090)                        │
│                                                                    │
│  ┌──────────────┐  ┌────────────┐  ┌─────────────┐  ┌─────────┐  │
│  │ InputSplitter│  │ TaskQueue  │  │BenchmarkRpt │  │Heartbeat│  │
│  │  (64 MB)     │  │(BlockingQ) │  │(AtomicLong) │  │Monitor  │  │
│  └──────────────┘  └────────────┘  └─────────────┘  └─────────┘  │
└────────────────────┬───────────────────────────────────────────────┘
       Control plane │  TCP  (PacketCodec — JSON-over-TCP frames)
    ┌────────────────┼────────────────────────────────┐
    │                │                                │
┌───┴──────────┐ ┌───┴──────────┐              ┌─────┴────────┐
│   WORKER 0   │ │   WORKER 1   │    . . .     │   WORKER N   │
│              │ │              │              │              │
│ MapExecutor  │ │ MapExecutor  │              │ MapExecutor  │
│ ReduceExec.  │ │ ReduceExec.  │              │ ReduceExec.  │
│              │ │              │              │              │
│ ShuffleServer│ │ ShuffleServer│              │ ShuffleServer│
│  (data port) │ │  (data port) │              │  (data port) │
└──────┬───────┘ └──────┬───────┘              └──────┬───────┘
       │                │       Data plane             │
       └────────────────┴─────────────────────────────┘
         Peer-to-peer TCP: Reduce workers fetch directly
         from Map workers' ShuffleServers (Coordinator
         is never in the data path during shuffle)
```

Each worker runs **two** TCP listeners:
- **Control port** — persistent connection to the Coordinator for task assignment, heartbeats, and completion reporting.
- **Shuffle port** — ephemeral connections accepted from Reduce workers during the shuffle phase to serve intermediate spill files.

---

## Project Structure

```
src/main/java/com/mapreduce/
│
├── api/                          User-facing plugin interfaces
│   ├── Mapper.java               Map function interface (KIN,VIN,KOUT,VOUT)
│   ├── Reducer.java              Reduce function interface (KIN,VIN,KOUT,VOUT)
│   └── Context.java              Output collector — emit(key, value)
│
├── common/                       Shared types used by both Coordinator and Worker
│   ├── Packet.java               Immutable wire message (type + Map<String,String>)
│   ├── PacketCodec.java          Frame encoder/decoder (1B type + 4B length + JSON)
│   ├── PacketType.java           Byte constants for all 16 packet types
│   ├── WorkerId.java             UUID wrapper — type-safe ConcurrentHashMap key
│   ├── WorkerInfo.java           Per-worker mutable state (socket, status, timestamps)
│   ├── WorkerStatus.java         ALIVE / DEAD enum
│   ├── MapTask.java              Map task descriptor (file path, start/end byte)
│   ├── TaskRecord.java           Coordinator-side task wrapper (status, retries)
│   ├── TaskStatus.java           PENDING / IN_PROGRESS / COMPLETED / FAILED
│   ├── ReduceTask.java           Reduce task descriptor (bucketId, reducerClass)
│   └── MapWorkerLocation.java    Shuffle matchmaking record (host, shufflePort, taskIds)
│
├── coordinator/                  Master process
│   ├── Coordinator.java          Main server: scheduling, broadcast, benchmark, shutdown
│   ├── InputSplitter.java        Divides input file into line-aligned byte splits
│   ├── TaskQueue.java            Thread-safe pending/in-progress/complete registry
│   └── BenchmarkReport.java      Per-worker metrics accumulator + report renderer
│
├── worker/                       Worker processes
│   ├── Worker.java               Main worker: registration, heartbeat, inbound dispatch
│   ├── MapTaskExecutor.java      FileChannel reader + Mapper loader via reflection
│   ├── PartitionedWriter.java    Context impl: routes emit() to R local spill files
│   ├── ShuffleServer.java        Peer-to-peer data-plane TCP server (serves spill files)
│   ├── ShuffleClient.java        Concurrent TCP client: fetches bucket from all workers
│   ├── SortedShuffleResult.java  TreeMap-based in-memory sort and group-by-key
│   ├── ReduceTaskExecutor.java   Shuffle + sort + reduce + write, end-to-end
│   └── ReducerOutputWriter.java  Context impl: writes part-r-NNNNN output files
│
└── examples/                     Plug-in Mapper/Reducer implementations
    ├── WordCountMapper.java       line → (word, "1") for each token
    ├── WordCountReducer.java      (word, ["1","1",...]) → (word, totalCount)
    ├── SumMapper.java             line → ("sum", number) — one grand total
    └── SumByKeyMapper.java        "key,number" CSV → (key, number) — per-key sum
```

---

## Class Reference

### Common Layer

#### `Packet.java`
Immutable wire message. Payload is always a flat `Map<String, String>` — a deliberate constraint that allows zero-dependency JSON serialisation.

- `toJson()` — hand-written serialiser (~30 lines, no Jackson/Gson)
- `parseJson(String)` — hand-written parser; handles escaped quotes and backslashes
- Immutable: `final` class, `final` fields, payload wrapped in `unmodifiableMap`

#### `PacketCodec.java`
Stateless frame encoder/decoder. All methods are `static`.

- `write(OutputStream, Packet)` — serialises type byte + 4-byte length + UTF-8 JSON
- `read(InputStream)` — calls `DataInputStream.readFully(n)` to block until all bytes arrive, handling TCP fragmentation transparently
- Guards against malformed frames with a 1 MiB max-payload check

#### `PacketType.java`
16 byte constants across three planes:

| Range | Plane | Examples |
|-------|-------|---------|
| `0x01–0x07` | Worker → Coordinator (control) | `REGISTER_WORKER`, `HEARTBEAT`, `TASK_COMPLETE` |
| `0x10–0x15` | Coordinator → Worker (control) | `ASSIGN_TASK`, `MAP_PHASE_COMPLETE`, `SHUTDOWN` |
| `0x20–0x22` | Worker → Worker (data) | `FETCH_BUCKET`, `BUCKET_DATA`, `FETCH_COMPLETE` |

#### `WorkerId.java`
Type-safe UUID wrapper. Correct `equals`/`hashCode` makes it a safe `ConcurrentHashMap` key. Prevents accidental mixing of `taskId` and `workerId` strings at compile time.

#### `WorkerInfo.java`
Mutable, thread-safe per-worker record held by the Coordinator.

- `AtomicLong lastSeenMs` — updated on every heartbeat; read by the heartbeat monitor
- `AtomicReference<WorkerStatus>` — CAS-protected status transitions
- `markDead()` — `compareAndSet(ALIVE, DEAD)` ensures the transition fires exactly once even when two threads (heartbeat monitor + disconnect handler) race to declare a worker dead
- `peerPort` — the worker's `ShuffleServer` port, registered at boot

#### `MapTask.java`
Descriptor for one map split. Carries everything the worker needs without a Coordinator callback:

```
{ taskId, inputFilePath, startByte, endByte, mapperClassName, numReduceTasks, intermediateDir }
```

`toPayload()` / `fromPayload()` serialize to/from the flat `Map<String,String>` wire format.

#### `TaskRecord.java`
Coordinator-side wrapper around a `MapTask`. Adds `AtomicReference<TaskStatus>`, assigned `WorkerId`, and `attempts` counter (max 3 before permanent failure). CAS transitions: `assign()`, `complete()`, `fail()`, `requeue()`.

#### `MapWorkerLocation.java`
Shuffle matchmaking record. Encodes as a pipe-delimited string:
```
workerId#host#shufflePort#intermediateDir#taskId1,taskId2,...
```
A list of these is packed into a single `MAP_LOCATIONS_REPLY` packet payload field and decoded by the Reduce worker.

---

### API Layer

#### `Mapper<KIN, VIN, KOUT, VOUT>`
```java
void map(KIN key, VIN value, Context<KOUT, VOUT> context);
```
Called once per input line. The engine calls this; users implement it. Loaded at runtime via `Class.forName(className).getDeclaredConstructor().newInstance()` — zero compile-time dependency on user code.

#### `Reducer<KIN, VIN, KOUT, VOUT>`
```java
void reduce(KIN key, List<VIN> values, Context<KOUT, VOUT> context);
```
Called once per unique key, after all values for that key are gathered from every split. `values` contains every emit from every Mapper across the cluster for this key.

#### `Context<K, V>`
```java
void emit(K key, V value);
```
Output collector. Used by both Mappers (writes to spill files via `PartitionedWriter`) and Reducers (writes to final output via `ReducerOutputWriter`).

---

### Coordinator

#### `Coordinator.java`
The master process. Single TCP listener, one handler thread per worker from a `CachedThreadPool`.

**State:**

| Field | Type | Purpose |
|-------|------|---------|
| `lastSeen` | `ConcurrentHashMap<WorkerId, Long>` | Heartbeat timestamps |
| `workers` | `ConcurrentHashMap<WorkerId, WorkerInfo>` | Full worker state |
| `taskQueue` | `TaskQueue` | Map task scheduling |
| `taskCompletedBy` | `ConcurrentHashMap<String, WorkerId>` | Shuffle location index |
| `pendingBuckets` | `BlockingQueue<Integer>` | Reduce bucket assignments |
| `benchmark` | `BenchmarkReport` | Per-worker metrics |
| `jobCompleteLatch` | `CountDownLatch(1)` | Job-done signal for `awaitJobCompletion()` |

**Key methods:**

- `loadSplits()` — runs `InputSplitter`, populates `TaskQueue`, seeds `pendingBuckets` with `0..R-1`
- `announceMapPhaseCompleteIfNeeded()` — `synchronized`, fires exactly once when all map tasks complete; broadcasts `MAP_PHASE_COMPLETE` to all live workers
- `handleGetMapLocations()` — builds the `MapWorkerLocation` list from `taskCompletedBy`, replies with `MAP_LOCATIONS_REPLY`, then calls `tryAssignReduceTask()` (the "I asked = I'm idle" heuristic)
- `announceJobCompleteIfNeeded()` — `synchronized`, fires once when all R buckets complete; prints benchmark report, broadcasts `SHUTDOWN`, releases latch

#### `InputSplitter.java`
Divides a file into `MapTask` descriptors using `RandomAccessFile` (seekable I/O).

**Line-boundary algorithm:**
1. Compute nominal end: `start + splitSizeBytes - 1`
2. Seek to nominal end with `raf.seek(nominalEnd)`
3. Scan forward byte-by-byte until `'\n'` — the adjusted end
4. Next split starts at `adjustedEnd + 1`

Worker mirrors this: if `startByte > 0`, skip to the next `'\n'` before calling `map()`. Together these guarantee every line is processed by exactly one worker.

#### `TaskQueue.java`
Thread-safe triple-map task registry.

| Structure | Type | Purpose |
|-----------|------|---------|
| `pendingQueue` | `LinkedBlockingQueue<TaskRecord>` | FIFO task scheduling, non-blocking `poll()` |
| `allTasks` | `ConcurrentHashMap<String, TaskRecord>` | O(1) status update by taskId |
| `workerTask` | `ConcurrentHashMap<WorkerId, TaskRecord>` | O(1) dead-worker task lookup |

`requeueTasksForDeadWorker(workerId)` — one `remove()` from `workerTask`, then re-offers to `pendingQueue` if under retry limit.

#### `BenchmarkReport.java`
All counters are `AtomicLong` for lock-free concurrent updates. Tracks:
- Wall-clock elapsed time (`jobStartNanos` to `markJobComplete()`)
- Total network bytes shuffled (sum of all reduce task `networkBytesIn`)
- Total intermediate records processed
- Total unique keys reduced
- Per-worker map task count and reduce task count in `ConcurrentHashMap<WorkerId, AtomicLong>`

`render()` formats the report as an aligned table. Worker IDs sorted via `TreeSet` for deterministic output order.

---

### Worker

#### `Worker.java`
Main worker process. Manages two TCP connections (control + data plane) and three executors.

**Startup sequence:**
1. `shuffleServer.start()` — bind data-plane port first (must have port number before registering)
2. `connect()` — TCP connect to Coordinator with 5 retries + 2 s back-off
3. `register()` — send `REGISTER_WORKER{workerId, host, port, shufflePort}`, receive `ACK_REGISTER`
4. `startHeartbeat()` — `ScheduledExecutorService` fires `sendHeartbeat()` every 2 s
5. `listenForInbound()` — blocking read loop dispatches packets

**Executors:**

| Executor | Type | Purpose |
|----------|------|---------|
| `heartbeatExecutor` | `ScheduledExecutorService` (1 thread) | Fires heartbeat every 2 s, independent of task load |
| `taskExecutor` | `ExecutorService` (1 thread) | Runs map tasks sequentially |
| `reduceExecutor` | `ExecutorService` (1 thread) | Runs reduce tasks sequentially |

**`sendPacket()` is `synchronized`** — heartbeat, map completion, and reduce completion packets compete to write to the same `OutputStream`. Without synchronization, interleaved bytes corrupt the frame.

**`locationReplies` `BlockingQueue`** — `MAP_LOCATIONS_REPLY` packets arrive on the inbound loop thread but are needed by the reduce executor thread. The queue decouples them: `dispatchInbound()` does `locationReplies.offer(pkt)`, and `fetchMapLocationsSync()` does `locationReplies.poll(30, SECONDS)`.

**`initiateShutdown()` is `synchronized`** — idempotent via `if (!running) return`. Multiple threads (heartbeat failure, disconnect, SHUTDOWN packet) may all call this simultaneously.

#### `MapTaskExecutor.java`
Executes one `MapTask` using `FileChannel` (seekable) + a 256 KiB `ByteBuffer` read-ahead buffer.

**Line offset calculation:**
```java
lineOffset = channel.position() - reader.bufferedBytes()
```
`channel.position()` is how much has been read from disk. `bufferedBytes()` is how much the `LineReader` hasn't consumed yet. The difference is the true byte offset of the current line — passed to `mapper.map(lineOffset, line, context)` as the input key.

**Reflection:**
```java
Mapper mapper = (Mapper) Class.forName(task.mapperClassName)
                               .getDeclaredConstructor()
                               .newInstance();
```
Requires a public no-arg constructor on user Mapper classes. Throws `ReflectiveOperationException` if the class isn't on the classpath — surfaced as `TASK_FAILED`.

#### `PartitionedWriter.java`
Implements `Context<K,V>`. Partition formula:
```java
int bucket = Math.abs(key.hashCode() % numBuckets);
```
Note: `Math.abs` is applied to the *modulo result*, not to `hashCode()` — avoids the `Integer.MIN_VALUE` overflow trap. One `BufferedWriter` per bucket. Spill file path: `<intermediateDir>/<taskId>/part-<bucket>.txt`.

#### `ShuffleServer.java`
Peer-to-peer data-plane server. One connection per incoming reduce worker, served by a thread from `CachedThreadPool` — multiple reduce workers can fetch concurrently without blocking each other.

**Protocol:**
```
Reduce worker → FETCH_BUCKET { bucketId, taskIds, intermediateDir }
Map worker    → BUCKET_DATA  { taskId, lineCount, byteLength }
              → <byteLength raw bytes>          (one frame per taskId)
              → FETCH_COMPLETE {}
```
For each `taskId`, reads `part-<bucketId>.txt` with `Files.readAllBytes()`, sends a header packet, then writes raw bytes. The separate header lets the receiver call `readExactly(byteLength)` rather than scanning for a delimiter.

#### `ShuffleClient.java`
Opens concurrent TCP connections to every `MapWorkerLocation` via a `FixedThreadPool(min(32, N))`. Collects futures, aggregates results, surfaces any per-worker failures as a `ShuffleException` (triggers `REDUCE_TASK_FAILED` → Coordinator re-queues the bucket).

**`readExactly(n)`** — loops `InputStream.read()` until `n` bytes have arrived. Critical for correctness: TCP may fragment the raw byte payload across multiple segments.

#### `SortedShuffleResult.java`
```java
private final TreeMap<String, List<String>> grouped = new TreeMap<>();
```
`TreeMap` (red-black tree) provides O(log n) insert with automatic sorted ordering. Iterating `entrySet()` yields keys in ascending lexicographic order — no separate sort pass. `computeIfAbsent` atomically creates the value `ArrayList` on first encounter.

#### `ReduceTaskExecutor.java`
Four-step pipeline in one method:
1. `ShuffleClient.fetchAll()` — concurrent network fetch
2. `SortedShuffleResult.sortAndGroup()` — in-memory sort and group
3. `Class.forName(reducerClassName)...newInstance()` — load user Reducer
4. Iterate `grouped.entrySet()` → `reducer.reduce(key, values, writer)` → `ReducerOutputWriter`

Returns a `ReduceResult` record with all benchmark metrics sent back to the Coordinator via `REDUCE_TASK_COMPLETE`.

#### `ReducerOutputWriter.java`
Implements `Context<K,V>`. Output file naming convention:
```
<outputDir>/part-r-<bucketId zero-padded to 5 digits>
```
e.g. `part-r-00000`, `part-r-00001`. Reading all `part-r-*` files gives the complete final output. Tracks `recordsWritten` and `bytesWritten` for benchmark reporting.

---

### Examples

#### `WordCountMapper.java`
```
Input:  (Long byteOffset, String line)
Output: (String word, String "1") for every whitespace-delimited token
```
Lowercases and splits on `[^a-zA-Z0-9']+`. Pairs with `WordCountReducer`.

#### `WordCountReducer.java`
```
Input:  (String word, List<String> ["1","1","1",...])
Output: (String word, String totalCount)
```
Sums `Long.parseLong(v)` over the values list.

#### `SumMapper.java`
```
Input:  (Long byteOffset, String line)  — one number per line
Output: ("sum", String number)          — all under one key
```
All values land in the same reduce bucket (key hash is constant), so one Reducer produces the grand total. Skips blank lines and non-numeric rows silently.

#### `SumByKeyMapper.java`
```
Input:  "category,number" CSV lines
Output: (String category, String number)
```
Splits on the first comma only. Suitable for per-category aggregation when paired with a summing Reducer.

---

## Four-Phase Pipeline

### Phase 1 — Networking & RPC Layer
Binary wire protocol: `1 byte type | 4 bytes length (big-endian) | N bytes UTF-8 JSON`.  
Workers register on connect and heartbeat every 2 s. The Coordinator's `ScheduledExecutorService` ticks every 2 s; silence beyond 6 s marks a worker DEAD and re-queues its tasks.

### Phase 2 — Input Splitting & Map Phase
`InputSplitter` reads the file with `RandomAccessFile`, computes nominal split boundaries, and scans forward to the next `'\n'` to align them. Workers read their split with `FileChannel`, skip any partial leading line, and invoke the Mapper for each line. The Mapper's `emit()` calls route to per-bucket spill files via `PartitionedWriter`.

### Phase 3 — Shuffle & Sort
Once all map tasks complete, the Coordinator broadcasts `MAP_PHASE_COMPLETE`. Workers send `GET_MAP_LOCATIONS`; the Coordinator replies with the full list of map workers and their shuffle ports. Each Reduce worker opens concurrent TCP connections to every map worker's `ShuffleServer` and fetches its bucket's spill files. All fetched records are sorted and grouped in memory using `TreeMap`.

### Phase 4 — Reduce Phase & Aggregation
The Reduce worker iterates the `TreeMap` in sorted key order, calling the user's Reducer once per unique key with the complete value list. Output is written to `part-r-NNNNN` files. Once all R buckets report `REDUCE_TASK_COMPLETE`, the Coordinator prints the benchmark report and broadcasts `SHUTDOWN`.

---

## Wire Protocol

All 16 packet types:

| Code | Name | Direction | Phase |
|------|------|-----------|-------|
| `0x01` | `REGISTER_WORKER` | W → C | 1 |
| `0x02` | `HEARTBEAT` | W → C | 1 |
| `0x03` | `TASK_COMPLETE` | W → C | 2 |
| `0x04` | `TASK_FAILED` | W → C | 2 |
| `0x05` | `GET_MAP_LOCATIONS` | W → C | 3 |
| `0x06` | `REDUCE_TASK_COMPLETE` | W → C | 4 |
| `0x07` | `REDUCE_TASK_FAILED` | W → C | 4 |
| `0x10` | `ASSIGN_TASK` | C → W | 2 |
| `0x11` | `ACK_REGISTER` | C → W | 1 |
| `0x12` | `SHUTDOWN` | C → W | 4 |
| `0x13` | `MAP_PHASE_COMPLETE` | C → W | 3 |
| `0x14` | `MAP_LOCATIONS_REPLY` | C → W | 3 |
| `0x15` | `ASSIGN_REDUCE_TASK` | C → W | 3 |
| `0x20` | `FETCH_BUCKET` | W → W | 3 |
| `0x21` | `BUCKET_DATA` | W → W | 3 |
| `0x22` | `FETCH_COMPLETE` | W → W | 3 |

**C = Coordinator, W = Worker**

---

## Fault Tolerance

| Scenario | Detection | Recovery |
|----------|-----------|----------|
| Worker crashes mid-map | Heartbeat silent > 6 s → `markDead()` CAS | `requeueTasksForDeadWorker()` puts task back to PENDING |
| Worker crashes mid-reduce | `ShuffleClient` fetch throws `IOException` | `ShuffleException` → `REDUCE_TASK_FAILED` → bucket re-queued |
| TCP write fails on task assign | `IOException` in `tryAssignMapTask` | Task immediately marked FAILED and re-queued |
| Poison-pill task (crashes every worker) | `TaskRecord.attempts >= 3` | Permanently marked `FAILED`, logged as unrecoverable |
| Duplicate dead-worker detection | `AtomicReference.compareAndSet(ALIVE, DEAD)` | Only one thread executes cleanup; the other gets `false` and skips |
| Coordinator single-point-of-failure | Not handled (known limitation) | Production fix: standby Coordinator + ZooKeeper leader election |

---

## Performance Statistics

Results from the integrated benchmark harness (single JVM, loopback TCP, Java 21, Ubuntu 24, 2 CPU cores).
<img width="1277" height="431" alt="image" src="https://github.com/user-attachments/assets/928f7d91-ff39-44d9-8ba7-cb35ee7a26bc" />


### Throughput by Input Size and Worker Count

| Input size | Split size | Workers | Splits | Total time |
|-----------|------------|---------|--------|------------|
| 50K words | 64 KB | 1 | 6 | 1,064 ms |
| 50K words | 64 KB | 2 | 6 | 693 ms |
| 50K words | 64 KB | 3 | 6 | 641 ms |
| 200K words | 128 KB | 1 | 11 | 1,140 ms |
| 200K words | 128 KB | 2 | 11 | 865 ms |
| 200K words | 128 KB | 3 | 11 | 888 ms |
| 500K words | 256 KB | 3 | ~20 | 1,149 ms |

### Scaling Efficiency (50K words)

| Workers | Time | Speedup vs 1 worker |
|---------|------|---------------------|
| 1 | 1,064 ms | 1.0× |
| 2 | 693 ms | 1.54× |
| 3 | 641 ms | 1.66× |

### Network Shuffle Volume

| Input size | Intermediate records | Network bytes shuffled |
|-----------|---------------------|------------------------|
| 50K words | 49,950 | 433,896 bytes (0.41 MB) |
| 200K words | 199,900 | 1,737,945 bytes (1.66 MB) |
| 500K words | 499,880 | 4,347,791 bytes (4.15 MB) |

Network bytes scale linearly with intermediate record count (~8.7 bytes/record average, including key + tab + value + newline overhead).

### Throughput

| Metric | Value |
|--------|-------|
| End-to-end throughput (500K words / 3 workers) | **2.8 MB/s** |
| Intermediate records per second (200K / 3 workers) | **~225,000 records/s** |
| Heartbeat overhead | < 0.1% CPU (2 s interval, ~50 byte frame) |
| Frame overhead per packet | 5 bytes (1 type + 4 length) |

### Fault Tolerance Timing

| Parameter | Value |
|-----------|-------|
| Heartbeat interval | 2,000 ms |
| Dead-worker detection threshold | 6,000 ms |
| Max task retries before permanent failure | 3 |
| Task re-queue latency after worker death | ≤ 6,000 ms (next heartbeat check tick) |

---



## Extending the Engine

### Writing a custom Mapper

```java
public final class MyMapper implements Mapper<Long, String, String, String> {
    @Override
    public void map(Long byteOffset, String line, Context<String, String> ctx) {
        // parse line, call ctx.emit(key, value) for each output record
    }
}
```

Requirements:
- Public no-arg constructor (used by reflection)
- Must be on the classpath when the Worker JVM starts
- Pass the fully-qualified class name to the Coordinator

### Writing a custom Reducer

```java
public final class MyReducer implements Reducer<String, String, String, String> {
    @Override
    public void reduce(String key, List<String> values, Context<String, String> ctx) {
        // aggregate values, call ctx.emit(key, result)
    }
}
```

### Known limitations and future work

- **Single Coordinator** — no standby; a Coordinator crash ends the job. Fix: ZooKeeper-based leader election.
- **In-memory shuffle** — the full bucket must fit in heap. Fix: external merge sort with disk spill.
- **No Combiner** — a local pre-aggregation step before shuffle would reduce network traffic significantly (e.g. `(the,1)×10000 → (the,10000)` before crossing the wire).
- **Speculative execution** — duplicate slow tasks on faster workers, cancel whichever finishes second.
- **Single output file per bucket** — no secondary sort of values within a key group.
