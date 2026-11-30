# Distributed Job Scheduler — System Design

**Status:** Draft v2 · **Scope:** Control plane (scheduling) + data plane (execution)

---

## 1. Problem Statement

Design a multi-tenant service that accepts **delayed** and **recurring** jobs, fires them close to their target time, and executes them on a fleet of workers. Target scale: **10M job executions/day**, with predictable behaviour at 10x.

The system splits cleanly into two planes, and the split is the most important structural decision in the document:

| Plane | Owns | Question it answers |
|---|---|---|
| **Control plane** (scheduler) | Job definitions, execution rows, timing, dispatch | *When* should this run? |
| **Data plane** (execution engine) | Workers, placement, isolation, attempt lifecycle | *Where* and *how* does it run? |

They communicate only through a queue and a status stream. Neither makes synchronous calls into the other on the hot path.

### 1.1 Functional Requirements

- **Submit** a job to run once at a target time, or on a recurring (cron) schedule.
- **Manage** jobs: update, pause, cancel a pending execution, delete a definition.
- **Observe**: query execution history and status for any job.

### 1.2 Non-Functional Requirements

| # | Requirement | Target |
|---|---|---|
| NFR-1 | **Timing accuracy** | Fire within ±1% of the requested delay (see §2.1 — this needs a floor) |
| NFR-2 | **Durability** | An accepted job is never lost. Acknowledged submit ⇒ persisted. |
| NFR-3 | **Execution semantics** | At-most-once *dispatch*, at-least-once *execution*, exactly-once *effect* via idempotency keys (see §2.2) |
| NFR-4 | **Availability** | No single point of failure; survive AZ loss with no manual action |
| NFR-5 | **Scalability** | 10M/day sustained, 10x headroom without redesign |
| NFR-6 | **Isolation** | One tenant's burst or one runaway job cannot starve others |

### 1.3 Out of Scope

DAG dependencies between jobs, workflow orchestration, job output storage beyond a status blob, cross-region active-active.

---

## 2. Two Requirements That Need Sharpening First

The original draft stated these loosely. They both change the architecture, so they're worth pinning down before any boxes get drawn.

### 2.1 "±1% accuracy" is a *relative* tolerance, and it has a floor

±1% of the **delay**, not of anything absolute, means the budget varies by five orders of magnitude:

| Requested delay | ±1% budget | Implication |
|---|---|---|
| 5 s | ±50 ms | Impossible with any polling loop |
| 60 s | ±600 ms | Needs sub-second dispatch |
| 1 hour | ±36 s | Comfortable for a 5s poll |
| 1 day | ±14.4 min | Trivially loose |
| 30 days | ±7.2 hours | Trivially loose |

A single mechanism cannot serve both ends of this range economically. Two conclusions:

1. **Declare a floor.** Below a minimum delay (proposal: **10 s**) the SLO becomes absolute — ±500 ms — not relative. Jobs submitted with a shorter delay take an immediate-dispatch fast path and skip the timing machinery entirely.
2. **Tier the design.** The tiers below drive every subsequent decision:

| Tier | Time to fire | SLO | Mechanism |
|---|---|---|---|
| **A — Immediate** | < 10 s | ±500 ms | Fast path: write row, publish straight to task queue |
| **B — Near** | 10 s – 1 h | ±1% (0.1 s – 36 s) | In-memory timer wheel, hydrated from the store |
| **C — Far** | > 1 h | ±1% (≥ 36 s) | Durable store only; promoted into Tier B by a lookahead poll |

The overwhelming majority of the 10M/day will be Tier C jobs that spend almost their whole life at rest in the database. **Only the last few minutes of a job's life need to be fast.** That is the design's central lever: keep the hot working set to the lookahead window, not the full backlog.

### 2.2 "Exactly once" is not achievable; say what is

There's a network between the scheduler and the worker, and between the worker and whatever the job touches. Exactly-once execution across that boundary is impossible. What is achievable, and what the system should claim:

- **At-most-once dispatch** — a conditional (compare-and-set) state transition means exactly one scheduler wins the right to enqueue a given execution.
- **At-least-once execution** — a worker may crash after doing the work but before reporting; the attempt is retried.
- **Exactly-once effect** — every dispatch carries a stable `idempotencyKey = executionId`; the job's own handler is expected to de-duplicate on it. This is a contract with the caller, and it must be documented as such.

---

## 3. Scale Analysis

Doing this before the design, because two of the three dispatch options are eliminated by arithmetic alone.

**Throughput**
- 10M executions/day ÷ 86,400 = **116 executions/sec** average.
- Diurnal peak ~3x ⇒ **~350/sec**. Cron alignment spike (see below) is the real problem, not the average.
- **Thundering herd:** cron jobs cluster hard at `:00`. If 20% of daily volume is hourly cron, 2M jobs want to fire at the top of some hour, and midnight-UTC daily jobs are worse. A naive design sees **tens of thousands/sec** in a one-second window. Mitigation in §7.4.

**Write amplification per execution**
`create → dispatch → running → terminal` = ~4 writes. 40M writes/day ≈ **460 WPS** average. Small.

**Storage**
- Execution row with payload ~2 KB. 10M/day = **20 GB/day**; 30-day history = **~600 GB**. Needs TTL on execution rows and payload offload to object storage above ~64 KB.
- Job definitions: bounded by tenant count, negligible.

**Working set at any instant**
With a 5-minute lookahead: 116/s × 300 s ≈ **35,000 executions** in flight in the timing layer. This number is small, and it is why the timer wheel fits comfortably in memory. Compare it against the 10M total — a **~285x reduction** in what has to be fast.

---

## 4. API

```
POST   /v1/jobs                    submitJob(payload, targetTime | cronExpr, tz, resources, idempotencyKey)
                                   → { jobId, firstExecutionId }
GET    /v1/jobs?filters            getAllJobs(tenantId, status, cursor)
GET    /v1/jobs/{jobId}
PATCH  /v1/jobs/{jobId}            updateJob(schedule?, payload?, paused?)
DELETE /v1/jobs/{jobId}            deleteJob  — soft delete, cancels pending executions
GET    /v1/jobs/{jobId}/executions getJobHistory(jobId, cursor)
POST   /v1/executions/{id}/cancel  cancelExecution(id)
```

Notes:
- `idempotencyKey` on submit is **required**, scoped per tenant, retained 24h. Retried submits return the original `jobId` rather than creating a duplicate.
- `PATCH` on schedule is *not* an in-place edit of an already-materialised execution. It cancels the pending occurrence and materialises a new one (§7.3), which keeps the state machine linear.
- All list endpoints are cursor-paginated; no offset pagination against a 600 GB table.

---

## 5. High-Level Architecture

```mermaid
flowchart LR
  C[Client] --> API[Job API]
  API --> JD[(job-definitions)]
  API -->|Tier A only| TQ[[task-queue]]
  JD -->|CDC stream| MW[Materialiser<br/>worker]
  MW --> JE[(job-executions)]
  JE -->|sparse due index| SCH[Scheduler fleet<br/>shard-leased]
  LEASE[(shard-leases)] <--> SCH
  SCH --> TQ
  TQ --> PL[Placement engine]
  PL --> DPDB[(data-plane store)]
  PL --> W1[Worker]
  PL --> W2[Worker]
  W1 --> SQ[[status-queue]]
  W2 --> SQ
  SQ --> API
  SQ --> JE
```

### 5.1 Components

**Job API** — validates, authenticates, enforces per-tenant quota, writes the job definition. It performs **one** write. It does not write the execution row, and it does not call the data plane (except for the Tier A fast path, which publishes to the task queue and nothing else).

**Materialiser** — consumes the CDC stream off `job-definitions` and writes the *next* execution row. This is the write-path fix from the original draft, and the reason matters: two writes from the API (definition + execution) is a **dual-write** with no transaction spanning them. A crash between them leaves an orphaned definition that never fires. CDC makes the definition write the single source of truth and the execution row a derived, retryable consequence.

**Scheduler fleet** — stateless, shard-leased. Each instance owns a subset of shards, maintains an in-memory timer wheel for its lookahead window, and dispatches to the task queue. Detailed in §6.

**Data plane** — placement engine, its own store, worker fleet. Detailed in §8.

**Status pipeline** — workers report through a queue, never a synchronous call back into the scheduler. Terminal statuses feed both the execution row and the recurrence materialiser.

---

## 6. Data Model (Control Plane)

Written against DynamoDB; the shape translates directly to Cassandra or a partitioned Postgres.

### 6.1 `job-definitions`

| Attribute | Notes |
|---|---|
| `jobId` (PK) | UUID |
| `tenantId`, `name`, `payloadRef` | payload inline if < 64 KB, else S3 pointer |
| `scheduleType` | `ONCE` \| `CRON` |
| `cronExpr`, `timezone` | IANA tz, e.g. `America/New_York` — not a UTC offset (§7.3) |
| `targetTime` | for `ONCE` |
| `resourceSpec` | `{ cpuMillis, memoryMiB, timeoutSec }` |
| `retryPolicy` | `{ maxAttempts, backoff, retriableExitCodes }` |
| `state` | `ACTIVE` \| `PAUSED` \| `DELETED` |
| `version` | optimistic-concurrency counter for `PATCH` |
| **GSI-1** | `tenantId` (PK), `createdAt` (SK) — list/filter |

### 6.2 `job-executions`

The load-bearing table.

| Attribute | Notes |
|---|---|
| `executionId` (PK) | **Deterministic**: `uuid5(jobId, occurrenceEpoch)`. Makes materialisation idempotent — a replayed CDC event writes the same key, and a conditional put makes the retry a no-op. |
| `jobId`, `tenantId`, `payloadRef` | |
| `occurrenceEpoch` | the scheduled instant this row represents |
| `status` | `PENDING → DISPATCHED → RUNNING → {SUCCEEDED, FAILED, CANCELLED, TIMED_OUT}` |
| `dueShard` | **only present while `PENDING`** — `"<bucket>#<shard>"` |
| `dueAt` | epoch millis of target fire time |
| `attemptCount`, `lastError`, `dispatchedAt`, `startedAt`, `endedAt` | |
| `ttl` | 30 days past terminal state |
| **GSI-1 (history)** | `jobId` (PK), `occurrenceEpoch` (SK) — `getJobHistory` |
| **GSI-2 (due index)** | `dueShard` (PK), `dueAt` (SK) — **sparse** |

**Why the due index is sparse, and why that's better than the original design.**

The first draft used `PK = timeBucket#shardId`, `SK = status#targetTime` and queried with `begins_with(SK, "PENDING")`. That works, but every dispatched job stays in the index forever, so the index grows to the full 600 GB and every query pays to skip over dead entries within its partition.

Instead: `dueShard` is written only on the `PENDING` row. When a scheduler dispatches, it issues `REMOVE dueShard` — and DynamoDB **deletes the item from the GSI entirely**. Consequences:

- The index contains *only undispatched work*. Its steady-state size is the backlog, not the history.
- The query needs no status filter and no `begins_with`: `dueShard = :s AND dueAt <= :now`. Every item returned is actionable — no read capacity wasted on filtered-out rows.
- It doubles as the **self-healing mechanism**: anything still in the index past its `dueAt` is, by definition, work that was never dispatched. A crashed scheduler leaves its shard's rows sitting there, and whoever takes the lease next sees them immediately. There is no separate reconciliation job to write.

**Sharding.** `shard = hash(executionId) % N`, with **N = 256**, not 4096. Rationale in §6.4.

**Bucketing.** `bucket = floor(dueAt / 1h)` in UTC. The bucket bounds partition size: at 116/s, one hour of one shard holds `116 × 3600 / 256 ≈ 1,630` rows — well under the 10 GB partition limit, with room for a 10x spike.

### 6.3 `shard-leases`

| Attribute | Notes |
|---|---|
| `shardId` (PK) | `0..255` |
| `ownerId` | scheduler instance |
| `leaseCounter` | monotonic; **fencing token** |
| `expiresAt` | epoch millis |

**Acquire / renew** — conditional write:
```
UPDATE shard-leases SET ownerId=:me, leaseCounter=:n+1, expiresAt=:now+30s
WHERE shardId=:s AND (attribute_not_exists(ownerId)
                      OR expiresAt < :now
                      OR ownerId=:me)
  AND leaseCounter = :n
```

Two things the original draft was missing:

**Fencing.** A scheduler that is GC-paused or network-partitioned can wake up after its lease expired and dispatch stale work. `leaseCounter` alone doesn't help unless it's *checked at the point of use*. Every dispatch is therefore a transaction:

```
TransactWriteItems([
  ConditionCheck(shard-leases, shardId=:s, ownerId=:me AND leaseCounter=:n),
  Update(job-executions, executionId=:e,
         SET status='DISPATCHED' REMOVE dueShard,
         IF status='PENDING')
])
```
The zombie's condition check fails because the counter moved on. This is what actually delivers at-most-once dispatch — the conditional update on the execution row alone is not sufficient in the presence of a stale owner.

**Self-fencing.** The owner stops dispatching at `expiresAt − 5s` by its *own* clock and drains its timer wheel, rather than waiting to be told. Combined with a chrony-bounded clock skew budget (±100 ms) this closes the window where two nodes both believe they hold the shard.

**Rebalancing.** Instances discover the fleet via the lease table itself and target `ceil(256 / liveInstances)` shards, releasing surplus voluntarily. Random backoff on acquisition avoids a stampede after a deploy.

### 6.4 Why 256 shards, not 4096

Shard count is a poll-cost multiplier, and this is the single easiest way to make a polling design uneconomic. Cost is `shards × pollFrequency`, **completely independent of job volume**:

| Shards | Poll every | Queries/sec | Rows per poll (avg) |
|---|---|---|---|
| 4096 | 1 s | **4,096** | 0.03 — virtually every poll is empty |
| 4096 | 5 s | 819 | 0.14 |
| 256 | 1 s | **256** | 0.45 |
| 256 | 5 s | 51 | 2.3 |

4096 shards at 1s means 4,096 QPS of mostly-empty queries forever, and it caps out at 4096 concurrent schedulers — parallelism nobody needs at 116/s. 256 shards supports a 256-instance fleet (~2 executions/sec each: three orders of magnitude of headroom) at 1/16th the poll cost.

Optional refinement: keep a per-shard `nextDueAt` watermark and skip the query entirely when the watermark is beyond the horizon. Turns most empty polls into a single cheap read.

---

## 7. Deep Dive I — Database Polling (Recommended)

### 7.1 The mechanism: lookahead poll + timer wheel

The draft's forward/backward window discussion was circling a real problem, but the framing forced a false choice. Both options are broken as stated:

- **Backward** (`[now-15m, now]`) fires everything up to 15 minutes late. It fails NFR-1 outright.
- **Forward** (`[now, now+15m]`) misses jobs *written into an already-scanned window* — and the proposed fix (have the API check the poller's position and dispatch directly) couples the API to the data plane and to scheduler internals. That's a coupling worth refusing.

The resolution is to stop treating the poll interval as the timing mechanism. **The poll is a hydration step; the timer wheel is the clock.**

```
every P seconds, for each owned shard:
    rows = query(GSI-2, dueShard = bucket#shard, dueAt <= now + L)
    for r in rows: timerWheel.schedule(r, at = r.dueAt)   # idempotent on executionId

timer wheel fires at exact dueAt:
    txn: [ConditionCheck lease] + [status PENDING→DISPATCHED, REMOVE dueShard]
    on success: publish to task-queue
```

With `P = 5s` and `L = 60s`:

- **Accuracy is decoupled from `P`.** A job at `14:00:07.250` fires at `14:00:07.250`, not at the next 5-second tick. This is what makes a poll-based design hit Tier B's sub-second budget — the draft's approach could not.
- **The late-arrival gap closes by overlap.** `L > P` by 12x, so a job created at `14:02:00` for `14:08:00` is picked up by the poll at `14:07:0x` at the latest. Because `L − P = 55s` of slack, the only jobs that can slip are those due **within `P` of their own creation** — and those are precisely Tier A, which took the fast path and never entered this loop. The gap the draft worried about is *defined away* by the tiering, with no API/data-plane coupling.
- **Bucket rollover:** near an hour boundary the poller queries the current *and* next bucket. Cheap; only matters for `L` seconds per hour.
- **Idempotent hydration:** the wheel is keyed by `executionId`, so overlapping polls re-inserting the same row are free.

### 7.2 Failure behaviour

| Failure | Behaviour |
|---|---|
| Scheduler crashes with a loaded wheel | Rows were never removed from the sparse index (removal happens *at dispatch*, not at hydration). New lease owner re-queries and re-hydrates. Worst-case lateness: lease TTL (30 s) + one poll (5 s). |
| Scheduler pauses > lease TTL, then wakes | Fencing `ConditionCheck` fails every dispatch. It re-acquires or exits. |
| Dispatch succeeds, publish to queue fails | Row is `DISPATCHED` with `dueShard` removed — invisible to polling, orphaned. **Fix: use a transactional outbox** — write `DISPATCHED` and an outbox row in one transaction; a CDC consumer publishes. Without this, the "update DB then publish" step is a dual-write with the same failure mode the materialiser was introduced to eliminate. |
| Backlog after an outage | The index is a durable priority queue. Recovery drains oldest-first; add a per-shard rate cap so recovery doesn't melt the data plane. |

### 7.3 Recurring jobs

**Materialise one occurrence at a time.** Never pre-expand a cron series — an every-minute job would generate 525,600 rows/year each.

On terminal status for occurrence *k*: compute *k+1* from `cronExpr` in the job's IANA timezone, conditional-put the row with `executionId = uuid5(jobId, occurrence_{k+1})`. The deterministic ID makes a duplicated status event a no-op.

Three details that get missed:

- **Timezone, not offset.** `0 2 * * *` in `America/New_York` must be 02:00 local across a DST transition. Store the IANA zone and compute forward each time. In a spring-forward gap 02:00 doesn't exist (policy: fire at 03:00); in a fall-back overlap it exists twice (policy: fire on the first).
- **Misfire policy.** After a long outage, a 5-minute cron has hundreds of missed occurrences. Per-job policy: `SKIP` (default — fire next only), `RUN_ONCE` (one catch-up), `RUN_ALL` (backfill, requires an explicit rate cap).
- **Chaining on terminal, not on dispatch.** If *k+1* were created at dispatch time, a job that runs longer than its period would overlap itself. Chaining on terminal gives natural single-flight semantics; add `allowConcurrent: true` as an opt-out.

### 7.4 The thundering herd

`0 * * * *` across all tenants means everything wants `:00:00.000`. The mitigation is that **the ±1% tolerance is a budget, and it can be spent on smoothing**:

`effectiveDueAt = dueAt + hash(jobId) % min(toleranceWindow, 60s)`

Deterministic per job (the same job is consistently offset, so a monitoring job doesn't jitter around), bounded by the SLO, and it converts a 20,000/sec spike into a smooth 300/sec spread. Enable only where the tolerance allows it — Tier A never gets smeared.

### 7.5 Cost and verdict

At 256 shards / 5s polling: ~51 queries/sec, each ~0.5 RCU eventually-consistent ⇒ **negligible**. Writes dominate, ~460 WPS. One store, one consistency model, no second system to operate or reconcile.

✅ **Recommended.** Meets Tier B and C. Tier A bypasses it. No component in the timing path holds state that isn't recoverable from the sparse index.

---

## 8. Deep Dive II — Redis Sorted Sets

### 8.1 Mechanism

The score-as-timestamp sorted set is the canonical in-memory scheduler, and it is genuinely fast — `ZRANGEBYSCORE` is O(log N + M).

**Partitioning.** One zset can't hold the whole backlog (single-threaded, and it pins one node). Split across `scheduler:zset:{000..255}`. In Redis Cluster the key maps to a slot via `CRC16(key) mod 16384` (the draft said "mod 16384" on the key value itself — it's a CRC16 of the key string), and slots map to nodes. A scheduler holding shard 42 talks only to the node owning that slot.

**Critical cluster detail the draft missed: hash tags.** The pending/active pattern needs both zsets for one shard to be in the *same slot*, or the Lua script and any multi-key op fails with `CROSSSLOT`. Force co-location:

```
scheduler:{shard042}:pending
scheduler:{shard042}:active
```
Only the text inside `{}` is hashed. Without this the two-set design does not work on a cluster at all.

**Reliable claim.** `ZRANGEBYSCORE` then `ZREM` is not atomic — two schedulers can read the same members. The claim must be a single **Lua script** (Redis executes it atomically):

```lua
-- KEYS[1]=pending KEYS[2]=active
-- ARGV[1]=now ARGV[2]=limit ARGV[3]=leaseExpiry
local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, ARGV[2])
if #due == 0 then return {} end
for _, m in ipairs(due) do
  redis.call('ZADD', KEYS[2], ARGV[3], m)   -- score = LEASE EXPIRY, not target time
  redis.call('ZREM', KEYS[1], m)
end
return due
```

Scoring the active set by **lease expiry** rather than target time makes the sweeper a one-liner: `ZRANGEBYSCORE active -inf now` returns exactly the abandoned claims, which get `ZADD`-ed back to pending. The draft had the right recovery idea but scored the active set by target time, which makes "is this claim stale?" undecidable from the score.

### 8.2 The problems

**Redis is not durable enough to be the source of truth.** This is the disqualifying issue, and it's structural, not a tuning question:
- `appendfsync everysec` loses up to 1 s of writes on node failure.
- Replication is **asynchronous**. A primary can `+OK` a `ZADD`, fail before replicating, and the promoted replica has no record of the job. NFR-2 is violated.

So Redis must be an **index over** the durable store, not the store. Which means: every job is written twice (DDB + Redis), and a reconciler must periodically diff the sparse index against the zsets to repair drift. That reconciler is *the polling design from §7*, now running as a second mechanism alongside Redis — you build and operate both, and the fast path is only trusted to the extent the slow path backs it up.

**Memory and horizon.** 10M members × ~90 B skiplist+dict overhead ≈ **900 MB – 1.5 GB** per full day, before jobId strings and replicas. Manageable, but only if the horizon is capped: load a rolling 24h into Redis, leave the rest in the database. Which, again, requires the database poller.

**Operations.** Cluster resharding, slot migration during scaling, failover semantics, cluster-aware clients, and a memory ceiling that causes eviction of *scheduled work* if `maxmemory-policy` isn't pinned to `noeviction`. A misconfigured eviction policy silently deletes jobs.

### 8.3 Verdict

❌ **Not recommended at this scale.** The full §7 design must exist anyway as the durable backing and reconciler, so Redis is pure additive complexity: a second stateful system, a second failure domain, an extra write per job, and a reconciliation loop — to reduce dispatch latency from ~5 ms to ~1 ms in a system whose tightest SLO is ±500 ms.

**Where it *would* earn its place:** a hard sub-100 ms tier (financial expiries, ad-auction timeouts) where DynamoDB's tail latency is genuinely the constraint. Then run Redis for Tier A only — a small, bounded working set — with §7 for everything else.

---

## 9. Deep Dive III — Event-Driven / Queue-Parked (SQS)

The idea: publish every job to SQS on creation and use **visibility timeout** to park the message until its target time, letting the queue be the timer. Elegant — and it breaks on two hard service limits.

### 9.1 The in-flight ceiling (disqualifying)

A parked message is an **in-flight** message. SQS standard queues cap in-flight at **120,000** per queue. By Little's Law:

```
inFlight = arrivalRate × avgParkedTime
120,000 = 116/s × avgParkedTime
avgParkedTime ≤ 1,034 s ≈ 17 minutes
```

**The average job delay must stay under ~17 minutes.** For a system whose whole purpose is delays of hours to months, this is not a tuning problem — it's the wrong data structure. Sharding across 20 queues buys 5.7 hours of average delay at the cost of 20 queues to route and monitor, and still dies on the first monthly-cron tenant.

### 9.2 Retention ≠ visibility (a correctness bug in the draft)

The draft says jobs due within 14 days stay in the queue, with visibility re-extended in 12h increments. But **the 14-day maximum is message *retention*, measured from send time, and extending visibility does not reset it.** A message parked for 14 days is deleted by SQS — silently, with no consumer notification. Any job at day 14+ is **lost**, violating NFR-2. The mechanism the draft relies on to hold long jobs is exactly the mechanism that deletes them.

### 9.3 The receive-count trap

Max visibility timeout is 12 h, so a 13-day park requires ~26 receive-and-extend cycles. Each receive increments `ApproximateReceiveCount`. With a redrive policy of `maxReceiveCount: 5` — a normal value — the message lands in the DLQ on day 2.5 having never been due. The workaround (no redrive, or `maxReceiveCount` in the hundreds) removes poison-pill protection from the queue.

Also worth noting: SQS `DelaySeconds` caps at **15 minutes**, which is why the design reaches for visibility timeout in the first place — and inherits all of the above.

### 9.4 What survives

The parking idea is wrong; the queue is still right *as a dispatch path*. Keep it where it works — Tier A fast-path and the scheduler→data-plane handoff (§10) — where messages are consumed in seconds and none of these limits bind.

### 9.5 Verdict

❌ **Not viable as the timing mechanism.** Two hard limits (120k in-flight, 14-day retention) sit directly under the core requirement. ✅ **Retained as the dispatch transport.**

### 9.6 Comparison

| | **DB polling (§7)** | **Redis zsets (§8)** | **Queue-parked (§9)** |
|---|---|---|---|
| Durability | ✅ Store of record | ⚠️ Async repl; needs DB backing | ⚠️ 14-day hard deletion |
| Max delay | Unbounded | Unbounded (DB-backed) | ❌ ~17 min avg (in-flight cap) |
| Dispatch accuracy | ✅ Wheel-driven, sub-second | ✅ Sub-second | ⚠️ Timeout granularity |
| Systems to operate | 1 | 2 (+ reconciler) | 1 |
| Recovery | Implicit — sparse index | Sweeper on active set | Redelivery |
| 10x headroom | ✅ Linear in shards | ⚠️ Memory-bound | ❌ Already over limit |
| **Verdict** | **Recommended** | Tier-A accelerator only | Transport only |

---

## 10. Data Plane — Execution Engine

The control plane's job ends at "publish to `task-queue`". Everything past that is a **resource-constrained placement problem**, and it deserves its own store: its state (which worker is running what, how much memory is free, which attempt is live) changes at a completely different rate from the control plane's, and coupling them would put worker heartbeats on the same table as scheduling.

```mermaid
flowchart TD
  TQ[[task-queue]] --> PE[Placement engine]
  PE -->|conditional claim| WK[(dp-workers)]
  PE --> RS[(dp-reservations)]
  PE --> AT[(dp-attempts)]
  PE -->|assign| W[Worker agent]
  W -->|heartbeat: running set + capacity| PE
  W --> CG[cgroup v2 sandbox]
  AT -->|CDC| OB[(dp-outbox)]
  OB --> SQ[[status-queue]]
  SQ --> CP[Control plane]
  RP[Reaper] --> AT
  RP --> RS
```

### 10.1 Data plane store

**`dp-attempts`** — one row per execution attempt. An execution may have many attempts; the control plane sees only the rollup.

| Attribute | Notes |
|---|---|
| `attemptId` (PK) | `uuid5(executionId, attemptNo)` — deterministic, so a redelivered task message can't create a second attempt |
| `executionId`, `attemptNo` | |
| `state` | `PLACING → ASSIGNED → RUNNING → {SUCCEEDED, FAILED, KILLED, LOST, TIMED_OUT}` |
| `workerId`, `resourceSpec` | |
| `leaseExpiresAt` | renewed by worker heartbeat; drives the reaper |
| `cancelRequested` | flag the worker polls (§11) |
| `exitCode`, `startedAt`, `endedAt`, `logRef` | |
| **GSI-A** | `workerId` (PK), `leaseExpiresAt` (SK) — reaper scan, and "what should worker X be running?" |
| **GSI-B** | `executionId` (PK), `attemptNo` (SK) — attempt history for one execution |

**`dp-workers`** — fleet registry and capacity ledger.

| Attribute | Notes |
|---|---|
| `workerId` (PK) | |
| `generation` | bumped on restart; invalidates stale assignments to a rebooted host |
| `zone`, `instanceType` | |
| `capacityCpuMillis`, `capacityMemMiB` | |
| `allocatedCpuMillis`, `allocatedMemMiB` | the ledger placement writes against |
| `version` | optimistic lock — the concurrency control for placement |
| `state` | `ACTIVE` \| `DRAINING` \| `CORDONED` \| `DEAD` |
| `lastHeartbeatAt` | |

**`dp-reservations`** — short-lived capacity holds with a TTL.

Without this, a placement engine that claims capacity and then crashes before assigning leaks that capacity permanently — the ledger says a worker is full when it's idle, and the fleet slowly starves. A reservation carries a 60-second TTL; expiry returns the capacity. This is the single most commonly omitted table in a scheduler design and the one that produces the most confusing production symptom.

**`dp-outbox`** — status events, written in the same transaction as the attempt state change, published by a CDC consumer to `status-queue`.

The draft had the API server "update the database, then post the message to the jobs queue, retrying on failure." That's a dual-write: a crash between the two loses the status update permanently, and the control plane waits forever on an execution that has already finished. The outbox makes the state change and the intent-to-publish atomic; the publisher is then free to be at-least-once, because the consumer de-dupes on `attemptId`.

**`dp-idempotency`** — `taskMessageId → attemptId`, TTL 24 h. Absorbs SQS duplicate delivery before it becomes a duplicate execution.

### 10.2 Placement and bin-packing

Each task is `{ cpuMillis, memoryMiB, isolationClass }`. Two classes:

- **`DEDICATED`** — exclusive host. Untrusted code, noisy-neighbour-sensitive workloads, compliance isolation.
- **`SHARED`** — bin-packed alongside others.

**Algorithm: best-fit-decreasing with scoring.** Sort a batch by descending memory (the scarcer, less compressible dimension), then for each task score candidate workers:

```
score(w) = α·packingFit(w) + β·zoneBalance(w) − γ·tenantConcentration(w)
```
- `packingFit` favours the worker left with the *least* remaining capacity → dense packing, fewer hosts.
- `zoneBalance` counteracts packing everything into one AZ.
- `tenantConcentration` penalises stacking one tenant on one host — blast-radius control.

**Claiming capacity is a conditional write, not a read-then-write.** Two placement engines seeing the same "free" worker must not both place on it:

```
UPDATE dp-workers
SET allocatedMemMiB = allocatedMemMiB + :m,
    allocatedCpuMillis = allocatedCpuMillis + :c,
    version = :v + 1
WHERE workerId = :w AND version = :v
  AND allocatedMemMiB + :m <= capacityMemMiB
  AND allocatedCpuMillis + :c <= capacityCpuMillis
  AND state = 'ACTIVE'
```
On `ConditionalCheckFailed`, re-score and try the next candidate. Optimistic concurrency is right here because contention is low (many workers, few simultaneous placements per worker) and it needs no lock service.

**Reconciliation over command.** The placement engine writes the *desired* assignment to `dp-attempts`; the worker's heartbeat reports its *actual* running set. A control loop diffs them:

- desired but not running past a grace period → re-place
- running but not desired → orphan, kill it
- worker's `generation` changed → everything assigned to the old generation is `LOST`, retry per policy

This is the Kubernetes-style level-triggered pattern, and it's what makes the data plane self-healing. A fire-and-forget command model has to get every message delivered exactly once; a reconciler just has to run again.

### 10.3 Worker isolation

- **cgroup v2** per task: `memory.max` (hard), `memory.high` (throttle before OOM), `cpu.max` (quota/period), `pids.max` (fork-bomb guard), `io.max`.
- **OOM handling:** kernel OOM kill surfaces as exit 137. Classify as `FAILED_OOM` — distinct from a generic failure, because the retry policy differs: retrying an OOM at the same memory limit is guaranteed to fail again. Either retry with a raised limit or fail fast.
- **Timeout:** `SIGTERM` at `timeoutSec`, `SIGKILL` at `+30s` grace.
- **Filesystem/network:** read-only rootfs plus a writable scratch mount; per-task network namespace with egress policy for untrusted code.
- **Lease renewal:** the worker renews `leaseExpiresAt` on every heartbeat (5 s, TTL 30 s). If the control connection is lost longer than the TTL, the worker **self-terminates** its tasks. Without this, a partitioned worker keeps running work that the reaper has already marked `LOST` and re-placed — the classic split-brain double-execution.

### 10.4 Status feedback

Worker → heartbeat/report → placement engine → `dp-attempts` + `dp-outbox` **in one transaction** → CDC → `status-queue` → control plane updates `job-executions` and (on terminal) materialises the next cron occurrence.

Retries are decided in the data plane against `retryPolicy` and stay invisible to the control plane, which sees one execution with an `attemptCount`. This keeps retry storms out of the scheduler.

---

## 11. Cancellation

Cancellation races the pipeline, so the design has to be correct at every stage rather than at one chokepoint. The invariant: **`CANCELLED` is terminal in the control plane, and every downstream stage re-checks before doing irreversible work.**

```
CANCEL(executionId):
  UPDATE job-executions
  SET status='CANCELLED' REMOVE dueShard
  WHERE executionId=:e AND status IN ('PENDING','DISPATCHED','RUNNING')
```

| State when cancel lands | Outcome |
|---|---|
| `PENDING` | `dueShard` removed ⇒ vanishes from the sparse index and is never dispatched. Done, no messaging. |
| `PENDING`, already in a timer wheel | Wheel fires; its dispatch transaction requires `status='PENDING'`; condition fails; entry dropped. **No cross-node cancellation broadcast needed** — the conditional write is the coordination. |
| `DISPATCHED` (in `task-queue`) | Publish a cancel to the data plane. Placement engine conditional-sets `cancelRequested`. If the attempt hasn't started, mark `KILLED` and release capacity. |
| `RUNNING` | `cancelRequested=true` on the attempt row. **The worker pulls it on its next heartbeat (≤5 s)** and sends `SIGTERM`→`SIGKILL`. Pull, not push — no need to reach a worker that may be behind a partition, and it works identically for a worker that reconnects. |
| Terminal already | Conditional update fails. Cancel is a no-op; return the existing terminal state. |

Two properties worth naming: cancel is **idempotent** (repeated calls converge), and it never needs a distributed lock — every transition is a compare-and-set on a single row.

The draft routed cancellation *through* the Tasks queue and had schedulers inspect conditional-write failures to infer cancellation. That works but couples cancellation latency to queue depth. Writing the terminal state first and letting each stage re-check makes the queue message an optimisation, not a correctness requirement.

---

## 12. Multi-Tenancy and Backpressure

Absent from the original draft, and it's where a system like this actually fails in production — not on the happy path at 116/s, but when one tenant submits 2M jobs for the same instant.

- **Ingest:** per-tenant token bucket on submit; 429 with `Retry-After` above quota.
- **Dispatch:** per-tenant in-flight cap. Excess stays `PENDING` in the sparse index — which, conveniently, is already a durable priority queue, so deferring costs nothing.
- **Fairness:** the scheduler drains its due-set round-robin across tenants rather than in pure `dueAt` order, so one tenant's 100k-job burst doesn't push another tenant's single job past its SLO.
- **Data plane pressure:** when placement can't find capacity, tasks return to `PENDING` with backoff rather than spinning. `queueDepth / placementRate` drives fleet autoscaling.
- **Priority:** separate `task-queue` per priority class; the placement engine drains high before normal. Prevents batch work from blocking interactive.

---

## 13. Observability

The one metric that defines the system:

```
dispatchLag = actualDispatchTime − targetTime
```
Track p50/p99/p999 **per tier**, since the SLO differs by tier. Alert on p99 breaching the tier budget, not on a fixed threshold.

| Signal | Why |
|---|---|
| Sparse-index depth per shard | Rising = schedulers falling behind |
| Lease churn rate | Flapping = instances unhealthy or GC-thrashing |
| Poll rows-returned distribution | All-empty ⇒ over-sharded; at-limit ⇒ under-polled |
| Fleet allocated/capacity ratio | Bin-packing efficiency; drives autoscale |
| Reservation expiry rate | Non-zero ⇒ placement engines crashing mid-place |
| Attempts `LOST` per hour | Worker or partition health |
| Outbox publish lag | Status pipeline stall |
| Clock skew per host | Directly corrupts timing; alert at ±100 ms |

---

## 14. Summary of Decisions

| Decision | Choice | Rationale |
|---|---|---|
| Timing mechanism | Lookahead poll + in-memory timer wheel | Accuracy decoupled from poll interval; §7.1 |
| Due index | **Sparse** GSI, key removed on dispatch | Index sized to backlog, not history; recovery is implicit |
| Shard count | 256 | Poll cost scales with shards, not jobs; §6.4 |
| Dispatch safety | Lease `ConditionCheck` + conditional status update, one txn | At-most-once dispatch with fencing; §6.3 |
| Write path | CDC materialiser, not dual write | No orphaned definitions |
| Publish path | Transactional outbox (both planes) | No dropped dispatches or status updates |
| Redis | Rejected as primary; optional Tier-A accelerator | Async replication can't satisfy NFR-2; §8.3 |
| Queue parking | Rejected as timer; retained as transport | 120k in-flight cap ⇒ ~17 min avg delay; §9.1 |
| Recurrence | One occurrence at a time, chained on terminal | No pre-expansion; natural single-flight |
| Data plane store | Separate: attempts, workers, reservations, outbox, idempotency | Different change rate and failure domain |
| Placement | Best-fit-decreasing + optimistic capacity claim + reconciliation | Lock-free, self-healing |
| Cancellation | Terminal write first; re-check at every stage; pull-based kill | Idempotent, no broadcast, no lock |

---

## Appendix A — What Changed From v1, and Why

| v1 | v2 | Reason |
|---|---|---|
| Intro claimed the design "eschews Redis," then evaluated Redis | Framed as three alternatives, one recommended | Removes the contradiction; the comparison is the point |
| "±1% accuracy" flat | Tiered with an absolute floor below 10 s | ±1% of 5 s is ±50 ms — unachievable by any of the three; the requirement needed a floor |
| "Exactly once" | At-most-once dispatch / at-least-once execution / exactly-once effect | Exactly-once across a network is not achievable |
| Forward vs backward polling window | Lookahead hydration + timer wheel | Both v1 options fail: backward is late by design, forward drops late arrivals. The proposed fix coupled the API to the data plane |
| GSI `SK = status#targetTime` with `begins_with` filter | Sparse index, key removed on dispatch | Index stays backlog-sized; no filtered reads; recovery becomes implicit |
| 4096 shards, 1s poll | 256 shards, 5s poll | 4,096 QPS of near-empty queries for parallelism 300x beyond need |
| Lease with `leaseCounter` | Counter used as a **fencing token** in a transactional `ConditionCheck` | An unused counter doesn't stop a GC-paused zombie from dispatching |
| Scheduler → sync call → data plane API | Queue handoff both directions | v1 identified the overload risk; the queue is the fix |
| "Update DB, post to queue, retry" | Transactional outbox | Dual-write; a crash between the two loses the status permanently |
| Redis two-zset pattern | + hash tags, + Lua atomicity, + active set scored by lease expiry | `CROSSSLOT` breaks the pattern on a cluster; read-then-`ZREM` isn't atomic; target-time scoring makes staleness undecidable |
| "Jobs under 14 days stay in the queue" | Rejected: retention ≠ visibility | Retention runs from send time and is not reset by visibility extension — those jobs are silently deleted |
| — | In-flight ceiling analysis | 120k cap ⇒ ~17 min average delay. This alone disqualifies the approach |
| — | Receive-count/DLQ trap | 26 re-extensions vs `maxReceiveCount: 5` |
| Data plane sketched, no store | Full store: attempts, workers, **reservations**, outbox, idempotency | Reservations prevent permanent capacity leaks from crashed placers |
| Bin-packing named | BFD + scoring + optimistic claim + reconciliation loop | Read-then-write on capacity double-books workers |
| Cancellation via Tasks queue | Terminal write first, re-check per stage, pull-based kill | Decouples cancel latency from queue depth |
| — | Recurrence: IANA tz, DST, misfire policy, chain-on-terminal | Cron correctness is where these systems actually break |
| — | Thundering herd, multi-tenancy, backpressure, observability | The failure modes that show up in production |

## Appendix B — Open Questions

1. **Payload size ceiling** before mandatory S3 offload — 64 KB assumed; needs data.
2. **Tier A volume.** If sub-10s jobs are a meaningful share, the fast path needs its own capacity plan and possibly the Redis accelerator.
3. **Multi-region.** Active-passive with async replication is the assumption; active-active needs a shard-ownership story that spans regions.
4. **Retry budget vs SLO.** A job retried 5 times with backoff can finish hours past target — does the SLO apply to first dispatch or to completion?
5. **`RUN_ALL` misfire backfill** rate limits — an unbounded backfill after a multi-hour outage is a self-inflicted DoS.
