# Zero-Downtime Primary Key Migration (500M Rows: Sequential `BIGINT` → `UUIDv7`)

**Challenge Selected:** #1 — *Zero-Downtime PK Migration: Change a 500M-row table's primary key from a sequential integer to a UUID with zero writes dropped and no full-table lock.*

---

## 1. Executive Summary & Core Strategy

Migrating a primary key on a live 500-million-row table cannot be done with `ALTER TABLE ... DROP CONSTRAINT / ADD PRIMARY KEY` or naive `UPDATE`s—both trigger `ACCESS EXCLUSIVE` table locks, massive WAL spikes, replication lag storms, and hours of downtime.

This design uses an **Expand → Dual-Write → Adaptive Backfill → Concurrent Index & Constraint Validation → Atomic Cutover → Contract** pattern on **PostgreSQL 16**:

1. **UUIDv7 over UUIDv4:** Use time-ordered **UUIDv7** (RFC 9562) instead of random UUIDv4 to preserve B-tree append locality and prevent random-I/O buffer thrashing and index bloat.
2. **Zero Full-Table Locks:** Every DDL step either operates on metadata only (`lock_timeout = '50ms'` with retry/backoff) or uses `CONCURRENTLY` / `NOT VALID` + `VALIDATE CONSTRAINT` (`SHARE UPDATE EXCLUSIVE`), allowing concurrent `SELECT`, `INSERT`, `UPDATE`, and `DELETE` traffic throughout.
3. **Zero Dropped Writes:** A lightweight `BEFORE INSERT OR UPDATE` trigger guarantees every new or mutated row receives a `uuid_id` atomically within the same transaction, eliminating race conditions between application deploys and backfill workers.
4. **Adaptive Backfill:** Keyset-paginated workers update rows *before* building the `uuid_id` unique index (leveraging Heap-Only Tuple updates where possible), throttled in real time by replica replay lag, WAL generation rate, and p99 write latency.

---

## 2. Target Workload & Capacity Baseline

To ground every lock, IOPS, and storage decision, assume the following production baseline:

| Metric | Baseline Value |
| :--- | :--- |
| **Database Engine** | PostgreSQL 16.x (1 Primary + 2 Read Replicas via streaming replication, behind PgBouncer) |
| **Target Table** | `orders` — `500,000,000` rows |
| **Current Primary Key** | `id BIGINT GENERATED ALWAYS AS IDENTITY` (8 bytes) |
| **Target Primary Key** | `uuid_id UUID` (16 bytes, UUIDv7) |
| **Child Tables (FKs)** | `order_items` (1.5B rows), `payments` (520M rows) referencing `orders(id)` |
| **Table & Index Size** | ~120 GB heap + ~45 GB indexes (PK index `orders_pkey` ≈ 10.7 GB) |
| **Live Traffic** | 15,000 reads/sec, 3,500 writes/sec (2,200 `INSERT` + 1,300 `UPDATE`) |
| **SLO Constraints** | 0 dropped writes, 0 full-table locks, p99 write latency < 25 ms, replica lag < 500 ms |

### Why UUIDv7 (Not UUIDv4)?

| Property | UUIDv4 (Random) | UUIDv7 (Time-Ordered, RFC 9562) |
| :--- | :--- | :--- |
| **B-Tree Insertion Pattern** | Uniformly random across all leaf pages | Monotonically increasing (append-mostly at right edge) |
| **Buffer Pool Hit Rate** | Poor; hot working set spans entire ~15 GB index | High; active inserts hit the rightmost leaf pages |
| **Page Splits & Bloat** | Frequent 50/50 page splits (~30–40% index bloat) | Minimal page splits (~90% page fill density) |
| **WAL Amplification** | High (full-page writes across random dirty pages) | Low (dirty pages concentrated at index tail) |

> **Result:** On 500M rows, UUIDv7 reduces index size from ~21 GB (bloated UUIDv4) to **~14.5 GB** and keeps insert IOPS comparable to `BIGINT`.

---

## 3. High-Level Migration Architecture

```mermaid
flowchart LR
    App["Application Services<br/>(Feature-Flagged Dual Read/Write)"] --> Pool["PgBouncer<br/>(Transaction Pooling)"]
    Pool --> Primary[("PostgreSQL Primary<br/>orders + Trigger")]
    Primary -- "Streaming WAL" --> Rep1[("Read Replica 1")]
    Primary -- "Streaming WAL" --> Rep2[("Read Replica 2")]

    Worker["Backfill Controller<br/>(Keyset Batches + AIMD Throttle)"] -- "UPDATE ... LIMIT 2500" --> Pool
    Rep1 -. "Replay Lag Metric" .-> Worker
    Rep2 -. "Replay Lag Metric" .-> Worker
    Primary -. "p99 Latency & WAL Rate" .-> Worker
```

### Phase Timeline

```mermaid
flowchart TD
    P1["Phase 1: Expand Schema<br/>Add uuid_id UUID + UUIDv7 function"] --> P2["Phase 2: Dual-Write Trigger<br/>BEFORE INSERT OR UPDATE populates uuid_id"]
    P2 --> P3["Phase 3: Adaptive Backfill<br/>500M rows via keyset pagination + VACUUM pacing"]
    P3 --> P4["Phase 4: Concurrent Index & NOT NULL<br/>CREATE UNIQUE INDEX CONCURRENTLY + CHECK NOT VALID"]
    P4 --> P5["Phase 5: Child FKs & App Cutover<br/>Expand child tables, validate FKs, dual-read"]
    P5 --> P6["Phase 6: Atomic PK Swap<br/>DROP/ADD PK USING INDEX (< 50ms lock_timeout)"]
    P6 --> P7["Phase 7: Soak & Contract<br/>7-14 day soak, then drop legacy triggers & BIGINT PK"]
```

---

## 4. Detailed Step-by-Step Execution Plan

### Phase 1: Expand Schema (Metadata-Only)

Add `uuid_id` as a nullable column with **no `DEFAULT` value** (or a non-volatile metadata-only operation). In PostgreSQL 11+, adding a nullable column without a volatile default is an instant metadata-only operation.

**The Lock-Queue Hazard:** Even a 1 ms `ACCESS EXCLUSIVE` lock will queue behind any long-running `SELECT` (`ACCESS SHARE`), and every new query arriving *after* the `ALTER TABLE` will queue behind it, causing a brief traffic pile-up.

**Mitigation:** Always wrap DDL in a short `lock_timeout` with an exponential-backoff retry loop:

```sql
-- Run in a retry loop (e.g., max 20 attempts, 200ms-2s jittered backoff)
SET lock_timeout = '50ms';
SET statement_timeout = '2s';

ALTER TABLE orders ADD COLUMN IF NOT EXISTS uuid_id UUID;
```

Deploy a native PL/pgSQL `gen_uuid_v7()` function (using `clock_timestamp()` for the 48-bit millisecond prefix + `gen_random_bytes(10)` for version/variant bits and randomness) so the database can generate RFC 9562 UUIDv7 values without external extension dependencies.

---

### Phase 2: Dual-Write Trigger (Zero Dropped Writes)

Before backfilling historical rows, guarantee that **every new `INSERT` and every `UPDATE` touching an un-migrated row** populates `uuid_id` atomically.

```sql
CREATE OR REPLACE FUNCTION orders_sync_uuid_v7()
RETURNS TRIGGER AS $$
BEGIN
    IF NEW.uuid_id IS NULL THEN
        NEW.uuid_id := gen_uuid_v7();
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

-- Retry with lock_timeout = '50ms' (acquires SHARE ROW EXCLUSIVE briefly)
SET lock_timeout = '50ms';
CREATE TRIGGER trg_orders_sync_uuid_v7
    BEFORE INSERT OR UPDATE ON orders
    FOR EACH ROW
    EXECUTE FUNCTION orders_sync_uuid_v7();
```

**Why a DB trigger instead of dual-writing only in application code?**
- Rolling deployments take minutes; any old pod still writing `INSERT INTO orders (...)` without `uuid_id` would leave gaps.
- Background jobs, admin scripts, or CDC consumers writing directly to the DB are automatically covered.
- `NEW.uuid_id` is populated *inside* the same ACID transaction—zero window for dropped or out-of-sync writes.

---

### Phase 3: Adaptive Backfill (500M Rows)

#### Why Backfill *Before* Creating the Unique Index?
If `idx_orders_uuid_id` exists during the 500M-row backfill, every `UPDATE` must update both the heap tuple and the new B-tree index (doubling WAL volume, dirtying 15 GB of index pages, and disabling Heap-Only Tuple updates). By backfilling **first** and building the index **second** via `CREATE UNIQUE INDEX CONCURRENTLY`, the index is built in a single sequential sort/scan with minimal bloat.

#### Keyset Pagination & Dead-Tuple Control
Never use `OFFSET` (O(N²) scan cost). Walk the existing `BIGINT` primary key in monotonic ranges:

```sql
-- Executed by backfill worker for range [$cursor, $cursor + batch_size]
UPDATE orders
SET uuid_id = gen_uuid_v7()
WHERE id > $1
  AND id <= $2
  AND uuid_id IS NULL;
```

**Capacity & Timing Math:**
- Total rows: `500,000,000`
- Batch size: `2,500` rows per transaction → `200,000` batches total.
- Target backfill rate: `25,000` rows/sec (10 batches/sec, ~10% of primary write IOPS headroom).
- Estimated duration: `500,000,000 / 25,000 = 20,000 seconds ≈ 5.5 hours`.
- **WAL & Vacuum Pacing:**
  - 500M `UPDATE`s create 500M dead tuples. Without aggressive vacuuming, the 120 GB table would bloat to ~240 GB.
  - Tune table-level autovacuum *before* starting:
    ```sql
    ALTER TABLE orders SET (
        autovacuum_vacuum_scale_factor = 0.01,
        autovacuum_vacuum_cost_limit = 2000,
        autovacuum_vacuum_cost_delay = 2
    );
    ```
  - Run periodic `VACUUM (ANALYZE)` checkpoints every ~10M rows and monitor `age(relfrozenxid)` to prevent Transaction ID (XID) wraparound.

#### Adaptive Throttling (Circuit Breaker)
The backfill controller runs an AIMD (Additive Increase, Multiplicative Decrease) loop every 1 second:

| Telemetry Signal | Healthy (Increase Rate) | Warning (Hold) | Critical (Pause 5s & Halve Batch) |
| :--- | :--- | :--- | :--- |
| **Replica Replay Lag** (`pg_stat_replication`) | < 150 ms | 150–400 ms | > 500 ms |
| **Primary p99 Write Latency** | < 12 ms | 12–20 ms | > 20 ms |
| **Primary CPU / IOPS Utilization** | < 60% | 60–75% | > 75% |
| **WAL Generation Rate** | < 150 MB/s | 150–250 MB/s | > 250 MB/s |

---

### Phase 4: Concurrent Index & Zero-Lock `NOT NULL`

A PostgreSQL `PRIMARY KEY` requires both a `UNIQUE` index and a `NOT NULL` constraint.

1. **Build the Unique Index Concurrently** (`SHARE UPDATE EXCLUSIVE` — does not block reads or writes):
   ```sql
   SET maintenance_work_mem = '2GB';
   SET max_parallel_maintenance_workers = 4;

   CREATE UNIQUE INDEX CONCURRENTLY idx_orders_uuid_id
       ON orders (uuid_id);
   ```
   *(If `CREATE INDEX CONCURRENTLY` fails due to a deadlock or timeout, it leaves an `INVALID` index behind—drop it with `DROP INDEX CONCURRENTLY` and retry; never leave an invalid index.)*

2. **Enforce `NOT NULL` Without a Full-Table Lock:**
   Running `ALTER TABLE orders ALTER COLUMN uuid_id SET NOT NULL` directly scans all 500M rows under an `ACCESS EXCLUSIVE` lock (blocking all traffic for minutes). Instead, use a two-step `CHECK` constraint:
   ```sql
   -- Step 1: Instant metadata-only constraint (SHARE ROW EXCLUSIVE)
   SET lock_timeout = '50ms';
   ALTER TABLE orders
       ADD CONSTRAINT chk_orders_uuid_not_null
       CHECK (uuid_id IS NOT NULL) NOT VALID;

   -- Step 2: Background validation (SHARE UPDATE EXCLUSIVE — no read/write block)
   SET lock_timeout = '0';
   ALTER TABLE orders
       VALIDATE CONSTRAINT chk_orders_uuid_not_null;

   -- Step 3: Promote to column NOT NULL (instant in PG 12+ because valid CHECK exists)
   SET lock_timeout = '50ms';
   ALTER TABLE orders ALTER COLUMN uuid_id SET NOT NULL;
   ALTER TABLE orders DROP CONSTRAINT chk_orders_uuid_not_null;
   ```

---

### Phase 5: Child Foreign Keys & Application Cutover

Child tables (`order_items`, `payments`) currently reference `orders(id)`. We migrate them using the exact same expand-backfill-validate pattern:

1. **Expand child tables:** Add `order_uuid_id UUID` to `order_items` and `payments`.
2. **Dual-write trigger on children:** On `INSERT`/`UPDATE`, if `NEW.order_uuid_id IS NULL`, look up `SELECT uuid_id FROM orders WHERE id = NEW.order_id`.
3. **Backfill child tables** in keyset batches using `JOIN orders ON child.order_id = orders.id`.
4. **Index & Validate FKs without locking:**
   ```sql
   CREATE INDEX CONCURRENTLY idx_order_items_order_uuid_id ON order_items (order_uuid_id);

   -- Instant metadata-only FK creation
   SET lock_timeout = '50ms';
   ALTER TABLE order_items
       ADD CONSTRAINT fk_order_items_order_uuid
       FOREIGN KEY (order_uuid_id) REFERENCES orders (uuid_id) NOT VALID;

   -- Non-blocking validation scan (SHARE UPDATE EXCLUSIVE)
   ALTER TABLE order_items VALIDATE CONSTRAINT fk_order_items_order_uuid;
   ```
5. **Application Cutover (Feature-Flagged):**
   - **Step A (Dual-Write):** App writes both `id` (generated by DB sequence) and `uuid_id` (generated in app or DB trigger).
   - **Step B (Dual-Read Verification):** Shadow-read by `uuid_id` and assert 100% parity with `id` lookups.
   - **Step C (Read Cutover):** Switch APIs, caches, and downstream consumers to key off `uuid_id`. Keep `id` as a secondary unique lookup for any legacy clients during the soak window.

---

### Phase 6: Atomic Primary Key Swap

Once all child FKs point to `orders(uuid_id)` and application traffic no longer depends on `orders_pkey` being `id`, swap the primary key in a single sub-millisecond metadata transaction:

```sql
BEGIN;
SET LOCAL lock_timeout = '50ms';

-- 1. Drop legacy FKs on child tables (instant metadata)
ALTER TABLE order_items DROP CONSTRAINT fk_order_items_order_id;
ALTER TABLE payments DROP CONSTRAINT fk_payments_order_id;

-- 2. Keep legacy id unique during soak window so rollback remains instant
CREATE UNIQUE INDEX CONCURRENTLY idx_orders_legacy_id ON orders (id); -- Run BEFORE BEGIN!

-- 3. Swap Primary Key (instant because idx_orders_uuid_id + NOT NULL already exist)
ALTER TABLE orders DROP CONSTRAINT orders_pkey;
ALTER TABLE orders ADD CONSTRAINT orders_pkey PRIMARY KEY USING INDEX idx_orders_uuid_id;

COMMIT;
```

> **Note:** `CREATE UNIQUE INDEX CONCURRENTLY idx_orders_legacy_id` is executed **outside** the `BEGIN...COMMIT` block prior to the swap. Inside the transaction, `DROP CONSTRAINT` + `ADD CONSTRAINT ... USING INDEX` are pure catalog updates taking < 5 ms.

---

### Phase 7: Soak Window & Contract

After a **7–14 day soak window** with zero anomalies:
1. Drop the dual-write triggers (`DROP TRIGGER trg_orders_sync_uuid_v7 ON orders`).
2. Drop `id` `IDENTITY` generation or `id` column (`ALTER TABLE orders DROP COLUMN id` — metadata-only in PostgreSQL; space is reclaimed lazily as tuples are updated/vacuumed, or via `pg_repack` if immediate disk reclamation is required).
3. Restore default `autovacuum` settings on `orders`.

---

## 5. Failure Modes & Rollback Strategy

| Phase | Failure Scenario | Blast Radius | Rollback / Recovery |
| :--- | :--- | :--- | :--- |
| **Phase 1–2** | `lock_timeout` exceeded during DDL | Zero; transaction aborts cleanly | Retry with exponential backoff during off-peak window |
| **Phase 3** | Replica lag > 500 ms or p99 latency spike | Backfill slows down | AIMD controller pauses workers automatically; production traffic unaffected |
| **Phase 3** | Backfill worker crashes mid-run | Partial backfill | Idempotent `WHERE uuid_id IS NULL` resumes from last checkpoint |
| **Phase 4** | `CREATE UNIQUE INDEX CONCURRENTLY` fails | Leaves `INVALID` index | `DROP INDEX CONCURRENTLY idx_orders_uuid_id;` and re-run |
| **Phase 5–6** | App bug after `uuid_id` read cutover | Elevated 5xx/404s | Flip feature flag back to `id`; `idx_orders_legacy_id` keeps `id` lookups fast |
| **Phase 6** | Need to revert PK to `id` during soak | Brief metadata swap | `DROP CONSTRAINT orders_pkey` + `ADD PRIMARY KEY USING INDEX idx_orders_legacy_id` |

**Point of No Return:** Only **Phase 7** (dropping the `id` column and legacy FKs) is irreversible. Everything from Phase 1 through Phase 6 is 100% reversible with zero data loss.

---

## 6. Observability & Verification Checklist

### Real-Time Dashboards
- **Lock Contention:** `pg_stat_activity` where `wait_event_type = 'Lock'` (alert if any session waits > 100 ms).
- **Replication Health:** `pg_stat_replication` replay lag in bytes and milliseconds.
- **Bloat & Vacuum:** `pg_stat_user_tables.n_dead_tup`, autovacuum worker saturation, and `age(relfrozenxid)`.
- **Data Completeness:**
  ```sql
  -- Fast progress check via pg_class / sampled or keyset count
  SELECT count(*) FROM orders WHERE uuid_id IS NULL; -- Must be 0 before Phase 4
  ```

### Post-Migration Verification
1. Verify `orders_pkey` is backed by `uuid_id` (`\d orders`).
2. Verify all child FKs (`order_items`, `payments`) are `VALID` in `pg_constraint` (`convalidated = true`).
3. Confirm p99 insert/update latency and buffer cache hit ratio (> 99%) remain flat after cutover.

---

## 7. Alternatives Considered

| Alternative | Why Rejected |
| :--- | :--- |
| **Shadow Table + Logical Replication (`pglogical` / Debezium)** | Doubles storage (+165 GB) and requires complex dual-cutover orchestration for 3+ coupled tables (`orders`, `order_items`, `payments`). Better suited for **MySQL/InnoDB** where the clustered PK forces a full table rebuild (`gh-ost` / `pt-online-schema-change`). |
| **UUIDv4 (Random)** | Destroys B-tree locality on 500M rows, causing ~2x index bloat and severe random write amplification. |
| **Offline Maintenance Window** | Violates zero-downtime requirement; rewriting 500M rows + rebuilding indexes + validating 2B child FKs would take 6–10+ hours of downtime. |
