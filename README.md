# rover_assessment

**Selected Challenge:** **#1 — Zero-Downtime PK Migration**
> Change a 500M-row table's primary key from a sequential integer (`BIGINT`) to a `UUID` (`UUIDv7`) with zero writes dropped and no full-table lock.

## Deliverable
- **[DESIGN.md](./DESIGN.md)** — Full architectural design document covering:
  - Expand → Dual-Write → Adaptive Backfill → Concurrent Index & Constraint Validation → Atomic Cutover → Contract
  - UUIDv7 vs. UUIDv4 B-tree & WAL impact analysis
  - PostgreSQL lock-queue mitigation (`lock_timeout`, `CONCURRENTLY`, `NOT VALID` + `VALIDATE CONSTRAINT`, zero-lock `NOT NULL`)
  - Capacity math, AIMD replica-lag throttling, child Foreign Key migration, observability, and rollback matrix
