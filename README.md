# Columnar

Columnar is a **local, embedded, append-only columnar data store written in Go**.

It is designed for **read-heavy analytical workloads over structured data**, where
predictable performance and simple failure modes matter more than flexibility.

This project is intentionally narrow in scope.

---

## What This Is

Columnar is:

- Local and embedded (no server, no network)
- Column-oriented (not row-based)
- Append-only with immutable segments (a delete that leaves rows in a segment writes a deletion vector for it, and a segment whose rows are all deleted is dropped; data is never rewritten in place)
- Schema-driven and strongly typed
- Optimized for scans, filters, and aggregations

Typical use cases:

- Infrastructure inventories
- Audit and event snapshots
- Build or deployment metadata
- Local analytics over structured files
- Tooling that needs fast reads without running a database

---

## What This Is Not

Columnar is **not**:

- A server: it is a Go library and a command-line tool over one directory
- A full SQL database: SQL is a subset, one `SELECT` over one table with
  `WHERE`, `GROUP BY`, `ORDER BY`, `LIMIT` and `OFFSET`, and the aggregates
  `COUNT`, `SUM`, `AVG`, `MIN` and `MAX`. There are no joins, subqueries,
  `DISTINCT`, `HAVING`, or expressions such as `a + b`, and no `INSERT`,
  `UPDATE` or `DELETE` statements: rows are inserted and deleted through
  the Go API or the CLI
- A transactional system: one `InsertBatch` call is atomic, but there are
  no transactions across calls
- A multi-writer store: one process writes at a time (a second writer gets
  `ErrLocked`); any number of read-only processes can query alongside it
- A key-value store
- A distributed system
- A general-purpose OLTP engine

If you need:
- updates to existing rows
- random writes
- joins
- transactions across statements
- more than one writing process

You should use an existing database instead.

---

## Design Principles

- **Immutability over mutation**  
  Data is never updated in place. New data is appended.

- **Layout follows access patterns**  
  Columnar storage is chosen because most queries touch few fields across many rows.

- **Predictability over cleverness**  
  No cost-based planner and no background work: queries skip segments and
  blocks by their min/max statistics and otherwise run as written, flushes
  happen inside inserts, and compaction runs only when asked. Choices that
  depend on the data, such as whether a string column gets a dictionary or
  how `GROUP BY` holds its groups, follow fixed rules.

- **Explicit trade-offs**  
  Missing features are intentional, not “not yet implemented”.

---

## High-Level Architecture

```

datastore/
├── LOCK                          held by the one writing process
├── manifest.json                 schema and the list of live segments
├── segments/
│   ├── 000000000001.seg          one file per segment, all columns
│   ├── 000000000001.2.del        deletion vector, if some of its rows were deleted
│   └── ...
└── wal/                          log of inserts not yet in a segment

```

- Data is written in **immutable segments**
- Each segment is **one file**, holding every column in blocks of rows
- Per-block min/max statistics let queries skip segments and blocks before data is read

---

## Data Model Overview

- Rows are a **logical concept**, identified by position
- Columns are stored independently
- Nullable columns use a **null bitmap**
- Values are encoded in binary form, not stored as raw objects

The storage engine operates entirely on bytes.

---

## Query Model (Intentionally Limited)

Supported operations:
- Column filters (equality, ranges)
- Projection (select specific columns)
- Aggregations like `COUNT`
- Full scans

Not supported:
- Joins
- Updates (rows can be deleted by a filter, not changed)
- Arbitrary expressions
- User-defined functions

This is by design.

---

## Performance

One run of `bench/run.sh` on the combined engine, import and benchmark
branches, compared with DuckDB, chDB (embedded ClickHouse) and SQLite.

**Machine.** Apple M4 (4 performance and 6 efficiency cores), 16 GB, macOS,
Go 1.25. The machine was shared with other work: the 1-minute load
average was 5.63 before the run and 4.55 after.

**Engines.** columnardb; DuckDB 2.0.1 and chDB 4.5.1 through their Python
packages; SQLite 3.54.0 (the `sqlite3` shell to load, Python's `sqlite3`
module to query).

**Dataset.** 5,000,000 generated web events, a 325 MB CSV with nine
columns: `ts` (millisecond timestamps), `user_id` (200,000 distinct),
`country` (12 values, skewed), `event` (6 values, skewed), `device` (4),
`amount` (a float, set only on purchases), `latency_ms`, `is_bot` (2%
true) and `path` (5,000 distinct). The generator is deterministic:
`go run ./bench/gen 5000000 > events.csv` writes the same file.

**Reproduce.** `BENCH_ARGS="--reps 15" sh bench/run.sh 5000000 <workdir>`.
It needs Go, python3 and sqlite3, and installs duckdb and chdb into a
virtualenv in the work directory.

### Results

Warm query time in ms, best of 15 runs after one warm-up (lower is
better). Every engine's results are compared with DuckDB's; none differs.

| query | columnardb | duckdb | chdb | sqlite |
|---|---|---|---|---|
| Q1 count all rows | **0.02** | 0.15 | 0.70 | 67.26 |
| Q2 two equality filters on low-cardinality strings | **0.90** | 3.36 | 19.32 | 264.36 |
| Q3 low-cardinality group by with avg | **2.70** | 5.90 | 25.96 | 1623.39 |
| Q4 filtered two-key group by, sum of a sparse float, top 5 | **1.42** | 7.24 | 31.00 | 397.31 |
| Q5 time range count | **0.08** | 0.88 | 3.07 | 233.72 |
| Q6 top 3 by a float, filtered | **0.68** | 2.32 | 3.67 | 203.10 |
| Q7 substring search | **1.10** | 3.98 | 14.24 | 426.02 |
| Q8 high-cardinality group by (200k groups), top 3 | **16.27** | 47.45 | 26.62 | 1566.36 |
| Q9 global min/max | **0.03** | 0.42 | 13.39 | 379.33 |
| Q10 point lookup | **0.58** | 2.01 | 7.69 | 152.92 |
| Q11 numeric and bool filter | **0.54** | 2.42 | 5.83 | 189.25 |
| Q12 IN list, group by, sum | **3.78** | 13.47 | 40.29 | 1086.24 |

| | columnardb | duckdb | chdb | sqlite |
|---|---|---|---|---|
| load CSV, best of 5 (s) | 0.81 | 1.07 | 2.27 | 15.66 |
| load CSV, median of 5 (s) | 0.88 | 1.26 | 2.39 | 17.08 |
| load CPU time, median of 5 (s) | 4.88 | 7.48 | 5.96 | 16.78 |
| size on disk (MiB) | 82.5 | 92.0 | 235.9 | 310.2 |
| binding floor: `SELECT 1`, best of 50 (ms) | none: Go call | 0.114 | 0.499 | 0.001 |
| open + first query (ms) | 3.6 | 16.2 | 27.8 | 1187.7 |
| single-row inserts per second | 207,188 (fsync each: 253) | 6,187 | 1,009 | 131,388 |
| another process reads during writes | 5,929 queries, median 0.61 ms | fails: the writer holds the file lock | not measured | 16 queries, median 245.80 ms |

<details>
<summary>The queries (the same SQL runs on every engine)</summary>

| id | SQL |
|---|---|
| Q1 | `SELECT count(*) FROM e` |
| Q2 | `SELECT count(*) FROM e WHERE country = 'DE' AND event = 'purchase'` |
| Q3 | `SELECT event, count(*), avg(latency_ms) FROM e GROUP BY event ORDER BY event` |
| Q4 | `SELECT country, device, sum(amount) AS revenue FROM e WHERE event = 'purchase' GROUP BY country, device ORDER BY revenue DESC LIMIT 5` |
| Q5 | `SELECT count(*) FROM e WHERE ts BETWEEN '2026-01-01T02:00:00.000Z' AND '2026-01-01T03:00:00.000Z'` |
| Q6 | `SELECT user_id, amount FROM e WHERE amount > 499 ORDER BY amount DESC, user_id LIMIT 3` |
| Q7 | `SELECT count(*) FROM e WHERE path LIKE '%/p/42%'` |
| Q8 | `SELECT user_id, count(*) AS n FROM e GROUP BY user_id ORDER BY n DESC, user_id LIMIT 3` |
| Q9 | `SELECT min(ts), max(ts), max(latency_ms) FROM e` |
| Q10 | `SELECT ts, country, event, latency_ms FROM e WHERE user_id = 4242 ORDER BY ts LIMIT 100` |
| Q11 | `SELECT count(*) FROM e WHERE latency_ms > 500 AND is_bot = true` |
| Q12 | `SELECT device, count(*), sum(latency_ms) FROM e WHERE country IN ('US', 'IN') GROUP BY device ORDER BY device` |

</details>

### Method

- **Load.** Each engine uses its own loader:
  - columnardb: `columnar import`, inferring the schema.
  - DuckDB: `read_csv` into a table, then `CHECKPOINT`.
  - chDB: `INSERT ... SELECT` from `file()` into a MergeTree table, then `OPTIMIZE TABLE ... FINAL`.
  - SQLite: `.import`, two `UPDATE`s to turn empty amounts into NULL and booleans into integers, then `VACUUM`.

  Loads run in 5 rounds, each starting from an empty store, with a rotating order of which engine goes first, so a change in machine load falls on every engine alike. Load CPU time is user plus system time of the loading process.
- **Queries.** Queries run warm on the store from the last load, opened read-only.
  - columnardb runs in-process through the Go bench binary (`bench/cdbbench`).
  - The other engines run in-process through their Python bindings.
  - The binding floor is each binding's best time for `SELECT 1`. It is part of that engine's query times and is not subtracted. columnardb does not accept `SELECT 1`, and its queries are plain Go calls.
- **Open + first query.** The time to open the store and run Q3, best of 5.
  - columnardb is timed in a new Go process.
  - The other engines are timed in a new Python process, after the interpreter has started.
- **Inserts.**
  - Counts: 100,000 single-row inserts, each its own statement; chDB does 2,000 to keep its run short.
  - Commit settings: DuckDB runs in autocommit. SQLite runs in WAL mode with `synchronous = NORMAL`.
  - columnardb's main number uses its default durability: every insert is written to its log before it returns, which survives a crash of the process but not a power loss. "fsync each" syncs the log on every insert.
- **Concurrent reads.** One process appends rows for 6 seconds while a second process runs `SELECT count(*) FROM e WHERE event = 'view'` for 4 seconds. The row shows how many queries completed and their median time.

### Where the numbers need a second look

- **fsync on each insert: 253 per second.** This is the slowest insert number in the table. It is limited by the drive.
  - On macOS, Go's `File.Sync` issues `F_FULLFSYNC`, which waits for the drive's write cache. On this machine one `F_FULLFSYNC` after a 64-byte write takes 3.6 ms, a ceiling of 277 per second, so columnardb reaches 91% of it.
  - Plain `fsync(2)`, which macOS returns from before the drive cache is flushed, ran at 26,000 to 47,000 per second.
  - None of the other rows waits for the drive on every insert. SQLite with `synchronous = NORMAL` in WAL mode syncs at checkpoints, not commits. DuckDB's 6,187 and chDB's 1,009 per second are above the 277 per second that one `F_FULLFSYNC` per insert allows.
  - The comparable columnardb number is the 207,188 per second at its default durability.
- **Sub-millisecond rows.** DuckDB's Q1 (0.15 ms) is within 0.04 ms of its binding floor (0.114 ms), so on Q1 most of DuckDB's time is the Python call, not the count. On Q5 and Q9, DuckDB's times stay above columnardb's even after removing the floor:
  - Q5: 0.77 ms against 0.08 ms.
  - Q9: 0.31 ms against 0.03 ms.
- **Not measured.** chDB has no concurrent-read number, and DuckDB's concurrent-read cell is a failure rather than a time. DuckDB refuses to open a database file in a second process while another process has it open for writing.

---

## Project Status

This project is **early-stage and experimental**.

The API is unstable.
The on-disk format may change.
Do not use it for critical data.

The primary goals right now are:
- correctness
- clarity
- learnability

---

## Why This Exists

Most local tools either:
- embed a full SQL database they barely need, or
- store large structured data as JSON and suffer for it later

Columnar explores a middle ground:
a simple, opinionated data store that matches read-heavy workloads
without pretending to be a general database.

---

## License

MIT

See `LICENSE` for details.
