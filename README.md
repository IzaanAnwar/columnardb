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

Every number below comes from one run of `bench/run.sh`, compared with
DuckDB, chDB (embedded ClickHouse) and SQLite.

**What was measured.** A local merge of these branch heads, all on
GitHub, which the run records as acfe732. In a clone:

```sh
git checkout --detach 51a8569      # feat/engine
git merge 487b4e3                  # segment-validation
git merge 1e8fd85                  # decimal-floats
git merge b081ba3                  # fast-group-by
git merge 5657d6b                  # group-by-low-cardinality
git merge 5fdc031                  # parallel-import
git merge 629c3b0                  # import-allocations; recover_test.go
                                   # conflicts: keep both new tests
git merge 82acd81                  # perf-benchmarks, the harness
```

**Machine.** Apple M4 (4 performance and 6 efficiency cores), 16 GB,
macOS 27.2.1. The machine was shared with other work: the 1-minute load
average was 2.23 before the run and 2.69 after.

**Versions.** Go 1.25.0, Python 3.13.7, DuckDB 2.0.1, chDB 4.5.1 (engine
26.11.1.1). SQLite has two versions here: the `sqlite3` shell, 3.54.0,
loads the CSV, and Python's `sqlite3` module, which links SQLite 3.50.4,
runs queries, inserts and the concurrent writer. `bench/requirements.txt`
pins the Python packages.

**Dataset.** 5,000,000 generated web events, a 325 MB CSV with nine
columns: `ts` (millisecond timestamps), `user_id` (200,000 distinct),
`country` (12 values, skewed), `event` (6 values, skewed), `device` (4),
`amount` (a float, set only on purchases), `latency_ms`, `is_bot` (2%
true) and `path` (5,000 distinct). The generator is deterministic:
`go run ./bench/gen 5000000 > events.csv` writes the same file.

**Reproduce.** `BENCH_ARGS="--reps 15" sh bench/run.sh 5000000 <workdir>`
from the tree above. It needs Go, sqlite3 and Python 3.12 or newer (the
pinned NumPy 2.5.5 requires 3.12), and installs the pinned packages into a
virtualenv in the work directory. The run used Python 3.13.7 on macOS
27.2.1.

### Queries

Warm query time in ms, best of 15 runs after one warm-up (lower is
better). Every result was compared in full with DuckDB's, and all match.
† marks a SQLite query on `ts`. SQLite stores `ts` as ISO-8601 text, so it
compares strings there. The strings are fixed-width UTC, so string order is
time order. Such results are shown but not ranked.

| query | columnardb | duckdb | chdb | sqlite |
|---|---|---|---|---|
| Q1 count all rows | **0.03** | 0.07 | 0.26 | 43.02 |
| Q2 two equality filters on low-cardinality strings | **0.80** | 1.61 | 8.02 | 178.16 |
| Q3 low-cardinality group by with avg | **1.81** | 2.87 | 10.74 | 1080.76 |
| Q4 filtered two-key group by, sum of a sparse float, top 5 | **0.77** | 3.25 | 13.29 | 271.86 |
| Q5 time range count | **0.03** | 0.36 | 1.34 | 161.98 † |
| Q6 top 3 by a float, filtered | **0.37** | 0.99 | 1.34 | 142.23 |
| Q7 substring search | **0.57** | 1.82 | 6.53 | 287.61 |
| Q8 high-cardinality group by (200k groups), top 3 | **7.33** | 19.68 | 12.99 | 1106.16 |
| Q9 global min/max | **0.02** | 0.15 | 4.89 | 327.63 † |
| Q10 point lookup | **0.34** | 0.93 | 2.57 | 132.43 † |
| Q11 numeric and bool filter | **0.34** | 1.06 | 2.11 | 160.34 |
| Q12 IN list, group by, sum | **1.90** | 5.54 | 18.03 | 921.28 |

<details>
<summary>The queries (the same SQL runs on every engine)</summary>

| id | SQL |
|---|---|
| Q1 | `SELECT count(*) FROM e` |
| Q2 | `SELECT count(*) FROM e WHERE country = 'DE' AND event = 'purchase'` |
| Q3 | `SELECT event, count(*), avg(latency_ms) FROM e GROUP BY event ORDER BY event` |
| Q4 | `SELECT country, device, sum(amount) AS revenue FROM e WHERE event = 'purchase' GROUP BY country, device ORDER BY revenue DESC, country, device LIMIT 5` |
| Q5 | `SELECT count(*) FROM e WHERE ts BETWEEN '2026-01-01T02:00:00.000Z' AND '2026-01-01T03:00:00.000Z'` |
| Q6 | `SELECT user_id, amount FROM e WHERE amount > 499 ORDER BY amount DESC, user_id LIMIT 3` |
| Q7 | `SELECT count(*) FROM e WHERE path LIKE '%/p/42%'` |
| Q8 | `SELECT user_id, count(*) AS n FROM e GROUP BY user_id ORDER BY n DESC, user_id LIMIT 3` |
| Q9 | `SELECT min(ts), max(ts), max(latency_ms) FROM e` |
| Q10 | `SELECT ts, country, event, latency_ms FROM e WHERE user_id = 4242 ORDER BY ts LIMIT 100` |
| Q11 | `SELECT count(*) FROM e WHERE latency_ms > 500 AND is_bot = true` |
| Q12 | `SELECT device, count(*), sum(latency_ms) FROM e WHERE country IN ('US', 'IN') GROUP BY device ORDER BY device` |

</details>

### Load and store

| | columnardb | duckdb | chdb | sqlite |
|---|---|---|---|---|
| load CSV, best of 5 (s) | 0.52 | 0.52 | 1.15 | 10.78 |
| load CSV, median of 5 (s) | 0.54 | 0.53 | 1.22 | 10.83 |
| load CPU time, median of 5 (s) | 3.20 | 4.03 | 3.12 | 10.65 |
| what the load syncs | segments, manifest and directory, with F_FULLFSYNC (Go `File.Sync`) | `CHECKPOINT` with `fsync_mode = STANDARD` (fsync(2)) | MergeTree defaults: `fsync_after_insert = 0`, `fsync_part_directory = 0` | sqlite3 shell defaults: `journal_mode = delete`, `synchronous = 2` (fsync(2) per commit), `fullfsync = 0` |
| size on disk, allocated (MiB) | 82.6 | 91.8 | 118.0 (+118.5 in inactive parts, excluded) | 336.1 |
| open + first query, best of 5 (ms) | 3.2 | 15.6 | 26.8 | 1089.1 |
| reference: `SELECT 1` through the same driver, best of 50 (ms) | not measured: no `SELECT` without `FROM` | 0.044 | 0.200 | 0.000 |

### Single-row inserts, by durability

Each insert is its own commit. Rates are compared only within a table,
because the tables give different guarantees.

No sync per commit: the insert survives a crash of the process, not a
power loss.

| | columnardb | duckdb | chdb | sqlite |
|---|---|---|---|---|
| inserts per second | **447,525** | 8,267 | 834 | 142,608 |
| inserts timed | 100,000 | 100,000 | 2,000 | 100,000 |
| setting | `DurabilityProcess` | `fsync_mode = NONE` | MergeTree defaults (no fsync) | WAL, `synchronous = NORMAL`, `fullfsync = OFF` |

fsync(2) per commit. On macOS fsync(2) does not force the drive's write
cache.

| | columnardb | duckdb | chdb | sqlite |
|---|---|---|---|---|
| inserts per second | n/a | 7,085 | 1,035 | **34,534** |
| inserts timed | | 3,000 | 2,000 | 3,000 |
| setting | no fsync(2) mode: Go's `File.Sync` issues F_FULLFSYNC on macOS | `fsync_mode = STANDARD` | `fsync_after_insert = 1`, `fsync_part_directory = 1` | WAL, `synchronous = FULL`, `fullfsync = OFF` |

F_FULLFSYNC per commit: the insert survives a power loss on macOS.

| | columnardb | duckdb | chdb | sqlite |
|---|---|---|---|---|
| inserts per second | **260** | 230 | n/a | 253 |
| inserts timed | 3,000 | 3,000 | | 3,000 |
| setting | `DurabilitySync` | `fsync_mode = FULL` | no setting selects F_FULLFSYNC; the settings that mention fsync are fsync_after_insert, fsync_metadata, fsync_part_directory, min_compressed_bytes_to_fsync_after_fetch, min_compressed_bytes_to_fsync_after_merge, min_rows_to_fsync_after_merge | WAL, `synchronous = FULL`, `fullfsync = ON` |

`bench/fsyncprobe` times 500 rounds of a 64-byte append followed by a sync,
in the work directory. In this run it measured:

- Go `File.Sync` (F_FULLFSYNC on macOS): 263 per second, 3.809 ms each.
- fsync(2): 24,423 per second, 0.041 ms each.

### Reads while another process writes

A second process runs `SELECT count(*) FROM e WHERE event = 'view'` for
4 s while the first commits rows to a copy of the same store. Every
writer appends the same nine-column rows.

| | columnardb | duckdb | chdb | sqlite |
|---|---|---|---|---|
| 1 row per commit | 9,596 queries, median 0.38 ms, while 216 commits added 216 rows | fails: `IO Error: Could not set lock on file …/duck.db: Conflicting lock is held` | fails: `Code: 76. Cannot lock file …` | 21 queries, median 199.10 ms, while 1,443 commits added 1,443 rows |
| 1,000 rows per commit | 9,373 queries, median 0.39 ms, while 210 commits added 210,000 rows | fails: as above | fails: as above | 19 queries, median 212.49 ms, while 935 commits added 935,000 rows |
| writer's commit | `InsertBatch` then `Flush`: a segment synced with F_FULLFSYNC, the only commit another process sees | `fsync_mode = FULL` (F_FULLFSYNC) | `fsync_after_insert = 1`, `fsync_part_directory = 1` (no F_FULLFSYNC setting) | WAL, `synchronous = FULL`, `fullfsync = ON` (F_FULLFSYNC) |

### Method

- **Queries.**
  - Every query time ends when the whole result is materialised in the host language:
    - columnardb as Go values for every row, in its bench binary (`bench/cdbbench`);
    - DuckDB and SQLite as Python tuples from `fetchall()`;
    - chDB as its `JSONCompact` output, parsed and converted to a list of Python tuples; that conversion is inside chDB's timing. For a Q3-sized result, that path measured as fast as its Arrow and DataFrame outputs.
  - Each store is opened read-only: columnardb `ReadOnly()`, DuckDB `read_only=True`, chDB `mode=ro` and SQLite `mode=ro`.
  - Each result is compared in full with DuckDB's. Row counts must match. Integers must match exactly, floats to a relative 1e-9, and NULL matches only NULL.
- **The `SELECT 1` row** is a reference measurement of each Python driver on a query that does no work. It is part of, not subtracted from, that engine's times.
- **Load.**
  - Each engine uses its own loader:
    - columnardb: `columnar import`, inferring the schema;
    - DuckDB: `read_csv`, then `CHECKPOINT`;
    - chDB: `INSERT ... SELECT` from `file()` into MergeTree, then `OPTIMIZE TABLE ... FINAL`;
    - SQLite: `.import`, then two `UPDATE`s that turn empty amounts into NULL and booleans into integers.
  - SQLite runs no `VACUUM`. On this file it added 1.3 s (11.6 s to 13.0 s) and shrank the file from 336 to 310 MiB.
  - Loads run in 5 rounds. Round i starts with the i-th engine of columnardb, duckdb, chdb, sqlite, wrapping around, and continues in that order.
  - Each load starts from an empty store, removed before its timer starts.
  - Load CPU time is the user and system time of the loading process.
- **Sizes** are allocated blocks of every file the engine needs to reopen the table: every file in columnardb's directory; DuckDB's and SQLite's database files with their WALs; chDB's table metadata file (`metadata/default/e.sql`), the files in the table's data directory (`format_version.txt`) and its active parts (`system.parts`, `active = 1`). Inactive parts left by the merge are reported apart and excluded.
- **Open + first query** starts a new process that opens the store and runs Q3, best of 5. The OS file cache is warm from the earlier queries.
- **Inserts.**
  - Rows per engine: 100,000 without a sync, 3,000 with one; chDB is capped at 2,000.
  - Each engine inserts the same values: DuckDB binds a native timestamp, SQLite an integer of milliseconds, and chDB takes them as SQL literals.
- **Reads during writes.**
  - Each writer prints `ready` once it can commit, and the reader starts only then.
  - The row counts the writer's commits that landed inside the reader's window.
  - A writer that exits with an error, never becomes ready or commits nothing in the window makes the cell a failure.

### Where columnardb is not ahead, and why

- **Load wall time: even with DuckDB, but at a stronger guarantee.**
  - The two are within run-to-run spread: best 0.516 s against DuckDB's 0.521 s, median 0.541 s against 0.534 s.
  - columnardb's load waits for the drive with F_FULLFSYNC. DuckDB's syncs with fsync(2), which does not.
  - A separate interleaved run of six rounds, with DuckDB timed inside its process as here, measured:

    | load | best (s) | median (s) |
    |---|---|---|
    | columnardb, with its F_FULLFSYNCs | 0.506 | 0.508 |
    | columnardb, a build with the syncs removed | 0.404 | 0.421 |
    | DuckDB, `fsync_mode = STANDARD` | 0.508 | 0.533 |
    | DuckDB, `fsync_mode = FULL` | 0.555 | 0.586 |

  - So about 0.1 s of columnardb's load is waiting for the drive. At the same guarantee, DuckDB's load is 0.05 to 0.08 s slower.
- **Load CPU time: chDB uses 3.12 s, columnardb 3.20 s.** chDB takes 1.15 s of wall time, against columnardb's 0.52 s. A CPU profile of one columnardb import sampled 2.75 s. Where it went:
  - 1.02 s in the three runtime functions that park, wake and spin threads between chunk hand-offs: `pthread_cond_wait` 0.37 s, `pthread_cond_signal` 0.34 s and `usleep` 0.31 s;
  - 0.56 s parsing rows into batches;
  - 0.28 s inferring types;
  - 0.25 s building string dictionaries;
  - 0.16 s in garbage collection.
- **Commits while another process reads.**
  - In the same 4 s window, columnardb committed 216 and 210 times; SQLite committed 1,443 and 935 times.
  - A columnardb commit that another process can see is a flush, which issues five F_FULLFSYNCs: the segment file, its directory, the directory of the next WAL file, the manifest and the manifest's directory.
  - At the probe's 3.8 ms per F_FULLFSYNC, that is 19 ms per commit, a ceiling near 53 per second; columnardb measured 54.
  - Meanwhile its reader ran 9,596 queries at a 0.38 ms median, against SQLite's 21 at 199 ms. DuckDB and chDB refuse the second process while the writer holds the store.
- **fsync(2) per commit:** columnardb has no such mode. Go's `File.Sync`, which it uses for every sync, is F_FULLFSYNC on macOS.
- **F_FULLFSYNC per commit:** columnardb 260, SQLite 253 and DuckDB 230 per second. In the same run, this probe measured 263 per second for a serial append + F_FULLFSYNC.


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
