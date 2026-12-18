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

Every benchmark result below comes from the two recorded runs on one
tree, compared with DuckDB, chDB (embedded ClickHouse) and SQLite. The
hardware and the CSV's size are not in those records; each gives the
command it was read with.

The runs:

- `bench/run.sh`: queries, loads, sizes, inserts and concurrent reads.
  Recorded in `bench/results/compare.json`, rendered by `bench/report.py`
  as `bench/results/compare.md`.
- `bench/loadcost.sh`, run right after it: a load A/B with and without
  columnardb's syncs, and a CPU profile of one import. Recorded in
  `bench/results/loadcost.json` and `bench/results/loadcost.md`.

**What was measured.** A local merge of these branch heads, all on
GitHub, which both runs record as ef0b471. In a clone:

```sh
git checkout --detach 51a8569      # feat/engine
git merge 487b4e3                  # segment-validation
git merge 1e8fd85                  # decimal-floats
git merge b081ba3                  # fast-group-by
git merge 5657d6b                  # group-by-low-cardinality
git merge 5fdc031                  # parallel-import
git merge 629c3b0                  # import-allocations; recover_test.go
                                   # conflicts: keep both new tests
git merge 8f1ae3c                  # perf-benchmarks, the harness
```

**Machine.** Apple M4 with 4 performance and 6 efficiency cores
(`sysctl hw.perflevel0.physicalcpu hw.perflevel1.physicalcpu`) and 16 GiB
(`sysctl hw.memsize`: 17179869184). The runs record macOS 27.2.1. The machine was shared with other work. The 1-minute load
average was 2.48 before `bench/run.sh` and 5.31 after; 5.31 before
`bench/loadcost.sh` and 12.26 after.

**Versions.** Go 1.25.0, Python 3.13.7, DuckDB 2.0.1, chDB 4.5.1 (engine 26.11.1.1).
SQLite has two versions here: the `sqlite3` shell, 3.54.0, loads the CSV,
and Python's `sqlite3` module, which links SQLite 3.50.4, runs queries,
inserts and the concurrent writer. `bench/requirements.txt` pins the Python
packages.

**Dataset.** 5,000,000 generated web events (the runs record the row
count), a CSV of 325,440,545 bytes (`stat -f %z`) with nine columns, as
`bench/gen` writes them: `ts` (millisecond timestamps), `user_id` (200,000 distinct),
`country` (12 values, skewed), `event` (6 values, skewed), `device` (4),
`amount` (a float, set only on purchases), `latency_ms`, `is_bot` (2%
true) and `path` (5,000 distinct). The generator is deterministic:
`go run ./bench/gen 5000000 > events.csv` writes the same file.

**Reproduce.** From the tree above, run
`BENCH_ARGS="--reps 15" sh bench/run.sh 5000000 <workdir>`, then
`sh bench/loadcost.sh 5000000 <workdir>`. Both run on macOS only and
refuse any other system. The durability levels they compare are macOS's:
F_FULLFSYNC, which Go's `File.Sync` issues there, and fsync(2), which
there does not flush the drive's cache. They need Go, sqlite3 and
Python 3.12 or newer (the pinned NumPy 2.5.5 requires 3.12). They install
the pinned packages into a virtualenv in the work directory. These runs
used Python 3.13.7 on macOS 27.2.1.

### Queries

Warm query time in ms, best of 15 runs after one warm-up (lower is
better). Every result was compared in full with DuckDB's, and all match.
† marks a SQLite query on `ts`. SQLite stores `ts` as ISO-8601 text, so it
compares strings there. The strings are fixed-width UTC, so string order is
time order. Such results are shown but not ranked.

| query | columnardb | duckdb | chdb | sqlite |
|---|---|---|---|---|
| Q1 count all rows | **0.01** | 0.14 | 0.53 | 55.64 |
| Q2 two equality filters on low-cardinality strings | **0.60** | 2.64 | 15.12 | 193.99 |
| Q3 low-cardinality group by with avg | **2.18** | 5.15 | 20.76 | 1271.21 |
| Q4 filtered two-key group by, sum of a sparse float, top 5 | **1.10** | 6.10 | 29.38 | 298.94 |
| Q5 time range count | **0.04** | 0.69 | 2.86 | 229.09 † |
| Q6 top 3 by a float, filtered | **0.48** | 1.84 | 3.36 | 219.08 |
| Q7 substring search | **0.79** | 3.22 | 13.81 | 491.26 |
| Q8 high-cardinality group by (200k groups), top 3 | **10.80** | 39.06 | 25.35 | 1414.28 |
| Q9 global min/max | **0.03** | 0.43 | 10.46 | 398.42 † |
| Q10 point lookup | **0.44** | 1.87 | 6.58 | 161.49 † |
| Q11 numeric and bool filter | **0.47** | 2.42 | 4.28 | 187.52 |
| Q12 IN list, group by, sum | **2.96** | 11.69 | 34.05 | 1187.34 |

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

|  | columnardb | duckdb | chdb | sqlite |
|---|---|---|---|---|
| load CSV, best of 5 (s) | 0.62 | 0.77 | 1.42 | 11.52 |
| load CSV, median of 5 (s) | 0.74 | 0.96 | 1.93 | 12.07 |
| load CPU time, median of 5 (s) | 4.26 | 6.43 | 4.91 | 11.83 |
| what the load syncs | segments, manifest and directory synced with F_FULLFSYNC (Go File.Sync) | CHECKPOINT with fsync_mode = STANDARD (fsync(2)) | MergeTree defaults: fsync_after_insert = 0, fsync_part_directory = 0 | sqlite3 shell defaults: journal_mode = delete, synchronous = 2 (fsync(2) per commit), fullfsync = 0 |
| size on disk, allocated (MiB) | 82.6 | 92.3 | 118.0 (+118.5 in inactive parts, excluded) | 336.1 |
| open + first query, best of 5 (ms) | 3.4 | 16.0 | 30.0 | 1109.1 |
| reference: SELECT 1 through the same driver, best of 50 (ms) | not measured: no SELECT without FROM | 0.069 | 0.404 | 0.001 |

### Single-row inserts, by durability

Each insert is its own commit. Rates are compared only within a table,
because the tables give different guarantees.

No sync per commit: the insert survives a crash of the process, not a
power loss.

|  | columnardb | duckdb | chdb | sqlite |
|---|---|---|---|---|
| inserts per second | **305,156** | 4,942 | 491 | 110,633 |
| inserts timed | 100,000 | 100,000 | 2,000 | 100,000 |
| setting | DurabilityProcess | fsync_mode = NONE | MergeTree defaults (no fsync) | WAL, synchronous = NORMAL, fullfsync = OFF |

fsync(2) per commit. On macOS fsync(2) does not force the drive's write
cache.

|  | columnardb | duckdb | chdb | sqlite |
|---|---|---|---|---|
| inserts per second | n/a | 4,973 | 616 | **22,705** |
| inserts timed |  | 3,000 | 2,000 | 3,000 |
| setting | no fsync(2) mode: Go's File.Sync issues F_FULLFSYNC on macOS | fsync_mode = STANDARD | fsync_after_insert = 1, fsync_part_directory = 1 | WAL, synchronous = FULL, fullfsync = OFF |

F_FULLFSYNC per commit: the insert survives a power loss on macOS.

|  | columnardb | duckdb | chdb | sqlite |
|---|---|---|---|---|
| inserts per second | 266 | 235 | n/a | 255 |
| inserts timed | 3,000 | 3,000 |  | 3,000 |
| setting | DurabilitySync | fsync_mode = FULL | no setting selects F_FULLFSYNC; the settings that mention fsync are fsync_after_insert, fsync_metadata, fsync_part_directory, min_compressed_bytes_to_fsync_after_fetch, min_compressed_bytes_to_fsync_after_merge, min_rows_to_fsync_after_merge | WAL, synchronous = FULL, fullfsync = ON |

This table is not ranked. All three engines are bound by one F_FULLFSYNC
per commit, and within this run that primitive ranged from 246 per second
(the probe below) to 268 per second (SQLite's 1-row writer in the
unthrottled concurrent test, with the same settings as here).

`bench/fsyncprobe` times 500 rounds of a 64-byte append followed by a sync,
in the work directory. In this run it measured:

- Go `File.Sync` (F_FULLFSYNC on macOS): 246 per second, 4.072 ms each, for a serial append + F_FULLFSYNC.
- fsync(2): 43,541 per second, 0.023 ms each.

### Reads while another process writes

A second process runs `SELECT count(*) FROM e WHERE event = 'view'` for
4 s while the first commits rows to a copy of the same store. Every
writer appends the same nine-column rows.

Unthrottled mixed workload: each writer commits as fast as it can, so the
engines' writers add different numbers of rows while the reader runs.

|  | columnardb | duckdb | chdb | sqlite |
|---|---|---|---|---|
| 1 row per commit | 6,689 queries, median 0.55 ms, while 211 commits added 211 rows in the reader's 4.00 s | fails: IO Error: Could not set lock on file "<work>/concurrent/duckdb/duck.db": Conflicting lock is held by another process. | fails: Failed to create connection: Code: 36. DB::Exception: Error initializing EmbeddedServer: Code: 76. DB::Exception: Cannot lock file <work>/concurrent/chdb/chdb/s | 10 queries, median 429.04 ms, while 1,126 commits added 1,126 rows in the reader's 4.21 s |
| 1,000 rows per commit | 5,721 queries, median 0.64 ms, while 206 commits added 206,000 rows in the reader's 4.00 s | fails: IO Error: Could not set lock on file "<work>/concurrent/duckdb/duck.db": Conflicting lock is held by another process. | fails: Failed to create connection: Code: 36. DB::Exception: Error initializing EmbeddedServer: Code: 76. DB::Exception: Cannot lock file <work>/concurrent/chdb/chdb/s | 9 queries, median 462.85 ms, while 482 commits added 482,000 rows in the reader's 4.19 s |
| writer's commit | InsertBatch then Flush: a segment synced with F_FULLFSYNC, the only commit other processes see | fsync_mode = FULL (F_FULLFSYNC) | fsync_after_insert = 1, fsync_part_directory = 1 (no F_FULLFSYNC setting) | WAL, synchronous = FULL, fullfsync = ON (F_FULLFSYNC) |

Throttled: every writer is offered 20 commits per second, the same rows
per commit for every engine.

|  | columnardb | duckdb | chdb | sqlite |
|---|---|---|---|---|
| 1 row per commit | 3,926 queries, median 0.91 ms, while 80 commits added 80 rows in the reader's 4.00 s | fails: IO Error: Could not set lock on file "<work>/concurrent/duckdb/duck.db": Conflicting lock is held by another process. | fails: Failed to create connection: Code: 36. DB::Exception: Error initializing EmbeddedServer: Code: 76. DB::Exception: Cannot lock file <work>/concurrent/chdb/chdb/s | 10 queries, median 419.97 ms, while 84 commits added 84 rows in the reader's 4.15 s |
| 1,000 rows per commit | 3,792 queries, median 0.95 ms, while 80 commits added 80,000 rows in the reader's 4.00 s | fails: IO Error: Could not set lock on file "<work>/concurrent/duckdb/duck.db": Conflicting lock is held by another process. | fails: Failed to create connection: Code: 36. DB::Exception: Error initializing EmbeddedServer: Code: 76. DB::Exception: Cannot lock file <work>/concurrent/chdb/chdb/s | 11 queries, median 374.52 ms, while 86 commits added 86,000 rows in the reader's 4.28 s |

These runs used a throttled writer that could start one more commit
after its deadline; such a commit falls after the reader's window, so the
table does not count it. The harness no longer starts one.

The syncs of columnardb's 1-row commits, timed in a repeat of the
unthrottled 1-row run by a writer built with
`bench/patches/synctimes.patch`. The patch logs the start, duration and
error of every sync; the engine code in the tree is unchanged.

| step | syncs | syncs per commit, window ratio | median (ms) | mean (ms) | max (ms) | errors returned |
|---|---|---|---|---|---|---|
| segments directory | 195 | 1.01 | 3.662 | 3.674 | 10.280 | none |
| segment file | 194 | 1.00 | 3.649 | 3.645 | 10.140 | none |
| WAL directory | 194 | 1.00 | 3.671 | 3.600 | 9.745 | none |
| store directory (manifest rename) | 194 | 1.00 | 3.567 | 3.506 | 5.377 | none |
| manifest file | 194 | 1.00 | 3.530 | 3.504 | 8.724 | none |

These are window-based estimates, not per-commit measurements. Syncs
are counted by when they started and commits by when they completed, so
a commit's syncs can fall on either side of the window. In the repeat,
194 commits completed in the reader's 4.00 s window, one per 20.63 ms. The
syncs that started in it took 17.95 ms per completed commit: each step's
mean latency times its window ratio, summed.

### Load cost

`bench/loadcost.sh` times loads of the same CSV in 6 interleaved rounds:
columnardb as built, columnardb built with `bench/patches/nosync.patch`
(no segment, manifest or directory syncs; it also skips opening and
closing the directory to sync it), and DuckDB at both fsync
modes. DuckDB is timed inside the harness process, as in the main run.

| load | best (s) | median (s) | CPU median (s) |
|---|---|---|---|
| columnardb | 1.007 | 1.093 | 6.10 |
| columnardb, syncs removed | 0.950 | 1.109 | 6.25 |
| duckdb, fsync_mode = STANDARD | 1.175 | 1.238 | 7.50 |
| duckdb, fsync_mode = FULL | 1.177 | 1.215 | 7.36 |

It then profiles one import with a build from
`bench/patches/cpuprofile.patch`, which writes a Go CPU profile. The
profile sampled 5.13 s. The functions with the most samples:

| function | s |
|---|---|
| `main.(*csvParser).fieldEnd` | 0.34 |
| `runtime.usleep` | 0.33 |
| `runtime.pthread_cond_wait` | 0.29 |
| `github.com/IzaanAnwar/columnardb/internal/format.localCodes` | 0.27 |
| `runtime.findObject` | 0.25 |
| `runtime.pthread_cond_signal` | 0.21 |
| `main.(*csvParser).unquoted` | 0.21 |
| `runtime.madvise` | 0.20 |
| `runtime.memmove` | 0.19 |
| `syscall.syscall` | 0.18 |
| `main.(*columnGuess).observe` | 0.17 |
| `github.com/IzaanAnwar/columnardb.(*ColumnBuilder).String` | 0.14 |
| `main.(*csvIter).next` | 0.13 |
| `main.parseSmallInt` | 0.11 |
| `main.appendCell` | 0.11 |

Go runtime scheduling functions, by the stack that led to them:

| function | s | stack | s |
|---|---|---|---|
| `runtime.pthread_cond_wait` | 0.29 | `runtime.semasleep < runtime.notesleep < runtime.mPark < runtime.stopm < runtime.findRunnable < runtime.schedule` | 0.27 |
|  |  | `runtime.semasleep < runtime.notesleep < runtime.mPark < runtime.stopm < runtime.gcstopm < runtime.findRunnable` | 0.01 |
|  |  | `runtime.semasleep < runtime.lock2 < runtime.lockWithRank < runtime.lock < runtime.goschedImpl < runtime.gopreempt_m` | 0.01 |
| `runtime.pthread_cond_signal` | 0.21 | `runtime.semawakeup < runtime.notewakeup < runtime.startm < runtime.wakep < runtime.ready < runtime.closechan.goready.func1` | 0.10 |
|  |  | `runtime.semawakeup < runtime.notewakeup < runtime.startm < runtime.wakep < runtime.ready < runtime.send.goready.func1` | 0.09 |
|  |  | `runtime.semawakeup < runtime.notewakeup < runtime.startm < runtime.wakep < runtime.goschedImpl < runtime.gopreempt_m` | 0.01 |
|  |  | `runtime.semawakeup < runtime.notewakeup < runtime.startm < runtime.wakep < runtime.newproc.func1 < runtime.systemstack` | 0.01 |
| `runtime.usleep` | 0.33 | `runtime.osyield < runtime.lock2 < runtime.lockWithRank < runtime.lock < runtime.goschedImpl < runtime.gopreempt_m` | 0.16 |
|  |  | `runtime.runqgrab < runtime.runqsteal < runtime.stealWork < runtime.findRunnable < runtime.schedule < runtime.park_m` | 0.13 |
|  |  | `runtime.osyield < runtime.lock2 < runtime.lockWithRank < runtime.lock < runtime.(*mheap).allocSpan < runtime.(*mheap).alloc.func1` | 0.04 |

- **Syncs.** In `bench/loadcost.sh`'s 6 rounds, columnardb's load took 1.007 to 1.210 s with its syncs and 0.950 to 1.227 s without them. The medians were 1.093 and 1.109 s. In this run the syncs made no difference larger than the spread between rounds. The machine was busy during it: the 1-minute load average rose from 5.31 to 12.26. DuckDB took 1.175 to 1.311 s at `fsync_mode = STANDARD` and 1.177 to 1.326 s at `FULL`.
- **CPU.** Of the profile's 5.13 s of samples, 0.83 s are Go runtime scheduling activity in three functions:
  - `pthread_cond_wait`, 0.29 s: 0.27 s of it is idle threads parking (`stopm` from `findRunnable`).
  - `pthread_cond_signal`, 0.21 s: 0.21 s of it is `wakep` starting an idle thread. Of that, 0.10 s follows a channel close and 0.09 s a channel send that made a goroutine runnable.
  - `usleep`, 0.33 s: 0.16 s yielding while waiting for a runtime lock in the preemption path (`gopreempt_m`), 0.13 s in work stealing (`runqsteal`), and the rest waiting for other runtime locks.
- No comparative profile of the other engines was taken, so these numbers do not explain any difference in CPU time between them.

### Method

- **Queries.**
  - Every query time ends when the whole result is materialised in the host language:
    - columnardb as Go values for every row, in its bench binary (`bench/cdbbench`);
    - DuckDB and SQLite as Python tuples from `fetchall()`;
    - chDB as its `JSONCompact` output, parsed and converted to a list of Python tuples; that conversion is inside chDB's timing.
  - Each store is opened read-only: columnardb `ReadOnly()`, DuckDB `read_only=True`, chDB `mode=ro` and SQLite `mode=ro`.
  - Each result is compared in full with DuckDB's. Row counts must match. Integers must match exactly, floats to a relative 1e-9, and NULL matches only NULL.
- **The `SELECT 1` row** is a reference measurement of each Python driver on a query that does no work. It is part of, not subtracted from, that engine's times.
- **Load.**
  - Each engine uses its own loader:
    - columnardb: `columnar import`, inferring the schema;
    - DuckDB: `read_csv`, then `CHECKPOINT`;
    - chDB: `INSERT ... SELECT` from `file()` into MergeTree, then `OPTIMIZE TABLE ... FINAL`;
    - SQLite: `.import`, then two `UPDATE`s that turn empty amounts into NULL and booleans into integers.
  - SQLite runs no `VACUUM`.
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
  - A row counts the writer's commits that landed inside the reader's window, and gives that window's measured length.
  - A throttled writer starts commit c no earlier than c / rate seconds after its first. A commit that runs late is followed at once by the next, never skipped.
  - A writer that exits with an error, never becomes ready or commits nothing in the window makes the cell a failure.
- **Recorded paths** under the work directory are written as `<work>`.

### Where columnardb is not ahead, and why

- **fsync(2) per commit:** columnardb has no such mode. Go's `File.Sync`, which it uses for every sync, is F_FULLFSYNC on macOS.
- **Commits while another process reads, unthrottled.**
  - columnardb committed 211 times in its reader's 4.00 s window with 1 row per commit, and 206 times with 1,000. SQLite committed 1,126 and 482 times, in windows of 4.21 and 4.19 s.
  - A columnardb commit that another process can see is a flush. In the sync-timing repeat above, 5 steps each issued about one sync per completed commit, and no logged sync returned an error. That does not show which sync call ran: on macOS, Go's `File.Sync` retries with fsync(2) when F_FULLFSYNC fails with ENOTSUP, and a successful retry returns no error, so a logged nil cannot tell the two apart.
  - By the window-based estimate, the syncs account for 17.95 ms of the 20.63 ms between completed commits. The repeat completed 48.5 commits per second, and the run without the patch 52.7.
  - Meanwhile its reader ran 6,689 queries at a 0.55 ms median, against SQLite's 10 at 429 ms. DuckDB and chDB refuse the second process while the writer holds the store.
  - At the throttled 20 commits per second, columnardb's reader median was 0.91 ms with 1 row per commit and 0.95 ms with 1,000. SQLite's was 420 ms and 375 ms.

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
