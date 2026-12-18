5,000,000 rows. Warm query time in ms, best of 15 runs after one warm-up (lower is better). ≠ marks a result that differs from DuckDB's and ? one that could not be checked. † marks a SQLite query on ts, which SQLite stores as ISO-8601 text (fixed-width UTC, so string order is time order) and compares as strings. Only results that match DuckDB's on native types are ranked.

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

|  | columnardb | duckdb | chdb | sqlite |
|---|---|---|---|---|
| load CSV, best of 5 (s) | 0.62 | 0.77 | 1.42 | 11.52 |
| load CSV, median of 5 (s) | 0.74 | 0.96 | 1.93 | 12.07 |
| load CPU time, median of 5 (s) | 4.26 | 6.43 | 4.91 | 11.83 |
| what the load syncs | segments, manifest and directory synced with F_FULLFSYNC (Go File.Sync) | CHECKPOINT with fsync_mode = STANDARD (fsync(2)) | MergeTree defaults: fsync_after_insert = 0, fsync_part_directory = 0 | sqlite3 shell defaults: journal_mode = delete, synchronous = 2 (fsync(2) per commit), fullfsync = 0 |
| size on disk, allocated (MiB) | 82.6 | 92.3 | 118.0 (+118.5 in inactive parts, excluded) | 336.1 |
| open + first query, best of 5 (ms) | 3.4 | 16.0 | 30.0 | 1109.1 |
| reference: SELECT 1 through the same driver, best of 50 (ms) | not measured: no SELECT without FROM | 0.069 | 0.404 | 0.001 |

Single-row inserts, each its own commit. Survives a crash of the process, not a power loss (no sync per commit).

|  | columnardb | duckdb | chdb | sqlite |
|---|---|---|---|---|
| inserts per second | **305,156** | 4,942 | 491 | 110,633 |
| inserts timed | 100,000 | 100,000 | 2,000 | 100,000 |
| setting | DurabilityProcess | fsync_mode = NONE | MergeTree defaults (no fsync) | WAL, synchronous = NORMAL, fullfsync = OFF |

Single-row inserts, each its own commit. fsync(2) per commit (on macOS this does not force the drive's write cache).

|  | columnardb | duckdb | chdb | sqlite |
|---|---|---|---|---|
| inserts per second | n/a | 4,973 | 616 | **22,705** |
| inserts timed |  | 3,000 | 2,000 | 3,000 |
| setting | no fsync(2) mode: Go's File.Sync issues F_FULLFSYNC on macOS | fsync_mode = STANDARD | fsync_after_insert = 1, fsync_part_directory = 1 | WAL, synchronous = FULL, fullfsync = OFF |

Single-row inserts, each its own commit. F_FULLFSYNC per commit (survives a power loss on macOS). Not ranked: each commit waits on one F_FULLFSYNC.

|  | columnardb | duckdb | chdb | sqlite |
|---|---|---|---|---|
| inserts per second | 266 | 235 | n/a | 255 |
| inserts timed | 3,000 | 3,000 |  | 3,000 |
| setting | DurabilitySync | fsync_mode = FULL | no setting selects F_FULLFSYNC; the settings that mention fsync are fsync_after_insert, fsync_metadata, fsync_part_directory, min_compressed_bytes_to_fsync_after_fetch, min_compressed_bytes_to_fsync_after_merge, min_rows_to_fsync_after_merge | WAL, synchronous = FULL, fullfsync = ON |

bench/fsyncprobe (500 rounds of a 64-byte append and a sync, in the work directory) measured: Go File.Sync (F_FULLFSYNC on macOS) 246 per second (4.072 ms each); fsync(2) 43,541 per second (0.023 ms each).

A second process runs `SELECT count(*) FROM e WHERE event = 'view'` for 4 s while the first commits rows to the same store, each commit as durable as the last row says. Unthrottled mixed workload: each writer commits as fast as it can, so the engines' writers add different numbers of rows.

|  | columnardb | duckdb | chdb | sqlite |
|---|---|---|---|---|
| 1 row per commit | 6,689 queries, median 0.55 ms, while 211 commits added 211 rows in the reader's 4.00 s | fails: IO Error: Could not set lock on file "<work>/…/duck.db": Conflicting lock is held by another process. | fails: Failed to create connection: Code: 36. DB::Exception: Error initializing EmbeddedServer: Code: 76. DB::Exception: Cannot lock file <work>/…/status. Another server instance in same directory is already running. (CANNOT_OPEN_FILE) | 10 queries, median 429.04 ms, while 1,126 commits added 1,126 rows in the reader's 4.21 s |
| 1,000 rows per commit | 5,721 queries, median 0.64 ms, while 206 commits added 206,000 rows in the reader's 4.00 s | fails: IO Error: Could not set lock on file "<work>/…/duck.db": Conflicting lock is held by another process. | fails: Failed to create connection: Code: 36. DB::Exception: Error initializing EmbeddedServer: Code: 76. DB::Exception: Cannot lock file <work>/…/status. Another server instance in same directory is already running. (CANNOT_OPEN_FILE) | 9 queries, median 462.85 ms, while 482 commits added 482,000 rows in the reader's 4.19 s |
| writer's commit | InsertBatch then Flush: a segment synced with F_FULLFSYNC, the only commit other processes see | fsync_mode = FULL (F_FULLFSYNC) | fsync_after_insert = 1, fsync_part_directory = 1 (no F_FULLFSYNC setting) | WAL, synchronous = FULL, fullfsync = ON (F_FULLFSYNC) |

Throttled: the same test with every writer offered 20 commits per second, the same rows per commit for every engine.

|  | columnardb | duckdb | chdb | sqlite |
|---|---|---|---|---|
| 1 row per commit | 3,926 queries, median 0.91 ms, while 80 commits added 80 rows in the reader's 4.00 s | fails: IO Error: Could not set lock on file "<work>/…/duck.db": Conflicting lock is held by another process. | fails: Failed to create connection: Code: 36. DB::Exception: Error initializing EmbeddedServer: Code: 76. DB::Exception: Cannot lock file <work>/…/status. Another server instance in same directory is already running. (CANNOT_OPEN_FILE) | 10 queries, median 419.97 ms, while 84 commits added 84 rows in the reader's 4.15 s |
| 1,000 rows per commit | 3,792 queries, median 0.95 ms, while 80 commits added 80,000 rows in the reader's 4.00 s | fails: IO Error: Could not set lock on file "<work>/…/duck.db": Conflicting lock is held by another process. | fails: Failed to create connection: Code: 36. DB::Exception: Error initializing EmbeddedServer: Code: 76. DB::Exception: Cannot lock file <work>/…/status. Another server instance in same directory is already running. (CANNOT_OPEN_FILE) | 11 queries, median 374.52 ms, while 86 commits added 86,000 rows in the reader's 4.28 s |

Every sync that started in the reader's window while columnardb committed 1 row at a time, timed by a writer built with bench/patches/synctimes.patch:

| step | syncs | syncs per commit, window ratio | median (ms) | mean (ms) | max (ms) | errors returned |
|---|---|---|---|---|---|---|
| segments directory | 195 | 1.01 | 3.662 | 3.674 | 10.280 | none |
| segment file | 194 | 1.00 | 3.649 | 3.645 | 10.140 | none |
| WAL directory | 194 | 1.00 | 3.671 | 3.600 | 9.745 | none |
| store directory (manifest rename) | 194 | 1.00 | 3.567 | 3.506 | 5.377 | none |
| manifest file | 194 | 1.00 | 3.530 | 3.504 | 8.724 | none |

Window-based estimates, not per-commit measurements: syncs are counted by when they started and commits by when they completed. 194 commits completed in the reader's 4.00 s, one per 20.63 ms. The syncs that started in it took 17.95 ms per completed commit (mean latency times the window ratio, summed over steps). The reader ran 4,134 queries at a median 0.89 ms.

Every query time ends when the whole result is materialised in the host language: columnardb as Go values for every row in its bench binary (bench/cdbbench); DuckDB and SQLite as Python tuples from fetchall(); chDB as its JSONCompact output parsed and converted to a list of Python tuples, a conversion inside chDB's timing. The SELECT 1 row is a reference measurement of each Python driver on a query that does no work; it is part of, not subtracted from, that engine's times.

Loads run in 5 rounds; round i starts with the i-th engine of columnardb, duckdb, chdb, sqlite (wrapping around) and continues in that order. Each load starts from an empty store, removed before its timer starts. SQLite's load is .import plus the two UPDATEs that turn empty amounts into NULL and booleans into integers, without VACUUM; chDB's includes OPTIMIZE TABLE FINAL. Sizes are allocated blocks of every file the engine needs to reopen the table: every file in columnardb's directory; DuckDB's and SQLite's database files with their WALs; chDB's table metadata file, the files in the table's data directory and its active parts (system.parts, active = 1), with inactive parts left by the merge reported apart and excluded. Open + first query starts a new process that opens the store and runs Q3; the OS file cache is warm from the earlier queries.

columnardb ef0b471, go version go1.25.0 darwin/arm64; Python 3.13.7; DuckDB 2.0.1; chDB 4.5.1 (engine 26.11.1.1); SQLite 3.54.0 (sqlite3 shell, loads) and 3.50.4 (Python sqlite3 module, queries and inserts); arm64, Apple M4, macOS 27.2.1.

Load average (1, 5, 15 min): 2.48 4.33 5.24 before, 5.31 4.73 5.06 after.
