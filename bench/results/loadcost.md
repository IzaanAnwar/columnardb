Loads of 5,000,000 rows in 6 interleaved rounds, each from an empty store:

| load | best (s) | median (s) | CPU median (s) |
|---|---|---|---|
| columnardb | 1.007 | 1.093 | 6.10 |
| columnardb, syncs removed | 0.950 | 1.109 | 6.25 |
| duckdb, fsync_mode = STANDARD | 1.175 | 1.238 | 7.50 |
| duckdb, fsync_mode = FULL | 1.177 | 1.215 | 7.36 |

CPU profile of one import: 5.13 s sampled. Most samples by function:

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

Go runtime scheduling samples, by the stack that led to them:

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

columnardb ef0b471, go version go1.25.0 darwin/arm64; DuckDB 2.0.1; Python 3.13.7; arm64, Apple M4, macOS 27.2.1. Patches (SHA-256): nosync.patch 7f5d9dc37760, cpuprofile.patch bd90c79a1ea4.

Load average (1, 5, 15 min): 5.31 4.73 5.06 before, 12.26 6.47 5.68 after.
