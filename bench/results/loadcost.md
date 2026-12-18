Loads of 5,000,000 rows in 6 interleaved rounds, each from an empty store:

| load | best (s) | median (s) | CPU median (s) |
|---|---|---|---|
| columnardb | 1.007 | 1.093 | 6.10 |
| columnardb, syncs removed | 0.950 | 1.109 | 6.25 |
| duckdb, fsync_mode = STANDARD | 1.175 | 1.238 | 7.50 |
| duckdb, fsync_mode = FULL | 1.177 | 1.215 | 7.36 |

columnardb ef0b471, go version go1.25.0 darwin/arm64; DuckDB 2.0.1; Python 3.13.7; arm64, Apple M4, macOS 27.2.1. Patches (SHA-256): nosync.patch 7f5d9dc37760.

Load average (1, 5, 15 min): 5.31 4.73 5.06 before, 12.26 6.47 5.68 after.
