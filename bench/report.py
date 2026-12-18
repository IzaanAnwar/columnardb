"""Turns compare.py's results.json into the markdown tables in the README."""

import json
import sys

ENGINES = ["columnardb", "duckdb", "chdb", "sqlite"]


MARKS = {"match": "", "differs": " ≠", "unchecked": " ?"}


def ranked(q):
    return q and q.get("check") == "match" and "note" not in q


def query_cells(row):
    """Formats one query's cells and bolds the fastest among the results
    that match the reference and did the same work; a differing, failed,
    unchecked or differently computed result is marked and never bolded."""
    times = [q["best_ms"] for q in row if ranked(q)]
    best = min(times, default=None)
    cells = []
    for q in row:
        if not q:
            cells.append("n/a")
        elif q["check"] == "failed":
            cells.append("error")
        else:
            cell = f"{q['best_ms']:.2f}{MARKS[q['check']]}{' †' if 'note' in q else ''}"
            cells.append(f"**{cell}**" if ranked(q) and q["best_ms"] == best else cell)
    return cells


def main(path):
    r = json.load(open(path))
    engines = [e for e in ENGINES if e in r["engines"]]
    queries = [l.strip().split("|") for l in open(__file__.replace("report.py", "queries.txt")) if l.strip() and not l.startswith("#")]
    reps, load_reps = r["reps"], r["load_reps"]
    print(f"{r['rows']:,} rows. Warm query time in ms, best of {reps} runs after one warm-up (lower is better); ≠ marks a result that differs from DuckDB's, ? one that could not be checked, † a SQLite query on ts, which SQLite stores as ISO-8601 text (fixed-width UTC, so string order is time order) and compares as strings; only matching results on native types are ranked.\n")
    print("| query | " + " | ".join(engines) + " |")
    print("|---|" + "---|" * len(engines))
    for qid, what, _ in queries:
        cells = query_cells([r["engines"][e]["queries"].get(qid) for e in engines])
        print(f"| {qid} {what} | " + " | ".join(cells) + " |")
    print()
    print("| | " + " | ".join(engines) + " |")
    print("|---|" + "---|" * len(engines))
    for key, label in (
        ("load_best_s", f"load CSV, best of {load_reps} (s)"),
        ("load_median_s", f"load CSV, median of {load_reps} (s)"),
        ("load_cpu_median_s", f"load CPU time, median of {load_reps} (s)"),
    ):
        print(f"| {label} | " + " | ".join(f"{r['engines'][e][key]:.2f}" for e in engines) + " |")
    print("| what the load syncs | " + " | ".join(r["engines"][e]["load_durability"] for e in engines) + " |")
    sizes = []
    for e in engines:
        x = r["engines"][e]
        extra = f" (+{x['inactive_bytes'] / 2**20:.1f} inactive, excluded)" if x.get("inactive_bytes") else ""
        sizes.append(f"{x['bytes'] / 2**20:.1f}{extra}")
    print("| size on disk, allocated (MiB) | " + " | ".join(sizes) + " |")
    floors = []
    for e in engines:
        x = r["engines"][e]
        floors.append(f"{x['floor_best_ms']:.3f}" if "floor_best_ms" in x else "none: Go call")
    print("| binding floor: SELECT 1, best of 50 (ms) | " + " | ".join(floors) + " |")
    print("| open + first query (ms) | " + " | ".join(f"{r['engines'][e]['open_ms']:.1f}" for e in engines) + " |")
    print()
    print(
        "Every query time ends when the whole result is materialised in the host language: columnardb as Go values "
        "for every row in its bench binary (bench/cdbbench); DuckDB and SQLite as Python tuples from fetchall(); chDB "
        "as Python lists parsed from its JSONCompact output. The SELECT 1 row is a reference for each Python driver's "
        "cost on a query that does no work; it is part of, not subtracted from, that engine's times. Each load starts "
        "from an empty store, removed before its timer starts. SQLite's load is .import plus the two UPDATEs that turn "
        "empty amounts into NULL and booleans into integers, without VACUUM; chDB's includes OPTIMIZE TABLE FINAL. Sizes are allocated "
        "blocks of every file the engine needs to reopen the table: columnardb's directory, DuckDB's database file and "
        "WAL, SQLite's database file and WAL, and chDB's active parts of the table (system.parts, active = 1)."
    )
    env = r["environment"]
    print(
        f"\ncolumnardb {env['columnardb_revision']}, {env['go']}; Python {env['python']}; DuckDB {env['duckdb']}; "
        f"chDB {env['chdb']}; SQLite {env['sqlite_shell']} (sqlite3 shell, loads) and {env['sqlite_python']} "
        f"(Python sqlite3 module, queries and inserts); {env['machine']}."
    )
    before, after = r["loadavg_before"], r["loadavg_after"]
    print(f"\nLoad average (1, 5, 15 min): {before[0]:.2f} {before[1]:.2f} {before[2]:.2f} before, {after[0]:.2f} {after[1]:.2f} {after[2]:.2f} after.")

    insert_tables(r, engines)
    if "fsync_probe" in r:
        rates = "; ".join(f"{p['sync']}: {p['per_sec']:,.0f} per second ({p['ms_each']:.3f} ms each)" for p in r["fsync_probe"])
        print(f"\nbench/fsyncprobe, {r['fsync_probe'][0]['syncs']} rounds of a 64-byte append and a sync in the work directory, measured: {rates}.")
    if "concurrent" in r:
        concurrent_table(r, engines)


LEVEL_TITLES = {
    "process": "Survives a crash of the process, not a power loss (no sync per commit)",
    "fsync": "fsync(2) per commit (on macOS this does not force the drive's write cache)",
    "fullfsync": "F_FULLFSYNC per commit (survives a power loss on macOS)",
}


def insert_tables(r, engines):
    """One table per durability level: rates are compared only within a
    level, never across."""
    for level, title in LEVEL_TITLES.items():
        cells = [r["inserts"][level].get(e) for e in engines]
        best = max((c["per_s"] for c in cells if c and "per_s" in c), default=None)
        rates, rows, settings = [], [], []
        for c in cells:
            if not c:
                rates.append("not run"), rows.append(""), settings.append("")
            elif "na" in c:
                rates.append("n/a"), rows.append(""), settings.append(c["na"])
            else:
                rate = f"{c['per_s']:,.0f}"
                rates.append(f"**{rate}**" if c["per_s"] == best else rate)
                rows.append(f"{c['rows']:,}")
                settings.append(c["setting"])
        print(f"\nSingle-row inserts, each its own commit: {title}.\n")
        print("| | " + " | ".join(engines) + " |")
        print("|---|" + "---|" * len(engines))
        print("| inserts per second | " + " | ".join(rates) + " |")
        print("| inserts timed | " + " | ".join(rows) + " |")
        print("| setting | " + " | ".join(settings) + " |")


def concurrent_cell(c):
    if c is None:
        return "not run"
    if c.get("error"):
        return "fails: " + c["error"][:80].replace("|", "/")
    return f"{c['queries']:,} queries, median {c['median_ms']:.2f} ms, while {c['commits']:,} commits added {c['rows']:,} rows"


def concurrent_table(r, engines):
    print(f"\nA second process runs `{r['concurrent_sql']}` for {r['concurrent_secs']} s while the first commits rows, each commit as durable as the last row says.\n")
    print("| | " + " | ".join(engines) + " |")
    print("|---|" + "---|" * len(engines))
    for batch in r["concurrent_batches"]:
        label = "1 row per commit" if batch == 1 else f"{batch:,} rows per commit"
        print(f"| {label} | " + " | ".join(concurrent_cell(r["concurrent"].get(f"{e}/{batch}")) for e in engines) + " |")
    print("| writer's commit | " + " | ".join(r["concurrent_durability"][e] for e in engines) + " |")


if __name__ == "__main__":
    main(sys.argv[1])
