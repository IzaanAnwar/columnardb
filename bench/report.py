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
    ins = []
    for e in engines:
        x = r["engines"][e]
        if e == "columnardb":
            ins.append(f"{x['inserts_process_per_s']:,.0f} (fsync each: {x['inserts_sync_per_s']:,.0f})")
        else:
            ins.append(f"{x['inserts_per_s']:,.0f}")
    print("| single-row inserts per second | " + " | ".join(ins) + " |")
    if "concurrent" in r:
        cells = []
        for e in engines:
            c = r["concurrent"].get(e)
            if c is None:
                cells.append("n/a")
            elif c.get("error"):
                cells.append("fails: " + c["error"][:60])
            else:
                cells.append(f"{c['queries']} queries, median {c['median_ms']:.2f} ms")
        print("| another process reads during writes | " + " | ".join(cells) + " |")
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
    before, after = r["loadavg_before"], r["loadavg_after"]
    print(f"\nLoad average (1, 5, 15 min): {before[0]:.2f} {before[1]:.2f} {before[2]:.2f} before, {after[0]:.2f} {after[1]:.2f} {after[2]:.2f} after.")


if __name__ == "__main__":
    main(sys.argv[1])
