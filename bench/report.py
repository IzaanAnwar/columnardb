"""Turns compare.py's results.json into the markdown tables in the README."""

import json
import sys

ENGINES = ["columnardb", "duckdb", "chdb", "sqlite"]


MARKS = {"match": "", "differs": " ≠", "unchecked": " ?"}


def query_cells(row):
    """Formats one query's cells and bolds the fastest among the results
    that match the reference; a differing, failed or unchecked result is
    marked and never bolded."""
    times = [q["best_ms"] for q in row if q and q.get("check") == "match"]
    best = min(times, default=None)
    cells = []
    for q in row:
        if not q:
            cells.append("n/a")
        elif q["check"] == "failed":
            cells.append("error")
        else:
            cell = f"{q['best_ms']:.2f}{MARKS[q['check']]}"
            cells.append(f"**{cell}**" if q["check"] == "match" and q["best_ms"] == best else cell)
    return cells


def main(path):
    r = json.load(open(path))
    engines = [e for e in ENGINES if e in r["engines"]]
    queries = [l.strip().split("|") for l in open(__file__.replace("report.py", "queries.txt")) if l.strip() and not l.startswith("#")]
    reps, load_reps = r["reps"], r["load_reps"]
    print(f"{r['rows']:,} rows. Warm query time in ms, best of {reps} runs after one warm-up (lower is better); ≠ marks a result that differs from DuckDB's, ? one that could not be checked; only matching results are ranked.\n")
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
    print("| size on disk (MiB) | " + " | ".join(f"{r['engines'][e]['bytes'] / 2**20:.1f}" for e in engines) + " |")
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
        "columnardb runs its queries in-process through the Go bench binary (bench/cdbbench); DuckDB, chDB and SQLite "
        "run in-process through their Python bindings. The binding floor is each binding's cost for a query that does "
        "no work; it is included in, not subtracted from, that engine's query times, so read sub-millisecond rows "
        "against it. Loads alternate between engines each round and start from an empty store every time."
    )
    before, after = r["loadavg_before"], r["loadavg_after"]
    print(f"\nLoad average (1, 5, 15 min): {before[0]:.2f} {before[1]:.2f} {before[2]:.2f} before, {after[0]:.2f} {after[1]:.2f} {after[2]:.2f} after.")


if __name__ == "__main__":
    main(sys.argv[1])
