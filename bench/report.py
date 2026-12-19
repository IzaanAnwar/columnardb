"""Turns compare.py's results.json into the markdown tables in the README."""

import json
import re
import sys

ENGINES = ["columnardb", "duckdb", "chdb", "sqlite"]
MARKS = {"match": "", "differs": " ≠", "unchecked": " ?"}
LEVEL_TITLES = {
    "process": "Survives a crash of the process, not a power loss (no sync per commit)",
    "fsync": "fsync(2) per commit (on macOS this does not force the drive's write cache)",
    "fullfsync": "F_FULLFSYNC per commit (survives a power loss on macOS)",
}
# Every engine at this level waits on one F_FULLFSYNC per commit, and that
# sync's own rate varies within a run by more than the engines differ, so
# one trial does not rank them.
UNRANKED_LEVELS = {"fullfsync"}


def header(engines, first=""):
    print(f"| {first} | " + " | ".join(engines) + " |")
    print("|---|" + "---|" * len(engines))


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


def query_table(r, engines):
    queries = [l.strip().split("|") for l in open(__file__.replace("report.py", "queries.txt")) if l.strip() and not l.startswith("#")]
    print(
        f"{r['rows']:,} rows. Warm query time in ms, best of {r['reps']} runs after one warm-up (lower is better). "
        "≠ marks a result that differs from DuckDB's and ? one that could not be checked. † marks a SQLite query on ts, "
        "which SQLite stores as ISO-8601 text (fixed-width UTC, so string order is time order) and compares as strings. "
        "Only results that match DuckDB's on native types are ranked.\n"
    )
    header(engines, "query")
    for qid, what, _ in queries:
        cells = query_cells([r["engines"][e]["queries"].get(qid) for e in engines])
        print(f"| {qid} {what} | " + " | ".join(cells) + " |")


def store_table(r, engines):
    n = r["load_reps"]
    x = {e: r["engines"][e] for e in engines}
    print()
    header(engines)
    print(f"| load CSV, best of {n} (s) | " + " | ".join(f"{x[e]['load_best_s']:.2f}" for e in engines) + " |")
    print(f"| load CSV, median of {n} (s) | " + " | ".join(f"{x[e]['load_median_s']:.2f}" for e in engines) + " |")
    print(f"| load CPU time, median of {n} (s) | " + " | ".join(f"{x[e]['load_cpu_median_s']:.2f}" for e in engines) + " |")
    print("| what the load syncs | " + " | ".join(x[e]["load_durability"] for e in engines) + " |")
    sizes = []
    for e in engines:
        extra = f" (+{x[e]['inactive_bytes'] / 2**20:.1f} in inactive parts, excluded)" if x[e].get("inactive_bytes") else ""
        sizes.append(f"{x[e]['bytes'] / 2**20:.1f}{extra}")
    print("| size on disk, allocated (MiB) | " + " | ".join(sizes) + " |")
    print("| open + first query, best of 5 (ms) | " + " | ".join(f"{x[e]['open_ms']:.1f}" for e in engines) + " |")
    refs = [f"{x[e]['floor_best_ms']:.3f}" if "floor_best_ms" in x[e] else "not measured: no SELECT without FROM" for e in engines]
    print("| reference: SELECT 1 through the same driver, best of 50 (ms) | " + " | ".join(refs) + " |")


def insert_tables(r, engines):
    """One table per durability level: rates are compared only within a
    level, never across."""
    for level, title in LEVEL_TITLES.items():
        cells = [r["inserts"][level].get(e) for e in engines]
        best = None if level in UNRANKED_LEVELS else max((c["per_s"] for c in cells if c and "per_s" in c), default=None)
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
        unranked = " Not ranked: each commit waits on one F_FULLFSYNC." if level in UNRANKED_LEVELS else ""
        print(f"\nSingle-row inserts, each its own commit. {title}.{unranked}\n")
        header(engines)
        print("| inserts per second | " + " | ".join(rates) + " |")
        print("| inserts timed | " + " | ".join(rows) + " |")
        print("| setting | " + " | ".join(settings) + " |")
    if "fsync_probe" in r:
        rates = "; ".join(f"{p['sync']} {p['per_sec']:,.0f} per second ({p['ms_each']:.3f} ms each)" for p in r["fsync_probe"])
        print(f"\nbench/fsyncprobe ({r['fsync_probe'][0]['syncs']} rounds of a 64-byte append and a sync, in the work directory) measured: {rates}.")


HELP_LINK = re.compile(r"\s*See also https?://\S+$")
WORK_PATH = re.compile(r"<work>/(?:[^/\s\"']+/)+([^/\s\"']+)")
CELL_CHARS = 240


def compact_error(error):
    """error as a table cell: without a trailing help link, with paths under
    the work directory cut to their last part, and at most CELL_CHARS long,
    cut at a word. The results keep the whole message."""
    error = WORK_PATH.sub(r"<work>/…/\1", HELP_LINK.sub("", " ".join(error.split())))
    if len(error) > CELL_CHARS:
        error = error[:CELL_CHARS].rsplit(" ", 1)[0] + " …"
    return error.replace("|", "/")


def concurrent_cell(c):
    if c is None:
        return "not run"
    if c.get("error"):
        return "fails: " + compact_error(c["error"])
    # Results recorded before the window was measured have no window_s.
    window = f" in the reader's {c['window_s']:.2f} s" if "window_s" in c else ""
    return (f"{c['queries']:,} queries, median {c['median_ms']:.2f} ms, while {c['commits']:,} commits added "
            f"{c['rows']:,} rows{window}")


def concurrent_rows(cells, batches, engines):
    for batch in batches:
        label = "1 row per commit" if batch == 1 else f"{batch:,} rows per commit"
        print(f"| {label} | " + " | ".join(concurrent_cell(cells.get(f"{e}/{batch}")) for e in engines) + " |")


def concurrent_table(r, engines):
    print(
        f"\nA second process runs `{r['concurrent_sql']}` for {r['concurrent_secs']} s while the first commits rows "
        "to the same store, each commit as durable as the last row says. Unthrottled mixed workload: each writer "
        "commits as fast as it can, so the engines' writers add different numbers of rows.\n"
    )
    header(engines)
    concurrent_rows(r["concurrent"], r["concurrent_batches"], engines)
    print("| writer's commit | " + " | ".join(r["concurrent_durability"][e] for e in engines) + " |")
    if "concurrent_throttled" in r:
        print(
            f"\nThrottled: the same test with every writer offered {r['concurrent_rate']} commits per second, the "
            "same rows per commit for every engine.\n"
        )
        header(engines)
        concurrent_rows(r["concurrent_throttled"], r["concurrent_batches"], engines)


def commit_syncs_table(c):
    print("\nEvery sync that started in the reader's window while columnardb committed 1 row at a time, timed by a "
          "writer built with -tags synctimes (F_FULLFSYNC is a full sync, F_BARRIERFSYNC a barrier):")
    if c.get("error"):
        print(f"\nfails: {c['error']}")
        return
    print("\n| step | syncs | syncs per commit, window ratio | median (ms) | mean (ms) | max (ms) | errors returned |\n"
          "|---|---|---|---|---|---|---|")
    for site, s in sorted(c["sites"].items(), key=lambda kv: -kv[1]["per_commit"] * kv[1]["mean_ms"]):
        errors = "; ".join(s["errors"]) or "none"
        print(f"| {site} | {s['syncs']:,} | {s['per_commit']:.2f} | {s['median_ms']:.3f} | {s['mean_ms']:.3f} | {s['max_ms']:.3f} | {errors} |")
    print(
        f"\nWindow-based estimates, not per-commit measurements: syncs are counted by when they started and commits by "
        f"when they completed. {c['commits']:,} commits completed in the reader's {c['window_s']:.2f} s, one per "
        f"{c['ms_per_commit']:.2f} ms. The syncs that started in it took {c['sync_ms_per_commit']:.2f} ms per completed "
        f"commit (mean latency times the window ratio, summed over steps). The reader ran {c['queries']:,} queries at a "
        f"median {c['median_ms']:.2f} ms."
    )


def notes(r, engines):
    print(
        "\nEvery query time ends when the whole result is materialised in the host language: columnardb as Go values "
        "for every row in its bench binary (bench/cdbbench); DuckDB and SQLite as Python tuples from fetchall(); chDB "
        "as its JSONCompact output parsed and converted to a list of Python tuples, a conversion inside chDB's timing. The SELECT 1 row is a reference measurement of each Python "
        "driver on a query that does no work; it is part of, not subtracted from, that engine's times.\n\n"
        f"Loads run in {r['load_reps']} rounds; round i starts with the i-th engine of {', '.join(engines)} (wrapping "
        "around) and continues in that order. Each load starts from an empty store, removed before its timer starts. "
        "SQLite's load is .import plus the two UPDATEs that turn empty amounts into NULL and booleans into integers, "
        "without VACUUM; chDB's includes OPTIMIZE TABLE FINAL. Sizes are allocated blocks of every file the engine "
        "needs to reopen the table: every file in columnardb's directory; DuckDB's and SQLite's database files with "
        "their WALs; chDB's table metadata file, the files in the table's data directory and its active parts "
        "(system.parts, active = 1), with inactive parts left by the merge reported apart and excluded. Open + first query starts a new process that "
        "opens the store and runs Q3; the OS file cache is warm from the earlier queries."
    )
    env = r["environment"]
    print(
        f"\ncolumnardb {env['columnardb_revision']}, {env['go']}; Python {env['python']}; DuckDB {env['duckdb']}; "
        f"chDB {env['chdb']}; SQLite {env['sqlite_shell']} (sqlite3 shell, loads) and {env['sqlite_python']} "
        f"(Python sqlite3 module, queries and inserts); {env['machine']}."
    )
    before, after = r["loadavg_before"], r["loadavg_after"]
    print(f"\nLoad average (1, 5, 15 min): {before[0]:.2f} {before[1]:.2f} {before[2]:.2f} before, {after[0]:.2f} {after[1]:.2f} {after[2]:.2f} after.")


def main(path):
    r = json.load(open(path))
    engines = [e for e in ENGINES if e in r["engines"]]
    query_table(r, engines)
    store_table(r, engines)
    insert_tables(r, engines)
    if "concurrent" in r:
        concurrent_table(r, engines)
    if "commit_syncs" in r:
        commit_syncs_table(r["commit_syncs"])
    notes(r, engines)


if __name__ == "__main__":
    main(sys.argv[1])
