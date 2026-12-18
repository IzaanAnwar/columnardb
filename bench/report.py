"""Turns compare.py's results.json into the markdown tables in the README."""

import json
import sys

ENGINES = ["columnardb", "duckdb", "chdb", "sqlite"]


def fmt_ms(q):
    if not q:
        return "n/a"
    if "error" in q:
        return "error"
    mark = "" if q.get("matches_duckdb", True) else " ≠"
    return f"{q['best_ms']:.2f}{mark}"


def main(path):
    r = json.load(open(path))
    engines = [e for e in ENGINES if e in r["engines"]]
    queries = [l.strip().split("|") for l in open(__file__.replace("report.py", "queries.txt")) if l.strip() and not l.startswith("#")]
    print(f"{r['rows']:,} rows. Warm query time in ms, best of {r.get('reps', 5)} (lower is better); ≠ marks a result that differs from DuckDB's.\n")
    print("| query | " + " | ".join(engines) + " |")
    print("|---|" + "---|" * len(engines))
    for qid, what, _ in queries:
        cells = [fmt_ms(r["engines"][e]["queries"].get(qid)) for e in engines]
        best = min((float(c.split()[0]) for c in cells if c[0].isdigit()), default=None)
        cells = [f"**{c}**" if c[0].isdigit() and float(c.split()[0]) == best else c for c in cells]
        print(f"| {qid} {what} | " + " | ".join(cells) + " |")
    print()
    print("| | " + " | ".join(engines) + " |")
    print("|---|" + "---|" * len(engines))
    print("| load CSV (s) | " + " | ".join(f"{r['engines'][e]['load_s']:.2f}" for e in engines) + " |")
    print("| size on disk (MiB) | " + " | ".join(f"{r['engines'][e]['bytes'] / 2**20:.1f}" for e in engines) + " |")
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


if __name__ == "__main__":
    main(sys.argv[1])
