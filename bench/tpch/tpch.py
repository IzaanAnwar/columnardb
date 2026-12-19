"""Runs the 22 TPC-H queries on columnardb and DuckDB: checks columnardb's
answers against DuckDB's and times both, warm and in process.

DuckDB generates the data (its tpch extension's dbgen) and streams every
table as CSV through a pipe into `columnar import -`, so no CSV touches the
disk. Answers match when integers and strings are equal and floats agree to
a relative 1e-9: columnardb sums float64 where DuckDB sums DECIMAL.
"""

import argparse
import datetime
import decimal
import json
import os
import re
import shutil
import subprocess
import sys
import time

import duckdb

TABLES = ["lineitem", "orders", "customer", "part", "partsupp", "supplier", "nation", "region"]
TYPES = {"BIGINT": "int64", "INTEGER": "int64", "DATE": "timestamp", "VARCHAR": "string"}
MIN_FREE = 8 << 30
REL_TOL = 1e-9
HERE = os.path.dirname(os.path.abspath(__file__))


def column_type(duck_type):
    if duck_type.startswith("DECIMAL"):
        return "float64"
    return TYPES[duck_type]


def check_disk(path):
    free = shutil.disk_usage(path).free
    if free < MIN_FREE:
        sys.exit(f"tpch: {free / 2**30:.1f} GiB free under {path}, below the 8 GiB floor")


def load(con, columnar, data, sf):
    """Imports every table into data/<table>, unless data already holds this scale factor."""
    marker = os.path.join(data, "sf")
    if os.path.exists(marker) and open(marker).read() == str(sf):
        return
    shutil.rmtree(data, ignore_errors=True)
    os.makedirs(data)
    check_disk(data)
    for t in TABLES:
        cols = con.execute(f"DESCRIBE {t}").fetchall()
        schema = {"version": 1, "columns": [{"name": c[0], "type": column_type(c[1]), "nullable": c[2] == "YES"} for c in cols]}
        schema_path = os.path.join(data, f"{t}.schema.json")
        with open(schema_path, "w") as f:
            json.dump(schema, f)
        dir = os.path.join(data, t)
        subprocess.run([columnar, "create", dir, schema_path], check=True, stdout=subprocess.DEVNULL)
        r, w = os.pipe()
        p = subprocess.Popen([columnar, "import", dir, "-", "-format", "csv"], stdin=r, stdout=subprocess.PIPE, text=True)
        os.close(r)
        try:
            con.execute(f"COPY {t} TO '/dev/fd/{w}' (HEADER, DELIMITER ',')")
        finally:
            os.close(w)
        out, _ = p.communicate()
        if p.returncode:
            sys.exit(f"tpch: importing {t} failed")
        print(f"{t}: {out.strip()}", flush=True)
        check_disk(data)
    with open(marker, "w") as f:
        f.write(str(sf))


def driver_table(sql):
    """The first TPC-H table after a FROM: the datastore a query runs against
    until columnardb queries several tables at once."""
    names = (n.lower() for n in re.findall(r"\bFROM\s+(\w+)", sql, re.I))
    return next((n for n in names if n in TABLES), "lineitem")


def run_columnar(cdbbench, data, queries, reps, work):
    """Runs the queries through cdbbench, one process per driver table."""
    by_table = {}
    for q, sql in queries.items():
        by_table.setdefault(driver_table(sql), []).append(q)
    got = {}
    for t, qs in by_table.items():
        path = os.path.join(work, f"queries-{t}.txt")
        with open(path, "w") as f:
            for q in qs:
                f.write(f"{q}|tpch|{' '.join(queries[q].split())}\n")
        p = subprocess.run([cdbbench, "query", "-d", os.path.join(data, t), "-q", path, "-reps", str(reps)],
                           capture_output=True, text=True)
        for line in p.stdout.splitlines():
            m = json.loads(line)
            got[int(m["id"])] = m
        for q in qs:
            if q not in got:
                got[q] = {"error": p.stderr.strip() or "no result"}
    return got


def run_duckdb(con, sql, reps):
    rows = con.execute(sql).fetchall()
    best = float("inf")
    for _ in range(reps):
        start = time.perf_counter()
        con.execute(sql).fetchall()
        best = min(best, time.perf_counter() - start)
    return rows, best * 1000


MIDNIGHT = re.compile(r"^(\d{4}-\d{2}-\d{2})T00:00:00(\.0+)?Z$")


def cell(v):
    """Brings a value from either engine to a comparable Python value."""
    if isinstance(v, decimal.Decimal):
        return float(v)
    if isinstance(v, datetime.datetime):
        return v.isoformat()
    if isinstance(v, datetime.date):
        return v.isoformat()
    if isinstance(v, str):
        m = MIDNIGHT.match(v)
        if m:
            return m.group(1)
    return v


def same_cell(a, b):
    if isinstance(a, bool) or isinstance(b, bool) or isinstance(a, str) or isinstance(b, str) or a is None or b is None:
        return a == b
    if isinstance(a, int) and isinstance(b, int):
        return a == b
    a, b = float(a), float(b)
    return a == b or abs(a - b) <= REL_TOL * max(abs(a), abs(b))


def diff(got, want, ordered):
    """Returns why got differs from want, or None when they match."""
    got = [[cell(v) for v in r] for r in got]
    want = [[cell(v) for v in r] for r in want]
    if len(got) != len(want):
        return f"{len(got)} rows, DuckDB has {len(want)}"
    if not ordered:
        got, want = sorted(got, key=repr), sorted(want, key=repr)
    for i, (g, w) in enumerate(zip(got, want)):
        if len(g) != len(w):
            return f"{len(g)} columns, DuckDB has {len(w)}"
        for j, (a, b) in enumerate(zip(g, w)):
            if not same_cell(a, b):
                return f"row {i} column {j}: {a!r}, DuckDB has {b!r}"
    return None


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--columnar", required=True, help="columnar binary")
    ap.add_argument("--cdbbench", required=True, help="cdbbench binary")
    ap.add_argument("--work", required=True, help="directory for the datastores")
    ap.add_argument("--sf", type=float, default=1)
    ap.add_argument("--reps", type=int, default=5, help="timed runs per query, after one warm-up; the best counts")
    ap.add_argument("--only", default="", help="comma-separated query numbers")
    ap.add_argument("--out", help="write the per-query results here as JSON")
    a = ap.parse_args()
    sf = int(a.sf) if a.sf == int(a.sf) else a.sf
    os.makedirs(a.work, exist_ok=True)
    data = os.path.join(a.work, f"sf{sf}")
    con = duckdb.connect()
    con.execute("SET enable_progress_bar=false")
    con.execute("INSTALL tpch")
    con.execute("LOAD tpch")
    con.execute(f"CALL dbgen(sf={sf})")
    load(con, a.columnar, data, sf)

    nums = [int(n) for n in a.only.split(",") if n] or list(range(1, 23))
    queries = {q: open(os.path.join(HERE, "queries", f"q{q:02d}.sql")).read() for q in nums}
    got = run_columnar(a.cdbbench, data, queries, a.reps, a.work)
    results = []
    for q in nums:
        sql = queries[q]
        want, duck_ms = run_duckdb(con, sql, a.reps)
        m = got[q]
        r = {"query": q, "duckdb_ms": round(duck_ms, 2)}
        if m.get("error"):
            r["status"] = "error: " + " ".join(m["error"].split())
        else:
            r["columnardb_ms"] = m["best_ms"]
            why = diff(m["result"], want, re.search(r"\bORDER\s+BY\b", sql, re.I) is not None)
            r["status"] = "ok" if why is None else "wrong: " + why
        results.append(r)

    print(f"\nTPC-H SF{sf}, best of {a.reps} warm runs in process\n")
    print("| query | DuckDB ms | columnardb ms | ratio | status |")
    print("|---|---:|---:|---:|---|")
    for r in results:
        c = r.get("columnardb_ms")
        ratio = f"{c / r['duckdb_ms']:.2f}" if c is not None and r["status"] == "ok" else ""
        print(f"| Q{r['query']:02d} | {r['duckdb_ms']:.1f} | {'' if c is None else f'{c:.1f}'} | {ratio} | {r['status']} |")
    ok = sum(r["status"] == "ok" for r in results)
    print(f"\n{ok}/{len(results)} match DuckDB")
    if a.out:
        with open(a.out, "w") as f:
            json.dump(results, f, indent=1)


if __name__ == "__main__":
    main()
