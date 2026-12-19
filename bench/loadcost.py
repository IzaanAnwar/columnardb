"""What columnardb's syncs cost its load, measured beside the main
benchmark: an interleaved A/B of columnardb with and without its syncs
against DuckDB at both fsync modes. The build without syncs comes from
bench/patches/nosync.patch through bench/build-patched.sh."""

import argparse
import hashlib
import json
import os
import subprocess
import sys

import compare


def sha256(path):
    with open(path, "rb") as f:
        return hashlib.sha256(f.read()).hexdigest()


def sync_ab(args, work):
    duck = compare.DuckDB(work)
    cdb = os.path.join(work, "cdb")

    def columnardb(binary):
        return (lambda: compare.remove(cdb), lambda: subprocess.run([binary, "import", cdb, args.csv], check=True, stdout=subprocess.DEVNULL))

    loaders = {
        "columnardb": columnardb(args.columnar),
        "columnardb, syncs removed": columnardb(args.columnar_nosync),
        "duckdb, fsync_mode = STANDARD": (duck.clear, lambda: duck.load(args.csv, "STANDARD")),
        "duckdb, fsync_mode = FULL": (duck.clear, lambda: duck.load(args.csv, "FULL")),
    }
    out = compare.timed_loads(loaders, args.rounds)
    compare.remove(cdb)
    duck.clear()
    for r in out.values():
        r.pop("path")
    return out


def report(r):
    env = r["environment"]
    print(f"Loads of {r['rows']:,} rows in {r['rounds']} interleaved rounds, each from an empty store:\n")
    print("| load | best (s) | median (s) | CPU median (s) |\n|---|---|---|---|")
    for name, l in r["loads"].items():
        print(f"| {name} | {l['load_best_s']:.3f} | {l['load_median_s']:.3f} | {l['load_cpu_median_s']:.2f} |")
    print(
        f"\ncolumnardb {env['columnardb_revision']}, {env['go']}; DuckDB {env['duckdb']}; Python {env['python']}; "
        f"{env['machine']}. Patches (SHA-256): " + ", ".join(f"{k} {v[:12]}" for k, v in r["patches"].items()) + "."
    )
    before, after = r["loadavg_before"], r["loadavg_after"]
    print(f"\nLoad average (1, 5, 15 min): {before[0]:.2f} {before[1]:.2f} {before[2]:.2f} before, {after[0]:.2f} {after[1]:.2f} {after[2]:.2f} after.")


def main():
    if len(sys.argv) == 3 and sys.argv[1] == "report":
        report(json.load(open(sys.argv[2])))
        return
    p = argparse.ArgumentParser(usage="loadcost.py [flags], or loadcost.py report RESULTS.json")
    p.add_argument("--csv", required=True)
    p.add_argument("--work", required=True)
    p.add_argument("--columnar", required=True)
    p.add_argument("--columnar-nosync", required=True, help="built with bench/patches/nosync.patch")
    p.add_argument("--rounds", type=int, default=6)
    p.add_argument("--revision", default="unknown")
    p.add_argument("--out", required=True)
    args = p.parse_args()
    os.makedirs(args.work, exist_ok=True)
    here = os.path.dirname(os.path.abspath(__file__))
    results = {
        "rows": sum(1 for _ in open(args.csv)) - 1,
        "rounds": args.rounds,
        "environment": compare.environment(args),
        "patches": {name: sha256(os.path.join(here, "patches", name)) for name in ("nosync.patch",)},
        "loadavg_before": os.getloadavg(),
    }
    results["loads"] = sync_ab(args, args.work)
    results["loadavg_after"] = os.getloadavg()
    with open(args.out, "w") as f:
        json.dump(results, f, indent=1)
    print(f"wrote {args.out}", file=sys.stderr)
    report(results)


if __name__ == "__main__":
    main()
