"""Where columnardb's load time goes, measured beside the main benchmark:
an interleaved A/B of columnardb with and without its syncs against
DuckDB at both fsync modes, and a CPU profile of one import. The variant
builds come from bench/patches through bench/build-patched.sh."""

import argparse
import collections
import hashlib
import json
import os
import re
import subprocess
import sys

import compare

# The runtime functions that park, wake and spin threads: their samples are
# broken down by the stack that led to them.
SCHEDULING = ("runtime.pthread_cond_wait", "runtime.pthread_cond_signal", "runtime.usleep")
STACK_DEPTH = 6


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


def traces(binary, profile):
    """(milliseconds, frames from leaf up) for every stack in profile."""
    text = subprocess.run(["go", "tool", "pprof", "-traces", binary, profile], check=True, capture_output=True, text=True).stdout
    out = []
    for block in text.split("-----------+-------------------------------------------------------")[1:]:
        lines = [l.strip() for l in block.strip().splitlines() if l.strip()]
        m = lines and re.match(r"(\d+(?:\.\d+)?)(ms|s)\s+(\S+)", lines[0])
        if not m:
            continue
        ms = float(m.group(1)) * (1000 if m.group(2) == "s" else 1)
        out.append((ms, [m.group(3)] + [l.split()[0] for l in lines[1:]]))
    return out


def profile_summary(binary, profile):
    stacks = traces(binary, profile)
    flat = collections.Counter()
    scheduling = {f: collections.Counter() for f in SCHEDULING}
    for ms, frames in stacks:
        flat[frames[0]] += ms
        if frames[0] in scheduling:
            scheduling[frames[0]][" < ".join(frames[1 : STACK_DEPTH + 1])] += ms
    return {
        "sampled_s": sum(ms for ms, _ in stacks) / 1000,
        "flat_top_s": {f: ms / 1000 for f, ms in flat.most_common(15)},
        "scheduling_s": {f: {"total": sum(c.values()) / 1000, "by_stack": {k: v / 1000 for k, v in c.most_common()}} for f, c in scheduling.items()},
    }


def cpu_profile(args, work):
    cdb = os.path.join(work, "cdb")
    compare.remove(cdb, args.profile)
    env = dict(os.environ, CPUPROFILE=args.profile)
    subprocess.run([args.columnar_cpuprofile, "import", cdb, args.csv], check=True, stdout=subprocess.DEVNULL, env=env)
    compare.remove(cdb)
    return profile_summary(args.columnar_cpuprofile, args.profile)


def report(r):
    env = r["environment"]
    print(f"Loads of {r['rows']:,} rows in {r['rounds']} interleaved rounds, each from an empty store:\n")
    print("| load | best (s) | median (s) | CPU median (s) |\n|---|---|---|---|")
    for name, l in r["loads"].items():
        print(f"| {name} | {l['load_best_s']:.3f} | {l['load_median_s']:.3f} | {l['load_cpu_median_s']:.2f} |")
    prof = r["profile"]
    print(f"\nCPU profile of one import: {prof['sampled_s']:.2f} s sampled. Most samples by function:\n")
    print("| function | s |\n|---|---|")
    for f, s in prof["flat_top_s"].items():
        print(f"| `{f}` | {s:.2f} |")
    print("\nGo runtime scheduling samples, by the stack that led to them:\n")
    print("| function | s | stack | s |\n|---|---|---|---|")
    for f, c in prof["scheduling_s"].items():
        name, total = f"`{f}`", f"{c['total']:.2f}"
        for stack, s in c["by_stack"].items():
            print(f"| {name} | {total} | `{stack}` | {s:.2f} |")
            name = total = ""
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
    p.add_argument("--columnar-cpuprofile", required=True, help="built with bench/patches/cpuprofile.patch")
    p.add_argument("--rounds", type=int, default=6)
    p.add_argument("--revision", default="unknown")
    p.add_argument("--profile", required=True, help="where the import's CPU profile is written")
    p.add_argument("--out", required=True)
    args = p.parse_args()
    os.makedirs(args.work, exist_ok=True)
    here = os.path.dirname(os.path.abspath(__file__))
    results = {
        "rows": sum(1 for _ in open(args.csv)) - 1,
        "rounds": args.rounds,
        "environment": compare.environment(args),
        "patches": {name: sha256(os.path.join(here, "patches", name)) for name in ("nosync.patch", "cpuprofile.patch")},
        "loadavg_before": os.getloadavg(),
    }
    results["loads"] = sync_ab(args, args.work)
    results["profile"] = cpu_profile(args, args.work)
    results["loadavg_after"] = os.getloadavg()
    with open(args.out, "w") as f:
        json.dump(results, f, indent=1)
    print(f"wrote {args.out}", file=sys.stderr)
    report(results)


if __name__ == "__main__":
    main()
