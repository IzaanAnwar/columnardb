"""Cross-engine benchmark: columnardb, DuckDB, chDB (ClickHouse) and SQLite.

Every engine loads the same CSV with its own fastest loader, then runs the
same SQL in-process. Results are cross-checked so no engine wins by
computing something different. Run through bench/run.sh.

columnardb's queries run in its Go bench binary; the other engines run
through their Python bindings, so each binding's per-query floor is
measured and reported next to the query times rather than subtracted.
"""

import argparse
import datetime
import decimal
import json
import math
import re
import os
import platform
import resource
import shutil
import sqlite3
import statistics
import subprocess
import sys
import time

QUERIES_FILE = os.path.join(os.path.dirname(__file__), "queries.txt")


def read_queries():
    out = []
    for line in open(QUERIES_FILE):
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        qid, what, sql = line.split("|", 2)
        out.append((qid, what, sql))
    return out


def allocated(*paths):
    """Bytes the file system allocated for the files at paths, walking
    directories; missing paths count as zero."""
    total = 0
    for path in paths:
        if os.path.isfile(path):
            total += os.stat(path).st_blocks * 512
        for root, _, files in os.walk(path):
            total += sum(os.stat(os.path.join(root, f)).st_blocks * 512 for f in files)
    return total


def timed_runs(run, reps):
    run()
    times = []
    for _ in range(reps):
        start = time.perf_counter()
        result = run()
        times.append((time.perf_counter() - start) * 1000)
    return min(times), statistics.median(times), result


def cpu_seconds():
    """CPU time of this process and its finished children: loads run either
    in-process (DuckDB, chDB) or as a child (columnardb, SQLite)."""
    own, kids = resource.getrusage(resource.RUSAGE_SELF), resource.getrusage(resource.RUSAGE_CHILDREN)
    return own.ru_utime + own.ru_stime + kids.ru_utime + kids.ru_stime


# Durability levels of the insert benchmark: what one committed insert
# survives, and the sync that buys it.
INSERT_LEVELS = {
    "process": "survives a crash of the process, not a power loss: no sync per commit",
    "fsync": "fsync(2) per commit; on macOS it does not force the drive's write cache",
    "fullfsync": "F_FULLFSYNC per commit: survives a power loss on macOS",
}
INSERT_BASE = datetime.datetime(2026, 1, 1)


def insert_rate(n, secs, setting):
    return {"per_s": n / secs, "rows": n, "setting": setting}


def sql_string(s):
    return "'" + s.replace("'", "''") + "'"


def clickhouse_string(s):
    return "'" + s.replace("\\", "\\\\").replace("'", "\\'") + "'"


def dot_command_arg(s):
    """Quotes s for an sqlite3 shell dot-command, whose double-quoted
    arguments take C-style escapes."""
    return '"' + s.replace("\\", "\\\\").replace('"', '\\"') + '"'


def environment(args):
    """Versions of everything that produced the numbers."""
    import chdb
    import duckdb

    def tool(*cmd):
        return subprocess.run(cmd, capture_output=True, text=True, check=True).stdout.strip()

    return {
        "columnardb_revision": args.revision,
        "go": tool("go", "version"),
        "python": platform.python_version(),
        "duckdb": duckdb.__version__,
        "chdb": f"{chdb.__version__} (engine {chdb.engine_version})",
        "sqlite_python": sqlite3.sqlite_version,
        "sqlite_shell": tool("sqlite3", "--version").split()[0],
        "machine": f"{platform.machine()}, {tool('sysctl', '-n', 'machdep.cpu.brand_string')}, macOS {platform.mac_ver()[0]}",
    }


def local_prefixes(work):
    """The local directories a recorded string may name, longest first, each
    with the placeholder that replaces it: the work directory, the Python
    running the harness and the home directory."""
    named = [(work, "<work>"), (sys.executable, "<python>"), (sys.prefix, "<python-prefix>"),
             (sys.base_prefix, "<python-prefix>"), (os.path.expanduser("~"), "~")]
    out = {}
    for path, label in named:
        for p in (os.path.abspath(path), os.path.realpath(path)):
            if p != os.sep:
                out.setdefault(p, label)
    return sorted(out.items(), key=lambda kv: len(kv[0]), reverse=True)


# What may follow a directory's name where it ends: a separator, a quote,
# punctuation or the end of the text. A space is not among them, since it
# may continue a sibling's name, such as "/data" in "/data backup".
PATH_END = r"(?=[/\"'`:;,)\]}]|$)"


def replace_prefixes(text, prefixes):
    for path, label in prefixes:
        text = re.sub(re.escape(path) + PATH_END, lambda _: label, text)
    return text


# DuckDB names the executable, PID and user of the process holding a lock it
# could not take; only the fact that another process holds it is kept.
LOCK_HOLDER = re.compile(r"Conflicting lock is held in .+? \(PID \d+\)(?: by user \S+?(?=\.?(?:\s|$)))?")


def clean_error(text, prefixes):
    """An error message with local directories replaced by placeholders and
    DuckDB's lock holder reduced to "another process"."""
    return LOCK_HOLDER.sub("Conflicting lock is held by another process", replace_prefixes(text, prefixes))


def recordable(results, work):
    """results as they are written: local directories replaced by
    placeholders in every string, and every error message cleaned."""
    prefixes = local_prefixes(work)

    def clean(value, key=None):
        if isinstance(value, dict):
            return {k: clean(v, k) for k, v in value.items()}
        if isinstance(value, (list, tuple)):
            return [clean(v) for v in value]
        if isinstance(value, str):
            return clean_error(value, prefixes) if key == "error" else replace_prefixes(value, prefixes)
        return value

    return clean(results)


def remove(*paths):
    for p in paths:
        if os.path.isdir(p):
            shutil.rmtree(p)
        elif os.path.exists(p):
            os.remove(p)


def timed_loads(loaders, reps):
    """Loads every engine reps times. Round i starts with the i-th engine
    (modulo their count) and continues in the fixed order. Each load starts
    from an empty store, removed before its timer starts; the last load's
    store stays for the queries. loaders maps a name to (clear, load)."""
    names = list(loaders)
    walls = {n: [] for n in names}
    cpus = {n: [] for n in names}
    paths = {}
    for i in range(reps):
        for name in names[i % len(names):] + names[: i % len(names)]:
            print(f"loading {name}, round {i + 1} of {reps}", file=sys.stderr)
            clear, load = loaders[name]
            clear()
            cpu, start = cpu_seconds(), time.perf_counter()
            paths[name] = load()
            walls[name].append(time.perf_counter() - start)
            cpus[name].append(cpu_seconds() - cpu)
    out = {}
    for n in names:
        out[n] = {
            "load_best_s": min(walls[n]),
            "load_median_s": statistics.median(walls[n]),
            "load_cpu_median_s": statistics.median(cpus[n]),
            "load_runs_s": walls[n],
            "path": paths[n],
        }
    return out


def binding_floor(engine, con, reps=50):
    """Best time of a query that does no work: the cost of a round trip
    through the engine's Python binding."""
    best, med, _ = timed_runs(lambda: engine.query(con, "SELECT 1"), reps)
    return {"floor_best_ms": best, "floor_median_ms": med}


def normalize(v):
    if v is None:
        return None
    if hasattr(v, "isoformat"):
        s = v.isoformat()
        s = s.replace("+00:00", "")
        if "." in s:
            head, frac = s.split(".", 1)
            s = head + "." + (frac + "000")[:3]
        else:
            s += ".000"
        return s.rstrip("Z") + "Z"
    if isinstance(v, bool):
        return int(v)
    if isinstance(v, decimal.Decimal):
        return float(v)
    if isinstance(v, str) and len(v) >= 19 and v[4] == "-" and v[10] in "T ":
        return v.replace(" ", "T").rstrip("Z") + "Z"
    return v


def same_value(x, y):
    x, y = normalize(x), normalize(y)
    if isinstance(x, int) and isinstance(y, int):
        return x == y
    if isinstance(x, (int, float)) and isinstance(y, (int, float)):
        return math.isclose(x, y, rel_tol=1e-9, abs_tol=1e-9)
    return x == y


def same(a, b):
    """Compares two complete results row by row: integers exactly, floats
    to a relative 1e-9, NULL only to NULL."""
    if len(a) != len(b):
        return False
    return all(len(ra) == len(rb) and all(same_value(x, y) for x, y in zip(ra, rb)) for ra, rb in zip(a, b))


def check_results(engines, reference="duckdb"):
    """Marks every query result as match, differs, failed or unchecked
    against the reference engine's result for the same query."""
    ref_queries = engines.get(reference, {}).get("queries", {})
    for r in engines.values():
        for qid, q in r["queries"].items():
            ref = ref_queries.get(qid)
            if "error" in q:
                q["check"] = "failed"
            elif not ref or "error" in ref:
                q["check"] = "unchecked"
            elif q["rows"] == ref["rows"] and same(q["result"], ref["result"]):
                q["check"] = "match"
            else:
                q["check"] = "differs"


class DuckDB:
    name = "duckdb"

    def __init__(self, work):
        import duckdb

        self.duckdb = duckdb
        self.path = os.path.join(work, "duck.db")

    def clear(self):
        remove(self.path, self.path + ".wal")

    def load(self, csv, fsync_mode=None):
        con = self.duckdb.connect(self.path)
        con.execute("SET TimeZone = 'UTC'")
        if fsync_mode:
            con.execute(f"SET fsync_mode = '{fsync_mode}'")
        con.execute(f"CREATE TABLE e AS SELECT * FROM read_csv({sql_string(csv)}, timestampformat = '%Y-%m-%dT%H:%M:%S.%gZ')")
        con.execute("CHECKPOINT")
        con.close()
        return self.path

    def store_bytes(self):
        return {"bytes": allocated(self.path, self.path + ".wal")}

    def load_durability(self):
        mode = self.duckdb.connect().execute("SELECT current_setting('fsync_mode')").fetchone()[0]
        how = {"STANDARD": "fsync(2)", "FULL": "F_FULLFSYNC", "NONE": "no sync"}.get(mode, "see DuckDB docs")
        return f"CHECKPOINT with fsync_mode = {mode} ({how})"

    def connect(self):
        con = self.duckdb.connect(self.path, read_only=True)
        con.execute("SET TimeZone = 'UTC'")
        return con

    def query(self, con, sql):
        return con.execute(sql).fetchall()

    FSYNC_MODES = {"process": "NONE", "fsync": "STANDARD", "fullfsync": "FULL"}

    def inserts(self, work, n, level):
        path = os.path.join(work, "duck-inserts.db")
        remove(path, path + ".wal")
        mode = self.FSYNC_MODES[level]
        con = self.duckdb.connect(path)
        con.execute(f"SET fsync_mode = '{mode}'")
        con.execute("CREATE TABLE t (ts TIMESTAMP, user_id BIGINT, event VARCHAR, latency_ms BIGINT)")
        start = time.perf_counter()
        for i in range(n):
            con.execute("INSERT INTO t VALUES (?, ?, 'view', ?)", [INSERT_BASE + datetime.timedelta(milliseconds=i), i % 1000, i % 200])
        con.close()
        secs = time.perf_counter() - start
        remove(path, path + ".wal")
        return insert_rate(n, secs, f"fsync_mode = {mode}")


class ChDB:
    name = "chdb"

    def __init__(self, work):
        from chdb import session

        self.session = session
        self.path = os.path.join(work, "chdb")

    def clear(self):
        remove(self.path)

    def load(self, csv):
        s = self.session.Session(self.path)
        s.query(
            "CREATE TABLE e (ts DateTime64(3, 'UTC'), user_id Int64, country String, event String, device String, "
            "amount Nullable(Float64), latency_ms Int64, is_bot Bool, path String) ENGINE = MergeTree ORDER BY tuple()"
        )
        s.query(
            f"INSERT INTO e SELECT * FROM file({clickhouse_string(csv)}, CSVWithNames, "
            "'ts DateTime64(3, \\'UTC\\'), user_id Int64, country String, event String, device String, "
            "amount Nullable(Float64), latency_ms Int64, is_bot Bool, path String') "
            "SETTINGS date_time_input_format = 'best_effort'"
        )
        s.query("OPTIMIZE TABLE e FINAL")
        s.close()
        return self.path

    def store_bytes(self):
        """Every file chDB reads to reopen the table: its metadata file, the
        files directly in its data directory and its active parts. Inactive
        parts left behind by the merge are excluded and reported apart."""
        # system.tables leaves metadata_path empty for chDB's default
        # database, so the table's .sql file is found where it is linked.
        metadata = os.path.realpath(os.path.join(self.path, "metadata", "default", "e.sql"))
        if not os.path.isfile(metadata):
            raise FileNotFoundError(f"chDB table metadata not at {metadata}")
        s = self.connect()
        (data_dirs,), = self.query(s, "SELECT data_paths FROM system.tables WHERE database = currentDatabase() AND name = 'e'")
        parts = self.query(s, "SELECT path, active FROM system.parts WHERE database = currentDatabase() AND table = 'e'")
        s.close()
        table_files = [os.path.join(d, f) for d in data_dirs for f in os.listdir(d) if os.path.isfile(os.path.join(d, f))]
        return {
            "bytes": allocated(metadata, *table_files, *(p for p, active in parts if active)),
            "inactive_bytes": allocated(*(p for p, active in parts if not active)),
        }

    def load_durability(self):
        s = self.connect()
        rows = self.query(s, "SELECT name, value FROM system.merge_tree_settings WHERE name IN ('fsync_after_insert', 'fsync_part_directory') ORDER BY name")
        s.close()
        return "MergeTree defaults: " + ", ".join(f"{k} = {v}" for k, v in rows)

    def connect(self):
        return self.session.Session(self.path + "?mode=ro")

    def query(self, s, sql):
        res = s.query(sql + " SETTINGS session_timezone = 'UTC'", "JSONCompact")
        return [tuple(r) for r in json.loads(res.bytes())["data"]]

    TABLE_SETTINGS = {"process": "", "fsync": "fsync_after_insert = 1, fsync_part_directory = 1"}

    def sync_settings(self):
        """The names of chDB's settings that mention fsync: none of them
        selects F_FULLFSYNC, so that level has no chDB configuration."""
        s = self.connect()
        rows = self.query(s, "SELECT name FROM system.merge_tree_settings WHERE name ILIKE '%fsync%' AND NOT is_obsolete "
                          "UNION ALL SELECT name FROM system.settings WHERE name ILIKE '%fsync%'")
        s.close()
        return sorted(name for name, in rows)

    def inserts(self, work, n, level):
        if level not in self.TABLE_SETTINGS:
            return {"na": "no setting selects F_FULLFSYNC; the settings that mention fsync are " + ", ".join(self.sync_settings())}
        path = os.path.join(work, "chdb-inserts")
        remove(path)
        settings = self.TABLE_SETTINGS[level]
        s = self.session.Session(path)
        s.query(
            "CREATE TABLE t (ts DateTime64(3, 'UTC'), user_id Int64, event String, latency_ms Int64) ENGINE = MergeTree ORDER BY tuple()"
            + (f" SETTINGS {settings}" if settings else "")
        )
        base = INSERT_BASE.replace(tzinfo=datetime.timezone.utc).timestamp()
        start = time.perf_counter()
        for i in range(n):
            s.query(f"INSERT INTO t VALUES ({base + i / 1000:.3f}, {i % 1000}, 'view', {i % 200})")
        s.close()
        secs = time.perf_counter() - start
        remove(path)
        return insert_rate(n, secs, settings or "MergeTree defaults (no fsync)")


class SQLite:
    name = "sqlite"
    # ts is ISO-8601 TEXT: fixed-width UTC, so string order is time order,
    # but filters, extremes and sorts on it compare strings.
    text_column = re.compile(r"\bts\b")

    def __init__(self, work):
        self.path = os.path.join(work, "lite.db")

    def clear(self):
        remove(self.path, self.path + "-journal", self.path + "-wal", self.path + "-shm")

    def load(self, csv):
        script = (
            "CREATE TABLE e (ts TEXT, user_id INTEGER, country TEXT, event TEXT, device TEXT, amount REAL, latency_ms INTEGER, is_bot INTEGER, path TEXT);\n"
            f".import --csv --skip 1 {dot_command_arg(csv)} e\n"
            "UPDATE e SET amount = NULL WHERE amount = '';\n"
            "UPDATE e SET is_bot = (is_bot = 'true');\n"
        )
        subprocess.run(["sqlite3", self.path], input=script, text=True, check=True)
        return self.path

    def store_bytes(self):
        return {"bytes": allocated(self.path, self.path + "-wal", self.path + "-shm")}

    def load_durability(self):
        probe = self.path + ".pragmas"
        out = subprocess.run(["sqlite3", probe, "PRAGMA journal_mode; PRAGMA synchronous; PRAGMA fullfsync;"], capture_output=True, text=True, check=True).stdout.split()
        remove(probe)
        return f"sqlite3 shell defaults: journal_mode = {out[0]}, synchronous = {out[1]} (fsync(2) per commit), fullfsync = {out[2]}"

    def connect(self):
        return sqlite3.connect(f"file:{self.path}?mode=ro", uri=True)

    def query(self, con, sql):
        return con.execute(sql).fetchall()

    PRAGMAS = {"process": ("NORMAL", "OFF"), "fsync": ("FULL", "OFF"), "fullfsync": ("FULL", "ON")}

    def inserts(self, work, n, level):
        path = os.path.join(work, "lite-inserts.db")
        remove(path, path + "-wal", path + "-shm")
        synchronous, fullfsync = self.PRAGMAS[level]
        con = sqlite3.connect(path, isolation_level=None)
        con.execute("PRAGMA journal_mode = WAL")
        con.execute(f"PRAGMA synchronous = {synchronous}")
        con.execute(f"PRAGMA fullfsync = {fullfsync}")
        con.execute("CREATE TABLE t (ts INTEGER, user_id INTEGER, event TEXT, latency_ms INTEGER)")
        base = int(INSERT_BASE.replace(tzinfo=datetime.timezone.utc).timestamp() * 1000)
        start = time.perf_counter()
        for i in range(n):
            con.execute("INSERT INTO t VALUES (?, ?, 'view', ?)", (base + i, i % 1000, i % 200))
        con.close()
        secs = time.perf_counter() - start
        remove(path, path + "-wal", path + "-shm")
        return insert_rate(n, secs, f"WAL, synchronous = {synchronous}, fullfsync = {fullfsync}")


COLUMNARDB_LOAD_DURABILITY = "segments, manifest and directory synced with F_FULLFSYNC (Go File.Sync)"


def inserts_columnardb(args, n, level):
    mode = {"process": "process", "fullfsync": "sync"}.get(level)
    if mode is None:
        return {"na": "no fsync(2) mode: Go's File.Sync issues F_FULLFSYNC on macOS"}
    d = os.path.join(args.work, "cdb-inserts")
    remove(d)
    r = subprocess.run([args.cdbbench, "inserts", "-d", d, "-n", str(n), "-durability", mode], check=True, capture_output=True, text=True)
    remove(d)
    m = json.loads(r.stdout)
    return {"per_s": m["per_sec"], "rows": n, "setting": {"process": "DurabilityProcess", "sync": "DurabilitySync"}[mode]}


def load_columnardb(args, cdb_dir):
    subprocess.run([args.columnar, "import", cdb_dir, args.csv], check=True, stdout=subprocess.DEVNULL)
    return cdb_dir


def query_columnardb(args, cdb_dir):
    out = {}
    res = subprocess.run([args.cdbbench, "query", "-d", cdb_dir, "-q", QUERIES_FILE, "-reps", str(args.reps)], check=True, capture_output=True, text=True)
    out["queries"] = {}
    for line in res.stdout.splitlines():
        m = json.loads(line)
        out["queries"][m["id"]] = m
    return out


def query_engine(engine, args):
    con = engine.connect()
    out = binding_floor(engine, con)
    out["queries"] = {}
    for qid, _, sql in read_queries():
        try:
            best, med, rows = timed_runs(lambda: engine.query(con, sql), args.reps)
            out["queries"][qid] = {"best_ms": best, "median_ms": med, "result": [list(r) for r in rows], "rows": len(rows)}
            if getattr(engine, "text_column", None) and engine.text_column.search(sql):
                out["queries"][qid]["note"] = "text timestamps"
        except Exception as e:
            out["queries"][qid] = {"error": str(e).splitlines()[0][:200]}
    return out


def cold_open(engine_name, args, work, cdb_dir):
    sql = "SELECT event, count(*), avg(latency_ms) FROM e GROUP BY event ORDER BY event"
    if engine_name == "columnardb":
        times = []
        for _ in range(5):
            r = subprocess.run([args.cdbbench, "open", "-d", cdb_dir, "-sql", sql], check=True, capture_output=True, text=True)
            times.append(json.loads(r.stdout)["best_ms"])
        return min(times)
    code = f"""
import sys, time, json
sys.path.insert(0, {os.path.dirname(os.path.abspath(__file__))!r})
import compare
e = compare.{ {'duckdb': 'DuckDB', 'chdb': 'ChDB', 'sqlite': 'SQLite'}[engine_name] }({work!r})
start = time.perf_counter()
con = e.connect()
e.query(con, {sql!r})
print((time.perf_counter() - start) * 1000)
"""
    times = []
    for _ in range(5):
        r = subprocess.run([sys.executable, "-c", code], check=True, capture_output=True, text=True)
        times.append(float(r.stdout.strip().splitlines()[-1]))
    return min(times)


CONCURRENT_SQL = "SELECT count(*) FROM e WHERE event = 'view'"
CONCURRENT_BATCHES = (1, 1000)
CONCURRENT_SECS = 4
# The commits per second every writer is offered in the throttled run: below
# what each engine's slowest writer sustained unthrottled, so all of them
# commit the same rows in the reader's window.
CONCURRENT_RATE = 20
CONCURRENT_DURABILITY = {
    "columnardb": "InsertBatch then Flush: a segment synced with F_FULLFSYNC, the only commit other processes see",
    "duckdb": "fsync_mode = FULL (F_FULLFSYNC)",
    "chdb": "fsync_after_insert = 1, fsync_part_directory = 1 (no F_FULLFSYNC setting)",
    "sqlite": "WAL, synchronous = FULL, fullfsync = ON (F_FULLFSYNC)",
}

# Every writer appends the same rows, batch rows per commit, prints "ready"
# once it can commit, and finally the wall-clock time of every commit. With a
# rate, commit c starts no earlier than c/rate seconds in, as in cdbbench, and
# no commit starts at or after the deadline.
WRITER = """
import datetime, json, sys, time
kind, path, batch, secs, rate = sys.argv[1], sys.argv[2], int(sys.argv[3]), float(sys.argv[4]), float(sys.argv[5])
base = datetime.datetime(2026, 2, 1)
utc = datetime.timezone.utc
def rows(k):
    return [(base + datetime.timedelta(milliseconds=k + i), (k + i) % 200000, "US", "view", "web", None, 42, False, "/p/1") for i in range(batch)]
if kind == "duckdb":
    import duckdb
    con = duckdb.connect(path)
    con.execute("SET fsync_mode = 'FULL'")
    def commit(rs):
        con.execute("BEGIN")
        con.executemany("INSERT INTO e VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)", rs)
        con.execute("COMMIT")
elif kind == "sqlite":
    import sqlite3
    con = sqlite3.connect(path, isolation_level=None)
    for pragma in ("journal_mode = WAL", "synchronous = FULL", "fullfsync = ON"):
        con.execute("PRAGMA " + pragma)
    def commit(rs):
        con.execute("BEGIN")
        con.executemany("INSERT INTO e VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            [(r[0].strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z", *r[1:7], int(r[7]), r[8]) for r in rs])
        con.execute("COMMIT")
elif kind == "chdb":
    from chdb import session
    con = session.Session(path)
    con.query("ALTER TABLE e MODIFY SETTING fsync_after_insert = 1, fsync_part_directory = 1")
    def commit(rs):
        values = ", ".join(f"({r[0].replace(tzinfo=utc).timestamp():.3f}, {r[1]}, 'US', 'view', 'web', NULL, 42, false, '/p/1')" for r in rs)
        con.query("INSERT INTO e VALUES " + values)
print("ready", flush=True)
times, k = [], 0
start = time.time()
deadline = start + secs
while True:
    at = start + len(times) / rate if rate else start
    if at >= deadline:
        break
    time.sleep(max(0.0, at - time.time()))
    if time.time() >= deadline:
        break
    commit(rows(k))
    k += batch
    times.append(time.time())
print(json.dumps({"commit_times": times}))
"""

READER = """
import json, statistics, sys, time
sys.path.insert(0, sys.argv[4])
import compare
kind, store, secs = sys.argv[1], sys.argv[2], float(sys.argv[3])
e = {"duckdb": compare.DuckDB, "chdb": compare.ChDB, "sqlite": compare.SQLite}[kind](store)
start = time.time()
try:
    con = e.connect()
    times = []
    deadline = start + secs
    while time.time() < deadline:
        s = time.perf_counter()
        e.query(con, compare.CONCURRENT_SQL)
        times.append((time.perf_counter() - s) * 1000)
except Exception as ex:
    print(json.dumps({"error": str(ex).splitlines()[0]}))
    sys.exit(0)
print(json.dumps({"queries": len(times), "median_ms": statistics.median(times), "start": start, "end": time.time()}))
"""

STORE_FILES = {"columnardb": "cdb", "duckdb": "duck.db", "chdb": "chdb", "sqlite": "lite.db"}


def last_line(text):
    lines = text.strip().splitlines()
    return lines[-1] if lines else ""


def last_json(text):
    lines = text.strip().splitlines()
    return json.loads(lines[-1]) if lines else None


def read_during_writes(args, work, name, batch, rate, source, cdbbench=None, writer_env=None):
    """One process commits batch rows at a time, at most rate commits per
    second when rate is not 0, to a copy of the store while a second
    process queries it. A writer that fails, or commits nothing while the
    reader runs, makes the result a failure, never a timing. cdbbench and
    writer_env replace columnardb's writer binary and add to its
    environment."""
    here = os.path.dirname(os.path.abspath(__file__))
    d = os.path.join(work, "concurrent", name)
    remove(d)
    os.makedirs(d)
    store = os.path.join(d, STORE_FILES[name])
    try:
        if os.path.isdir(source):
            # chDB's store links metadata and data to store/ with relative
            # symlinks; copies of their targets would not be recognised.
            shutil.copytree(source, store, symlinks=True)
        else:
            shutil.copyfile(source, store)
        if name == "columnardb":
            writer = [cdbbench or args.cdbbench, "append", "-d", store, "-batch", str(batch), "-for", f"{CONCURRENT_SECS + 2}s", "-rate", str(rate)]
            reader = [args.cdbbench, "reader", "-d", store, "-sql", CONCURRENT_SQL, "-for", f"{CONCURRENT_SECS}s"]
        else:
            writer = [sys.executable, "-c", WRITER, name, store, str(batch), str(CONCURRENT_SECS + 2), str(rate)]
            reader = [sys.executable, "-c", READER, name, d, str(CONCURRENT_SECS), here]
        env = dict(os.environ, **writer_env) if writer_env else None
        w = subprocess.Popen(writer, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=env)
        if w.stdout.readline().strip() != "ready":
            _, err = w.communicate()
            return {"error": f"writer exited with status {w.returncode} before it was ready: {last_line(err)}"}
        r = subprocess.run(reader, capture_output=True, text=True)
        out, err = w.communicate()
        if w.returncode != 0:
            return {"error": f"writer exited with status {w.returncode}: {last_line(err)}"}
        m = last_json(r.stdout)
        if r.returncode != 0 or m is None:
            return {"error": f"reader exited with status {r.returncode}: {last_line(r.stderr)}"}
        if "error" in m:
            return {"error": m["error"]}
        commits = [t for t in last_json(out)["commit_times"] if m["start"] <= t <= m["end"]]
        if not commits:
            return {"error": "the writer committed nothing while the reader ran"}
        return {"queries": m["queries"], "median_ms": m["median_ms"], "commits": len(commits), "rows": len(commits) * batch,
                "window_s": m["end"] - m["start"], "window": [m["start"], m["end"]]}
    finally:
        remove(d)


def concurrent(args, work, cdb_dir, rate):
    """A second process reads while the first one writes, for every selected
    engine and batch size, on copies of the stores this run loaded; keys
    are "engine/batch"."""
    sources = {"columnardb": cdb_dir, "duckdb": os.path.join(work, "duck.db"), "chdb": os.path.join(work, "chdb"), "sqlite": os.path.join(work, "lite.db")}
    out = {}
    for name in [e for e in args.engines.split(",") if e in sources]:
        for batch in CONCURRENT_BATCHES:
            print(f"concurrent: {name}, {batch} rows per commit, rate {rate or 'unthrottled'}", file=sys.stderr)
            out[f"{name}/{batch}"] = read_during_writes(args, work, name, batch, rate, sources[name])
    return out


def sync_site(store, path):
    """Names the step a logged sync belongs to, from the path it synced."""
    if path.startswith("wal log"):
        return "WAL file"
    if path.endswith(".seg"):
        return "segment file"
    sites = {
        os.path.join(store, "segments"): "segments directory",
        os.path.join(store, "wal"): "WAL directory",
        os.path.join(store, "manifest.json"): "manifest file",
        store: "store directory (manifest rename)",
    }
    return sites.get(path, os.path.relpath(path, store))


def sync_summary(log, store, window, commits):
    """Per site, over the syncs that started in the reader's window: their
    latency, every error they returned, and per_commit, their count over
    the commits that completed in the window. That ratio is an estimate:
    a commit's syncs can start before the window it completes in."""
    by_site = {}
    for line in open(log):
        start_ns, path, ns, err = line.rstrip("\n").split("\t")
        if window[0] <= int(start_ns) / 1e9 <= window[1]:
            by_site.setdefault(sync_site(store, path), []).append((int(ns) / 1e6, err))
    out = {}
    for site, syncs in by_site.items():
        ms = [m for m, _ in syncs]
        errors = sorted({e for _, e in syncs if e != "<nil>"})
        out[site] = {"syncs": len(ms), "per_commit": len(ms) / commits, "median_ms": statistics.median(ms),
                     "mean_ms": statistics.fmean(ms), "max_ms": max(ms), "errors": errors}
    return out


def commit_syncs(args, work, cdb_dir):
    """Repeats columnardb's unthrottled 1-row concurrent run with a writer
    built from bench/patches/synctimes.patch, which logs every sync it
    issues, and times each sync of a commit by the step it belongs to."""
    log = os.path.join(work, "synctimes.log")
    remove(log)
    # The writer logs the paths as read_during_writes names them.
    store = os.path.join(work, "concurrent", "columnardb", STORE_FILES["columnardb"])
    try:
        r = read_during_writes(args, work, "columnardb", 1, 0, cdb_dir, cdbbench=args.cdbbench_synctimes,
                               writer_env={"COLUMNARDB_SYNC_LOG": log})
        if "error" in r:
            return r
        sites = sync_summary(log, store, r["window"], r["commits"])
    finally:
        remove(log)
    per_commit = sum(s["mean_ms"] * s["per_commit"] for s in sites.values())
    return {"commits": r["commits"], "window_s": r["window_s"], "queries": r["queries"], "median_ms": r["median_ms"],
            "sites": sites, "sync_ms_per_commit": per_commit, "ms_per_commit": r["window_s"] * 1000 / r["commits"]}


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--csv", required=True)
    p.add_argument("--work", required=True)
    p.add_argument("--columnar", required=True)
    p.add_argument("--cdbbench", required=True)
    p.add_argument("--reps", type=int, default=5)
    p.add_argument("--load-reps", type=int, default=5)
    p.add_argument("--inserts", type=int, default=100000, help="inserts per engine without a sync per commit")
    p.add_argument("--synced-inserts", type=int, default=3000, help="inserts per engine with a sync per commit")
    p.add_argument("--chdb-inserts", type=int, default=2000)
    p.add_argument("--engines", default="columnardb,duckdb,chdb,sqlite")
    p.add_argument("--out", required=True)
    p.add_argument("--fsyncprobe", help="the bench/fsyncprobe binary; measured when given")
    p.add_argument("--revision", default="unknown", help="the columnardb revision that was built")
    p.add_argument("--cdbbench-synctimes", help="cdbbench built with bench/patches/synctimes.patch; times each commit's syncs when given")
    args = p.parse_args()
    os.makedirs(args.work, exist_ok=True)
    engines = args.engines.split(",")
    results = {
        "rows": sum(1 for _ in open(args.csv)) - 1,
        "reps": args.reps,
        "load_reps": args.load_reps,
        "loadavg_before": os.getloadavg(),
        "environment": environment(args),
        "engines": {},
    }

    classes = {"duckdb": DuckDB, "chdb": ChDB, "sqlite": SQLite}
    instances = {n: classes[n](args.work) for n in engines if n in classes}
    cdb_dir = os.path.join(args.work, "cdb") if "columnardb" in engines else None
    loaders = {}
    for name in engines:
        if name == "columnardb":
            loaders[name] = (lambda: remove(cdb_dir), lambda: load_columnardb(args, cdb_dir))
        else:
            loaders[name] = (instances[name].clear, lambda e=instances[name]: e.load(args.csv))
    results["engines"] = timed_loads(loaders, args.load_reps)
    for name, r in results["engines"].items():
        r.update({"bytes": allocated(r.pop("path"))} if name == "columnardb" else instances[name].store_bytes())
        r["load_durability"] = COLUMNARDB_LOAD_DURABILITY if name == "columnardb" else instances[name].load_durability()
        print(f"querying {name}", file=sys.stderr)
        if name == "columnardb":
            r.update(query_columnardb(args, cdb_dir))
        else:
            r.update(query_engine(instances[name], args))

    if args.fsyncprobe:
        probe = subprocess.run([args.fsyncprobe, "-path", os.path.join(args.work, "fsyncprobe.bin")], check=True, capture_output=True, text=True)
        results["fsync_probe"] = [json.loads(line) for line in probe.stdout.splitlines()]

    results["inserts"] = {level: {} for level in INSERT_LEVELS}
    for level in INSERT_LEVELS:
        for name in engines:
            n = args.inserts if level == "process" else args.synced_inserts
            if name == "chdb":
                n = min(n, args.chdb_inserts)
            print(f"inserts: {name}, {level}", file=sys.stderr)
            if name == "columnardb":
                results["inserts"][level][name] = inserts_columnardb(args, n, level)
            else:
                results["inserts"][level][name] = instances[name].inserts(args.work, n, level)

    for name in engines:
        results["engines"][name]["open_ms"] = cold_open(name, args, args.work, cdb_dir)

    if engines:
        results["concurrent"] = concurrent(args, args.work, cdb_dir, 0)
        results["concurrent_throttled"] = concurrent(args, args.work, cdb_dir, CONCURRENT_RATE)
        results.update(concurrent_sql=CONCURRENT_SQL, concurrent_secs=CONCURRENT_SECS, concurrent_batches=CONCURRENT_BATCHES,
                       concurrent_durability=CONCURRENT_DURABILITY, concurrent_rate=CONCURRENT_RATE)
        if args.cdbbench_synctimes and cdb_dir:
            print("commit syncs: columnardb, 1 row per commit", file=sys.stderr)
            results["commit_syncs"] = commit_syncs(args, args.work, cdb_dir)

    check_results(results["engines"])
    results["loadavg_after"] = os.getloadavg()
    json.dump(recordable(results, args.work), open(args.out, "w"), indent=1, default=str)
    print(f"wrote {args.out}", file=sys.stderr)


if __name__ == "__main__":
    main()
