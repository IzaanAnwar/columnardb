"""Checks how recorded error messages are cleaned: python3 -B bench/test_clean.py"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import compare  # noqa: E402

WORK = "/Volumes/Review Example/w"
HOME = "/Users/Jane Doe"
DUCKDB_LOCK = (
    'IO Error: Could not set lock on file "{}/concurrent/duckdb/duck.db": Conflicting lock is held in '
    "/Applications/Py Thon.app/Contents/MacOS/Python (PID 50959) by user jane. "
    "See also https://duckdb.org/docs/current/connect/concurrency"
)

CASES = [
    ("DuckDB's lock holder becomes another process",
     DUCKDB_LOCK.format(WORK),
     DUCKDB_LOCK.format("<work>").replace(
         "held in /Applications/Py Thon.app/Contents/MacOS/Python (PID 50959) by user jane", "held by another process")),
    ("an error code after 'by user' stays",
     "DB::Exception: Query was cancelled by user (QUERY_WAS_CANCELLED)",
     "DB::Exception: Query was cancelled by user (QUERY_WAS_CANCELLED)"),
    ("a work path with spaces",
     f"[Errno 2] No such file or directory: '{WORK}/demo.db'",
     "[Errno 2] No such file or directory: '<work>/demo.db'"),
    ("a home path with spaces",
     f"cannot open {HOME}/data/x.db: permission denied",
     "cannot open ~/data/x.db: permission denied"),
    ("a sibling directory that shares the home prefix stays",
     f"cannot open {HOME} Backup/demo.db; tried {HOME}",
     f"cannot open {HOME} Backup/demo.db; tried ~"),
    ("a message without paths is unchanged",
     "the writer committed nothing while the reader ran",
     "the writer committed nothing while the reader ran"),
]


def main():
    os.environ["HOME"] = HOME
    failed = 0
    for name, text, want in CASES:
        got = compare.recordable({"concurrent": {"x": {"error": text}}}, WORK)["concurrent"]["x"]["error"]
        if got != want:
            failed += 1
            print(f"FAIL {name}\n  got  {got}\n  want {want}")
    print(f"{len(CASES) - failed} of {len(CASES)} passed")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
