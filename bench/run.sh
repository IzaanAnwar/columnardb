#!/bin/sh
# Reproduces the README benchmark: bench/run.sh [rows] [workdir]
# Needs Go, sqlite3 and python3; installs duckdb and chdb into a venv.
set -eu
rows=${1:-5000000}
work=${2:-${TMPDIR:-/tmp}/columnardb-bench}
here=$(cd "$(dirname "$0")" && pwd)
mkdir -p "$work"
work=$(cd "$work" && pwd)
if [ ! -x "$work/venv/bin/python" ]; then
	python3 -m venv "$work/venv"
	"$work/venv/bin/pip" install -q duckdb chdb
fi
(cd "$here/.." && go build -o "$work/columnar" ./cmd/columnar)
(cd "$here/.." && go build -o "$work/cdbbench" ./bench/cdbbench)
(cd "$here/.." && go build -o "$work/gen" ./bench/gen)
if [ ! -s "$work/events-$rows.csv" ]; then
	"$work/gen" "$rows" > "$work/events-$rows.csv"
fi
"$work/venv/bin/python" "$here/compare.py" --csv "$work/events-$rows.csv" --work "$work" \
	--columnar "$work/columnar" --cdbbench "$work/cdbbench" --out "$work/results.json" ${BENCH_ARGS:-}
"$work/venv/bin/python" "$here/report.py" "$work/results.json"
