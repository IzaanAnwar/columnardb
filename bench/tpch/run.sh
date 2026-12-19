#!/bin/sh
# Checks and times the TPC-H queries against DuckDB:
# bench/tpch/run.sh [scale-factor] [workdir] [tpch.py flags...]
# Needs Go and Python 3; installs DuckDB from requirements.txt into a venv
# in the work directory, which also keeps the datastores (about 0.7 GB per
# unit of scale factor) between runs.
set -eu
sf=${1:-1}
work=${2:-${TMPDIR:-/tmp}/columnardb-tpch}
[ $# -gt 2 ] && shift 2 || set --
here=$(cd "$(dirname "$0")" && pwd)
mkdir -p "$work"
work=$(cd "$work" && pwd)
if [ ! -x "$work/venv/bin/python" ]; then
	python3 -m venv "$work/venv"
fi
"$work/venv/bin/pip" install -q -r "$here/requirements.txt"
(cd "$here/../.." && go build -o "$work/columnar" ./cmd/columnar)
(cd "$here/../.." && go build -o "$work/cdbbench" ./bench/cdbbench)
"$work/venv/bin/python" "$here/tpch.py" --sf "$sf" --work "$work" \
	--columnar "$work/columnar" --cdbbench "$work/cdbbench" "$@"
