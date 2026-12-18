#!/bin/sh
# Reproduces the README benchmark: bench/run.sh [rows] [workdir]
# macOS only: the durability levels it compares are macOS's (F_FULLFSYNC,
# which Go's File.Sync issues there, and fsync(2), which there does not flush
# the drive's cache), and it reads the CPU's name with sysctl.
# Needs Go, sqlite3 and Python 3.12 or newer, the floor of the pinned NumPy;
# installs the pinned engines from requirements.txt into a venv in the work
# directory.
set -eu
if [ "$(uname -s)" != Darwin ]; then
	echo "bench runs on macOS only: its durability levels are macOS's (F_FULLFSYNC, and fsync(2) that does not flush the drive cache) and it reads the CPU with sysctl" >&2
	exit 1
fi
rows=${1:-5000000}
work=${2:-${TMPDIR:-/tmp}/columnardb-bench}
here=$(cd "$(dirname "$0")" && pwd)
mkdir -p "$work"
work=$(cd "$work" && pwd)
if [ ! -x "$work/venv/bin/python" ]; then
	python3 -m venv "$work/venv"
fi
"$work/venv/bin/python" -c 'import sys; sys.exit("bench needs Python 3.12 or newer" if sys.version_info < (3, 12) else 0)'
"$work/venv/bin/pip" install -q -r "$here/requirements.txt"
(cd "$here/.." && go build -o "$work/columnar" ./cmd/columnar)
(cd "$here/.." && go build -o "$work/cdbbench" ./bench/cdbbench)
(cd "$here/.." && go build -o "$work/gen" ./bench/gen)
(cd "$here/.." && go build -o "$work/fsyncprobe" ./bench/fsyncprobe)
"$here/build-patched.sh" "$here/patches/synctimes.patch" ./bench/cdbbench "$work/cdbbench-synctimes"
csv="$work/events-$rows.csv"
# A cached CSV is reused only with the header and every row; a new one is
# published by rename only after the generator succeeded.
if [ ! -f "$csv" ] || [ "$(wc -l < "$csv" | tr -d ' ')" -ne $((rows + 1)) ]; then
	"$work/gen" "$rows" > "$csv.tmp"
	mv "$csv.tmp" "$csv"
fi
"$work/venv/bin/python" "$here/compare.py" --csv "$csv" --work "$work" \
	--columnar "$work/columnar" --cdbbench "$work/cdbbench" --fsyncprobe "$work/fsyncprobe" \
	--cdbbench-synctimes "$work/cdbbench-synctimes" \
	--revision "$(git -C "$here/.." describe --always --dirty 2>/dev/null || echo unknown)" --out "$work/results.json" ${BENCH_ARGS:-}
"$work/venv/bin/python" "$here/report.py" "$work/results.json"
