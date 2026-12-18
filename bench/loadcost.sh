#!/bin/sh
# Measures where columnardb's load time goes: bench/loadcost.sh [rows] [workdir]
# Uses the venv and CSV that bench/run.sh leaves in the work directory; macOS
# only, like bench/run.sh.
set -eu
if [ "$(uname -s)" != Darwin ]; then
	echo "bench runs on macOS only: its durability levels are macOS's (F_FULLFSYNC, and fsync(2) that does not flush the drive cache) and it reads the CPU with sysctl" >&2
	exit 1
fi
rows=${1:-5000000}
work=${2:-${TMPDIR:-/tmp}/columnardb-bench}
here=$(cd "$(dirname "$0")" && pwd)
work=$(cd "$work" && pwd)
csv="$work/events-$rows.csv"
[ -f "$csv" ] || { echo "no $csv: run bench/run.sh $rows $work first" >&2; exit 1; }
(cd "$here/.." && go build -o "$work/columnar" ./cmd/columnar)
"$here/build-patched.sh" "$here/patches/nosync.patch" ./cmd/columnar "$work/columnar-nosync"
"$here/build-patched.sh" "$here/patches/cpuprofile.patch" ./cmd/columnar "$work/columnar-cpuprofile"
"$work/venv/bin/python" "$here/loadcost.py" --csv "$csv" --work "$work/loadcost" \
	--columnar "$work/columnar" --columnar-nosync "$work/columnar-nosync" --columnar-cpuprofile "$work/columnar-cpuprofile" \
	--revision "$(git -C "$here/.." describe --always --dirty 2>/dev/null || echo unknown)" \
	--profile "$work/import.pprof" --out "$work/loadcost.json" ${LOADCOST_ARGS:-}
