#!/bin/sh
# Builds a measuring variant of this tree without changing the checkout:
# bench/build-patched.sh PATCH PACKAGE OUT copies the working tree, applies
# PATCH (one of bench/patches) to the copy and builds PACKAGE there to OUT.
set -eu
[ $# -eq 3 ] || { echo "usage: bench/build-patched.sh PATCH PACKAGE OUT" >&2; exit 2; }
patch=$(cd "$(dirname "$1")" && pwd)/$(basename "$1")
out=$(cd "$(dirname "$3")" && pwd)/$(basename "$3")
root=$(cd "$(dirname "$0")/.." && pwd)
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
(cd "$root" && tar --exclude=./.git -cf - .) | (cd "$tmp" && tar -xf -)
(cd "$tmp" && patch -p1 -s --forward < "$patch" && go build -o "$out" "$2")
