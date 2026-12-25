#!/bin/sh
set -eu
cd "$(dirname "$0")"
# Mirror the monorepo VERSION when built inside agy-vitals; in the standalone
# repository, VERSION already lives at the repository root.
if [ -f ../VERSION ]; then
  cp ../VERSION VERSION
fi
build_tmp=$(mktemp -d "${TMPDIR:-/tmp}/agy-desktop-backend.XXXXXX")
obj="$build_tmp/backend.o"
bin="$build_tmp/backend"
trap 'rm -rf "$build_tmp"' EXIT
"${ZIG:-zig}" build-obj backend.zig -O ReleaseSafe -lc -fcompiler-rt -fstrip -femit-bin="$obj"
"${CC:-cc}" "$obj" -lsqlite3 -o "$bin"
if [ "$(uname -s)" = Darwin ]; then
  codesign --force --sign - --identifier io.github.2fa0.agy-desktop-status "$bin"
fi
install -m 755 "$bin" sidecars/status/agy-desktop-backend.new
mv -f sidecars/status/agy-desktop-backend.new sidecars/status/agy-desktop-backend
if [ "$(uname -s)" = Darwin ] && [ -x ./macos-notch/build.sh ]; then
  ./macos-notch/build.sh
fi
