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
if [ "$(uname -s)" = Darwin ]; then
  arch="$(uname -m)"
  if [ "$arch" = arm64 ]; then zig_arch=aarch64; else zig_arch="$arch"; fi
  "${ZIG:-zig}" build-obj backend.zig -O ReleaseSafe -target "${zig_arch}-macos.13.0" -lc -fcompiler-rt -fstrip -femit-bin="$obj"
  "${CC:-cc}" -mmacosx-version-min=13.0 "$obj" -lsqlite3 -o "$bin"
  codesign --force --sign - --identifier io.github.2fa0.agy-desktop-status "$bin"
else
  "${ZIG:-zig}" build-obj backend.zig -O ReleaseSafe -lc -fcompiler-rt -fstrip -femit-bin="$obj"
  "${CC:-cc}" "$obj" -lsqlite3 -o "$bin"
fi
install -m 755 "$bin" sidecars/status/agy-desktop-backend.new
mv -f sidecars/status/agy-desktop-backend.new sidecars/status/agy-desktop-backend
if [ "$(uname -s)" = Darwin ] && [ -x ./macos-notch/build.sh ]; then
  ./macos-notch/build.sh
fi
