#!/bin/bash
# Compile the version for Linux servers and make the download: one program and its licences in a
# tar.gz, with its SHA-256. usage: packaging/linux.sh [folder for the result]
# It runs with glibc 2.28 and newer: RHEL 8, Debian 10, Ubuntu 20.04. A compiler asks for the glibc of
# its own machine, so Zig is the C compiler here, which can aim at an older one.
# Needs cmake, perl, and:  pip install ziglang==0.17.1 cargo-zigbuild==0.25.1
set -euo pipefail
cd "$(dirname "$0")/.."
target=x86_64-unknown-linux-gnu
glibc=2.28
mkdir -p "${CARGO_TARGET_DIR:-target}"
built="$(cd "${CARGO_TARGET_DIR:-target}" && pwd)"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
# Without these the program carries the paths of this machine. The C compilers get theirs from a script,
# not from CFLAGS: OpenSSL writes its flags, and so the paths, into the program.
cargo="${CARGO_HOME:-$HOME/.cargo}"
export RUSTFLAGS="--remap-path-prefix=$HOME=/home --remap-path-prefix=$cargo=/cargo --remap-path-prefix=$PWD=/clearpipe --remap-path-prefix=$built=/build"
mkdir "$work/bin"
zigbuild="$(command -v cargo-zigbuild)" || { echo "cargo-zigbuild is missing; see the top of this file" >&2; exit 1; }
for c in cc c++; do
    printf '#!/bin/sh\nexec "%s" zig %s -- -target x86_64-linux-gnu.%s -fno-sanitize=all "$@" "-ffile-prefix-map=%s=/home" "-ffile-prefix-map=%s=/cargo" "-ffile-prefix-map=%s=/clearpipe" "-ffile-prefix-map=%s=/build"\n' \
        "$zigbuild" "$c" "$glibc" "$HOME" "$cargo" "$PWD" "$built" > "$work/bin/clearpipe-$c"
    chmod +x "$work/bin/clearpipe-$c"
done
export PATH="$work/bin:$PATH"
export CC_x86_64_unknown_linux_gnu=clearpipe-cc CXX_x86_64_unknown_linux_gnu=clearpipe-c++
# The Kafka library has its own configure, which only looks at these.
export CC=clearpipe-cc CXX=clearpipe-c++
cargo zigbuild --locked --release -p cli --target "$target.$glibc"
program="$built/$target/release/clearpipe"
if strings -a "$program" | grep -F -e "$HOME/" -e "$cargo" -e "$PWD" -e "$built" -e "$work" | cut -c1-200 | head -5 | grep .; then
    echo "the program still names folders of this machine" >&2; exit 1
fi
# Only what every Linux has, and nothing newer than promised above.
extra="$(objdump -p "$program" | awk '/NEEDED/ {print $2}' | grep -vE '^(libc|libm|libdl|libpthread|librt|libgcc_s|ld-linux-x86-64)\.so' || true)"
if [ -n "$extra" ]; then echo "needs other files: $extra" >&2; exit 1; fi
newest="$(objdump -T "$program" | grep -o 'GLIBC_[0-9.]*' | sort -uV | tail -1)"
if [ "$(printf '%s\n' "GLIBC_$glibc" "$newest" | sort -V | tail -1)" != "GLIBC_$glibc" ]; then echo "needs $newest" >&2; exit 1; fi
version="$(cargo metadata --no-deps --format-version 1 | grep -o '"name":"cli","version":"[^"]*"' | cut -d'"' -f8)"
mkdir -p "${1:-$built/packages}"
out="$(cd "${1:-$built/packages}" && pwd)"
name="clearpipe-etl-$version-linux-x64"
mkdir "$work/$name"
install -m 755 "$program" "$work/$name/clearpipe"
# The licences of the program and of what is built into it go wherever the program goes.
for text in LICENSE NOTICE THIRD_PARTY_LICENSES.md; do
    from="../$text"
    [ -f "$from" ] || from="../public/etl/$text"
    [ -f "$from" ] || { echo "$text is missing; the download may not go out without it" >&2; exit 1; }
    install -m 644 "$from" "$work/$name/$text"
done
# Without the name of the account that packed it.
tar -C "$work" --owner=0 --group=0 --numeric-owner -cf - "$name" | gzip -9n > "$out/$name.tar.gz"
(cd "$out" && sha256sum "$name.tar.gz" > "$name.tar.gz.sha256")
echo "$out/$name.tar.gz needs $newest"
