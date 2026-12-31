#!/bin/bash
# Compile the Windows version on Linux and make the download: one program that opens with a double
# click, in a zip, with its SHA-256. usage: packaging/windows.sh [folder for the result]
# Needs mingw-w64 (posix threads), cmake, nasm, perl, zip and the Rust target x86_64-pc-windows-gnu.
# Not signed: Windows warns the first time ("More info", then "Run anyway").
set -euo pipefail
cd "$(dirname "$0")/.."
target=x86_64-pc-windows-gnu
tool=x86_64-w64-mingw32
export CARGO_TARGET_X86_64_PC_WINDOWS_GNU_LINKER=$tool-gcc-posix
export CC_x86_64_pc_windows_gnu=$tool-gcc-posix CXX_x86_64_pc_windows_gnu=$tool-g++-posix AR_x86_64_pc_windows_gnu=$tool-ar
mkdir -p "${CARGO_TARGET_DIR:-target}"
built="$(cd "${CARGO_TARGET_DIR:-target}" && pwd)"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
# Without these the program carries the paths of this machine. The C compilers get theirs from a script
# of the same name, not from CFLAGS: OpenSSL writes its flags, and so the paths, into the program.
cargo="${CARGO_HOME:-$HOME/.cargo}"
export RUSTFLAGS="--remap-path-prefix=$HOME=/home --remap-path-prefix=$cargo=/cargo --remap-path-prefix=$PWD=/clearpipe --remap-path-prefix=$built=/build"
mkdir "$work/bin"
for c in $tool-gcc-posix $tool-g++-posix; do
    printf '#!/bin/sh\nexec "%s" "-ffile-prefix-map=%s=/home" "-ffile-prefix-map=%s=/cargo" "-ffile-prefix-map=%s=/clearpipe" "-ffile-prefix-map=%s=/build" "$@"\n' \
        "$(command -v $c)" "$HOME" "$cargo" "$PWD" "$built" > "$work/bin/$c"
    chmod +x "$work/bin/$c"
done
export PATH="$work/bin:$PATH"
# The icon, and what Windows shows under Properties, Details.
version="$(cargo metadata --no-deps --format-version 1 | grep -o '"name":"cli","version":"[^"]*"' | cut -d'"' -f8)"
cp packaging/icon.ico "$work/icon.ico"
cat > "$work/icon.rc" <<RC
1 ICON "icon.ico"
1 VERSIONINFO
FILEVERSION ${version//./,},0
PRODUCTVERSION ${version//./,},0
BEGIN
  BLOCK "StringFileInfo"
  BEGIN
    BLOCK "040904b0"
    BEGIN
      VALUE "FileDescription", "ClearPipe ETL"
      VALUE "ProductName", "ClearPipe ETL"
      VALUE "FileVersion", "$version"
      VALUE "ProductVersion", "$version"
      VALUE "LegalCopyright", "Apache-2.0"
    END
  END
  BLOCK "VarFileInfo"
  BEGIN
    VALUE "Translation", 0x409, 1200
  END
END
RC
(cd "$work" && $tool-windres icon.rc -O coff -o icon.o)
# CMake remembers the compiler script of the last build, which is gone by now.
find "$built/$target/release/build" -type d -path '*rdkafka-sys*/out/build' -prune -exec rm -rf {} + 2>/dev/null || true
cargo rustc --locked --release -p cli --bin clearpipe --target $target -- -C link-arg="$work/icon.o"
program="$built/$target/release/clearpipe.exe"
# With lto = "fat" the linker leaves 40 MB of symbols in, whatever Cargo.toml says about strip.
$tool-strip --strip-all "$program"
if strings -a "$program" | grep -F -e "$HOME/" -e "$cargo" -e "$PWD" -e "$built" -e "$work" | cut -c1-200 | head -5 | grep .; then
    echo "the program still names folders of this machine" >&2; exit 1
fi
# Anything that Windows does not have itself would be missing on the machine of the user.
extra="$($tool-objdump -p "$program" | awk '/DLL Name/ {print tolower($3)}' | grep -E '^(lib|vcruntime|msvcp|zlib|ssleay)' || true)"
if [ -n "$extra" ]; then echo "needs other files: $extra" >&2; exit 1; fi
# Windows moves the program in memory; an old linker then breaks every variable of a thread, and the program
# stops before it begins. Rust 1.101 and newer need binutils 2.44 (rust-lang/rust#168322). Wine does not show it.
if $tool-objdump -p "$program" | grep HIGHLOW > /dev/null; then
    echo "the program would not start on Windows: use Rust 1.100.1, or binutils 2.44 and newer" >&2; exit 1
fi
$tool-windres -J coff -O rc "$program" | grep ICON > /dev/null || { echo "the icon is not in the program" >&2; exit 1; }
mkdir -p "${1:-$built/packages}"
out="$(cd "${1:-$built/packages}" && pwd)"
cp "$program" "$work/ClearPipe ETL.exe"
# The licences of the program and of what is built into it go wherever the program goes.
for text in LICENSE NOTICE THIRD_PARTY_LICENSES.md; do
    from="../$text"
    [ -f "$from" ] || from="../public/etl/$text"
    [ -f "$from" ] || { echo "$text is missing; the download may not go out without it" >&2; exit 1; }
    cp "$from" "$work/$text"
done
zip="clearpipe-etl-$version-windows-x64.zip"
rm -f "$out/$zip"
(cd "$work" && zip -q -9 "$out/$zip" "ClearPipe ETL.exe" LICENSE NOTICE THIRD_PARTY_LICENSES.md)
(cd "$out" && sha256sum "$zip" > "$zip.sha256")
echo "$out/$zip"
