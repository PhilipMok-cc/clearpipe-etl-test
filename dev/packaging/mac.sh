#!/bin/bash
# Make the download for macOS: an app that opens with a double click, in a zip, with its SHA-256.
# usage: packaging/mac.sh [program] [folder for the result]
# Without a program it compiles one that does not carry the paths of this machine.
# Not signed by Apple: the person who downloads it has to allow it once in System Settings.
set -euo pipefail
here="$(cd "$(dirname "$0")/.." && pwd)"
out="${2:-$here/target/packages}"
if [ -n "${1:-}" ]; then
    program="$1"
else
    # Compilers write the paths of source files into the program, and OpenSSL the options it was built with.
    # So the libraries are read through a link outside the home folder, and Rust replaces the rest.
    link=/tmp/clearpipe-cargo
    ln -sfn "${CARGO_HOME:-$HOME/.cargo}" "$link"
    export CARGO_HOME="$link" CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-/tmp/clearpipe-build}"
    export RUSTFLAGS="--remap-path-prefix=$link=/cargo --remap-path-prefix=$here=/clearpipe --remap-path-prefix=$HOME=/home"
    # The oldest macOS that Rust supports on Apple silicon; otherwise the C parts want the system of this machine.
    export MACOSX_DEPLOYMENT_TARGET=11.0
    (cd "$here" && cargo build --locked --release -p cli)
    program="$CARGO_TARGET_DIR/release/clearpipe"
    if strings - "$program" | grep -F "$HOME/" | head -5 | grep .; then echo "the program still names folders of this machine" >&2; exit 1; fi
fi
version="$("$program" --version | awk '{print $2}')"
arch="$(lipo -archs "$program" | tr ' ' '-')"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
app="$work/ClearPipe ETL.app"
mkdir -p "$app/Contents/MacOS" "$app/Contents/Resources" "$out"
cp "$program" "$app/Contents/MacOS/clearpipe"
cp "$here/packaging/icon.icns" "$app/Contents/Resources/icon.icns"
# The licences of the program and of what is built into it go wherever the program goes: beside the
# app in the zip, and inside it for when only the app is kept.
for text in LICENSE NOTICE THIRD_PARTY_LICENSES.md; do
    from="$here/../$text"
    [ -f "$from" ] || from="$here/../public/etl/$text"
    [ -f "$from" ] || { echo "$text is missing; the download may not go out without it" >&2; exit 1; }
    cp "$from" "$work/$text"
    cp "$from" "$app/Contents/Resources/$text"
done
cat > "$app/Contents/Info.plist" <<PLIST
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0"><dict>
<key>CFBundleName</key><string>ClearPipe ETL</string>
<key>CFBundleIdentifier</key><string>clearpipe-etl</string>
<key>CFBundleIconFile</key><string>icon</string>
<key>CFBundleExecutable</key><string>clearpipe</string>
<key>CFBundlePackageType</key><string>APPL</string>
<key>CFBundleShortVersionString</key><string>$version</string>
<key>CFBundleVersion</key><string>$version</string>
<key>LSMinimumSystemVersion</key><string>11.0</string>
<key>LSUIElement</key><true/>
</dict></plist>
PLIST
# Without at least this, Apple silicon does not start it at all.
codesign --force --sign - "$app"
zip="$out/clearpipe-etl-$version-macos-$arch.zip"
rm -f "$zip"
# Without the extra files that macOS keeps for its own attributes.
ditto -c -k --norsrc --noextattr "$work" "$zip"
(cd "$out" && shasum -a 256 "$(basename "$zip")" > "$(basename "$zip").sha256")
echo "$zip"
