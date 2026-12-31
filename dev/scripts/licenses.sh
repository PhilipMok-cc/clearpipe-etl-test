#!/bin/sh
# Write THIRD_PARTY_LICENSES.md: every crate in the program, with the text of its licence.
# Run it after a dependency was added or updated. It needs cargo-about:
#   cargo install --locked --features cli cargo-about
# It fails when a crate has a licence that about.toml does not accept.
# The table of C libraries at the top is in scripts/licenses.hbs and is written by hand: when
# libgit2-sys, rdkafka-sys, openssl-src, libsqlite3-sys, zstd-sys, libz-sys, liblzma-sys, aws-lc-sys
# or ring is updated, read the licence files inside that crate again and correct the table.
set -eu
cd "$(dirname "$0")/.."
if ! cargo about --version >/dev/null 2>&1; then
    echo "cargo-about is missing; install it with: cargo install --locked --features cli cargo-about" >&2
    exit 1
fi
cargo about generate --locked --fail -o ../THIRD_PARTY_LICENSES.md scripts/licenses.hbs
echo "written: THIRD_PARTY_LICENSES.md"
