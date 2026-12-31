#!/bin/sh
# Installs ClearPipe ETL for the user who runs it: macOS on Apple silicon, and Linux x64 with glibc 2.28 or newer.
#
#     curl -fsSL https://raw.githubusercontent.com/PhilipMok-cc/clearpipe-etl/main/install.sh | sh
#
# It downloads the newest release from GitHub, compares its SHA-256 with the one that GitHub shows, and puts the program
# in ~/.local. It needs no sudo and changes no settings of your shell. Run it again to update.
#
#     CLEARPIPE_VERSION=0.2.0     this version instead of the newest one
#     CLEARPIPE_PREFIX=/some/dir  instead of ~/.local
set -eu

repo="PhilipMok-cc/clearpipe-etl"
api="https://api.github.com/repos/$repo/releases"
page="https://github.com/$repo/releases"

stop() { echo "clearpipe: $*" >&2; exit 1; }
need() { command -v "$1" > /dev/null 2>&1 || stop "this needs the command '$1'"; }

# Everything is in a function, so half a download of this file does nothing.
main() {
    system="$(uname -s)" machine="$(uname -m)"
    # A terminal under Rosetta says x86_64 on Apple silicon too.
    if [ "$system" = Darwin ] && [ "$(sysctl -n hw.optional.arm64 2> /dev/null || true)" = 1 ]; then machine=arm64; fi
    case "$system $machine" in
        "Darwin arm64") end="macos-arm64.zip"; need unzip ;;
        "Darwin "*) stop "there is no download for Intel Macs. Build it from source: https://github.com/$repo#build-it-yourself" ;;
        "Linux x86_64")
            end="linux-x64.tar.gz"; need tar
            glibc="$(getconf GNU_LIBC_VERSION 2> /dev/null | awk '{print $2}' || true)"
            [ -n "$glibc" ] || stop "this Linux has no glibc (Alpine, for example), and the program needs glibc 2.28 or newer"
            echo "$glibc" | awk -F. '{exit !($1 > 2 || $1 == 2 && $2 >= 28)}' || stop "this Linux has glibc $glibc, and the program needs 2.28 or newer" ;;
        "Linux "*) stop "there is no download for Linux on $machine, only for x64" ;;
        *) stop "there is no download for $system here. On Windows use PowerShell: irm https://raw.githubusercontent.com/$repo/main/install.ps1 | iex" ;;
    esac
    need curl; need awk
    if command -v sha256sum > /dev/null 2>&1; then sum=sha256sum; else need shasum; sum="shasum -a 256"; fi
    [ -n "${CLEARPIPE_PREFIX:-${HOME:-}}" ] || stop "HOME is not set; say where with CLEARPIPE_PREFIX"
    prefix="${CLEARPIPE_PREFIX:-$HOME/.local}"
    case "$prefix" in /*) ;; *) stop "CLEARPIPE_PREFIX must be a full path" ;; esac
    folder="$prefix/share/clearpipe-etl" command="$prefix/bin/clearpipe"
    # Only what this script made is replaced.
    if [ -e "$command" ] || [ -L "$command" ]; then
        case "$(readlink "$command" || true)" in "$folder"/*) ;; *) stop "$command exists already and was not made by this script" ;; esac
    fi
    if [ -e "$folder" ] && [ ! -f "$folder/.installed" ]; then stop "$folder exists already and was not made by this script"; fi

    # The list also has early versions, which releases/latest leaves out.
    if [ -n "${CLEARPIPE_VERSION:-}" ]; then from="$api/tags/v${CLEARPIPE_VERSION#v}"; else from="$api?per_page=10"; fi
    list="$(curl -fsSL "$from")" || stop "GitHub did not answer for $from. It allows 60 questions an hour from one address. You can download by hand: $page"
    found="$(printf '%s\n' "$list" | tr ',{' '\n\n' | awk -F'"' -v end="-$end" '
        /^ *"digest":/ { digest = $4 }
        /^ *"browser_download_url":/ { if (substr($4, length($4) - length(end) + 1) == end) { print digest, $4; exit } digest = "" }')"
    wanted="${found%% *}" url="${found#* }"
    [ -n "$found" ] || stop "no download for this machine at $page"
    case "$url" in "$page/download/"*) ;; *) stop "unexpected address: $url" ;; esac
    case "$wanted" in sha256:*) wanted="${wanted#sha256:}" ;; *) stop "GitHub shows no SHA-256 for $url" ;; esac

    mkdir -p "$prefix/share" "$prefix/bin"
    work="$(mktemp -d "$prefix/share/.clearpipe-etl.XXXXXX")"
    trap 'rm -rf "$work"' EXIT
    trap 'exit 1' HUP INT TERM
    echo "Downloading ${url##*/}"
    curl -fL --progress-bar -o "$work/download" "$url" || stop "the download failed: $url"
    got="$($sum "$work/download" | awk '{print $1}')"
    [ "$got" = "$wanted" ] || stop "the SHA-256 of the download is $got, and GitHub shows $wanted. Nothing was installed"

    mkdir "$work/new"
    case "$end" in
        *.zip) unzip -q "$work/download" -d "$work/new"; program="ClearPipe ETL.app/Contents/MacOS/clearpipe" ;;
        *) tar -xzf "$work/download" -C "$work/new" --strip-components 1; program="clearpipe" ;;
    esac
    version="$("$work/new/$program" --version)" || stop "the program does not start on this machine. Nothing was installed"
    touch "$work/new/.installed"
    if [ -e "$folder" ]; then mv "$folder" "$work/old"; fi
    mv "$work/new" "$folder"
    ln -sfn "$folder/$program" "$command"

    echo
    echo "Installed: $version"
    case ":$PATH:" in
        *":$prefix/bin:"*) run=clearpipe ;;
        *) run="\"$command\""; echo "$prefix/bin is not in your PATH. To type only 'clearpipe', add it: export PATH=\"$prefix/bin:\$PATH\"" ;;
    esac
    echo
    echo "  Open the pages:   $run ui"
    echo "  Guide for an AI:  $run guide"
    echo "  Remove it:        rm -rf \"$folder\" \"$command\""
    echo
    echo "Removing it leaves your projects alone."
}

main
