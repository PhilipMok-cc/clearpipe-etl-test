#!/usr/bin/env bash
# Install as somebody does it, twice, then with the program open, without GitHub's answer, and remove it.
# Only for the machines of GitHub: it installs for the account that runs it.
set -euo pipefail
[ "${GITHUB_ACTIONS:-}" = true ] || { echo "only for the machines of GitHub" >&2; exit 1; }
script="$(cd "$(dirname "$0")/.." && pwd)/install.sh"
work="$(mktemp -d)"
folder="$HOME/.local/share/clearpipe-etl" command="$HOME/.local/bin/clearpipe"
refused() { if sh "$script" > "$work/said" 2>&1; then echo "not refused: $1" >&2; exit 1; fi; tail -1 "$work/said"; grep -qF "$1" "$work/said"; }
for time in first second; do echo "== the $time time"; sh < "$script"; "$command" --version; done
echo "== while the program is open"
"$command" ui --port 7499 --home "$work/home" > /dev/null 2>&1 & open=$!
sleep 3; kill -0 "$open"
sh "$script" > /dev/null 2>&1; "$command" --version; kill "$open"
echo "== when GitHub does not answer"
mkdir "$work/bin"; printf '#!/bin/sh\nexit 22\n' > "$work/bin/curl"; chmod +x "$work/bin/curl"
PATH="$work/bin:$PATH" refused "60 questions an hour"
"$command" --version
echo "== remove"
rm -rf "$folder" "$command"
[ -z "$(find "$HOME/.local/share" -maxdepth 1 -name '*clearpipe*')" ]
echo "== a folder of somebody else"
mkdir "$folder"; refused "was not made by this script"
echo "== all right"
