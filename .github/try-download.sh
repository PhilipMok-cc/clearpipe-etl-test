#!/usr/bin/env bash
# Try a download as somebody gets it: compare its SHA-256, unpack it, run pipelines with it, and open it
# without a command, as a double click does. usage: .github/try-download.sh FILE
# Only for the machines of GitHub: it makes the home folder of ClearPipe in the account that runs it.
set -euo pipefail
[ "${GITHUB_ACTIONS:-}" = true ] || { echo "only for the machines of GitHub" >&2; exit 1; }
root="$(cd "$(dirname "$0")/.." && pwd)"
file="$(cd "$(dirname "$1")" && pwd)/$(basename "$1")"
work="$(mktemp -d)"

echo "== $(basename "$file")"
cd "$(dirname "$file")"
if command -v sha256sum > /dev/null; then sha256sum -c "$file.sha256"; else shasum -a 256 -c "$file.sha256"; fi
case "$file" in
    *.tar.gz) tar -xzf "$file" -C "$work"; program="$(echo "$work"/*/clearpipe)" ;;
    *macos*) ditto -x -k "$file" "$work"; app="$work/ClearPipe ETL.app"; program="$app/Contents/MacOS/clearpipe"
        codesign --verify --strict "$app" ;;
    *windows*) powershell -NoProfile -Command "Expand-Archive -LiteralPath '$(cygpath -w "$file")' -DestinationPath '$(cygpath -w "$work")'"; program="$work/ClearPipe ETL.exe" ;;
    *) echo "what is $file?" >&2; exit 1 ;;
esac
echo "download $(wc -c < "$file") bytes, program $(wc -c < "$program") bytes"
for text in LICENSE NOTICE THIRD_PARTY_LICENSES.md; do
    [ -n "$(find "$work" -name "$text")" ] || { echo "$text is missing" >&2; exit 1; }
done
wanted="clearpipe $(sed -n 's/^version = "\(.*\)"/\1/p' "$root/dev/Cargo.toml" | head -1)"
said="$("$program" --version | tr -d '\r' | head -1)"
echo "$said"
case "$said" in "$wanted"*) ;; *) echo "expected $wanted" >&2; exit 1 ;; esac

echo "== pipelines"
must() { "$program" "$@" > "$work/said" 2>&1 || { cat "$work/said"; exit 1; }; }
cp -R "$root/demo" "$work/demo"
mkdir -p "$work/demo/docs"
cp -R "$root/docs/ai" "$work/demo/docs/"
cd "$work/demo"
if [[ "$file" = *windows* ]]; then
    # The whole guide has an external script, which is not supported on Windows.
    for f in flow nodes windows nodes-more waterfall formats subflow; do
        for step in validate lint test; do must $step "docs/ai/$f.md"; done
        must run "docs/ai/$f.md" -p biz_date=2026-12-22
        echo "ok    $f.md: validate, lint, test, run"
    done
else
    "$root/docs/ai/check.sh" "$program" > "$work/said" 2>&1 || { cat "$work/said"; exit 1; }
    tail -1 "$work/said"
fi
# A dimension with its history: it locks its folder, which is different on each system.
for day in 2026-12-22 2026-12-23; do must run pipelines/bank_phase2_demo.pipe.md -p biz_date=$day; done
[ -s data/out/dim_cust_scd2/active.parquet ] || { echo "the runs wrote no dimension" >&2; exit 1; }
echo "ok    a dimension on two days"

echo "== opened without a command"
cd "$work"
case "$file" in
    *macos*) open "$app" ;;
    *windows*) powershell -NoProfile -Command "Start-Process -FilePath '$(cygpath -w "$program")'" ;;
    *) "$program" ui > "$work/ui" 2>&1 & ;;
esac
for _ in $(seq 60); do
    if curl -fsS http://127.0.0.1:7421/ -o "$work/page" 2> /dev/null; then break; fi
    sleep 1
done
grep -i -m1 '<title>' "$work/page" || { echo "the page does not open" >&2; cat "$work/ui" 2> /dev/null || true; exit 1; }
curl -fsS http://127.0.0.1:7421/api/pipelines > /dev/null
case "$file" in
    *windows*) taskkill //F //IM "ClearPipe ETL.exe" > /dev/null ;;
    *) pkill -x clearpipe || true ;;
esac
echo "== all right"
