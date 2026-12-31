#!/usr/bin/env bash
# Runs every example in docs/ai in a temporary copy of the project, so the guide cannot drift from
# the program. The copy is demo/ with docs/ai in it. Usage: docs/ai/check.sh [path to clearpipe]
set -euo pipefail

root="$(cd "$(dirname "$0")/../.." && pwd)"
bin="${1:-$root/dev/target/debug/clearpipe}"
bin="$(cd "$(dirname "$bin")" && pwd)/$(basename "$bin")"
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT

cd "$root/demo"
mkdir "$tmp/docs"
cp -R clearpipe.toml params pipelines calendars schedules services formats scripts "$tmp/"
cp -R "$root/docs/ai" "$tmp/docs/"
mkdir "$tmp/data"
find data -maxdepth 1 -type f -exec cp {} "$tmp/data/" \;
cd "$tmp"

step() {
  if out="$("$bin" "$@" 2>&1)"; then
    echo "ok    clearpipe $*"
  else
    printf 'FAIL  clearpipe %s\n%s\n' "$*" "$out"
    exit 1
  fi
}

for f in flow nodes windows nodes-more waterfall formats nodes-db nodes-remote subflow data/split_amount.pipe; do
  step validate "docs/ai/$f.md"
  step lint "docs/ai/$f.md"
  step test "docs/ai/$f.md"
done
step validate docs/ai/data/guide_cust.format.md
step validate docs/ai/data/guide_payment.format.md
step validate docs/ai/data/guide_order.format.md
step format show docs/ai/data/guide_order
step format try docs/ai/data/order_20261222.txt --format docs/ai/data/guide_order
step format try docs/ai/data/payment_20261222.csv --format docs/ai/data/guide_payment
step format new docs/ai/data/guide.cpy
step format new docs/ai/data/cust_HK_20261222.csv
step format show guide
step format try docs/ai/data/cust_HK_20261222.csv --format docs/ai/data/guide_cust
step validate formats
for f in flow nodes windows nodes-more waterfall formats subflow; do
  step run "docs/ai/$f.md" -p biz_date=2026-12-22
done

# The pipeline with its tests in tests.md.
awk '/^````markdown$/ {on=1; next} /^````$/ {on=0} on' docs/ai/tests.md > pipelines/guide_tests.pipe.md
for c in validate lint test; do step $c pipelines/guide_tests.pipe.md; done
grep -qF '3 passed, 0 failed, 0 skipped' <<< "$("$bin" test pipelines/guide_tests.pipe.md 2>&1)" || { echo 'FAIL  the three tests in tests.md did not all run'; exit 1; }
step run pipelines/guide_tests.pipe.md -p biz_date=2026-12-22

# The two pipelines in datasets.md: one writes the dataset that the other reads.
awk '/^````markdown$/ {on=1; next} /^````$/ {on=0} on' docs/ai/datasets.md > pipelines/guide_ds_load.pipe.md
awk '/^`````markdown$/ {on=1; next} /^`````$/ {on=0} on' docs/ai/datasets.md > pipelines/guide_ds_count.pipe.md
for f in load count; do
  step validate "pipelines/guide_ds_$f.pipe.md"
  step lint "pipelines/guide_ds_$f.pipe.md"
  step run "pipelines/guide_ds_$f.pipe.md" -p biz_date=2026-12-22
done
# A value for the next run, on two days: the second takes what the first left.
awk '/^``````markdown$/ {on=1; next} /^``````$/ {on=0} on' docs/ai/datasets.md > pipelines/guide_ds_new.pipe.md
step validate pipelines/guide_ds_new.pipe.md
step lint pipelines/guide_ds_new.pipe.md
step run pipelines/guide_ds_new.pipe.md -p biz_date=2026-12-23
step run pipelines/guide_ds_new.pipe.md -p biz_date=2026-12-24
grep -qF 'dataset:state.guide_orders 20261223' <<< "$out" || { echo "FAIL  the value of the day before was not used: $out"; exit 1; }
# The rules in rules.md, with their test in the pipeline that reads the dataset.
awk '/^````markdown$/ {on=1; next} /^````$/ {on=0} on' docs/ai/rules.md > formats/guide_customer.format.md
{ echo; awk '/^`````markdown$/ {on=1; next} /^`````$/ {on=0} on' docs/ai/rules.md; } >> pipelines/guide_ds_count.pipe.md
step validate formats
grep -qF 'read by guide_ds_count.pipe.md' <<< "$out" || { echo "FAIL  the rules are not found: $out"; exit 1; }
step validate pipelines/guide_ds_count.pipe.md
step lint pipelines/guide_ds_count.pipe.md
step test pipelines/guide_ds_count.pipe.md
step run pipelines/guide_ds_count.pipe.md -p biz_date=2026-12-22
step dataset list
step dictionary
step query "SELECT * FROM risk.guide_customer WHERE _biz_date = '2026-12-22' LIMIT 20"

# The examples in schedule.md and schedule-more.md sit between ````markdown and ````.
schedule() {
  awk '/^````markdown$/ {on=1; next} /^````$/ {on=0} on' "docs/ai/$1.md" > "schedules/$2.sched.md"
  step schedule check "$2"
}
cp docs/ai/data/guide_region.pipe.md pipelines/
step validate pipelines/guide_region.pipe.md
schedule schedule guide_demo
step schedule start guide_demo --date 2026-12-22
step schedule status guide_demo --date 2026-12-22
schedule schedule-more guide_month_end
step schedule start guide_month_end --date 2026-11-25 --at pre
for r in HK JP; do
  [ -f "data/out/guide_region_${r}_20261125.csv" ] || { echo "FAIL  no output for region $r"; exit 1; }
done
step schedule start guide_month_end --date 2026-11-27 --at monthly
step schedule status guide_month_end --date 2026-11-27 --at monthly

# The example in compare.md, first with a difference and then without.
mkdir -p compares data/in
awk '/^````markdown$/ {on=1; next} /^````$/ {on=0} on' docs/ai/compare.md > compares/guide_compare.compare.md
printf 'txn_id,amount,load_time\nT1,10.00,a\nT2,5.00,a\n' > data/in/old_20261222.csv
printf 'txn_id,amount,load_time\nT1,10.0,b\nT2,5.01,b\n' > data/in/new_20261222.csv
step validate compares/guide_compare.compare.md
if "$bin" compare run guide_compare --date 2026-12-22 > /dev/null; then echo "FAIL  a difference passed"; exit 1; fi
printf 'txn_id,amount,load_time\nT2,5,b\nT1,10.0,b\n' > data/in/new_20261222.csv
step compare run guide_compare --date 2026-12-22
step compare show guide_compare
step compare list

# The example in service.md: the file, the call and the answer.
awk '/^````markdown$/ {on=1; next} /^````$/ {on=0} on' docs/ai/service.md > services/guide_split.svc.md
awk '/^```json$/ {on=1; next} /^```$/ {on=0} on' docs/ai/service.md > guide_call.json
awk '/^`````markdown$/ {on=1; next} /^`````$/ {on=0} on' docs/ai/service.md > services/guide_files.svc.md
mkdir -p data/in
awk '/^``````markdown$/ {on=1; next} /^``````$/ {on=0} on' docs/ai/service.md > services/guide_messages.svc.md
awk '/^```````markdown$/ {on=1; next} /^```````$/ {on=0} on' docs/ai/service.md > services/guide_branch.svc.md
awk '/^````json$/ {on=1; next} /^````$/ {on=0} on' docs/ai/service.md > guide_branch.json
[ -e connections.toml ] || cp "$root/demo/connections.toml.example" connections.toml
step service check guide_split
step service check guide_messages
step service check guide_files
step service call guide_split guide_call.json
grep -qF "$(head -1 <<< "$out")" docs/ai/service.md || { echo "FAIL  the answer in service.md is not: $out"; exit 1; }
awk '/^```xml$/ {on=1; next} /^```$/ {on=0} on' docs/ai/service.md > guide_call.xml
step service call guide_split guide_call.xml
grep -qF '<SplitResponse><ok><txn_id>T1</txn_id><amount>60.00</amount></ok><small>' <<< "$out" || { echo "FAIL  the answer in XML is: $out"; exit 1; }
step service check guide_branch
step service call guide_branch guide_branch.json --rows
grep -qF '{"raw":[{"txn_id":"T1","amount":"60.00"}]}' <<< "$out" || { echo "FAIL  the rows of guide_branch are: $out"; exit 1; }
step service call guide_branch guide_branch.json

# The bank example has its own repository in the public version, and is checked there.
if [ -d "$root/examples/bank-rwa-report" ]; then python3 "$root/examples/bank-rwa-report/tools/play.py" "$bin"; fi

echo "All examples in docs/ai work."
