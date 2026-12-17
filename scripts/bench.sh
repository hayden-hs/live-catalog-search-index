#!/bin/sh
# Use a new directory for each invocation, including retries.
set -eu
cd "$(dirname "$0")/.."
mode=${1:-bench}
case "$mode" in
  smoke|bench) ;;
  *) echo "Usage: $0 smoke|bench" >&2; exit 2 ;;
esac
mkdir -p runs
root=$(mktemp -d "runs/$mode-XXXXXXXX")
echo "Writing trial results under $root"

if [ "$mode" = smoke ]; then
  ./bin/catalog benchmark -listings 10000 -updates 16000 -out "$root/catalog"
else
  ./bin/catalog benchmark -out "$root/catalog"
fi
# Read from offset zero while the topic is still available.
./bin/catalog logcheck -out "$root/catalog" > "$root/catalog/kafka-check.json.part"
mv "$root/catalog/kafka-check.json.part" "$root/catalog/kafka-check.json"

"${PYTHON:-python3}" scripts/audit.py "$root" --json > "$root/summary.json.part"
mv "$root/summary.json.part" "$root/summary.json"
"${PYTHON:-python3}" scripts/report.py "$root/summary.json"
echo "All checks passed in $root"
