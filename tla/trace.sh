#!/usr/bin/env bash
# Trace validation: export simulator traces of the Go implementation and
# check each with TLC against the QuePaxa spec (TraceValidation.tla).
#
#   tla/trace.sh [SEEDS]        default 3 seeds per profile
#
# Uses the TLC jar that run.sh downloads into tla/.cache.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
root=$(dirname "$here")
seeds=${1:-3}
jar=$here/.cache/tla2tools.jar
if [[ ! -f $jar ]]; then
  "$here/run.sh" --fetch-only
fi
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

(cd "$root" && go test ./internal/sim -count=1 -run '^TestExportTLATrace$' \
  -sim.tlatrace="$work/traces" -sim.seeds="$seeds" >/dev/null)

fail=0
for t in "$work"/traces/*.tla; do
  name=$(basename "$t" .tla)
  dir=$work/run/$name
  mkdir -p "$dir"
  cp "$here/QuePaxa.tla" "$here/TraceValidation.tla" "$here/models/TraceValidation.cfg" "$dir/"
  sed "1s/MODULE $name/MODULE TraceData/" "$t" > "$dir/TraceData.tla"
  if (cd "$dir" && java -XX:+UseParallelGC -cp "$jar" tlc2.TLC -workers 1 \
        -metadir "$dir/states" -config TraceValidation.cfg TraceValidation.tla > tlc.log 2>&1) \
     && grep -q 'No error has been found' "$dir/tlc.log"; then
    echo "ok   $name"
  else
    echo "FAIL $name"
    grep -E 'Error|violated|Attempted|line [0-9]+' "$dir/tlc.log" | head -20 || true
    mkdir -p "$root/tla/_artifacts"
    cp "$dir/tlc.log" "$root/tla/_artifacts/$name.log"
    cp "$t" "$root/tla/_artifacts/"
    fail=1
  fi
done
exit $fail
