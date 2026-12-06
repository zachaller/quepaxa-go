#!/usr/bin/env bash
# Model-check every TLA+ model in tla/models with TLC.
#
#   tla/run.sh                 check every model
#   tla/run.sh --quick         skip models marked "\* nightly" (the large ones)
#   tla/run.sh --fetch-only    download TLC, print the jar path and exit
#   tla/run.sh PATTERN...      check only models whose file name contains PATTERN
#
# A model is tla/models/<Spec>_<name>.cfg and checks tla/<Spec>.tla.
# TraceValidation.cfg is not a model: tla/trace.sh runs it.
#
# The first lines of a .cfg may carry directives:
#   \* expect: Inv     a canary: TLC must report that invariant Inv is violated
#   \* nightly         a large model, skipped by --quick
# Every other model must finish with "No error has been found".
set -euo pipefail

TLC_VERSION=v1.7.4
TLC_SHA256=936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88

here=$(cd "$(dirname "$0")" && pwd)
jar=$here/.cache/tla2tools-$TLC_VERSION.jar

fetch() {
  [[ -f $jar ]] && return
  mkdir -p "$here/.cache"
  echo "downloading TLC $TLC_VERSION" >&2
  curl -fsSL --retry 4 -o "$jar.tmp" \
    "https://github.com/tlaplus/tlaplus/releases/download/$TLC_VERSION/tla2tools.jar"
  echo "$TLC_SHA256  $jar.tmp" | sha256sum -c --quiet -
  mv "$jar.tmp" "$jar"
}

quick=0
patterns=()
for a in "$@"; do
  case $a in
    --fetch-only) fetch; echo "$jar"; exit 0 ;;
    --quick) quick=1 ;;
    -h|--help) sed -n '2,16p' "$0"; exit 0 ;;
    *) patterns+=("$a") ;;
  esac
done
fetch

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
artifacts=$here/_artifacts

directive() { # directive FILE NAME -> value of "\* NAME: value" or "yes" for a bare "\* NAME"
  sed -n "1,5{s/^\\\\\\* $2: *\\(.*\\)\$/\\1/p;s/^\\\\\\* $2 *\$/yes/p}" "$1" | head -1
}

fail=0
summary=()
for cfg in "$here"/models/*.cfg; do
  name=$(basename "$cfg" .cfg)
  [[ $name == TraceValidation ]] && continue
  if ((${#patterns[@]})); then
    hit=0
    for p in "${patterns[@]}"; do [[ $name == *"$p"* ]] && hit=1; done
    ((hit)) || continue
  fi
  if ((quick)) && [[ -n $(directive "$cfg" nightly) ]]; then
    summary+=("skip  $name (nightly)")
    continue
  fi
  spec=${name%%_*}
  expect=$(directive "$cfg" expect)
  log=$work/$name.log
  start=$SECONDS
  set +e
  (cd "$here" && java -XX:+UseParallelGC -cp "$jar" tlc2.TLC -workers auto -deadlock \
     -metadir "$work/$name.states" -config "$cfg" "$spec.tla") > "$log" 2>&1
  set -e
  took=$((SECONDS - start))s
  states=$(grep -oE '[0-9,]+ distinct states found' "$log" | tail -1 | cut -d' ' -f1)
  if [[ -n $expect ]]; then
    if grep -qE "Invariant $expect is violated" "$log"; then
      summary+=("ok    $name: refuted, $expect violated ($took)")
      continue
    fi
    got=$(grep -oE 'Invariant [A-Za-z0-9_]+ is violated|No error has been found|Error: .*' "$log" | head -1)
    summary+=("FAIL  $name: expected $expect to be violated, got: ${got:-no verdict} ($took)")
  else
    if grep -q 'No error has been found' "$log"; then
      summary+=("ok    $name: ${states:-?} distinct states ($took)")
      continue
    fi
    got=$(grep -oE 'Invariant [A-Za-z0-9_]+ is violated|Error: .*' "$log" | head -1)
    summary+=("FAIL  $name: ${got:-no verdict} ($took)")
  fi
  fail=1
  mkdir -p "$artifacts"
  cp "$log" "$artifacts/"
  echo "--- $name (tail of TLC output; full log in tla/_artifacts/$name.log)"
  tail -40 "$log"
done

printf '%s\n' "${summary[@]}"
exit $fail
