#!/usr/bin/env bash
# Keep COVERAGE.md honest: every subcommand and flag of the lab shell's shapeshift has a row,
# every spec field in docs/SPEC.md §2.1-2.5 has a row, and each row's module teaches it.
#
#   ./workshop/coverage-check.sh
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/lib.sh"
need_lab
COV="$WORKSHOP_DIR/COVERAGE.md"
SPEC="$MODULE_DIR/docs/SPEC.md"

# The rows of a table section: "<first cell>|<second cell>|<module>", code ticks dropped.
rows() {
  awk -v want="$1" '
    /^## / { on = ($0 == want) ; next }
    on && /^\| / && !/^\|---/ {
      n = split($0, c, "|"); a = c[2]; b = c[3]; m = c[4]
      gsub(/^ +| +$/, "", a); gsub(/^ +| +$|`/, "", b); gsub(/^ +| +$/, "", m)
      if (a != "Command" && a != "Section") print a "|" b "|" m
    }' "$COV"
}
CLI_ROWS="$(rows '## The command line')"
SPEC_ROWS="$(rows '## The dataset spec')"

# A track's README, by the module's track number: 01.4 → 01-*/README.md (empty if not written).
readme_of() {
  local d
  for d in "$WORKSHOP_DIR/${1%%.*}"-*/; do [ -f "$d/README.md" ] && { printf '%s' "$d/README.md"; return; }; done
  return 0
}

# taught <module> <text> <label> — the module's track README names <text>: a flag anywhere as a
# whole word, a spec field as code (`field`, `output.field`) or as a YAML key (`field:`).
taught() {
  local readme pat
  if ! [[ "$1" =~ ^[0-9][0-9]\.[0-9]+$ ]]; then fail "$3: its row's module '$1' is not NN.M"; return; fi
  readme="$(readme_of "$1")"
  if [ -z "$readme" ]; then skip "$3 → $1 (track ${1%%.*} not written yet)"; return; fi
  if ! grep -q "^## Module ${1#*.} " "$readme"; then
    fail "$3: its row says $1, and $(basename "$(dirname "$readme")") has no module ${1#*.}"; return
  fi
  case "$2" in
    --*) pat="(^|[^a-z-])$2([^a-z-]|\$)" ;;
    *)   pat="[\`.]$2\`|(^|[ {,-])$2:" ;;
  esac
  if grep -qE -- "$pat" "$readme"; then pass "$3 → $1"
  else fail "$3: its row says $1, but $(basename "$(dirname "$readme")")/README.md never shows $2"; fi
}

step "every subcommand and flag has a row"
cmds="$(lab 'shapeshift --help' | tr -d '\r' | awk '/^Commands:/ {on=1; next} on && /^  [a-z]/ {print $1} on && /^$/ {on=0}' | grep -v '^help$')"
[ -n "$cmds" ] || die "could not read the subcommands from shapeshift --help"
for c in $cmds; do
  flags="$(lab "shapeshift $c --help" | tr -d '\r' | grep -oE '^\s+(-[a-zA-Z], )?--[a-z0-9-]+' \
    | sed -E 's/^\s+//; s/^-[a-zA-Z], //' | grep -vE -- '^--(help|verbose)$' || true)"
  if [ -z "$flags" ]; then
    if grep -q "^$c|(no flags)|" <<<"$CLI_ROWS"; then pass "$c (no flags)"; else fail "$c: no row"; fi
    continue
  fi
  for f in $flags; do
    row="$(grep -m1 "^$c|$f|" <<<"$CLI_ROWS" || true)"
    if [ -z "$row" ]; then fail "$c $f has no row in COVERAGE.md"; continue; fi
    taught "${row##*|}" "$f" "$c $f"
  done
done
# The root command's own flags (--help, --version, and --verbose, which every subcommand takes).
root_flags="$(lab 'shapeshift --help' | tr -d '\r' | awk '/^Options:/ {on=1; next} on' \
  | grep -oE '^\s+(-[a-zA-Z], )?--[a-z0-9-]+' | sed -E 's/^\s+//; s/^-[a-zA-Z], //')"
[ -n "$root_flags" ] || die "could not read the root options from shapeshift --help"
for f in $root_flags; do
  row="$(grep -m1 "^shapeshift|$f|" <<<"$CLI_ROWS" || true)"
  if [ -n "$row" ]; then taught "${row##*|}" "$f" "shapeshift $f"; else fail "shapeshift $f has no row"; fi
done

step "no row names a flag the binary does not have"
while IFS='|' read -r c f _; do
  [ "$c" = shapeshift ] || [ "$f" = "(no flags)" ] && continue
  # Captured first: `grep -q` stops at its first match, which under pipefail could fail the pipe.
  help="$(lab "shapeshift $c --help" </dev/null)"
  grep -qE -- "(^|[ ,])$f([ =,]|$)" <<<"$help" || fail "COVERAGE.md lists $c $f, which shapeshift $c --help does not show"
done <<<"$CLI_ROWS"

step "every spec field (SPEC.md §2.1-2.7) has a row"
# Sections of SPEC §2 and the COVERAGE section each maps to.
spec_fields() {
  awk -v h="$1" '
    index($0, h) == 1 { on = 1; next }
    on && /^#/ { exit }
    # A table of fields is headed `Field` (or `<name>` field, the soap table); others (types) are not.
    on && /^\|/ && !intable { intable = 1; split($0, c, "|"); take = (c[2] ~ /^ *Field *$/ || c[2] ~ /field *$/); next }
    on && !/^\|/ { intable = 0 }
    on && intable && take && /^\| `/ {
      split($0, c, "|"); f = c[2]
      gsub(/[ `]/, "", f); n = split(f, fs, ",")
      for (i = 1; i <= n; i++) print fs[i]
    }' "$SPEC"
}
for pair in '### 2.1 |dataset' '### 2.2 `SourceSpec`|source' '#### 2.2.1 |source.csv' \
            '#### 2.2.2 |source.xml' '### 2.3 |output' '### 2.4 |column' '### 2.5 |options' \
            '### 2.6 |source.http' '### 2.7 |source.mysql'; do
  head="${pair%%|*}"; sect="${pair##*|}"
  fields="$(spec_fields "$head")"
  [ -n "$fields" ] || { fail "no fields read from SPEC.md under '$head'"; continue; }
  for f in $fields; do
    grep -q "^$sect|$f|" <<<"$SPEC_ROWS" || fail "spec field $sect.$f has no row in COVERAGE.md"
  done
done

step "every spec row is taught where it says (the drift block included, which SPEC's tables lack)"
while IFS='|' read -r sect f m; do
  [ -n "$sect" ] && taught "$m" "$f" "spec $sect.$f"
done <<<"$SPEC_ROWS"
summary
