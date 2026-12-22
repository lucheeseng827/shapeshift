#!/usr/bin/env bash
# The memory, CPU and latency of shapeshift over a session: a `shape` run, push ingest through
# `serve --ingest-addr`, and a `sync` session, seeding and then following. Each shapeshift
# process's CPU and wall time come from the kernel's accounting, its memory from /proc every
# 200 ms, and each record's latency from the table's snapshots (latency.py). Each scenario is
# printed, and written as JSON, with the parameters it ran with, to $RESULTS.
#
# Run it with run.sh, which starts Postgres and Kafka and runs this in an image of shapeshift
# built with the `serve`, `postgres` and `kafka` features, beside curl, jq, kcat, psql and duck
# (a DuckDB wrapper). It reaches Postgres as localhost and Kafka at $KAFKA.
#
# Parameters (environment):
#   SCENARIOS     shape,ingest,sync (any of them, comma-separated)
#   ROWS          records for `shape` (1000000)
#   POSTS         posts to the ingest listener (100), each of POST_RECORDS records (5000)
#   FLUSH_BYTES   the connector's flush_bytes (4194304); FLUSH_SECONDS (5)
#   INGEST_WAIT   seconds to wait for every posted record to land before calling it incomplete (120)
#   SEED_ROWS     rows of the Postgres table `sync` seeds (500000)
#   CHANGES       updates, to distinct rows spread across the table, made and fed through Kafka
#                 once the seed has begun (50000; at most SEED_ROWS)
#   CHUNK         `sync.seed.chunk` (30000)
#   FOLLOW_SECONDS  once the table is level, changes keep coming for this long (30; 0 skips it)
#   CHANGE_RATE   changes a second while following (200), to rows in order from id 1
#   SYNC_EVERY    seconds from one following step's start to the next (5): the schedule
#   POST_EVERY_MS a pause between ingest posts (0: as fast as they are taken)
#
# Latency: how long a record took to be readable, from its own start to the commit of the first
# snapshot that holds it (latency.py reads the table as of each snapshot). Its start is when its
# post was first sent (ingest), when the change was made in Postgres (sync), or when the run
# began (shape, whose records all become readable at its one commit).
#   TOPIC         the feed's topic; created by run.sh with PARTITIONS partitions
#   RESULTS       the JSON-lines file results go to (/results/session.jsonl)
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
W=${WORK:-/work}; mkdir -p "$W"; cd "$W"
SCENARIOS=${SCENARIOS:-shape,ingest,sync}
ROWS=${ROWS:-1000000}; POSTS=${POSTS:-100}; POST_RECORDS=${POST_RECORDS:-5000}
FLUSH_BYTES=${FLUSH_BYTES:-4194304}; FLUSH_SECONDS=${FLUSH_SECONDS:-5}; POST_EVERY_MS=${POST_EVERY_MS:-0}
SEED_ROWS=${SEED_ROWS:-500000}; CHANGES=${CHANGES:-50000}; CHUNK=${CHUNK:-30000}
FOLLOW_SECONDS=${FOLLOW_SECONDS:-30}; CHANGE_RATE=${CHANGE_RATE:-200}; SYNC_EVERY=${SYNC_EVERY:-5}
PARTITIONS=${PARTITIONS:-1}; BROKERS=${BROKERS:-1}
RESULTS=${RESULTS:-/results/session.jsonl}; mkdir -p "$(dirname "$RESULTS")"
TCK=$(getconf CLK_TCK)
VERSION=$(shapeshift --version)
MACHINE="$(nproc) CPUs, $(awk '/MemTotal/{printf "%.0f GiB", $2/1048576}' /proc/meminfo)"
STAMP=$(date -u +%Y-%m-%dT%H:%M:%SZ)
export SHAPESHIFT_POSTGRES_PASSWORD=${SHAPESHIFT_POSTGRES_PASSWORD:-bench}
psql_() { PGPASSWORD=$SHAPESHIFT_POSTGRES_PASSWORD psql -h localhost -U bench -d bench -tAq -c "$1"; }
on() { [[ ",$SCENARIOS," == *",$1,"* ]]; }

# start NAME CMD...: CMD in the background, under a shell that only waits for it. That shell
# writes NAME.acct (start and end in microseconds, exit status) and NAME.times (`times`: its
# children's user and system CPU, which the kernel counts over CMD's whole life, children
# included). CMD's PID is in $PID once it runs, and the waiting shell's in $STARTED.
start() {
  local name=$1; shift
  rm -f "$W/$name.pid" "$W/$name.acct" "$W/$name.times"
  bash -c '
    n=$0; s=${EPOCHREALTIME/./}; "$@" & p=$!; echo "$p" > "$n.pid"
    wait "$p"; c=$?; e=${EPOCHREALTIME/./}
    times > "$n.times"; echo "$s $e $c" > "$n.acct"; exit "$c"' \
    "$W/$name" "$@" > "$W/$name.out" 2> "$W/$name.err" &
  STARTED=$!
  until [ -s "$W/$name.pid" ]; do sleep 0.01; done
  PID=$(cat "$W/$name.pid")
}

# sample PID CSV: every 200 ms, the time, RSS, peak RSS (KiB) and CPU ticks of PID, until it
# ends. The memory comes from here; the CPU ticks only estimate a peak between two samples.
sample() {
  local pid=$1 csv=$2 st rss hwm
  echo "t_ms,rss_kib,hwm_kib,ticks" > "$csv"
  while [ -r "/proc/$pid/stat" ]; do
    st=$(awk '{print $14+$15}' "/proc/$pid/stat" 2>/dev/null) || break
    rss=$(awk '/^VmRSS/{print $2}' "/proc/$pid/status" 2>/dev/null)
    hwm=$(awk '/^VmHWM/{print $2}' "/proc/$pid/status" 2>/dev/null)
    [ -n "$rss" ] && echo "$(date +%s%3N),$rss,$hwm,$st" >> "$csv"
    sleep 0.2
  done
}

# report SCENARIO EXTRA-JSON NAME...: one line, and one JSON record, over one or more processes
# run with `start` (a session of `sync` steps is several). CPU time and wall time are the
# processes' own, summed; mean CPU is the one over the other (100% is one core). Peak and mean
# memory, and the peak CPU (an estimate), come from the samples.
report() {
  local scenario=$1 extra=$2; shift 2
  local n s e c csvs=() mem acct
  for n; do csvs+=("$W/$n.csv"); done
  acct=$(for n; do
      read -r s e c < "$W/$n.acct"
      tail -1 "$W/$n.times" | awk -v s="$s" -v e="$e" '
        function t(x, a) { split(x, a, "m"); sub(/s$/, "", a[2]); return a[1] * 60 + a[2] }
        { print t($1) + t($2), (e - s) / 1e6 }'
    done | awk '{ c += $1; w += $2 } END { printf "%.2f %.2f %.0f", c, w, (w > 0 ? c / w * 100 : 0) }')
  mem=$(awk -F, -v tck="$TCK" '
    FNR == 1 { first = 1; next }
    { if (!first) { dt = ($1 - pt) / 1000; if (dt > 0) { c = ($4 - pk) / tck / dt * 100; if (c > cmax) cmax = c } }
      first = 0; if ($3 > hwm) hwm = $3; rs += $2; n++; pt = $1; pk = $4 }
    END { printf "%.1f %.1f %.0f %d", hwm / 1024, (n ? rs / n / 1024 : 0), cmax, n }' "${csvs[@]}")
  read -r cpus wall cpumean <<< "$acct"
  read -r peak mean cpupeak samples <<< "$mem"
  [ "$samples" -gt 0 ] || echo "$scenario: no memory sample (it ended before the first)"
  printf '%-40s peak %7s MiB  mean %7s MiB  cpu mean %4s%%  peak ~%4s%%  cpu %6s s  wall %6s s\n' \
    "$scenario" "$peak" "$mean" "$cpumean" "$cpupeak" "$cpus" "$wall"
  jq -cn --arg at "$STAMP" --arg version "$VERSION" --arg machine "$MACHINE" --arg scenario "$scenario" \
    --argjson peak "$peak" --argjson mean "$mean" --argjson cpu_mean "$cpumean" \
    --argjson cpu_peak "$cpupeak" --argjson cpu_s "$cpus" --argjson wall_s "$wall" \
    --argjson params "$extra" --argjson latency "${LATENCY:-null}" \
    '{at: $at, version: $version, machine: $machine, scenario: $scenario, params: $params,
      peak_mib: $peak, mean_mib: $mean, cpu_mean_pct: $cpu_mean, cpu_peak_pct: $cpu_peak,
      cpu_s: $cpu_s, wall_s: $wall_s, latency: $latency}' >> "$RESULTS"
  [ "${LATENCY:-null}" = null ] || printf '%-40s latency %s\n' "" \
    "$(jq -r '"p50 \(.p50_ms) ms  p90 \(.p90_ms) ms  p99 \(.p99_ms) ms  max \(.max_ms) ms  over \(.records) records, \(.snapshots) commits" + (if .missing then "  MISSING \(.missing)" else "" end)' <<< "$LATENCY")"
  LATENCY=null
}

# latency TABLE KEY ORIGIN_MS [WHERE] [EXPECTED]: set LATENCY for the next report (latency.py).
latency() { LATENCY=$(python3 "$HERE/latency.py" "$@" 2> "$W/latency.err") || LATENCY=null; }

# committed TABLE NAME RECORDS: LATENCY for a run whose records all become readable at its one
# commit: the newest snapshot's commit less the start of NAME (a process run with `start`).
committed() {
  local s c
  read -r s _ < "$W/$2.acct"
  c=$(duck "SELECT epoch_ms(max(timestamp_ms)) FROM iceberg_snapshots('$1')" 2> /dev/null | tail -1)
  LATENCY=$(jq -cn --argjson l "$(( c - s / 1000 ))" --argjson n "$3" \
    '{records: $n, snapshots: 1, min_ms: $l, p50_ms: $l, p90_ms: $l, p99_ms: $l, max_ms: $l}')
}

# run SCENARIO EXTRA-JSON TABLE RECORDS CMD...: CMD, sampled, then its latency from TABLE's
# newest commit; its exit status is kept in $EXIT.
run() {
  local scenario=$1 extra=$2 table=$3 records=$4; shift 4
  start "$scenario" "$@"; sample "$PID" "$W/$scenario.csv"; wait "$STARTED"; EXIT=$?
  [ "$EXIT" -eq 0 ] || echo "$scenario: exit $EXIT: $(head -c 300 "$W/$scenario.err")"
  [ "$EXIT" -eq 0 ] && committed "$table" "$scenario" "$records"
  report "$scenario" "$extra" "$scenario"
}

echo "$MACHINE; $VERSION"
rows() { seq 1 "$1" | awk -v s="$2" -v a="$3" '{printf "{\"id\":%d,\"region\":\"r%d\",\"status\":\"%s\",\"amount\":%d.%s,\"at\":\"2026-11-29T00:00:00Z\"}\n", $1, $1 % 50, s, $1 % 1000, a}'; }

# ------------------------------------------------------------------------ shape
if on shape; then
  rows "$ROWS" new 25 > rows.jsonl; rows "$ROWS" paid 75 > upd.jsonl
  rm -rf tables; p="{\"rows\":$ROWS}"
  run shape-append "$p" tables/append "$ROWS" shapeshift shape -i rows.jsonl -o tables/append --to iceberg
  run shape-merge-new "$p" tables/merge "$ROWS" shapeshift shape -i rows.jsonl -o tables/merge --to iceberg --merge-on id
  run shape-merge-upsert "$p" tables/merge "$ROWS" shapeshift shape -i upd.jsonl -o tables/merge --to iceberg --merge-on id
fi

# ------------------------------------------------------------------------ push ingest
if on ingest; then
  rows $((POSTS * POST_RECORDS)) new 25 > ingest.jsonl
  rm -rf console post-*
  split -l "$POST_RECORDS" -d -a 6 ingest.jsonl post-
  start ingest shapeshift serve --addr 127.0.0.1:8087 --data-dir console --ingest-addr 127.0.0.1:8088
  sp=$PID
  sample "$sp" "$W/ingest.csv" & samp=$!
  until curl -sf localhost:8087/api/health > /dev/null; do sleep 0.2; done
  J='content-type: application/json'
  curl -s -H "$J" localhost:8087/api/dataset/save -d '{"name":"clicks","to":"iceberg"}' > /dev/null
  curl -s -H "$J" localhost:8087/api/connector/save \
    -d "{\"name\":\"web\",\"dataset\":\"clicks\",\"flush_bytes\":$FLUSH_BYTES,\"flush_seconds\":$FLUSH_SECONDS}" > connector.json
  token=$(jq -r .token connector.json)
  : > codes
  t0=$(date +%s%3N)
  for f in post-[0-9][0-9][0-9][0-9][0-9][0-9]; do   # split -a 6: up to 999,999 posts
    # Each record carries the time its post was first sent: its latency runs from there, so
    # a post sent again after a 503 counts the wait.
    sed "s/}\$/,\"sent_ms\":$(date +%s%3N)}/" "$f" > "$f.sent"
    while :; do
      # A full spool answers 503: wait for a batch to seal, and send the same post again.
      c=$(curl -s -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $token" \
        -H "Idempotency-Key: $f" --data-binary "@$f.sent" localhost:8088/v1/ingest/web)
      echo "$c" >> codes
      [ "$c" = 503 ] || break
      sleep 0.5
    done
    [ "$POST_EVERY_MS" -gt 0 ] && sleep "$(awk -v m="$POST_EVERY_MS" 'BEGIN { print m / 1000 }')"
  done
  t1=$(date +%s%3N)
  # Wait until every record is in the table (the last batch seals after FLUSH_SECONDS and its
  # run commits), or give up after INGEST_WAIT seconds and say the result is incomplete.
  expected=$((POSTS * POST_RECORDS)); landed=0
  deadline=$(( $(date +%s) + ${INGEST_WAIT:-120} ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    table=$(find console -name metadata -type d -path '*clicks*' 2> /dev/null | head -1 | xargs -r dirname)
    [ -n "$table" ] && landed=$(duck "SELECT count(*) FROM iceberg_scan('$table')" 2> /dev/null | tail -1)
    [ "${landed:-0}" -ge "$expected" ] 2> /dev/null && break
    sleep 1
  done
  t2=$(date +%s%3N)
  kill "$sp"; wait "$STARTED" 2> /dev/null; wait "$samp" 2> /dev/null
  [ -n "${table:-}" ] && latency "$table" id sent_ms "" "$expected"
  busy=$(grep -c '^503$' codes)
  complete=false; [ "${landed:-0}" = "$expected" ] && complete=true
  echo "ingest: $POSTS posts of $POST_RECORDS posted in $((t1 - t0)) ms, all in the table $((t2 - t0)) ms after the first; $busy answered 503 and were sent again; ${landed:-0} of $expected records landed"
  [ "$complete" = true ] || echo "ingest: INCOMPLETE: ${landed:-0} of $expected records landed"
  report serve-ingest "{\"posts\":$POSTS,\"post_records\":$POST_RECORDS,\"flush_bytes\":$FLUSH_BYTES,\"flush_seconds\":$FLUSH_SECONDS,\"post_every_ms\":$POST_EVERY_MS,\"retried_503\":$busy,\"landed\":${landed:-0},\"complete\":$complete,\"posted_ms\":$((t1 - t0)),\"landed_ms\":$((t2 - t0))}" ingest
fi

# ------------------------------------------------------------------------ sync
if on sync; then
  : "${KAFKA:?KAFKA names the broker, host:port}" "${TOPIC:?TOPIC names the feed topic (run.sh creates it)}"
  if ! [ "$SEED_ROWS" -gt 0 ] 2> /dev/null || ! [ "$CHUNK" -gt 0 ] 2> /dev/null \
     || ! [ "$CHANGES" -ge 0 ] 2> /dev/null || [ "$CHANGES" -gt "$SEED_ROWS" ]; then
    echo "sync: SEED_ROWS and CHUNK must be positive and CHANGES from 0 to SEED_ROWS (got $SEED_ROWS, $CHUNK, $CHANGES)" >&2
    exit 2
  fi
  psql_ "DROP TABLE IF EXISTS orders; CREATE TABLE orders (id bigint primary key, status text, amount numeric, updated_at timestamptz);
         INSERT INTO orders SELECT g, 'new', g * 0.25, now() FROM generate_series(1, $SEED_ROWS) g;"
  # feed: CHANGES updates, exactly, to ids spread across the table (g * SEED_ROWS / CHANGES for
  # g = 1..CHANGES: distinct while CHANGES <= SEED_ROWS), made in the database and fed as Debezium
  # writes them, keyed by id, so a key's changes stay in one partition and in order. It runs once
  # the seed has begun, so the changes arrive while the seed is under way.
  feed() {
    [ "$CHANGES" -gt 0 ] || return 0
    psql_ "UPDATE orders SET status = 'paid', amount = amount + 1, updated_at = clock_timestamp()
           WHERE id IN (SELECT (g::bigint * $SEED_ROWS) / $CHANGES FROM generate_series(1, $CHANGES) g)
           RETURNING id, json_build_object('id', id, 'status', status, 'amount', amount::text, 'updated_at', updated_at)" \
      | awk -F'|' -v t="$(date +%s%3N)" 'NF == 2 { printf "%s\t{\"op\":\"u\",\"before\":null,\"after\":%s,\"source\":{\"lsn\":%d,\"ts_ms\":%s,\"table\":\"orders\"}}\n", $1, $2, 100 + NR, t }' \
      > changes.tsv
    kcat -P -l -K$'\t' -b "$KAFKA" -t "$TOPIC" changes.tsv
    echo "sync: $(wc -l < changes.tsv) changes fed after step 1"
  }
  # follow_feed: once the table is level, CHANGE_RATE changes a second for FOLLOW_SECONDS, made
  # in ticks of 200 ms to rows taken in order from id 1 (status 'shipped', updated_at the moment
  # of the change), each tick fed at once. The count made goes to follow.count.
  follow_feed() {
    # Tick k makes floor((k+1)·rate/5) − floor(k·rate/5) changes, so any rate comes out exact
    # over a second (a tick may make none, below 5 a second).
    local next=1 per k=0 lsn=1000000 t end
    end=$(( $(date +%s%3N) + FOLLOW_SECONDS * 1000 ))
    while [ "$(date +%s%3N)" -lt "$end" ]; do
      t=$(date +%s%3N)
      per=$(( (k + 1) * CHANGE_RATE / 5 - k * CHANGE_RATE / 5 )); k=$((k + 1))
      [ $((next + per - 1)) -le "$SEED_ROWS" ] || break
      if [ "$per" -eq 0 ]; then
        sleep "$(awk -v t="$t" -v n="$(date +%s%3N)" 'BEGIN { d = (t + 200 - n) / 1000; print (d > 0 ? d : 0) }')"
        continue
      fi
      psql_ "UPDATE orders SET status = 'shipped', updated_at = clock_timestamp()
             WHERE id BETWEEN $next AND $((next + per - 1))
             RETURNING id, json_build_object('id', id, 'status', status, 'amount', amount::text, 'updated_at', updated_at)" \
        | awk -F'|' -v t="$t" -v l="$lsn" 'NF == 2 { printf "%s\t{\"op\":\"u\",\"before\":null,\"after\":%s,\"source\":{\"lsn\":%d,\"ts_ms\":%s,\"table\":\"orders\"}}\n", $1, $2, l + NR, t }' \
        > tick.tsv
      kcat -P -l -K$'\t' -b "$KAFKA" -t "$TOPIC" tick.tsv
      next=$((next + per)); lsn=$((lsn + per))
      sleep "$(awk -v t="$t" -v n="$(date +%s%3N)" 'BEGIN { d = (t + 200 - n) / 1000; print (d > 0 ? d : 0) }')"
    done
    echo $((next - 1)) > follow.count
    echo $(( $(date +%s%3N) - (end - FOLLOW_SECONDS * 1000) )) > follow.ms
  }
  cat > sync.yaml <<Y
dataset: orders
source: { kafka: { brokers: [$KAFKA], topic: $TOPIC } }
changes: { preset: debezium-postgres }
sync:
  seed:
    postgres: { url: 'postgres://bench@localhost/bench', table: public.orders }
    chunk: $CHUNK
schema: strict
columns:
  - { name: id, type: int64 }
  - { name: status, type: string }
  - { name: amount, type: string }
  - { name: updated_at, type: timestamp }
output: { format: iceberg, path: tables/orders, merge_on: [id] }
Y
  rm -rf tables/orders
  steps=(); state=; p="{\"seed_rows\":$SEED_ROWS,\"changes\":$CHANGES,\"chunk\":$CHUNK,\"partitions\":$PARTITIONS,\"brokers\":$BROKERS}"
  s0=${EPOCHREALTIME/./}
  for i in $(seq 1 $((SEED_ROWS / CHUNK + 20))); do
    start "sync-$i" shapeshift sync --spec sync.yaml --summary-json
    sample "$PID" "$W/sync-$i.csv"; wait "$STARTED"; code=$?
    steps+=("sync-$i")
    state=$(jq -r '.sync.state // "failed"' "$W/sync-$i.out" 2> /dev/null)
    if [ "$code" -ne 0 ]; then echo "sync step $i: exit $code: $(head -c 300 "$W/sync-$i.err")"; state=failed; break; fi
    [ "$i" = 1 ] && { feed; continue; }   # level only counts once the changes are in the feed
    [ "$state" = level ] && break
  done
  elapsed=$(awk -v a="$s0" -v b="${EPOCHREALTIME/./}" 'BEGIN { printf "%.2f", (b - a) / 1e6 }')
  rows=$(duck "SELECT count(*) FROM iceberg_scan('tables/orders')" 2> /dev/null | tail -1)
  paid=$(duck "SELECT count(*) FROM iceberg_scan('tables/orders') WHERE status = 'paid'" 2> /dev/null | tail -1)
  complete=false; [ "$state" = level ] && [ "${rows:-0}" = "$SEED_ROWS" ] && [ "${paid:-0}" = "$CHANGES" ] && complete=true
  # Each change made during the seed: from the moment it was made to the first commit showing it.
  [ "$CHANGES" -gt 0 ] && latency tables/orders id "epoch_ms(updated_at)" "status = 'paid'" "$CHANGES"
  seed_latency=$LATENCY; LATENCY=null
  report sync-step-first "$p" "${steps[0]}"
  LATENCY=$seed_latency
  # wall_s is the steps' own lifetimes, summed; elapsed_s is the session's clock time, with the
  # feed and the work between steps in it.
  report "sync-session" "$(jq -c --arg s "$state" --argjson n "${#steps[@]}" --argjson c "$complete" \
    --argjson el "$elapsed" '. + {steps: $n, ended: $s, complete: $c, elapsed_s: $el}' <<< "$p")" "${steps[@]}"
  echo "sync: ${#steps[@]} steps in $elapsed s elapsed (the wall above is the steps' own, summed), ended $state; table rows ${rows:-?} of $SEED_ROWS, changed ${paid:-?} of $CHANGES"
  [ "$complete" = true ] || echo "sync: INCOMPLETE"

  # Following: changes keep coming once the table is level, and a step runs every SYNC_EVERY
  # seconds (from one step's start to the next), as a scheduler would run it. The phase ends at
  # the first level step that started after the last change was made.
  if [ "$FOLLOW_SECONDS" -gt 0 ] && [ "$CHANGE_RATE" -gt 0 ] && [ "$state" = level ]; then
    follow_feed & fp=$!
    fsteps=(); ended=; j=0
    while [ "$j" -lt $((FOLLOW_SECONDS / (SYNC_EVERY > 0 ? SYNC_EVERY : 1) + 40)) ]; do
      j=$((j + 1)); kill -0 "$fp" 2> /dev/null || ended=1
      t=${EPOCHREALTIME/./}
      start "follow-$j" shapeshift sync --spec sync.yaml --summary-json
      sample "$PID" "$W/follow-$j.csv"; wait "$STARTED"; code=$?
      fsteps+=("follow-$j")
      state=$(jq -r '.sync.state // "failed"' "$W/follow-$j.out" 2> /dev/null)
      if [ "$code" -ne 0 ]; then echo "follow step $j: exit $code: $(head -c 300 "$W/follow-$j.err")"; state=failed; break; fi
      [ -n "$ended" ] && [ "$state" = level ] && break
      sleep "$(awk -v t="$t" -v n="${EPOCHREALTIME/./}" -v e="$SYNC_EVERY" 'BEGIN { d = e - (n - t) / 1e6; print (d > 0 ? d : 0) }')"
    done
    wait "$fp"; made=$(cat follow.count 2> /dev/null || echo 0)
    # The rate made, as the producer kept it (the results record it beside the rate asked for).
    rate_made=$(awk -v n="$made" -v ms="$(cat follow.ms 2> /dev/null || echo 0)" 'BEGIN { printf "%.1f", (ms > 0 ? n / ms * 1000 : 0) }')
    shipped=$(duck "SELECT count(*) FROM iceberg_scan('tables/orders') WHERE status = 'shipped'" 2> /dev/null | tail -1)
    fcomplete=false; [ "$state" = level ] && [ "${shipped:-0}" = "$made" ] && fcomplete=true
    latency tables/orders id "epoch_ms(updated_at)" "status = 'shipped'" "$made"
    report sync-follow "{\"change_rate\":$CHANGE_RATE,\"follow_seconds\":$FOLLOW_SECONDS,\"sync_every\":$SYNC_EVERY,\"partitions\":$PARTITIONS,\"brokers\":$BROKERS,\"made\":$made,\"rate_made\":$rate_made,\"steps\":${#fsteps[@]},\"ended\":\"$state\",\"complete\":$fcomplete}" "${fsteps[@]}"
    echo "sync follow: $made changes over ${FOLLOW_SECONDS} s ($rate_made a second made, $CHANGE_RATE asked), a step every ${SYNC_EVERY} s, ${#fsteps[@]} steps, ended $state; ${shipped:-?} of $made in the table"
    [ "$fcomplete" = true ] || echo "sync follow: INCOMPLETE"
  fi
fi
echo "results: $RESULTS"
