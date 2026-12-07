#!/bin/bash
# Runs bench/src/bin/memory.rs under hard memory caps.
#
#   [CGROUP=/sys/fs/cgroup/memory/<a group you may create children in>] \
#   CAPS="64 128 256 1024" SYSTEMS="sqlite-local cloud-s3 duckdb-local duckdb-s3-parquet" \
#   LABEL=defaults bench/memory.sh > results.jsonl
#
# Needs a cgroup v1 memory controller you can write to (as in most
# containers run as root). Loads each system's data once without a cap,
# then runs each test in its own process inside a child group capped at
# CAP MiB (run it with no swap, or the cap counts memory only). A process that
# goes over is killed by the kernel, as in a container; that is recorded
# as "killed". Each test has TIMEOUT seconds (default 600).
set -u
BIN=${BIN:-$(dirname "$0")/target/release/memory}
CAPS=${CAPS:-64 128 256 1024}
SYSTEMS=${SYSTEMS:-sqlite-local cloud-s3 duckdb-local duckdb-s3-parquet}
TESTS=${TESTS:-scan group_by_2m_keys count_distinct_text sort_all_rows window_rank join_2m write_sorted_copy}
TIMEOUT=${TIMEOUT:-600}
LABEL=${LABEL:-defaults}
# Default: this shell's own memory cgroup (v1).
CGROUP=${CGROUP:-/sys/fs/cgroup/memory$(awk -F: '$2 == "memory" {print $3}' /proc/self/cgroup)}
G=$CGROUP/memstudy
ERR=$(mktemp)
mkdir -p "$G"

for s in $SYSTEMS; do
  if [ -z "${SKIP_LOAD:-}" ]; then
    echo "== load $s" >&2
    "$BIN" "$s" load || echo "LOAD FAILED $s" >&2
  fi
  for cap in $CAPS; do
    for t in $TESTS; do
      echo "== $s $cap MiB $t" >&2
      # Settings may scale with the cap (e.g. DUCK_MEMORY_LIMIT_PCT=60).
      extra=()
      if [ -n "${DUCK_MEMORY_LIMIT_PCT:-}" ]; then extra+=("DUCK_MEMORY_LIMIT_MB=$((cap * DUCK_MEMORY_LIMIT_PCT / 100))"); fi
      if [ -n "${DUCK_THREADS:-}" ]; then extra+=("DUCK_THREADS=$DUCK_THREADS"); fi
      if [ -n "${CLOUD_CACHE_PCT:-}" ]; then extra+=("CACHE_MB=$((cap * CLOUD_CACHE_PCT / 100))" "WRITE_BUFFER_MB=$((cap * CLOUD_CACHE_PCT / 100))"); fi
      echo 0 > "$G/memory.max_usage_in_bytes" 2>/dev/null
      echo $((cap << 20)) > "$G/memory.limit_in_bytes"
      [ "$(cat "$G/memory.limit_in_bytes")" = $((cap << 20)) ] || { echo "cap $cap not applied" >&2; exit 1; }
      kills0=$(awk '/oom_kill /{print $2}' "$G/memory.oom_control")
      start=$(date +%s.%N)
      out=$(sh -c 'echo $$ > "$1/cgroup.procs"; shift; exec env "$@"' _ "$G" "${extra[@]}" timeout "$TIMEOUT" "$BIN" "$s" "$t" 2>"$ERR")
      rc=$?
      secs=$(echo "$(date +%s.%N) - $start" | bc)
      kills1=$(awk '/oom_kill /{print $2}' "$G/memory.oom_control")
      if [ -n "$out" ]; then
        echo "$out" | sed "s/^{/{\"label\":\"$LABEL\",\"cap_mib\":$cap,/"
      else
        why=error
        [ "$kills1" != "$kills0" ] && why=killed
        [ $rc -eq 124 ] && why=timeout
        err=$(tail -c 300 "$ERR" | tr '\n"\\' '   ')
        echo "{\"label\":\"$LABEL\",\"cap_mib\":$cap,\"system\":\"$s\",\"test\":\"$t\",\"ok\":false,\"outcome\":\"$why\",\"exit\":$rc,\"ms\":$(echo "$secs * 1000" | bc),\"error\":\"$err\"}"
      fi
    done
  done
done
