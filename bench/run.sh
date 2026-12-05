#!/bin/sh
# Runs every system and appends one JSON line per measurement to $OUT.
# Needs: an S3 emulator (moto) behind latency_proxy.py at $S3_ENDPOINT with
# bucket $BUCKET, and DuckDB's httpfs extension file at $HTTPFS.
set -e
B=${BIN:-target/release/cloudsqlite-bench}
OUT=${OUT:-results.jsonl}
for s in ${SYSTEMS:-sqlite-local duckdb-local duckdb1-local cloud-local cloud-s3 duckdb-s3-parquet duckdb-s3-file}; do
  echo "== $s" >&2
  "$B" "$s" >> "$OUT"
done
