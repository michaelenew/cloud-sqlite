"""Turn results/*.jsonl into markdown tables (median over repeated runs)."""
import json, statistics, sys
from collections import defaultdict

vals = defaultdict(list)
order = []
for path in sys.argv[1:]:
    for line in open(path):
        r = json.loads(line)
        k = (r["system"], r["test"])
        vals[k].append(r.get("mib", r["ms"]))
        if r["system"] not in order:
            order.append(r["system"])

def fmt(ms, test):
    if test in ("stored_size", "peak_memory"):
        return f"{ms:.0f} MiB"
    if ms >= 1000:
        return f"{ms/1000:.2f} s"
    if ms >= 10:
        return f"{ms:.0f} ms"
    if ms >= 1:
        return f"{ms:.1f} ms"
    return f"{ms*1000:.0f} µs"

NAMES = {
    "sqlite-local": "Stock SQLite",
    "duckdb-local": "DuckDB (4 threads)",
    "duckdb1-local": "DuckDB (1 thread)",
    "cloud-local": "cloud-sqlite",
    "cloud-s3": "cloud-sqlite, defaults",
    "cloud-s3-cache512": "cloud-sqlite, 512 MB cache",
    "cloud-s3-localtemp": "cloud-sqlite, temp on local disk",
    "cloud-s3-localtemp-cache512": "cloud-sqlite, temp on local disk + 512 MB cache",
    "duckdb-s3-parquet": "DuckDB on Parquet files",
    "duckdb-s3-file": "DuckDB on its own file (read-only)",
}

def table(systems, tests):
    print("| | " + " | ".join(NAMES.get(s, s) for s in systems) + " |")
    print("|---|" + "---|" * len(systems))
    for t, label in tests:
        row = []
        for s in systems:
            v = vals.get((s, t))
            row.append(fmt(statistics.median(v), t) if v else "n/a")
        print(f"| {label} | " + " | ".join(row) + " |")
    print()

TESTS = [
    ("bulk_load", "Bulk load, 1M orders + 50k customers, one transaction"),
    ("small_inserts", "Small transaction: insert one row and commit"),
    ("small_updates", "Small transaction: update one row by key and commit"),
    ("bulk_update_10pct", "Update 10% of rows, one statement"),
    ("point_lookup_cold", "Point lookup by key, nothing cached"),
    ("point_lookup_warm", "Point lookup by key, cached"),
    ("range_1000_rows", "Sum over 1,000 consecutive keys"),
    ("agg_group_by_cold", "GROUP BY over all rows, first run"),
    ("agg_group_by_warm", "GROUP BY over all rows, repeated"),
    ("filter_scan_cold", "Filter on a non-indexed column, first run"),
    ("filter_scan_warm", "Filter on a non-indexed column, repeated"),
    ("join_group_by_cold", "Join + GROUP BY + top 10, first run"),
    ("join_group_by_warm", "Join + GROUP BY + top 10, repeated"),
    ("stored_size", "Stored size"),
    ("peak_memory", "Peak process memory"),
]
local = [s for s in order if s.endswith("-local")]
remote = [s for s in ["cloud-s3", "cloud-s3-cache512", "cloud-s3-localtemp", "cloud-s3-localtemp-cache512", "duckdb-s3-parquet", "duckdb-s3-file"] if s in order]
print("### Local disk\n"); table(local, TESTS)
print("### Object storage (S3 API, 20 ms per request)\n"); table(remote, TESTS)
