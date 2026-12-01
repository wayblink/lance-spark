#!/usr/bin/env python3
"""SIFT benchmark for lance-spark's ivf_rq, aligned with iceberg-index's VectorBenchmark.

The reference harness (iceberg-tools/vector-benchmark/VectorBenchmark.java) measures a *user-visible*
query: it takes the first `warmup + queries` queries by `pk = 0, 1, 2, ...`, computes the exact answer
once per query with an ordering the rewrite rule cannot recognise, then times the indexed answer
`repeats` times per query and counts hits against that exact answer. This script does the same thing
on the Lance side, so the two reports can be read side by side:

| reference harness | here |
|---|---|
| `SELECT vector FROM query WHERE pk = q` | same selection, q = 0 .. warmup+queries-1 |
| truth: `ORDER BY vec_distance(col,q) + 0.0d, pk LIMIT k` | `VECTOR_SEARCH(..., bypass_vector_index => true)` ordered by `_distance, id` |
| index: `ORDER BY vec_distance(col,q) LIMIT k` (+ over-sample) | `VECTOR_SEARCH(..., refine_factor => R)` |
| latency: wall ms around `collectAsList()` | same |
| warmup 3, repeats 2, k 10 | same defaults |

Two deliberate differences, both reported explicitly:
  * `over-sample` is a global multiplier in the reference; `refine_factor` over-fetches per segment,
    which is what a segment-local index can do.
  * The reference runs on the Iceberg Parquet table; this runs on a Lance copy of the same 10M rows
    (the Iceberg table's `data/` holds two copies, deduplicated at file granularity here).

    python3 sift_bench.py --prefix s3://bucket/lance-bench --jars /path/bundle.jar

Writes JSON to --out (default ~/sift-bench-result.json).
"""

import argparse
import json
import os
import statistics
import sys
import time

CATALOG = "bench"
NS = "default"
DIM = 128
SOURCE = (
    "hdfs://hdfs-namenode-0001.host.platform.basemind.com:8020"
    "/spark-warehouse/sparkann.db/{table}/data"
)


def log(message):
    print(f"[{time.strftime('%H:%M:%S')}] {message}", flush=True)


# ---------------------------------------------------------------- source


def plan_base(spark, table, expected_rows):
    """Keep one file per duplicate pk range, so the union is the logical table."""
    from pyspark.sql import functions as F

    frame = spark.read.parquet(SOURCE.format(table=table))
    stats = (
        frame.select(F.input_file_name().alias("f"), "pk")
        .groupBy("f")
        .agg(F.min("pk").alias("mn"), F.max("pk").alias("mx"), F.count("*").alias("n"))
        .collect()
    )
    by_file = {row["f"]: row for row in stats}
    groups = {}
    for row in stats:
        groups.setdefault((row["mn"], row["mx"], row["n"]), []).append(row["f"])
    selected = [sorted(paths)[0] for _, paths in sorted(groups.items())]
    covered = sum(int(by_file[path]["n"]) for path in selected)
    ranges = sorted((int(by_file[p]["mn"]), int(by_file[p]["mx"])) for p in selected)
    for (_, previous_max), (next_min, _) in zip(ranges, ranges[1:]):
        if next_min != previous_max + 1:
            raise SystemExit(f"{table}: pk ranges are not contiguous at {next_min}")
    log(f"{table}: {len(stats)} files, {len(groups)} distinct pk ranges, keeping {len(selected)} "
        f"covering {covered} rows")
    if expected_rows and covered != expected_rows:
        raise SystemExit(f"{table}: deduplicated rows {covered} != expected {expected_rows}")
    return spark.read.parquet(*selected)


def build_table(spark, base, table, partitions):
    log(f"writing {table} ({partitions} partitions)")
    started = time.time()
    spark.sql(f"DROP TABLE IF EXISTS {table} PURGE")
    spark.sql(
        f"""CREATE TABLE {table} (id BIGINT, vector ARRAY<FLOAT> NOT NULL) USING lance
            TBLPROPERTIES ('vector.arrow.fixed-size-list.size' = '{DIM}')"""
    )
    (
        base.selectExpr("cast(pk as bigint) as id", "vector")
        .repartition(partitions)
        .writeTo(table)
        .append()
    )
    rows = spark.sql(f"SELECT count(*) AS c FROM {table}").collect()[0]["c"]
    log(f"wrote {rows} rows in {time.time() - started:.0f}s")
    return rows


def load_gt(spark, limit):
    """The reference benchmark's shipped ground truth, for a cross-check only."""
    from pyspark.sql import functions as F

    frame = spark.read.parquet(SOURCE.format(table="sift10m_gt")).dropDuplicates(["pk"])
    truth = {}
    for row in frame.collect():
        ids = [int(i) for i in row["gt_ids"] if int(i) < limit][:10]
        if ids:
            truth[int(row["pk"])] = ids
    return truth


def load_queries(spark, warmup, queries):
    """First `warmup + queries` queries by pk, exactly like the reference harness."""
    frame = spark.read.parquet(SOURCE.format(table="sift10m_query")).dropDuplicates(["pk"])
    rows = frame.where(frame["pk"] < warmup + queries).orderBy("pk").collect()
    selected = [(int(row["pk"]), [float(v) for v in row["vector"]]) for row in rows]
    log(f"queries selected: {len(selected)} (pk {selected[0][0]}..{selected[-1][0]}), "
        f"warmup {warmup}")
    return selected


# ---------------------------------------------------------------- measurement


def vector_literal(vector):
    return "array(" + ", ".join(repr(float(v)) for v in vector) + ")"


def exact_ids(spark, table, vector, k):
    sql = f"""SELECT id FROM VECTOR_SEARCH(
                table => '{table}', query_vector => {vector_literal(vector)},
                vector_column => 'vector', k => {k}, bypass_vector_index => true)
              ORDER BY _distance, id LIMIT {k}"""
    started = time.time()
    rows = spark.sql(sql).collect()
    return [int(row["id"]) for row in rows], (time.time() - started) * 1000.0


def indexed_ids(spark, table, vector, k, refine):
    sql = f"""SELECT id FROM VECTOR_SEARCH(
                table => '{table}', query_vector => {vector_literal(vector)},
                vector_column => 'vector', k => {k}, refine_factor => {refine})
              ORDER BY _distance, id LIMIT {k}"""
    started = time.time()
    rows = spark.sql(sql).collect()
    return [int(row["id"]) for row in rows], (time.time() - started) * 1000.0


def build_index(spark, table, index, bits, segments):
    options = f"num_bits = {bits}" + (f", num_segments = {segments}" if segments else "")
    log(f"building ivf_rq ({options})")
    started = time.time()
    result = spark.sql(
        f"ALTER TABLE {table} CREATE INDEX {index} USING ivf_rq (vector) WITH ({options})"
    ).collect()
    seconds = time.time() - started
    log(f"built in {seconds:.0f}s, fragments_indexed={result[0][0]}")
    return seconds


def index_metadata(spark, table, index):
    for row in spark.sql(f"SHOW INDEXES IN {table}").collect():
        record = row.asDict()
        if record.get("name") == index:
            return record
    return {}


def summarise(samples):
    ordered = sorted(samples)
    return {
        "median_ms": round(statistics.median(ordered), 1),
        "p95_ms": round(ordered[max(0, int(len(ordered) * 0.95) - 1)], 1),
        "samples": len(ordered),
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--prefix", required=True)
    parser.add_argument("--jars", required=True)
    parser.add_argument("--master", default="", help="empty: let spark-submit decide (cluster mode)")
    parser.add_argument("--driver-memory", default="10g")
    parser.add_argument("--table", default=f"{CATALOG}.{NS}.sift10m")
    parser.add_argument("--index", default="sift_vec")
    parser.add_argument("--limit", type=int, default=10_000_000)
    parser.add_argument("--partitions", type=int, default=16)
    parser.add_argument("--segments", type=int, default=8)
    parser.add_argument("--topk", type=int, default=10)
    parser.add_argument("--warmup", type=int, default=3)
    parser.add_argument("--queries", type=int, default=15)
    parser.add_argument("--repeats", type=int, default=2)
    parser.add_argument("--bits", default="1,3,4")
    parser.add_argument("--refines", default="1,3,10,30,100")
    parser.add_argument("--skip-write", action="store_true")
    parser.add_argument("--out", default="")
    parser.add_argument("--storage-endpoint", default="http://oss.i.shaipower.com")
    parser.add_argument("--conf", action="append", default=[])
    args = parser.parse_args()

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.appName("sift-bench-aligned")
        .config("spark.driver.memory", args.driver_memory)
        .config("spark.driver.maxResultSize", "2g")
        .config("spark.ui.enabled", "false")
        .config("spark.jars", args.jars)
        .config("spark.sql.catalog." + CATALOG, "org.lance.spark.LanceNamespaceSparkCatalog")
        .config("spark.sql.catalog." + CATALOG + ".impl", "dir")
        .config("spark.sql.catalog." + CATALOG + ".root", args.prefix)
        .config("spark.sql.extensions", "org.lance.spark.extensions.LanceSparkSessionExtensions")
        .config("spark.sql.catalog." + CATALOG + ".storage.endpoint", args.storage_endpoint)
        .config("spark.sql.catalog." + CATALOG + ".storage.region", "us-east-1")
        .config("spark.sql.catalog." + CATALOG + ".storage.allow_http", "true")
        .config("spark.executorEnv.LANCE_INDEX_CACHE_SIZE", str(4 * 1024**3))
        .config("spark.executorEnv.LANCE_METADATA_CACHE_SIZE", str(1 * 1024**3))
        .config("spark.executorEnv.LANCE_ALLOCATOR_SIZE", str(4 * 1024**3))
        .config("spark.driver.extraJavaOptions", "--add-opens=java.base/java.nio=ALL-UNNAMED")
        .config("spark.executor.extraJavaOptions", "--add-opens=java.base/java.nio=ALL-UNNAMED")
    )
    if args.master:
        builder = builder.master(args.master)
    for pair in args.conf:
        key, _, value = pair.partition("=")
        builder = builder.config(key.strip(), value.strip())
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    log(
        "s3 credentials: env={} catalog={}".format(
            "set" if os.environ.get("AWS_ACCESS_KEY_ID") else "missing",
            "set"
            if spark.conf.get(
                f"spark.sql.catalog.{CATALOG}.storage.access_key_id", ""
            )
            else "missing",
        )
    )

    result = {
        "table": args.table,
        "rows": args.limit,
        "topk": args.topk,
        "warmup": args.warmup,
        "queries": args.queries,
        "repeats": args.repeats,
        "segments": args.segments,
        "arms": [],
    }
    try:
        if not args.skip_write:
            base = plan_base(spark, "sift10m_base", args.limit)
            result["rows"] = build_table(spark, base, args.table, args.partitions)

        queries = load_queries(spark, args.warmup, args.queries)
        gt = load_gt(spark, args.limit)

        # Truth and the scan baseline come from the exact search, one sample per query.
        truth, scan_ms, gt_hits, gt_total = {}, [], 0, 0
        for pk, vector in queries:
            ids, ms = exact_ids(spark, args.table, vector, args.topk)
            truth[pk] = ids
            scan_ms.append(ms)
            if pk in gt:
                gt_total += 1
                gt_hits += len(set(ids) & set(gt[pk]))
        log(f"exact scan: median {statistics.median(scan_ms):.1f} ms")
        if gt_total:
            log(f"cross-check vs sift10m_gt: {gt_hits}/{gt_total} queries agree on >=1 id")
        result["exact_scan"] = summarise(scan_ms)
        result["gt_crosscheck"] = {"queries": gt_total, "agreeing": gt_hits}

        measured = [pk for pk, _ in queries][args.warmup:]
        for bits in [int(v) for v in args.bits.split(",") if v]:
            build_seconds = build_index(spark, args.table, args.index, bits, args.segments)
            meta = index_metadata(spark, args.table, args.index)
            for refine in [int(v) for v in args.refines.split(",") if v]:
                latencies, recalls = [], []
                for pk, vector in queries:
                    if pk not in measured:
                        continue
                    for repeat in range(1, args.repeats + 1):
                        ids, ms = indexed_ids(spark, args.table, vector, args.topk, refine)
                        latencies.append(ms)
                        recalls.append(len(set(ids) & set(truth[pk])) / len(truth[pk]))
                arm = {
                    "num_bits": bits,
                    "refine_factor": refine,
                    "recall_at_k": round(statistics.fmean(recalls), 4),
                    "build_seconds": round(build_seconds, 1),
                    "index_bytes": meta.get("size_bytes"),
                    "segments": meta.get("num_segments"),
                    **summarise(latencies),
                }
                result["arms"].append(arm)
                log(
                    "bits={num_bits} refine={refine_factor}: recall={recall_at_k} "
                    "median={median_ms}ms p95={p95_ms}ms".format(**arm)
                )
    finally:
        out = args.out or os.path.expanduser("~/sift-bench-result.json")
        with open(out, "w", encoding="utf-8") as handle:
            json.dump(result, handle, indent=2)
        log(f"results written to {out}")
        # The driver pod's filesystem is ephemeral in cluster mode; print the payload so
        # `kubectl logs` carries it.
        print("RESULT_JSON " + json.dumps(result, separators=(",", ":")), flush=True)
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
