#!/usr/bin/env python3
"""SIFT benchmark for the lance-spark ivf_rq index, on the same data iceberg-index measured.

Why it reads parquet instead of the Iceberg table: the table's `data/` directory holds two copies of
the same 10M rows (20,000,000 rows, 10,000,000 distinct `pk`, all in [0, 10M)), and the pod's JDK 11
cannot load the JDK-17 Iceberg jars. Deduplicating at *file* granularity (group files by their pk
range, keep one per range) avoids both problems without a 20M-row shuffle, and the resulting rows
are exactly the ones the reference benchmark used.

Protocol, chosen to match `iceberg/reports/vector-index-benchmark.html`:
  * L2 distance, k = 10
  * ground truth: `sift10m_gt`, ids filtered to < 10,000,000 (the gt was computed over 11M rows)
  * index side: VECTOR_SEARCH(..., k => 10, refine_factor => R)
  * sweep num_bits x refine_factor, record recall@10, latency, index size and segment count

    python3 sift_bench.py --prefix s3://bucket/lance-bench --jars /path/bundle.jar \
        --bits 1,4,8 --refines 1,10,30,100 --queries 20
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


def plan_files(spark, table, expected_rows, limit):
    """Pick one file per duplicate pk-range so the union is the logical table.

    The data directory held two copies of the same rows (20M rows, 10M distinct pk), so duplicates are
    whole files with identical pk ranges. Keeping one file per range keeps the read at 10M rows and
    avoids a 20M-row shuffle.
    """
    from pyspark.sql import functions as F

    frame = spark.read.parquet(SOURCE.format(table=table))
    total_rows = frame.count()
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
            raise SystemExit(f"{table}: retained pk ranges are not contiguous at {next_min}")

    log(
        f"{table}: {total_rows} rows in {len(stats)} files; {len(groups)} distinct pk ranges; "
        f"keeping {len(selected)} files covering {covered} rows"
    )
    if expected_rows and covered != expected_rows:
        raise SystemExit(f"{table}: deduplicated rows {covered} != expected {expected_rows}")

    kept = spark.read.parquet(*selected)
    return kept.where(F.col("pk") < limit) if limit else kept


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


def build_index(spark, table, index, bits, segments):
    """Build one index. `segments` is optional: omitted, the connector splits by parallelism."""
    options = f"num_bits = {bits}" + (f", num_segments = {segments}" if segments else "")
    log(f"building ivf_rq ({options})")
    started = time.time()
    # CREATE INDEX replaces an existing index of the same name, so no explicit DROP is needed (and
    # DROP fails when the index does not exist yet).
    result = spark.sql(
        f"ALTER TABLE {table} CREATE INDEX {index} USING ivf_rq (vector) WITH ({options})"
    ).collect()
    log(f"built in {time.time() - started:.0f}s, fragments_indexed={result[0][0]}")
    return time.time() - started


def index_size(spark, table):
    """Sum the on-object-store bytes of the index directory via the dataset's own listing."""
    rows = spark.sql(f"SHOW INDEXES IN {table}").collect()
    return [dict(row.asDict()) for row in rows]


def load_truth(spark, limit):
    truth = {}
    for row in spark.read.parquet(SOURCE.format(table="sift10m_gt")).collect():
        ids = [int(i) for i in row["gt_ids"] if int(i) < limit][:10]
        if ids:
            truth[int(row["pk"])] = ids
    log(f"ground truth for {len(truth)} queries (ids filtered to < {limit})")
    return truth


def load_queries(spark, truth, count):
    rows = spark.read.parquet(SOURCE.format(table="sift10m_query")).collect()
    picked = [r for r in rows if int(r["pk"]) in truth]
    step = max(1, len(picked) // count)
    return [(int(r["pk"]), [float(v) for v in r["vector"]]) for r in picked[::step][:count]]


def search(spark, table, vector, refine):
    literal = "array(" + ", ".join(f"{v!r}" for v in vector) + ")"
    sql = f"""SELECT id FROM VECTOR_SEARCH(
                table => '{table}', query_vector => {literal},
                vector_column => 'vector', k => 10, refine_factor => {refine})
              ORDER BY _distance LIMIT 10"""
    started = time.time()
    rows = spark.sql(sql).collect()
    return [int(r["id"]) for r in rows], (time.time() - started) * 1000.0


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--prefix", required=True)
    parser.add_argument("--master", default="local[4]", help="Spark master; the pod defaults to k8s")
    parser.add_argument("--driver-memory", default="10g", help="driver heap; the pod has 32 GiB")
    parser.add_argument("--jars", required=True)
    parser.add_argument("--table", default=f"{CATALOG}.{NS}.sift10m")
    parser.add_argument("--index", default="sift_vec")
    parser.add_argument("--limit", type=int, default=10_000_000)
    parser.add_argument("--partitions", type=int, default=16)
    parser.add_argument("--segments", type=int, default=None, help="default: one per build task")
    parser.add_argument("--bits", default="1,4,8")
    parser.add_argument("--refines", default="1,10,30,100")
    parser.add_argument("--queries", type=int, default=20)
    parser.add_argument("--skip-write", action="store_true")
    parser.add_argument("--skip-build", action="store_true")
    parser.add_argument("--out", default="")
    parser.add_argument("--storage-endpoint", default="http://oss.i.shaipower.com")
    parser.add_argument("--conf", action="append", default=[])
    args = parser.parse_args()

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.appName("sift-bench")
        .master(args.master)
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
        # The pod's memory limit is 32 GiB; keep the native caches well under it.
        .config("spark.executorEnv.LANCE_INDEX_CACHE_SIZE", str(2 * 1024**3))
        .config("spark.executorEnv.LANCE_METADATA_CACHE_SIZE", str(512 * 1024**2))
        .config("spark.executorEnv.LANCE_ALLOCATOR_SIZE", str(2 * 1024**3))
        .config("spark.driver.extraJavaOptions", "--add-opens=java.base/java.nio=ALL-UNNAMED")
        .config("spark.executor.extraJavaOptions", "--add-opens=java.base/java.nio=ALL-UNNAMED")
    )
    for pair in args.conf:
        key, _, value = pair.partition("=")
        builder = builder.config(key.strip(), value.strip())
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    results = {"table": args.table, "rows": args.limit, "arms": []}
    try:
        truth = load_truth(spark, args.limit)
        queries = load_queries(spark, truth, args.queries)
        log(f"{len(queries)} queries selected")

        if not args.skip_write:
            base = plan_files(spark, "sift10m_base", args.limit, args.limit)
            results["rows"] = build_table(spark, base, args.table, args.partitions)

        for bits in [int(v) for v in args.bits.split(",") if v]:
            if not args.skip_build:
                build_index(spark, args.table, args.index, bits, args.segments)
            for refine in [int(v) for v in args.refines.split(",") if v]:
                latencies, recalls = [], []
                for pk, vector in queries:
                    ids, ms = search(spark, args.table, vector, refine)
                    latencies.append(ms)
                    expected = truth[pk]
                    recalls.append(len(set(ids) & set(expected)) / len(expected))
                arm = {
                    "num_bits": bits,
                    "refine_factor": refine,
                    "recall_at_10": round(statistics.fmean(recalls), 4),
                    "latency_ms_median": round(statistics.median(latencies), 1),
                    "latency_ms_p95": round(
                        sorted(latencies)[max(0, int(len(latencies) * 0.95) - 1)], 1
                    ),
                    "queries": len(queries),
                }
                results["arms"].append(arm)
                log(
                    "bits={num_bits} refine={refine_factor}: recall={recall_at_10} "
                    "median={latency_ms_median}ms p95={latency_ms_p95}ms".format(**arm)
                )
        results["indexes"] = index_size(spark, args.table)
    finally:
        out = args.out or os.path.expanduser("~/lance-tools/sift-bench-result.json")
        with open(out, "w", encoding="utf-8") as handle:
            json.dump(results, handle, indent=2)
        log(f"results written to {out}")
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
