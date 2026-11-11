#!/usr/bin/env python3
"""Pre-flight for the SIFT benchmark: schema, a 100k-row Lance write, a tiny ivf_rq.

Reads the Hive-warehouse Parquet that the iceberg-index benchmark used, so both sides measure the
same bytes. Writes only a probe table under the given prefix and drops it.

    python3 sift_probe.py --prefix s3://shidapeng/lance-bench --rows 100000
"""

import argparse
import os
import sys
import time

CATALOG = "bench"
NS = "default"
DIM = 128


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--base",
        default=(
            "hdfs://hdfs-namenode-0001.host.platform.basemind.com:8020"
            "/spark-warehouse/sparkann.db/sift10m_base"
        ),
    )
    parser.add_argument("--prefix", required=True, help="catalog root, e.g. s3://bucket/prefix")
    parser.add_argument("--jars", required=True)
    parser.add_argument("--rows", type=int, default=100_000)
    parser.add_argument(
        "--storage-endpoint", default="http://oss.i.shaipower.com", help="S3 endpoint"
    )
    parser.add_argument("--conf", action="append", default=[], metavar="KEY=VALUE")
    args = parser.parse_args()

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    builder = (
        SparkSession.builder.appName("sift-probe")
        .master("local[2]")
        .config("spark.ui.enabled", "false")
        .config("spark.jars", args.jars)
        .config("spark.sql.catalog." + CATALOG, "org.lance.spark.LanceNamespaceSparkCatalog")
        .config("spark.sql.catalog." + CATALOG + ".impl", "dir")
        .config("spark.sql.catalog." + CATALOG + ".root", args.prefix)
        .config("spark.sql.extensions", "org.lance.spark.extensions.LanceSparkSessionExtensions")
        .config("spark.sql.catalog." + CATALOG + ".storage.endpoint", args.storage_endpoint)
        .config("spark.sql.catalog." + CATALOG + ".storage.region", "us-east-1")
        .config("spark.sql.catalog." + CATALOG + ".storage.allow_http", "true")
    )
    for pair in args.conf:
        key, _, value = pair.partition("=")
        builder = builder.config(key.strip(), value.strip())
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    try:
        print("== source schema ==")
        source = spark.read.parquet(args.base)
        print(source.schema.simpleString())
        vector_column = None
        for field in source.schema.fields:
            if field.dataType.typeName() == "array":
                vector_column = field.name
                break
        print(f"vector column: {vector_column!r}")
        if vector_column is None:
            raise SystemExit("no array column found; adjust the probe")
        sample = source.select(F.col(vector_column)).head(1)[0][0]
        print(f"dimension: {len(sample)}, first values: {list(sample[:4])}")

        print(f"\n== write {args.rows} rows to lance ==")
        started = time.time()
        table = f"{CATALOG}.{NS}.sift_probe"
        spark.sql(f"DROP TABLE IF EXISTS {table} PURGE")
        spark.sql(
            f"""CREATE TABLE {table} (id BIGINT, vector ARRAY<FLOAT> NOT NULL) USING lance
                TBLPROPERTIES ('vector.arrow.fixed-size-list.size' = '{DIM}')"""
        )
        (
            source.select(
                F.col("id").cast("bigint") if "id" in source.columns else F.monotonically_increasing_id().alias("id"),
                F.transform(F.col(vector_column), lambda x: x.cast("float")).alias("vector"),
            )
            .limit(args.rows)
            .repartition(4)
            .writeTo(table)
            .append()
        )
        write_seconds = time.time() - started
        written = spark.sql(f"SELECT count(*) AS c FROM {table}").collect()[0]["c"]
        print(f"wrote {written} rows in {write_seconds:.1f}s")

        print("\n== build ivf_rq (num_bits=8, num_segments=2) ==")
        started = time.time()
        result = spark.sql(
            f"ALTER TABLE {table} CREATE INDEX probe_vec USING ivf_rq (vector) "
            "WITH (num_bits = 8, num_segments = 2)"
        ).collect()
        build_seconds = time.time() - started
        print(f"built in {build_seconds:.1f}s, fragments_indexed={result[0][0]}")

        print("\n== search ==")
        query = "array(" + ", ".join(str(float(v)) for v in sample[:DIM]) + ")"
        started = time.time()
        rows = spark.sql(
            f"""SELECT id, _distance FROM VECTOR_SEARCH(
                    table => '{table}', query_vector => {query},
                    vector_column => 'vector', k => 10, refine_factor => 10)
                ORDER BY _distance LIMIT 10"""
        ).collect()
        print(f"{len(rows)} rows in {time.time() - started:.2f}s; top id={rows[0]['id']} dist={rows[0]['_distance']:.1f}")

        spark.sql(f"DROP TABLE IF EXISTS {table} PURGE")
        print("\nprobe table dropped; OK")
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
