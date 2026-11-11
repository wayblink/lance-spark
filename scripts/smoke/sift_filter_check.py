#!/usr/bin/env python3
"""Check whether filtering the parquet data dir by `pk < N` reproduces the benchmark table.

The Iceberg table's data directory can hold files from more than one snapshot (it held
20,000,000 rows for a table the benchmark treats as 10,000,000), so reading it directly is only
valid if the filter below yields exactly N distinct ids. This prints the evidence.

    python3 sift_filter_check.py --base hdfs://.../sift10m_base/data --limit 10000000
"""

import argparse
import os
import sys


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--base", required=True)
    parser.add_argument("--limit", type=int, default=10_000_000)
    args = parser.parse_args()

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    spark = (
        SparkSession.builder.appName("sift-filter-check")
        .master("local[2]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    try:
        frame = spark.read.parquet(args.base)
        total = frame.count()
        kept = frame.where(F.col("pk") < args.limit)
        kept_count = kept.count()
        stats = kept.select(
            F.min("pk").alias("mn"), F.max("pk").alias("mx"), F.countDistinct("pk").alias("distinct")
        ).collect()[0]
        print(
            "TOTAL={} KEPT={} MIN={} MAX={} DISTINCT={}".format(
                total, kept_count, stats["mn"], stats["mx"], stats["distinct"]
            )
        )
        print(
            "VERDICT:",
            "aligned" if kept_count == args.limit == stats["distinct"] else "MISALIGNED",
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
