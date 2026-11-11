#!/usr/bin/env python3
"""Print the SIFT source table's columns, row count and id range.

Run before the benchmark so the runner knows the id column's semantics: the
Iceberg table carries an explicit `id`, and the ground truth refers to it.

    python3 sift_source_check.py --base hdfs://.../sift10m_base/data
"""

import argparse
import os
import sys


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--base", required=True)
    parser.add_argument("--rows", type=int, default=0, help="count only; 0 counts everything")
    args = parser.parse_args()

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    spark = (
        SparkSession.builder.appName("sift-source-check")
        .master("local[2]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    try:
        frame = spark.read.parquet(args.base)
        print("COLUMNS:", frame.columns)
        print("SCHEMA:", frame.schema.simpleString())
        print("COUNT:", frame.count())
        if "id" in frame.columns:
            row = frame.select(
                F.min("id").alias("mn"),
                F.max("id").alias("mx"),
                F.countDistinct("id").alias("distinct_ids"),
            ).collect()[0]
            print(
                "ID: min={} max={} distinct={}".format(
                    row["mn"], row["mx"], row["distinct_ids"]
                )
            )
        else:
            print("ID: no `id` column; row order is the only identity")
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
