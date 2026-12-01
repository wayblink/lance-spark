#!/usr/bin/env python3
"""Smoke test for a Lance Spark catalog backed by the `dir` namespace.

Two modes:

  --check-env   report the facts a deployment depends on (P0 gate): Spark/JDK/OS/glibc,
                jar presence, storage root reachability, cache settings.
  (default)     run the end-to-end smoke: namespace, table, write, count, delete,
                vector index (skipped when the jar predates `ivf_rq`), VECTOR_SEARCH,
                tag read, REFRESH INDEX, drop.

Usage on a cluster (pyspark ships with Spark):

    spark-submit --jars hdfs:///apps/lance/lance-spark-bundle.jar \\
        scripts/smoke/dir_namespace_smoke.py --root hdfs://namenode:8020/lance-smoke

Usage from a local virtualenv:

    python3 scripts/smoke/dir_namespace_smoke.py --root /tmp/lance-smoke \\
        --jars path/to/lance-spark-bundle.jar

Exit code is 0 only when nothing FAILed; SKIPs are reported but do not fail the run.
"""

import argparse
import os
import platform
import shutil
import subprocess
import sys
import tempfile
import traceback

CATALOG = "smoke"
NS = "default"
TABLE = "items"
INDEX = "items_vec"
DIM = 8
ROWS = 64

RESULTS = []


def record(status, name, detail=""):
    RESULTS.append((status, name, detail))
    print(f"[{status:4}] {name}" + (f" — {detail}" if detail else ""))


class Skipped(Exception):
    """Raised when a check cannot run in this environment (not a failure)."""


def run_check(name, fn):
    try:
        detail = fn()
        record("PASS", name, detail or "")
    except Skipped as skip:
        record("SKIP", name, str(skip))
    except Exception as exc:  # noqa: BLE001 - the report is the point
        root = exc
        while root.__cause__ is not None:
            root = root.__cause__
        record("FAIL", name, f"{type(root).__name__}: {root}")
        if not isinstance(exc, AssertionError):
            traceback.print_exc(limit=3)
    return RESULTS[-1][0]


# ---------------------------------------------------------------- environment


def glibc_version():
    """Return (major, minor) of the running glibc, or None off Linux."""
    if platform.system() != "Linux":
        return None
    try:
        text = subprocess.run(
            ["ldd", "--version"], capture_output=True, text=True, check=False
        ).stdout
        for line in text.splitlines():
            if "GLIBC" in line and "release version" in line:
                token = line.strip().split()[-1]
                parts = token.split(".")
                return int(parts[0]), int(parts[1])
    except Exception:  # noqa: BLE001 - best effort only
        return None
    return None


def check_env(spark, args):
    sc = spark.sparkContext
    jvm = sc._jvm
    java_version = jvm.System.getProperty("java.version")
    spark_version = spark.version

    print("== environment ==")
    print(f"spark          : {spark_version}")
    print(f"java           : {java_version}")
    print(f"python         : {platform.python_version()}")
    print(f"os / arch      : {platform.system()} {platform.release()} / {platform.machine()}")
    glibc = glibc_version()
    print(f"glibc          : {glibc[0]}.{glibc[1]}" if glibc else "glibc          : n/a (not Linux)")
    print(f"catalog root   : {args.root}")
    print(f"jars           : {args.jars or '(supplied by spark-submit --jars)'}")
    for var in (
        "LANCE_INDEX_CACHE_SIZE",
        "LANCE_METADATA_CACHE_SIZE",
        "LANCE_ALLOCATOR_SIZE",
    ):
        print(f"{var:<22}: {spark.conf.get('spark.executorEnv.' + var, '(unset)')}")
    print()

    def glibc_gate():
        if glibc is None:
            raise Skipped("not Linux; glibc gate applies to Linux executors")
        if glibc < (2, 27):
            raise AssertionError(
                f"glibc {glibc[0]}.{glibc[1]} < 2.27; the Lance native library will not load"
            )
        return f"{glibc[0]}.{glibc[1]} >= 2.27"

    run_check("glibc >= 2.27 (native library)", glibc_gate)
    def spark_gate():
        major_minor = tuple(int(part) for part in spark_version.split(".")[:2])
        if major_minor < (3, 4):
            raise AssertionError(f"Spark {spark_version} is not supported")
        return f"Spark {spark_version}"

    run_check("spark >= 3.4", spark_gate)
    run_check(
        "storage root writable",
        lambda: _root_probe(spark, args),
    )
    return not any(status == "FAIL" for status, _, _ in RESULTS)


def _root_probe(spark, args):
    """Round-trip a namespace + table through the configured root."""
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.{NS}")
    full = f"{CATALOG}.{NS}.probe"
    spark.sql(f"DROP TABLE IF EXISTS {full} PURGE")
    spark.sql(f"CREATE TABLE {full} (id INT NOT NULL) USING lance")
    spark.sql(f"INSERT INTO {full} VALUES (1), (2)")
    rows = spark.sql(f"SELECT count(*) AS c FROM {full}").collect()[0]["c"]
    spark.sql(f"DROP TABLE IF EXISTS {full} PURGE")
    if rows != 2:
        raise AssertionError(f"expected 2 rows in the probe table, got {rows}")
    return f"wrote and read back {rows} rows under {args.root}"


# ---------------------------------------------------------------- smoke


def smoke(spark, args):
    full = f"{CATALOG}.{NS}.{TABLE}"

    def create_table():
        spark.sql(f"DROP TABLE IF EXISTS {full} PURGE")
        spark.sql(
            f"""CREATE TABLE {full} (
                    id INT NOT NULL,
                    body STRING,
                    vector ARRAY<FLOAT> NOT NULL
                ) USING lance
                TBLPROPERTIES ('vector.arrow.fixed-size-list.size' = '{DIM}')"""
        )
        return full

    def write_rows():
        rows = [(i, f"row{i}", [float(i)] * DIM) for i in range(ROWS)]
        (
            spark.createDataFrame(rows, "id INT, body STRING, vector ARRAY<FLOAT>")
            .repartition(2)
            .writeTo(full)
            .append()
        )
        return f"{ROWS} rows over 2 partitions"

    def count_rows():
        got = spark.sql(f"SELECT count(*) AS c FROM {full}").collect()[0]["c"]
        if got != ROWS:
            raise AssertionError(f"expected {ROWS} rows, got {got}")
        return f"{got} rows"

    def delete_rows():
        spark.sql(f"DELETE FROM {full} WHERE id >= {ROWS - 4}")
        got = spark.sql(f"SELECT count(*) AS c FROM {full}").collect()[0]["c"]
        if got != ROWS - 4:
            raise AssertionError(f"expected {ROWS - 4} rows after DELETE, got {got}")
        return f"deleted 4 rows, {got} left"

    def create_index():
        try:
            result = spark.sql(
                f"ALTER TABLE {full} CREATE INDEX {INDEX} USING ivf_rq (vector) "
                "WITH (num_bits = 8, num_segments = 2)"
            ).collect()
        except Exception as exc:  # noqa: BLE001
            message = str(exc)
            if "Unsupported index method" in message or "ivf_rq" in message:
                raise Skipped("jar predates CREATE INDEX ... USING ivf_rq (upstream 0.9.0-beta.2)")
            raise
        indexed = result[0][0]
        if indexed <= 0:
            raise AssertionError(f"index reported {indexed} indexed fragments")
        return f"{indexed} fragments indexed"

    def show_indexes():
        names = {
            row["name"]
            for row in spark.sql(f"SHOW INDEXES IN {full}").collect()
        }
        if INDEX not in names:
            raise Skipped("no vector index in this build")
        return ", ".join(sorted(names))

    def vector_search():
        try:
            rows = spark.sql(
                f"""SELECT id, _distance FROM VECTOR_SEARCH(
                        table => '{full}',
                        query_vector => array({', '.join(['0.0'] * DIM)}),
                        vector_column => 'vector',
                        k => 3,
                        refine_factor => 10)
                    ORDER BY _distance, id"""
            ).collect()
        except Exception as exc:  # noqa: BLE001
            if "ivf_rq" in str(exc) or "index" in str(exc).lower():
                raise Skipped(f"vector search unavailable in this build ({type(exc).__name__})")
            raise
        if not rows:
            raise AssertionError("VECTOR_SEARCH returned no rows")
        if rows[0]["id"] != 0:
            raise AssertionError(f"nearest neighbour should be id 0, got {rows[0]['id']}")
        return f"{len(rows)} rows, nearest id={rows[0]['id']}"

    def tag_read():
        spark.sql(f"ALTER TABLE {full} CREATE TAG IF NOT EXISTS smoke_snap")
        tagged = spark.read.option("tag", "smoke_snap").table(full)
        got = tagged.count()
        if got != ROWS - 4:
            raise AssertionError(f"tagged snapshot should hold {ROWS - 4} rows, got {got}")
        return f"tag smoke_snap read {got} rows"

    def refresh_index():
        try:
            spark.sql(
                f"ALTER TABLE {full} CREATE INDEX {INDEX} USING ivf_rq (vector) "
                "WITH (num_bits = 8, num_segments = 2)"
            ).collect()
        except Exception as exc:  # noqa: BLE001
            if "Unsupported index method" in str(exc) or "ivf_rq" in str(exc):
                raise Skipped("no vector index in this build")
            raise
        before = spark.sql(f"SELECT count(*) AS c FROM {full}").collect()[0]["c"]
        appended = [(10_000 + i, f"new{i}", [0.5] * DIM) for i in range(4)]
        (
            spark.createDataFrame(appended, "id INT, body STRING, vector ARRAY<FLOAT>")
            .coalesce(1)
            .writeTo(full)
            .append()
        )
        result = spark.sql(f"ALTER TABLE {full} REFRESH INDEX {INDEX}").collect()
        indexed = result[0][0]
        after = spark.sql(f"SELECT count(*) AS c FROM {full}").collect()[0]["c"]
        if after != before + 4:
            raise AssertionError(f"append changed the row count unexpectedly: {before} -> {after}")
        return f"refreshed {indexed} fragment(s), {after} rows"

    def drop_table():
        spark.sql(f"DROP TABLE IF EXISTS {full} PURGE")
        left = [
            row[1]
            for row in spark.sql(f"SHOW TABLES IN {CATALOG}.{NS}").collect()
            if row[1] == TABLE
        ]
        if left:
            raise AssertionError("table still visible after DROP")
        return "dropped"

    for name, fn in (
        ("create table", create_table),
        ("write rows", write_rows),
        ("count rows", count_rows),
        ("delete rows", delete_rows),
        ("create vector index", create_index),
        ("show indexes", show_indexes),
        ("vector search", vector_search),
        ("tag read", tag_read),
        ("refresh index", refresh_index),
        ("drop table", drop_table),
    ):
        if run_check(name, fn) == "FAIL":
            print("\nstopping: a check failed and later checks depend on it")
            return False
    return True


# ---------------------------------------------------------------- main


def build_spark(args):
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.appName("lance-dir-smoke")
        .master(args.master)
        .config("spark.ui.enabled", "false")
        .config(f"spark.sql.catalog.{CATALOG}", "org.lance.spark.LanceNamespaceSparkCatalog")
        .config(f"spark.sql.catalog.{CATALOG}.impl", "dir")
        .config(f"spark.sql.catalog.{CATALOG}.root", args.root)
        .config(
            "spark.sql.extensions", "org.lance.spark.extensions.LanceSparkSessionExtensions"
        )
    )
    # Local runs use a virtualenv interpreter while executors default to the system python, and
    # PySpark refuses to mix minor versions. Setting spark.pyspark.python alone was not enough in
    # practice, so pin the environment variables too; a cluster run can override with
    # --worker-python or an existing PYSPARK_PYTHON.
    worker_python = args.worker_python or os.environ.get("PYSPARK_PYTHON") or sys.executable
    os.environ["PYSPARK_PYTHON"] = worker_python
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    builder = builder.config("spark.pyspark.driver.python", sys.executable)
    builder = builder.config("spark.pyspark.python", worker_python)
    if args.jars:
        builder = builder.config("spark.jars", args.jars)
    for pair in args.conf:
        key, _, value = pair.partition("=")
        builder = builder.config(key.strip(), value.strip())
    return builder.getOrCreate()


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--root", help="catalog root; a temp dir is created when omitted")
    parser.add_argument("--jars", help="bundle jar (omit when spark-submit supplies it)")
    parser.add_argument("--master", default="local[2]")
    parser.add_argument("--conf", action="append", default=[], metavar="KEY=VALUE")
    parser.add_argument(
        "--worker-python",
        help="interpreter for executors; defaults to $PYSPARK_PYTHON or the driver interpreter",
    )
    parser.add_argument("--check-env", action="store_true", help="report P0 environment facts only")
    args = parser.parse_args(argv)

    temp_root = None
    if not args.root:
        temp_root = tempfile.mkdtemp(prefix="lance-smoke-")
        args.root = temp_root

    spark = build_spark(args)
    spark.sparkContext.setLogLevel("ERROR")
    try:
        if args.check_env:
            ok = check_env(spark, args)
        else:
            print(f"== smoke: dir namespace at {args.root} ==\n")
            ok = smoke(spark, args)
    finally:
        spark.stop()
        if temp_root:
            shutil.rmtree(temp_root, ignore_errors=True)

    passed = sum(1 for status, _, _ in RESULTS if status == "PASS")
    skipped = sum(1 for status, _, _ in RESULTS if status == "SKIP")
    failed = sum(1 for status, _, _ in RESULTS if status == "FAIL")
    print(f"\n{passed} passed, {skipped} skipped, {failed} failed")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
