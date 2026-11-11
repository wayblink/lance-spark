#!/usr/bin/env bash
# Submit the aligned SIFT 10M benchmark to cluster A.
#
# Runs on the dev pod. Reads the S3 credentials from ~/.aws/credentials and hands them to the driver
# and executors both as AWS_* env vars and as catalog storage options, because the driver JVM does not
# inherit the submitting shell's environment.
#
#   ./submit_sift_bench.sh [name] [prefix] [extra spark-submit args...]
#
# BENCH_ARGS overrides the benchmark arguments, e.g. BENCH_ARGS="--bits 4 --refines 1,10".
set -euo pipefail

NAME="${1:-lance-sift10m}"
PREFIX="${2:-s3://shidapeng/lance-bench}"
shift 2 || true

export KUBECONFIG=/home/wanganyang/workspace/k8s-config/clusterA.yaml
export HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop

CREDS="$HOME/.aws/credentials"
KEY=$(awk '/^\[shai\]/{f=1} f&&/^aws_access_key_id/{print $3; exit}' "$CREDS")
SECRET=$(awk '/^\[shai\]/{f=1} f&&/^aws_secret_access_key/{print $3; exit}' "$CREDS")
if [[ -z "$KEY" || -z "$SECRET" ]]; then
  echo "could not read the [shai] credentials from $CREDS" >&2
  exit 2
fi

LOG="$HOME/lance-tools/k8s-submit-${NAME}.log"
nohup /opt/spark/bin/spark-submit \
  --master k8s://https://10.130.17.1:6443 \
  --deploy-mode cluster \
  --name "$NAME" \
  --conf spark.kubernetes.container.image=hub.i.basemind.com/spark/sparkann-e2e:lance-spark-ivfrq-py-20261111 \
  --conf spark.kubernetes.namespace=spark \
  --conf spark.kubernetes.authenticate.driver.serviceAccountName=spark-ops-admin-sa \
  --conf spark.kubernetes.file.upload.path=hdfs://hdfs-namenode-0001.host.platform.basemind.com:8020/user/wanganyang/sparkann/staging \
  --conf spark.kubernetes.container.image.pullPolicy=IfNotPresent \
  --conf spark.executor.instances=4 \
  --conf spark.executor.cores=1 \
  --conf spark.executor.memory=6g \
  --conf spark.executor.memoryOverhead=2g \
  --conf spark.driver.memory=4g \
  --conf spark.driver.memoryOverhead=2g \
  --conf spark.pyspark.python=/usr/bin/python3 \
  --conf spark.pyspark.driver.python=/usr/bin/python3 \
  --conf spark.sql.catalog.bench.storage.access_key_id="$KEY" \
  --conf spark.sql.catalog.bench.storage.secret_access_key="$SECRET" \
  --conf spark.kubernetes.driverEnv.AWS_ACCESS_KEY_ID="$KEY" \
  --conf spark.kubernetes.driverEnv.AWS_SECRET_ACCESS_KEY="$SECRET" \
  --conf spark.kubernetes.executorEnv.AWS_ACCESS_KEY_ID="$KEY" \
  --conf spark.kubernetes.executorEnv.AWS_SECRET_ACCESS_KEY="$SECRET" \
  --conf spark.kubernetes.driverEnv.LANCE_ALLOCATOR_SIZE=2147483648 \
  --conf spark.executorEnv.LANCE_ALLOCATOR_SIZE=1073741824 \
  --conf spark.executorEnv.LANCE_INDEX_CACHE_SIZE=1073741824 \
  --conf spark.executorEnv.LANCE_METADATA_CACHE_SIZE=268435456 \
  "$@" \
  hdfs:///user/wanganyang/lance-tools/sift_bench.py \
  --prefix "$PREFIX" \
  --jars /opt/spark/jars/lance-spark-bundle-3.5_2.12-0.9.0-beta.2.jar \
  --skip-write \
  ${BENCH_ARGS:---bits 1,3,4 --refines 1,3,10,30,100 --queries 15 --warmup 3 --repeats 2 --segments 8} \
  --out /tmp/sift10m-cluster.json \
  > "$LOG" 2>&1 &

echo "submitted $NAME, log $LOG"
