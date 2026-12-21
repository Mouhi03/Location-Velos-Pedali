#!/usr/bin/env bash
# Lance l'analyse GraphX (Scala) sur le cluster, depuis le conteneur jupyter :
#   docker exec -it jupyter bash scripts/run_graphx.sh
# (ou depuis la machine hote : docker exec -it jupyter bash /home/spark/work/scripts/run_graphx.sh)
set -euo pipefail
SPARK_HOME="${SPARK_HOME:-/opt/spark}"
MASTER="${SPARK_MASTER_URL:-spark://spark-master:7077}"
SCRIPT="${1:-/home/spark/work/scala/GraphXAnalysis.scala}"
"$SPARK_HOME/bin/spark-shell" --master "$MASTER" \
  --conf spark.driver.host="${SPARK_DRIVER_HOST:-jupyter}" --conf spark.driver.bindAddress=0.0.0.0 \
  --conf spark.executor.memory=1g --conf spark.cores.max=4 --conf spark.sql.shuffle.partitions=8 \
  --conf spark.sql.session.timeZone=UTC \
  --conf spark.hadoop.fs.s3a.endpoint="${S3_ENDPOINT:-http://minio:9000}" \
  --conf spark.hadoop.fs.s3a.access.key="${S3_ACCESS_KEY:-minioadmin}" \
  --conf spark.hadoop.fs.s3a.secret.key="${S3_SECRET_KEY:-minioadmin}" \
  --conf spark.hadoop.fs.s3a.path.style.access=true \
  --conf spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem \
  --conf spark.hadoop.fs.s3a.connection.ssl.enabled=false \
  -i "$SCRIPT" < /dev/null
