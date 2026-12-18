#!/bin/bash
# Waits for Spark Master + Worker readiness, then submits the streaming job.
# Uses python3 urllib only - curl is not in the apache/spark image.
set -e

echo "[submit] Waiting for Spark Master..."
until python3 -c "
import urllib.request, sys
try:
    urllib.request.urlopen('http://spark-master:8080/json/', timeout=3)
    sys.exit(0)
except Exception:
    sys.exit(1)
" 2>/dev/null; do
    sleep 3
done
echo "[submit] Master ready."

echo "[submit] Waiting for alive Worker..."
while true; do
    WORKERS=$(python3 -c "
import urllib.request, json
try:
    d = json.loads(urllib.request.urlopen('http://spark-master:8080/json/', timeout=3).read())
    print(d.get('aliveworkers', 0))
except Exception:
    print(0)
" 2>/dev/null)
    echo "[submit] Alive workers: $WORKERS"
    [ "$WORKERS" -gt "0" ] && break
    sleep 5
done
echo "[submit] Submitting spark_streaming.py..."

exec /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 \
    --deploy-mode client \
    --conf spark.driver.memory=512m \
    --conf spark.driver.host=spark-submit \
    --conf spark.executor.memory=768m \
    --conf spark.executor.memoryOverhead=384m \
    --conf spark.sql.shuffle.partitions=4 \
    /opt/spark-app/spark_streaming.py
