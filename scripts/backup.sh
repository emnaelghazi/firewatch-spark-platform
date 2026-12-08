#!/bin/bash
# Back up what cannot be recomputed: raw (as received) and the access log. Usage: backup.sh | backup.sh restore DIR
set -euo pipefail
source "$(dirname "$0")/env.sh"
if [ "${1:-}" = "restore" ]; then
  $DC exec -T namenode rm -rf /tmp/restore_raw
  $DC cp "$2/raw" namenode:/tmp/restore_raw
  $DC exec -T namenode bash -c 'hdfs dfs -mkdir -p /firewatch && hdfs dfs -rm -r -f /firewatch/raw && hdfs dfs -put /tmp/restore_raw /firewatch/raw && hdfs dfs -chmod 700 /firewatch/raw'
  echo "raw restored; rebuild with the Spark jobs 01, 02, 03"
else
  OUT="backup/$(date -u +%Y%m%dT%H%M%S)"; mkdir -p "$OUT"
  $DC exec -T namenode bash -c 'rm -rf /tmp/bk && hdfs dfs -get /firewatch/raw /tmp/bk'
  $DC cp namenode:/tmp/bk "$OUT/raw"
  $DC cp dashboard:/audit/access.jsonl "$OUT/access.jsonl" 2>/dev/null || echo "no access log yet"
  (cd "$OUT" && find . -type f ! -name SHA256SUMS -exec sha256sum {} + > SHA256SUMS)
  echo "backup in $OUT"
fi
