#!/bin/bash
# generate -> HDFS -> Spark -> MapReduce -> compare. Safe to run again: every step overwrites its output.
set -euo pipefail
source "$(dirname "$0")/env.sh"
export FW_RUN_ID="$(date -u +%Y%m%dT%H%M%S)"
hd() { $DC exec -T namenode hdfs "$@"; }

echo "== 1 generate"
if [ -f data/firms.csv ]; then FIRMS="--firms /data/firms.csv"; else FIRMS=""; fi
$DC exec -T spark-driver python /data/generate.py --out /data --rows 1000000 --seed 3 $FIRMS

echo "== 2 load raw into HDFS"
hd dfsadmin -safemode wait
hd dfs -mkdir -p /firewatch/{raw/events,raw/dims,clean,restricted,rejects,curated,gold,quality,mr,audit,_tmp}
hd dfs -chmod 755 /firewatch /firewatch/gold /firewatch/quality
hd dfs -chmod 700 /firewatch/{raw,clean,restricted,rejects,curated,mr,audit,_tmp}
hd dfs -put -f /data/raw/fire_events.csv /firewatch/raw/events/
hd dfs -put -f /data/raw/generation_manifest.json /firewatch/raw/
$DC exec -T namenode bash -c 'hdfs dfs -put -f /data/dims/*.csv /firewatch/raw/dims/'

echo "== 3 Spark ELT, curated, gold"
submit 01_elt_clean.py
submit 02_curated.py
submit 03_gold.py

echo "== 4 MapReduce cross-check"
submit 06_mr_export.py
$DC exec -T namenode bash /mapreduce/run_mr.sh
submit 07_mr_compare.py

echo "== 5 resources snapshot"
bash scripts/stats_snapshot.sh
echo "pipeline finished: run id $FW_RUN_ID"
