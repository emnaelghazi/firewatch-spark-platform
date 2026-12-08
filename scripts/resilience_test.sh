#!/bin/bash
# Q7: DataNode failure, then restart with and without volumes
set -euo pipefail
source "$(dirname "$0")/env.sh"
report() { echo "--- $1"; $DC exec -T namenode hdfs dfsadmin -report | grep -E "Live datanodes|Dead datanodes|Under replicated"; }
count() { submit count_rows.py 2>/dev/null | grep ROWS; }

report before; count
$DC stop datanode2; echo "waiting 90 s for the NameNode to declare the node dead"; sleep 90
report "during (datanode2 stopped)"; count
echo "NOW reload the dashboard and take the screenshot, then press Enter"; read -r
$DC start datanode2; sleep 60
report after
echo "--- restart keeping volumes"; $DC down; $DC up -d --wait; count
cat <<'MSG'
Destructive half of the test (run by hand when you are ready to rebuild):
  docker compose -f docker-compose.yml -f docker-compose.dashboard.yml down -v
  docker compose -f docker-compose.yml -f docker-compose.dashboard.yml up -d --wait
  docker compose -f docker-compose.yml -f docker-compose.dashboard.yml exec namenode hdfs dfs -ls /firewatch   # expected: No such file
  bash scripts/run_pipeline.sh
MSG
