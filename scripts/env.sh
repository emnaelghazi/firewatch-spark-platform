# sourced by the other scripts
cd "$(dirname "${BASH_SOURCE[0]}")/.."
export MSYS_NO_PATHCONV=1   # Git Bash on Windows must not rewrite /paths
DC="docker compose -f docker-compose.yml -f docker-compose.dashboard.yml"
submit() {
  $DC exec -T -e FW_RUN_ID="${FW_RUN_ID:-}" spark-driver /usr/local/spark/bin/spark-submit \
    --master spark://spark-master:7077 --conf spark.driver.host=spark-driver \
    --driver-memory 1g --executor-memory 1g --total-executor-cores 4 "/jobs/$1"
}
