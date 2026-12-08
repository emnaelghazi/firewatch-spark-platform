#!/bin/bash
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p data/ops
AT="$(date -u +%H:%M:%SZ)"
docker stats --no-stream --format "{\"name\":\"{{.Name}}\",\"cpu\":\"{{.CPUPerc}}\",\"mem\":\"{{.MemUsage}}\",\"at\":\"$AT\"}" > data/ops/docker_stats.jsonl
