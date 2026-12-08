#!/bin/bash
# creates .env with random secrets (never committed)
set -euo pipefail
cd "$(dirname "$0")/.."
[ -f .env ] && { echo ".env already exists, left unchanged"; exit 0; }
rnd() { LC_ALL=C tr -dc 'A-Za-z0-9' </dev/urandom | head -c "$1" || true; }
cat > .env <<E
FW_SESSION_SECRET=$(rnd 40)
FW_PWD_GOVERNANCE=$(rnd 12)
FW_PWD_ANALYST_JEN=$(rnd 12)
FW_PWD_ANALYST_SIL=$(rnd 12)
E
chmod 600 .env
mkdir -p data/ops
echo "wrote .env"
