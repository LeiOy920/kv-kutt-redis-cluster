#!/bin/bash
set -euo pipefail
umask 077
cd "$(dirname "$0")/../../.."
# Fail before touching any test configuration if the local Docker Engine cannot be reached.
if ! docker info --format '{{.ServerVersion}}' >/dev/null; then
  echo 'Cannot reach Docker Engine. Check Docker Desktop is running and this terminal has permission to access its Docker context.' >&2
  exit 1
fi
folder=$(mktemp -d "$PWD/results/t3-http-XXXXXXXX")
echo "T3 HTTP log: $folder/http.log"
docker compose -f deploy/docker-compose.yml exec -T -w /app/code/kv-opt/replica-router app-a node --input-type=commonjs - < code/kv-opt/replica-router/check-http.js 2>&1 | tee "$folder/http.log"
