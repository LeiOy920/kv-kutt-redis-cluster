#!/bin/sh
set -eu
cd "$(dirname "$0")"
compose() { docker compose -f docker-compose.yml "$@"; }

case ${1:-} in
  ""|--apps) ;;
  *) echo "usage: healthcheck.sh [--apps]" >&2; exit 2 ;;
esac

compose exec -T sql sh -ec 'pg_isready -h 127.0.0.1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"'
for service in queue-redis single; do
  compose exec -T "$service" sh -ec '
    if [ -z "$REDISCLI_AUTH" ]; then unset REDISCLI_AUTH; fi
    redis-cli ping | grep -qx PONG'
  echo "$service PONG"
done
compose run --rm --no-deps -T cluster-init --check
if [ "${1:-}" = --apps ]; then
  for port in 3001 3002; do
    case $port in 3001) id=A ;; 3002) id=B ;; esac
    curl -fsS --max-time 5 "http://127.0.0.1:$port/api/kv-metrics" |
      grep -Eq "\"instanceId\"[[:space:]]*:[[:space:]]*\"$id\""
    echo "app-$id :$port OK"
  done
fi
