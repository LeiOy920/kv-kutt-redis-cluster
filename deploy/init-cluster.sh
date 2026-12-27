#!/bin/sh
set -eu
case ${1:-} in
  ""|--check) ;;
  *) echo "usage: init-cluster.sh [--check]" >&2; exit 2 ;;
esac
if [ -z "${REDISCLI_AUTH:-}" ]; then unset REDISCLI_AUTH; fi
prefix=${KV_SUBNET_PREFIX:-172.29.88}
hosts="$prefix.11 $prefix.12 $prefix.13 $prefix.14 $prefix.15 $prefix.16"

query() {
  timeout 4 redis-cli --raw -h "$host" "$@" | tr -d '\r'
}

inspect() {
  clean=0
  ready=0
  membership=""
  for host in $hosts; do
    info=$(query cluster info)
    nodes=$(query cluster nodes)
    if [ "${verbose:-0}" = 1 ]; then
      printf '%s\n' "=== $host ===" "$info" "$nodes" >&2
    fi

    # A lone, empty master with no prior epoch is the only safe create candidate.
    if echo "$info" | grep -qx 'cluster_slots_assigned:0' &&
       echo "$info" | grep -qx 'cluster_known_nodes:1' &&
       echo "$info" | grep -qx 'cluster_current_epoch:0' &&
       echo "$nodes" | awk 'NR==1 && $3=="myself,master" && $8=="connected" && NF==8 {ok=1}
         END {exit !(NR==1 && ok)}' &&
       [ "$(query dbsize)" = 0 ]; then
      clean=$((clean + 1))
      continue
    fi

    if echo "$info" | grep -qx 'cluster_state:ok' &&
       echo "$info" | grep -qx 'cluster_slots_assigned:16384' &&
       echo "$info" | grep -qx 'cluster_slots_ok:16384' &&
       echo "$nodes" | awk '
         {sub(/^myself,/, "", $3)}
         $8 != "connected" {bad=1}
         $3=="master" && NF>8 {masters[$1]=1; m++}
         $3=="slave" {replicas[$4]++; r++}
         END {
           for (id in masters) if (replicas[id]!=1) bad=1
           exit !(NR==6 && m==3 && r==3 && !bad)
         }'; then
      view=$(echo "$nodes" | awk '{sub(/^myself,/, "", $3); print $1,$3,$4}' | sort)
      if [ -z "$membership" ]; then membership=$view; fi
      if [ "$view" = "$membership" ]; then ready=$((ready + 1)); fi
    fi
  done
}

for host in $hosts; do
  attempts=0
  until [ "$(query ping)" = PONG ]; do
    attempts=$((attempts + 1))
    if [ "$attempts" -ge 30 ]; then echo "PING failed: $host" >&2; exit 1; fi
    sleep 1
  done
done

inspect
if [ "$clean" = 6 ] && [ "${1:-}" != --check ]; then
  echo "Six empty nodes. Creating Redis Cluster."
  timeout 120 redis-cli --cluster create "$prefix.11:6379" "$prefix.12:6379" "$prefix.13:6379" \
    "$prefix.14:6379" "$prefix.15:6379" "$prefix.16:6379" --cluster-replicas 1 --cluster-yes ||
    { verbose=1; inspect; exit 1; }
fi

# Existing volumes may still be converging after a simultaneous restart.
attempts=0
while [ "$ready" != 6 ]; do
  if [ "$attempts" -ge 30 ] || { [ "$clean" = 6 ] && [ "${1:-}" = --check ]; }; then
    echo "Incomplete cluster ($ready/6 healthy, $clean/6 empty). Preserving all volumes." >&2
    verbose=1
    inspect
    exit 1
  fi
  attempts=$((attempts + 1))
  sleep 1
  inspect
done
echo "Redis Cluster OK: cluster_state:ok cluster_slots_assigned:16384, 3 masters, 3 replicas (all six views)"
