#!/usr/bin/env bash
# Chaos test against the docker-compose cluster:
#   1. submit a batch of bench runs (each: STEPS sequential activities of STEP_MS)
#   2. every INTERVAL seconds, SIGKILL a random worker node and bring it back DOWNTIME seconds later
#   3. wait until every run has finished, then ask the cluster to verify the event histories
#
#   cd deploy && docker compose up -d --build && cd .. && ./scripts/chaos.sh
set -euo pipefail

API=${API:-http://localhost:8080}
RUNS=${RUNS:-300}
STEPS=${STEPS:-20}
STEP_MS=${STEP_MS:-100}
INTERVAL=${INTERVAL:-15}
DOWNTIME=${DOWNTIME:-10}
KILLS=${KILLS:-6}
COMPOSE="docker compose -f deploy/docker-compose.yml"

echo ">> submitting $RUNS bench runs ($STEPS steps x ${STEP_MS}ms)"
for i in $(seq 1 "$RUNS"); do
  curl -sf -o /dev/null -X POST "$API/api/runs" -H 'Content-Type: application/json' \
       -d "{\"type\":\"bench\",\"input\":{\"steps\":$STEPS,\"activityMillis\":$STEP_MS}}"
done

for k in $(seq 1 "$KILLS"); do
  sleep "$INTERVAL"
  victim="node-$(( (RANDOM % 3) + 1 ))"
  echo ">> [$k/$KILLS] kill -9 $victim   $(curl -sf "$API/api/stats" || true)"
  $COMPOSE kill -s SIGKILL "$victim" >/dev/null
  sleep "$DOWNTIME"
  $COMPOSE start "$victim" >/dev/null
done

echo ">> waiting for all runs to finish"
while true; do
  stats=$(curl -sf "$API/api/stats")
  echo "   $stats"
  if echo "$stats" | grep -q '"RUNNABLE":0,"RUNNING":0,"WAITING":0'; then break; fi
  sleep 5
done

echo ">> verification"
curl -sf "$API/api/verify"
echo
