#!/usr/bin/env bash
# Checks a running demo from outside. Usage: scripts/smoke.sh [base URL]
# Needs bash, curl and jq. CI runs it against the Docker stack.
set -euo pipefail

base="${1:-http://127.0.0.1:8210}"
state() { curl -fsS --max-time 30 --retry 20 --retry-delay 1 "$base/demo/state"; }
expect() { # description, jq condition, JSON
  if ! jq -e "$2" <<< "$3" > /dev/null; then echo "FAILED: $1"; jq '{postgres, traffic, pool: .proxy.pools[0]}' <<< "$3"; exit 1; fi
  echo "ok: $1"
}

# Waits until 200 transactions more than now have been checked.
target=$(($(state | jq .traffic.transactions) + 200))
for _ in $(seq 120); do
  now=$(state)
  if [ "$(jq .traffic.transactions <<< "$now")" -ge "$target" ]; then break; fi
  sleep 1
done
expect "transactions go through" ".traffic.transactions >= $target" "$now"

crash=$(curl -fsS --max-time 60 -X POST "$base/demo/crash")
if ! jq -e '.rowsLeft == 0' <<< "$crash" > /dev/null; then echo "FAILED: rows of crashed clients are left: $crash"; exit 1; fi
echo "ok: nothing is left of 8 crashed clients"

now=$(state)
expect "more clients than connections" '(.proxy.clients | length) > .proxy.pools[0].size' "$now"
expect "PostgreSQL never counted more connections than allowed" '.postgres.most <= .proxy.pools[0].size and .postgres.most > 0' "$now"
expect "no client got a wrong answer" '.traffic.wrong == 0' "$now"
expect "no client saw traces of another" '.traffic.traces == 0' "$now"
