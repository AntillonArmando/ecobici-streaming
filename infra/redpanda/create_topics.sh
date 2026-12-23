#!/usr/bin/env bash
# Creates the project topics. Idempotent: existing topics are left alone.
set -euo pipefail

create() {
  local name="$1"; shift
  if rpk topic describe "$name" >/dev/null 2>&1; then
    echo "topic $name already exists"
  else
    rpk topic create "$name" "$@"
  fi
}

# Status events: one message per station change. 7-day retention.
create ecobici.station_status.v1 \
  --partitions 3 --replicas 1 \
  -c retention.ms=604800000 \
  -c compression.type=producer

# Station catalog: only the latest version per station_id matters.
create ecobici.station_information.v1 \
  --partitions 3 --replicas 1 \
  -c cleanup.policy=compact \
  -c compression.type=producer

# Messages that failed validation (dead-letter queue).
create ecobici.dlq.v1 \
  --partitions 1 --replicas 1 \
  -c retention.ms=1209600000

# Producer heartbeat: one per cycle, used to detect ingestion gaps.
create ecobici.heartbeat.v1 \
  --partitions 1 --replicas 1 \
  -c retention.ms=2592000000

rpk topic list
