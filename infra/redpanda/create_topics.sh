#!/usr/bin/env bash
# Crea los topics del proyecto. Es idempotente: si ya existen, no falla.
set -euo pipefail

create() {
  local name="$1"; shift
  if rpk topic describe "$name" >/dev/null 2>&1; then
    echo "topic $name ya existe"
  else
    rpk topic create "$name" "$@"
  fi
}

# Eventos de estado: un mensaje por cambio de estación. Retención 7 días.
create ecobici.station_status.v1 \
  --partitions 3 --replicas 1 \
  -c retention.ms=604800000 \
  -c compression.type=producer

# Catálogo de estaciones: solo importa la última versión por station_id.
create ecobici.station_information.v1 \
  --partitions 3 --replicas 1 \
  -c cleanup.policy=compact \
  -c compression.type=producer

# Mensajes que no pasaron validación (dead letter queue).
create ecobici.dlq.v1 \
  --partitions 1 --replicas 1 \
  -c retention.ms=1209600000

# Latido del productor: uno por ciclo, sirve para detectar huecos de ingesta.
create ecobici.heartbeat.v1 \
  --partitions 1 --replicas 1 \
  -c retention.ms=2592000000

rpk topic list
