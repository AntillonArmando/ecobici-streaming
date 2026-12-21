# ECOBICI Streaming

Pipeline de datos en tiempo real sobre la disponibilidad de bicicletas de **ECOBICI** (CDMX), construido con el feed público [GBFS](https://gbfs.org/) del sistema.

> Estado: **Fase 3 — Calidad de datos y orquestación** ✅

## Arquitectura

```mermaid
flowchart LR
    A[GBFS ECOBICI] -->|poll 30s| B[Productor Python]
    B --> C[(Redpanda<br/>station_status / station_information / dlq)]
    C -->|Structured Streaming| D[bronze/events<br/>JSON crudo]
    D --> E[silver/station_status<br/>MERGE idempotente]
    D --> F[silver/station_information<br/>SCD1]
    E --> G[gold/station_current<br/>+ system_timeseries]
    E --> H[gold/station_activity_15m<br/>ventanas + watermark]
    F -.enriquece.-> G
    G & H --> I[Dashboard Streamlit<br/>delta-rs]
    B -.heartbeat.-> J[(heartbeat topic)]
    K[Airflow 3.4] -->|cada hora| L[Checks de calidad<br/>Spark batch]
    J & C & D & E & G --> L
    L --> M[gold/dq_results<br/>gold/dq_gaps]
    M --> I
    L -.check crítico falla.-> N[Alerta Discord/Slack]
    K -->|diario 3:30| O[OPTIMIZE + VACUUM]
```

| Componente | Tecnología |
|---|---|
| Broker | Redpanda (API compatible con Kafka) |
| Productor | Python 3.12, `confluent-kafka`, `requests` |
| Procesamiento | Spark 3.5 Structured Streaming (PySpark), estado en RocksDB |
| Almacenamiento | Delta Lake 3.2 (medallion: bronze / silver / gold) |
| Dashboard | Streamlit + pydeck, lee Delta con `deltalake` (delta-rs), sin Spark |
| Orquestación | Apache Airflow 3.4 (TaskFlow, `airflow standalone`, LocalExecutor) |
| Orquestación local | Docker Compose |

## Cómo correrlo

Requisitos: Docker Desktop (Windows/Mac) o Docker Engine con Compose v2. La configuración está ajustada para una PC de **8 GB de RAM**: el stack usa ~4.5 GB en su pico (cuando corre el check de calidad). En Windows con WSL 2, Docker toma por defecto solo la mitad de la RAM. Copia `wslconfig.example` a `C:\Users\<usuario>\.wslconfig` (5 GB + 4 GB de swap) y corre `wsl --shutdown`.

| Servicio | Memoria aprox. |
|---|---|
| Redpanda | 0.8 GB |
| Spark Structured Streaming (driver 1 GB) | 1.3 GB |
| Airflow standalone | 0.9 GB |
| Check de calidad (JVM temporal, 1 vez por hora) | 1 GB |
| Productor, Console, dashboard | 0.4 GB |

```powershell
Copy-Item .env.example .env        # bash: cp .env.example .env
docker compose up -d --build       # la primera vez tarda (descarga Java, Spark y los JARs)
docker compose ps
```

| Servicio | URL |
|---|---|
| Dashboard | http://localhost:8501 |
| Spark UI (pestaña *Structured Streaming*) | http://localhost:4040 |
| Redpanda Console | http://localhost:8080 |
| Airflow | http://localhost:8090 |

Logs útiles:

```powershell
docker compose logs -f producer --tail 20
docker compose logs -f spark --tail 50
```

Spark empieza leyendo desde el offset más antiguo de Kafka, así que la primera vez procesa todo lo que el productor juntó antes y luego sigue en tiempo real.

## Topics

| Topic | Key | Política | Contenido |
|---|---|---|---|
| `ecobici.station_status.v1` | `station_id` | retención 7 días | Un evento por cada cambio de estado de una estación |
| `ecobici.station_information.v1` | `station_id` | `compact` | Catálogo de estaciones (nombre, coordenadas, capacidad) |
| `ecobici.dlq.v1` | — | retención 14 días | Registros que no pasaron validación, con el motivo |
| `ecobici.heartbeat.v1` | `producer` | retención 30 días | Un latido por ciclo: estadísticas, antigüedad del feed, errores |

Ejemplo de evento:

```json
{
  "event_id": "5b0e…",
  "event_type": "station_status",
  "schema_version": 1,
  "source": "ecobici-gbfs",
  "event_time": 1766206790,
  "feed_last_updated": 1766206800,
  "ingested_at": 1766206801234,
  "payload": { "station_id": "1", "num_bikes_available": 7, "num_docks_available": 12, "...": "..." }
}
```

## Tablas Delta

| Capa | Tabla | Escritura | Contenido |
|---|---|---|---|
| bronze | `events` | append, partición `ingest_date` | Mensajes de Kafka tal cual (topic, offset, JSON) |
| silver | `station_status` | MERGE insert-only, partición `event_date` | Un registro por cambio de estado, tipado y deduplicado |
| silver | `station_information` | MERGE (SCD1) | Catálogo: nombre, coordenadas, capacidad |
| gold | `station_current` | MERGE | Último estado por estación con su catálogo, lo que usa el mapa |
| gold | `system_timeseries` | append | KPIs de todo el sistema por micro-batch |
| gold | `station_activity_15m` | append (ventanas) | Cambios, mín/máx de bicis y latencia por estación cada 15 min |

## Calidad de datos (fase 3)

El DAG `ecobici_data_quality` corre en el minuto 5 de cada hora y evalúa 11 checks. Los resultados se guardan en `gold/dq_results` y se ven en la pestaña **Calidad de datos** del dashboard.

| Check | Severidad | Qué detecta |
|---|---|---|
| `producer_alive` | crítico | Más de 3 min sin heartbeat del productor |
| `ingest_gaps` | crítico | Huecos de más de 5 min entre heartbeats (p. ej. la PC se durmió) |
| `lake_lag` | crítico | Kafka va más de 10 min adelante de bronze (Spark atorado) |
| `silver_duplicates` | crítico | Llaves repetidas en silver (el MERGE debería dejarlas en 0) |
| `silver_invalid_values` | crítico | Conteos nulos o negativos |
| `producer_errors` | advertencia | Más de 20 % de ciclos con error en la última hora |
| `source_freshness` | advertencia | El feed de ECOBICI no se actualiza hace más de 5 min |
| `capacity_mismatch` | advertencia | Bicis + anclajes por encima de la capacidad de la estación |
| `orphan_stations` | advertencia | Estaciones con estado pero sin catálogo |
| `stale_stations` | advertencia | Estaciones activas que no reportan hace más de 24 h |
| `dlq_messages` | advertencia | Mensajes en la dead letter queue en las últimas 24 h |

- **Heartbeat del productor**: un latido por ciclo en `ecobici.heartbeat.v1`. El productor solo publica cambios, así que la falta de mensajes de estado no distingue "no hubo movimiento" (madrugada) de "el productor no corrió". El heartbeat sí lo distingue.
- **Huecos registrados una sola vez**: cada hueco se guarda en `gold/dq_gaps` con un MERGE por `gap_start`. El check crítico solo mira las últimas 2 horas, así que un hueco no vuelve a alertar cada hora.
- **Alertas**: si falla un check crítico, la tarea falla y el callback manda **un solo** mensaje con el detalle a Discord o Slack. Se configura con `ALERT_WEBHOOK_URL` en `.env`; si está vacío, la alerta queda en el log.
- **Mantenimiento** (`ecobici_maintenance`, diario a las 3:30): OPTIMIZE compacta los archivos pequeños que deja el streaming y VACUUM borra los de más de 7 días. Las particiones que el streaming sigue escribiendo se excluyen para no provocar conflictos de concurrencia.

## Decisiones de diseño

**Ingesta (fase 1)**

- **Key por `station_id`**: todos los eventos de una estación caen en la misma partición, así se conserva su orden.
- **Solo publica cambios** (`PUBLISH_ONLY_CHANGES`): compara `last_reported` y descarta lo repetido, porque el feed regresa todas las estaciones en cada consulta.
- **Productor idempotente** (`enable.idempotence`, `acks=all`) y **dead letter queue** para los registros inválidos.
- **Auto-discovery GBFS** (1.x, 2.x y 3.0), respeta el `ttl` y reintenta con backoff exponencial.

**Procesamiento (fase 2)**

- **Medallion encadenado por Delta**: cada capa es una query de streaming que lee la tabla anterior. Cada query tiene su propio checkpoint, así que puede reiniciarse o reprocesarse por separado.
- **Silver idempotente con MERGE**: al reiniciarse, el productor reenvía las 677 estaciones. El MERGE por `(station_id, last_reported_ts)` evita duplicados sin guardar estado en Spark, y el filtro explícito por `event_date` hace que Delta solo lea las particiones del batch.
- **Tiempo de evento**: las ventanas usan `last_reported` (cuándo pasó), no la hora de procesamiento. El watermark de 1 hora acota el estado. Los eventos más atrasados se conservan en silver y se pueden recalcular en batch (fase 3).
- **`station_current` solo avanza**: un evento atrasado no pisa un estado más reciente (`s.last_reported_ts > t.last_reported_ts`).
- **Escrituras idempotentes en foreachBatch** con `txnAppId`/`txnVersion`: si Spark reintenta un micro-batch, Delta descarta la escritura repetida.
- **Banderas tolerantes**: `is_installed` y similares se leen como texto y se normalizan (`1`/`true`, `0`/`false`), porque las distintas versiones de GBFS usan formatos distintos.
- **El dashboard no usa Spark**: lee las tablas gold con delta-rs. Arranca en segundos y monta el lake en solo lectura.
- **Contenedores sin root** y JARs descargados en el `docker build`, así el arranque no depende de Maven.

## Pruebas

```bash
cd producer && python -m pytest -q    # 12 pruebas: discovery, validación, DLQ, deduplicación
cd spark && python -m pytest -q       # 19 pruebas: transformaciones y checks de calidad (requiere Java 17+)
cd airflow && PYTHONPATH=dags:tests/stub python -m pytest -q   # DAGs cargan, formato de alertas
```

Los checks de calidad también son funciones puras, y se prueban con escenarios reales: un hueco de 9 horas, estaciones sin reportar desde noviembre, Spark atorado. Los DAGs se probaron de punta a punta con `airflow dags test` usando un stub de Spark y un webhook local.

Las transformaciones de Spark son funciones puras de DataFrame a DataFrame (`transforms.py`). Se prueban en batch con datos en memoria, sin Kafka ni Delta.

## Roadmap

- [x] **Fase 1** — Ingesta GBFS → Redpanda
- [x] **Fase 2** — Spark Structured Streaming → Delta Lake (bronze / silver / gold) + dashboard
- [x] **Fase 3** — Calidad de datos, alertas y mantenimiento del lake con Airflow 3
- [ ] **Fase 4** — Despliegue en Azure con Terraform, Key Vault y Checkov en CI
- [ ] **Fase 5** — Predicción de disponibilidad por estación y hora

## Fuente de datos

Feed GBFS público de ECOBICI: `https://gbfs.mex.lyftbikes.com/gbfs/gbfs.json`, registrado en el [catálogo oficial de sistemas GBFS](https://github.com/MobilityData/gbfs/blob/master/systems.csv).
