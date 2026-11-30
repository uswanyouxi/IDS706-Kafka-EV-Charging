# Campus EV Charging Live Monitor

> **Public dashboard:** [Campus EV Charging Live Monitor](https://shw.tail36b601.ts.net/)
>
> The public demo uses Tailscale Funnel and depends on the Windows host and Docker Compose services staying online.
>
> **Local dashboard:** http://localhost:8503

## Project story

A campus operations team needs to see which charging ports are active, how much power they are drawing, and how activity changes across campus. This IDS 706 project demonstrates that workflow with a continuously running Kafka pipeline, durable raw events, persisted minute metrics, and a live Streamlit dashboard.

All telemetry is **synthetic**. There is no external dataset, real charger feed, or real campus location. Three fictional stations each have two ports:

| Station ID | Zone | Ports | Rated power per port |
| --- | --- | ---: | ---: |
| EV-LIB | Library | 2 | 7.2 kW |
| EV-RES | Residence | 2 | 11.0 kW |
| EV-SCI | Science | 2 | 22.0 kW |

The Python generator emits approximately one event per second in total, rotating through all six ports. Each port is sampled about every six seconds. Charging sessions last 5-15 minutes, separated by 30-120 seconds idle. Session IDs persist across samples; power fluctuates and tapers within the rated limit. Idle ports report zero power and no session ID. Simulation state resets if the producer restarts; persisted database and Kafka data remain in their project volumes.

Implemented scope: raw ingestion (Phase 1), persisted minute aggregation (Phase 2A), local dashboard (Phase 2B), and timed verification/documentation (Phase 3A). The public dashboard is available through Tailscale Funnel. The optional anomaly detection extension is pending.

## Architecture

```mermaid
flowchart LR
    P["Python producer<br/>Synthetic charging sessions"]
    K["Apache Kafka: single-node KRaft<br/>ev-charging.telemetry.v1<br/>3 partitions, replication factor 1"]
    R["raw-writer<br/>group: ev-charging-raw-writer-v1"]
    A["minute-processor<br/>group: ev-charging-minute-metrics-v1"]
    subgraph DB["PostgreSQL database: ev_charging"]
        E["ev_events<br/>PK: event_id"]
        M["station_minute_metrics<br/>PK: station_id, minute_start"]
        D["minute_processed_events<br/>Transactional replay ledger"]
    end
    S["Streamlit dashboard<br/>127.0.0.1:8503<br/>2-second live refresh"]
    P -->|"message key: station_id"| K
    K --> R
    K --> A
    R --> E
    A --> M
    A --> D
    E --> S
    M --> S
```

Compose project `campus-ev-charging` has its own network and named Kafka/PostgreSQL volumes. Kafka advertises `kafka:9092`; PostgreSQL is `postgres:5432` within that network. The five pipeline services publish no host ports. Dashboard container port 8501 is bound only to **127.0.0.1:8503**. Independent Bike Demand dashboards on host ports 8501 and 8502 can remain running.

## Synthetic event schema

Every Kafka payload has exactly these ten fields. PostgreSQL stores each field in its own typed column in `public.ev_events`, plus `ingested_at TIMESTAMPTZ`.

| Field | Payload / PostgreSQL type | Meaning |
| --- | --- | --- |
| event_id | UUID string / UUID primary key | Unique identifier for one sample |
| event_time | UTC ISO 8601 string / TIMESTAMPTZ | Event time, with UTC timezone |
| station_id | string / TEXT | Fictional station; also the Kafka key |
| zone | string / TEXT | Library, Residence, or Science |
| port_id | string / TEXT | Station-specific charging port |
| status | string / TEXT | idle or charging |
| power_kw | number / DOUBLE PRECISION | Sampled power in kW; zero when idle |
| rated_power_kw | number / DOUBLE PRECISION | Port rating in kW |
| session_id | nullable UUID string / UUID | Stable within a charging session; null when idle |
| is_injected_anomaly | boolean / BOOLEAN | Always false in the current scope |

Database constraints enforce valid statuses, power between zero and the rating, and consistent charging/session values.

### Why station_id is the message key

All samples for a station use the same key, routing that station's ports to the same partition with the current partition count. Kafka preserves order within a partition. This supports station-level processing and allows the independent consumer groups to read the full topic at their own pace. Hashing does not guarantee one station per partition or an even spread; an empty partition is valid.

Both consumers disable Kafka auto-commit and automatic offset storage. A new group starts at the earliest retained offset. Each consumer commits only its processed message's offset, synchronously, after the database transaction succeeds. A validation, database, or offset-commit error stops the loop before another poll. Delivery is at least once with idempotent database writes.

## Persisted UTC minute aggregation

The minute processor groups by `(station_id, UTC event-time minute)`. It floors the payload's event_time to the minute rather than using processing time. Each arriving event updates its own minute, including late events for older minutes.

`station_minute_metrics` exposes `station_id`, `minute_start`, `sample_count`, `charging_sample_count`, `avg_sample_power_kw`, and `updated_at`. It also stores numeric `power_sum_kw`; the average is a generated stored column equal to `power_sum_kw / sample_count`. Idle samples with zero power are included. These are sample counts and sampled-power averages, not vehicle counts or energy in kWh.

In one PostgreSQL transaction, the processor inserts event_id into `minute_processed_events` and, only for a new ID, increments the station-minute counts and power sum. A failed metric update rolls back the processed ID too. Replaying an already processed event does not increment metrics again. The Kafka offset is committed after that complete transaction.

`sql/002_station_minute_metrics.sql` is repeatable. `app.migrate` applies it under a transaction-scoped advisory lock on every minute-processor startup, supporting both existing volumes and fresh setups. PostgreSQL initializes ev_events from `sql/001_ev_events.sql` on its first volume initialization. Initialization scripts do not migrate an existing volume; the minute processor's startup migration does.

## Dashboard behavior

The dashboard labels its data as simulated and displays times in **UTC**, with power in **kW**. `st.fragment(run_every="2s")` refreshes the live cards, charts, and recent events while a browser session is active. Each refresh uses a consistent, read-only PostgreSQL snapshot.

| KPI | Definition |
| --- | --- |
| Total stored events | All rows in ev_events |
| Currently charging ports | Latest event per station_id and port_id, charging and no older than 30 seconds |
| Current total power (kW) | Sum of non-stale latest port readings; idle readings contribute zero |
| Latest event time (UTC) | Maximum stored event_time |

Three distinct charts show persisted per-station minute-average sampled power, current port status by station, and current total power by zone. The first chart reads station_minute_metrics. Stale ports are marked explicitly and excluded from current totals. The table shows the latest 20 raw events including event_id. Empty data produces waiting messages; a database outage replaces current values with unavailable markers and retries automatically.

## Prerequisites and pinned versions

Use Windows PowerShell and Docker Desktop with Linux containers and Docker Compose. Host Python is not required. Run commands from this project folder.

- Apache's official `apache/kafka:3.9.1`, single-node KRaft.
- `postgres:16.11-bookworm` and `python:3.11.11-slim-bookworm` (linux/amd64 for this verified environment).
- Pipeline dependencies: `requirements.txt` (confluent-kafka 2.8.2, psycopg 3.2.6, typing-extensions 4.12.2).
- Dashboard dependencies: `dashboard/requirements.txt` (Streamlit 1.45.1, pandas 2.2.3, Altair 5.5.0, psycopg 3.2.6, typing-extensions 4.12.2).

Keep local secrets out of version control and build contexts. `.env.example` contains a placeholder only. `.env`, its local variants, credential directories, and private-key files are ignored. Avoid commands that print resolved Compose configuration or container environment variables; use `docker compose config --quiet`.

## Setup and start

### Local configuration

Generate a random local database password once, without printing it or overwriting an existing `.env`:

```powershell
if (-not (Test-Path -LiteralPath .env)) {
    $evBytes = New-Object byte[] 32
    $evRng = [System.Security.Cryptography.RandomNumberGenerator]::Create()
    $evRng.GetBytes($evBytes)
    $evPassword = [Convert]::ToBase64String($evBytes)
    [System.IO.File]::WriteAllText((Join-Path (Get-Location) '.env'), "POSTGRES_PASSWORD=$evPassword`n", [System.Text.UTF8Encoding]::new($false))
    $evRng.Dispose()
    Remove-Variable evPassword, evBytes
}
docker compose config --quiet
```

Alternatively, when `.env` does not exist, copy `.env.example` to `.env` and replace its placeholder locally. Do not display or commit the result. PostgreSQL, both database consumers, and the dashboard receive the local database credential; the producer and Kafka do not. Changing the local password file does not change a database password already stored in an existing PostgreSQL volume.

### Fresh setup

Confirm host port 8503 is free before first startup:

```powershell
Get-NetTCPConnection -State Listen -LocalPort 8503 -ErrorAction SilentlyContinue
docker compose up -d --build
docker compose ps -a
```

This builds the Python services, pulls missing pinned images, initializes a fresh database volume, and applies the minute migration through normal startup. If registry access is unavailable, import the exact pinned Linux images first. For locally available base images, explicitly build without forcing a pull and then start with pulling disabled:

```powershell
docker image inspect python:3.11.11-slim-bookworm --format 'OS={{.Os}} Architecture={{.Architecture}}'
docker compose --progress plain build producer raw-writer minute-processor dashboard
docker compose up -d --pull never --no-build
docker compose ps -a
```

Open **http://localhost:8503**. If host port 8503 is occupied, resolve that conflict before starting this dashboard. Leave unrelated containers alone.

## Reproducible verification

### Services, Kafka, PostgreSQL, and dashboard health

```powershell
docker compose ps -a
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic ev-charging.telemetry.v1
docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic ev-charging.telemetry.v1 --from-beginning --max-messages 1 --timeout-ms 15000 --property print.key=true --property 'key.separator=|'
docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group ev-charging-raw-writer-v1
docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group ev-charging-minute-metrics-v1
docker compose exec -T postgres psql -U ev_app -d ev_charging -c '\d ev_events'
docker compose exec -T postgres psql -U ev_app -d ev_charging -c '\d station_minute_metrics'
docker compose port dashboard 8501
Invoke-WebRequest -UseBasicParsing http://localhost:8503/_stcore/health | Select-Object StatusCode,Content
```

The topic must have three partitions. The key before `|` must match station_id in the JSON payload. Inspect committed offsets and lag for each group separately; an empty partition can show no committed offset.

### Six-minute end-to-end run

```powershell
.\scripts\verify-phase3a.ps1
```

The script records seven SQL observations, sleeping 60 seconds after each of the first six. It measures actual elapsed time from database UTC timestamps, requiring at least 360 seconds. Each observation includes raw count, newest raw timestamp, newest aggregation minute, and newest metric update timestamp. Beginning/end consumer offsets, final service status, dashboard health, SQL, individual observation files, a combined CSV, and summary JSON are saved in `verification/phase3a-<UTC-start>/`.

The script checks increasing counts and timestamps, all six services healthy at the end, and the dashboard health response. It neither restarts services nor resets data or offsets. If interrupted, retain the partial CSV; report the actual first-to-last observation span, and rerun the same command for a complete six-minute check.

### Tests and exclusions

```powershell
docker compose exec -T minute-processor python -m unittest discover -s tests -v
docker compose exec -T dashboard python -m unittest discover -s dashboard/tests -v
.\scripts\check-secret-exclusions.ps1
```

The existing pipeline suite has 15 tests; the dashboard suite has five. Database tests use session-local temporary tables. They cover replay protection, transaction/offset ordering, late events, idle-inclusive averaging, current/stale port selection, persisted chart input, and empty/unavailable dashboard states. The exclusion checker evaluates the actual Git ignore rules with temporary Git metadata, checks placeholder eligibility, and scans eligible text for obvious credential literals without printing values or reading `.env`. It does not initialize or publish this project.

### Stop and resume this project

```powershell
# Stops this Compose project; preserves Kafka and PostgreSQL volumes.
docker compose stop

# Resume with the existing built images and data.
docker compose up -d --pull never --no-build
```

Do not delete project volumes to perform a normal stop. These commands do not stop the independent Bike Demand project. No repository publication or public deployment is part of Phase 3A.

## Verification results

### Earlier implementation checks

- Phase 1: real keyed message, three topic partitions, committed raw-writer offsets, stored events, and continuous ingestion verified.
- Phase 2A: migration applied twice; isolated replay left sample_count and processed-ID count at 1 after the second delivery; a completed EV-LIB minute had 20 samples, 8 charging samples, and mean 1.32265 kW matching raw events within floating-point tolerance.
- Phase 2B: health endpoint returned HTTP 200 `ok`; headless Streamlit rendering had four KPIs, three chart specifications, recent event IDs, and no app exceptions. Five dashboard tests and 15 pipeline tests passed with zero skips. All six services were healthy.

### User's manual browser auto-refresh check

**Evidence supplied by the user from their manual browser check on 2026-11-30:**

| UTC time | Refresh counter | Total stored events |
| --- | ---: | ---: |
| 12:13:12 | #5 | 2,262 |
| 12:13:34 | #16 | 2,284 |

Over 22 seconds, the counter advanced by 11, stored events increased by 22, and the latest event timestamp advanced. The user confirmed the dashboard renders four KPIs, three charts, and recent raw events. This manual browser evidence completes the visual/timed check that was unavailable to the agent's computer-use connection during Phase 2B.

### Phase 3A timed verification

<!-- PHASE3A_RESULTS_START -->
**PASS.** On 2026-11-30, seven read-only observations spanned **361.852691 seconds** (6 minutes 1.852691 seconds). Raw events increased from **2,520 to 2,881**, a gain of **361 events**. Every raw timestamp and aggregation-update timestamp advanced. The terminal session completed without interruption.

All timestamps below are UTC:

| Observed at | Raw event count | Newest raw event | Newest aggregation minute | Newest aggregation update |
| --- | ---: | --- | --- | --- |
| 2026-11-30 12:17:30.902882 | 2520 | 2026-11-30 12:17:30.695346 | 2026-11-30 12:17:00 | 2026-11-30 12:17:30.698436 |
| 2026-11-30 12:18:31.226385 | 2580 | 2026-11-30 12:18:30.705908 | 2026-11-30 12:18:00 | 2026-11-30 12:18:30.707749 |
| 2026-11-30 12:19:31.533449 | 2640 | 2026-11-30 12:19:30.719728 | 2026-11-30 12:19:00 | 2026-11-30 12:19:30.722607 |
| 2026-11-30 12:20:31.8393 | 2701 | 2026-11-30 12:20:31.7291 | 2026-11-30 12:20:00 | 2026-11-30 12:20:31.731079 |
| 2026-11-30 12:21:32.146098 | 2761 | 2026-11-30 12:21:31.740738 | 2026-11-30 12:21:00 | 2026-11-30 12:21:31.742996 |
| 2026-11-30 12:22:32.462765 | 2821 | 2026-11-30 12:22:31.750914 | 2026-11-30 12:22:00 | 2026-11-30 12:22:31.752862 |
| 2026-11-30 12:23:32.755573 | 2881 | 2026-11-30 12:23:31.762884 | 2026-11-30 12:23:00 | 2026-11-30 12:23:31.766425 |

Committed-offset snapshots for topic ev-charging.telemetry.v1:

| Consumer group | Partition | Beginning committed offset | Ending committed offset | Beginning lag | Ending lag |
| --- | ---: | ---: | ---: | ---: | ---: |
| ev-charging-raw-writer-v1 | 0 | 1678 | 1922 | 0 | 0 |
| ev-charging-raw-writer-v1 | 1 | - | - | - | - |
| ev-charging-raw-writer-v1 | 2 | 839 | 961 | 0 | 0 |
| ev-charging-minute-metrics-v1 | 0 | 1679 | 1922 | 0 | 0 |
| ev-charging-minute-metrics-v1 | 1 | - | - | - | - |
| ev-charging-minute-metrics-v1 | 2 | 840 | 962 | 0 | 0 |

Partition 1 was empty with log-end offset 0, so its committed offset and lag were unset. Both nonempty partitions had zero lag for both groups. Group queries and SQL observations are separate snapshots while the producer keeps running.

At the end, kafka, postgres, producer, raw-writer, minute-processor, and dashboard were all running and healthy. The dashboard endpoint http://localhost:8503/_stcore/health returned **HTTP 200** with body **ok**. No containers were restarted, data reset, offsets reset, images replaced, repository published, or deployment performed during this phase.

Evidence: [combined SQL observations](verification/phase3a-20261130T121727Z/observations.csv), [summary JSON](verification/phase3a-20261130T121727Z/summary.json), [final service status](verification/phase3a-20261130T121727Z/services-end.txt), and [dashboard health](verification/phase3a-20261130T121727Z/dashboard-health.txt). The same directory contains the exact SQL, each individual observation, and the original beginning/end group outputs.

Git exclusion review: the workspace was not a Git repository, so there were no tracked project files. Actual Git ignore matching was verified with temporary metadata: .env, local variants, credential directories, and private-key paths were ignored; .env.example remained eligible. A redacted pattern scan of 25 eligible text files found zero obvious credential literals. The actual .env was not read or printed. These checks do not guarantee detection of every possible secret format.
<!-- PHASE3A_RESULTS_END -->

## References

- [Apache Kafka Docker documentation](https://kafka.apache.org/39/getting-started/docker/)
- [Confluent Python consumer offset commits](https://docs.confluent.io/kafka-clients/python/current/overview.html)
- [Psycopg transactions](https://www.psycopg.org/psycopg3/docs/basic/transactions.html)
- [Streamlit fragments](https://docs.streamlit.io/develop/api-reference/execution-flow/st.fragment)
