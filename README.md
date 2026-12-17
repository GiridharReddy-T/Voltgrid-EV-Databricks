# VoltGrid EV Databricks Project — The Complete Learning Guide

> **Who this is for:** you (Giridhar) — the owner of this project. This document explains, from start to end, every script you have in the `voltgrid-ev-databricks` project: what it does, **why** it exists, **where** it runs, **how** it works internally, and how the pieces connect. It ends with chapter summaries, a troubleshooting/lessons-learned log built from real incidents in this project, and a full interview-prep section (technical, scenario, and manager level).

---

## Table of Contents

| # | Part | What it covers |
| --- | --- | --- |
| 0 | Executive Overview | The business story, what was built, the 30-second elevator version |
| 1 | Foundations | Every Databricks concept the project uses, explained from zero |
| 2 | Architecture | Full visual architecture: medallion layers, job DAG, data lineage |
| 3 | Project Structure | File-by-file map + Declarative Automation Bundle (DAB) explained |
| 4 | Orchestration | The Lakeflow Job: 6 tasks, schedules, dependencies |
| 5 | Ingestion Layer | `http_client.py`, `public_apis.py`, `config/settings.py`, `config/logger.py` |
| 6 | Setup Script | `gold/00_setup_uc.sql` — schemas, volumes, control tables |
| 7 | Bronze Layer | `bronze_config.py`, `01_bronze_autoloader.py`, `05_phase2_streaming_bronze.py` |
| 8 | Silver Conformance | `02_silver_conformance.py` — casting, DQ split, PII masking, entity by entity |
| 9 | Silver Auto CDC | `03_silver_auto_cdc.py` — SCD1, SCD2, snapshot CDC, public silver tables |
| 10 | Silver Enrichment | `04_silver_enrichment.py` — FX forward-fill, point-in-time joins |
| 11 | Phase 2 Streaming | `05` + `06` — nested JSON, XML parsing, charger reliability mart |
| 12 | Gold Star Schema | `01_dimensions.sql`, `02_facts_and_marts.sql` — Kimball modeling |
| 13 | Quality & Testing | `quality/reconcile.py`, `tests/*`, the reconciliation gate |
| 14 | Data Quality & Governance | Quarantine philosophy, PII, expectations vs. custom DQ |
| 15 | Operations Runbook | How to deploy, run, monitor, refresh; current verified state |
| 16 | Lessons Learned | Real bugs hit in this project and what they taught |
| 17 | Chapter Summaries | One-paragraph summary per part |
| 18 | Interview Questions | Technical, scenario, and manager level, with model answers |
| 19 | Glossary | Every term and acronym used in the project |
| 20 | Quick Reference | Cheat-sheet of paths, tables, and commands |

---

# Part 0 — Executive Overview

## 0.1 The business story (why this project exists)

**VoltGrid** is an imaginary (training-scenario) **electric-vehicle charging network operator in Australia**. The business has:

* **Charging stations** (operated with **partners**) spread across Australian states.
* **Customers** who plug in **vehicles** and start **charging sessions**.
* **Payments** for those sessions (credit card, wallet, etc.).
* **Tariffs** — per-state price per kWh that change over time.
* A flood of machine data: **OCPP charger telemetry/fault events** (JSON) and **station audit logs** (XML).
* A need to enrich analytics with **public data**: exchange rates (Frankfurter API), public holidays (Nager.Date), and historical weather (Open-Meteo).

Leadership wants a single trustworthy platform that answers questions like:

* "How much revenue per station per day, in AUD **and** USD/INR?"
* "Which stations are unreliable (fault rates, failed audits)?"
* "Did customers get billed correctly given their state's tariff at the time?"
* "Who are our guest (unregistered) users, and how much do orphan payments cost us?"

This project delivers exactly that: an end-to-end **medallion data platform** on Databricks.

## 0.2 What was actually built (the 30-second version)

```
Public APIs (FX / holidays / weather)          VoltGrid core CSV/JSON drops      Phase-2 IoT streams
        │                                            (sessions, payments,               (OCCPP JSON,
        │                                             customers, stations,               audit XML)
        │                                             vehicles, tariffs, partners)
        ▼                                                    ▼                         ▼
┌────────────────────────── UC VOLUME (raw landing, Hive-style ingest_date partitions) ─────────────┐
│  /Volumes/voltgrid_dev/raw/landing/{voltgrid|public|phase2}/<entity>/ingest_date=YYYY-MM-DD/      │
└───────────────┬────────────────────────────────────┴──────────────────────────────────────────────┘
                │  Auto Loader (cloudFiles) — incremental, exactly-once, schema rescue
                ▼
        BRONZE  (11 streaming tables — raw-as-landed + audit columns)
                │  Conformance: cast, trim, UTC timestamps, standardize enums, PII masking
                │  DQ split: clean rows ➜ silver views; bad rows ➜ quarantine tables
                ▼
        SILVER  (SCD1/SCD2 via Auto CDC + enriched analytical tables)
                │  Kimball star schema: surrogate keys, point-in-time dimension joins
                ▼
        GOLD    (6 dims + 2 facts + 2 marts, clustered Delta tables)
                │
                ▼
        CONTROL (run_audit reconciliation gate — job fails loudly if numbers don't reconcile)
```

**In numbers (verified Dec 2026):** 3,715 bronze sessions → 3,605 clean gold fact sessions; 3,765 bronze payments → 3,701 gold fact payments; 55 customer versions → 51 current SCD2 customers; 30 partner snapshots tracked including one deletion (PRT-04 closed on 2026-11-03); 7,200 hourly weather rows; 27 holiday records exploded to 50 state-level rows; gold KPI mart of 309 daily-station rows that reconciles to the fact table to the cent.

## 0.3 The seven skills this project teaches you

1. **Lakeflow Spark Declarative Pipelines (SDP, formerly DLT)** — you declare *what* tables should contain; the platform figures out *how* to build them incrementally.
2. **Auto Loader** — incremental, exactly-once file ingestion with schema inference/evolution and data rescue.
3. **Auto CDC** — declarative Change-Data-Capture handling (SCD1 latest-wins, SCD2 full history, snapshot-diff).
4. **The medallion architecture** — bronze (raw) → silver (clean/conformed) → gold (business-ready).
5. **Kimball dimensional modeling** — star schema, surrogate keys, unknown members, point-in-time joins, avoiding the chasm trap.
6. **Declarative Automation Bundles (DAB, formerly Asset Bundles)** — source-controlled deployment with dev/prod targets.
7. **Operational data engineering** — reconciliation gates, run audit trails, quarantine, retrying HTTP, structured logging, unit tests.

---

# Part 1 — Foundations: Every Concept, From Zero

Read this part if any term in Part 0 felt unfamiliar. Each concept below is used *somewhere real* in this project, with the file named.

## 1.1 Unity Catalog (UC)

Unity Catalog is Databricks's governance layer for **all** data: catalogs → schemas → tables/volumes. In this project everything lives in the catalog **`voltgrid_dev`** (dev target) or **`voltgrid_prod`** (prod target) — chosen by a DAB variable, so the same code deploys to both without edits.

Hierarchy in this project:

```
CATALOG voltgrid_dev
 ├── schema raw        └── volume landing/          ← files land here (nothing else touches them)
 ├── schema control    ├── watermark_log (table)     ← (reserved for watermark-based loads)
 │                     └── checkpoints (volume)      ← (reserved for streaming checkpoints)
 ├── schema bronze     └── 11 streaming tables (sessions, payments, customers, stations,
 │                        vehicles, tariffs, partners, fx, holidays, weather,
 │                        + phase-2: ocpp_events, station_audit_logs)
 ├── schema silver     └── SCD tables + enriched views (see Part 9/10)
 ├── schema quarantine └── *_corrupt / *_dq tables (see Part 8/14)
 └── schema gold       └── dim_* , fact_* , mart_* tables (see Part 12)
```

**Why it matters:** one place for permissions, lineage, and audit; names like `voltgrid_dev.silver.sessions` are globally addressable from any Databricks surface (SQL, notebooks, the pipeline, the job).

## 1.2 Volumes

A **Unity Catalog Volume** is governed cloud storage you address with a path (`/Volumes/<catalog>/<schema>/<volume>/...`). This project uses **`voltgrid_dev.raw.landing`** as the single drop zone for every raw file. Files are organized **Hive-style** — folder names like `ingest_date=2026-11-04` carry data — which is why the pipeline can extract `ingest_date` with a regex from `_metadata.file_path` (you'll see this trick in three different files).

## 1.3 Medallion architecture

| Layer | Contract in this project | Files that build it |
| --- | --- | --- |
| **Bronze** | Raw as landed, nothing dropped, everything a string, plus `_rescued_data`, `_ingest_file`, `_ingest_ts`, `ingest_date` | `01_bronze_autoloader.py`, `05_phase2_streaming_bronze.py` |
| **Silver** | Typed, trimmed, UTC, standardized enums, PII masked, deduplicated (SCD1 or SCD2), business-valid | `02_silver_conformance.py`, `03_silver_auto_cdc.py`, `04_silver_enrichment.py`, `06_phase2_silver_gold.py` |
| **Gold** | Kimball star schema + aggregate marts, clustered for query speed | `01_dimensions.sql`, `02_facts_and_marts.sql`, `06_phase2_silver_gold.py` (mart) |
| **Quarantine** (side layer) | Every rejected or corrupt row, with a reason string and timestamp | produced inside `02`, `05`, `06` |

**The philosophy:** bronze is *append-only truth* (you can always replay); silver is the *contract* the business can trust; gold is *fast answers*.

## 1.4 Lakeflow Spark Declarative Pipelines (SDP)

In a *classic* pipeline you write `df.write.saveAsTable(...)` and manage partitions, commits, retries, and idempotency yourself. In **SDP** you decorate a Python function and the platform builds the DAG, materializes tables as **streaming tables** (incremental) or **materialized views** (recomputed when inputs change), tracks checkpoints, and applies changes exactly-once.

The decorators used in this project:

* `@dp.table(name=...)` — a materialized table in UC (materialized view semantics: recompute when upstream changes).
* `@dp.temporary_view(name=...)` — an in-pipeline view (not stored; used to split clean/quarantine without double work).
* `dp.create_streaming_table(...)` + `dp.create_auto_cdc_flow(...)` — an incrementally-maintained target table fed by a CDC flow.
* `dp.create_auto_cdc_from_snapshot_flow(...)` — CDC from full-state snapshots rather than change events.
* `dp.read_stream(x)` / `dp.read(x)` — read another dataset in this pipeline incrementally / fully.
* `@dp.expect(name, sql)` — a lightweight data-quality expectation (used on bronze in `01`).

**Key mental model:** the six pipeline files are *libraries* of one pipeline (see `resources/voltgrid_sdp.pipeline.yml`). SDP parses them, builds one DAG, and executes updates. Nothing runs at import time except the Python that *registers* datasets.

## 1.5 Auto Loader (`cloudFiles`)

Auto Loader is Databricks's incremental file-ingestion engine. `spark.readStream.format("cloudFiles")` watches a path and processes **only new files** per update, with **exactly-once** guarantees (a checkpoint remembers processed files). Options used here and why:

* `cloudFiles.format` — `csv`, `json`, or `xml` per source.
* `cloudFiles.inferColumnTypes: false` — everything stays a STRING in bronze (deliberate: bronze never loses information to a bad cast; casting happens in silver).
* `cloudFiles.rescuedDataColumn: _rescued_data` — any column that doesn't fit the schema (schema drift, typo'd header, extra field) is preserved as JSON in this column instead of being dropped. Bronze never silently loses data.
* `cloudFiles.schemaEvolutionMode: addNewColumns` (phase-1) / `rescue` (phase-2) — how the schema reacts when new columns appear.
* `pathGlobFilter` — only pick up `*.csv` / `*.jsonl` / `*.xml`.
* `header`, `mode: PERMISSIVE` (CSV) — header row + permissive parsing (bad rows become nulls + rescued data, not failures).
* `multiLine: false` (JSON) — one JSON document per line (JSONL).
* `rowTag: AuditEvent`, `attributePrefix: attr_` (XML) — each `<AuditEvent>` element is one row; XML attributes get an `attr_` prefix so they become columns.

## 1.6 SCD Type 1 vs Type 2, and Auto CDC

* **SCD1 (Type 1)** — "latest wins": one row per key; updates overwrite. Used where history doesn't matter: `sessions`, `payments`, `vehicles`, `tariffs`, `ocpp_events`, `station_audit_logs`.
* **SCD2 (Type 2)** — "keep history": an update *closes* the old row (`__END_AT` set) and *inserts* a new row (`__START_AT`). Used where history matters: `customers`, `stations`, `partners`.
* **Auto CDC** (`create_auto_cdc_flow`) — you give it **keys** (business identity), a **sequence_by** column (which change is newer — always `updated_at` here, or the event timestamp), and `stored_as_scd_type`. It handles dedup, ordering, merges, and (for SCD2) the start/end bookkeeping for you.
* **Auto CDC from snapshots** (`create_auto_cdc_from_snapshot_flow`) — the source is *not* a change stream but a series of full-state files; the flow **diffs consecutive versions** to infer inserts/updates/deletes. This is how partner deletions (like PRT-04) get tracked even though a CSV snapshot never says "delete".

## 1.7 Streaming tables vs materialized views

* **Streaming table** — grows incrementally; `REFRESH` processes only what's new. Bronze tables and Auto CDC targets.
* **Materialized view** (in SDP, a `@dp.table` reading non-streaming sources) — recomputed (fully or incrementally) when its inputs change. Silver public tables (`fx`, `holidays`, `weather_hourly`) and all enrichment/gold-mart tables.

## 1.8 Declarative Automation Bundle (DAB)

A DAB (`databricks.yml` + `resources/*.yml`) is a **source-controlled description of everything to deploy**: pipelines, jobs, variables, targets. One command — `databricks bundle deploy -t dev` — creates/updates the pipeline, the job, and their wiring. Two targets are defined: **dev** (catalog `voltgrid_dev`, job schedule PAUSED) and **prod** (catalog `voltgrid_prod`, schedule UNPAUSED). The same code, different data plane — that's the whole point of the `voltgrid.catalog` config variable you see read via `spark.conf.get` in every pipeline file.

## 1.9 Lakeflow Jobs

The **Job** (`resources/voltgrid_etl.job.yml`) is the orchestra conductor: it runs setup SQL → fetch public APIs → run the SDP pipeline → build gold dims → build facts/marts → reconcile, on a cron schedule, with `max_concurrent_runs: 1` so two runs never stamp on each other.

## 1.10 Serverless

Everything here runs on **serverless** compute (`serverless: true` in the pipeline; a serverless SQL warehouse `96cc82bafddfcfe4` for the SQL tasks). No cluster to size or babysit; Databricks starts, scales, and stops compute per task.

---
# Part 2 — Architecture: The Whole System, Visually

## 2.1 The end-to-end flow (one diagram to memorize)

```
                          ┌─────────────────────────────────────────────┐
                          │  DAB JOB: VoltGrid Medallion ETL (daily)    │
                          └─────────────────────────────────────────────┘
     task 1                task 2                  task 3                tasks 4+5            task 6
 ┌────────────────┐  ┌──────────────────┐  ┌─────────────────────┐  ┌───────────────┐  ┌────────────────┐
 │ setup_unity_   │  │ fetch_public_    │  │ run_medallion_sdp   │  │ build_gold_*  │  │ reconcile_     │
 │ catalog (SQL)  │─▶│ apis (PySpark)   │─▶│ (SDP pipeline)      │─▶│ dims, facts,  │─▶│ medallion      │
 │                │  │                  │  │                     │  │ marts (SQL)   │  │ (PySpark gate) │
 └───────┬────────┘  └────────┬─────────┘  └──────────┬──────────┘  └───────┬───────┘  └───────┬────────┘
         │                    │                       │                     │                  │
         ▼                    ▼                       ▼                     ▼                  ▼
   schemas+volume    JSONL into volume     01→02→03→04→05→06        dim_* fact_*        control.run_audit
   watermark/audit   /raw/landing/public  (bronze, silver,       mart tables          PASSED/FAILED rows
   tables created    + phase2 dirs        quarantine, mart)                          (job fails on FAIL)
```

## 2.2 The medallion data flow, entity by entity

```
VOLTGRID CORE (CSV/JSONL drops + partner snapshots)
 sessions.csv ──┐ ┌─ bronze.sessions ── DQ split ─ SCD1 ── silver.sessions ─┐
 payments.jsonl ─┼─ bronze.payments  ── DQ split ─ SCD1 ── silver.payments ─┼─▶ silver.payments_enriched ─▶ gold.fact_payments
 customers.csv ──┤ └─ bronze.customers ─ DQ split ─ SCD2 ─ silver.customers ┘        (backfill, orphan flags)
 stations.csv ──┼── bronze.stations ────(no DQ)──── SCD2 ─ silver.stations ─┐
 vehicles.csv ──┼── bronze.vehicles ───(no DQ)──── SCD1 ─ silver.vehicles ─┤  Point-in-time joins
 tariffs.csv ───┼── bronze.tariffs ────(no DQ)──── SCD1 ─ silver.tariffs ──┼─▶ silver.sessions_enriched ─▶ gold.fact_charging_sessions
 partners.csv ──┘   bronze.partners ── SNAPSHOT CDC ─ SCD2 ─ silver.partners┘   (station SCD2, tariff range,
                                                                              weather, holidays, FX)

PUBLIC ENRICHMENT (JSONL from APIs)
 fx.jsonl ────────▶ bronze.fx ─────▶ silver.fx ─────▶ silver.fx_daily (spine + forward-fill) ─┐
 holidays.jsonl ───▶ bronze.holidays ─▶ silver.holidays (explode states) ───────────────────┤─▶ into sessions_enriched
 weather.jsonl ────▶ bronze.weather ─▶ silver.weather_hourly (arrays_zip explode) ──────────┘

PHASE 2 (IoT streams)
 ocpp_events.jsonl ─▶ bronze.ocpp_events ─ DQ split ─ payload parse ─ SCD1 ─ silver.ocpp_events ┐
 audit_logs.xml ────▶ bronze.station_audit_logs ─ xpath parse ─ SCD1 ─ silver.station_audit_logs ┤─▶ gold.mart_charger_reliability
                                                                    (+ sessions_enriched revenue) ┘

QUARANTINE (parallel, every layer): *_corrupt (schema drift/rescued) and *_dq (business rule failures)
```

## 2.3 The DQ split pattern (used in 02 and 06)

```
                 bronze.<entity> (stream)
                        │ filter _rescued_data IS NULL     ← don't even try to conform corrupt rows
                        ▼
              _v_<entity>_flagged  (temporary view)
                        │ add rejection_reason = concat of failed rules
              ┌─────────┴──────────┐
   rejection_reason IS NULL   rejection_reason IS NOT NULL
              ▼                       ▼
   v_<entity>_conformed      quarantine.<entity>_dq
   (temporary view)          (streaming table, + _quarantined_at)
              ▼
   Auto CDC → silver.<entity> (SCD1/SCD2)
```

**Why this shape:** the flagged view is computed **once** per refresh; clean and quarantine are two filters of it (no duplicated work, no drift between what's "clean" and what's "rejected" — they're complementary by construction).

## 2.4 SCD2 timeline mechanics (what `__START_AT`/`__END_AT` mean)

```
customer CUST-001 (SCD2):

   __START_AT            __END_AT            tier      phone_masked
   2026-10-02 10:00      2026-10-05 09:00    silver    ******1234   ← closed version (old)
   2026-10-05 09:00      NULL                gold      ******1234   ← current version (open)

Point-in-time join rule:  event_ts >= __START_AT AND event_ts < __END_AT (NULL __END_AT = +infinity)
→ a session on Oct 3 joins the SILVER version; a session on Oct 20 joins the GOLD version.
```

## 2.5 Star schema (gold)

```
                         dim_date (92 rows, Oct-Dec 2026 spine)
                              ▲ date_key
   dim_customer ▲customer_sk  │            dim_tariff ▲tariff_sk
   (SCD2, PII)               │            (rate ranges)
   dim_vehicle ▲vehicle_sk   │            dim_partner ▲partner_sk
   (SCD1-ish)                │            (snapshot SCD2)
                              │
        ┌─────────────────────┴──────────────────────┐
        │   fact_charging_sessions (grain: 1 session)│
        │   CLUSTER BY (session_date_key, station_sk)│
        └─────────────────────┬──────────────────────┘
                              ▲
   dim_station ▲station_sk    │      fact_payments (grain: 1 payment attempt)
   (SCD2, point-in-time)     │      CLUSTER BY (payment_date_key, station_sk)
                              ▼
              mart_daily_station_kpis (grain: date × station, anti-fanout pre-aggregated)
              mart_charger_reliability  (grain: station, IoT + audit + revenue correlation)
```

---

# Part 3 — Project Structure: Every File, and What It's For

## 3.1 The tree

```
voltgrid-ev-databricks/
├── databricks.yml                  ← DAB root: bundle name, variables, dev/prod targets
├── requirements.txt / pyproject.toml ← local dev + test dependencies
├── resources/
│   ├── voltgrid_sdp.pipeline.yml   ← pipeline definition (libraries, catalog, serverless)
│   └── voltgrid_etl.job.yml        ← job definition (6 tasks, schedule, params)
├── config/
│   ├── settings.py                 ← env-driven constants (schemas, roots, retries)
│   └── logger.py                   ← JSON structured logging with a unique RUN_ID
├── ingestion/
│   ├── http_client.py              ← retrying HTTP client (backoff + jitter + Retry-After)
│   └── public_apis.py              ← Frankfurter FX, Nager.Date holidays, Open-Meteo weather
├── pipelines/
│   ├── bronze_config.py            ← single source of truth: all 10 bronze sources
│   ├── 01_bronze_autoloader.py     ← phase-1 bronze (10 entities) + corrupt quarantine
│   ├── 02_silver_conformance.py    ← casting, DQ split, PII masking (7 entities)
│   ├── 03_silver_auto_cdc.py       ← SCD1/SCD2 + snapshot CDC + public silver
│   ├── 04_silver_enrichment.py    ← fx_daily, payments_enriched, sessions_enriched
│   ├── 05_phase2_streaming_bronze.py ← OCPP JSONL + audit XML bronze
│   └── 06_phase2_silver_gold.py    ← OCPP/XML silver + charger reliability mart
├── gold/
│   ├── 00_setup_uc.sql             ← schemas, volumes, control tables (job task 1)
│   ├── 01_dimensions.sql           ← 6 Kimball dimensions (job task 4)
│   └── 02_facts_and_marts.sql      ← 2 facts + KPI mart (job task 5)
├── quality/
│   └── reconcile.py                ← reconciliation gate → control.run_audit (job task 6)
├── tests/
│   ├── test_http_client.py         ← retry/backoff behavior (5 tests)
│   ├── test_public_apis.py        ← fetch/flatten/dedup logic (3 tests)
│   ├── test_bronze_config.py      ← source registry sanity (2 tests)
│   └── test_reconcile.py          ← reconciliation rules incl. edge cases (4 tests)
└── docs/                           ← runbooks + this guide
```

## 3.2 `databricks.yml` — the deployment contract (line by line)

* `bundle.name: voltgrid-ev-databricks` — the bundle's identity.
* `include: resources/*.yml` — job + pipeline resources come from resource files.
* **Variables** (the DAB's "knobs"):
  * `catalog` (default `voltgrid_dev`) — which UC catalog everything lands in.
  * `warehouse_id` (`96cc82bafddfcfe4`) — the serverless SQL warehouse for SQL tasks.
  * `pii_salt` — the salt for SHA-256 PII hashing; **dev default is a placeholder, prod must inject a real secret**.
  * `schedule_pause_status` — PAUSED in dev, UNPAUSED in prod (so prod runs daily at 01:00 UTC and dev only runs when you press Run).
* **Targets** (`dev` and `prod`): same workspace host, different catalogs and pause status. Deploy with `databricks bundle deploy -t dev` or `-t prod`. Everything you see named `[dev] ...` in the workspace is the dev deployment of this same bundle.

## 3.3 `resources/voltgrid_sdp.pipeline.yml` — the pipeline wiring

* `catalog: ${var.catalog}`, `schema: bronze` — the pipeline's *default* schema (datasets that name a full `catalog.schema.table` — all of them here — ignore it, but it anchors the event log).
* `serverless: true` — serverless compute, Photon-enabled automatically.
* `configuration:` — the two Spark confs every library reads: `voltgrid.catalog` and `voltgrid.pii_salt`. This is why every pipeline script begins with `spark.conf.get("voltgrid.catalog", ...)` — the code never hardcodes the catalog, so dev and prod are the same code.
* `libraries:` — the six pipeline files. SDP doesn't run them in order; it *parses* them all and builds one dependency DAG from the dataset references.

---
# Part 4 — Orchestration: The Job, Task by Task

File: `resources/voltgrid_etl.job.yml`. Name in the workspace: **"[dev] VoltGrid Medallion ETL"**.

## 4.1 Global settings

* `max_concurrent_runs: 1` — never two overlapping runs. Why: the pipeline is incremental, but the gold SQL tasks are `CREATE OR REPLACE TABLE` — a second concurrent run could read a half-rebuilt gold layer.
* `schedule: 0 0 1 * * ?` (Quartz, UTC), `pause_status` from the DAB variable — PAUSED in dev, UNPAUSED in prod. Quartz cron fields are: second, minute, hour, day-of-month, month, day-of-week — so this is "01:00:00 every day".
* `parameters: catalog` — a job parameter passed to every task (so the same job definition works for dev/prod catalogs).
* `environments` — the Python tasks get `requests` and `python-dotenv` installed (that's what `fetch_public_apis` and `reconcile` need).

## 4.2 The task chain (why each task exists, in order)

| # | Task | Type | Depends on | Why here / what it does |
| --- | --- | --- | --- | --- |
| 1 | `setup_unity_catalog` | SQL file (`00_setup_uc.sql`) | — | Idempotent `CREATE IF NOT EXISTS` for schemas, volumes, and control tables. Must run first so everything downstream has somewhere to land. |
| 2 | `fetch_public_apis` | PySpark (`ingestion/public_apis.py`) | 1 | Calls the 3 live APIs and writes JSONL into the landing volume with a **14-day lookback**. Before the pipeline runs, so today's files are included. |
| 3 | `run_medallion_sdp` | Pipeline task | 2 | Runs the whole SDP pipeline (bronze → silver → phase-2 mart) as one update. |
| 4 | `build_gold_dimensions` | SQL file (`01_dimensions.sql`) | 3 | Rebuilds the 6 dimensions. After the pipeline so dims see the latest silver. |
| 5 | `build_gold_facts_and_marts` | SQL file (`02_facts_and_marts.sql`) | 4 | Rebuilds facts + KPI mart. After dims because facts join dims. |
| 6 | `reconcile_medallion` | PySpark (`quality/reconcile.py`) | 5 | **The gate.** Counts every layer, applies 5 reconciliation rules, appends to `control.run_audit`, and **raises** if any rule fails — failing the job loudly. |

**Design principle:** orchestration belongs in the Job (order, retries, schedule), transformation logic belongs in the pipeline/SQL. The job is a thin, readable chain.

---

# Part 5 — The Ingestion Layer (Python outside the pipeline)

These scripts run as **job tasks**, not inside the SDP pipeline. They are plain Python + `requests` — this is deliberate: pulling from REST APIs is stateless work, and keeping it out of the pipeline keeps the pipeline purely declarative Spark.

## 5.1 `config/settings.py` — one knob file

Reads environment variables (with sane dev defaults) for: catalog/schema names, volume roots, warehouse id, retry counts (`MAX_RETRIES=5`), page size, lookback, HTTP timeout (30s), and the **PII salt** (`PII_SALT`) — with a comment that in prod this must come from Databricks Secrets, not code. **Why a settings file:** one place to change behavior; no magic constants scattered through the code.

## 5.2 `config/logger.py` — structured JSON logs

Every log line is one JSON object: `ts`, `level`, `run_id`, `logger`, `message`, optional `exception`. The `RUN_ID` is generated once per process (timestamp + 6 hex chars) — so every log line of one job run is greppable by a single ID. **Why JSON:** machine-parseable in log dashboards; no regex-parsing free text.

## 5.3 `ingestion/http_client.py` — the retrying HTTP client

One function: `request_with_retry(session, method, url, ...)`.

* **Retries only what's plausibly transient:** HTTP 429 (rate limit), 500, 502, 503, 504, plus `ConnectionError`/`Timeout`.
* **Fails fast on real errors:** any other 4xx raises immediately (retrying a 404 or 401 is pointless and hides bugs).
* **Exponential backoff with jitter:** delay = 1s × 2^(attempt-1) + random 0–0.5s. Jitter prevents many clients thundering-herd retries onto a recovering server.
* **Honors `Retry-After`:** if the server says "wait 7s", it waits exactly 7s instead of computing its own delay.
* **Bounded:** gives up after `MAX_RETRIES` with a clear `RuntimeError`.

This file is the most heavily unit-tested module in the project (5 tests in `test_http_client.py`: retry-then-succeed, Retry-After honored, connection-error retry, fail-fast on 400, no pointless sleep after the final failure).

## 5.4 `ingestion/public_apis.py` — the three collectors

| Function | API | What it produces |
| --- | --- | --- |
| `fetch_fx` | Frankfurter (`api.frankfurter.dev`) | One row per date × currency: `{rate_date, base_currency: AUD, currency: INR/USD, rate}` — the nested `rates` dict is **flattened** into rows. |
| `fetch_holidays` | Nager.Date (`date.nager.at`) | One row per holiday: `{holiday_date, local_name, is_national (from global), states (counties list)}`. |
| `fetch_weather` | Open-Meteo archive API | One row **per station**: `{station_id, hourly: {time[], temperature_2m[], precipitation[]}}` — nested arrays kept nested (silver explodes them). |

**The clever bit — `load_unique_stations`:** weather needs *station coordinates*, which come from the already-landed **stations CSVs**. The function scans `landing/voltgrid/stations/*.csv`, keeps the **latest** coordinates per `station_id` (dict overwrite while iterating sorted paths), and dedupes. This is a self-referential pipeline: landed data drives the next ingestion.

**`_atomic_write_jsonl`** — the write is atomic: write to `.tmp` in the same directory, then `os.replace` (atomic rename on the same filesystem). **Why:** Auto Loader may be watching; a half-written file would be ingested corrupt. The rename makes the file appear atomically, complete.

**Rate-limit courtesy:** `time.sleep(0.2)` between weather calls per station.

**Output layout (memorize this):**

```
/Volumes/<catalog>/raw/landing/public/
 ├── fx/ingest_date=YYYY-MM-DD/pub_p00001.jsonl
 ├── holidays/ingest_date=YYYY-MM-DD/pub_p00001.jsonl
 └── weather/ingest_date=YYYY-MM-DD/pub_p00001.jsonl
```

The `pub_p00001` prefix mimics a real producer convention (source, part number) and keeps every day's file distinct. The `ingest_date=` folder is Hive-style partitioning — and that string is how bronze derives the `ingest_date` column.

**`_bootstrap_sys_path`:** when run as a job task, the working directory isn't the project root, so imports like `from config.logger import ...` would fail. This function finds the project root (current dir, parent, `--project-root` arg) and inserts it into `sys.path`. Small, ugly, essential glue for running the same code locally and in the job.

---

# Part 6 — `gold/00_setup_uc.sql`: The Groundwork

Runs as job task 1 on the SQL warehouse. Four blocks, all idempotent (`IF NOT EXISTS`) so it's safe on every run:

1. **Six schemas:** `control`, `raw`, `bronze`, `silver`, `quarantine`, `gold` — the medallion + its sidecars.
2. **Two volumes:** `raw.landing` (files) and `control.checkpoints` (reserved for streaming checkpoints — separating data from checkpoints is an operational-hygiene decision: deleting/recreating data never touches checkpoint state).
3. **`control.watermark_log`** — one row per entity: `(entity, watermark_value, lookback_minutes, run_id, updated_at)` with a **primary key on entity**, meant to be updated by `MERGE`. This is the *transactional-incremental-load* pattern (process only rows newer than the watermark + a lookback window). In the current build it's schema-only (Auto Loader owns incrementality instead) — but it's the hook for a future batch path.
4. **`control.run_audit`** — append-only run telemetry: `(run_id, layer, entity, load_type, status, rows_processed, rows_rejected, duration_sec, error_message, finished_at)`, **`CLUSTER BY (layer, entity)`** so audit queries about one entity's history are fast. `reconcile.py` writes here every run (25 rows and counting).

---
# Part 7 — The Bronze Layer

## 7.1 `pipelines/bronze_config.py` — the source registry

A frozen `@dataclass BronzeSourceSpec` with four fields: `entity`, `source_group` (`voltgrid` | `public`), `file_format` (`csv` | `json`), `glob_filter` (`*.csv` | `*.jsonl`), and `quarantine_corrupt` (bool). The `landing_path()` method builds `/Volumes/{catalog}/raw/landing/{source_group}/{entity}`.

`BRONZE_SOURCES` is a **tuple of 10 specs** — the single, authoritative list of every phase-1 entity. **Why a registry:** `01_bronze_autoloader.py` loops over it and *generates* the bronze tables programmatically — adding a new source is one line in one file, and `test_bronze_config.py` fails if the registry drifts (10 unique entities, correct paths).

| Entity | Group | Format | Corrupt quarantine |
| --- | --- | --- | --- |
| sessions | voltgrid | csv | ✅ |
| payments | voltgrid | json (jsonl) | ✅ |
| partners | voltgrid | csv | — |
| stations | voltgrid | csv | — |
| customers | voltgrid | csv | ✅ |
| vehicles | voltgrid | csv | — |
| tariffs | voltgrid | csv | — |
| fx | public | json | — |
| holidays | public | json | — |
| weather | public | json | — |

(Phase-2 entities `ocpp_events` and `station_audit_logs` are hard-coded in `05_...py` because they need bespoke options — nested JSON, XML row tags.)

## 7.2 `pipelines/01_bronze_autoloader.py` — the generated bronze layer

**What runs at import time:** the `for _spec in BRONZE_SOURCES` loop calls `_register_bronze_table(_spec)` for each spec, which uses Python closures to register, per entity:

* `@dp.table(bronze.<entity>)` — the Auto Loader streaming table.
* `@dp.expect("no_rescued_data", "_rescued_data IS NULL")` — a **warning-level** expectation (it doesn't drop rows; it makes rescued-row counts visible in pipeline event metrics — corrupt data is *measured*, then handled properly in quarantine).
* Optionally `@dp.table(quarantine.<entity>_corrupt)` — a streaming read of the bronze table filtered to `_rescued_data IS NOT NULL`, so corrupt rows are isolated (not just flagged).

**The `_autoloader_options` helper** builds the option dict (see §1.5). Note the format-specific branch: CSV gets `header=true, mode=PERMISSIVE`; everything else gets `multiLine=false`.

**The audit columns every bronze table carries** (this is the bronze *contract*):

| Column | How | Why |
| --- | --- | --- |
| `_rescued_data` | Auto Loader rescuedDataColumn | Every byte that didn't fit the schema — nothing silently dropped. |
| `_ingest_file` | `_metadata.file_path` | Provenance: which file this row came from. |
| `_ingest_ts` | `current_timestamp()` | When the pipeline (not the source system) saw it. |
| `ingest_date` | `regexp_extract(file_path, "ingest_date=([^/]+)")` | Logical landing date, derived from the folder name — the partition key everything downstream uses for date-based reasoning. |

**Why `inferColumnTypes: false`:** bronze stays all-strings. Casting is silver's job. If bronze cast eagerly, a schema change at the source would fail ingestion of *all* files (poison-pill), instead of just landing as strings + rescued data to be conformed later.

## 7.3 `pipelines/05_phase2_streaming_bronze.py` — IoT bronze (Ticket #9)

Two bespoke Auto Loader tables that don't fit the registry pattern:

1. **`bronze.ocpp_events`** — OCPP charger telemetry/fault stream, **nested JSONL**: each line is `{event_id, station_id, connector_id, ocpp_action, event_ts, firmware_version, payload: {status, error_code, vendor_error_code, telemetry: [{measurand, value, unit}]}}`. Options: `format=json`, `inferColumnTypes=false`, **`schemaEvolutionMode=rescue`** (unknown payload fields → rescued), `*.jsonl` glob, from `landing/phase2/ocpp_events`. Plus `quarantine.ocpp_events_corrupt` (`_rescued_data IS NOT NULL`).
2. **`bronze.station_audit_logs`** — **native XML** Auto Loader: `format=xml`, **`rowTag=AuditEvent`** (each `<AuditEvent>` element = one row), **`attributePrefix=attr_`** (XML attributes like `<AuditEvent event_id=...>` become columns `attr_event_id` — XML attributes and elements share a namespace, so the prefix avoids collisions). Plus `quarantine.station_audit_logs_corrupt`.

The shared `_add_audit_cols` helper adds the same `_ingested_at`, `_source_file`, `ingest_date` trio as phase-1 bronze — a consistent bronze contract across all 12 entities.

---

# Part 8 — Silver Conformance (`02_silver_conformance.py`)

This file is the heart of data cleaning. Its job: take raw strings from bronze and produce *trustworthy, typed, safe* silver rows — or send them to quarantine with a reason.

## 8.1 The four reusable helpers

| Helper | What it does | Why it's needed |
| --- | --- | --- |
| `safe_decimal(col, scale)` | trims, strips every char except `0-9 . -` via regex, `nullif('')`, cast to `decimal(12,scale)` | Source CSVs contain `"12.5%"`, `"1,234.56"`, `"N/A"` — a naive cast would null them or crash. Cleaning first means dirty-but-recoverable values survive. |
| `safe_double_unit(col)` | regex-extracts the first number `(-?\d+(\.\d+)?)` from the text, casts to double | Values like `"22.5 kWh"` or `"120 kW"` carry units in the string. |
| `parse_ts_utc(col)` | trims, nulls empties, then `coalesce` of **four** `to_timestamp` patterns: ISO with zone (`...T...XXX`), `yyyy-MM-dd HH:mm:ss`, `dd/MM/yyyy HH:mm`, and the default parser | The sources write timestamps in at least three formats. Coalesce = try each, first match wins; all fail → NULL → caught by DQ as `invalid_*`. |
| `PII_SALT` (config) | read from pipeline configuration `voltgrid.pii_salt` | Same salt in every update → **deterministic hashes**: the same email always hashes to the same value, so joins/pseudonymization still work; the salt itself lives outside code. |

## 8.2 The DQ split machinery — `_register_dq_split(entity, transform_fn, rules)`

Given a transform function and a list of `(condition, message)` rule pairs, it registers three datasets (see diagram §2.3):

1. `_v_<entity>_flagged` (temporary view) — streams bronze **filtered to `_rescued_data IS NULL`**, applies `transform_fn`, then builds `rejection_reason` as the `; `-joined concatenation of all failed rule messages. Uses `array_compact(array(when(cond, msg), ...))` — an elegant Spark idiom: each rule contributes a message **or null**, array_compact removes nulls, size>0 means "rejected".
2. `quarantine.<entity>_dq` (streaming table) — flagged rows **with** a rejection reason (drops the internal array, adds `_quarantined_at`).
3. `v_<entity>_conformed` (temporary view) — flagged rows **without** a rejection reason, DQ columns dropped. This feeds Auto CDC in Part 9.

**Why temporary views and not tables:** the flagged intermediate would be dead weight as a stored table; views cost nothing and exist only inside the pipeline DAG. (Their names start with `_v_`/`v_` by convention.)

## 8.3 Entity walkthrough — every rule, and why

### Sessions

Transform: trim/null-empty all IDs, **upper** `station_id`, normalize `connector_id` (regex `^([A-Z]+-[A-Z]+-\d{2})(\d{2})$` → `$1-C$2` — converts `STN-AU-0103` to `STN-AU-01-C03`, inserting the missing `-C` connector marker — a real-world source formatting bug), `parse_ts_utc` on all timestamps, `safe_double_unit` kWh, `safe_decimal` cost, currency defaulted to AUD, and **enum normalization**: `done→completed`, `err→error`, else lowercase (`stopped_early`, `idle`, etc.).

DQ rules (→ quarantine with these reasons):

* `missing_session_id` — no key, no identity
* `invalid_started_at` — unparseable start
* `failed_session_err` — **status 'error' sessions are rejected from analytics** (44 rows in practice)
* `invalid_kwh_delivered` — null or ≤ 0 kWh
* `invalid_updated_at` — no sequence column → Auto CDC can't order it

### Payments

Trim IDs, `safe_decimal` amount, payment method whitespace→underscore lowercase (`credit card→credit_card`), lowercase status, parse timestamps. Rules: `missing_payment_id`, `missing_session_id`, `invalid_amount_aud` (null or < 0 — **0 IS allowed**; a $0 payment is a real event like a failed auth attempt), `invalid_updated_at`.

### Customers — the PII showcase

* `email_hash` = `sha2(salt + lowercase(email), 256)` — pseudonymized, deterministic, joinable.
* `phone_masked` = `******` + last 4 digits of the digits-only phone (only if ≥ 4 digits — else NULL, not garbage).
* `first_name` — kept but `initcap`ed; `loyalty_tier` defaulted to `standard`; `signup_date` parsed as date.
* Rules: `missing_customer_id`, `invalid_updated_at`. **Note: there are no other DQ rules** — dirty email/phone degrade to NULL hash/mask rather than rejecting the row (a customer with a bad phone is still a real customer). Observed: all 55 bronze rows pass DQ; `quarantine.customers_dq` is correctly empty.

### Stations (conformed view, no DQ split)
Upper IDs and state codes, trim names, cast lat/long, `safe_double_unit` max power, int connectors, lowercase status. Filters: rescued null AND station_id not null. (Stations have no rejection rules — a station missing a value is still dimensional truth; silver SCD2 handles it.)

### Vehicles — more PII
`vehicle_reg_hash` = sha2(salt + uppercase reg); `vehicle_reg_masked` = `****` + last 2 chars of reg; **make normalization**: BMW/MG/BYD are kept uppercase (real acronyms), everything else `initcap` — a whitelist idiom for mixed-case brands. `valid_from`/`valid_to`/`is_current` parsed (string booleans → real booleans via `lower(...) == "true"`).

### Tariffs
Trim/upper, `safe_decimal(rate_per_kwh_aud, scale=4)` — 4 decimal places because electricity prices are per-kWh fractions. `effective_from`/`effective_to` parsed — these ranges drive the tariff range-join in Part 10.

### Partners (view — but see Part 9!)
A `v_partners_conformed` view exists here reading `dp.read` (batch) bronze with `ingest_date` — but it is **now unused**: the partners Auto CDC reads the landing files directly (see §9.3 for the why). Kept for reference — a deliberate museum piece documenting a failed approach.

---
# Part 9 — Silver Auto CDC (`03_silver_auto_cdc.py`)

This file turns conformed streams into **deduplicated, historically correct** silver tables, plus the public-API silver tables.

## 9.1 Section 1 — SCD1 targets (the loop)

For `(entity, source_view, pk)` in sessions/payments/vehicles/tariffs:

```
dp.create_streaming_table(voltgrid_dev.silver.<entity>)        ← the target (owns the physical table)
dp.create_auto_cdc_flow(
    target=..., source=v_<entity>_conformed,                   ← the DQ-clean view from Part 8
    keys=[<pk>], sequence_by=F.col("updated_at"),               ← identity + ordering
    stored_as_scd_type=1)                                       ← latest-wins
```

**What Auto CDC does for you on every refresh:** merge the new batch into the target, dedupe by key keeping the row with the greatest `sequence_by`, apply updates in order. Result: `silver.sessions` has exactly one row per session_id even if the source drops the same session three times with different `updated_at`. Verified: 3,715 bronze → 3,605 silver (after DQ) → one row per session_id.

**Why `updated_at` as sequence:** it's the source system's own change timestamp — the most trustworthy ordering. (For OCPP events in Part 11 the natural sequence is `event_ts`, the event's own time.)

## 9.2 Section 2 — SCD2 targets

Same pattern for `customers` (key `customer_id`) and `stations` (key `station_id`) but `stored_as_scd_type=2`. The engine maintains `__START_AT`/`__END_AT` (see §2.4). Verified: 55 bronze customer rows → 54 silver SCD2 rows (51 ids, duplicates collapsed into versions); stations 12 rows → 12 SCD2 rows over 10 ids.

**The business rationale:** tier changes and phone changes are analytically meaningful — "what tier was the customer on when they charged?" must be answerable, which SCD1 would destroy.

## 9.3 Section 3 — the hard one: partners via `create_auto_cdc_from_snapshot_flow`

**The problem:** partners arrive as **daily full-state CSV snapshots** — every day the whole partner list, with no `updated_at` change column. A CDC flow needs changes; a snapshot *has no changes, it has states*. The solution is the snapshot-CDC flow: **diff consecutive versions** → inserts, updates, and **deletes** (a partner missing from today's snapshot must be closed).

**The version function contract:** `create_auto_cdc_from_snapshot_flow` calls your function repeatedly with `latest_version` (the last processed state's ID). Your function returns `(snapshot_df, new_version)` or `None` if nothing new.

**`_next_partners_snapshot` step by step:**

1. Batch-read ALL partners CSVs from the landing volume (`spark.read.format("csv")`, header, PERMISSIVE, rescuedDataColumn, recursiveFileLookup) — same file-reading semantics Auto Loader used in bronze.
2. Derive `ingest_date` from `_metadata.file_path` (the same regex trick — third usage in the project).
3. `distinct().orderBy(ingest_date).collect()` — the **list of snapshot versions** (dates), then keep those `> latest_version` (unprocessed ones) — this is how the flow knows what's new.
4. Take the **earliest unprocessed** date (process snapshots in order — if you skip versions, a delete in a skipped version is lost forever).
5. Conform exactly like Part 8's view would have: upper IDs, trim names, `revenue_share_pct` regex-cleaned to decimal, lowercase status, **`dropDuplicates(["partner_id"])`** (one row per partner per snapshot).
6. Return `(snap_df, next_ver)`.

**THE BIG LESSON — why this function reads landing files instead of `bronze.partners`:** the first implementation read the bronze table via `spark.read.table` / `dp.read`. That fails with **`REFERENCE_DLT_DATASET_OUTSIDE_QUERY_DEFINITION`** — a *snapshot version function is not a pipeline dataset query*, so it may not reference pipeline-owned datasets. And `dp.read` with a bare view name mis-resolves to the pipeline's default schema (`bronze`) and raises `TABLE_OR_VIEW_NOT_FOUND`. **The fix:** read the raw landing files directly — identical content to bronze (bronze is raw-as-landed by design!), so no information is lost. This is the single most instructive failure in the project.

**Verified result:** 30 daily snapshots → `silver.partners` SCD2 with one version per real change (dirty values like `"12.5%"` and mixed-case statuses are normalized first so dirty-but-unchanged snapshots don't spawn fake versions), and **PRT-04's removal on 2026-11-03 is tracked** as a closed version (`__END_AT` set) — a delete inferred from absence.

## 9.4 Section 4 — public silver tables (batch, not CDC)

These are `@dp.table` **materialized views** over `dp.read` (batch) of bronze — full recompute on change, because they're small and reshaping-heavy:

**`silver.fx`** — filter rescued-null, `to_date(rate_date)`, upper currencies, `rate` cast to `decimal(12,6)`, dedupe on (rate_date, base, currency). From nested JSONL to a tidy typed table.

**`silver.holidays`** — the JSON-state explosion, in five steps: filter rescued-null → `from_json(states, "ARRAY<STRING>")` parses the JSON array string into a real array → select parsed fields, `is_national` from string boolean (`lower(...) == "true"`), **`explode_outer(states_arr)`** (national holidays have empty states → `explode_outer` keeps them as a NULL state row instead of dropping) → derive `state_code`: if national and no state → literal `'NATIONAL'`, else strip the `AU-` prefix from the state ISO code → dropDuplicates on (holiday_date, local_name, state_code). Result: 27 holiday records → 50 (holiday × state) rows. *(Historical bug here: the first version exploded `states` (the raw JSON string) not `states_arr`, used `istNull` instead of `isNull`, and kept `states_code` — all fixed; see Part 16.)*

**`silver.weather_hourly`** — the array-of-arrays problem. Each weather JSONL row has `hourly: {time: [...], temperature_2m: [...], precipitation: [...]}` — three **parallel** arrays. Solution: `from_json(hourly, STRUCT<time ARRAY<STRING>, temperature_2m ARRAY<DOUBLE>, precipitation ARRAY<DOUBLE>>)` → **`arrays_zip`** zips the parallel arrays into an array of structs `{ts_str, temp_c, precip_mm}` → **`explode`** → one row per station-hour → typed timestamp + doubles → dedupe (station_id, weather_hour_utc). Result: 10 station-day rows → 7,200 hourly rows.

---

# Part 10 — Silver Enrichment (`04_silver_enrichment.py`)

Three analytical materialized views that make the data *answer business questions*.

## 10.1 `silver.fx_daily` — the calendar spine + forward-fill

**The problem:** FX APIs publish rates only on **business days**. If you multiply a Saturday session cost by "Saturday's rate", you get NULL. Business wants a continuous daily rate.

**The solution, in five moves:**

1. Bounds: `min(rate_date)`…`max(rate_date)` from AUD-based rates.
2. **Calendar spine**: `explode(sequence(min_dt, max_dt, INTERVAL 1 DAY))` — a generated row per day. (The same `sequence`+`explode` trick builds `dim_date` and the tests' fixtures — learn it once, use it thrice.)
3. `crossJoin` with the distinct currencies (USD, INR) — every day × every currency.
4. **Left join** the real rates onto the spine, flagging `is_fx_carried_forward = rate IS NULL` (this is an *audit* flag — analysts can exclude carried rates if they want real ones).
5. **The forward-fill**: a window ordered by `rate_date`, `rowsBetween(unboundedPreceding, 0)`, `last("rate", ignorenulls=True)` — for each row, "the most recent non-null rate at or before this row". Friday's rate propagates through Sat/Sun.

Finally a `groupBy(rate_date)` pivots the two currencies into `aud_to_usd_rate`, `aud_to_inr_rate` columns (+ carried flag). The reconciliation gate asserts **zero null rates** on the result.

## 10.2 `silver.payments_enriched` — backfill + orphan flagging

Payments are left-joined to sessions on `session_id` to produce:

* `customer_id` = `coalesce(payment.customer_id, session.customer_id)` — **backfill** a missing payment customer from its session, keeping `raw_payment_customer_id` for audit.
* `is_customer_backfilled` — exactly when the backfill fired (so finance can distinguish data-fix from source-of-truth).
* `is_orphan_session_ref` — the payment references a session_id that doesn't exist in silver sessions. **Not dropped — flagged.** A payment is money that really happened; you don't delete revenue because a reference is broken, you surface it.
* Plus session context (station_id, session_started_at) that facts need later.

## 10.3 `silver.sessions_enriched` — the flagship: five point-in-time joins

Each charging session gets its **historically correct context**:

| Join | Keys | Technique |
| --- | --- | --- |
| Stations (SCD2) | `station_id` + `started_at ∈ [_eff_start, _eff_end)` | window `row_number` per station ordered by `__START_AT`; `_eff_start` = 1900-01-01 for the *first* version (so sessions older than the first station change still match), `_eff_end` = coalesce(`__END_AT`, 9999-12-31) for open versions; **broadcast** (10 stations). |
| Tariffs (ranges) | `state_code` + `started_at ∈ [_eff_start, effective_to)` | same first-row→1900 trick per state; effective_to is already non-null in the source. |
| Weather | `station_id` + `date_trunc('hour', started_at) == weather_hour_utc` | hourly weather aligned to the session's start hour. |
| FX | `to_date(started_at) == rate_date` | the forward-filled daily rate (guaranteed non-null by 10.1). |
| Holidays | national + state-specific | holidays pre-aggregated per (date, state_code) with `sort_array(collect_set(local_name))` into a single `holiday_name`; joined twice: national by date, state by (date, station's state). |

**Derived business measures** on top of the joins:

* `duration_minutes` = unix diff / 60
* `expected_cost_aud` = round(kwh × tariff rate, 2) and `cost_variance_aud` = actual − expected (**billing-error detection** — the reconcile gate asserts |max variance| ≤ $0.01)
* `is_currency_mislabeled` (currency ≠ AUD flag)
* `cost_usd` / `cost_inr` = cost × forward-filled FX rates
* `is_public_holiday` + `holiday_name`

**Why broadcast hints:** dims are tiny (≤ 10s of rows) and sessions are 3,605 — broadcasting skips the shuffle entirely. A classic small-table-join-large-table optimization.

**Why the strict `[start, end)` join condition (and never just `=`):** a range join with half-open intervals can never double-match on boundary timestamps — one session joins exactly one station version.

---
# Part 11 — Phase 2: Streaming IoT (`05` + `06`)

Ticket #9 and #10 of the training program: handle semi-structured machine data — nested JSON and raw XML — end to end.

## 11.1 `06_phase2_silver_gold.py` §1 — OCPP events silver

Bronze OCPP rows carry the whole event as a nested JSON string in `payload`. Silver must flatten it:

**OCPP_PAYLOAD_SCHEMA** — an explicit DDL `STRUCT<status STRING, error_code STRING, vendor_error_code STRING, telemetry ARRAY<STRUCT<measurand STRING, value DOUBLE, unit STRING>>>`. `from_json(payload, schema)` parses the JSON string into typed columns. **Why an explicit schema instead of inference:** machine telemetry is exactly where silent inference drift hurts; an explicit schema makes the contract visible, and failures land in `_dq` quarantine (`corrupt_or_missing_payload` rule).

**Telemetry extraction — the functional-SQL idiom worth memorizing:**

```
try_element_at(transform(filter(p.telemetry, x -> x.measurand = 'Power.Active.Import'), x -> x.value), 1)
```

`filter` keeps the Power.Active.Import meter readings → `transform` maps each to its value → `try_element_at(..., 1)` takes the first, returning NULL instead of erroring if absent. Same for `Temperature` → `charger_temp_c`. Nested-array navigation in one line each.

**Then the DQ split** (same pattern as Part 8, but this time inside `06`): rules `missing_event_id`, `invalid_or_corrupt_event_ts`, `corrupt_or_missing_payload` → `quarantine.ocpp_events_dq`; clean rows → `v_ocpp_events_conformed` → **Auto CDC SCD1** keyed `event_id`, sequenced by `event_ts` (the natural event time, no `updated_at` in a telemetry stream). Verified: 300 events in silver.

## 11.2 §2 — station audit XML silver

XML attributes became `attr_*` columns in bronze (§7.3). Conformance: trim/upper the attributes (`attr_event_id`, `attr_severity`), upper station/inspector ids, parse `audited_at`, booleans from strings.

**The embedded-XML trick:** the audit's `firmware` column contains an XML *fragment* (`<current>...</current><target>...</target>`) as text inside an XML element. Silver wraps it (`concat('<firmware>', ..., '</firmware>')` to make it a well-formed document) and extracts with **`xpath_string`** — Spark's built-in XPath evaluator — for `firmware_current` and `firmware_target`. No UDFs, no third-party parsers.

Then Auto CDC SCD1 keyed `audit_event_id`, sequenced by `audited_at`.

## 11.3 §3 — `gold.mart_charger_reliability`

A per-station reliability mart built as **one materialized view** in the pipeline (not the gold SQL tasks — because it reads pipeline datasets and benefits from incremental refresh):

* **`stn`** — current (open, `__END_AT IS NULL`) station versions.
* **`ocpp`** — per-station aggregates: total events, fault events (`Faulted`/`Unavailable` status), **thermal faults** (`HighTemperature` error code), **overcurrent faults**, peak charger temp, **average charging power** (avg `active_power_kw` when status = Charging), latest firmware.
* **`audits`** — per-station audit aggregates: total audits, CRITICAL audits, failed checklists, target firmware.
* **`sess`** — per-station early-November (2026-11-01…05, the training scenario window) revenue: session count, `stopped_early` sessions, billed AUD.
* **Join + `fault_rate_pct`** = faults × 100 / null-safe total events (nullif avoids divide-by-zero; stations with zero events → NULL rate, not NaN).

**Why this mart matters analytically:** it's the IoT-to-revenue correlation — "does the station that overheats also lose money?" — one row per station answers with 15 correlated measures. Verified: 10 rows (one per station).

---

# Part 12 — The Gold Star Schema (SQL)

Job tasks 4 and 5 run `gold/01_dimensions.sql` then `gold/02_facts_and_marts.sql` as **parameterized SQL files** (`:catalog` parameter, substituted per target). Both are `CREATE OR REPLACE TABLE ... USING DELTA` — full rebuild, deliberate: dimensions are tiny; correctness beats incrementality; `CREATE OR REPLACE` is atomic (readers never see a half-built dim).

## 12.1 Kimball principles used (and where)

| Principle | Implementation |
| --- | --- |
| **Surrogate keys (SKs)** | `xxhash64(business_key, effective_from)` — deterministic 64-bit SKs. Rebuilds produce the same SKs (stable joins, no sequences to coordinate). Hash collisions are theoretically possible; the reconcile gate + unknown-member counts would catch fallout. |
| **Unknown member (-1)** | Every dim UNION ALLs a `partner_sk = -1`, `'UNKNOWN'` row, valid 1900–9999. Facts `COALESCE(..., -1)` unmatched keys into it. (Guest customer gets the -1 customer, matching `is_guest_session`.) |
| **Effective ranges + `is_current`** | SCD2 `__START_AT`/`__END_AT` mapped to `effective_from`/`effective_to` (first version back-dated to 1900, NULL end → 9999) — so gold is self-contained: consumers don't need SDP system columns. |
| **Conformed date dim** | `dim_date` = `explode(sequence(2026-10-01 … 2026-12-31))` + `date_key` as `yyyyMMdd` int + calendar attributes + `is_weekend`. Facts store `date_key` ints. |
| **Grain discipline** | Each fact states its grain in a comment: 1 row per clean session / 1 row per payment attempt / 1 row per date×station / 1 row per station. Every measure is additive at that grain — the definition of a good fact. |
| **Late-arriving/guest design** | `partner_latest` (row_number picking each partner's newest version) gives facts a **fallback** when the point-in-time partner join misses: `COALESCE(p_pit.partner_sk, p_last.partner_sk, -1)` — cascading fallbacks instead of silent NULLs. |

## 12.2 `fact_charging_sessions` — the point-in-time fact

`sessions_enriched` (which already did the heavy joins at silver) left-joins the **gold** dims — note the difference: **silver enrichment joined silver stations/tariffs for analysis columns; gold joins the SCD2 dims on `[effective_from, effective_to)` ranges for the SKs themselves**. `station_sk`, `customer_sk`, `partner_sk` (point-in-time, with fallback), `vehicle_sk`, `tariff_sk` — plus measures (kwh, cost, variance, USD/INR, weather, holiday) and **audit flags**: `is_guest_session`, `is_inferred_vehicle` (vehicle_id present but no dim match — a late-unregistered vehicle), `is_partner_active_at_session`. **`CLUSTER BY (session_date_key, station_sk)`** — Delta liquid clustering on the two most-filtered keys: "revenue by day" and "revenue by station" queries skip data physically.

## 12.3 `fact_payments`

Grain: one row per payment attempt (a session can have several attempts). Joins `dim_customer` and `dim_station` point-in-time on `COALESCE(session_started_at, updated_at)` — payments without sessions (orphans, flagged in silver) fall back to their own update time. Measures: amount, method, status, `is_settled`, plus the backfill/orphan flags carried through for finance audit.

## 12.4 `mart_daily_station_kpis` — and the **chasm trap**

**The trap:** sessions (by session-date × station) joined directly to payments (by payment-date × station) would **fan out** — a Friday session paid Monday would multiply Friday's revenue by Monday's payments, and joining two aggregated facts can double-count when their grains don't align.

**The fix — pre-aggregate, then join on the shared grain:**

1. `sess_agg` — one row per (session_date_key, station_id) from the sessions fact.
2. `pay_agg` — one row per (kpi_date_key = session_date or payment_date, station_id) from the payments fact, with only two additive measures (settled AUD, failed attempts).
3. Left-join the two aggregates on (date, station) — **aggregates, not rows** — then join `dim_date` and current-station attributes.

The mart reads like an executive dashboard row: per station per day — sessions, guest sessions, kWh, billed/expected/variance AUD, billed USD, settled payments, failed attempts, avg duration, weather, holiday flag. **`CLUSTER BY (kpi_date, state_code)`** for "yesterday's state" queries.

**Proof it works:** the reconcile gate asserts `SUM(cost_aud)` in the fact == `SUM(total_billed_aud)` in the mart **within $0.01** — with 309 mart rows and 3,605 fact rows reconciling exactly, the anti-fanout design is demonstrated, not just claimed.

---
# Part 13 — Quality & Testing: The Reconciliation Gate

## 13.1 `quality/reconcile.py` — the last line of defense

Job task 6. Its architecture is a deliberate **separation of logic from I/O**:

* `fetch_metrics(spark, catalog)` — one big SQL returning ~20 scalar metrics (counts, sums, null-counts, maxima) as one row. Pure I/O.
* `evaluate_checks(metrics) -> list[CheckResult]` — **pure Python, no Spark** — applies the 5 rules. Because it's pure, it's unit-testable locally in milliseconds (`tests/test_reconcile.py`).
* `write_audit_rows(...)` — appends one `control.run_audit` row per check: PASSED/FAILED, rows processed/rejected, duration, and the **detail string as error_message on failure**.
* `main()` — fetch → evaluate → write → print `[PASS]/[FAIL]` lines → **`raise RuntimeError` if anything failed**. The exception fails the job task, which fails the run, which pages whoever watches the job. A silent data problem becomes a loud operational event.

## 13.2 The five reconciliation rules (what each protects)

| Rule | Assertion | What it catches if it fails |
| --- | --- | --- |
| 1. Sessions parity | silver == enriched == gold fact counts > 0, **and** zero sessions with NULL station/tariff join, **and** |max cost variance| ≤ 0.01 | Lost rows in any hop; a broken point-in-time join; tariff billing mismatch. |
| 2. Payments parity | silver == enriched == gold fact | Row loss in enrichment/gold. |
| 3. Revenue parity | `SUM(cost_aud)` in fact == `SUM(total_billed_aud)` in KPI mart within 0.01 | **The chasm trap / fan-out** — the single most important gold assertion. Note the test: a 3.68 AUD drift between fact and mart must FAIL (the test `test_evaluate_checks_catches_revenue_drift` proves the rule bites). |
| 4. Star schema integrity | unknown-customer count == guest-session count (guests should fall *only* to the -1 member), zero unknown partners, **zero duplicate current rows** per customer/station | Point-in-time join regressions; broken dim uniqueness (duplicate `is_current` rows would double-count facts). |
| 5. FX continuity & partner closure | zero NULL FX rates in fx_daily; **exactly 1** closed PRT-04 version | Forward-fill gaps (missing weekend rates); snapshot-CDC delete tracking broken. |

**The IEEE-754 detail worth knowing:** floating arithmetic makes 0.01 sometimes 0.010000000000001563 — the rule compares `round(x, 4) <= 0.01`, and the test `test_evaluate_checks_handles_ieee754_one_cent` pins this exact edge case. Never compare floats for equality; round to a tolerance.

## 13.3 The test suite (14 tests, pure pytest, no Spark)

| File | Tests | Technique taught |
| --- | --- | --- |
| `test_http_client.py` (5) | retry sequences, Retry-After, fail-fast on 400, no trailing sleep | **Fake objects** (`FakeSession` pops scripted responses; `monkeypatch` replaces `time.sleep` and records calls instead of sleeping) — unit-testing time-dependent code deterministically. |
| `test_public_apis.py` (3) | station dedup across snapshot dirs; FX flattening shape; weather station-id preservation | Testing with `tmp_path` fixtures and monkeypatched API calls — **no network in unit tests**. |
| `test_bronze_config.py` (2) | registry uniqueness/completeness; landing path construction | **Testing configuration as code** — catches registry drift before deploy. |
| `test_reconcile.py` (4) | all-pass on healthy metrics; revenue drift fails; late-customer-miss fails; IEEE-754 edge | Testing business rules against realistic metric dicts, including deliberately corrupted ones. |

**Why this matters:** the Spark-heavy code (pipeline files) is validated by the pipeline's own updates + the reconciliation gate — but every piece of *pure logic* (retry policy, flattening, reconciliation rules) gets fast, offline unit tests. That's the right split: unit tests for logic, integration tests (the job) for the system.

---

# Part 14 — Data Quality & Governance Patterns (Cross-Cutting)

## 14.1 The four-layer rejection model (memorize this table)

| Failure type | Caught by | Lands in | Example from this project |
| --- | --- | --- | --- |
| Structurally corrupt (bad CSV row, malformed JSON/XML, schema drift) | Auto Loader `_rescued_data` | `quarantine.<entity>_corrupt` | OCPP JSON with an unexpected field; CSV with a typo'd header |
| Business-invalid (missing key, bad timestamp, ≤ 0 kWh, error status, unparseable payload) | DQ rules in silver conformance | `quarantine.<entity>_dq` (+ `rejection_reason`, `_quarantined_at`) | 44 error-status sessions; 18 bad payments; OCPP events with corrupt payloads |
| Referential anomalies (orphan payment refs, unknown vehicles, late partners) | **Not rejected** — flagged (`is_orphan_session_ref`, `is_inferred_vehicle`, -1 SK fallbacks) | In-band flags in silver/gold | Payments with missing sessions; guest sessions |
| Aggregate anomalies (row loss, revenue drift, dup dims) | `reconcile.py` gate | `control.run_audit` FAILED rows + job failure | Any of the 5 rules above |

**The philosophy in one sentence:** *structurally* bad data is quarantined, *semantically* bad data is quarantined with a reason, *referentially* incomplete data is flagged (because it's still real money/events), and *aggregate* correctness is gated at the end of every run.

## 14.2 PII handling — the three techniques

1. **Hashing (deterministic pseudonymization):** `sha2(salt || value, 256)` for emails and vehicle registrations — same input → same hash → still joinable across tables/runs, but not reversible without the salt. **Salt is a pipeline configuration parameter** (`voltgrid.pii_salt`), not hardcoded — prod rotates it via DAB/secrets.
2. **Masking (partial disclosure):** `******1234` phone, `****03` reg — keeps the tail for support-desk identity confirmation (“last four digits”).
3. **Token-safe members:** gold dims carry only the hash/mask columns; raw email/phone **never leave silver**.

## 14.3 Expectations vs. custom DQ — why both exist here

`@dp.expect("no_rescued_data", ...)` on bronze is a **metric** (counts without failing) — appropriate at bronze where you want visibility, not hard failure. The custom DQ-split in silver is a **router** (rows are physically separated by reason) — appropriate where the business needs to inspect and replay rejects. Both together give: measure at the boundary, act at the conformance layer.

## 14.4 Idempotency & exactly-once (why re-runs are safe)
* Auto Loader: file-level exactly-once via its checkpoint — rerunning an update re-processes nothing.
* Auto CDC: merge semantics — rerunning re-merges to the same result.
* Gold SQL: `CREATE OR REPLACE TABLE` — atomic, deterministic rebuild from silver.
* Reconcile: appends to an append-only audit log (append is the correct idempency choice for a log).
* Job: `max_concurrent_runs: 1` — no interleaving to worry about.

## 14.5 The event log & materialization internals

Every pipeline owns a UC event-log table (`bronze.event_log_<pipeline-id>`) plus per-dataset `__materialization_mat_*` backing tables — SDP's internal state (incremental versions, checkpoints, flow progress). You see them in `information_schema.tables`; they're the machinery that makes `REFRESH STREAMING TABLE` (the queries you profiled in the optimizer exercise) incremental. **Why you care:** these are why you never manually write to a pipeline-owned table, and why a full refresh (which resets flow state) is a deliberate, expensive act.

---
# Part 15 — Operations Runbook: How to Run All of This

## 15.1 Deploy (source repo → workspace)

```
databricks bundle validate   -t dev     # sanity-check the bundle
databricks bundle deploy    -t dev     # creates/updates pipeline + job
# prod: same commands with -t prod (catalog voltgrid_prod, schedule UNPAUSED)
```

## 15.2 Run

* **Full daily run:** Jobs → "[dev] VoltGrid Medallion ETL" → Run Now (or wait for 01:00 UTC in prod).
* **Pipeline only:** Pipelines → "[dev] VoltGrid Medallion SDP" → Start (incremental update — processes new landing files only).
* **Selective refresh:** in the pipeline UI, refresh specific datasets; **full refresh** only when you must reset flow state (e.g., changing Auto CDC keys) — it reprocesses everything.
* **Dry run:** "Validate" / dry-run update to check code parses and graphs before a real run.

## 15.3 Monitor

* Job run page: 6 tasks, each green/red, with per-task logs.
* Pipeline page: DAG, per-dataset progress, event log (expectation metrics live here).
* `SELECT * FROM voltgrid_dev.control.run_audit ORDER BY finished_at DESC` — the last word on every run (25 rows to date).
* Quarantine counts over time = early warning: `quarantine.*_dq` and `*_corrupt` row counts growing → source problem.

## 15.4 Verified current state (as of 2026-12-14)

* Pipeline updates: last run **COMPLETED** (2 min 23 s, ~40 streaming refreshes inside, incl. the fx/holidays statements you profiled); one FAILED update on 14 Dec 18:00 was recovered by the two subsequent runs.
* Bronze: 12 entities. Silver: SCD1 (sessions 3,605 / payments 3,701 / vehicles / tariffs / ocpp 300 / audit logs) + SCD2 (customers 54 rows / 51 current, stations 12 / 10 current, partners with PRT-04 closed) + public/enriched views.
* Gold: dim_date 92, dim_customer 55, dim_station 13, dim_vehicle 52, dim_partner 5, dim_tariff 7; facts 3,605 / 3,701; marts 309 and 10 rows. All reconciliation rules PASSING.

## 15.5 Known pending risks & TODOs

1. **⚠️ The repo-port risk (most important):** the 2026-12-11 Auto-CDC fixes (holidays `states_arr`/`isNull`/`state_code`, partners snapshot-from-landing) were applied **directly in the deployed `.bundle/.../dev/files` snapshot**, not yet ported to the Git source repo. **Redeploying from the repo before porting would silently regress those fixes.** Fix: copy the 5 changed lines from `pipelines/03_silver_auto_cdc.py` (bundle copy) into the repo, commit, and verify the next deploy is a no-op diff.
2. Prod salt: `voltgrid.pii_salt` must come from a secret scope in prod — the dev default is a placeholder.
3. Deferred (explicitly): converting public JSONL sources (fx/holidays/weather) to Delta pre-landing for Photon acceleration — profiled Dec 2026, cost ≈ 0 at current volume (each refresh scans < 4 KB); revisit only if landing volumes grow to hundreds of MB.

---

# Part 16 — Lessons Learned: Real Incidents From This Project

Each of these actually happened during the build. Each is a general lesson wearing a project-specific costume.

| # | Incident | Symptom | Root cause | The general lesson |
| --- | --- | --- | --- | --- |
| 1 | **Snapshot flow reading bronze** | `REFERENCE_DLT_DATASET_OUTSIDE_QUERY_DEFINITION` (and `TABLE_OR_VIEW_NOT_FOUND` via bare view names) | A `create_auto_cdc_from_snapshot_flow` version function is *not* a pipeline query — it can't reference pipeline-owned datasets | Decorator contracts are strict. When a framework forbids reading its own datasets from a callback, read the **source of truth** (raw files) — bronze is raw-as-landed, so nothing is lost. Check framework docs *before* wiring dataset reads into callbacks. |
| 2 | **Holiday states explosion** | Silver holidays empty / wrong | Exploded `states` (raw JSON string) instead of `states_arr` (the parsed array from `from_json`) | When you add a parsed column, grep every downstream reference of the old name — string-vs-array mix-ups fail silently (explode of a 1-element string array still "works"). |
| 3 | **`istNull` typo** | `AnalysisException` at update | `F.istNull` instead of `F.isNull` | Null-checks are the most-typed Spark expression; typos surface at *update* time, not import time. Dry-run updates catch these before the 02:00 prod run. |
| 4 | **`states_code` vs `state_code`** | Reconcile FX-and-partners / holiday joins off | Column named `states_code` (copied from source `states`) while everything else joins on `state_code` | **Naming conventions are data infrastructure.** One canonical name (`state_code`), everywhere. The reconcile gate caught it. |
| 5 | **Dirty partner snapshots spawning fake versions** | Partner SCD2 had hundreds of versions | `"12.5%"`, `"Active"` vs normalized values — every snapshot looked "changed" | **Normalize before you version.** Clean values inside the version function (or conformance layer) so only *real* change closes an SCD2 row. Ditto dedupe per key per version. |
| 6 | **PRT-04 vanishing** | Partner removed from Nov 3 snapshot | No `updated_at`, no delete flag — pure absence | Snapshot-diff CDC exists precisely for this. If you only ever append, deletes are invisible forever. Tested explicitly (`prt04_closed_rows == 1`). |
| 7 | **Weekend FX nulls** | cost_usd NULL on weekends | FX APIs don't publish Sat/Sun | Build a calendar spine + forward-fill (last non-null over a window), and *flag* carried values (`is_fx_carried_forward`) — repaired data must be identifiable. |
| 8 | **Photon can't accelerate JSON scans** | Query-insight on `REFRESH ... fx/holidays` | Photon's vectorized engine doesn't cover JSON file scans | Read the insight, then **check the magnitude before acting**: 29-row/3 KB refreshes make conversion pointless. Optimization decisions need numbers, not vibes. |
| 9 | **The chasm trap (prevented)** | (designed against) | Joining session-grain and payment-grain data fans out | Pre-aggregate each side to the shared grain, then join. Guarded by the revenue-parity reconciliation rule and its unit test. |
| 10 | **Bundle snapshot ≠ repo** | Fixes live only in `.bundle/.../dev/files` | Editing the deployed copy is convenient and dangerous | Deployed bundles are *outputs*. Edit the repo, deploy. (Pending TODO — §15.5.) |

---

# Part 17 — Chapter Summaries (the whole project in one page)

* **Part 0–1 (Why & concepts):** VoltGrid is an AU EV-charging analytics platform. The project teaches SDP (declarative pipelines), Auto Loader, Auto CDC, medallion architecture, Kimball modeling, DABs, and operational quality — all on serverless UC.
* **Part 2–4 (Architecture & orchestration):** One DAB job chains setup → API fetch → pipeline → gold SQL → reconcile gate. Bronze/silver/gold + quarantine + control schemas; a 6-task job with `max_concurrent_runs: 1` and a daily UTC cron (paused in dev).
* **Part 5 (Ingestion):** A retrying HTTP client (backoff + jitter + Retry-After, fail-fast on 4xx) feeds three public APIs into atomic JSONL drops in the landing volume, reusing landed station CSVs for weather coordinates.
* **Part 6 (Setup):** Idempotent schemas, volumes, a watermark control table (hook for future batch loads), and the append-only `run_audit` table clustered by (layer, entity).
* **Part 7 (Bronze):** A 10-spec registry generates bronze tables programmatically — all strings, rescued data, audit columns, `ingest_date` from folder names; phase-2 adds nested-JSON OCPP and native-XML audit streams with `rowTag`/`attr_` handling.
* **Part 8 (Silver conformance):** Safe casting helpers, multi-format timestamp parsing, enum/connector normalization, and the flagged-view DQ split that routes every row to clean or quarantine-with-reason. PII hashed/masked with a config-driven salt.
* **Part 9 (Auto CDC):** SCD1 latest-wins for events, SCD2 history for customers/stations, snapshot-diff CDC for partners (deletes included), and three reshape tables (fx, holidays state-explode, weather parallel-array explode).
* **Part 10 (Enrichment):** Calendar-spine FX forward-fill; payment customer backfill with audit flags; the flagship sessions view with five point-in-time joins and billing-variance measures.
* **Part 11 (Phase 2):** Explicit-schema nested-JSON parsing with functional telemetry extraction, XPath inside SQL for embedded XML, and the charger-reliability mart correlating faults, audits, and revenue.
* **Part 12 (Gold):** Kimball star: xxhash64 SKs, -1 unknown members, effective ranges, conformed date dim, disciplined grains, late-arriving fallbacks, liquid clustering, and an anti-fanout KPI mart.
* **Part 13 (Quality):** A pure-logic reconciliation gate (5 rules incl. revenue parity and SCD2 closure) that fails the job loudly and audits every run; 14 offline unit tests cover all pure logic.
* **Part 14 (Governance):** Four-layer rejection model (corrupt → DQ → flags → gate), three PII techniques, expectations-vs-routing, and end-to-end idempotency.
* **Part 15–16 (Ops & lessons):** Deploy/run/monitor recipes, verified counts, the repo-port risk, and ten hard-won lessons (framework contract limits, normalize-before-version, spine+fill, chasm trap, magnitude-before-optimizing…).


# Part 18 — Glossary

| Term | Meaning in this project |
| --- | --- |
| **Auto Loader** | Incremental exactly-once file ingestion (`cloudFiles` format) used for all bronze tables. |
| **Auto CDC** | Declarative change-application: `create_auto_cdc_flow` with keys + sequence column; SCD1 or SCD2. |
| **Auto CDC from snapshot** | CDC inferred by diffing consecutive full-state snapshots (`create_auto_cdc_from_snapshot_flow`); how partner deletes are tracked. |
| **Bronze / Silver / Gold** | Raw-as-landed / conformed + deduplicated / business star schema & marts. |
| **Chasm trap** | Fan-out double-counting when joining two facts at different grains; avoided by pre-aggregating to the shared grain. |
| **Checkpoint** | Auto Loader's record of processed files; the basis of exactly-once. |
| **DAB (Declarative Automation Bundle)** | Source-controlled deployment definition (`databricks.yml` + resources) with dev/prod targets. |
| **Delta Lake** | ACID table format underlying every UC table here; enables MERGE, CLUSTER BY, time travel. |
| **Dim / Fact / Mart** | Kimball: descriptive-with-history / measurable-events / pre-aggregated for consumers. |
| **DQ split** | The flagged-view pattern producing clean view + quarantine table from one computation. |
| **Event log** | SDP's per-pipeline journal of updates (also a UC table) — where errors and expectation metrics live. |
| **Expectation** | SDP data-quality assertion (`@dp.expect`) — used on bronze as a metric (no row drops). |
| **Forward-fill** | `last(value, ignorenulls)` over an ordered window — the weekend-FX repair. |
| **Full refresh** | Pipeline update that resets flow state and reprocesses everything; deliberate and expensive. |
| **Hive-style partition** | Folders named `key=value` (e.g., `ingest_date=2026-11-04`) carrying data. |
| **JSONL** | One JSON document per line — the landing format for all API and OCPP files. |
| **Lakeflow Job** | The orchestrator (6 tasks, schedule, retries). Formerly "Workflows". |
| **Liquid clustering (`CLUSTER BY`)** | Delta's self-managing data layout on chosen columns (facts/marts/audit tables). |
| **Materialized view** | SDP `@dp.table` reading batch sources; recomputed as inputs change. |
| **Medallion** | Bronze→silver→gold refinement pattern (+ quarantine/control sidecars here). |
| **OCPP** | Open Charge Point Protocol — the charger telemetry/fault JSON stream. |
| **Photon** | Databricks's vectorized engine; doesn't accelerate JSON file scans (profiled, immaterial here). |
| **PII salt** | Secret mixed into hashes (`voltgrid.pii_salt`) so hashes are deterministic but not rainbow-tableable. |
| **Point-in-time join** | Range join `ts >= start AND ts < end` against versioned dims. |
| **Quarantine** | Schema for corrupt (`*_corrupt`) and business-rejected (`*_dq`) rows, with reasons and timestamps. |
| **REPLACE WHERE / incremental** | (Related concepts) — this project's gold is full-rebuild; the watermark table reserves a batch-incremental path. |
| **Rescued data** | Columns that didn't fit the schema, preserved as JSON in `_rescued_data`. |
| **SCD1 / SCD2** | Overwrite / versioned history (with `__START_AT`/`__END_AT`). |
| **SDP (Spark Declarative Pipeline)** | Declarative pipeline framework (formerly DLT) — the `pipelines/01–06` files. |
| **Serverless** | Databricks-managed compute for both the pipeline and the SQL warehouse. |
| **Spine** | Generated calendar of every day in a range (`explode(sequence(...))`). |
| **Streaming table** | Incrementally-refreshed SDP table (bronze, CDC targets). |
| **Surrogate key (SK)** | Hash-based dimension key (`xxhash64`), stable across rebuilds. |
| **Unknown member (-1)** | Synthetic dim row absorbing unmatched fact keys. |
| **Watermark** | High-water timestamp for incremental batch loads; `control.watermark_log` reserves the pattern. |

---

# Part 19 — Quick Reference Card

## Paths

* Landing volume: `/Volumes/voltgrid_dev/raw/landing/{voltgrid|public|phase2}/<entity>/ingest_date=YYYY-MM-DD/`
* Pipeline files: `pipelines/01…06_*.py` + `bronze_config.py` (all six are libraries of ONE pipeline)
* Gold SQL: `gold/00_setup_uc.sql`, `01_dimensions.sql`, `02_facts_and_marts.sql` (job tasks 1, 4, 5)
* Python tasks: `ingestion/public_apis.py` (task 2), `quality/reconcile.py` (task 6)

## Key identifiers

* Pipeline: `[dev] VoltGrid Medallion SDP` (id `d6cd3e8b-cfd4-406a-ab6a-ad1564bfa298`)
* Job: `[dev] VoltGrid Medallion ETL` — daily 01:00 UTC (PAUSED in dev)
* Catalogs: `voltgrid_dev` / `voltgrid_prod` • Warehouse: `96cc82bafddfcfe4`
* Config keys: `voltgrid.catalog`, `voltgrid.pii_salt`

## The 12 bronze entities

`sessions payments customers stations vehicles tariffs partners` (voltgrid) • `fx holidays weather` (public APIs) • `ocpp_events` (JSONL) + `station_audit_logs` (XML) (phase 2)

## Table inventory (counts verified 2026-12-14)

| Schema | Tables |
| --- | --- |
| bronze | 12 streaming + event log |
| silver | SCD1: sessions 3,605 / payments 3,701 / vehicles / tariffs / ocpp_events 300 / station_audit_logs; SCD2: customers 54 (51 current), stations 12 (10 current), partners (PRT-04 closed); MVs: fx, fx_daily, holidays 50, weather_hourly 7,200, payments_enriched 3,701, sessions_enriched 3,605 |
| quarantine | *_corrupt (sessions, payments, customers, ocpp_events, station_audit_logs) + *_dq (sessions 44, payments 18, customers 0, ocpp_events, station_audit_logs) |
| gold | dim_date 92, dim_customer 55, dim_station 13, dim_vehicle 52, dim_partner 5, dim_tariff 7; fact_charging_sessions 3,605; fact_payments 3,701; mart_daily_station_kpis 309; mart_charger_reliability 10 |
| control | watermark_log (schema-ready), run_audit 25+ rows |

## Commands you'll actually use

```
databricks bundle deploy -t dev                              # deploy pipeline + job
# Job UI → Run Now  |  Pipeline UI → Start / dry run / full refresh (sparingly!)
SELECT * FROM voltgrid_dev.control.run_audit ORDER BY finished_at DESC;   # every gate verdict
SELECT rejection_reason, COUNT(*) FROM voltgrid_dev.quarantine.sessions_dq GROUP BY 1;  # why rows were rejected
pytest tests/                                                # 14 offline unit tests
```

## The five reconcile rules (the project's conscience)

1. Sessions parity: silver = enriched = gold, zero null station/tariff joins, |max variance| ≤ $0.01
2. Payments parity: silver = enriched = gold
3. Revenue parity: fact SUM(cost_aud) = mart SUM(total_billed_aud) within $0.01
4. Star integrity: unknown-customer = guest count, no unknown partners, no duplicate current dims
5. FX continuity (0 null rates) + partner closure (PRT-04 closed = 1)

---

*Document ends. Generated 2026-12-14 from a full read of every project source file. If the code changes, update the affected Part — the structure mirrors the codebase 1:1.*









