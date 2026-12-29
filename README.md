# Stock Market Data Pipeline

A pipeline that streams live stock quotes from Alpaca, adds hourly bars from yfinance with automatic gap backfill, and loads everything into DuckDB. dbt cleans, tests and models the data, Airflow runs it nightly, FastAPI serves the results, and Docker Compose runs the whole stack.

> **Status:** ingestion, backfill, warehouse, dbt models and tests, Airflow orchestration, API and Docker Compose packaging are done. A GitHub Actions workflow is defined (see [Limitations](#limitations)). Raspberry Pi deployment and an ArcticDB experiment are next.

This is a portfolio project. It is built to show the full data engineering loop: collect, store, transform, test, schedule, serve and package.

---

## Architecture

```mermaid
flowchart LR
    A[Alpaca live stream<br/>IEX quotes] -->|callback, append| C[(Raw JSONL files<br/>append-only)]
    B[yfinance<br/>hourly bars] -->|backfill + gap repair| C
    C -->|load scripts| D[(DuckDB warehouse)]
    D --> E[dbt<br/>staging, marts, tests]
    E --> D
    D -->|read-only| F[FastAPI]
    G[Airflow<br/>nightly DAG] -.orchestrates.-> B
    G -.orchestrates.-> D
    G -.orchestrates.-> E
```

**Two kinds of process, on purpose:**

| Process | How it runs | Why |
|---|---|---|
| `ingest` (Alpaca stream) | Always-on container, restarts itself | A stream never finishes, so it does not fit a scheduled task |
| `market_pipeline` (Airflow DAG) | Nightly batch, 22:00 UTC on weekdays | Runs after the US market closes, when the day's files have stopped growing |

### Nightly DAG

```
backfill_bars >> load_bars >> load_quotes >> dbt_run >> dbt_test
```

Each step only starts if the previous one succeeded. Tasks retry twice, five minutes apart.

### Data layers

| Layer | What it holds |
|---|---|
| Raw | `data/raw/*.jsonl`. Never edited. A faithful record of what arrived. |
| Warehouse | DuckDB tables `quotes` and `bars`, rebuilt from raw on every load (idempotent, exact duplicates removed) |
| Staging | dbt views `stg_quotes`, `stg_bars`. Types are cleaned here, for example the explicit timestamp cast. |
| Marts | `quotes_enriched` (spread, mid price), `hourly_quotes`, `daily_bars` |
| Serving | FastAPI reads the marts in read-only mode |

![dbt lineage graph](docs/lineage.png)

---

## Tech stack

Python, DuckDB, dbt (dbt-duckdb), Apache Airflow 3 (CeleryExecutor), FastAPI and uvicorn, Docker Compose, pytest, GitHub Actions.

---

## Data quality

| Check | Where | What it catches |
|---|---|---|
| Not-null tests | dbt | Missing symbols, timestamps, prices |
| No negative spread | dbt custom test | Bid price above ask price |
| Source freshness | dbt (warn after 3 days, error after 4) | Stale `bars` or `quotes`. Thresholds allow for weekends. |
| Gap detection | `src/gaps.py` | Holes in the hourly bars |
| Backfill | `src/backfill.py` | Fills those holes and fetches everything after the newest stored bar |
| Exact-duplicate removal | load scripts | Duplicate lines after retries or re-runs |

---

## Run it

**Requirements:** Docker Desktop (with WSL 2 on Windows) and free [Alpaca paper trading](https://alpaca.markets) API keys. About 4 GB of memory for Docker.

```bash
git clone https://github.com/zzovcharov/stock-market-data-pipeline.git
cd stock-market-data-pipeline
```

**1. Alpaca keys.** Copy `.env.example` to `.env` in the project root and fill in your paper keys. This file is gitignored. Never commit it.

**2. Airflow settings.** Create `Airflow/.env` (also gitignored) with:

```
AIRFLOW_UID=50000
FERNET_KEY=<generate one, see below>
```

Generate the key locally:

```bash
python -c "import base64, os; print(base64.urlsafe_b64encode(os.urandom(32)).decode())"
```

**3. Start everything:**

```bash
cd Airflow
docker compose up -d
```

| Service | Address |
|---|---|
| Airflow UI | http://localhost:8080 (local development login: `airflow` / `airflow`) |
| API docs (Swagger) | http://localhost:8000/docs |

The `ingest` container only receives quotes while the US market is open (about 16:30 to 23:00 Sofia time on weekdays). On a fresh clone, let it collect some data before the first DAG run, otherwise `load_quotes` has no files to read.

### API endpoints

| Endpoint | Returns |
|---|---|
| `GET /health` | `{"status": "ok"}` |
| `GET /bars/{symbol}?limit=5` | Latest daily bars: high, low, volume |
| `GET /quotes/{symbol}/hourly?limit=24` | Hourly average spread, mid price and quote count |

All endpoints are read-only (`GET`). The pipeline is the only writer, and the API opens DuckDB in read-only mode.

### Tests

```bash
pip install -r requirements.txt pytest httpx
pytest
```

dbt tests: `cd market_dbt && dbt test` (use `--profiles-dir ~/.dbt` locally. The `profiles.yml` in the folder points at the container path).

---

## Design decisions and trade-offs

- **Append-only raw layer.** Raw data is never edited, so every downstream table can be rebuilt from it. The cost is disk space, which is small at this volume.
- **ELT with dbt.** Data lands first, and transformations happen in the warehouse as versioned, testable SQL.
- **DuckDB instead of a server database.** It is fast, free and needs no service. The trade-off is a single writer, so the API opens the file read-only.
- **Batch DAG plus an always-on ingest container.** An endless stream does not fit a scheduled task.
- **Airflow with BashOperator.** It is simple and explicit. A later step could use Cosmos to show each dbt model as its own task.
- **Idempotent loads.** `CREATE OR REPLACE TABLE ... SELECT DISTINCT` means re-running any load is safe.
- **Explicit types in staging.** Timestamps are cast in the dbt staging layer instead of trusting schema inference (see below).
- **Manual deployment.** `docker compose up -d` on the target machine. There is no automated delivery step, since it would need a reachable server and secrets management.

---

## Things that broke (and what they taught me)

**1. Mixed timestamp formats turned a column into text.**
After switching the quote loader to a wildcard (`quotes_*.jsonl`), `dbt run` failed with a type error. An old test file used `2026-12-06T07:00:00` and the real Alpaca files used `2026-12-16 15:18:47+00:00`. With two formats DuckDB stopped inferring a timestamp and stored text. Fix: moved the test file out of the load pattern and added an explicit `CAST(... AS TIMESTAMPTZ)` in staging. Lesson: declare types, do not rely on inference.

**2. The pipeline was green while the data was 13 days old.**
The nightly DAG succeeded every night, but the API's newest daily bar was 15 December. Backfill only repaired holes between existing bars and never fetched anything newer. Fix: fetch from the newest stored timestamp up to now, and add a freshness check on `bars`. Lesson: green tasks do not mean fresh data. Monitor the data, not just the jobs.

---

## Limitations

- **Free Alpaca feed is IEX only.** It covers a fraction of total market volume, so spreads and quote counts are not representative of the full market.
- **Runs on one machine.** If the laptop sleeps or is off, ingest stops and the schedule is skipped, which leaves gaps in the quotes. Quote gaps are not repaired, only bar gaps are.
- **Free tier allows one stream connection.** Do not run the ingest script locally while the container is running.
- **Tickers are fixed in code** (`AAPL`, `MSFT` for quotes, `AAPL` for bars). They should become configuration.
- **Full reload each night.** Loads rebuild the tables from all raw files. This is fine for weeks of data, and later it needs incremental loading or Parquet archiving.
- **Local-development security.** Default Airflow credentials and an API without authentication. Do not expose these ports publicly.
- **Continuous integration is not green yet.** A GitHub Actions workflow (`.github/workflows/ci.yml`) is defined and runs `pytest`, but the repository owner's account currently has a billing block that stops jobs from starting. Tests pass locally.
- **Test coverage is small.** One API health test so far. More API and data tests are planned.

---

## Roadmap

- Resolve the GitHub account issue so CI runs, then add linting
- Deploy on a Raspberry Pi (always-on host)
- Make tickers configurable and add a quote-silence check during market hours
- Archive old raw files as Parquet
- Small anomaly flag on hourly spreads
- ArcticDB comparison experiment for the time series

---

## Repository layout

```
.
├── src/                 # ingest, backfill, gap detection, loaders, FastAPI app
├── market_dbt/          # dbt project: staging, marts, tests, freshness, docs
├── Airflow/             # docker-compose.yaml, Dockerfile, requirements.txt, DAGs
├── tests/               # pytest tests
├── docs/                # lineage graph
├── data/                # raw files and warehouse (gitignored)
├── pytest.ini
└── .github/workflows/   # CI definition
```
