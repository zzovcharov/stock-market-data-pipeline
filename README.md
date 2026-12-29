# Stock Market Data Pipeline

A pipeline that streams live stock quotes from Alpaca, adds hourly bars from yfinance with automatic gap backfill, and loads everything into DuckDB. dbt cleans, tests and models the data, Airflow runs it nightly, FastAPI serves the results, and Docker Compose runs the whole stack.

> **Status:** ingestion, backfill, warehouse, dbt models and tests, Airflow orchestration, API and Docker Compose packaging are done for six configurable tickers. The full stack has been run on a Raspberry Pi 5 (see [Deployment](#deployment-on-a-raspberry-pi)). An ArcticDB versioning experiment is included as a side study. A GitHub Actions workflow is defined (see [Limitations](#limitations)).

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

Python, DuckDB, dbt (dbt-duckdb), Apache Airflow 3 (CeleryExecutor), FastAPI and uvicorn, Docker Compose, pytest, GitHub Actions. Side experiment: ArcticDB.

---

## Data quality

| Check | Where | What it catches |
|---|---|---|
| Not-null tests | dbt | Missing symbols, timestamps, prices |
| Accepted symbols | dbt `accepted_values` on quotes | A symbol outside the configured list, for example a test row leaking into real data |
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

**3. Choose tickers.** Add one line to **both** `.env` files (it is not a secret):

```
SYMBOLS=AAPL,MSFT,GOOG,AMZN,NVDA,JPM
```

The free Alpaca feed allows about 10 symbols. If the line is missing, the default is `AAPL,MSFT`.

**4. Start everything:**

```bash
cd Airflow
docker compose up -d
```

| Service | Address |
|---|---|
| Airflow UI | http://localhost:8080 (local development login: `airflow` / `airflow`) |
| API docs (Swagger) | http://localhost:8000/docs |

To add a ticker later: edit `SYMBOLS` in both `.env` files, add it to the `accepted_values` list in `market_dbt/models/staging/schema.yml`, then run `docker compose up -d --force-recreate ingest airflow-worker`. Bars for a new ticker appear after the next backfill. Quotes appear once the US market is open.

The `ingest` container only receives quotes while the US market is open (about 16:30 to 23:00 Sofia time on weekdays). On a fresh clone, let it collect some data before the first DAG run, otherwise `load_quotes` has no files to read.

### API endpoints

| Endpoint | Returns |
|---|---|
| `GET /health` | `{"status": "ok"}` |
| `GET /symbols` | Symbols present in the quotes and bars marts |
| `GET /bars/{symbol}?limit=5` | Latest daily bars: high, low, volume |
| `GET /quotes/{symbol}/hourly?limit=24` | Hourly average spread, mid price and quote count |

All endpoints are read-only (`GET`). The pipeline is the only writer, and the API opens DuckDB in read-only mode.

### Tests

```bash
pip install -r requirements.txt pytest httpx
pytest
```

Two pytest tests: an API health check, and a test that `on_quote` writes the right record. The second one writes into a temporary folder, never into real data (see below).

dbt tests (9): `cd market_dbt && dbt test` (use `--profiles-dir ~/.dbt` locally. The `profiles.yml` in the folder points at the container path).

Scripts run as modules from the project root, for example `python -m src.backfill`, so that `from src...` imports resolve.

---

## Deployment on a Raspberry Pi

The whole stack was deployed to a Raspberry Pi 5 (Ubuntu Server 64-bit, ARM) to show it runs on an always-on, low-power host.

1. Install Docker: `sudo apt install -y docker.io docker-compose-v2`, then add the user to the `docker` group.
2. Clone the repo and copy the two `.env` files over with `scp` (they are gitignored).
3. Stop the ingest container on the laptop first. The free Alpaca tier allows one stream connection.
4. `cd Airflow && docker compose up -d --build`. The custom `market-airflow` image is not published to a registry, so it is built on the Pi.

Result: all containers healthy, quotes streaming, the `market_pipeline` DAG finished with all five tasks green, and the API served data. The multi-architecture official images worked on ARM without changes.

Notes: it ran from an SD card. Moving to NVMe storage, which suits constant writes better, is not done. The setup is for a home network only. Keep the default credentials and open ports off the public internet and use a VPN for remote access.

---

## Side experiment: ArcticDB

`src/arctic_demo.py` loads the AAPL hourly bars from DuckDB into a local ArcticDB library (LMDB, no server), writes a deliberately corrected copy (close price +1%) under the same name, and reads both versions back. Result: 140 rows round-trip, two versions stored, and version 0 still returns the original value (356.13 against 359.69 in the latest). This shows how a versioned store handles restated data, which is the point-in-time problem in financial time series. DuckDB remains the main store. ArcticDB is not part of the pipeline and is not in the requirements files (`pip install arcticdb` to try it).

---

## Design decisions and trade-offs

- **Append-only raw layer.** Raw data is never edited, so every downstream table can be rebuilt from it. The cost is disk space, which is small at this volume.
- **ELT with dbt.** Data lands first, and transformations happen in the warehouse as versioned, testable SQL.
- **DuckDB instead of a server database.** It is fast, free and needs no service. The trade-off is a single writer, so the API opens the file read-only.
- **Batch DAG plus an always-on ingest container.** An endless stream does not fit a scheduled task.
- **Airflow with BashOperator.** It is simple and explicit. A later step could use Cosmos to show each dbt model as its own task.
- **Idempotent loads.** `CREATE OR REPLACE TABLE ... SELECT DISTINCT` means re-running any load is safe.
- **Explicit types in staging.** Timestamps are cast in the dbt staging layer instead of trusting schema inference (see below).
- **One shared ticker list.** `SYMBOLS` in `src/config.py` drives ingest, backfill and loading. The cost: it still lives in three places (two `.env` files and the dbt test). A dbt variable could unify them.
- **Per-ticker failure isolation.** Backfill tries every ticker, collects failures and then fails the task at the end, so one bad ticker does not block the others and Airflow never shows green over a hidden error.
- **Manual deployment.** `docker compose up -d` on the target machine. There is no automated delivery step, since it would need a reachable server and secrets management.

---

## Things that broke (and what they taught me)

**1. Mixed timestamp formats turned a column into text.**
After switching the quote loader to a wildcard (`quotes_*.jsonl`), `dbt run` failed with a type error. An old test file used `2026-12-06T07:00:00` and the real Alpaca files used `2026-12-16 15:18:47+00:00`. With two formats DuckDB stopped inferring a timestamp and stored text. Fix: moved the test file out of the load pattern and added an explicit `CAST(... AS TIMESTAMPTZ)` in staging. Lesson: declare types, do not rely on inference.

**2. The pipeline was green while the data was 13 days old.**
The nightly DAG succeeded every night, but the API's newest daily bar was 15 December. Backfill only repaired holes between existing bars and never fetched anything newer. Fix: fetch from the newest stored timestamp up to now, and add a freshness check on `bars`. Lesson: green tasks do not mean fresh data. Monitor the data, not just the jobs.

**3. A test polluted production data.**
A leftover test file called `on_quote` at import time, so every `pytest` run appended a fake `TEST` row to the real daily quotes file. It surfaced in the API's `/symbols` endpoint. Fix: the test now uses `tmp_path` and `monkeypatch`, the bad line was removed and the warehouse reloaded, and an `accepted_values` test on symbols now catches strays. Lesson: tests must never touch production paths.

**4. It worked on Windows and failed on Linux because of letter case.**
The folder is `DAGs` in git, but the compose file mounted `dags`. Windows treats these as the same folder, Linux does not, so on the Pi Airflow scanned an empty folder and showed only example DAGs. Fix: use the exact case in the mount. Lesson: develop on one OS, test on the one you deploy to.

---

## Limitations

- **Free Alpaca feed is IEX only.** It covers a fraction of total market volume, so spreads and quote counts are not representative of the full market.
- **Runs on one machine at a time.** If that machine sleeps or is off, ingest stops and the schedule is skipped, which leaves gaps in the quotes. Quote gaps are not repaired, only bar gaps are. The Pi deployment addresses uptime, but it is a single node without monitoring or alerts.
- **Free tier allows one stream connection.** Do not run the ingest script locally while the container is running.
- **Ticker list is configuration but duplicated** in two `.env` files and the dbt `accepted_values` test.
- **Full reload each night.** Loads rebuild the tables from all raw files. This is fine for weeks of data, and later it needs incremental loading or Parquet archiving.
- **Local-development security.** Default Airflow credentials and an API without authentication. Do not expose these ports publicly.
- **Continuous integration is not green yet.** A GitHub Actions workflow (`.github/workflows/ci.yml`) is defined and runs `pytest`, but the repository owner's account currently has a billing block that stops jobs from starting. Tests pass locally.
- **Test coverage is small.** Two pytest tests and nine dbt tests. `src/ingest.py` runs its stream setup at import time, which should move behind a function, and which CI will need to work around.

---

## Roadmap

- Resolve the GitHub account issue so CI runs, then add linting
- Move the Raspberry Pi system from the SD card to NVMe storage
- Move the stream setup in `ingest.py` behind a function, and share the ticker list through one dbt variable
- Add a quote-silence check during market hours
- Archive old raw files as Parquet
- Small anomaly flag on hourly spreads

---

## Repository layout

```
.
├── src/                 # config, ingest, backfill, gap detection, loaders, FastAPI app, ArcticDB demo
├── market_dbt/          # dbt project: staging, marts, tests, freshness, docs
├── Airflow/             # docker-compose.yaml, Dockerfile, requirements.txt, DAGs
├── tests/               # pytest tests
├── docs/                # lineage graph
├── data/                # raw files and warehouse (gitignored)
├── pytest.ini
└── .github/workflows/   # CI definition
```
