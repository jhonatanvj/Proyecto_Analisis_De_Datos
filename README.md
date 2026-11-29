# Volcanic Activity Monitoring System

**Team 6 · Data Analysis Programming 2026-II · Universidad Distrital Francisco José de Caldas**
Professor: Eng. Carlos Andrés Sierra, M.Sc.

| Student code | Name |
|---|---|
| 20231020006 | Juan Sebastián Rangel Pinto |
| 20231020055 | Jhonatan David Vergara Jiménez |
| 20231020064 | Julián Pulido |

## Hazard

Volcanic activity: unrest and eruptions of the volcanoes of the **United States** (Alaska, Hawaii, the Cascades, California, Yellowstone, the Northern Mariana Islands and American Samoa). The system integrates the **eruption history** and **static characteristics** of each volcano with the **official USGS alert level and aviation colour code** and **nearby seismicity**. It produces a **Volcano Activity Indicator** per volcano. The indicator is a monitoring and correlation aid, **not an eruption forecast**.

* **Geographic scope:** United States: the 165 Holocene volcanoes that GVP lists with `Country = 'United States'`, plus the volcanoes monitored by USGS that GVP keeps outside the Holocene list (e.g. Yellowstone). The USGS HANS alert levels exist only for US volcanoes, so a US scope is the one covered by all four sources.
* **Historical window:** earthquakes from 2010-01-01 to today. Eruption history covers the whole Holocene record; time-series analysis starts in 1960.
* **Current situation:** the current USGS alert level / aviation colour code of each volcano and the earthquakes (M ≥ 1.0) of the last 7 days within 30 km of it.

## Sources

| ID | Source | Role | Format | Licence / attribution |
|---|---|---|---|---|
| `gvp_volcanoes`, `gvp_eruptions` | Smithsonian GVP *Volcanoes of the World* (WFS) | historical | GeoJSON | Cite the database version and DOI (v5.4.0, 7 Aug 2026, doi:10.5479/si.GVP.VOTW5-2026.5.4) |
| `usgs_fdsn` | USGS FDSN Event Web Service (ComCat) | historical (one-off backfill DAG) | GeoJSON (CSV in Workshop 1) | Public domain, credit USGS |
| `usgs_hans` | USGS HANS public API (alert level + aviation colour code) | incremental (hourly) | JSON | Public domain, credit USGS Volcano Hazards Program |
| `usgs_hans_notices` | USGS HANS notice search: full text of every notice since 2010 (Workshop 3 text corpus) | historical backfill (`bronze_backfill_hans_notices`) + incremental from a watermark (hourly) | JSON | Public domain, credit USGS Volcano Hazards Program |
| `usgs_feed` | USGS real-time GeoJSON feed `all_week` | incremental (minutes) | GeoJSON | Public domain, credit USGS |
| `usgs_volcano_updates` | USGS Volcano Updates page (**web scraping**, BeautifulSoup) | incremental (hourly) | HTML → JSON records | Public domain, credit USGS Volcano Hazards Program |
| `gvp_weekly_rss` | Smithsonian / USGS Weekly Volcanic Activity Report | optional (weekly context) | RSS XML | Cite GVP Weekly Report |
| `gdacs_vo` | GDACS (VO) | optional, disabled | JSON | see `config/sources.yaml` |

None of these sources needs an API key. Full details (URLs, limits, watermarks, duplicate keys) are in [`config/sources.yaml`](config/sources.yaml) and [`workshop_1/ingestion_contract.md`](workshop_1/ingestion_contract.md).

## Pipeline status

| Layer | Status | Where |
|---|---|---|
| Bronze (raw JSON per source and run) | **running**: `bronze_ingestion` DAG, hourly | `datalake_bronze/<source>_YYYYMMDD_HHMMSS.json` |
| Historical earthquakes (FDSN, 2010 → today) | **ready**: `bronze_backfill_fdsn` DAG, run by hand once | `datalake_bronze/usgs_fdsn_*.json` → Silver `earthquakes_*` |
| Silver (clean Parquet per topic + quarantine) | **running**: `silver_processing` DAG, started by every Bronze run (Airflow Dataset), FileSensor checks for new files | `datalake_silver/<topic>_YYYYMMDD_HHMMSS.parquet` |
| Project database (PostgreSQL + PostGIS, canonical model) | **loaded** from Silver by the `load_to_database` task of the Silver DAG and by `ingest.py` ([details](docs/database_handoff.md)) | service `project-db`, `sql/`, `src/volcano_pipeline/storage/loader.py` |
| Gold (governance + analytical summaries, PySpark) | **running**: `gold_processing` DAG, weekly (or by hand) | `datalake_gold/governance_*.parquet`, `storytelling_*.parquet` |
| Dashboards (Plotly Dash) | **done**: governance `localhost:8050` and storytelling with the Volcano Activity Indicator `localhost:8051` read Gold (Workshop #4); monitoring `localhost:8052` reads the project database (final delivery) | `dashboard/` |

## Architecture

Medallion pipeline on Apache Airflow 2.10 (Docker Compose, LocalExecutor). The diagram source is [`workshop_2/architecture.mmd`](workshop_2/architecture.mmd), and the full description is in the Workshop 2 report ([`workshop_2/report.tex`](workshop_2/report.tex)). The Workshop 1 design diagram is [`docs/architecture.png`](docs/architecture.png).

```
sources (HANS, USGS feed, GVP WFS, USGS Volcano Updates page)
   -> bronze_ingestion DAG (@hourly: extract -> validate -> persist)  -> datalake_bronze/*.json
   -> silver_processing DAG (after each Bronze run: FileSensor -> pandas preprocessing -> database load)
                                                                     -> datalake_silver/*.parquet (+ quarantine/)
   -> gold_processing DAG (weekly, PySpark)                          -> datalake_gold/{governance,storytelling}_*.parquet
   -> Dash dashboards on Gold (pandas): governance :8050, storytelling :8051
project database (PostgreSQL + PostGIS) -> Dash monitoring dashboard :8052 (read-only SQL)
```

**Raw landing zone.** `datalake_bronze/` is the landing zone: one file per source and run, named `<source_id>_YYYYMMDD_HHMMSS.json`, never edited after it is written. Each file is a JSON envelope that keeps the response payload as received, with the URL, query parameters, HTTP status, retrieval time and the SHA-256 of the exact bytes received. This follows the Bronze format of Workshop 2 and differs from a byte-for-byte copy in two ways: JSON responses are stored parsed (same content, not the same whitespace), and the USGS Volcano Updates page is stored as the records scraped from it, not as HTML. The SHA-256 still proves what was received, and Silver and the database can be rebuilt from these files alone (`scripts/reprocess_silver_source.py`). Byte-for-byte copies were not kept because they would double the disk use (about 460 MB) without adding data that the pipeline reads.

## Quick start: from a clean state to the dashboards

The exact sequence used to check the final delivery from a fresh clone. Each step is explained in the next section.

```bash
git clone https://github.com/jhonatanvj/Proyecto_Analisis_De_Datos.git
cd Proyecto_Analisis_De_Datos
cp .env.example .env                       # set HTTP_USER_AGENT; Windows PowerShell: Copy-Item .env.example .env
docker compose up -d --build               # Airflow, PostGIS project database (schema applied by db-migrate), dashboards

python -m venv .venv
.venv\Scripts\activate                     # macOS/Linux: source .venv/bin/activate
pip install -r requirements.txt

python ingest.py --mode historical         # GVP catalogue + eruptions, FDSN earthquakes 2010 -> today, HANS notices
python ingest.py --mode incremental        # only what is new since the last watermark (run it as often as you like)
python ingest.py --mode status             # watermarks, last runs, row counts

docker compose exec airflow-scheduler airflow dags unpause gold_processing     # DAGs start paused in a new stack
docker compose exec airflow-scheduler airflow dags trigger gold_processing     # Gold summaries for the dashboards (~4 min)
```

Then open http://localhost:8052 (monitoring dashboard on the database: it shows the data as soon as `ingest.py` has loaded it), http://localhost:8050 (governance) and http://localhost:8051 (storytelling and the Volcano Activity Indicator); press *Refresh data* on the last two if they were open before Gold existed. Airflow (http://localhost:8080, user and password `airflow`) keeps the incremental sources up to date every hour once the DAGs are unpaused.

* The full historical load downloads about 365,000 FDSN events (350 MB) and takes tens of minutes; `--start 2021-01-01` loads five years in a fraction of the time.
* Running `historical` or `incremental` twice in a row creates no duplicate rows and leaves the counts unchanged: the loader skips Silver files it has already loaded and rewrites a row only when its content hash changed.
* `python -m pytest -q` runs the tests on recorded fixtures (no network).

## Getting started on your own machine

Everything below was tested on Windows 11 with Docker Desktop. It works the same on macOS and Linux; the differences are noted.

### 1. Prerequisites

| Tool | Version | Used for |
|---|---|---|
| Git | any | clone the repository |
| Docker Desktop (or Docker Engine + Compose v2) | Compose 2.24+ | the Airflow stack. Give Docker **at least 4 GB of RAM** (Settings → Resources) |
| Python | 3.11 | tests, notebooks and the local runner (not needed just to run the DAGs) |

**Windows:** keep the repository in a short folder (at most about 95 characters, e.g. `C:\devolcano`), or enable long paths once in an administrator PowerShell: `New-ItemProperty -Path "HKLM:\SYSTEM\CurrentControlSet\Control\FileSystem" -Name LongPathsEnabled -Value 1 -PropertyType DWORD -Force`. Some JupyterLab files have very long names, and without this `pip install -r requirements.txt` stops with `OSError: [Errno 2] No such file or directory ... Windows Long Path support`.

### 2. Clone and configure

```bash
git clone https://github.com/jhonatanvj/Proyecto_Analisis_De_Datos.git
cd Proyecto_Analisis_De_Datos
cp .env.example .env                 # Windows PowerShell: Copy-Item .env.example .env
```

Edit `.env`:
* `HTTP_USER_AGENT`: put a team e-mail. USGS and GVP ask clients to identify themselves.
* **Linux only:** set `AIRFLOW_UID` to your user id (`id -u`), otherwise Airflow cannot write to `airflow/logs/` and the `datalake_*` folders. Leave `50000` on Windows and macOS.
* `.env` is git-ignored; never commit it.

Do not clone into a OneDrive, Dropbox or iCloud folder if you can avoid it: syncing can lock files that Docker is writing.

### 3. Start Airflow

```bash
docker compose up -d --build         # first build: 3-5 min (downloads the Airflow image)
docker compose ps                    # wait until webserver and scheduler are "healthy" (1-2 min)
```

Open http://localhost:8080 and log in with user `airflow`, password `airflow`. To use other credentials, set `_AIRFLOW_WWW_USER_USERNAME` / `_AIRFLOW_WWW_USER_PASSWORD` in `.env` before the first start.

### 4. Run the DAGs

In the UI, switch on (unpause) **`bronze_ingestion`** and **`silver_processing`**. Bronze runs every hour at minute 0. Silver has no clock schedule: the last task of every Bronze run (`bronze_done`) updates the Airflow Dataset `file:///opt/airflow/datalake_bronze` (`BRONZE_FILES` in `airflow/dags/lake_datasets.py`), and that starts Silver within seconds, also when Bronze or a backfill is triggered by hand. To run the chain right away, trigger `bronze_ingestion` with the ▶ button, or from a terminal:

```bash
docker compose exec airflow-scheduler airflow dags trigger bronze_ingestion   # Silver follows on its own
```

Use `trigger`, not `airflow dags test`, while the scheduler is running: `dags test` writes a run to the metadata database that the scheduler also picks up, so the same tasks run twice at once (seen on 2026-11-29: the Gold Spark task was killed and then ran out of memory). `dags test` is only for debugging with the scheduler stopped.

Results appear on your machine:

| Folder | Content |
|---|---|
| `datalake_bronze/` | `<source>_YYYYMMDD_HHMMSS.json`: raw payload of each source and run (a source whose content did not change writes no new file) |
| `datalake_silver/` | `<topic>_YYYYMMDD_HHMMSS.parquet`: clean data per topic (`earthquakes`, `alert_notices`, `volcanoes`, `eruptions`, `volcano_updates`) |
| `datalake_silver/quarantine/` | `rejected_YYYYMMDD_HHMMSS.parquet`: rejected records with the reason |
| `datalake_silver/_state/` | processed-file manifest and dedup index (do not edit by hand) |

The first Bronze run downloads about 14 MB; after that, the GVP catalogue is fetched only once a month. The feed and HANS responses are small.

**Historical earthquakes (once).** The hourly DAGs only bring the last 7 days of earthquakes. To load the history since 2010, run **`bronze_backfill_fdsn`** by hand: in the UI, click ▶ → *Trigger DAG w/ config*. Leave the defaults (all US volcanoes, 2010-01-01 → today) or set `vnums` (e.g. `[332010]` for Kilauea) and `start`/`end`. Run `bronze_ingestion` at least once first, because the backfill needs the volcano positions.
* For each volcano it asks USGS how many events there are. Busy volcanoes such as Kilauea are split into date ranges under the 20,000-events-per-request limit.
* Each range is downloaded as `usgs_fdsn_*.json`, at most 4 requests at the same time.
* The next `silver_processing` run turns the files into `earthquakes_*.parquet`.
* The full load is about 365,000 events and 350 MB of Bronze JSON, and takes tens of minutes. Try one volcano first.

### 5. Python environment (tests, notebooks, local runner)

```bash
python -m venv .venv
.venv\Scripts\activate                # macOS/Linux: source .venv/bin/activate
pip install -r requirements.txt
python -m pytest -q                  # ~220 tests, no network; Spark tests skip without Java 8/11/17, database tests without VOLCANO_TEST_DSN
jupyter notebook notebooks/02_silver_exploration.ipynb
```

To run the pipeline once **without Docker** (same code as the DAGs; useful to debug a source):

```bash
python scripts/run_pipeline_local.py                           # Bronze (all sources) + Silver
python scripts/run_pipeline_local.py --only bronze --sources usgs_hans
python scripts/run_pipeline_local.py --root ../lake_test       # write to another folder
python scripts/run_pipeline_local.py --fdsn-backfill --vnums 332010 --start 2024-01-01   # FDSN history, then Silver
```

By default it writes to the same `datalake_*` folders as Docker. Do not run it while the DAGs are running, or pass `--root`.

### 6. Stop, restart, reset

```bash
docker compose stop                  # pause everything (keeps data and Airflow history)
docker compose up -d                 # start again
docker compose down                  # remove containers (data in datalake_* stays)
docker compose down -v               # also delete the Airflow metadata DB (run history, users)
```

To reprocess Silver from the Bronze files, pause the DAGs and delete everything in `datalake_silver/` except `.gitkeep`. The next Silver run rebuilds it.

### 7. Project database (PostgreSQL + PostGIS)

`docker compose up -d` also starts the `project-db` service and then `db-migrate`, which applies every `sql/*.sql` that is new or changed (`001` base schema, `002` Silver quality flags, lineage, `volcano_update` and the `silver_quality_indicators` view, `003` list of loaded Silver files, `004` Workshop 3 sources, `005` table `volcano_notice` with the HANS notice texts, `006` documents why `activity_report` is empty, `007` makes `volcano_earthquake` a true many-to-many link) and records it in `schema_migration`. SQL files must be idempotent; details in [`docs/database_handoff.md`](docs/database_handoff.md).

The last task of the `silver_processing` DAG (`load_to_database`) loads every new Silver file into the database: one transaction per file with the upserts, the `ingestion_run` row and the watermark in `ingestion_state`. To load what is already on disk without Airflow (for example the first time):

```bash
python ingest.py --mode historical --skip-fetch      # Silver files not in the database yet
python ingest.py --mode status                       # watermarks, last runs, row counts
```

```bash
docker compose up -d project-db                                   # only the database
docker compose exec project-db psql -U volcano -d volcano -c "\dt"
```

Every table, column, unit and source mapping is described in the data dictionary: [`docs/data_dictionary.md`](docs/data_dictionary.md) (ER diagram: [`docs/er_diagram.mmd`](docs/er_diagram.mmd)).

The database tests run only against a disposable database whose name ends in `_test`:

```bash
docker compose exec project-db createdb -U volcano volcano_test
docker compose run --rm --no-deps -e PGDATABASE=volcano_test db-migrate
VOLCANO_TEST_DSN=postgresql://volcano:<password>@localhost:5433/volcano_test python -m pytest tests/test_db_loader.py
```

Connect from pgAdmin, DBeaver or any SQL client: host `localhost`, port `POSTGRES_PORT` (5432, or 5433 if a local PostgreSQL already uses 5432), database `volcano`, user `volcano`, password `POSTGRES_PASSWORD` from `.env`. Step by step, how to apply schema changes and next steps: [`docs/database_handoff.md`](docs/database_handoff.md).

### 8. Gold layer (PySpark, Workshop 3)

The `gold_processing` DAG runs every Monday at 03:00 UTC (or *Trigger DAG* in the UI). It reads each Silver topic folder with `spark.read.parquet("datalake_silver/<topic>/")` in local mode and writes `datalake_gold/governance_YYYYMMDD_HHMMSS.parquet` and `datalake_gold/storytelling_YYYYMMDD_HHMMSS.parquet`. Both use one long format (`section, metric, dimension, period, value, unit, generated_utc`, see `src/volcano_pipeline/gold/contract.py`); to add a KPI or an aggregation, add a function to `gold/governance.py` or `gold/storytelling.py` (step by step: [`workshop_3/handoff_parts_2_3.md`](workshop_3/handoff_parts_2_3.md)). Work split: [`workshop_3/plan.md`](workshop_3/plan.md); Part 1 report notes: [`workshop_3/pipeline_improvements.md`](workshop_3/pipeline_improvements.md).

* Spark runs inside the Airflow image (Java 17 + PySpark 3.5.4). Give Docker Desktop about **6 GB of memory**; the Spark driver uses `SPARK_DRIVER_MEMORY` (1g by default).
* Since Workshop 3 each Silver topic has its own folder (`datalake_silver/earthquakes/`...). A clone with Workshop 2 data moves its files once with `python scripts/migrate_silver_layout.py` (DAGs paused).
* Spark tests need Java 8/11/17. On the host they are skipped when Java does not fit; run everything inside the image:

* **After every `git pull` that touches `airflow/Dockerfile` or a requirements file, run `docker compose up -d --build`.** Restarting Docker Desktop brings the old containers back with the old image (seen on 2026-11-19: `load_to_database` failed with `No module named 'psycopg'`).
* New SQL files (`sql/00N_*.sql`) are applied by the `db-migrate` service on the next `docker compose up -d`; nothing to run by hand.

```bash
docker compose up -d --build                                      # after pulling (new Java/PySpark layers)
docker compose exec airflow-scheduler airflow dags trigger gold_processing    # one full Gold run (~4 min; the DAG must be unpaused)
docker compose run --rm airflow-scheduler python -m pytest -q               # all tests, Spark included
```

### 9. Dashboards (Plotly Dash, Workshop 4 and final delivery)

Three Dash apps start with the rest of the stack (`docker compose up -d --build`). The two Workshop 4 apps read the latest Gold Parquet files with pandas, as that workshop asked; until the Gold DAG has run once they show "no Gold data yet". The course project asks for a monitoring dashboard that reads only the database or its views, so the monitoring app is the same project on PostgreSQL: a read-only connection to `project-db`, no Parquet file.

| App | Audience | URL | Start without Docker |
|---|---|---|---|
| Governance | data team: quality KPIs of the pipeline | http://localhost:8050 | `python -m dashboard.governance_app` |
| Storytelling | emergency-management analyst: which volcanoes show unusual activity, with the Volcano Activity Indicator (map, ranking by region, history per volcano) | http://localhost:8051 | `python -m dashboard.storytelling_app` |
| Monitoring (database) | emergency-management analyst and data team: current situation, map of recent earthquakes and alert levels, weekly activity per region, Volcano Activity Indicator, historical versus current per volcano, newest records, data health (last run, watermark age, rejected records) | http://localhost:8052 | `python -m dashboard.monitoring_app` (needs `src` on `PYTHONPATH`) |

The monitoring app computes the indicator with the same rules as Gold (`gold/vai_rules.py` and the eruptive component of `gold/indicator.py`) on the database tables; on the same day both give the same score for every volcano. The database also scores the four volcanoes that only HANS lists (for example Yellowstone), which Gold leaves out because it starts from the GVP catalogue.

All three read their data again with the *Refresh data* button or on their own every 5 minutes. To start only the dashboards: `docker compose up -d --build governance-dashboard storytelling-dashboard monitoring-dashboard`. Structure and how to add a chart: [`dashboard/README.md`](dashboard/README.md); work split: [`workshop_4/plan.md`](workshop_4/plan.md). The indicator's rules, parameters, validation and limitations: [`workshop_4/vai_indicator.md`](workshop_4/vai_indicator.md) and `notebooks/05_vai_validation.ipynb`; Silver/Gold changes made for it: [`workshop_4/integration_adjustments.md`](workshop_4/integration_adjustments.md).

The Volcano Activity Indicator is a monitoring aid that compares each volcano with its own past; it is not an eruption forecast.

### Troubleshooting

| Symptom | Fix |
|---|---|
| `port is already allocated` on 8080, 5432, 8050, 8051 or 8052 | Another program uses the port. Stop it, or set `POSTGRES_PORT`, `GOVERNANCE_PORT`, `STORYTELLING_PORT` or `MONITORING_PORT` in `.env` (8080: change the left side of `ports:` in `docker-compose.yml`) |
| Webserver keeps restarting, or the UI is very slow | Give Docker more memory (4 GB+) |
| A DAG shows "Broken DAG" | `docker compose exec airflow-scheduler airflow dags list-import-errors` |
| Task logs | UI → DAG → Grid → task → Logs, or the `airflow/logs/` folder |
| `Permission denied` writing `datalake_*` (Linux) | Set `AIRFLOW_UID=$(id -u)` in `.env`, then `docker compose down && docker compose up -d` |
| `pytest` fails on `airflow/logs/...` | Run it from the repo root, where `pytest.ini` limits collection to `tests/` |
| Silver run is "skipped" | Normal: the Bronze run that started it wrote no new file (the sources did not change); the sensor gives up after 5 min |
| Silver does not start after Bronze | Check that `silver_processing` is unpaused; the Bronze run must reach `bronze_done` (UI → Datasets shows the last update of `file:///opt/airflow/datalake_bronze`) |
| `pip install` fails with `Windows Long Path support` | Move the repository to a shorter folder or enable long paths (see Prerequisites), then run `pip install -r requirements.txt` again |
| Dashboard shows "no Gold data yet" | Trigger `gold_processing` in Airflow, then press *Refresh data* |
| Apple Silicon: PostGIS image warning | `postgis/postgis` has no ARM image; it runs under emulation, which is fine for development |

## Repository structure

```
├── ingest.py                  # CLI: --mode historical | incremental | status
├── config/sources.yaml        # one entry per source (URL, format, schedule, watermark, licence)
├── src/volcano_pipeline/
│   ├── config.py              # loads YAML + .env
│   ├── sources/               # HTTP clients + volcano_updates scraper
│   ├── bronze/                # extraction, payload validation, JSON envelope writer
│   ├── silver/                # schemas, cleaning per topic, text, outliers, dedup state, runner
│   ├── normalization/         # canonical mapping, geo helpers
│   ├── gold/                  # PySpark Silver -> Gold: governance KPIs, storytelling, Volcano Activity Indicator
│   └── storage/               # raw landing zone, database connection, Silver -> PostgreSQL loader, event groups
├── airflow/                   # Dockerfile, requirements, dags/ (bronze_ingestion, silver_processing, gold_processing,
│                              #   bronze_backfill_fdsn, bronze_backfill_hans_notices)
├── docker-compose.yml         # Airflow stack, PostGIS project database, the three dashboards
├── datalake_bronze/ datalake_silver/ datalake_gold/   # data lake layers (git-ignored)
├── data/raw/                  # Workshop 1 raw downloads (git-ignored); the pipeline lands raw data in datalake_bronze/
├── sql/                       # DDL 001-007, applied by the db-migrate service (scripts/db_migrate.sh)
├── dashboard/                 # Dash apps: governance_app.py (:8050) and storytelling_app.py (:8051) on Gold,
│                              #   monitoring_app.py (:8052) on the database, common/
├── tests/ and tests/fixtures/ # pytest + recorded responses
├── notebooks/                 # 01 sources, 02 Silver, 03 data quality, 04 Gold preview, 05 VAI validation,
│                              #   06 governance figures, 07 storytelling figures (Seaborn)
├── scripts/                   # fetch_samples.py (W1), run_pipeline_local.py, collect_w2_samples.py (W2), db_migrate.sh,
│                              #   reprocess_silver_source.py, migrate_silver_layout.py, preview_gold.py
├── docs/                      # data dictionary, ER diagram, architecture, W1 report, database_handoff.md
├── workshop_1/                # mapping, ingestion contract, samples, source status log
├── workshop_2/                # design, preprocessing spec, report, architecture, samples
├── workshop_3/                # Gold plan, governance KPIs, pipeline improvements, report
└── workshop_4/                # dashboards plan, Volcano Activity Indicator, integration adjustments, report
```

## Workshop #1 scripts (local Python)

```bash
python -m venv .venv && source .venv/bin/activate      # Windows: .venv\Scripts\activate
pip install -r requirements.txt
cp .env.example .env                                     # set HTTP_USER_AGENT with a team e-mail

python scripts/fetch_samples.py                          # 1st poll: all sources -> workshop_1/samples
#   ... wait at least 1 hour ...
python scripts/fetch_samples.py --poll                   # 2nd poll of the incremental sources
#   ... on a later day (new HANS notices / weekly report) ...
python scripts/fetch_samples.py --poll                   # 3rd poll
python scripts/fetch_samples.py --estimate-volume        # FDSN counts for all US volcanoes (~3 min)

jupyter nbconvert --to notebook --execute --inplace notebooks/01_source_profiling.ipynb
python ingest.py --mode status
pytest -q
```

## CLI contract

```bash
python ingest.py --mode historical [--start 2010-01-01 --end 2025-12-31]  # GVP + FDSN -> Bronze -> Silver -> database
python ingest.py --mode incremental                                        # HANS, feed, Volcano Updates -> ... -> database
python ingest.py --mode status                                             # watermarks, last runs, row counts
python ingest.py --mode historical --skip-fetch                            # no API calls: only load pending files
```

Both loading modes are idempotent: Silver keeps only new or changed records, the loader skips Silver files already listed in `silver_load_file` and rewrites a row only when its content hash changed. Details: [`docs/database_handoff.md`](docs/database_handoff.md).

## Workshop deliverables

* **Workshop #1:** project definition report ([`docs/project_definition.tex`](docs/project_definition.tex) — build with `pdflatex project_definition.tex`, run twice) and [`workshop_1/`](workshop_1/): mapping table, ingestion contract, samples, source status log. Also the notebook, the ER diagram ([`docs/er_diagram.png`](docs/er_diagram.png)) and the draft DDL ([`sql/001_schema_draft.sql`](sql/001_schema_draft.sql)).
* **Workshop #2:** [`workshop_2/`](workshop_2/): report ([`report.tex`](workshop_2/report.tex)), preprocessing pipeline ([`preprocessing.md`](workshop_2/preprocessing.md)), design, architecture diagram and output samples (Bronze JSON, Silver Parquet, quarantine). Code: [`docker-compose.yml`](docker-compose.yml), [`airflow/dags/bronze_ingestion_dag.py`](airflow/dags/bronze_ingestion_dag.py), [`airflow/dags/silver_processing_dag.py`](airflow/dags/silver_processing_dag.py), `src/volcano_pipeline/{bronze,silver}`. Notebook: [`notebooks/02_silver_exploration.ipynb`](notebooks/02_silver_exploration.ipynb).
* **Workshop #3:** [`workshop_3/`](workshop_3/): report ([`report.pdf`](workshop_3/report.pdf), [`report.tex`](workshop_3/report.tex)), work split ([`plan.md`](workshop_3/plan.md)), pipeline improvements from real data ([`pipeline_improvements.md`](workshop_3/pipeline_improvements.md)), governance KPIs ([`governance.md`](workshop_3/governance.md)). Code: `src/volcano_pipeline/gold/`, [`airflow/dags/gold_processing_dag.py`](airflow/dags/gold_processing_dag.py), FDSN incremental and HANS notices in `src/volcano_pipeline/bronze/`, event groups in `src/volcano_pipeline/storage/event_groups.py`.
* **Workshop #4:** [`workshop_4/`](workshop_4/): report ([`report.pdf`](workshop_4/report.pdf), [`report.tex`](workshop_4/report.tex)), work split ([`plan.md`](workshop_4/plan.md)), Volcano Activity Indicator ([`vai_indicator.md`](workshop_4/vai_indicator.md)), integration adjustments ([`integration_adjustments.md`](workshop_4/integration_adjustments.md)), figures. Code: [`dashboard/`](dashboard/), `src/volcano_pipeline/gold/{indicator,vai_rules}.py`. Notebooks 05-07.
* **Final delivery:** data dictionary ([`docs/data_dictionary.md`](docs/data_dictionary.md)), validation from a fresh clone and a clean database ([`docs/final_validation.md`](docs/final_validation.md)); the final commit is tagged `v1.0-final`.
