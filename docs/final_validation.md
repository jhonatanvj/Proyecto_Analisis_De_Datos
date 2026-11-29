# Final validation: fresh clone, clean database, idempotency

Run on 2026-11-29 (UTC) on Windows 11 + Docker Desktop, following only the README quick start.

## Setup

* `git clone` of commit `ba2aef6` into a new folder, `.env` copied from `.env.example` values.
* Fresh virtual environment, `pip install -r requirements.txt` (Python 3.11): about 9 minutes.
* `python -m pytest -q`: **190 passed, 32 skipped** in 29 s. The skipped tests are the database tests, which need a disposable `*_test` database (`VOLCANO_TEST_DSN`). Run against `volcano_test`, `tests/test_db_loader.py` passes 11 of 11.
* Empty database `volcano_e2e` created in the `project-db` service. `db-migrate` applied `sql/001`–`007` (7 files).

## Historical load, then the same load again

| Step | Duration | Result |
|---|---|---|
| `ingest.py --mode historical --start 2021-01-01` | 16 min | 5 Silver files loaded: 116,973 new rows, 463 rejected. Database: 165 volcanoes, 1,283 eruptions, 108,876 earthquakes, 6,649 HANS notice texts, 110,159 events, 2,162 event-group rows |
| `ingest.py --mode historical --start 2021-01-01` (again) | 4 min | 1 new row (one earthquake published by USGS in between), 0 updated, no duplicates |

## Incremental runs

| Step | Silver files loaded | Rows new / updated / rejected | Rows after the run |
|---|---|---|---|
| incremental 1 | 3 | 63 / 0 / 38 | 54 alert notices, 9 Volcano Updates, 4 HANS-only volcanoes added (169), events 110,214 |
| incremental 2 | 0 | 0 / 0 / 0 | identical |
| incremental 3 | 0 | 0 / 0 / 0 | identical |

The quakes of the real-time feed were already in the database from FDSN (same `usgs:<id>`), so the first incremental run added none. They were not counted as updated either, because the content hash leaves out the `detail` link that differs between the two USGS services.

## Checks on the resulting database

* Every earthquake–volcano pair within 30 km is in `volcano_earthquake`, and no link lies outside the radius (145,212 links, 0 missing). This includes the four HANS-only volcanoes that arrived after their earthquakes.
* `volcano.region` is filled for 153 of 169 volcanoes (USGS region). The other 16 are not in the HANS volcano list. `eruption.end_year` is filled for 390 eruptions.

## Run on the working database (all history since 2010)

On the team database, two incremental runs one after the other gave 229 new rows (204 earthquakes, 3 alert notices, 7 Volcano Updates, 8 notice texts) and then 0 new rows with identical counts in every table. Totals: 293,423 events, 292,081 earthquakes, 377,899 earthquake–volcano links, 16,564 notice texts, 2,241 rejected records.

## Silver scheduling fix (Bronze → Silver latency)

Until 2026-11-29 Silver ran at minute 15 of every hour and its FileSensor waited up to 40 min. The Airflow history showed two problems:

* A Silver run that started late (after the stack was started, for example at 23:40) waited past the next hour and took the files of the 00:00 Bronze run. The 00:15 run then found nothing, waited 40 min and ended as skipped (2026-11-25 00:15, 2026-11-19 14:15).
* Bronze triggered by hand had to wait for the next minute 15, up to 45 min, before Silver processed it. That was a problem for a live demonstration.

Now every Bronze DAG ends by updating the Airflow Dataset `file:///opt/airflow/datalake_bronze` (`BRONZE_FILES` in `airflow/dags/lake_datasets.py`), and `silver_processing` is scheduled on it. The FileSensor still checks for new files, with a 5 min timeout. Measured on the running stack:

| Bronze run | Bronze ended | Silver started | Silver ended (data in the database) |
|---|---|---|---|
| manual | 21:59:57 | 21:59:57 | 22:00:26 |
| hourly | 22:00:45 | 22:00:45 | 22:00:59 |

## Earthquakes Silver rebuilt after the content-hash fix

The governance KPI *duplicate rate* was 0.147 % (threshold 0 %). All the copies were earthquakes: 459 rows whose source sequence was `feed > fdsn > feed`. The hash flipped between the two USGS versions of the same event (A → B → A), so Silver let version A through twice. No copy appeared after the hash fix. The topic was rebuilt from the 261 Bronze files of both sources (`python scripts/reprocess_silver_source.py earthquakes`, 2 min 40 s): 292,082 unique earthquakes instead of 293,863 rows. The database load of the rebuilt file added 0 rows and rewrote 291,786 once with the new hash, and every count stayed the same. After the next Gold run the KPI is 0.000 % (pass).

The *ingestion frequency* KPI stays in warning on purpose: it counts the hours of the last 7 days with a new real-time feed file, and the stack runs on a laptop that was off most of that week.

## Event matching: one group per record

A test with hand-made events (`tests/test_db_loader.py::test_event_matching_rules_on_hand_made_events`) showed that the *same quake, different network* rule could put one record in two groups. Two swarm events of one network, 3 s apart, both matched the same event of another network. On the real data this happened once in 270 rows. The rule now keeps a pair only when each record is the other's best-scoring candidate (mutual best match). After the rebuild: 133 groups, 266 rows, and no record in two groups.
