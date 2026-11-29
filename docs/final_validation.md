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
