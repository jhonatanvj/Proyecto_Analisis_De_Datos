# Data dictionary

Database `volcano` (PostgreSQL 16 + PostGIS), built by the files in [`sql/`](../sql/) and applied in order by the `db-migrate` service. The loader [`storage/loader.py`](../src/volcano_pipeline/storage/loader.py) fills it from the Silver Parquet files, one transaction per file.

Conventions used everywhere:

* **Time:** `timestamptz` stored in UTC. GVP partial dates are stored as the first day of the known period, and `time_precision` says how much of the date is real. BCE eruptions have `event_time = NULL`.
* **Coordinates:** WGS84 (EPSG:4326), decimal degrees, longitude normalized to [-180, 180). `geom` columns are generated `geography(Point, 4326)`, so distances are geodesic metres.
* **Identifiers:** `event_id` / `record_id` = `<namespace>:<native id>` (`usgs:`, `gvp_eruption:`, `usgs_hans:`, `usgs_hans_notice:`, `usgs_vu:`). The USGS feed and FDSN share `usgs:`, which makes it the natural deduplication key.
* **Change detection:** `content_hash` = SHA-256 of the source record with sorted keys. A row is rewritten only when the hash changes. For USGS earthquakes the `detail` link is left out of the hash, because the feed and FDSN point it to different URLs.
* **Lineage:** `bronze_file`, `bronze_sha256` and `silver_processed_utc` point every loaded row back to the raw landing-zone file it came from.
* **Severity:** each event type keeps its own scale (see `event.severity_unit`). Scales are never converted into each other.

Row counts are from 2026-11-29. "Not populated" marks columns kept from the Workshop 1 design whose source never provides the value.

## 1. Common tables (course data model)

### `source` — catalogue of data sources (9 rows)

| Column | Type | Unit / values | Description |
|---|---|---|---|
| source_id | text PK | e.g. `usgs_feed` | Id used in every other table and in the raw file names |
| name | text | | Human-readable name |
| url | text | | Endpoint queried |
| format | text | `geojson`, `json`, `csv`, `html`, `rss_xml` | Format as received |
| license | text | | Licence and attribution rule |
| citation | text | | Citation to use in reports (GVP: version + DOI) |
| role | text | `historical`, `incremental`, `optional` | How the pipeline uses it |

Seeded by `sql/002` and `sql/004` from [`config/sources.yaml`](../config/sources.yaml).

### `ingestion_run` — audit trail, one row per source and loaded file (57 rows)

| Column | Type | Unit / values | Description |
|---|---|---|---|
| run_id | bigserial PK | | |
| mode | text | `historical`, `incremental` | CLI mode (`ingest.py --mode`) or DAG that loaded the file |
| source_id | text FK → source | | |
| started, finished | timestamptz | UTC | Start and end of the load transaction |
| status | text | `running`, `success`, `failed`, `partial` | |
| rows_in | integer | records | Records read from the Silver file for this source (valid + rejected) |
| rows_new | integer | records | Inserted for the first time |
| rows_updated | integer | records | Existing ids whose content hash changed |
| rows_rejected | integer | records | Sent to `rejected_record` |
| raw_file | text | | Silver file loaded (its rows carry the Bronze file in `bronze_file`) |
| error_message | text | | Set when the transaction failed |

### `ingestion_state` — high-water mark per source (7 rows)

| Column | Type | Unit / values | Description |
|---|---|---|---|
| source_id | text PK, FK → source | | |
| watermark | text | fixed-width UTC ISO-8601 (`2026-11-29T20:37:43.000000Z`); GVP: database version (`5.4.0`) | Newest source timestamp committed: USGS `updated`, HANS `sentUnixtime`, Volcano Updates "as of" time. Advances in the same transaction as the data |
| last_success | timestamptz | UTC | End of the last successful load |
| last_run_id | bigint FK → ingestion_run | | Run that moved the watermark |
| last_etag, last_modified | text | | Not populated: no source sends usable HTTP cache headers |

The Bronze extractors keep their own request watermark in `datalake_bronze/_state/` (FDSN `updatedafter`, HANS notice search). This table is the database side of the contract, which `ingest.py --mode status` prints.

### `event` — canonical event, one row per source record (293,423 rows)

| Column | Type | Unit / values | Description |
|---|---|---|---|
| event_id | text PK | `usgs:<id>`, `gvp_eruption:<n>`, `usgs_hans:<vnum>:<notice id>` | Canonical id |
| source_id | text FK → source | `usgs_fdsn`, `usgs_feed`, `gvp_eruptions`, `usgs_hans` | Last source that wrote the row (feed and FDSN share ids) |
| event_type | text | `earthquake`, `eruption`, `alert_notice`, `activity_report` | |
| event_time | timestamptz | UTC; NULL for BCE eruptions | Origin time / eruption start / notice sent time |
| time_precision | text | `second`, `day`, `month`, `year`, `bce`, `unknown` | Real precision of `event_time` (GVP partial dates) |
| latitude, longitude | double precision | decimal degrees, WGS84 | Epicentre, or volcano summit for eruptions and notices |
| geom | geography(Point, 4326) | generated | Used by every spatial join (GiST index) |
| severity | double precision | see `severity_unit` | Earthquake magnitude, VEI (0–8) or alert level (1–4) |
| severity_unit | text | `magnitude (<magType>)`, `VEI`, `alert level 1-4` | Scale of `severity`; magnitude types (ml, md, mb, mww...) are labelled, not converted |
| raw_reference | text | URL | USGS event page, GVP volcano page or HANS notice URL |
| content_hash | char(64) | SHA-256 hex | Change detection |
| first_seen_run, last_seen_run | bigint FK → ingestion_run | | Run that inserted / last changed the row |
| updated_at | timestamptz | UTC | Last write |
| bronze_file, bronze_sha256, silver_processed_utc | text, char(64), timestamptz | | Lineage |

### `event_group` — records that describe the same real-world event (2,749 rows)

| Column | Type | Unit / values | Description |
|---|---|---|---|
| group_id | text | `quake:<event_id>` or `vnum:<vnum>:<ISO week>` | Group key |
| event_id | text FK → event | | Member |
| rule | text | `same_quake_cross_network`, `volcano_week` | Matching rule |
| score | double precision | 0–1 | Rule confidence |

Rules ([`storage/event_groups.py`](../src/volcano_pipeline/storage/event_groups.py), parameters in `config/sources.yaml`): *same quake, different network* = two networks within 16 s, 10 km and 0.5 magnitude units, kept only when each record is the other's best-scoring candidate, so no record is in two groups (133 groups). *Volcano week* = the alert notices, eruptions and nearby earthquakes of one volcano in the same ISO week (953 groups). The table is rebuilt after every load.

### `rejected_record` — quarantine (2,241 rows)

| Column | Type | Unit / values | Description |
|---|---|---|---|
| rejected_id | bigserial PK | | |
| run_id | bigint FK → ingestion_run | | |
| source_id | text FK → source | | |
| reason | text | `non_tectonic_type` (2,219), `no_notice_issued` (13), `region_level_notice` (4), `missing_id_or_time` (4), `unknown_source` (1), plus `missing_coordinates`, `volcano_not_in_catalog`, `latitude_out_of_range`, `depth_out_of_range`, `magnitude_out_of_range` when they occur | Validation rule that failed |
| payload | jsonb | | Record exactly as received |
| rejected_at | timestamptz | UTC | |
| bronze_file, silver_processed_utc | text, timestamptz | | Lineage |

## 2. Domain tables

### `volcano` — static geographic entity, the join key of the model (169 rows)

| Column | Type | Unit / values | Source field |
|---|---|---|---|
| volcano_number | integer PK | GVP vnum (6 digits) | GVP `Volcano_Number` / HANS `vnum` |
| name | text | | GVP `Volcano_Name` |
| country | text | `United States` | GVP `Country` |
| region | text | USGS region, e.g. `Alaska - Aleutians` | HANS volcano list (Silver `usgs_region`) |
| subregion | text | GVP subregion, e.g. `Aleutian Ridge Volcanic Arc` | GVP `Subregion` |
| observatory | text | `avo`, `hvo`, `cvo`, `calvo`, `yvo`, `nmi` | HANS `obs_abbr` |
| primary_type | text | e.g. `Stratovolcano` | GVP `Primary_Volcano_Type` |
| elevation_m | integer | metres above sea level (negative = submarine) | GVP `Elevation` |
| last_eruption_year | integer | year; negative = BCE; NULL = unknown | GVP `Last_Eruption_Year` |
| latitude, longitude, geom | double precision, geography | WGS84 | GVP `Latitude`/`Longitude` |
| is_holocene | boolean | false = only in HANS (Yellowstone 325010, Long Valley 323822...) | |
| source_id | text FK → source | `gvp_volcanoes` or `usgs_hans` | |
| gvp_db_version | text | `5.4.0` | Cite with doi:10.5479/si.GVP.VOTW5-2026.5.4 |
| content_hash, bronze_file, bronze_sha256, silver_processed_utc | | | Change detection and lineage |
| tectonic_setting, evidence_category, nvews_threat | text | | Not populated: not requested from the WFS layer / HANS list |

### `eruption` — GVP Holocene eruptions of US volcanoes (1,281 rows)

| Column | Type | Unit / values | Source field |
|---|---|---|---|
| event_id | text PK, FK → event | `gvp_eruption:<n>` | |
| eruption_number | integer unique | | GVP `Eruption_Number` |
| volcano_number | integer FK → volcano | | GVP `Volcano_Number` |
| activity_type | text | `Confirmed Eruption`, `Uncertain Eruption`, `Discredited Eruption` | GVP `Activity_Type` |
| vei | smallint | VEI 0–8 (dimensionless, logarithmic) | GVP `ExplosivityIndexMax` |
| vei_missing | boolean | | VEI not assigned by GVP (kept NULL, not imputed): 480 rows |
| start_year, start_month, start_day | integer, smallint, smallint | month/day NULL when the precision is coarser | GVP `StartDate*` |
| end_year, end_month, end_day | integer, smallint, smallint | NULL when GVP has no end date (388 rows have one) | GVP `EndDate*` |
| is_ongoing | boolean | true for eruptions GVP marks as continuing (2 rows) | GVP end date marker `>` |
| vei_modifier, start_uncertainty_days, evidence_method | | | Not populated: not requested from the WFS layer |

### `earthquake` — USGS earthquakes (M ≥ 1.0) within 30 km of a US volcano, 2010 → today (292,081 rows)

| Column | Type | Unit / values | Source field (FDSN / feed) |
|---|---|---|---|
| event_id | text PK, FK → event | `usgs:<id>` | `id` |
| usgs_id | text unique | | `id` |
| magnitude | double precision | magnitude of type `mag_type` | `mag` |
| mag_type | text | `ml`, `md`, `mb`, `mww`, `mw`, ... (lower case) | `magType` |
| depth_km | double precision | km, positive down; negative = above sea level (valid at volcanoes) | `depth` / `coordinates[2]` |
| place | text | | `place` |
| review_status | text | `automatic`, `reviewed` | `status` |
| network | text | e.g. `hv`, `av`, `nc`, `uw` | `net` |
| source_updated | timestamptz | UTC | `updated`; incremental watermark |
| nearest_vnum | integer FK → volcano | | Closest volcano (Silver, haversine) |
| distance_km | double precision | km | Distance to `nearest_vnum` |
| mag_missing | boolean | | Magnitude null in the source (kept, not imputed) |
| is_outlier_mag_iqr, is_outlier_mag_z, is_outlier_depth_iqr, is_outlier_depth_z | boolean | | Outlier flags of the Silver batch: IQR fences (1.5 × IQR) and modified z-score > 3.5 (MAD). Flagged, never dropped |
| is_outlier_any | boolean | generated | Any of the four flags |

### `volcano_earthquake` — many-to-many proximity link (377,899 rows)

| Column | Type | Unit / values | Description |
|---|---|---|---|
| volcano_number | integer FK → volcano | | |
| event_id | text FK → earthquake | | |
| distance_km | double precision | km, geodesic (PostGIS) | ≤ `spatial.volcano_radius_km` (30 km) |

A quake is linked to every volcano within the radius (for example Kilauea and Mauna Loa share many quakes). This is expected and is not a duplicate. 291,726 quakes are linked to 156 volcanoes.

### `volcano_alert` — official USGS alert notices from HANS (61 rows)

| Column | Type | Unit / values | Source field |
|---|---|---|---|
| event_id | text PK, FK → event | `usgs_hans:<vnum>:<notice_identifier>` | |
| volcano_number | integer FK → volcano | | `vnum` |
| notice_identifier | text | e.g. `DOI-USGS-AVO-2026-11-09T20:51:49+00:00` | `notice_identifier` |
| alert_level | text | `NORMAL`, `ADVISORY`, `WATCH`, `WARNING` (ground hazard) | `alert_level` |
| alert_level_ord | smallint | 1–4 | NORMAL=1 ... WARNING=4 |
| color_code | text | `GREEN`, `YELLOW`, `ORANGE`, `RED` (aviation hazard) | `color_code` |
| previous_alert_level, previous_color_code | text | | Level of the previous notice of the same volcano already in the table (NULL for its first notice); used to see raised or lowered levels |
| observatory | text | `avo`, `hvo`, ... | `obs_abbr` |
| sent_utc | timestamptz | UTC | `sent_unixtime` (epoch seconds) |
| notice_url | text | URL | `notice_url` |
| coords_missing | boolean | | HANS sent no coordinates; the volcano position was used |
| notice_type | text | | Not populated: the elevated/monitored endpoints do not send it (the notice archive does, see `volcano_notice`) |

### `volcano_notice` — full text of every HANS notice since 2010 (16,564 rows)

Own table, not a child of `event`: 6 % of the notices are region-wide and have no volcano and therefore no coordinates. Key `record_id = usgs_hans_notice:<notice_identifier>:<notice_type>`.

| Column group | Columns | Unit / values |
|---|---|---|
| Identity | record_id, content_hash, source_id, notice_identifier, notice_type, sent_time, notice_url | `notice_type`: DU daily, WU weekly, SR status, VAN, VV (VONA), IS, MU, BU |
| Volcano | observatory, volcano_codes, vnums (integer[]), volcano_number (FK, first volcano), volcano_name, region, is_region_wide | |
| Alert read from the text | alert_level, alert_level_ord (1–4), color_code | Highest level for multi-volcano notices |
| Text (NLP) | summary_clean, summary_tokens, text_clean, tokens, token_count, text_length, summary_length | Lower case, English + domain stop words removed, diacritics folded; lengths in characters, counts in tokens |
| Keyword flags | kw_eruption, kw_ash, kw_lava, kw_seismicity, kw_deformation, kw_gas, kw_plume | true when the text mentions the term family |
| Lineage | bronze_file, bronze_sha256, silver_processed_utc, updated_at | |

### `volcano_update` — scraped USGS Volcano Updates page (27 rows)

Key `record_id = usgs_vu:<type>:<observatory>:<name>:<key>`. Columns: `record_type` (`elevated`, `observatory_notice`), `observatory`, `volcano_name`, `volcano_number` (NULL when the name matches no US volcano), `alert_level` and `color_code` (text as scraped, no CHECK so a new wording cannot break the load), `as_of_time` (UTC), `issued_raw`, `notice_number`, `notice_url`, the same text columns and keyword flags as `volcano_notice`, and lineage.

### `activity_report` — weekly volcanic activity report (0 rows, empty on purpose)

Target of the optional source `gvp_weekly_rss`, never ingested: the weekly report HTML blocks scripted requests and the RSS feed has been stale since 2026-10-15 ([`sql/006`](../sql/006_document_activity_report.sql)).

## 3. Views

| View | Columns | Purpose |
|---|---|---|
| `volcano_current_alert` | volcano_number, name, alert_level, color_code, alert_since, notice_url | Current official state of every volcano; NORMAL/GREEN when no notice exists |
| `silver_quality_indicators` | table_name, indicator, flagged, total, pct_flagged | Data-quality indicators: missing magnitudes, outlier flags, VEI missing, unmatched updates, rejects per reason |

## 4. Pipeline bookkeeping

| Table | Purpose |
|---|---|
| `silver_load_file` (file_name PK, topic, rows_in, rows_new, rows_updated, rows_rejected, run_ids, loaded_at) | Silver files already in the database. A listed file is never loaded again, which is what makes the loader idempotent |
| `schema_migration` (file_name PK, sha256, applied_at) | `sql/*.sql` files already applied by `db-migrate` |

## 5. Source-to-model summary

| Source | Format | Raw file | Tables written |
|---|---|---|---|
| `gvp_volcanoes` (GVP WFS, v5.4.0) | GeoJSON | `gvp_volcanoes_*.json` | volcano |
| `gvp_eruptions` (GVP WFS) | GeoJSON | `gvp_eruptions_*.json` | event, eruption |
| `usgs_fdsn` (ComCat FDSN, 2010 →) | GeoJSON | `usgs_fdsn_*.json` | event, earthquake, volcano_earthquake |
| `usgs_feed` (real-time `all_week`) | GeoJSON | `usgs_feed_*.json` | event, earthquake, volcano_earthquake |
| `usgs_hans` (elevated / monitored volcanoes) | JSON | `usgs_hans_*.json` | event, volcano_alert (+ volcano for HANS-only volcanoes) |
| `usgs_hans_notices` (notice search) | JSON | `usgs_hans_notices_*.json` | volcano_notice |
| `usgs_volcano_updates` (web scraping) | HTML → JSON | `usgs_volcano_updates_*.json` | volcano_update |
| every source | | | ingestion_run, ingestion_state, rejected_record |

The field-by-field mapping of each source is in [`workshop_1/mapping.md`](../workshop_1/mapping.md) ([CSV](../workshop_1/mapping.csv)), and the ER diagram is in [`er_diagram.png`](er_diagram.png).
