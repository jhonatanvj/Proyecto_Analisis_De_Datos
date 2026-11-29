# Dashboards (Workshop #4 and final delivery)

Three independent Plotly Dash apps. The two Workshop 4 apps read **only** the latest Gold Parquet file of their kind with `pd.read_parquet()`; they never touch Silver, raw JSON, the project database or an API. The monitoring app is their twin on the project database, because the course project asks for a dashboard that reads only the database or its views: it opens a read-only connection to PostgreSQL and never reads a Parquet file.

| App | Port | Reads | For |
|---|---|---|---|
| `governance_app.py` | 8050 | `datalake_gold/governance_*.parquet` | the data team: quality KPIs of the pipeline |
| `storytelling_app.py` | 8051 | `datalake_gold/storytelling_*.parquet` | the emergency-management analyst of Workshop 1 |
| `monitoring_app.py` | 8052 | project database (`event`, `earthquake`, `volcano`, `volcano_alert`, `eruption`, `source`, `ingestion_state`, `ingestion_run`, `rejected_record`) | both: current situation, recent earthquakes, indicator, historical versus current, newest records, data health |

`monitoring_data.py` holds the SQL and computes the Volcano Activity Indicator with the Gold rules (`volcano_pipeline.gold.vai_rules`), so the monitoring app also needs `src/` on the Python path and `config/sources.yaml` (both are mounted in Docker).

## Run

```bash
# with the rest of the stack
docker compose up -d --build                     # or only: docker compose up -d --build governance-dashboard storytelling-dashboard

# on the host (pip install --user -r requirements.txt first)
python -m dashboard.governance_app               # http://localhost:8050
python -m dashboard.storytelling_app             # http://localhost:8051
PYTHONPATH=src python -m dashboard.monitoring_app # http://localhost:8052 (reads POSTGRES_* from .env)
```

Run the host commands from the repo root. `GOVERNANCE_PORT` / `STORYTELLING_PORT` / `MONITORING_PORT` change the port (in Docker, the host side of the mapping, set in `.env`); `DASH_HOST` and `DATALAKE_ROOT` change where the app listens and where it looks for `datalake_gold/`.

## Structure

```
dashboard/
├── common/
│   ├── gold.py          # load_gold(kind) -> GoldSnapshot: newest readable file, cached until a newer one appears
│   ├── theme.py         # Okabe-Ito palette, tone and alert colours, style_figure()
│   └── layout.py        # header(), refresh_controls(), chart_card(), empty_figure()
├── governance_app.py    # create_app(), one figure builder per chart
├── storytelling_app.py
├── monitoring_app.py      # database twin of the two apps (final delivery), port 8052
├── monitoring_data.py     # SQL of the monitoring app and the indicator computed on the database
├── indicator_panel.py   # VAI panel of the storytelling app: map, ranking by region, history per volcano
├── requirements.txt     # dependencies of the dashboard image only
├── Dockerfile           # python:3.11-slim; the code is mounted, not copied
└── .dockerignore        # the build only sends requirements.txt
```

## Add a chart

1. Write a figure builder `my_chart_figure(snapshot: GoldSnapshot) -> go.Figure` in the app module. Take the rows with `snapshot.section("<section>")`, return `no_rows_figure(snapshot, "<section>")` when they are missing, and finish with `style_figure(fig, title, x_title, y_title, SOURCE)` so the chart has a title, axis titles with units and the source note.
2. Put `chart_card("my-chart")` in the layout.
3. Add `Output("my-chart", "figure")` to the `refresh` callback and return `my_chart_figure(current)`.
4. Test the builder on a small Gold file (`tests/dashboard_helpers.py`), like `tests/test_dashboard_apps.py`.

Colours: tone always uses `TONE_COLORS` (calming green, stable grey, escalating red), alert levels `ALERT_LEVEL_COLORS`, aviation codes `COLOR_CODE_COLORS`, everything else `CATEGORICAL`.
