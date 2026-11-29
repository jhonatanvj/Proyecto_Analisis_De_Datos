"""Monitoring dashboard on the project database (final delivery), http://localhost:8052.

The course project asks for a monitoring dashboard that reads only from the database or its
analytical views. The two Workshop 4 dashboards read the Gold Parquet files instead, as the workshop
required, so this app is their database twin: same look, every number queried from PostgreSQL
(dashboard/monitoring_data.py).

Panels, for the emergency-management analyst of Workshop 1:
* current situation: volcanoes above NORMAL, earthquakes near volcanoes in the last days, records
  that arrived in the last 24 h, age of the last successful load
* map of the recent earthquakes and of the official alert level of every volcano
* earthquakes near US volcanoes per week and region (time series, last two years)
* Volcano Activity Indicator ranking, with the inputs of each score
* historical versus current: weekly earthquakes of one volcano since 2010, its typical week and
  its last 7 days
* newest records and data health (last run, watermark age, rejected records per source)

The indicator is a monitoring aid that compares each volcano with its own past; it is not an
eruption forecast.
"""
from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone

import dash_bootstrap_components as dbc
import pandas as pd
import plotly.graph_objects as go
from dash import Dash, Input, Output, ctx, dcc, html

from dashboard.common.layout import PROJECT_TITLE, TEAM, chart_card, empty_figure
from dashboard.common.theme import ALERT_LEVEL_COLORS, CATEGORICAL, VAI_LEVEL_COLORS, style_figure, style_map
from dashboard.monitoring_data import ELEVATED_LEVELS, DbSnapshot, fetch_snapshot, volcano_history

TITLE = "Monitoring dashboard (project database)"
ANGLE = ("Current situation of US volcanoes read directly from the PostgreSQL + PostGIS database: "
         "new events, official alerts, recent earthquakes against each volcano's past, and data health.")
DEFAULT_PORT = 8052
SOURCE = "project database (PostgreSQL + PostGIS): event, earthquake, volcano, volcano_alert, eruption"
HEALTH_SOURCE = "project database: source, ingestion_state, ingestion_run, rejected_record"
RECENT_DAYS = (1, 7, 30)
TOP_N = 20
CACHE_SECONDS = 60
DISCLAIMER = ("The Volcano Activity Indicator (VAI, 0-100) compares each volcano with its own past. It is a "
              "monitoring aid, not an eruption forecast; official alert levels come from the USGS volcano "
              "observatories.")


def _load_cfg() -> dict:
    from volcano_pipeline.config import load_config

    return load_config()


# pieces

def header(snapshot: DbSnapshot) -> dbc.Container:
    return dbc.Container(dbc.Row([
        dbc.Col([
            html.Div(PROJECT_TITLE, className="text-uppercase small fw-semibold text-white-50"),
            html.H1(TITLE, className="h3 mb-1 text-white"),
            html.Div(ANGLE, className="text-white"),
            html.Div(TEAM, className="small text-white-50"),
        ], md=8),
        dbc.Col(html.Div(read_time_text(snapshot), id="last-updated", className="small text-white text-md-end"),
                md=4, className="align-self-end"),
    ]), fluid=True, className="bg-primary py-3 px-4 mb-3")


def read_time_text(snapshot: DbSnapshot) -> str:
    if snapshot.error:
        return "Database not reachable"
    return f"Read from the database at {snapshot.fetched_utc:%Y-%m-%d %H:%M} UTC"


def error_banner(snapshot: DbSnapshot):
    if not snapshot.error:
        return None
    return dbc.Alert([html.B("The project database could not be read. "),
                      f"{snapshot.error}. Start it with `docker compose up -d project-db` and press Refresh."],
                     color="danger")


def _hours_text(hours) -> str:
    if hours is None or pd.isna(hours):
        return "n/a"
    if hours < 48:
        return f"{hours:.1f} h"
    return f"{hours / 24:.1f} days"


def recent_quakes(snapshot: DbSnapshot, days: int) -> pd.DataFrame:
    """Earthquakes of the last `days` days. The snapshot holds the longest window (30 d), so the
    cards and the map cut it the same way when the day filter changes."""
    quakes = snapshot.recent_quakes
    if quakes.empty:
        return quakes
    cutoff = pd.Timestamp(snapshot.fetched_utc) - pd.Timedelta(days=days)
    return quakes[pd.to_datetime(quakes["event_time"], utc=True) > cutoff]


def kpi_cards(snapshot: DbSnapshot, days: int) -> list:
    """Current situation in four numbers."""
    vol, health = snapshot.volcanoes, snapshot.health
    elevated = int(vol["alert_level"].isin(ELEVATED_LEVELS).sum()) if not vol.empty else 0
    near = len(recent_quakes(snapshot, days))
    last_success = None
    if not health.empty and health["last_success"].notna().any():
        last_success = (pd.Timestamp(snapshot.fetched_utc) - pd.to_datetime(health["last_success"].max(), utc=True)
                        ).total_seconds() / 3600
    cards = [
        ("Volcanoes above NORMAL", f"{elevated}", "official USGS alert level ADVISORY, WATCH or WARNING"),
        (f"Earthquakes, last {days} d", f"{near:,}", "M >= 1.0 within 30 km of a US volcano"),
        ("New records, last 24 h", f"{snapshot.new_last_day:,}", "events first loaded by a run of the last day"),
        ("Last successful load", _hours_text(last_success), "time since the newest ingestion_state.last_success"),
    ]
    return [dbc.Col(dbc.Card(dbc.CardBody([
        html.Div(label, className="small fw-semibold text-muted"),
        html.Div(value, className="h4 mb-0 mt-1"),
        html.Div(meaning, className="small text-muted"),
    ]), className="h-100 shadow-sm"), xs=12, sm=6, lg=3, className="mb-3") for label, value, meaning in cards]


def map_figure(snapshot: DbSnapshot, days: int) -> go.Figure:
    """Earthquakes of the last days (size = magnitude) over every volcano coloured by its alert level."""
    vol, q = snapshot.volcanoes, recent_quakes(snapshot, days)
    if vol.empty:
        return empty_figure("No volcanoes in the database yet: run ingest.py --mode historical")
    fig = go.Figure()
    if not q.empty:
        mag = q["magnitude"].astype(float).fillna(1.0)
        fig.add_trace(go.Scattermap(
            lat=q["latitude"], lon=q["longitude"], mode="markers", name=f"Earthquake (last {days} d)",
            marker={"size": 4 + 3 * mag.clip(lower=0), "color": CATEGORICAL[0], "opacity": 0.55},
            customdata=q[["place", "event_time"]].astype(str).assign(mag=mag.round(1)),
            hovertemplate="<b>M%{customdata[2]}</b> %{customdata[0]}<br>%{customdata[1]} UTC<extra></extra>"))
    v = vol.copy()
    v["alert"] = v["alert_level"].fillna("UNASSIGNED").str.upper()
    for alert in ["WARNING", "WATCH", "ADVISORY", "NORMAL", "UNASSIGNED"]:
        rows = v[v["alert"] == alert]
        if rows.empty:
            continue
        fig.add_trace(go.Scattermap(
            lat=rows["latitude"], lon=rows["longitude"], mode="markers", name=f"Volcano: {alert}",
            marker={"size": 13 if alert in ELEVATED_LEVELS else 8, "color": ALERT_LEVEL_COLORS[alert]},
            customdata=rows[["name", "vnum"]],
            hovertemplate="<b>%{customdata[0]}</b> (vnum %{customdata[1]})<br>Alert level: " + alert
                          + "<extra></extra>"))
    fig.update_layout(map={"style": "carto-positron", "center": {"lat": 48, "lon": -165}, "zoom": 1.6},
                      legend={"orientation": "v", "x": 0.99, "xanchor": "right", "y": 0.98, "yanchor": "top",
                              "bgcolor": "rgba(255,255,255,0.85)"}, height=480)
    span = "day" if days == 1 else f"{days} days"
    return style_map(fig, f"{len(q):,} earthquakes in the last {span} and the official alert level of every "
                          "US volcano", SOURCE)


def activity_figure(snapshot: DbSnapshot, cfg: dict) -> go.Figure:
    """Earthquakes near US volcanoes per week and region, last two years."""
    weekly, vol = snapshot.weekly_activity, snapshot.volcanoes
    if weekly.empty:
        return empty_figure("No earthquakes in the last two years in the database")
    from volcano_pipeline.gold.vai_rules import region_label

    regions = {int(r.vnum): region_label(r.observatory if isinstance(r.observatory, str) else None,
                                         r.subregion if isinstance(r.subregion, str) else None,
                                         cfg["indicator"]["regions"]) for r in vol.itertuples(index=False)}
    w = weekly.assign(region=weekly["vnum"].astype(int).map(regions).fillna("Other"))
    table = w.pivot_table(index="week", columns="region", values="n", aggfunc="sum", fill_value=0).sort_index()
    fig = go.Figure()
    for i, region in enumerate(table.sum().sort_values(ascending=False).index):
        fig.add_trace(go.Bar(x=table.index, y=table[region], name=region,
                             marker_color=CATEGORICAL[i % len(CATEGORICAL)]))
    fig.update_layout(barmode="stack", height=440, bargap=0.05, margin={"t": 100}, legend={"y": 1.0, "yanchor": "bottom"})
    return style_figure(fig, "Earthquakes near US volcanoes per week and region (last two years)",
                        "Week (Monday, UTC)", "Earthquakes per week", SOURCE)


def ranking_figure(snapshot: DbSnapshot) -> go.Figure:
    """Top volcanoes by VAI, coloured by level; lighter when the score rests on one input only."""
    vai = snapshot.vai
    if vai.empty:
        return empty_figure("No indicator values: the database has no volcanoes or earthquakes yet")
    rows = vai.head(TOP_N).iloc[::-1]
    fig = go.Figure()
    for lvl in ["HIGH", "ELEVATED", "MODERATE", "LOW"]:
        part = rows[rows["level"] == lvl]
        if part.empty:
            continue
        fig.add_trace(go.Bar(
            x=part["score"], y=part["name"], orientation="h", name=lvl,
            marker={"color": VAI_LEVEL_COLORS[lvl],
                    "opacity": [1.0 if n >= 2 else 0.45 for n in part["components_used"]]},
            customdata=part[["region", "components_used", "window_count", "alert_level"]].fillna("none"),
            hovertemplate="<b>%{y}</b> (%{customdata[0]})<br>VAI %{x:.1f}<br>Alert level: %{customdata[3]}"
                          "<br>Based on %{customdata[1]} of 3 inputs; %{customdata[2]} earthquakes in the last 7 days"
                          "<extra></extra>"))
    fig.update_xaxes(range=[0, 100])
    fig.update_yaxes(categoryorder="array", categoryarray=list(rows["name"]), dtick=1, tickfont={"size": 11})
    # two-line title plus the level legend: a taller top margin keeps them apart
    fig.update_layout(height=max(320, 22 * len(rows) + 200), barmode="overlay", margin={"t": 120},
                      legend={"y": 1.0, "yanchor": "bottom"})
    return style_figure(fig, "Volcano Activity Indicator: most active volcanoes compared with their own past"
                             "<br><sup>Lighter bars: the score rests on one input only</sup>",
                        "Volcano Activity Indicator (0-100)", "", SOURCE)


def history_figure(history: pd.DataFrame, row: pd.Series | None, name: str) -> go.Figure:
    """Weekly earthquakes of one volcano since the baseline start, its typical week and its last 7 days."""
    if history.empty or history["n"].sum() == 0:
        return empty_figure(f"{name}: no earthquakes near this volcano since the baseline start")
    fig = go.Figure(go.Bar(x=history["week"], y=history["n"], name="Earthquakes per week",
                           marker_color="#9CC3E0"))
    if row is not None:
        for value, label, dash in [(row["median_week"], "typical week (median)", "dot"),
                                   (row["p90_week"], "busy week (90th percentile)", "dash")]:
            if value is not None and pd.notna(value):
                fig.add_hline(y=value, line_dash=dash, line_color="#555555",
                              annotation_text=f"{label}: {value:.0f}", annotation_position="top left")
        fig.add_trace(go.Scatter(x=[history["week"].iloc[-1] + timedelta(days=7)], y=[row["window_count"]],
                                 mode="markers", name="last 7 days",
                                 marker={"size": 14, "color": CATEGORICAL[5], "symbol": "diamond"}))
    # the legend sits above the plot: a taller top margin keeps it off the title's descenders
    fig.update_layout(height=420, bargap=0, margin={"t": 100}, legend={"y": 1.0, "yanchor": "bottom"})
    pct = "" if row is None or pd.isna(row.get("percentile")) else \
        f": last 7 days busier than {int(row['percentile'] * 100)} % of its weeks"
    return style_figure(fig, f"{name}: weekly earthquakes since 2010 against the last 7 days{pct}",
                        "Week (Monday, UTC)", "Earthquakes within 30 km", SOURCE)


def components_text(row: pd.Series | None, name: str) -> str:
    if row is None:
        return f"{name}: no indicator (no alert, earthquakes or dated eruptions in the database)."

    def part(key, label):
        value = row[key]
        return f"{label} {value:.2f}" if value is not None and pd.notna(value) else f"{label} not available"

    return (f"{name}: VAI {row['score']:.1f} ({row['level']}). Inputs: "
            f"{part('reported', 'official alert level')}, {part('seismic', 'earthquakes vs its past')}, "
            f"{part('eruptive', 'eruptive history')}. Earthquakes in the last 7 days: {int(row['window_count'])}.")


def new_records_table(snapshot: DbSnapshot):
    rec = snapshot.new_records
    if rec.empty:
        return html.Div("No records loaded yet.", className="text-muted")
    names = dict(zip(snapshot.volcanoes["vnum"].astype(int), snapshot.volcanoes["name"])) \
        if not snapshot.volcanoes.empty else {}
    body = []
    for r in rec.itertuples(index=False):
        when = "n/a" if pd.isna(r.event_time) else f"{pd.Timestamp(r.event_time):%Y-%m-%d %H:%M}"
        sev = "" if pd.isna(r.severity) else f"{r.severity:g} {r.severity_unit or ''}"
        volcano = names.get(int(r.vnum), str(int(r.vnum))) if pd.notna(r.vnum) else "-"
        body.append(html.Tr([html.Td(f"{pd.Timestamp(r.first_seen):%m-%d %H:%M}"), html.Td(r.event_type),
                             html.Td(when), html.Td(volcano), html.Td(sev), html.Td(r.source_id)]))
    head = html.Thead(html.Tr([html.Th(h) for h in ["Loaded (UTC)", "Type", "Event time (UTC)", "Volcano",
                                                     "Severity", "Source"]]))
    return dbc.Table([head, html.Tbody(body)], id="new-records", hover=True, size="sm", responsive=True)


def health_table(snapshot: DbSnapshot):
    health = snapshot.health
    if health.empty:
        return html.Div("No sources in the database yet.", className="text-muted")
    body = []
    for r in health.itertuples(index=False):
        last_run = "never" if pd.isna(r.last_run) else f"{pd.Timestamp(r.last_run):%Y-%m-%d %H:%M}"
        status = r.last_status if isinstance(r.last_status, str) else "-"
        color = {"success": "success", "failed": "danger", "partial": "warning"}.get(status, "secondary")
        watermark = r.watermark if isinstance(r.watermark, str) else "-"
        age = _hours_text(r.watermark_age_h) if watermark.count("T") else ("version" if watermark != "-" else "-")
        new = "-" if pd.isna(r.last_rows_new) else f"{int(r.last_rows_new):,}"
        body.append(html.Tr([
            html.Td(r.source_id, className="fw-semibold"), html.Td(r.role),
            html.Td(last_run), html.Td(dbc.Badge(status, color=color)),
            html.Td(new, className="text-end"), html.Td(watermark, className="small"),
            html.Td(age, className="text-end"), html.Td(f"{int(r.rejected_total):,}", className="text-end"),
        ]))
    head = html.Thead(html.Tr([html.Th(h) for h in ["Source", "Role", "Last run (UTC)", "Status", "New rows",
                                                     "Watermark", "Watermark age", "Rejected (total)"]]))
    note = html.Div("Last run, status and new rows come from the newest ingestion_run of each source; the "
                    "watermark is the newest source timestamp committed with the data (GVP keeps a database "
                    "version). Optional sources with no run are listed for completeness.",
                    className="small text-muted")
    return html.Div([dbc.Table([head, html.Tbody(body)], id="health-table", hover=True, size="sm",
                               responsive=True), note])


def rejects_table(snapshot: DbSnapshot):
    rej = snapshot.reject_reasons
    if rej.empty:
        return html.Div("No rejected records.", className="text-muted")
    body = [html.Tr([html.Td(r.source_id or "-"), html.Td(r.reason), html.Td(f"{int(r.n):,}", className="text-end"),
                     html.Td(f"{pd.Timestamp(r.last_seen):%Y-%m-%d}")]) for r in rej.itertuples(index=False)]
    head = html.Thead(html.Tr([html.Th(h) for h in ["Source", "Reason", "Records", "Last seen"]]))
    return dbc.Table([head, html.Tbody(body)], hover=True, size="sm", responsive=True)


def section_card(title: str, body_id: str) -> dbc.Card:
    return dbc.Card([dbc.CardHeader(title, className="fw-semibold"), dbc.CardBody(html.Div(id=body_id))],
                    className="mb-3 shadow-sm")


def volcano_options(snapshot: DbSnapshot) -> list[dict]:
    """Volcanoes for the history panel, highest VAI first."""
    if snapshot.vai.empty:
        return []
    return [{"label": f"{r.name} ({r.region})", "value": int(r.vnum)} for r in snapshot.vai.itertuples(index=False)]


# app

def create_app(cfg: dict | None = None, fetch=fetch_snapshot, history=volcano_history) -> Dash:
    """fetch(cfg, recent_days=...) -> DbSnapshot and history(cfg, vnum) -> weekly counts; the tests
    pass fakes, the app uses the database."""
    cfg = cfg or _load_cfg()
    app = Dash(__name__, title=TITLE, external_stylesheets=[dbc.themes.FLATLY])
    cache: dict = {}

    def current(force: bool = False) -> DbSnapshot:
        # one read serves every callback of a page load; the Refresh button reads again
        now = datetime.now(timezone.utc)
        if force or "snap" not in cache or now - cache["at"] > timedelta(seconds=CACHE_SECONDS):
            cache["snap"], cache["at"] = fetch(cfg, recent_days=max(RECENT_DAYS)), now
        return cache["snap"]

    def page():
        snapshot = current(force=True)
        options = volcano_options(snapshot)
        return dbc.Container([
            header(snapshot),
            dbc.Container([
                html.Div(error_banner(snapshot), id="error-banner"),
                dbc.Alert(DISCLAIMER, color="light", className="small"),
                html.Div([
                    dbc.Button("Refresh data", id="refresh-button", color="secondary", size="sm", outline=True),
                    html.Span("The page also reads the database again every 5 minutes.",
                              className="small text-muted ms-2"),
                    dcc.Interval(id="refresh-interval", interval=5 * 60_000),
                ], className="mb-3"),
                dbc.Row([
                    dbc.Col([html.Label("Recent earthquakes on the map and in the cards", className="small fw-semibold"),
                             dcc.RadioItems([{"label": f" last {d} d", "value": d} for d in RECENT_DAYS], value=7,
                                            id="days-filter", inline=True, inputClassName="ms-3")], md=6),
                ], className="mb-2"),
                dbc.Row(id="kpi-cards"),
                dbc.Row([dbc.Col(chart_card("recent-map"), lg=7), dbc.Col(chart_card("vai-ranking"), lg=5)]),
                dbc.Row([dbc.Col([
                    html.Label("Historical versus current: volcano", className="small fw-semibold"),
                    dcc.Dropdown(options, value=options[0]["value"] if options else None, id="volcano-select",
                                 clearable=False),
                ], md=6, className="mb-2")]),
                dbc.Row([dbc.Col(chart_card("history"), lg=8),
                         dbc.Col(dbc.Card(dbc.CardBody([html.H3("What the indicator uses", className="h6"),
                                                        html.Div(id="components-text", className="small")]),
                                          className="mb-3 shadow-sm"), lg=4)]),
                dbc.Row([dbc.Col(chart_card("weekly-activity"), lg=12)]),
                dbc.Row([dbc.Col(section_card("Newest records in the database", "new-records-body"), lg=6),
                         dbc.Col(section_card("Data health per source", "data-health"), lg=6)]),
                dbc.Row([dbc.Col(section_card("Rejected records (quarantine) per reason", "rejects"), lg=6)]),
            ], fluid=True),
        ], fluid=True, className="px-0")

    app.layout = page

    @app.callback(Output("last-updated", "children"), Output("error-banner", "children"),
                  Output("kpi-cards", "children"), Output("recent-map", "figure"),
                  Output("vai-ranking", "figure"), Output("weekly-activity", "figure"),
                  Output("new-records-body", "children"), Output("data-health", "children"),
                  Output("rejects", "children"),
                  Input("refresh-button", "n_clicks"), Input("refresh-interval", "n_intervals"),
                  Input("days-filter", "value"))
    def refresh(clicks, _ticks, days):
        snap = current(force=bool(clicks) and ctx.triggered_id == "refresh-button")
        return (read_time_text(snap), error_banner(snap), kpi_cards(snap, days), map_figure(snap, days),
                ranking_figure(snap), activity_figure(snap, cfg), new_records_table(snap), health_table(snap),
                rejects_table(snap))

    @app.callback(Output("history", "figure"), Output("components-text", "children"),
                  Input("volcano-select", "value"), Input("refresh-button", "n_clicks"))
    def show_volcano(vnum, _clicks):
        if vnum is None:
            return empty_figure("Choose a volcano"), ""
        snap = current()
        match = snap.vai[snap.vai["vnum"] == int(vnum)] if not snap.vai.empty else snap.vai
        row = match.iloc[0] if not match.empty else None
        name = row["name"] if row is not None else str(vnum)
        return history_figure(history(cfg, int(vnum)), row, name), components_text(row, name)

    return app


def main() -> None:
    create_app().run(host=os.getenv("DASH_HOST", "127.0.0.1"),
                     port=int(os.getenv("MONITORING_PORT", DEFAULT_PORT)), debug=False)


if __name__ == "__main__":
    main()
