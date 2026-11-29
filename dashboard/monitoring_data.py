"""Data of the monitoring dashboard, read from the project database (PostgreSQL + PostGIS).

This is the database twin of the Gold-based dashboards: every number on the monitoring page comes
from the canonical tables and views loaded by storage/loader.py, never from the Parquet files.
The connection is opened read-only and in UTC.

The Volcano Activity Indicator is computed here with the same rules as the Gold layer
(volcano_pipeline/gold/vai_rules.py and the eruptive component of gold/indicator.py), on the same
inputs: the latest HANS alert of each volcano, the earthquakes of the last days against the
volcano's own weekly counts since indicator.history_start (earthquake.nearest_vnum, as in Gold),
and the eruption history. The two dashboards can differ for a while only because Gold is rebuilt
weekly and the database after every load.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone

import numpy as np
import pandas as pd

from volcano_pipeline.gold.indicator import _eruptive, _weeks
from volcano_pipeline.gold.vai_rules import (combine, level, region_label, reported_component,
                                             seismic_component)

log = logging.getLogger(__name__)

ELEVATED_LEVELS = ("ADVISORY", "WATCH", "WARNING")

VOLCANOES_SQL = """
SELECT v.volcano_number AS vnum, v.name, v.latitude, v.longitude, v.region, v.subregion, v.observatory,
       a.alert_level, a.color_code, a.sent_utc AS alert_since, a.notice_url
FROM volcano v
LEFT JOIN LATERAL (SELECT x.alert_level, x.color_code, x.sent_utc, x.notice_url FROM volcano_alert x
                   WHERE x.volcano_number = v.volcano_number ORDER BY x.sent_utc DESC LIMIT 1) a ON true
ORDER BY v.volcano_number"""

RECENT_QUAKES_SQL = """
SELECT e.event_id, e.event_time, e.latitude, e.longitude, e.source_id, q.magnitude, q.mag_type,
       q.depth_km, q.place, q.nearest_vnum AS vnum, q.distance_km
FROM event e JOIN earthquake q USING (event_id)
WHERE e.event_type = 'earthquake' AND e.event_time > now() - make_interval(days => %(days)s)
ORDER BY e.event_time"""

# earthquakes per volcano and Monday-based week (the session runs in UTC), as in gold/indicator.py
WEEKLY_COUNTS_SQL = """
SELECT q.nearest_vnum AS vnum, date_trunc('week', e.event_time)::date AS week, count(*) AS n
FROM event e JOIN earthquake q USING (event_id)
WHERE q.nearest_vnum IS NOT NULL AND e.event_time >= %(start)s AND e.event_time < %(end)s
GROUP BY 1, 2"""

WINDOW_COUNTS_SQL = """
SELECT q.nearest_vnum AS vnum, count(*) AS window_count
FROM event e JOIN earthquake q USING (event_id)
WHERE q.nearest_vnum IS NOT NULL AND e.event_time > %(since)s AND e.event_time <= %(now)s
GROUP BY 1"""

# start and end as seconds since 1970: GVP dates go back to year 1, outside pandas timestamps
ERUPTIONS_SQL = """
SELECT r.volcano_number AS vnum, extract(epoch FROM e.event_time)::float8 AS start_s,
       CASE WHEN r.end_year > 0 THEN extract(epoch FROM make_timestamptz(
            r.end_year, coalesce(r.end_month, 1), coalesce(r.end_day, 1), 0, 0, 0, 'UTC'))::float8 END AS end_s,
       coalesce(r.is_ongoing, false) AS is_continuing, r.vei
FROM eruption r JOIN event e USING (event_id)
WHERE e.event_time IS NOT NULL"""

# all earthquakes near US volcanoes per week, for the time series (last two years)
WEEKLY_ACTIVITY_SQL = """
SELECT date_trunc('week', e.event_time)::date AS week, q.nearest_vnum AS vnum, count(*) AS n
FROM event e JOIN earthquake q USING (event_id)
WHERE e.event_time >= date_trunc('week', now()) - interval '104 weeks' AND q.nearest_vnum IS NOT NULL
GROUP BY 1, 2"""

NEW_RECORDS_SQL = """
SELECT e.event_id, e.event_type, e.event_time, e.severity, e.severity_unit, e.source_id,
       coalesce(q.nearest_vnum, a.volcano_number, r.volcano_number) AS vnum, r0.started AS first_seen
FROM event e
JOIN ingestion_run r0 ON r0.run_id = e.first_seen_run
LEFT JOIN earthquake q ON q.event_id = e.event_id
LEFT JOIN volcano_alert a ON a.event_id = e.event_id
LEFT JOIN eruption r ON r.event_id = e.event_id
ORDER BY r0.started DESC, e.event_time DESC NULLS LAST
LIMIT 15"""

NEW_LAST_DAY_SQL = """
SELECT count(*) FROM event e JOIN ingestion_run r ON r.run_id = e.first_seen_run
WHERE r.started > now() - interval '24 hours'"""

HEALTH_SQL = """
SELECT s.source_id, s.role, st.watermark, st.last_success,
       r.started AS last_run, r.mode AS last_mode, r.status AS last_status,
       r.rows_in AS last_rows_in, r.rows_new AS last_rows_new, r.rows_rejected AS last_rows_rejected,
       coalesce(rej.total, 0) AS rejected_total
FROM source s
LEFT JOIN ingestion_state st USING (source_id)
LEFT JOIN LATERAL (SELECT x.started, x.mode, x.status, x.rows_in, x.rows_new, x.rows_rejected
                   FROM ingestion_run x WHERE x.source_id = s.source_id
                   ORDER BY x.started DESC LIMIT 1) r ON true
LEFT JOIN (SELECT source_id, count(*) AS total FROM rejected_record GROUP BY 1) rej USING (source_id)
ORDER BY s.role, s.source_id"""

REJECT_REASONS_SQL = """
SELECT source_id, reason, count(*) AS n, max(rejected_at) AS last_seen
FROM rejected_record GROUP BY 1, 2 ORDER BY n DESC"""


@dataclass
class DbSnapshot:
    """Everything the monitoring page shows, read in one go. error is set when the database
    could not be read; the frames are then empty and the page says so."""
    fetched_utc: datetime
    volcanoes: pd.DataFrame = field(default_factory=pd.DataFrame)
    recent_quakes: pd.DataFrame = field(default_factory=pd.DataFrame)
    vai: pd.DataFrame = field(default_factory=pd.DataFrame)
    weekly_activity: pd.DataFrame = field(default_factory=pd.DataFrame)
    new_records: pd.DataFrame = field(default_factory=pd.DataFrame)
    new_last_day: int = 0
    health: pd.DataFrame = field(default_factory=pd.DataFrame)
    reject_reasons: pd.DataFrame = field(default_factory=pd.DataFrame)
    error: str | None = None


def connect_readonly():
    """Connection to the project database that cannot write, with the session in UTC."""
    import psycopg

    from volcano_pipeline.storage.db import conn_params

    return psycopg.connect(**conn_params(), application_name="volcano-monitoring-dashboard",
                           connect_timeout=5,
                           options="-c default_transaction_read_only=on -c TimeZone=UTC")


def query(conn, sql: str, params: dict | None = None) -> pd.DataFrame:
    with conn.cursor() as cur:
        cur.execute(sql, params)
        cols = [d.name for d in cur.description]
        return pd.DataFrame(cur.fetchall(), columns=cols)


def baseline_stats(weekly: pd.DataFrame, weeks: list, window: pd.DataFrame) -> pd.DataFrame:
    """Per volcano: weeks in the baseline, earthquakes in it, its median and 90th percentile week,
    the earthquakes of the current window and the mid-rank counts the seismic component needs.

    Weeks without earthquakes count as 0, exactly as the grid of gold/indicator.py."""
    window_counts = dict(zip(window["vnum"].astype(int), window["window_count"].astype(int))) \
        if not window.empty else {}
    week_index = {w: i for i, w in enumerate(weeks)}
    rows = []
    groups = {int(v): g for v, g in weekly.groupby("vnum")} if not weekly.empty else {}
    for vnum in sorted(set(groups) | set(window_counts)):
        counts = np.zeros(len(weeks), dtype=int)
        g = groups.get(vnum)
        if g is not None:
            for w, n in zip(g["week"], g["n"]):
                i = week_index.get(w)
                if i is not None:
                    counts[i] = int(n)
        current = window_counts.get(vnum, 0)
        has_baseline = g is not None and len(weeks) > 0
        rows.append({
            "vnum": vnum,
            "n_weeks": len(weeks) if has_baseline else 0,
            "baseline_events": int(counts.sum()) if has_baseline else 0,
            "median_week": float(np.median(counts)) if has_baseline else None,
            "p90_week": float(np.percentile(counts, 90)) if has_baseline else None,
            "window_count": current,
            "n_below": int((counts < current).sum()) if has_baseline else 0,
            "n_equal": int((counts == current).sum()) if has_baseline else 0,
        })
    return pd.DataFrame(rows, columns=["vnum", "n_weeks", "baseline_events", "median_week", "p90_week",
                                       "window_count", "n_below", "n_equal"])


def compute_vai(volcanoes: pd.DataFrame, stats: pd.DataFrame, eruptions: pd.DataFrame,
                cfg: dict, now: datetime) -> pd.DataFrame:
    """VAI per volcano with its components, as gold/indicator.py computes vai_current."""
    weights, levels, decay = cfg["weights"], cfg["levels"], cfg["eruptive_decay_years"]
    min_events = cfg["seismic_min_baseline_events"]
    stats = stats.set_index("vnum") if not stats.empty else stats
    by_volcano = {int(v): g for v, g in eruptions.groupby("vnum")} if not eruptions.empty else {}
    no_eruptions = pd.DataFrame(columns=["vnum", "start_s", "end_s", "is_continuing", "vei"])
    t_now = np.array([now.timestamp()])
    rows = []
    for v in volcanoes.itertuples(index=False):
        vnum = int(v.vnum)
        seis = stats.loc[vnum] if not stats.empty and vnum in stats.index else None
        s = p = None
        window_count, median_week, p90_week = 0, None, None
        if seis is not None:
            window_count = int(seis["window_count"])
            median_week, p90_week = seis["median_week"], seis["p90_week"]
            s = seismic_component(int(seis["n_below"]), int(seis["n_equal"]), int(seis["n_weeks"]),
                                  int(seis["baseline_events"]), min_events)
            if s is not None:
                p = (int(seis["n_below"]) + 0.5 * int(seis["n_equal"])) / int(seis["n_weeks"])
        alert = v.alert_level if isinstance(v.alert_level, str) else None
        comps = {"reported": reported_component(alert, cfg["alert_level_scores"]),
                 "seismic": s,
                 "eruptive": _eruptive(by_volcano.get(vnum, no_eruptions), t_now, t_now + 1.0, decay)[0]}
        score, used = combine(comps, weights)
        if score is None:
            continue
        name, ordinal = level(score, levels)
        observatory = v.observatory if isinstance(v.observatory, str) else None
        subregion = v.subregion if isinstance(v.subregion, str) else None
        rows.append({"vnum": vnum, "name": v.name, "region": region_label(observatory, subregion, cfg["regions"]),
                     "alert_level": alert, "score": score, "level": name, "level_ord": ordinal,
                     "reported": comps["reported"], "seismic": comps["seismic"], "eruptive": comps["eruptive"],
                     "components_used": len(used), "window_count": window_count,
                     "median_week": median_week, "p90_week": p90_week, "percentile": p})
    cols = ["vnum", "name", "region", "alert_level", "score", "level", "level_ord", "reported", "seismic",
            "eruptive", "components_used", "window_count", "median_week", "p90_week", "percentile"]
    return pd.DataFrame(rows, columns=cols).sort_values("score", ascending=False, ignore_index=True)


def watermark_age_hours(watermark, now: datetime) -> float | None:
    """Hours since a timestamp watermark; None for version watermarks such as GVP '5.4.0'."""
    if not isinstance(watermark, str) or "T" not in watermark:
        return None
    try:
        ts = pd.Timestamp(watermark)
    except ValueError:
        return None
    ts = ts.tz_localize("UTC") if ts.tzinfo is None else ts.tz_convert("UTC")
    return (pd.Timestamp(now) - ts).total_seconds() / 3600


def fetch_snapshot(cfg: dict, conn_factory=connect_readonly, now: datetime | None = None,
                   recent_days: int = 7) -> DbSnapshot:
    """Read every panel's data in one connection. Never raises: a database error is returned in
    the snapshot so the page can show it instead of crashing."""
    now = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    snap = DbSnapshot(fetched_utc=now)
    ind = cfg["indicator"]
    try:
        with conn_factory() as conn:
            snap.volcanoes = query(conn, VOLCANOES_SQL)
            snap.recent_quakes = query(conn, RECENT_QUAKES_SQL, {"days": recent_days})
            weeks = _weeks(ind["history_start"], now)
            if weeks:
                start = datetime.combine(weeks[0], datetime.min.time(), tzinfo=timezone.utc)
                end = start + timedelta(weeks=len(weeks))
                weekly = query(conn, WEEKLY_COUNTS_SQL, {"start": start, "end": end})
            else:
                weekly = pd.DataFrame(columns=["vnum", "week", "n"])
            window = query(conn, WINDOW_COUNTS_SQL,
                           {"since": now - timedelta(days=ind["seismic_window_days"]), "now": now})
            eruptions = query(conn, ERUPTIONS_SQL)
            stats = baseline_stats(weekly, weeks, window)
            snap.vai = compute_vai(snap.volcanoes, stats, eruptions, ind, now)
            snap.weekly_activity = query(conn, WEEKLY_ACTIVITY_SQL)
            snap.new_records = query(conn, NEW_RECORDS_SQL)
            snap.new_last_day = int(query(conn, NEW_LAST_DAY_SQL).iloc[0, 0])
            health = query(conn, HEALTH_SQL)
            health["watermark_age_h"] = [watermark_age_hours(w, now) for w in health["watermark"]]
            snap.health = health
            snap.reject_reasons = query(conn, REJECT_REASONS_SQL)
    except Exception as exc:   # database down or schema missing: the page shows the reason
        log.warning("monitoring dashboard could not read the database: %s", exc)
        return DbSnapshot(fetched_utc=now, error=str(exc).splitlines()[0] if str(exc) else type(exc).__name__)
    return snap


def volcano_history(cfg: dict, vnum: int, conn_factory=connect_readonly,
                    now: datetime | None = None) -> pd.DataFrame:
    """Weekly earthquake counts of one volcano since indicator.history_start, weeks without
    earthquakes included as 0 (columns week, n). Empty on a database error."""
    now = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    weeks = _weeks(cfg["indicator"]["history_start"], now)
    if not weeks:
        return pd.DataFrame(columns=["week", "n"])
    start = datetime.combine(weeks[0], datetime.min.time(), tzinfo=timezone.utc)
    end = start + timedelta(weeks=len(weeks))
    try:
        with conn_factory() as conn:
            got = query(conn, WEEKLY_COUNTS_SQL.replace("q.nearest_vnum IS NOT NULL",
                                                        "q.nearest_vnum = %(vnum)s"),
                        {"start": start, "end": end, "vnum": int(vnum)})
    except Exception as exc:
        log.warning("monitoring dashboard: history of %s not read: %s", vnum, exc)
        return pd.DataFrame(columns=["week", "n"])
    counts = dict(zip(got["week"], got["n"].astype(int))) if not got.empty else {}
    return pd.DataFrame({"week": weeks, "n": [counts.get(w, 0) for w in weeks]})
