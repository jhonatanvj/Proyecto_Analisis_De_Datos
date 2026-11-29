"""Monitoring dashboard on the project database: data shaping, the indicator and the page, with
small in-memory frames instead of a database (no network, no PostgreSQL)."""
from __future__ import annotations

from datetime import date, datetime, timezone

import pandas as pd
import pytest

pytest.importorskip("dash")   # the Airflow image has no Dash; these run on the host

from dashboard import monitoring_app as app_module  # noqa: E402
from dashboard.monitoring_data import (DbSnapshot, baseline_stats, compute_vai, fetch_snapshot,  # noqa: E402
                                       watermark_age_hours)
from volcano_pipeline.gold.vai_rules import combine, seismic_component  # noqa: E402

NOW = datetime(2026, 11, 29, 22, 0, tzinfo=timezone.utc)
WEEKS = [date(2026, 11, 2), date(2026, 11, 9), date(2026, 11, 16), date(2026, 11, 23)]
CFG = {"indicator": {
    "weights": {"reported": 0.45, "seismic": 0.35, "eruptive": 0.20},
    "alert_level_scores": {"NORMAL": 0.0, "ADVISORY": 0.4, "WATCH": 0.7, "WARNING": 1.0},
    "seismic_min_baseline_events": 2, "eruptive_decay_years": 25,
    "levels": {"LOW": 0, "MODERATE": 25, "ELEVATED": 50, "HIGH": 75},
    "history_start": "2026-11-02", "seismic_window_days": 7,
    "regions": {"observatories": {"hvo": "Hawaii & American Samoa", "avo": "Alaska"}, "subregions": {}},
}}

VOLCANOES = pd.DataFrame([
    {"vnum": 332010, "name": "Kilauea", "latitude": 19.42, "longitude": -155.29, "region": "Hawaii",
     "subregion": None, "observatory": "hvo", "alert_level": "WATCH", "color_code": "ORANGE",
     "alert_since": NOW, "notice_url": None},
    {"vnum": 311120, "name": "Great Sitkin", "latitude": 52.08, "longitude": -176.13, "region": None,
     "subregion": None, "observatory": "avo", "alert_level": None, "color_code": None,
     "alert_since": None, "notice_url": None},
    {"vnum": 999999, "name": "Quiet", "latitude": 60.0, "longitude": -150.0, "region": None,
     "subregion": None, "observatory": None, "alert_level": None, "color_code": None,
     "alert_since": None, "notice_url": None},
])
# Kilauea: 1, 0, 3, 2 earthquakes in the four baseline weeks; 3 in the current window
WEEKLY = pd.DataFrame({"vnum": [332010, 332010, 332010], "week": [WEEKS[0], WEEKS[2], WEEKS[3]], "n": [1, 3, 2]})
WINDOW = pd.DataFrame({"vnum": [332010, 311120], "window_count": [3, 1]})
ERUPTIONS = pd.DataFrame(columns=["vnum", "start_s", "end_s", "is_continuing", "vei"])


def test_baseline_counts_weeks_without_earthquakes_as_zero():
    stats = baseline_stats(WEEKLY, WEEKS, WINDOW).set_index("vnum")
    k = stats.loc[332010]
    assert (k["n_weeks"], k["baseline_events"], k["window_count"]) == (4, 6, 3)
    assert (k["n_below"], k["n_equal"]) == (3, 1)          # weeks 1, 0, 2 below 3; week 3 equal
    assert k["median_week"] == 1.5
    # a volcano with earthquakes now but none in the baseline gets no baseline
    g = stats.loc[311120]
    assert (g["n_weeks"], g["window_count"]) == (0, 1) and pd.isna(g["median_week"])


def test_indicator_follows_the_gold_rules():
    stats = baseline_stats(WEEKLY, WEEKS, WINDOW)
    vai = compute_vai(VOLCANOES, stats, ERUPTIONS, CFG["indicator"], NOW).set_index("vnum")
    s = seismic_component(3, 1, 4, 6, 2)
    expected, _ = combine({"reported": 0.7, "seismic": s, "eruptive": None}, CFG["indicator"]["weights"])
    k = vai.loc[332010]
    assert k["score"] == expected and k["components_used"] == 2 and k["region"] == "Hawaii & American Samoa"
    # 100 * (0.45 * 0.7 + 0.35 * 0.75) / 0.8 = 72.2
    assert k["score"] == 72.2 and k["level"] == "ELEVATED" and k["percentile"] == pytest.approx(3.5 / 4)
    # no alert, no baseline, no eruption: no indicator at all (as in Gold)
    assert 311120 not in vai.index and 999999 not in vai.index


def test_watermark_age_only_for_timestamps():
    assert watermark_age_hours("2026-11-29T20:00:00.000000Z", NOW) == pytest.approx(2.0)
    assert watermark_age_hours("5.4.0", NOW) is None and watermark_age_hours(None, NOW) is None


def test_database_error_is_returned_not_raised():
    def broken():
        raise OSError("connection refused")

    snap = fetch_snapshot(CFG, conn_factory=broken, now=NOW)
    assert snap.error == "connection refused" and snap.volcanoes.empty


def _snapshot() -> DbSnapshot:
    stats = baseline_stats(WEEKLY, WEEKS, WINDOW)
    quakes = pd.DataFrame([{"event_id": "usgs:hv1", "event_time": pd.Timestamp("2026-11-29 10:00", tz="UTC"),
                            "latitude": 19.4, "longitude": -155.3, "source_id": "usgs_feed", "magnitude": 2.1,
                            "mag_type": "ml", "depth_km": 3.0, "place": "Kilauea", "vnum": 332010,
                            "distance_km": 2.0}])
    health = pd.DataFrame([{"source_id": "usgs_feed", "role": "incremental", "watermark": "2026-11-29T20:00:00Z",
                            "last_success": pd.Timestamp("2026-11-29 21:00", tz="UTC"),
                            "last_run": pd.Timestamp("2026-11-29 21:00", tz="UTC"), "last_mode": "incremental",
                            "last_status": "success", "last_rows_in": 10, "last_rows_new": 4,
                            "last_rows_rejected": 0, "rejected_total": 7, "watermark_age_h": 2.0}])
    return DbSnapshot(fetched_utc=NOW, volcanoes=VOLCANOES, recent_quakes=quakes,
                      vai=compute_vai(VOLCANOES, stats, ERUPTIONS, CFG["indicator"], NOW),
                      weekly_activity=WEEKLY.assign(week=WEEKLY["week"]), new_last_day=4, health=health)


def test_cards_map_and_ranking():
    snap = _snapshot()
    cards = str(app_module.kpi_cards(snap, 7))
    assert "Volcanoes above NORMAL" in cards and "'1'" in cards and "1.0 h" in cards
    fig = app_module.map_figure(snap, 7)
    assert [t.name for t in fig.data] == ["Earthquake (last 7 d)", "Volcano: WATCH", "Volcano: UNASSIGNED"]


def test_day_filter_cuts_the_cards_and_the_map_alike():
    snap = _snapshot()
    old = snap.recent_quakes.assign(event_id="usgs:hv0", event_time=pd.Timestamp("2026-11-20 10:00", tz="UTC"))
    snap.recent_quakes = pd.concat([snap.recent_quakes, old], ignore_index=True)
    for days, expected in [(1, 1), (7, 1), (30, 2)]:
        assert f"'{expected}'" in str(app_module.kpi_cards(snap, days)[1])
        fig = app_module.map_figure(snap, days)
        assert len(fig.data[0].lat) == expected and fig.layout.title.text.startswith(f"{expected} earthquake")
    assert list(app_module.ranking_figure(snap).data[0].y) == ["Kilauea"]
    assert any("Source:" in a.text for a in app_module.activity_figure(snap, CFG).layout.annotations)


def test_history_marks_the_typical_week_and_the_last_7_days():
    snap = _snapshot()
    row = snap.vai.iloc[0]
    history = pd.DataFrame({"week": WEEKS, "n": [1, 0, 3, 2]})
    fig = app_module.history_figure(history, row, "Kilauea")
    assert list(fig.data[1].y) == [3] and "busier than 87 %" in fig.layout.title.text
    assert "VAI" in app_module.components_text(row, "Kilauea")


def test_page_builds_and_shows_a_database_error():
    ok = app_module.create_app(CFG, fetch=lambda cfg, recent_days: _snapshot(),
                               history=lambda cfg, vnum: pd.DataFrame(columns=["week", "n"]))
    text = str(ok.layout())
    assert "Team 6" in text and "Read from the database at 2026-11-29 22:00 UTC" in text
    down = app_module.create_app(CFG, fetch=lambda cfg, recent_days: DbSnapshot(fetched_utc=NOW, error="refused"),
                                 history=lambda cfg, vnum: pd.DataFrame(columns=["week", "n"]))
    assert "could not be read" in str(down.layout())
