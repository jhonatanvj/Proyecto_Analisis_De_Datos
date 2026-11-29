"""Rebuild the Silver files of one Bronze source after a change in its Silver rules.

Deletes the Silver topic files of the source, its seen-index (_state/seen_<topic>.parquet) and its
Bronze file names from the manifest, then processes those Bronze files again. Other sources are
not touched. The earthquakes topic is fed by two sources (usgs_feed and usgs_fdsn), so it is
rebuilt as a whole: pass `earthquakes` and the Bronze files of both are processed in time order. Pause the silver_processing DAG first (the script refuses if a Silver run was cut
half way), e.g.:

    docker compose exec airflow-scheduler airflow dags pause silver_processing
    python scripts/reprocess_silver_source.py usgs_hans_notices
    docker compose exec airflow-scheduler airflow dags unpause silver_processing

Topics that are also loaded into the database keep their rows there; the loader only adds or
updates rows whose content changed.
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

TOPIC_OF = {"usgs_hans_notices": "notices", "usgs_volcano_updates": "volcano_updates",
            "usgs_hans": "alert_notices", "gvp_volcanoes": "volcanoes", "gvp_eruptions": "eruptions",
            "earthquakes": "earthquakes"}
SOURCES_OF = {"earthquakes": ["usgs_feed", "usgs_fdsn"]}   # topics fed by more than one source


def _stamp(path: Path) -> str:
    return path.stem[-15:]   # YYYYMMDD_HHMMSS at the end of every Bronze file name


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("source_id", choices=sorted(TOPIC_OF))
    args = ap.parse_args()

    from volcano_pipeline.bronze.envelope import bronze_files
    from volcano_pipeline.config import datalake_dir, load_config
    from volcano_pipeline.silver.run import process_bronze_files, state_dir

    bronze, silver = datalake_dir("bronze"), datalake_dir("silver")
    sdir, topic = state_dir(silver), TOPIC_OF[args.source_id]
    if (sdir / "pending.json").exists():
        print("a Silver run was interrupted (_state/pending.json): let the DAG finish one run first")
        return 1
    removed = [p for p in (silver / topic).glob(f"{topic}_*.parquet")]
    for p in removed:
        p.unlink()
    (sdir / f"seen_{topic}.parquet").unlink(missing_ok=True)
    sources = SOURCES_OF.get(args.source_id, [args.source_id])
    files = sorted((f for s in sources for f in bronze_files(bronze, s)), key=_stamp)
    names = {p.name for p in files}
    manifest = sdir / "manifest.json"
    done = set(json.loads(manifest.read_text(encoding="utf-8"))) - names if manifest.exists() else set()
    manifest.write_text(json.dumps(sorted(done), indent=1), encoding="utf-8")
    print(f"removed {len(removed)} {topic} files; reprocessing {len(files)} Bronze files")

    spatial = load_config()["spatial"]
    summary = process_bronze_files(bronze, silver, files=files, radius_km=spatial["volcano_radius_km"],
                                   min_magnitude=spatial["min_magnitude"])
    print(json.dumps({k: v for k, v in summary.items() if k != "processed"}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
