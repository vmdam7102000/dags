"""Subprocess worker entry point executed inside /opt/airflow/gdelt-jev-venv."""

from __future__ import annotations

import json
import logging
import sys

import psycopg
from psycopg.rows import dict_row

try:
    from plugins.news_intelligence import pipeline
except ImportError:
    from airflow_etl.plugins.news_intelligence import pipeline

STAGES = {
    "sync_entities": lambda db, args: pipeline.stage_sync_entities(db, args["config"]),
    "prepare_ingest": pipeline.stage_prepare_ingest,
    "discover": pipeline.stage_discover,
    "fetch": pipeline.stage_fetch_articles,
    "finalize_ingest": pipeline.stage_finalize_ingest,
    "score_chat": pipeline.stage_score_chat,
    "score_decisions": pipeline.stage_score_decisions,
}


def main() -> None:
    logging.basicConfig(level=logging.INFO, stream=sys.stderr, format="%(levelname)s %(message)s")
    args = json.load(sys.stdin)
    conn_params = dict(args["connection"])
    if not conn_params.get("options"):
        conn_params["options"] = "-c timezone=UTC"
    stage = str(args["stage"])
    if stage not in STAGES:
        raise ValueError(f"Unknown news_intelligence worker stage: {stage!r}")

    with psycopg.connect(**conn_params, autocommit=True, row_factory=dict_row) as db:
        result = STAGES[stage](db, args)
    print(json.dumps(result, default=str))


if __name__ == "__main__":
    main()
