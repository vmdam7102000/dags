from __future__ import annotations

import logging
from collections.abc import Mapping
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from airflow import DAG
from airflow.decorators import task
from airflow.models import Variable
from airflow.operators.python import get_current_context
from airflow.providers.postgres.hooks.postgres import PostgresHook

from plugins.common.config import load_yaml_config
from plugins.news_intelligence.airflow_bridge import run_news_worker
from plugins.news_intelligence.gdelt_discovery import list_gkg_files_for_range
from plugins.stoxx600.publisher import (
    build_from_airflow,
    load_news_intelligence_evidence,
    publish,
)
from plugins.stoxx600.trading_calendar import (
    is_master_run_day,
    next_master_run_day,
)

UTC = timezone.utc

LOG = logging.getLogger(__name__)

BACKFILL_CFG = load_yaml_config("news_intelligence_configs/gdelt_backfill.yml")["gdelt_backfill"]
INGEST_CFG = load_yaml_config("news_intelligence_configs/gdelt_ingest.yml")["gdelt_ingest"]
CHAT_CFG = load_yaml_config("news_intelligence_configs/chat_scoring.yml")["chat_scoring"]
DECISIONS_CFG = load_yaml_config("news_intelligence_configs/decisions_scoring.yml")[
    "decisions_scoring"
]
SNAPSHOT_CFG = load_yaml_config("global_stock_configs/stoxx600_session_snapshot.yml")[
    "stoxx600_session_snapshot"
]

ROOT = Path(__file__).resolve().parents[2]
PARIS = ZoneInfo(BACKFILL_CFG.get("timezone", "Europe/Paris"))


def _resolve_backfill_params(context: Mapping[str, Any]) -> dict[str, Any]:
    dag_run = context["dag_run"]
    conf = (dag_run.conf or {}) if dag_run else {}
    today_paris = datetime.now(PARIS).date()
    end_day = date.fromisoformat(str(conf["end_date"])) if conf.get("end_date") else today_paris
    lookback_days = int(conf.get("lookback_days") or BACKFILL_CFG.get("default_lookback_days", 150))
    start_day = (
        date.fromisoformat(str(conf["start_date"]))
        if conf.get("start_date")
        else end_day - timedelta(days=lookback_days)
    )
    if start_day > end_day:
        raise ValueError(f"Invalid backfill range: start_date={start_day} > end_date={end_day}")

    models = list(conf.get("models") or BACKFILL_CFG.get("default_models") or [])
    profiles = list(
        conf.get("profiles")
        or BACKFILL_CFG.get("default_profiles")
        or ["conservative", "aggressive"]
    )
    return {
        "domain": str(conf.get("domain") or BACKFILL_CFG.get("default_domain", "global_stock")),
        "start_date": start_day.isoformat(),
        "end_date": end_day.isoformat(),
        "codes": conf.get("codes") or None,
        "models": models,
        "profiles": profiles,
        "force_rediscover": bool(conf.get("force_rediscover", False)),
        "skip_fetch": bool(conf.get("skip_fetch", False)),
        "skip_scoring": bool(conf.get("skip_scoring", False)),
        "publish_snapshots": bool(
            conf.get("publish_snapshots", BACKFILL_CFG.get("publish_snapshots_by_default", True))
        ),
        "allow_seendate_fallback": bool(
            conf.get("allow_seendate_fallback", BACKFILL_CFG.get("allow_seendate_fallback", True))
        ),
        "max_articles_per_entity_per_day_chat": int(
            conf.get("max_articles_per_entity_per_day")
            or conf.get("max_articles_per_entity_per_day_chat")
            or BACKFILL_CFG.get("default_max_articles_per_entity_per_day_chat", 20)
        ),
        "max_articles_per_entity_per_day_decisions": int(
            conf.get("max_articles_per_entity_per_day")
            or conf.get("max_articles_per_entity_per_day_decisions")
            or BACKFILL_CFG.get("default_max_articles_per_entity_per_day_decisions", 20)
        ),
        "score_by_version": bool(conf.get("score_by_version", False)),
        "gkg_download_workers": int(
            conf.get("gkg_download_workers")
            or BACKFILL_CFG.get("gkg_download_workers")
            or INGEST_CFG.get("gkg_download_workers", 6)
        ),
        "fetch_workers": int(
            conf.get("fetch_workers")
            or BACKFILL_CFG.get("fetch_workers")
            or INGEST_CFG.get("fetch_workers", 24)
        ),
        "http_timeout_seconds": float(
            conf.get("http_timeout_seconds")
            or BACKFILL_CFG.get("http_timeout_seconds")
            or INGEST_CFG.get("http_timeout_seconds", 10)
        ),
        "max_fetch_per_entity": int(
            conf.get("max_fetch_per_entity")
            if conf.get("max_fetch_per_entity") is not None
            else BACKFILL_CFG.get("max_fetch_per_entity", 30)
        ),
        "chat_max_workers": (
            int(conf["chat_max_workers"])
            if conf.get("chat_max_workers") is not None
            else (
                int(BACKFILL_CFG["chat_max_workers"])
                if BACKFILL_CFG.get("chat_max_workers") is not None
                else None
            )
        ),
        "decisions_max_workers": (
            int(conf["decisions_max_workers"])
            if conf.get("decisions_max_workers") is not None
            else (
                int(BACKFILL_CFG["decisions_max_workers"])
                if BACKFILL_CFG.get("decisions_max_workers") is not None
                else None
            )
        ),
    }


def _build_backfill_ingest_cfg(params: Mapping[str, Any]) -> dict[str, Any]:
    cfg = dict(INGEST_CFG)
    for key in (
        "gkg_download_workers",
        "fetch_workers",
        "fetch_max_per_host",
        "http_timeout_seconds",
        "fetch_max_retries",
        "fetch_max_retry_after_seconds",
        "fetch_host_circuit_threshold",
        "max_fetch_per_entity",
        "max_fetch_per_run",
    ):
        if key in BACKFILL_CFG:
            cfg[key] = BACKFILL_CFG[key]
    for key in (
        "gkg_download_workers",
        "fetch_workers",
        "http_timeout_seconds",
        "max_fetch_per_entity",
    ):
        if key in params:
            cfg[key] = params[key]
    return cfg


def _iter_dates(start_iso: str, end_iso: str) -> list[date]:
    cur = date.fromisoformat(start_iso)
    end = date.fromisoformat(end_iso)
    days: list[date] = []
    while cur <= end:
        days.append(cur)
        cur += timedelta(days=1)
    return days


with DAG(
    dag_id="backfill_gdelt_news_dag",
    description=(
        "Resumable day-by-day GDELT GKG bulk backfill (~150 days), full-text fetch, "
        "5-model OpenRouter scoring, and historical stoxx600_strategy snapshot publishing"
    ),
    default_args={
        "owner": "news-pipeline",
        "depends_on_past": False,
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    },
    schedule=BACKFILL_CFG.get("schedule"),
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=5,
    is_paused_upon_creation=True,
    tags=["news", "news_intelligence", "gdelt", "backfill", "stoxx600"],
) as dag:

    @task
    def discover_and_fetch_range() -> dict[str, Any]:
        context = get_current_context()
        params = _resolve_backfill_params(context)
        domain = params["domain"]
        backfill_ingest_cfg = _build_backfill_ingest_cfg(params)
        days = _iter_dates(params["start_date"], params["end_date"])
        range_start = datetime(days[0].year, days[0].month, days[0].day, 0, 0, tzinfo=UTC)
        range_end = datetime(days[-1].year, days[-1].month, days[-1].day, 23, 59, 59, tzinfo=UTC)

        LOG.info(
            "Streaming GDELT masterfilelist for backfill range %s..%s (%d days, gkg_workers=%d, fetch_workers=%d, timeout=%.0fs, max_fetch_per_entity=%d)",
            params["start_date"],
            params["end_date"],
            len(days),
            backfill_ingest_cfg["gkg_download_workers"],
            backfill_ingest_cfg["fetch_workers"],
            float(backfill_ingest_cfg["http_timeout_seconds"]),
            int(backfill_ingest_cfg.get("max_fetch_per_entity", 0)),
        )
        all_files = list_gkg_files_for_range(
            window_start=range_start,
            window_end=range_end,
            cfg=backfill_ingest_cfg,
        )
        files_by_day: dict[str, list[tuple[str, str]]] = {}
        for stamp, url in all_files:
            key = stamp.astimezone(UTC).date().isoformat()
            files_by_day.setdefault(key, []).append((stamp.isoformat(), url))

        completed_days = 0
        skipped_days = 0
        total_discovered = 0
        total_fetched_ok = 0

        for day in days:
            day_iso = day.isoformat()
            run_id = f"gdelt-backfill-{domain}-{day_iso}"
            w_start = datetime(day.year, day.month, day.day, 0, 0, tzinfo=UTC)
            w_end = w_start + timedelta(days=1) - timedelta(seconds=1)

            prep = run_news_worker(
                "prepare_ingest",
                postgres_conn_id=BACKFILL_CFG["postgres_conn_id"],
                worker_python=BACKFILL_CFG["worker_python"],
                repo_root=ROOT,
                run_id=run_id,
                dag_id=context["dag"].dag_id,
                domain=domain,
                source_provider="gdelt",
                discovery_mode="gkg_bulk",
                window_start=w_start.isoformat(),
                window_end=w_end.isoformat(),
                codes=params["codes"],
                skip_if_complete=not params["force_rediscover"],
            )
            if prep.get("already_complete"):
                skipped_days += 1
                if not params["skip_fetch"]:
                    fetched = run_news_worker(
                        "fetch",
                        postgres_conn_id=BACKFILL_CFG["postgres_conn_id"],
                        worker_python=BACKFILL_CFG["worker_python"],
                        repo_root=ROOT,
                        run_id=run_id,
                        config=backfill_ingest_cfg,
                    )
                    total_fetched_ok += int(fetched.get("succeeded", 0))
                continue

            disc = run_news_worker(
                "discover",
                postgres_conn_id=BACKFILL_CFG["postgres_conn_id"],
                worker_python=BACKFILL_CFG["worker_python"],
                repo_root=ROOT,
                run_id=run_id,
                config=backfill_ingest_cfg,
                prefiltered_files=files_by_day.get(day_iso, []),
            )
            total_discovered += int(disc.get("articles_discovered", 0))

            if not params["skip_fetch"]:
                fetched = run_news_worker(
                    "fetch",
                    postgres_conn_id=BACKFILL_CFG["postgres_conn_id"],
                    worker_python=BACKFILL_CFG["worker_python"],
                    repo_root=ROOT,
                    run_id=run_id,
                    config=backfill_ingest_cfg,
                )
                total_fetched_ok += int(fetched.get("succeeded", 0))

            run_news_worker(
                "finalize_ingest",
                postgres_conn_id=BACKFILL_CFG["postgres_conn_id"],
                worker_python=BACKFILL_CFG["worker_python"],
                repo_root=ROOT,
                run_id=run_id,
            )
            completed_days += 1

        summary = {
            **params,
            "days_processed": completed_days,
            "days_resumed_skipped": skipped_days,
            "articles_discovered": total_discovered,
            "articles_fetched_ok": total_fetched_ok,
        }
        LOG.info("Backfill discover+fetch summary: %s", summary)
        return summary

    def _run_backfill_chat_model(meta: dict[str, Any], model_key: str) -> dict[str, Any]:
        if meta.get("skip_scoring"):
            return {"model_key": model_key, "skipped": True, "reason": "skip_scoring"}
        if model_key not in meta["models"] or model_key not in CHAT_CFG.get("models", {}):
            return {"model_key": model_key, "skipped": True, "reason": "not_selected"}
        api_key = Variable.get(CHAT_CFG["api"]["api_key_var"])
        pub_start = f"{meta['start_date']}T00:00:00+00:00"
        pub_end = (
            date.fromisoformat(meta["end_date"]) + timedelta(days=1)
        ).isoformat() + "T00:00:00+00:00"
        result = run_news_worker(
            "score_chat",
            postgres_conn_id=BACKFILL_CFG["postgres_conn_id"],
            worker_python=BACKFILL_CFG["worker_python"],
            repo_root=ROOT,
            config=CHAT_CFG,
            model_key=model_key,
            domain=meta["domain"],
            codes=meta["codes"],
            api_key=api_key,
            published_start=pub_start,
            published_end=pub_end,
            max_per_entity_per_day=meta["max_articles_per_entity_per_day_chat"],
            max_workers=meta.get("chat_max_workers"),
            score_by_version=bool(meta.get("score_by_version", False)),
        )
        LOG.info("Backfill chat scoring [%s] summary: %s", model_key, result)
        return result

    def _run_backfill_decisions_model(meta: dict[str, Any], model_key: str) -> dict[str, Any]:
        if meta.get("skip_scoring"):
            return {"model_key": model_key, "skipped": True, "reason": "skip_scoring"}
        if model_key not in meta["models"] or model_key not in DECISIONS_CFG.get("models", {}):
            return {"model_key": model_key, "skipped": True, "reason": "not_selected"}
        api_key = Variable.get(DECISIONS_CFG["api"]["api_key_var"])
        pub_start = f"{meta['start_date']}T00:00:00+00:00"
        pub_end = (
            date.fromisoformat(meta["end_date"]) + timedelta(days=1)
        ).isoformat() + "T00:00:00+00:00"
        result = run_news_worker(
            "score_decisions",
            postgres_conn_id=BACKFILL_CFG["postgres_conn_id"],
            worker_python=BACKFILL_CFG["worker_python"],
            repo_root=ROOT,
            config=DECISIONS_CFG,
            model_key=model_key,
            domain=meta["domain"],
            codes=meta["codes"],
            api_key=api_key,
            published_start=pub_start,
            published_end=pub_end,
            max_per_entity_per_day=meta["max_articles_per_entity_per_day_decisions"],
            max_workers=meta.get("decisions_max_workers"),
            score_by_version=bool(meta.get("score_by_version", False)),
        )
        LOG.info("Backfill decisions scoring [%s] summary: %s", model_key, result)
        return result

    @task
    def score_gdelt_gemini(meta: dict[str, Any]) -> dict[str, Any]:
        return _run_backfill_chat_model(meta, "gdelt_gemini")

    @task
    def score_gdelt_gpt(meta: dict[str, Any]) -> dict[str, Any]:
        return _run_backfill_chat_model(meta, "gdelt_gpt")

    @task
    def score_gdelt_gemini_decision(meta: dict[str, Any]) -> dict[str, Any]:
        return _run_backfill_decisions_model(meta, "gdelt_gemini_decision")

    @task
    def score_gdelt_jev(meta: dict[str, Any]) -> dict[str, Any]:
        return _run_backfill_decisions_model(meta, "gdelt_jev")

    @task
    def score_gdelt_luna_decision(meta: dict[str, Any]) -> dict[str, Any]:
        return _run_backfill_decisions_model(meta, "gdelt_luna_decision")

    @task
    def publish_historical_snapshots(
        meta: dict[str, Any],
        gemini_res: dict[str, Any],
        gpt_res: dict[str, Any],
        gemini_decision_res: dict[str, Any],
        jev_res: dict[str, Any],
        luna_decision_res: dict[str, Any],
    ) -> dict[str, Any]:
        del gemini_res, gpt_res, gemini_decision_res, jev_res, luna_decision_res
        if not meta.get("publish_snapshots") or meta["domain"] != "global_stock":
            return {"published": 0, "skipped": 0}

        model_map = dict(SNAPSHOT_CFG["backends"]["news_intelligence"]["default_models"])
        selected_models = [(mk, model_map[mk]) for mk in meta["models"] if mk in model_map]
        profiles = list(meta["profiles"])
        days = _iter_dates(meta["start_date"], meta["end_date"])
        today_paris = datetime.now(PARIS).date()

        hook = PostgresHook(postgres_conn_id=BACKFILL_CFG["postgres_conn_id"])
        conn = hook.get_conn()
        published_count = 0
        skipped_existing = 0
        skipped_future_cutoff = 0
        try:
            with conn.cursor() as cur:
                cur.execute("SET TIME ZONE 'UTC'")
                cur.execute(f"SELECT ticker, id FROM {SNAPSHOT_CFG['db']['company_table']}")
                companies = dict(cur.fetchall())

                cur.execute(
                    """
                    SELECT profile, model_key, signal_date
                    FROM stoxx600_strategy.session_snapshots
                    WHERE signal_date BETWEEN %s AND %s
                      AND model_key = ANY(%s)
                    """,
                    (meta["start_date"], meta["end_date"], [mk for mk, _ in selected_models]),
                )
                existing_keys = {(p, mk, sd) for p, mk, sd in cur.fetchall()}

                for day in days:
                    if not is_master_run_day(day):
                        continue
                    for profile in profiles:
                        trade_day = (
                            day
                            if profile == "aggressive"
                            else next_master_run_day(day, include_current=False).date()
                        )
                        if trade_day > today_paris:
                            skipped_future_cutoff += len(selected_models)
                            continue
                        for model_key, model_name in selected_models:
                            if (profile, model_key, day) in existing_keys:
                                skipped_existing += 1
                                continue
                            evidence = load_news_intelligence_evidence(
                                cur,
                                profile=profile,
                                model_key=model_key,
                                model_name=model_name,
                                signal_date=day.isoformat(),
                                trade_date=trade_day.isoformat(),
                                domain=meta["domain"],
                                source_provider="gdelt",
                                ingestion_runs_table=SNAPSHOT_CFG["db"]["ingestion_runs_table"],
                                backfill_mode=True,
                            )
                            try:
                                payload = build_from_airflow(
                                    evidence,
                                    cur=cur,
                                    eval_cutoff_override=datetime.now(UTC) + timedelta(seconds=1),
                                    bucket_by_published=True,
                                    allow_seendate_fallback=bool(meta["allow_seendate_fallback"]),
                                    allow_unevaluated_backfill=True,
                                )
                            except ValueError as exc:
                                if "Cannot finalize inputs before cutoff" in str(exc):
                                    skipped_future_cutoff += 1
                                    continue
                                raise
                            publish(cur, payload, companies)
                            published_count += 1
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

        result = {
            "published": published_count,
            "skipped_existing": skipped_existing,
            "skipped_future_cutoff": skipped_future_cutoff,
        }
        LOG.info("Published historical GDELT snapshots: %s", result)
        return result

    meta_task = discover_and_fetch_range()
    gemini_task = score_gdelt_gemini(meta_task)
    gpt_task = score_gdelt_gpt(meta_task)
    gemini_dec_task = score_gdelt_gemini_decision(meta_task)
    jev_task = score_gdelt_jev(meta_task)
    luna_dec_task = score_gdelt_luna_decision(meta_task)
    publish_historical_snapshots(
        meta_task, gemini_task, gpt_task, gemini_dec_task, jev_task, luna_dec_task
    )
