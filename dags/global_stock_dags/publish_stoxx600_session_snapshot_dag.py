from __future__ import annotations

import logging
from collections.abc import Mapping
from datetime import UTC, date, datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo

from airflow import DAG
from airflow.decorators import task
from airflow.models import Variable
from airflow.operators.python import get_current_context
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.timetables.interval import CronDataIntervalTimetable

from plugins.common.config import load_yaml_config
from plugins.stoxx600.publisher import (
    PROFILE_SUFFIX,
    build_from_airflow,
    load_collection_evidence,
    load_news_intelligence_evidence,
    publish,
)
from plugins.stoxx600.trading_calendar import (
    is_master_run_day,
    next_master_run_day,
    previous_master_run_day,
)

LOG = logging.getLogger(__name__)

CONFIG = load_yaml_config("global_stock_configs/stoxx600_session_snapshot.yml")[
    "stoxx600_session_snapshot"
]
DB_CFG = CONFIG["db"]
BACKENDS_CFG = CONFIG["backends"]
SCHEDULE_TZ = CONFIG.get("timezone", "Europe/Paris")


def _model_key_from_name(model_name: str, source_backend: str) -> str:
    prefix = "gdelt_" if source_backend == "news_intelligence" else ""
    if model_name.startswith("google/gemini-decision-"):
        return f"{prefix}gemini_decision"
    if model_name.startswith("google/gemini-"):
        return f"{prefix}gemini"
    if model_name.startswith("openai/gpt-"):
        return f"{prefix}gpt"
    if model_name.startswith("typesafe/jev-"):
        return f"{prefix}jev"
    raise ValueError(f"Unsupported STOXX600 sentiment model family: {model_name!r}")


def _to_paris_datetime(value: Any) -> datetime:
    """Convert Pendulum/stdlib datetime safely into Europe/Paris stdlib datetime."""
    if isinstance(value, datetime):
        if value.tzinfo is None:
            utc_dt = datetime(
                value.year,
                value.month,
                value.day,
                value.hour,
                value.minute,
                value.second,
                value.microsecond,
                tzinfo=UTC,
            )
        else:
            utc_dt = datetime.fromtimestamp(value.timestamp(), tz=UTC)
    else:
        text = str(value).strip()
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        parsed = datetime.fromisoformat(text)
        utc_dt = parsed.astimezone(UTC) if parsed.tzinfo else parsed.replace(tzinfo=UTC)
    return utc_dt.astimezone(ZoneInfo(SCHEDULE_TZ))


def _resolve_profile(conf: Mapping[str, Any], context: Mapping[str, Any]) -> str:
    explicit = str(conf.get("profile") or "").strip().lower()
    if explicit:
        return explicit
    dag_run = context["dag_run"]
    if getattr(dag_run, "run_type", None) == "manual":
        ref = context["logical_date"]
    else:
        ref = context.get("data_interval_end") or context["logical_date"]
    paris_dt = _to_paris_datetime(ref)
    return "conservative" if paris_dt.hour < 12 else "aggressive"


def _resolve_session_dates(
    profile: str,
    conf: Mapping[str, Any],
    context: Mapping[str, Any],
) -> tuple[str, str]:
    """Resolve (signal_date, trade_date) from dag_run.conf or Europe/Paris run date."""
    if profile not in PROFILE_SUFFIX:
        raise ValueError(
            f"dag_run.conf['profile'] must be one of {sorted(PROFILE_SUFFIX)}; got {profile!r}"
        )
    if conf.get("signal_date") and conf.get("trade_date"):
        return (
            date.fromisoformat(str(conf["signal_date"])).isoformat(),
            date.fromisoformat(str(conf["trade_date"])).isoformat(),
        )
    if conf.get("signal_date"):
        signal_day = date.fromisoformat(str(conf["signal_date"]))
        trade_day = (
            signal_day
            if profile == "aggressive"
            else next_master_run_day(signal_day, include_current=False).date()
        )
        return signal_day.isoformat(), trade_day.isoformat()

    dag_run = context["dag_run"]
    if getattr(dag_run, "run_type", None) == "manual":
        reference_dt = context["logical_date"]
    else:
        reference_dt = context.get("data_interval_end") or context["logical_date"]
    paris_day = _to_paris_datetime(reference_dt).date()
    trade_day = date.fromisoformat(str(conf["trade_date"])) if conf.get("trade_date") else paris_day
    signal_day = (
        trade_day
        if profile == "aggressive"
        else previous_master_run_day(trade_day, include_current=False).date()
    )
    return signal_day.isoformat(), trade_day.isoformat()


def _resolve_backends(conf: Mapping[str, Any]) -> list[str]:
    requested = (
        str(
            conf.get("source_backend")
            or CONFIG.get("default_source_backend", "raw_global_stock_data")
        )
        .strip()
        .lower()
    )
    if requested == "all":
        return ["raw_global_stock_data", "news_intelligence"]
    if requested in {"marketaux", "raw_global_stock_data"}:
        return ["raw_global_stock_data"]
    if requested in {"gdelt", "news_intelligence"}:
        return ["news_intelligence"]
    raise ValueError(f"Unsupported source_backend: {requested!r}")


def _resolve_models_for_backend(
    source_backend: str,
    conf: Mapping[str, Any],
) -> list[tuple[str, str]]:
    """Resolve [(model_key, model_name)] for one source backend."""
    req_key = conf.get("model_key")
    req_name = conf.get("model_name")
    if req_key and req_name:
        return [(str(req_key), str(req_name))]
    if req_name:
        return [(_model_key_from_name(str(req_name), source_backend), str(req_name))]

    backend_cfg = BACKENDS_CFG[source_backend]
    default_map = dict(backend_cfg.get("default_models") or {})

    if source_backend == "raw_global_stock_data":
        models_var = CONFIG.get("models_var", "stoxx_sentiment_models")
        configured = Variable.get(models_var, default_var="", deserialize_json=False)
        if configured:
            var_pairs = [
                (_model_key_from_name(m.strip(), source_backend), m.strip())
                for m in configured.split(",")
                if m.strip()
            ]
            default_map = dict(var_pairs)

    pairs: list[tuple[str, str]] = []
    for model_key, model_name in default_map.items():
        if req_key and model_key != str(req_key):
            continue
        pairs.append((str(model_key), str(model_name)))
    if not pairs:
        raise ValueError(
            f"No STOXX600 sentiment models resolved for backend={source_backend} (model_key={req_key!r})"
        )
    return pairs


SCHEDULE_EXPR = CONFIG.get("schedule")
SCHEDULE = CronDataIntervalTimetable(SCHEDULE_EXPR, timezone=SCHEDULE_TZ) if SCHEDULE_EXPR else None


with DAG(
    dag_id="publish_stoxx600_session_snapshot_dag",
    description=(
        "Verify pre-cutoff STOXX600 coverage from DB (GDELT news_intelligence and/or Marketaux) "
        "and publish immutable session snapshots into stoxx600_strategy"
    ),
    default_args={
        "owner": "global-stock-data",
        "depends_on_past": False,
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
    },
    schedule=SCHEDULE,
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    tags=["stock", "global", "stoxx600", "strategy", "snapshot", "publish"],
) as dag:

    @task
    def publish_session_snapshot() -> dict[str, Any]:
        context = get_current_context()
        dag_run = context["dag_run"]
        conf = (dag_run.conf or {}) if dag_run else {}
        profile = _resolve_profile(conf, context)
        signal_date, trade_date = _resolve_session_dates(profile, conf, context)
        if (
            not conf.get("trade_date")
            and not conf.get("signal_date")
            and not is_master_run_day(date.fromisoformat(trade_date))
        ):
            LOG.info(
                "Skipping STOXX600 snapshot publish on non-trading holiday trade_date=%s (profile=%s)",
                trade_date,
                profile,
            )
            return {
                "profile": profile,
                "signal_date": signal_date,
                "trade_date": trade_date,
                "status": "skipped_holiday",
                "published": [],
            }
        collection_run_id = conf.get("collection_run_id") or None
        backends = _resolve_backends(conf)
        allow_seendate = bool(
            conf.get("allow_seendate_fallback", CONFIG.get("allow_seendate_fallback", True))
        )

        hook = PostgresHook(postgres_conn_id=DB_CFG["postgres_conn_id"])
        conn = hook.get_conn()
        published: list[dict[str, Any]] = []
        try:
            with conn.cursor() as cursor:
                cursor.execute("SET TIME ZONE 'UTC'")
                cursor.execute(f"SELECT ticker, id FROM {DB_CFG['company_table']}")
                companies = dict(cursor.fetchall())

                for source_backend in backends:
                    backend_cfg = BACKENDS_CFG[source_backend]
                    model_pairs = _resolve_models_for_backend(source_backend, conf)
                    for model_key, model_name in model_pairs:
                        if source_backend == "news_intelligence":
                            evidence = load_news_intelligence_evidence(
                                cursor,
                                profile=profile,
                                model_key=model_key,
                                model_name=model_name,
                                signal_date=signal_date,
                                trade_date=trade_date,
                                collection_run_id=collection_run_id,
                                domain=str(backend_cfg.get("domain", "global_stock")),
                                source_provider=str(backend_cfg.get("news_source", "gdelt")),
                                ingestion_runs_table=DB_CFG["ingestion_runs_table"],
                            )
                        else:
                            evidence = load_collection_evidence(
                                cursor,
                                profile=profile,
                                model_key=model_key,
                                model_name=model_name,
                                signal_date=signal_date,
                                trade_date=trade_date,
                                collection_run_id=collection_run_id,
                                collection_runs_table=DB_CFG["collection_runs_table"],
                            )
                        payload = build_from_airflow(
                            evidence,
                            cur=cursor,
                            allow_seendate_fallback=allow_seendate,
                        )
                        publish(cursor, payload, companies)
                        published.append(
                            {
                                "source_backend": source_backend,
                                "news_source": evidence.get("news_source"),
                                "profile": payload["profile"],
                                "model_key": payload["model_key"],
                                "model_name": payload["model_name"],
                                "signal_date": payload["signal_date"],
                                "trade_date": payload["trade_date"],
                                "collection_run_id": evidence["collection_run_id"],
                                "scored_tickers": len(payload["scores"]),
                                "top_news_count": len(payload["top_news"]),
                                "top_score_count": len(payload["top_score"]),
                            }
                        )
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

        summary = {
            "profile": profile,
            "signal_date": signal_date,
            "trade_date": trade_date,
            "backends": backends,
            "published_count": len(published),
            "sessions": published,
        }
        LOG.info("Published STOXX600 session snapshots: %s", summary)
        return summary

    publish_session_snapshot()
