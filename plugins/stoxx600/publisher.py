"""Pure STOXX600 session bucketing, cutoff verification, and snapshot publisher.

Separated from the runtime trading app (no MongoDB/CSV/legacy collector dependencies).
Can be invoked both inside a scheduled ETL task (via an open PostgresHook cursor) and
from backfill/reconciliation tools.
"""

import json
from datetime import date, datetime, time, timedelta, timezone
from hashlib import sha256
from zoneinfo import ZoneInfo

import pandas as pd
from psycopg2.extras import Json

try:
    from plugins.stoxx600.trading_calendar import (
        is_trading_day,
        next_master_run_day,
        next_trading_day,
        previous_master_run_day,
        previous_trading_day,
        resolve_calendar_key,
    )
except ImportError:
    from paper_trading.trading_calendar import (
        is_trading_day,
        next_master_run_day,
        next_trading_day,
        previous_master_run_day,
        previous_trading_day,
        resolve_calendar_key,
    )

UTC = timezone.utc

PARIS = ZoneInfo("Europe/Paris")
KINDS = {"top_news": "Daily Top 50", "top_score": "Daily Top 50 (Avg Score)"}
PROFILE_SUFFIX = {"conservative": "_live", "aggressive": "_live_aggr"}


def encode(payload):
    return json.dumps(payload, sort_keys=True, default=str, allow_nan=False)


def session_cutoff_utc(profile, trade_day):
    clock = time(15) if profile == "aggressive" else time(0)
    return datetime.combine(trade_day, clock, PARIS).astimezone(UTC)


def _to_paris_naive_timestamp(value, cutoff_tz: str = "Europe/Paris"):
    ts = pd.to_datetime(value, errors="coerce")
    if pd.isna(ts):
        return pd.NaT
    if getattr(ts, "tzinfo", None) is not None:
        ts = ts.tz_convert(ZoneInfo(cutoff_tz))
    return pd.Timestamp(ts.tz_localize(None))


def bucket_date_from_article(
    collected_at,
    published_at,
    ticker: str = None,
    exchange: str = None,
    calendar_key: str = None,
    bucket_mode: str = "previous_trading_day",
    bucket_time_source: str = "collected_at",
    cutoff_hour: int = 15,
    cutoff_tz: str = "Europe/Paris",
):
    """Assign an article timestamp to its trading signal bucket."""
    time_source = str(bucket_time_source or "collected_at").strip().lower()
    if time_source in {"published", "published_at"}:
        base_ts = _to_paris_naive_timestamp(published_at, cutoff_tz=cutoff_tz)
    else:
        base_ts = _to_paris_naive_timestamp(collected_at, cutoff_tz=cutoff_tz)
        if pd.isna(base_ts):
            base_ts = _to_paris_naive_timestamp(published_at, cutoff_tz=cutoff_tz)
    if pd.isna(base_ts):
        return pd.NaT
    ck = (
        str(calendar_key).strip().lower()
        if calendar_key is not None
        else resolve_calendar_key(ticker=ticker, exchange=exchange)
    )
    mode = str(bucket_mode or "").strip().lower()
    if mode == "same_day_cutoff":
        decision_day = base_ts.normalize()
        cutoff = datetime.combine(decision_day, time(hour=int(cutoff_hour), minute=0))
        if (
            previous_trading_day(decision_day, include_current=True, calendar_key=ck)
            == decision_day
            and base_ts <= cutoff
        ):
            return decision_day
        return previous_trading_day(decision_day, include_current=False, calendar_key=ck)
    return previous_trading_day(base_ts, include_current=True, calendar_key=ck)


def conservative_signal_day(ts_utc, calendar_key):
    """Map a pre-cutoff UTC timestamp to its Conservative signal_date (Europe/Paris)."""
    paris_naive = pd.Timestamp(ts_utc).tz_convert(PARIS).tz_localize(None)
    return previous_trading_day(paris_naive, include_current=True, calendar_key=calendar_key)


def parse_utc_timestamp(value, label="timestamp"):
    if value is None:
        return None
    if isinstance(value, str):
        ts = pd.Timestamp(value)
        if ts.tzinfo is None:
            raise ValueError(f"{label} must include an explicit timezone offset")
        return ts.tz_convert(UTC).to_pydatetime()
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


def resolve_strategy_universe(cur=None):
    """Resolve the canonical 510-ticker STOXX600 universe from PostgreSQL."""
    if cur is not None:
        cur.execute(
            """SELECT ticker FROM raw_global_stock_data.companies
               WHERE universe = 'STOXX600' AND is_active = TRUE AND ticker NOT LIKE '%.MI'
               ORDER BY ticker"""
        )
        rows = [row[0] for row in cur.fetchall()]
        if rows:
            return set(rows)
        cur.execute(
            """SELECT ticker FROM raw_global_stock_data.companies
               WHERE ticker <> 'LYYA.XETRA' AND ticker NOT LIKE '%.MI'
               ORDER BY ticker"""
        )
        rows = [row[0] for row in cur.fetchall()]
        if rows:
            return set(rows)
    return set()


def _with_reader_cursor(cur):
    if cur is not None:
        return None, cur
    from paper_trading.airflow_inputs import reader

    cm = reader()
    return cm, cm.__enter__()


def load_collection_evidence(
    cur,
    *,
    profile: str,
    model_key: str,
    model_name: str,
    signal_date: str,
    trade_date: str,
    collection_run_id: str | None = None,
    collection_runs_table: str = "stoxx600_strategy.collection_runs",
) -> dict:
    """Load verified pre-cutoff coverage evidence from stoxx600_strategy.collection_runs."""
    signal = date.fromisoformat(str(signal_date))
    trade = date.fromisoformat(str(trade_date))
    expected_trade = (
        signal
        if profile == "aggressive"
        else next_master_run_day(signal, include_current=False).date()
    )
    if profile not in PROFILE_SUFFIX or trade != expected_trade:
        raise ValueError("The signal and trade dates do not match the selected profile")

    cutoff = session_cutoff_utc(profile, trade)
    window_start = datetime.combine(signal, time(0), PARIS).astimezone(UTC)
    if collection_run_id:
        cur.execute(
            f"""SELECT run_id, dag_id, completed_at, complete_tickers,
                       failed_tickers, status, metadata
                FROM {collection_runs_table}
                WHERE run_id = %s""",
            (collection_run_id,),
        )
        row = cur.fetchone()
        if row is None:
            raise ValueError(
                f"Collection run not found in {collection_runs_table}: {collection_run_id}"
            )
    else:
        cur.execute(
            f"""SELECT run_id, dag_id, completed_at, complete_tickers,
                       failed_tickers, status, metadata
                FROM {collection_runs_table}
                WHERE status = 'complete'
                  AND completed_at < %s
                  AND completed_at >= %s
                ORDER BY completed_at DESC
                LIMIT 1""",
            (cutoff, window_start),
        )
        row = cur.fetchone()
        if row is None:
            raise ValueError(
                f"No complete pre-cutoff collection run found in {collection_runs_table} "
                f"for {profile} {signal_date} "
                f"(window [{window_start.isoformat()}..{cutoff.isoformat()}))"
            )

    run_id, dag_id, completed_at, complete_tickers, failed_tickers, status, metadata = row
    completed_utc = parse_utc_timestamp(completed_at, label="completed_at")
    if status != "complete":
        raise ValueError(
            f"Collection run {run_id} has status={status!r} "
            f"(failed={len(failed_tickers or {})}); cannot publish incomplete session"
        )
    if completed_utc is None or completed_utc >= cutoff:
        raise ValueError(
            f"Collection run {run_id} completed at "
            f"{completed_utc.isoformat() if completed_utc else None} "
            f">= cutoff {cutoff.isoformat()}"
        )
    if failed_tickers:
        raise ValueError(
            f"Collection run {run_id} recorded failed tickers: {sorted(failed_tickers)[:10]}"
        )
    return {
        "profile": profile,
        "model_key": model_key,
        "model_name": model_name,
        "signal_date": str(signal),
        "trade_date": str(trade),
        "source_backend": "raw_global_stock_data",
        "news_source": "marketaux",
        "collection_run_id": run_id,
        "collection_dag_id": dag_id,
        "collection_completed_at": completed_utc.isoformat(),
        "complete_tickers": sorted(set(complete_tickers or ())),
        "collection_metadata": metadata or {},
    }


MODEL_FAMILY_PREFIXES = {
    "gpt": ("openai/gpt-",),
    "gemini": ("google/gemini-2.", "google/gemini-3."),
    "gdelt_gpt": ("openai/gpt-",),
    "gdelt_gemini": ("google/gemini-2.", "google/gemini-3."),
    "gdelt_gemini_decision": ("google/gemini-decision-",),
    "gdelt_jev": ("typesafe/jev-",),
    "gdelt_luna_decision": ("openai/gpt-6-luna-decision",),
    "marketaux_gpt": ("openai/gpt-",),
    "marketaux_gemini": ("google/gemini-2.", "google/gemini-3."),
    "marketaux_gemini_decision": ("google/gemini-decision-",),
    "marketaux_jev": ("typesafe/jev-",),
    "marketaux_luna_decision": ("openai/gpt-6-luna-decision",),
    "gemini_decision": ("google/gemini-decision-",),
    "jev": ("typesafe/jev-",),
    "luna_decision": ("openai/gpt-6-luna-decision",),
}


def validate_model_family(model_key: str, model_name: str) -> None:
    prefixes = MODEL_FAMILY_PREFIXES.get(model_key)
    if prefixes is None:
        raise ValueError(f"Unsupported model_key: {model_key!r}")
    name = str(model_name)
    if not any(name.startswith(p) for p in prefixes):
        raise ValueError(f"Model family {model_name!r} does not match model_key {model_key!r}")
    if model_key in {"gpt", "gdelt_gpt", "marketaux_gpt"} and "decision" in name.lower():
        raise ValueError(
            f"Decisions model {model_name!r} cannot be mapped to chat model_key {model_key!r}"
        )


def load_news_intelligence_evidence(
    cur,
    *,
    profile: str,
    model_key: str,
    model_name: str,
    signal_date: str,
    trade_date: str,
    collection_run_id: str | None = None,
    domain: str = "global_stock",
    source_provider: str = "gdelt",
    ingestion_runs_table: str = "news_intelligence.ingestion_runs",
    backfill_mode: bool = False,
) -> dict:
    """Load verified coverage evidence from news_intelligence.ingestion_runs."""
    signal = date.fromisoformat(str(signal_date))
    trade = date.fromisoformat(str(trade_date))
    expected_trade = (
        signal
        if profile == "aggressive"
        else next_master_run_day(signal, include_current=False).date()
    )
    if profile not in PROFILE_SUFFIX or trade != expected_trade:
        raise ValueError("The signal and trade dates do not match the selected profile")

    cutoff = session_cutoff_utc(profile, trade)
    window_start = datetime.combine(signal, time(0), PARIS).astimezone(UTC)
    if collection_run_id:
        cur.execute(
            f"""SELECT run_id, dag_id, source_provider, completed_at,
                       complete_codes, failed_codes, status, metadata
                FROM {ingestion_runs_table}
                WHERE run_id = %s AND domain = %s""",
            (collection_run_id, domain),
        )
        row = cur.fetchone()
        if row is None:
            raise ValueError(
                f"Ingestion run not found in {ingestion_runs_table}: {collection_run_id}"
            )
    elif backfill_mode:
        cur.execute(
            f"""SELECT run_id, dag_id, source_provider, completed_at,
                       complete_codes, failed_codes, status, metadata
                FROM {ingestion_runs_table}
                WHERE domain = %s
                  AND source_provider = %s
                  AND status = 'complete'
                  AND window_start < %s
                  AND window_end > %s
                ORDER BY window_end DESC, completed_at DESC
                LIMIT 1""",
            (domain, source_provider, cutoff, window_start),
        )
        row = cur.fetchone()
        if row is None:
            raise ValueError(
                f"No complete historical backfill ingestion run found in {ingestion_runs_table} "
                f"covering [{window_start.isoformat()}..{cutoff.isoformat()}) "
                f"for domain={domain} source={source_provider} {profile} {signal_date}"
            )
    else:
        cur.execute(
            f"""SELECT run_id, dag_id, source_provider, completed_at,
                       complete_codes, failed_codes, status, metadata
                FROM {ingestion_runs_table}
                WHERE domain = %s
                  AND source_provider = %s
                  AND status = 'complete'
                  AND completed_at < %s
                  AND completed_at >= %s
                ORDER BY completed_at DESC
                LIMIT 1""",
            (domain, source_provider, cutoff, window_start),
        )
        row = cur.fetchone()
        if row is None:
            raise ValueError(
                f"No complete pre-cutoff ingestion run found in {ingestion_runs_table} "
                f"for domain={domain} source={source_provider} {profile} {signal_date}"
            )

    run_id, dag_id, provider, completed_at, complete_codes, failed_codes, status, metadata = row
    completed_utc = parse_utc_timestamp(completed_at, label="completed_at")
    if status != "complete":
        raise ValueError(
            f"Ingestion run {run_id} has status={status!r} "
            f"(failed={len(failed_codes or {})}); cannot publish incomplete session"
        )
    if not backfill_mode and (completed_utc is None or completed_utc >= cutoff):
        raise ValueError(
            f"Ingestion run {run_id} completed at "
            f"{completed_utc.isoformat() if completed_utc else None} "
            f">= cutoff {cutoff.isoformat()}"
        )
    if failed_codes:
        raise ValueError(
            f"Ingestion run {run_id} recorded failed codes: {sorted(failed_codes)[:10]}"
        )
    return {
        "profile": profile,
        "model_key": model_key,
        "model_name": model_name,
        "signal_date": str(signal),
        "trade_date": str(trade),
        "source_backend": "news_intelligence",
        "news_source": str(provider or source_provider),
        "domain": domain,
        "collection_run_id": run_id,
        "collection_dag_id": dag_id,
        "collection_completed_at": completed_utc.isoformat() if completed_utc else None,
        "complete_tickers": sorted(set(complete_codes or ())),
        "collection_metadata": metadata or {},
        "backfill_mode": bool(backfill_mode),
    }


def build_from_airflow(
    evidence,
    cur=None,
    eval_cutoff_override=None,
    bucket_by_published=False,
    allow_seendate_fallback=False,
    allow_unevaluated_backfill=False,
):
    """Build and verify an immutable session snapshot payload from PostgreSQL articles/scores."""
    profile, model_key = evidence["profile"], evidence["model_key"]
    m = evidence["model_name"]
    signal, trade = (date.fromisoformat(evidence[k]) for k in ("signal_date", "trade_date"))
    expected_trade = (
        signal
        if profile == "aggressive"
        else next_master_run_day(signal, include_current=False).date()
    )
    if profile not in PROFILE_SUFFIX or trade != expected_trade:
        raise ValueError("The signal and trade dates do not match the selected profile")
    validate_model_family(model_key, m)
    cutoff = session_cutoff_utc(profile, trade)
    if datetime.now(UTC) < cutoff:
        raise ValueError("Cannot finalize inputs before cutoff")
    eval_cutoff = cutoff
    coverage = dict(evidence)
    if eval_cutoff_override is not None:
        eval_cutoff = parse_utc_timestamp(eval_cutoff_override, label="eval_cutoff_override")
        coverage["eval_cutoff_override"] = eval_cutoff.isoformat()
    if bucket_by_published:
        coverage["bucket_time_source"] = "published_at"
    if allow_seendate_fallback:
        coverage["allow_seendate_fallback"] = True
    if not evidence.get("collection_run_id"):
        raise ValueError("Collection run ID is required")

    source_backend = str(evidence.get("source_backend") or "raw_global_stock_data")
    news_source = str(
        evidence.get("news_source")
        or ("gdelt" if source_backend == "news_intelligence" else "marketaux")
    )
    fetch_start = min(
        previous_master_run_day(signal, include_current=False),
        pd.Timestamp(signal) - pd.Timedelta(days=15),
    )

    cm, active_cur = _with_reader_cursor(cur)
    try:
        universe = resolve_strategy_universe(active_cur)
        checked = evidence["complete_tickers"]
        if not universe or set(checked) != universe:
            raise ValueError("Collection evidence must cover precisely the configured universe")

        if source_backend == "news_intelligence":
            domain = str(evidence.get("domain") or "global_stock")
            fetch_start_utc = fetch_start.to_pydatetime().replace(tzinfo=UTC)
            pub_expr = (
                "COALESCE(a.published_at, a.gdelt_seendate)"
                if allow_seendate_fallback
                else "a.published_at"
            )
            if bucket_by_published:
                active_cur.execute(
                    f"""SELECT e.canonical_code, a.id, a.published_at, a.gdelt_seendate,
                               a.fetched_at, s.id, s.is_relevant, s.score_100,
                               s.evaluated_at, a.title, a.url
                        FROM news_intelligence.article_entities ae
                        JOIN news_intelligence.entities e ON e.id = ae.entity_id
                        JOIN news_intelligence.articles a ON a.id = ae.article_id
                        LEFT JOIN LATERAL (
                            SELECT sc.id, sc.is_relevant, sc.score_100, sc.evaluated_at
                            FROM news_intelligence.article_scores sc
                            WHERE sc.article_id = ae.article_id
                              AND sc.entity_id = ae.entity_id
                              AND sc.model_name = %s
                              AND sc.model_key = %s
                              AND sc.status = 'success'
                            ORDER BY sc.evaluated_at DESC, sc.id DESC
                            LIMIT 1
                        ) s ON TRUE
                        WHERE e.domain = %s
                          AND e.canonical_code = ANY(%s)
                          AND a.source_provider = %s
                          AND a.fetch_status = 'success'
                          AND {pub_expr} IS NOT NULL
                          AND {pub_expr} < %s
                          AND {pub_expr} >= %s
                        ORDER BY e.canonical_code, {pub_expr}, a.id""",
                    (m, model_key, domain, sorted(universe), news_source, cutoff, fetch_start_utc),
                )
            else:
                signal_start_utc = datetime.combine(signal, time(0), PARIS).astimezone(UTC)
                prev_master_start_utc = datetime.combine(
                    previous_master_run_day(signal, include_current=False).date(),
                    time(0),
                    PARIS,
                ).astimezone(UTC)
                pub_floor_utc = min(prev_master_start_utc, signal_start_utc - timedelta(days=3))
                coverage["publication_floor_utc"] = pub_floor_utc.isoformat()
                active_cur.execute(
                    f"""SELECT e.canonical_code, a.id, a.published_at, a.gdelt_seendate,
                               a.fetched_at, s.id, s.is_relevant, s.score_100,
                               s.evaluated_at, a.title, a.url
                        FROM news_intelligence.article_entities ae
                        JOIN news_intelligence.entities e ON e.id = ae.entity_id
                        JOIN news_intelligence.articles a ON a.id = ae.article_id
                        LEFT JOIN LATERAL (
                            SELECT sc.id, sc.is_relevant, sc.score_100, sc.evaluated_at
                            FROM news_intelligence.article_scores sc
                            WHERE sc.article_id = ae.article_id
                              AND sc.entity_id = ae.entity_id
                              AND sc.model_name = %s
                              AND sc.model_key = %s
                              AND sc.status = 'success'
                            ORDER BY sc.evaluated_at DESC, sc.id DESC
                            LIMIT 1
                        ) s ON TRUE
                        WHERE e.domain = %s
                          AND e.canonical_code = ANY(%s)
                          AND a.source_provider = %s
                          AND a.fetch_status = 'success'
                          AND {pub_expr} IS NOT NULL
                          AND {pub_expr} < %s
                          AND {pub_expr} >= %s
                          AND a.fetched_at IS NOT NULL
                          AND a.fetched_at < %s
                          AND a.fetched_at >= %s
                        ORDER BY e.canonical_code, a.fetched_at, a.id""",
                    (
                        m,
                        model_key,
                        domain,
                        sorted(universe),
                        news_source,
                        cutoff,
                        pub_floor_utc,
                        cutoff,
                        fetch_start_utc,
                    ),
                )
            raw_rows = active_cur.fetchall()
            rows = []
            for (
                ticker,
                article,
                pub,
                seendate,
                fetched,
                evaluation,
                relevant,
                score_100,
                evaluated,
                title,
                url,
            ) in raw_rows:
                effective_pub = pub if pub is not None else seendate
                pub_source = "published_at" if pub is not None else "gdelt_seendate"
                rows.append(
                    (
                        ticker,
                        article,
                        effective_pub,
                        fetched,
                        evaluation,
                        relevant,
                        score_100,
                        evaluated,
                        title,
                        url,
                        pub_source,
                    )
                )
        else:
            if bucket_by_published:
                active_cur.execute(
                    """SELECT c.ticker, n.id, n.published_at, n.fetched_at, se.id, se.is_relevant,
                              se.sentiment_score, se.evaluated_at, n.title, n.url
                       FROM raw_global_stock_data.news_articles n
                       JOIN raw_global_stock_data.companies c ON c.id=n.company_id
                       LEFT JOIN raw_global_stock_data.sentiment_evaluations se
                           ON se.article_id=n.id AND se.model_name=%s
                       WHERE c.ticker=ANY(%s) AND n.published_at < %s AND n.published_at >= %s
                       ORDER BY c.ticker, n.published_at, n.id""",
                    (m, sorted(universe), cutoff.replace(tzinfo=None), fetch_start),
                )
            else:
                active_cur.execute(
                    """SELECT c.ticker, n.id, n.published_at, n.fetched_at, se.id, se.is_relevant,
                              se.sentiment_score, se.evaluated_at, n.title, n.url
                       FROM raw_global_stock_data.news_articles n
                       JOIN raw_global_stock_data.companies c ON c.id=n.company_id
                       LEFT JOIN raw_global_stock_data.sentiment_evaluations se
                           ON se.article_id=n.id AND se.model_name=%s
                       WHERE c.ticker=ANY(%s) AND n.published_at < %s AND n.fetched_at < %s
                         AND n.fetched_at >= %s
                       ORDER BY c.ticker, n.fetched_at, n.id""",
                    (
                        m,
                        sorted(universe),
                        cutoff.replace(tzinfo=None),
                        cutoff.replace(tzinfo=None),
                        fetch_start,
                    ),
                )
            rows = [(*row, "published_at") for row in active_cur.fetchall()]
    finally:
        if cm is not None:
            cm.__exit__(None, None, None)

    articles = {}
    in_bucket_rows = 0
    evaluated_rows = 0
    unevaluated_skipped = 0
    for (
        ticker,
        article,
        pub,
        fetched,
        evaluation,
        relevant,
        raw_score,
        evaluated,
        title,
        url,
        pub_source,
    ) in rows:
        pub_utc = parse_utc_timestamp(pub)
        fetched_utc = parse_utc_timestamp(fetched)
        ck = resolve_calendar_key(ticker=ticker)
        if profile == "aggressive":
            basis = pub_utc if bucket_by_published else fetched_utc
            paris_naive = pd.Timestamp(basis).tz_convert(PARIS).tz_localize(None)
            d_norm = paris_naive.normalize()
            day_cutoff = datetime.combine(d_norm, time(15, 0))
            if is_trading_day(d_norm, calendar_key=ck) and paris_naive <= day_cutoff:
                relevant_day = d_norm
            elif is_trading_day(d_norm, calendar_key=ck):
                relevant_day = next_trading_day(
                    d_norm + pd.Timedelta(days=1), include_current=True, calendar_key=ck
                )
            else:
                relevant_day = next_trading_day(d_norm, include_current=True, calendar_key=ck)
        else:
            basis_ts = pub_utc if bucket_by_published else fetched_utc
            relevant_day = conservative_signal_day(basis_ts, ck)
        if pd.isna(relevant_day) or relevant_day.date() != signal:
            continue
        in_bucket_rows += 1
        if evaluation is None:
            if source_backend == "news_intelligence" or (
                allow_unevaluated_backfill and evidence.get("backfill_mode")
            ):
                unevaluated_skipped += 1
                continue
            raise ValueError(f"Missing {m} evaluation for article {article}")
        evaluated_utc = parse_utc_timestamp(evaluated)
        if evaluated_utc is None or evaluated_utc >= eval_cutoff:
            raise ValueError(
                f"Post-cutoff {m} evaluation for article {article}: "
                f"evaluated_at={evaluated_utc.isoformat() if evaluated_utc else None} >= cutoff={eval_cutoff.isoformat()}"
            )
        evaluated_rows += 1
        if relevant and raw_score is not None:
            entry = dict(
                id=article,
                score=float(raw_score),
                published_at=pub_utc.isoformat(),
                fetched_at=fetched_utc.isoformat(),
                evaluated_at=evaluated_utc.isoformat(),
                title=title,
                url=url,
            )
            if source_backend == "news_intelligence":
                entry["publication_time_source"] = pub_source
                entry["source_provider"] = news_source
            articles.setdefault(ticker, []).append(entry)

    if source_backend == "news_intelligence":
        if (
            in_bucket_rows > 0
            and evaluated_rows == 0
            and not (allow_unevaluated_backfill and evidence.get("backfill_mode"))
        ):
            raise ValueError(
                f"Missing {m} evaluations for all {in_bucket_rows} in-bucket articles on {signal}"
            )
        coverage["in_bucket_rows"] = in_bucket_rows
        coverage["evaluated_rows"] = evaluated_rows
        coverage["unevaluated_skipped_rows"] = unevaluated_skipped

    scores = {
        ticker: [
            sum(a["score"] for a in items) / len(items),
            sum(a["score"] >= 60 for a in items),
            items,
        ]
        for ticker, items in articles.items()
    }

    def ranked(idx):
        values = [(t, v[idx]) for t, v in scores.items() if idx == 0 or v[idx] > 0]
        values.sort(key=lambda item: (-item[1], item[0]))
        return [[n, ticker, value] for n, (ticker, value) in enumerate(values[:50], start=1)]

    result = dict(
        profile=profile,
        model_key=model_key,
        model_name=m,
        signal_date=str(signal),
        trade_date=str(trade),
        cutoff_at=cutoff.isoformat(),
        source="airflow",
        coverage=coverage,
        scores=scores,
        top_news=ranked(1),
        top_score=ranked(0),
    )
    if source_backend == "news_intelligence":
        result["news_source"] = news_source
    return result


def _has_news_source_column(cur) -> bool:
    cur.execute(
        """SELECT EXISTS (
               SELECT 1 FROM information_schema.columns
               WHERE table_schema = 'stoxx600_strategy'
                 AND table_name = 'session_snapshots'
                 AND column_name = 'news_source'
           )"""
    )
    return bool(cur.fetchone()[0])


def publish(cur, payload, companies):
    """Idempotently publish a finalized snapshot payload into stoxx600_strategy.*."""
    missing = (
        set(payload["scores"]) | {r[1] for kind in KINDS for r in payload[kind]}
    ) - companies.keys()
    if missing:
        raise ValueError("Missing company mappings " + ", ".join(sorted(missing)))
    digest = sha256(encode(payload).encode()).hexdigest()
    news_source = payload.get("news_source") or (
        "legacy"
        if payload.get("source") == "legacy"
        else ("gdelt" if str(payload.get("model_key", "")).startswith("gdelt_") else "marketaux")
    )
    params = dict(
        payload,
        digest=digest,
        news_source=news_source,
        coverage=Json(payload["coverage"]) if payload["coverage"] else None,
    )
    if _has_news_source_column(cur):
        cur.execute(
            """INSERT INTO stoxx600_strategy.session_snapshots
                 (profile, model_key, model_name, signal_date, trade_date, cutoff_at,
                  source, news_source, input_sha256, coverage)
               VALUES (%(profile)s,%(model_key)s,%(model_name)s,%(signal_date)s,%(trade_date)s,
                       %(cutoff_at)s,%(source)s,%(news_source)s,%(digest)s,%(coverage)s)
               ON CONFLICT (profile, model_key, signal_date) DO NOTHING RETURNING id""",
            params,
        )
    else:
        cur.execute(
            """INSERT INTO stoxx600_strategy.session_snapshots
                 (profile, model_key, model_name, signal_date, trade_date, cutoff_at, source, input_sha256, coverage)
               VALUES (%(profile)s,%(model_key)s,%(model_name)s,%(signal_date)s,%(trade_date)s,
                       %(cutoff_at)s,%(source)s,%(digest)s,%(coverage)s)
               ON CONFLICT (profile, model_key, signal_date) DO NOTHING RETURNING id""",
            params,
        )
    row = cur.fetchone()
    if row is None:
        cur.execute(
            """SELECT input_sha256 FROM stoxx600_strategy.session_snapshots
               WHERE profile=%(profile)s AND model_key=%(model_key)s AND signal_date=%(signal_date)s""",
            payload,
        )
        if cur.fetchone()[0] != digest:
            raise ValueError(
                f"Different input is already final for {payload['profile']}/{payload['model_key']}/{payload['signal_date']}"
            )
        return
    sid = row[0]
    cur.executemany(
        "INSERT INTO stoxx600_strategy.session_sentiment VALUES (%s,%s,%s,%s,%s)",
        [
            (sid, companies[t], avg, pos, Json(items) if items is not None else None)
            for t, (avg, pos, items) in payload["scores"].items()
        ],
    )
    cur.executemany(
        "INSERT INTO stoxx600_strategy.session_top50 VALUES (%s,%s,%s,%s,%s)",
        [
            (sid, kind, rank, companies[t], value)
            for kind in KINDS
            for rank, t, value in payload[kind]
        ],
    )
