"""Idempotent one-time import from the legacy Coinfox news database.

Run with distinct Airflow Postgres connections. No source table is modified.
The in-memory ID map and returned counters are a per-run reconciliation record;
legacy source IDs are also preserved in JSON fields in the four target tables.
"""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timedelta, timezone

from psycopg2.extras import Json

from plugins.crypto_news.pipeline import SCHEMA, normalize_url, sha256

UTC = timezone.utc


def _version(model: str | None) -> str:
    return "legacy:" + (model or "unknown")


def import_legacy(source, target, *, days: int = 90) -> dict:
    if days != 90:
        raise ValueError("Legacy import must use the approved 90-day retention window")
    cutoff = datetime.now(UTC) - timedelta(days=days)
    with source.cursor() as cur:
        for table in (
            "news_articles",
            "news_sentiments",
            "news_sentiment_aggregates",
            "ai_longform_reports",
        ):
            cur.execute(
                """SELECT n.nspname FROM pg_class c
                           JOIN pg_namespace n ON n.oid=c.relnamespace
                           WHERE c.oid=to_regclass(%s)""",
                (table,),
            )
            found = cur.fetchone()
            if found is None:
                raise RuntimeError(f"Missing legacy table {table} on source search_path")
            if found[0] == SCHEMA:
                raise RuntimeError("Legacy source resolves to the central news schema")
    source.rollback()
    article_ids: dict[int, int] = {}
    article_details: dict[int, dict] = {}
    sentiment_details: dict[tuple[str, int, str], dict] = {}
    totals = {
        "articles": 0,
        "sentiments": 0,
        "aggregates": 0,
        "reports": 0,
        "report_sources_missing": 0,
    }
    with source.cursor() as cur:
        cur.execute(
            """SELECT a.id,a.url,a.title,a.snippet,a.source,a.language,
                       a.published_at,a.fetched_at,a.meta
            FROM news_articles a
            WHERE a.fetched_at >= %s OR a.published_at >= %s
               OR EXISTS (SELECT 1 FROM news_sentiments s
                          WHERE s.news_id=a.id AND s.classified_at >= %s)
            ORDER BY a.id""",
            (cutoff, cutoff, cutoff),
        )
        articles = cur.fetchall()
    source.rollback()
    for row in articles:
        old_id, raw_url, title, snippet, news_source, language, pub, fetched, meta = row
        if not raw_url:
            raise ValueError(f"Legacy article {old_id} has no URL")
        url = normalize_url(raw_url)
        old_meta = dict(meta or {})
        old_meta["legacy_source_id"] = old_id
        old_meta["legacy_published_at_unverified"] = True
        try:
            with target.cursor() as cur:
                cur.execute(
                    f"""INSERT INTO {SCHEMA}.news_articles
                    (url,url_hash,title,snippet,source,language,published_at,
                     published_at_inferred,first_seen_at,last_seen_at,meta)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,TRUE,%s,%s,%s)
                    ON CONFLICT (url_hash) DO UPDATE SET last_seen_at=GREATEST(
                        news_articles.last_seen_at,EXCLUDED.last_seen_at)
                    RETURNING id""",
                    (
                        url,
                        sha256(url),
                        title,
                        snippet,
                        news_source,
                        language,
                        pub,
                        fetched,
                        fetched,
                        Json(old_meta),
                    ),
                )
                article_ids[old_id] = cur.fetchone()[0]
                article_details[old_id] = {
                    "url": url,
                    "title": title,
                    "source": news_source,
                    "published_at": pub.isoformat(),
                }
            target.commit()
        except Exception:
            target.rollback()
            raise
        totals["articles"] += 1

    with source.cursor() as cur:
        cur.execute(
            """SELECT s.id,s.news_id,s.coin_symbol,s.model,s.sentiment,
                       s.impact,s.confidence,s.reason,s.classified_at,
                       a.title,a.snippet,a.source
            FROM news_sentiments s
            JOIN news_articles a ON a.id=s.news_id
            WHERE s.classified_at >= %s ORDER BY s.id""",
            (cutoff,),
        )
        sentiments = cur.fetchall()
    source.rollback()
    for row in sentiments:
        (
            old_id,
            old_article_id,
            symbol,
            model,
            label,
            impact,
            confidence,
            reason,
            classified,
            title,
            snippet,
            news_source,
        ) = row
        if old_article_id not in article_ids:
            raise RuntimeError(f"Missing article mapping for sentiment {old_id}")
        if label not in ("positive", "negative", "neutral") or impact not in (
            "high",
            "medium",
            "low",
        ):
            raise ValueError(f"Invalid legacy sentiment {old_id}")
        snapshot = {
            "legacy_source_id": old_id,
            "legacy_unverified": True,
            "coin_symbol": symbol.upper(),
            "title": title or "",
            "snippet": snippet or "",
            "source": news_source or "",
        }
        input_hash = sha256(json.dumps(snapshot, sort_keys=True, ensure_ascii=False))
        try:
            with target.cursor() as cur:
                cur.execute(
                    f"""INSERT INTO {SCHEMA}.news_sentiments
                    (news_id,coin_symbol,coin_name,classifier_version,model,
                     prompt_hash,input_hash,input_snapshot,status,attempts,is_relevant,
                     relevance_verified,sentiment,impact,confidence,reason,
                     created_at,updated_at,classified_at)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s,'succeeded',1,TRUE,FALSE,
                            %s,%s,%s,%s,%s,%s,%s)
                    ON CONFLICT (news_id,coin_symbol,classifier_version,input_hash)
                    DO NOTHING""",
                    (
                        article_ids[old_article_id],
                        symbol.upper(),
                        symbol.upper(),
                        _version(model),
                        model,
                        sha256("legacy-prompt-unknown"),
                        input_hash,
                        Json(snapshot),
                        label,
                        impact,
                        confidence,
                        reason,
                        classified,
                        classified,
                        classified,
                    ),
                )
            target.commit()
        except Exception:
            target.rollback()
            raise
        totals["sentiments"] += 1
        sentiment_details[(symbol.upper(), old_article_id, model)] = {
            "sentiment": label,
            "impact": impact,
        }

    with source.cursor() as cur:
        cur.execute(
            """SELECT id,coin_symbol,window_start,window_end,model,
                       pos,neg,n,score,computed_at
            FROM news_sentiment_aggregates WHERE window_end >= %s
            ORDER BY id""",
            (cutoff,),
        )
        aggregates = cur.fetchall()
    source.rollback()
    for row in aggregates:
        old_id, symbol, start, end, model, pos, neg, n, score, computed = row
        try:
            with target.cursor() as cur:
                cur.execute(
                    f"""INSERT INTO {SCHEMA}.news_sentiment_aggregates
                    (coin_symbol,window_start,window_end,classifier_version,
                     score_version,model,pos,neg,neutral,n_total,inferred_count,
                     score,data_cutoff_at,computed_at)
                    VALUES (%s,%s,%s,%s,'legacy-classified-v1',%s,%s,%s,0,%s,0,%s,%s,%s)
                    ON CONFLICT (coin_symbol,window_start,window_end,
                                 classifier_version,score_version) DO NOTHING""",
                    (
                        symbol.upper(),
                        start,
                        end,
                        _version(model),
                        model or "unknown",
                        pos,
                        neg,
                        pos + neg,
                        score,
                        computed,
                        computed,
                    ),
                )
            target.commit()
        except Exception:
            target.rollback()
            raise
        totals["aggregates"] += 1

    with source.cursor() as cur:
        cur.execute(
            """SELECT id,coin_symbol,window_start,window_end,model,
                       summary_md,inputs,tokens_used,source_count,computed_at
            FROM ai_longform_reports WHERE window_end >= %s
            ORDER BY id""",
            (cutoff,),
        )
        reports = cur.fetchall()
    source.rollback()
    for row in reports:
        (old_id, symbol, start, end, model, markdown, inputs, tokens, source_count, computed) = row
        old_sources = list((inputs or {}).get("news_ids") or [])[:40]
        snapshot = []
        for value in old_sources:
            details = article_details.get(value) or {}
            assessment = sentiment_details.get((symbol.upper(), value, model)) or {}
            snapshot.append(
                {
                    "legacy_news_id": value,
                    "news_id": article_ids.get(value),
                    "url": details.get("url"),
                    "title": details.get("title"),
                    "source": details.get("source"),
                    "published_at": details.get("published_at"),
                    "sentiment": assessment.get("sentiment"),
                    "impact": assessment.get("impact"),
                    "sources_missing": value not in article_ids or not assessment,
                }
            )
        totals["report_sources_missing"] += sum(x["sources_missing"] for x in snapshot)
        totals["report_sources_missing"] += max(0, (source_count or 0) - len(snapshot))
        digest = sha256(f"legacy-report:{old_id}:{model}")
        try:
            with target.cursor() as cur:
                cur.execute(
                    f"""INSERT INTO {SCHEMA}.ai_longform_reports
                    (coin_symbol,window_start,window_end,classifier_version,
                     report_version,input_hash,model,prompt_hash,summary_md,source_snapshot,
                     source_count,tokens_used,computed_at)
                    VALUES (%s,%s,%s,%s,'legacy-import-v1',%s,%s,%s,%s,%s,%s,%s,%s)
                    ON CONFLICT (coin_symbol,window_start,window_end,
                                 report_version,input_hash) DO NOTHING""",
                    (
                        symbol.upper(),
                        start,
                        end,
                        _version(model),
                        digest,
                        model,
                        sha256("legacy-report-prompt-unknown"),
                        markdown,
                        Json(snapshot),
                        min(source_count or len(snapshot), 40),
                        tokens,
                        computed,
                    ),
                )
            target.commit()
        except Exception:
            target.rollback()
            raise
        totals["reports"] += 1

    totals["article_mapping_sha256"] = hashlib.sha256(
        json.dumps(sorted(article_ids.items())).encode()
    ).hexdigest()
    with source.cursor() as cur:
        cur.execute("SELECT to_regclass('coin_etl_process_sts')")
        if cur.fetchone()[0] is not None:
            cur.execute(
                """SELECT status,COUNT(*) FROM coin_etl_process_sts
                           WHERE cob_dt >= %s::date GROUP BY status""",
                (cutoff.date(),),
            )
            totals["legacy_etl_status_counts"] = dict(cur.fetchall())
    source.rollback()
    return totals
