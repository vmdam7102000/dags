from __future__ import annotations

import logging
import time
from typing import Any

LOG = logging.getLogger(__name__)


def _load_target_rows(conn, table_name: str) -> list[dict[str, Any]]:
    sql = f"""
        SELECT id, symbol, name
        FROM {table_name}
        WHERE id IS NOT NULL
        ORDER BY id
    """
    LOG.info(f"Loading source rows from {table_name}")
    with conn.cursor() as cursor:
        cursor.execute(sql)
        rows = cursor.fetchall()
    LOG.info(f"Loaded {len(rows)} source rows from {table_name}")

    return [
        {
            "id": int(row[0]),
            "symbol": row[1],
            "name": row[2],
        }
        for row in rows
    ]


def _load_github_source_rows(
    conn,
    table_name: str,
    metric_date,
) -> list[dict[str, Any]]:
    sql = f"""
        SELECT coin_id, metric_date, github_repo_url
        FROM {table_name}
        WHERE metric_date = %s
          AND github_repo_url IS NOT NULL
          AND BTRIM(github_repo_url) <> ''
        ORDER BY coin_id
    """
    LOG.info(f"Loading GitHub source rows from {table_name} for metric_date={metric_date}")
    with conn.cursor() as cursor:
        cursor.execute(sql, (metric_date,))
        rows = cursor.fetchall()
    LOG.info(
        f"Loaded {len(rows)} GitHub source rows from {table_name} for metric_date={metric_date}"
    )
    return [
        {
            "coin_id": int(row[0]),
            "metric_date": row[1],
            "github_repo_url": row[2],
        }
        for row in rows
    ]


def _replace_daily_metric(conn, table_name: str, record: dict[str, Any]) -> int:
    delete_sql = f"""
        DELETE FROM {table_name}
        WHERE coin_id = %s
          AND metric_date = %s
    """
    insert_sql = f"""
        INSERT INTO {table_name} (
            coin_id,
            github_repo_url,
            metric_date,
            stars,
            forks,
            subscribers,
            open_issues,
            closed_issues,
            total_issues,
            pull_requests_merged,
            pull_request_contributors,
            commits_4_weeks,
            code_additions_4_weeks,
            code_deletions_4_weeks,
            active_developers_4_weeks,
            last_commit_at,
            source_last_synced_at
        ) VALUES (
            %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
        )
    """
    LOG.info(
        f"Upserting github metric row into {table_name} for coin_id={record['coin_id']} "
        f"metric_date={record['metric_date']} github_repo_url={record['github_repo_url']}"
    )
    write_started_at = time.monotonic()
    with conn.cursor() as cursor:
        cursor.execute(delete_sql, (record["coin_id"], record["metric_date"]))
        cursor.execute(
            insert_sql,
            (
                record["coin_id"],
                record["github_repo_url"],
                record["metric_date"],
                record["stars"],
                record["forks"],
                record["subscribers"],
                record["open_issues"],
                record["closed_issues"],
                record["total_issues"],
                record["pull_requests_merged"],
                record["pull_request_contributors"],
                record["commits_4_weeks"],
                record["code_additions_4_weeks"],
                record["code_deletions_4_weeks"],
                record["active_developers_4_weeks"],
                record["last_commit_at"],
                record["source_last_synced_at"],
            ),
        )
        affected_rows = cursor.rowcount
    elapsed = time.monotonic() - write_started_at
    LOG.info(
        f"Finished DB upsert for coin_id={record['coin_id']} affected_rows={affected_rows} "
        f"in {elapsed:.2f}s"
    )
    return affected_rows


def _update_github_metrics(conn, table_name: str, record: dict[str, Any]) -> int:
    sql = f"""
        UPDATE {table_name}
        SET stars = %s,
            forks = %s,
            open_issues = %s,
            subscribers = %s
        WHERE coin_id = %s
          AND metric_date = %s
    """
    LOG.info(
        f"Updating GitHub metrics in {table_name} for coin_id={record['coin_id']} "
        f"metric_date={record['metric_date']} stars={record['stars']} "
        f"forks={record['forks']} open_issues={record['open_issues']} "
        f"subscribers={record['subscribers']}"
    )
    write_started_at = time.monotonic()
    with conn.cursor() as cursor:
        cursor.execute(
            sql,
            (
                record["stars"],
                record["forks"],
                record["open_issues"],
                record["subscribers"],
                record["coin_id"],
                record["metric_date"],
            ),
        )
        affected_rows = cursor.rowcount
    elapsed = time.monotonic() - write_started_at
    LOG.info(
        f"Finished GitHub metrics update for coin_id={record['coin_id']} "
        f"affected_rows={affected_rows} in {elapsed:.2f}s"
    )
    return affected_rows
