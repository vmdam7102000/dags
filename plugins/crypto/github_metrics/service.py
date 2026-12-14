from __future__ import annotations

import logging
import time
from datetime import datetime, timezone
from typing import Any

from airflow.providers.postgres.hooks.postgres import PostgresHook

from plugins.crypto.github_metrics.client import (
    _fetch_coin_info,
    _fetch_github_repo_metrics,
)
from plugins.crypto.github_metrics.repository import (
    _load_github_source_rows,
    _load_target_rows,
    _replace_daily_metric,
    _update_github_metrics,
)
from plugins.crypto.github_metrics.settings import (
    API_CFG,
    DB_CFG,
    GITHUB_API_CFG,
    GITHUB_API_KEY_VAR,
)

from .transform import _transform_github_metrics, _transform_payload

UTC = timezone.utc

LOG = logging.getLogger(__name__)


def sync(api_key: str, github_api_key: str) -> None:
    if not api_key:
        raise ValueError("Missing API key: configure Variable cmc_api_key")

    LOG.info(
        f"Starting DAG sync_crypto_github_metrics_dag source_table={DB_CFG['source_table']} "
        f"target_table={DB_CFG['target_table']}"
    )
    LOG.info(
        f"API config timeout={API_CFG.get('timeout', 60)}s retries={API_CFG.get('retries', 3)} "
        f"pause_seconds={API_CFG.get('request_pause_seconds', 0)} "
        f"failure_pause_seconds={API_CFG.get('failure_pause_seconds', 0)}"
    )
    if not github_api_key:
        LOG.warning(
            "GitHub API token is empty. Requests may be rate-limited. "
            f"Configure Airflow Variable {GITHUB_API_KEY_VAR or 'github_api_token'}."
        )
    LOG.info(
        f"GitHub API timeout={GITHUB_API_CFG.get('timeout', 60)}s "
        f"retries={GITHUB_API_CFG.get('retries', 3)}"
    )

    hook = PostgresHook(postgres_conn_id=DB_CFG["postgres_conn_id"])
    LOG.info(f"Opening Postgres connection {DB_CFG['postgres_conn_id']}")
    conn = hook.get_conn()
    LOG.info("Postgres connection opened")

    inserted_rows = 0
    success_count = 0
    failed_ids: list[int] = []
    skipped_without_repo: list[dict[str, Any]] = []
    sample_updates: list[dict[str, Any]] = []
    metrics_success_count = 0
    metrics_failed_ids: list[int] = []
    metrics_sample_updates: list[dict[str, Any]] = []
    run_metric_date = datetime.now(UTC).date()

    try:
        target_rows = _load_target_rows(conn, DB_CFG["source_table"])
        if not target_rows:
            LOG.warning(f"No rows found in {DB_CFG['source_table']}")
            return

        pause_seconds = float(API_CFG.get("request_pause_seconds", 0) or 0)
        failure_pause_seconds = float(API_CFG.get("failure_pause_seconds", pause_seconds) or 0)
        LOG.info(f"Begin sequential scan for {len(target_rows)} rows from {DB_CFG['source_table']}")

        for index, row in enumerate(target_rows, start=1):
            try:
                coin_id = int(row["id"])
                LOG.info(
                    f"[{index}/{len(target_rows)}] Processing coin_id={coin_id} "
                    f"symbol={row['symbol']} name={row['name']}"
                )
                payload = _fetch_coin_info(api_key, coin_id)
                if not payload:
                    failed_ids.append(coin_id)
                    LOG.warning(
                        f"[{index}/{len(target_rows)}] No CoinMarketCap payload for coin_id={coin_id}"
                    )
                    if failure_pause_seconds > 0:
                        LOG.info(
                            f"[{index}/{len(target_rows)}] Sleeping {failure_pause_seconds}s after failure"
                        )
                        time.sleep(failure_pause_seconds)
                    continue

                record = _transform_payload(coin_id, payload)
                if not record:
                    if len(skipped_without_repo) < 20:
                        skipped_without_repo.append(
                            {
                                "coin_id": coin_id,
                                "symbol": row["symbol"],
                            }
                        )
                    LOG.info(
                        f"[{index}/{len(target_rows)}] Skip coin_id={coin_id} because no GitHub repo URL"
                    )
                    continue

                run_metric_date = record["metric_date"]
                inserted_rows += _replace_daily_metric(
                    conn,
                    DB_CFG["target_table"],
                    record,
                )
                success_count += 1
                LOG.info(
                    f"[{index}/{len(target_rows)}] Sync success for coin_id={coin_id} "
                    f"github_repo_url={record['github_repo_url']}"
                )

                if len(sample_updates) < 10:
                    sample_updates.append(
                        {
                            "coin_id": record["coin_id"],
                            "metric_date": str(record["metric_date"]),
                            "github_repo_url": record["github_repo_url"],
                        }
                    )
            except Exception as exc:
                failed_ids.append(int(row["id"]))
                LOG.error(
                    f"[{index}/{len(target_rows)}] Exception for coin_id={row['id']} "
                    f"symbol={row['symbol']} error={exc}"
                )
                LOG.exception(
                    "Failed to sync GitHub repo for row_id=%s symbol=%s error=%s",
                    row["id"],
                    row["symbol"],
                    exc,
                )
                if failure_pause_seconds > 0:
                    LOG.info(
                        f"[{index}/{len(target_rows)}] Sleeping {failure_pause_seconds}s after exception"
                    )
                    time.sleep(failure_pause_seconds)
            finally:
                if pause_seconds > 0:
                    LOG.info(
                        f"[{index}/{len(target_rows)}] Sleeping {pause_seconds}s before next coin"
                    )
                    time.sleep(pause_seconds)

        LOG.info("Committing CoinMarketCap repo URL phase to Postgres")
        conn.commit()
        LOG.info("CoinMarketCap repo URL phase committed")

        github_rows = _load_github_source_rows(
            conn,
            DB_CFG["target_table"],
            run_metric_date,
        )
        if not github_rows:
            LOG.warning(
                f"No GitHub source rows found in {DB_CFG['target_table']} for metric_date={run_metric_date}"
            )
        else:
            LOG.info(
                f"Begin GitHub metrics refresh for {len(github_rows)} rows "
                f"from {DB_CFG['target_table']} metric_date={run_metric_date}"
            )

        github_pause_seconds = float(
            GITHUB_API_CFG.get("request_pause_seconds", pause_seconds) or 0
        )
        github_failure_pause_seconds = float(
            GITHUB_API_CFG.get("failure_pause_seconds", failure_pause_seconds) or 0
        )

        for index, row in enumerate(github_rows, start=1):
            try:
                coin_id = int(row["coin_id"])
                github_repo_url = str(row["github_repo_url"])
                LOG.info(
                    f"[GitHub {index}/{len(github_rows)}] Processing coin_id={coin_id} "
                    f"github_repo_url={github_repo_url}"
                )
                payload = _fetch_github_repo_metrics(github_api_key, github_repo_url)
                if not payload:
                    metrics_failed_ids.append(coin_id)
                    LOG.warning(
                        f"[GitHub {index}/{len(github_rows)}] No GitHub payload for coin_id={coin_id}"
                    )
                    if github_failure_pause_seconds > 0:
                        LOG.info(
                            f"[GitHub {index}/{len(github_rows)}] Sleeping {github_failure_pause_seconds}s after failure"
                        )
                        time.sleep(github_failure_pause_seconds)
                    continue

                metric_record = _transform_github_metrics(
                    coin_id,
                    row["metric_date"],
                    github_repo_url,
                    payload,
                )
                _update_github_metrics(
                    conn,
                    DB_CFG["target_table"],
                    metric_record,
                )
                metrics_success_count += 1
                LOG.info(
                    f"[GitHub {index}/{len(github_rows)}] Sync success for coin_id={coin_id} "
                    f"stars={metric_record['stars']} forks={metric_record['forks']} "
                    f"open_issues={metric_record['open_issues']} subscribers={metric_record['subscribers']}"
                )

                if len(metrics_sample_updates) < 10:
                    metrics_sample_updates.append(
                        {
                            "coin_id": metric_record["coin_id"],
                            "stars": metric_record["stars"],
                            "forks": metric_record["forks"],
                            "open_issues": metric_record["open_issues"],
                            "subscribers": metric_record["subscribers"],
                        }
                    )
            except Exception as exc:
                metrics_failed_ids.append(int(row["coin_id"]))
                LOG.error(
                    f"[GitHub {index}/{len(github_rows)}] Exception for coin_id={row['coin_id']} "
                    f"github_repo_url={row['github_repo_url']} error={exc}"
                )
                LOG.exception(
                    "Failed to sync GitHub metrics for coin_id=%s github_repo_url=%s error=%s",
                    row["coin_id"],
                    row["github_repo_url"],
                    exc,
                )
                if github_failure_pause_seconds > 0:
                    LOG.info(
                        f"[GitHub {index}/{len(github_rows)}] Sleeping {github_failure_pause_seconds}s after exception"
                    )
                    time.sleep(github_failure_pause_seconds)
            finally:
                if github_pause_seconds > 0:
                    LOG.info(
                        f"[GitHub {index}/{len(github_rows)}] Sleeping {github_pause_seconds}s before next repo"
                    )
                    time.sleep(github_pause_seconds)

        LOG.info("Committing GitHub metrics phase to Postgres")
        conn.commit()
        LOG.info("GitHub metrics phase committed")

        LOG.info(
            "Crypto GitHub repo sync completed for "
            f"{DB_CFG['target_table']}: full_scan_rows={len(target_rows)} "
            f"successful_payloads={success_count} failed_payloads={len(failed_ids)} "
            f"skipped_without_repo={len(skipped_without_repo)} inserted_rows={inserted_rows} "
            f"metrics_success={metrics_success_count} metrics_failed={len(metrics_failed_ids)} "
            f"sample_repo_updates={sample_updates} metrics_sample_updates={metrics_sample_updates}"
        )

        if failed_ids:
            LOG.warning(
                f"Crypto GitHub repo sync failed for {len(failed_ids)} ids: {failed_ids[:20]}"
            )
        if metrics_failed_ids:
            LOG.warning(
                f"GitHub metrics sync failed for {len(metrics_failed_ids)} ids: {metrics_failed_ids[:20]}"
            )
    finally:
        LOG.info("Closing Postgres connection")
        conn.close()
        LOG.info("Postgres connection closed")
