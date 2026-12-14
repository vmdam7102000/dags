from __future__ import annotations

import csv
import io
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime, timezone
from typing import TYPE_CHECKING, Any

from plugins.common.http import request_json, request_text

if TYPE_CHECKING:
    from psycopg2.extensions import connection as PGConnection


from .constituents import monitor_wikipedia_current as monitor_wikipedia_current
from .constituents import parse_wikipedia_constituents_html as parse_wikipedia_constituents_html
from .symbol_resolution import fetch_eodhd_resolution_data as fetch_eodhd_resolution_data
from .symbol_resolution import resolve_pending_mappings as resolve_pending_mappings
from .symbol_resolution import resolve_provider_symbol as resolve_provider_symbol

UTC = timezone.utc


@dataclass(frozen=True)
class MembershipInterval:
    source_ticker: str
    valid_from: date
    valid_to: date | None

    @property
    def key(self) -> tuple[str, date]:
        return self.source_ticker, self.valid_from


def utc_now() -> datetime:
    return datetime.now(UTC)


def parse_membership_csv(csv_text: str) -> list[MembershipInterval]:
    """Parse the repository's ticker,start_date,end_date interval file."""
    reader = csv.DictReader(io.StringIO(csv_text))
    expected = {"ticker", "start_date", "end_date"}
    if not reader.fieldnames or not expected.issubset(set(reader.fieldnames)):
        raise ValueError("Membership CSV must contain ticker,start_date,end_date")

    records: list[MembershipInterval] = []
    for line_number, row in enumerate(reader, start=2):
        ticker = (row.get("ticker") or "").strip().upper()
        start_value = (row.get("start_date") or "").strip()
        end_value = (row.get("end_date") or "").strip()
        if not ticker or not start_value:
            raise ValueError(f"Missing ticker/start_date on CSV line {line_number}")
        try:
            valid_from = date.fromisoformat(start_value)
            valid_to = date.fromisoformat(end_value) if end_value else None
        except ValueError as exc:
            raise ValueError(f"Invalid ISO date on CSV line {line_number}") from exc
        records.append(MembershipInterval(ticker, valid_from, valid_to))
    return records


def validate_memberships(
    records: Sequence[MembershipInterval],
    *,
    minimum_rows: int = 1000,
    existing_count: int = 0,
    maximum_drop_fraction: float = 0.05,
) -> None:
    if len(records) < minimum_rows:
        raise ValueError(
            f"Membership source contains {len(records)} rows; expected at least {minimum_rows}"
        )
    if existing_count and len(records) < existing_count * (1 - maximum_drop_fraction):
        raise ValueError(f"Membership source shrank from {existing_count} to {len(records)} rows")

    seen = set()
    by_ticker: dict[str, list[MembershipInterval]] = {}
    for record in records:
        if record.valid_to is not None and record.valid_to <= record.valid_from:
            raise ValueError(f"Invalid interval for {record.source_ticker}: {record}")
        if record.key in seen:
            raise ValueError(f"Duplicate membership interval key: {record.key}")
        seen.add(record.key)
        by_ticker.setdefault(record.source_ticker, []).append(record)

    for ticker, ticker_records in by_ticker.items():
        ordered = sorted(ticker_records, key=lambda item: item.valid_from)
        for previous, current in zip(ordered, ordered[1:], strict=False):
            if previous.valid_to is None or current.valid_from < previous.valid_to:
                raise ValueError(
                    f"Overlapping membership intervals for {ticker}: "
                    f"{previous.valid_from}..{previous.valid_to} and "
                    f"{current.valid_from}..{current.valid_to}"
                )


def fetch_latest_commit_sha(
    source_cfg: Mapping[str, Any],
    *,
    github_token: str = "",
) -> str:
    headers = {"Accept": "application/vnd.github+json"}
    if github_token:
        headers["Authorization"] = f"Bearer {github_token}"
    payload = request_json(
        source_cfg["commits_url"],
        params={"path": source_cfg["path"], "per_page": 1},
        headers=headers,
        timeout=source_cfg.get("timeout", 30),
        fatal_statuses=(401, 403, 404),
    )
    if not isinstance(payload, list) or not payload or not isinstance(payload[0], dict):
        raise RuntimeError("GitHub did not return a latest commit for membership source")
    commit_sha = str(payload[0].get("sha") or "")
    if len(commit_sha) != 40:
        raise RuntimeError("GitHub returned an invalid membership commit SHA")
    return commit_sha


def download_membership_csv(
    source_cfg: Mapping[str, Any],
    *,
    commit_sha: str,
    github_token: str = "",
) -> str:
    raw_url = source_cfg["raw_url_template"].format(
        commit_sha=commit_sha,
        path=source_cfg["path"],
    )
    csv_text = request_text(
        raw_url,
        headers={"Authorization": f"Bearer {github_token}"} if github_token else None,
        timeout=source_cfg.get("timeout", 30),
        fatal_statuses=(401, 403, 404),
    )
    if csv_text is None:
        raise RuntimeError("Unable to download membership CSV at pinned commit")
    return csv_text


def fetch_latest_source(
    source_cfg: Mapping[str, Any],
    *,
    github_token: str = "",
) -> tuple[str, str]:
    commit_sha = fetch_latest_commit_sha(source_cfg, github_token=github_token)
    return commit_sha, download_membership_csv(
        source_cfg,
        commit_sha=commit_sha,
        github_token=github_token,
    )


def get_latest_stored_commit(
    conn: PGConnection,
    *,
    membership_table: str,
    index_code: str,
    source_repo: str,
) -> str | None:
    cursor = conn.cursor()
    try:
        cursor.execute(
            f"""
            SELECT source_commit_sha
            FROM {membership_table}
            WHERE index_code = %s AND source_repo = %s
            ORDER BY updated_at DESC, id DESC
            LIMIT 1
            """,
            (index_code, source_repo),
        )
        row = cursor.fetchone()
        return row[0] if row else None
    finally:
        cursor.close()


def sync_membership_history(
    conn: PGConnection,
    *,
    records: Sequence[MembershipInterval],
    commit_sha: str,
    source_repo: str,
    membership_table: str,
    mapping_table: str,
    index_code: str = "SP500",
    minimum_rows: int = 1000,
    maximum_drop_fraction: float = 0.05,
) -> dict[str, Any]:
    """Atomically replace the source-owned interval set and seed pending mappings."""
    cursor = conn.cursor()
    try:
        cursor.execute(
            f"SELECT COUNT(*) FROM {membership_table} WHERE index_code = %s AND source_repo = %s",
            (index_code, source_repo),
        )
        existing_count = int(cursor.fetchone()[0])
        validate_memberships(
            records,
            minimum_rows=minimum_rows,
            existing_count=existing_count,
            maximum_drop_fraction=maximum_drop_fraction,
        )

        cursor.execute(
            f"""
            SELECT id, source_ticker, valid_from, valid_to
            FROM {membership_table}
            WHERE index_code = %s AND source_repo = %s
            """,
            (index_code, source_repo),
        )
        existing = {
            (row[1], row[2]): {"id": row[0], "valid_to": row[3]} for row in cursor.fetchall()
        }
        incoming = {record.key: record for record in records}
        changed_keys = {
            key
            for key, record in incoming.items()
            if key not in existing or existing[key]["valid_to"] != record.valid_to
        }
        deleted_keys = set(existing) - set(incoming)

        collected_at = utc_now()
        for record in records:
            cursor.execute(
                f"""
                INSERT INTO {membership_table} (
                    index_code, source_ticker, valid_from, valid_to,
                    source_repo, source_commit_sha, collected_at
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (index_code, source_ticker, valid_from)
                DO UPDATE SET
                    valid_to = EXCLUDED.valid_to,
                    source_repo = EXCLUDED.source_repo,
                    source_commit_sha = EXCLUDED.source_commit_sha,
                    collected_at = EXCLUDED.collected_at,
                    updated_at = now()
                """,
                (
                    index_code,
                    record.source_ticker,
                    record.valid_from,
                    record.valid_to,
                    source_repo,
                    commit_sha,
                    collected_at,
                ),
            )

        for key in deleted_keys:
            cursor.execute(
                f"""
                DELETE FROM {membership_table}
                WHERE index_code = %s
                  AND source_repo = %s
                  AND source_ticker = %s
                  AND valid_from = %s
                """,
                (index_code, source_repo, key[0], key[1]),
            )

        cursor.execute(
            f"""
            INSERT INTO {mapping_table} (membership_id, provider)
            SELECT id, 'EODHD'
            FROM {membership_table}
            WHERE index_code = %s AND source_repo = %s
            ON CONFLICT (membership_id, provider) DO NOTHING
            """,
            (index_code, source_repo),
        )

        affected_ids: list[int] = []
        affected_tickers: list[str] = []
        if changed_keys:
            cursor.execute(
                f"""
                SELECT id, source_ticker, valid_from
                FROM {membership_table}
                WHERE index_code = %s AND source_repo = %s
                """,
                (index_code, source_repo),
            )
            for membership_id, ticker, valid_from in cursor.fetchall():
                if (ticker, valid_from) in changed_keys:
                    affected_ids.append(membership_id)
                    affected_tickers.append(ticker)
            if affected_ids:
                cursor.execute(
                    f"""
                    UPDATE {mapping_table}
                    SET price_backfill_status = 'pending',
                        updated_at = now()
                    WHERE membership_id = ANY(%s)
                      AND provider = 'EODHD'
                    """,
                    (affected_ids,),
                )
        conn.commit()
        return {
            "changed": bool(changed_keys or deleted_keys),
            "commit_sha": commit_sha,
            "source_rows": len(records),
            "affected_membership_ids": sorted(affected_ids),
            "affected_tickers": sorted(set(affected_tickers)),
            "deleted_count": len(deleted_keys),
        }
    except Exception:
        conn.rollback()
        raise
    finally:
        cursor.close()
