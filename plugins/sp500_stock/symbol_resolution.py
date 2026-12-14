from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import date
from typing import TYPE_CHECKING, Any

from plugins.common.http import request_json

if TYPE_CHECKING:
    from psycopg2.extensions import connection as PGConnection


def _symbol_codes(source_ticker: str) -> list[str]:
    codes = [source_ticker.upper()]
    if "." in source_ticker:
        codes.append(source_ticker.replace(".", "-").upper())
    if "-" in source_ticker:
        codes.append(source_ticker.replace("-", ".").upper())
    return list(dict.fromkeys(codes))


def _index_symbols(
    records: Any,
    *,
    is_delisted: bool,
) -> dict[str, list[dict[str, Any]]]:
    if not isinstance(records, list):
        raise ValueError("EODHD symbol list must be a JSON list")
    indexed: dict[str, list[dict[str, Any]]] = {}
    for record in records:
        if not isinstance(record, dict):
            continue
        code = str(record.get("Code") or "").strip().upper()
        if not code:
            continue
        item = dict(record)
        item["is_delisted"] = is_delisted
        indexed.setdefault(code, []).append(item)
    return indexed


def resolve_provider_symbol(
    source_ticker: str,
    *,
    is_open: bool,
    active_symbols: Mapping[str, Sequence[Mapping[str, Any]]],
    delisted_symbols: Mapping[str, Sequence[Mapping[str, Any]]],
    symbol_changes: Mapping[str, str],
    manual_override: str | None = None,
) -> dict[str, Any]:
    if manual_override:
        provider_ticker = manual_override.upper()
        if "." not in provider_ticker:
            provider_ticker = f"{provider_ticker}.US"
        return {
            "mapping_status": "resolved",
            "provider_ticker": provider_ticker,
            "resolution_method": "manual",
            "metadata": {},
        }

    preferred, fallback = (
        (active_symbols, delisted_symbols) if is_open else (delisted_symbols, active_symbols)
    )
    for position, symbol_index in enumerate((preferred, fallback)):
        for code in _symbol_codes(source_ticker):
            matches = list(symbol_index.get(code, ()))
            if len(matches) == 1:
                method = "exact" if code == source_ticker.upper() else "normalized"
                return {
                    "mapping_status": "resolved",
                    "provider_ticker": f"{code}.US",
                    "resolution_method": method,
                    "metadata": dict(matches[0]),
                }
            if len(matches) > 1:
                return {
                    "mapping_status": "ambiguous",
                    "provider_ticker": None,
                    "resolution_method": None,
                    "metadata": {},
                }
        if position == 0:
            continue

    renamed = symbol_changes.get(source_ticker.upper())
    if renamed:
        matches = list(active_symbols.get(renamed, ()))
        if len(matches) == 1:
            return {
                "mapping_status": "resolved",
                "provider_ticker": f"{renamed}.US",
                "resolution_method": "symbol_change",
                "metadata": dict(matches[0]),
            }
    return {
        "mapping_status": "unavailable",
        "provider_ticker": None,
        "resolution_method": None,
        "metadata": {},
    }


def fetch_eodhd_resolution_data(
    api_cfg: Mapping[str, Any],
    *,
    api_key: str,
) -> tuple[
    dict[str, list[dict[str, Any]]],
    dict[str, list[dict[str, Any]]],
    dict[str, str],
]:
    if not api_key:
        raise ValueError("EODHD API key is required to resolve S&P 500 tickers")
    common_params = {"api_token": api_key, "fmt": "json"}
    active = request_json(
        api_cfg["symbol_list_url"],
        params={**common_params, "delisted": 0},
        timeout=api_cfg.get("timeout", 30),
    )
    delisted = request_json(
        api_cfg["symbol_list_url"],
        params={**common_params, "delisted": 1},
        timeout=api_cfg.get("timeout", 30),
    )
    changes = request_json(
        api_cfg["symbol_change_url"],
        params={
            **common_params,
            "from": api_cfg.get("symbol_change_from", "2022-07-22"),
            "to": date.today().isoformat(),
        },
        timeout=api_cfg.get("timeout", 30),
    )
    change_map: dict[str, str] = {}
    if isinstance(changes, list):
        for record in changes:
            if not isinstance(record, dict):
                continue
            old_symbol = str(record.get("old_symbol") or "").upper()
            new_symbol = str(record.get("new_symbol") or "").upper()
            if old_symbol and new_symbol:
                change_map[old_symbol] = new_symbol
    return (
        _index_symbols(active, is_delisted=False),
        _index_symbols(delisted, is_delisted=True),
        change_map,
    )


def _get_or_create_company(
    cursor: Any,
    *,
    companies_table: str,
    source_ticker: str,
    is_open: bool,
    metadata: Mapping[str, Any],
) -> int:
    cursor.execute(
        f"""
        SELECT id, name, is_active
        FROM {companies_table}
        WHERE ticker = %s
        ORDER BY id DESC
        """,
        (source_ticker,),
    )
    rows = cursor.fetchall()
    preferred = [row for row in rows if bool(row[2]) is is_open]
    if preferred:
        return int(preferred[0][0])

    metadata_name = str(metadata.get("Name") or "").strip().casefold()
    if metadata_name:
        for row in rows:
            if str(row[1] or "").strip().casefold() == metadata_name:
                return int(row[0])
    if is_open and rows:
        return int(rows[0][0])

    cursor.execute(
        f"""
        INSERT INTO {companies_table} (
            ticker, name, exchange, country, universe, is_active
        )
        VALUES (%s, %s, %s, %s, 'SP500', FALSE)
        RETURNING id
        """,
        (
            source_ticker,
            str(metadata.get("Name") or source_ticker),
            metadata.get("Exchange") or "US",
            metadata.get("Country") or "USA",
        ),
    )
    return int(cursor.fetchone()[0])


def _synchronize_company_id_sequence(
    cursor: Any,
    *,
    companies_table: str,
) -> None:
    """Advance a serial sequence after companies were loaded with explicit IDs."""
    cursor.execute(
        "SELECT pg_get_serial_sequence(%s, 'id')",
        (companies_table,),
    )
    row = cursor.fetchone()
    sequence_name = row[0] if row else None
    if not sequence_name:
        raise RuntimeError(f"No serial sequence found for {companies_table}.id")
    cursor.execute(
        f"""
        SELECT setval(
            %s::regclass,
            COALESCE(MAX(id), 1),
            MAX(id) IS NOT NULL
        )
        FROM {companies_table}
        """,
        (sequence_name,),
    )


def resolve_pending_mappings(
    conn: PGConnection,
    *,
    api_cfg: Mapping[str, Any],
    db_cfg: Mapping[str, Any],
    api_key: str,
    affected_membership_ids: Sequence[int] | None = None,
    manual_overrides: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    membership_table = db_cfg["membership_table"]
    mapping_table = db_cfg["mapping_table"]
    companies_table = db_cfg["company_table"]
    cursor = conn.cursor()
    try:
        overrides = {str(key).upper(): value for key, value in (manual_overrides or {}).items()}
        parameters: list[Any] = []
        target_parts = ["mapping.mapping_status IN ('pending', 'ambiguous')"]
        if affected_membership_ids:
            target_parts.append("membership.id = ANY(%s)")
            parameters.append(list(affected_membership_ids))
        if overrides:
            target_parts.append("membership.source_ticker = ANY(%s)")
            parameters.append(list(overrides))
        target_clause = f"({' OR '.join(target_parts)})"
        cursor.execute(
            f"""
            SELECT
                membership.id,
                membership.source_ticker,
                membership.valid_to
            FROM {membership_table} AS membership
            JOIN {mapping_table} AS mapping
              ON mapping.membership_id = membership.id
             AND mapping.provider = 'EODHD'
            WHERE {target_clause}
            ORDER BY membership.source_ticker, membership.valid_from
            """,
            parameters,
        )
        rows = cursor.fetchall()
        counts = {"resolved": 0, "ambiguous": 0, "unavailable": 0}
        resolved_ids: list[int] = []
        resolved_tickers: list[str] = []
        unresolved_tickers: dict[str, list[str]] = {
            "ambiguous": [],
            "unavailable": [],
        }
        if not rows:
            return {
                **counts,
                "resolved_membership_ids": resolved_ids,
                "affected_tickers": resolved_tickers,
                "unresolved_tickers": unresolved_tickers,
            }
        active, delisted, symbol_changes = fetch_eodhd_resolution_data(
            api_cfg,
            api_key=api_key,
        )
        _synchronize_company_id_sequence(
            cursor,
            companies_table=companies_table,
        )
        for membership_id, source_ticker, valid_to in rows:
            resolution = resolve_provider_symbol(
                source_ticker,
                is_open=valid_to is None,
                active_symbols=active,
                delisted_symbols=delisted,
                symbol_changes=symbol_changes,
                manual_override=overrides.get(source_ticker),
            )
            company_id = None
            if resolution["mapping_status"] == "resolved":
                company_id = _get_or_create_company(
                    cursor,
                    companies_table=companies_table,
                    source_ticker=source_ticker,
                    is_open=valid_to is None,
                    metadata=resolution["metadata"],
                )
                resolved_ids.append(membership_id)
                resolved_tickers.append(source_ticker)
            counts[resolution["mapping_status"]] += 1
            if resolution["mapping_status"] in unresolved_tickers:
                unresolved_tickers[resolution["mapping_status"]].append(source_ticker)
            cursor.execute(
                f"""
                UPDATE {mapping_table}
                SET provider_ticker = %s,
                    company_id = %s,
                    mapping_status = %s,
                    resolution_method = %s,
                    last_error = NULL,
                    last_verified_at = now(),
                    updated_at = now()
                WHERE membership_id = %s AND provider = 'EODHD'
                """,
                (
                    resolution["provider_ticker"],
                    company_id,
                    resolution["mapping_status"],
                    resolution["resolution_method"],
                    membership_id,
                ),
            )
        conn.commit()
        return {
            **counts,
            "resolved_membership_ids": resolved_ids,
            "affected_tickers": sorted(set(resolved_tickers)),
            "unresolved_tickers": {
                key: sorted(set(values)) for key, values in unresolved_tickers.items()
            },
        }
    except Exception:
        conn.rollback()
        raise
    finally:
        cursor.close()
