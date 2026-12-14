from __future__ import annotations

from html.parser import HTMLParser
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from psycopg2.extensions import connection as PGConnection


class _ConstituentsParser(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self.in_table = False
        self.in_row = False
        self.in_cell = False
        self.cell_parts: list[str] = []
        self.row: list[str] = []
        self.headers: list[str] = []
        self.records: list[dict[str, str]] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        attributes = dict(attrs)
        if tag == "table" and attributes.get("id") == "constituents":
            self.in_table = True
        elif self.in_table and tag == "tr":
            self.in_row = True
            self.row = []
        elif self.in_row and tag in {"th", "td"}:
            self.in_cell = True
            self.cell_parts = []

    def handle_data(self, data: str) -> None:
        if self.in_cell:
            self.cell_parts.append(data)

    def handle_endtag(self, tag: str) -> None:
        if self.in_cell and tag in {"th", "td"}:
            self.row.append(" ".join("".join(self.cell_parts).split()))
            self.in_cell = False
        elif self.in_row and tag == "tr":
            if not self.headers and "Symbol" in self.row:
                self.headers = self.row
            elif self.headers and len(self.row) >= len(self.headers):
                self.records.append(dict(zip(self.headers, self.row, strict=False)))
            self.in_row = False
        elif self.in_table and tag == "table":
            self.in_table = False


def parse_wikipedia_constituents_html(html: str) -> list[dict[str, str]]:
    parser = _ConstituentsParser()
    parser.feed(html)
    records = []
    for record in parser.records:
        ticker = record.get("Symbol", "").strip().upper()
        if ticker:
            records.append(
                {
                    "ticker": ticker,
                    "name": record.get("Security", "").strip() or ticker,
                }
            )
    if len(records) < 400:
        raise ValueError(f"Wikipedia constituents parser returned only {len(records)} records")
    return records


def monitor_wikipedia_current(
    conn: PGConnection,
    *,
    html: str,
    companies_table: str,
    membership_table: str,
) -> dict[str, Any]:
    records = parse_wikipedia_constituents_html(html)
    current = {record["ticker"]: record for record in records}
    cursor = conn.cursor()
    try:
        cursor.execute(
            f"""
            SELECT ticker
            FROM {companies_table}
            WHERE universe = 'SP500' AND is_active IS TRUE
            """
        )
        previous_active = {row[0] for row in cursor.fetchall()}

        for ticker, record in current.items():
            cursor.execute(
                f"""
                SELECT id
                FROM {companies_table}
                WHERE ticker = %s
                ORDER BY is_active DESC, id DESC
                LIMIT 1
                """,
                (ticker,),
            )
            row = cursor.fetchone()
            if row:
                cursor.execute(
                    f"""
                    UPDATE {companies_table}
                    SET is_active = TRUE, universe = 'SP500', updated_at = now()
                    WHERE id = %s
                    """,
                    (row[0],),
                )
            else:
                cursor.execute(
                    f"""
                    INSERT INTO {companies_table} (
                        ticker, name, exchange, country, universe, is_active
                    )
                    VALUES (%s, %s, 'US', 'USA', 'SP500', TRUE)
                    """,
                    (ticker, record["name"]),
                )

        cursor.execute(
            f"""
            UPDATE {companies_table}
            SET is_active = FALSE, updated_at = now()
            WHERE universe = 'SP500'
              AND is_active IS TRUE
              AND NOT (ticker = ANY(%s))
            """,
            (list(current),),
        )
        cursor.execute(
            f"""
            SELECT source_ticker
            FROM {membership_table}
            WHERE index_code = 'SP500' AND valid_to IS NULL
            """
        )
        open_history = {row[0] for row in cursor.fetchall()}
        conn.commit()
        return {
            "current_count": len(current),
            "added_vs_companies": sorted(set(current) - previous_active),
            "removed_vs_companies": sorted(previous_active - set(current)),
            "added_vs_history": sorted(set(current) - open_history),
            "removed_vs_history": sorted(open_history - set(current)),
        }
    except Exception:
        conn.rollback()
        raise
    finally:
        cursor.close()
