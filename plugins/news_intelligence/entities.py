"""Multi-domain entity registry sync and word-boundary alias matching."""

from __future__ import annotations

import logging
import re
import unicodedata
from collections.abc import Mapping, Sequence
from typing import Any

LOG = logging.getLogger(__name__)

_LEGAL_SUFFIX_TOKENS = {
    "PLC",
    "AG",
    "AB",
    "LTD",
    "BV",
    "SE",
    "NA",
    "SA",
    "SPA",
    "NV",
    "SAS",
    "ASA",
    "OYJ",
    "CORP",
    "INC",
    "LIMITED",
    "HOLDING",
    "HOLDINGS",
    "GROUP",
}
_GENERIC_SINGLE_WORDS = {
    "admiral",
    "aib",
    "air",
    "all",
    "ams",
    "auto",
    "bank",
    "base",
    "beam",
    "best",
    "bit",
    "block",
    "blue",
    "bond",
    "cake",
    "capita",
    "carnival",
    "cash",
    "chain",
    "city",
    "cloud",
    "coin",
    "comp",
    "compass",
    "core",
    "crown",
    "curve",
    "dash",
    "data",
    "delta",
    "direct",
    "edge",
    "energy",
    "euro",
    "fast",
    "first",
    "flow",
    "food",
    "fuel",
    "fund",
    "future",
    "galapagos",
    "gas",
    "global",
    "gold",
    "graph",
    "green",
    "group",
    "health",
    "home",
    "icon",
    "imperial",
    "index",
    "info",
    "just",
    "keep",
    "kerry",
    "king",
    "kingfisher",
    "life",
    "line",
    "link",
    "live",
    "load",
    "logic",
    "maker",
    "man",
    "mark",
    "market",
    "mask",
    "media",
    "meta",
    "metro",
    "mind",
    "mint",
    "moon",
    "move",
    "near",
    "nel",
    "net",
    "new",
    "next",
    "node",
    "north",
    "ocean",
    "one",
    "open",
    "orange",
    "orbit",
    "origin",
    "page",
    "park",
    "partners",
    "pay",
    "peak",
    "persimmon",
    "phoenix",
    "play",
    "plus",
    "point",
    "power",
    "premier",
    "prime",
    "pulse",
    "pure",
    "quest",
    "rail",
    "real",
    "reef",
    "render",
    "rise",
    "rock",
    "root",
    "rose",
    "royal",
    "rune",
    "safe",
    "sage",
    "salt",
    "sand",
    "scale",
    "score",
    "seed",
    "sense",
    "share",
    "shell",
    "shift",
    "sign",
    "signify",
    "sky",
    "smart",
    "smiths",
    "solar",
    "solid",
    "sonic",
    "sound",
    "south",
    "space",
    "spark",
    "speed",
    "spell",
    "stack",
    "stage",
    "standard",
    "star",
    "state",
    "steel",
    "step",
    "stock",
    "stone",
    "store",
    "storm",
    "story",
    "stream",
    "super",
    "surge",
    "swap",
    "swift",
    "sync",
    "tech",
    "terra",
    "time",
    "token",
    "ton",
    "total",
    "tower",
    "trade",
    "trail",
    "trend",
    "true",
    "trust",
    "turn",
    "ultra",
    "union",
    "unit",
    "unite",
    "united",
    "unity",
    "value",
    "vat",
    "vault",
    "vega",
    "verse",
    "view",
    "vinci",
    "vision",
    "vital",
    "voice",
    "wave",
    "wealth",
    "west",
    "wing",
    "wire",
    "wise",
    "world",
    "yield",
    "zero",
    "zone",
}
_STOPWORDS = {"and", "&", "of", "the", "for", "in", "on", "de", "la", "du"}


def _clean_forms(value: str) -> list[str]:
    base = re.sub(r"\s+", " ", (value or "").strip())
    if not base:
        return []
    nfc = unicodedata.normalize("NFC", base).strip()
    ascii_form = re.sub(
        r"\s+",
        " ",
        unicodedata.normalize("NFKD", base).encode("ascii", "ignore").decode("ascii"),
    ).strip()
    forms: list[str] = []
    for form in (nfc, ascii_form):
        if form and form not in forms:
            forms.append(form)
    return forms


def build_company_aliases(
    company_name: str,
    *,
    overrides: Sequence[str] | None = None,
    min_alias_length: int = 3,
    max_aliases: int = 8,
) -> list[str]:
    """Generate high-precision name variants for European equities."""
    if overrides:
        cleaned: list[str] = []
        for raw in overrides:
            for form in _clean_forms(str(raw)):
                if len(form) >= min_alias_length and form not in cleaned:
                    cleaned.append(form)
        if cleaned:
            return cleaned[:max_aliases]

    base = re.sub(r"\s+", " ", (company_name or "").strip())
    if not base:
        return []

    variants: list[str] = []

    def _add(candidate: str) -> None:
        for form in _clean_forms(candidate):
            if len(form) < min_alias_length:
                continue
            words = form.split()
            if len(words) == 1 and words[0].lower() in _GENERIC_SINGLE_WORDS:
                continue
            if form not in variants:
                variants.append(form)

    _add(base)
    words = base.split()
    while len(words) > 1:
        if len(words) >= 3 and words[-2].lower() == "class" and len(words[-1]) == 1:
            words = words[:-2]
            _add(" ".join(words))
            continue
        token_norm = re.sub(r"[.,\s]", "", words[-1]).upper()
        if token_norm in _LEGAL_SUFFIX_TOKENS:
            words = words[:-1]
            _add(" ".join(words))
            continue
        break

    if len(words) >= 2:
        for n in range(2, min(4, len(words) + 1)):
            prefix = " ".join(words[:n])
            if prefix.split()[-1].lower() in _STOPWORDS:
                continue
            _add(prefix)

    return variants[:max_aliases] or _clean_forms(base)[:max_aliases]


def build_crypto_aliases(
    symbol: str,
    name: str,
    *,
    overrides: Sequence[str] | None = None,
    max_aliases: int = 6,
) -> list[str]:
    """Generate high-precision aliases for crypto tokens without matching common English words."""
    if overrides:
        cleaned = []
        for raw in overrides:
            for form in _clean_forms(str(raw)):
                if len(form) >= 2 and form not in cleaned:
                    cleaned.append(form)
        if cleaned:
            return cleaned[:max_aliases]

    variants: list[str] = []

    def _add(candidate: str) -> None:
        for form in _clean_forms(candidate):
            if len(form) >= 2 and form not in variants:
                variants.append(form)

    clean_name = re.sub(r"\s+", " ", (name or "").strip())
    clean_sym = (symbol or "").strip().upper()

    if clean_name:
        if len(clean_name.split()) == 1 and clean_name.lower() in _GENERIC_SINGLE_WORDS:
            _add(f"{clean_name} crypto")
            _add(f"{clean_name} token")
        else:
            _add(clean_name)

    if clean_sym and len(clean_sym) >= 3 and clean_sym.lower() not in _GENERIC_SINGLE_WORDS:
        if clean_sym.isalpha() and len(clean_sym) >= 3:
            _add(clean_sym)
    elif clean_sym and clean_name and clean_sym.lower() != clean_name.lower():
        _add(f"{clean_name} ({clean_sym})")

    return variants[:max_aliases] or ([clean_name] if clean_name else [clean_sym])


def _upsert_entities(db, rows: Sequence[tuple[Any, ...]], json_wrapper) -> int:
    if not rows:
        return 0
    sql = """
        INSERT INTO news_intelligence.entities (
            domain, entity_type, canonical_code, display_name,
            aliases, external_ref, is_active, updated_at
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, now())
        ON CONFLICT (domain, canonical_code) DO UPDATE SET
            entity_type = EXCLUDED.entity_type,
            display_name = EXCLUDED.display_name,
            aliases = EXCLUDED.aliases,
            external_ref = EXCLUDED.external_ref,
            is_active = EXCLUDED.is_active,
            updated_at = now()
        WHERE (
            news_intelligence.entities.entity_type,
            news_intelligence.entities.display_name,
            news_intelligence.entities.aliases,
            news_intelligence.entities.external_ref,
            news_intelligence.entities.is_active
        ) IS DISTINCT FROM (
            EXCLUDED.entity_type,
            EXCLUDED.display_name,
            EXCLUDED.aliases,
            EXCLUDED.external_ref,
            EXCLUDED.is_active
        )
    """
    with db.cursor() as cur:
        for row in rows:
            domain, entity_type, code, name, aliases, ext_ref, active = row
            cur.execute(
                sql,
                (
                    domain,
                    entity_type,
                    code,
                    name,
                    list(aliases),
                    json_wrapper(ext_ref),
                    bool(active),
                ),
            )
    return len(rows)


def sync_global_stock_entities(db, cfg: Mapping[str, Any], json_wrapper) -> dict[str, Any]:
    """Sync active non-.MI STOXX600 companies from raw_global_stock_data.companies."""
    stock_cfg = cfg.get("global_stock") or {}
    if not stock_cfg.get("enabled", True):
        return {"domain": "global_stock", "synced": 0, "skipped": True}

    table = stock_cfg.get("source_table", "raw_global_stock_data.companies")
    universe = stock_cfg.get("universe", "STOXX600")
    exclude_suffixes = tuple(stock_cfg.get("exclude_suffixes") or (".MI",))
    overrides = stock_cfg.get("alias_overrides") or {}

    with db.cursor() as cur:
        cur.execute("SELECT to_regclass(%s) AS reg", (table,))
        reg_row = cur.fetchone()
        reg = reg_row["reg"] if isinstance(reg_row, Mapping) else reg_row[0]
        if reg is None:
            LOG.warning("Source table %s does not exist; skipping global_stock sync", table)
            return {"domain": "global_stock", "synced": 0, "missing_table": table}
        cur.execute(
            f"""
            SELECT id, ticker, name, exchange, universe, is_active
            FROM {table}
            WHERE universe = %s AND is_active = TRUE
            ORDER BY ticker
            """,
            (universe,),
        )
        source_rows = cur.fetchall()

    upsert_rows: list[tuple[Any, ...]] = []
    active_codes: list[str] = []
    for item in source_rows:
        cid = item["id"] if isinstance(item, Mapping) else item[0]
        ticker = str(item["ticker"] if isinstance(item, Mapping) else item[1]).strip()
        name = str((item["name"] if isinstance(item, Mapping) else item[2]) or ticker).strip()
        exchange = str((item["exchange"] if isinstance(item, Mapping) else item[3]) or "").strip()
        if any(ticker.endswith(sfx) for sfx in exclude_suffixes):
            continue
        aliases = build_company_aliases(name, overrides=overrides.get(ticker))
        ext_ref = {
            "schema": "raw_global_stock_data",
            "table": "companies",
            "company_id": int(cid),
            "exchange": exchange,
            "universe": universe,
        }
        upsert_rows.append(("global_stock", "company", ticker, name, aliases, ext_ref, True))
        active_codes.append(ticker)

    _upsert_entities(db, upsert_rows, json_wrapper)
    if active_codes:
        with db.cursor() as cur:
            cur.execute(
                """
                UPDATE news_intelligence.entities
                SET is_active = FALSE, updated_at = now()
                WHERE domain = 'global_stock'
                  AND is_active = TRUE
                  AND NOT (canonical_code = ANY(%s))
                """,
                (active_codes,),
            )
    return {"domain": "global_stock", "synced": len(upsert_rows)}


def sync_crypto_entities(db, cfg: Mapping[str, Any], json_wrapper) -> dict[str, Any]:
    """Auto-sync active crypto tokens from raw_crypto_data."""
    crypto_cfg = cfg.get("crypto") or {}
    if not crypto_cfg.get("enabled", True):
        return {"domain": "crypto", "synced": 0, "skipped": True}

    source_mode = str(crypto_cfg.get("source_mode", "top100_info")).strip().lower()
    exclude_stablecoins = bool(crypto_cfg.get("exclude_stablecoins", True))
    overrides = crypto_cfg.get("alias_overrides") or {}
    limit = int(crypto_cfg.get("limit", 100))

    with db.cursor() as cur:
        if source_mode == "cmc_top30":
            cur.execute(
                "SELECT to_regproc('raw_crypto_data.cmc_top30_universe_as_of(timestamptz)') AS reg"
            )
            reg_row = cur.fetchone()
            reg = reg_row["reg"] if isinstance(reg_row, Mapping) else reg_row[0]
            if reg is None:
                LOG.warning(
                    "raw_crypto_data.cmc_top30_universe_as_of not found; skipping crypto sync"
                )
                return {
                    "domain": "crypto",
                    "synced": 0,
                    "missing_source": "cmc_top30_universe_as_of",
                }
            cur.execute(
                """
                SELECT symbol, name, cmc_id
                FROM raw_crypto_data.cmc_top30_universe_as_of(now())
                ORDER BY symbol
                LIMIT %s
                """,
                (limit,),
            )
            source_rows = cur.fetchall()
            parsed = [
                (
                    str(r["symbol"] if isinstance(r, Mapping) else r[0]).strip().upper(),
                    str((r["name"] if isinstance(r, Mapping) else r[1]) or "").strip(),
                    {
                        "schema": "raw_crypto_data",
                        "source": "cmc_top30_universe_as_of",
                        "cmc_id": r["cmc_id"] if isinstance(r, Mapping) else r[2],
                    },
                )
                for r in source_rows
            ]
        else:
            table = crypto_cfg.get("source_table", "raw_crypto_data.coin_marketcap_top100_info")
            cur.execute("SELECT to_regclass(%s) AS reg", (table,))
            reg_row = cur.fetchone()
            reg = reg_row["reg"] if isinstance(reg_row, Mapping) else reg_row[0]
            if reg is None:
                LOG.warning("Source table %s does not exist; skipping crypto sync", table)
                return {"domain": "crypto", "synced": 0, "missing_table": table}
            stable_clause = (
                "WHERE LOWER(COALESCE(NULLIF(TRIM(stablecoin::text), ''), '0')) "
                "NOT IN ('1', 't', 'true', 'y', 'yes')"
                if exclude_stablecoins
                else ""
            )
            cur.execute(
                f"""
                SELECT DISTINCT ON (UPPER(TRIM(symbol)))
                    UPPER(TRIM(symbol)) AS symbol,
                    TRIM(name) AS name,
                    marketcap,
                    available_exchange
                FROM {table}
                {stable_clause}
                ORDER BY UPPER(TRIM(symbol)), marketcap DESC NULLS LAST
                """
            )
            source_rows = cur.fetchall()

            # Sort by marketcap descending and cap to configured limit
            def _mcap(row):
                val = row["marketcap"] if isinstance(row, Mapping) else row[2]
                try:
                    return float(val) if val is not None else -1.0
                except (TypeError, ValueError):
                    return -1.0

            source_rows = sorted(source_rows, key=_mcap, reverse=True)[:limit]
            parsed = [
                (
                    str(r["symbol"] if isinstance(r, Mapping) else r[0]).strip().upper(),
                    str((r["name"] if isinstance(r, Mapping) else r[1]) or "").strip(),
                    {
                        "schema": "raw_crypto_data",
                        "table": table.split(".")[-1],
                        "available_exchange": r["available_exchange"]
                        if isinstance(r, Mapping)
                        else r[3],
                    },
                )
                for r in source_rows
            ]

    upsert_rows: list[tuple[Any, ...]] = []
    active_codes: list[str] = []
    for sym, name, ext_ref in parsed:
        if not sym:
            continue
        display_name = name or sym
        aliases = build_crypto_aliases(sym, display_name, overrides=overrides.get(sym))
        upsert_rows.append(("crypto", "token", sym, display_name, aliases, ext_ref, True))
        active_codes.append(sym)

    _upsert_entities(db, upsert_rows, json_wrapper)
    if active_codes:
        with db.cursor() as cur:
            cur.execute(
                """
                UPDATE news_intelligence.entities
                SET is_active = FALSE, updated_at = now()
                WHERE domain = 'crypto'
                  AND is_active = TRUE
                  AND NOT (canonical_code = ANY(%s))
                """,
                (active_codes,),
            )
    return {"domain": "crypto", "synced": len(upsert_rows)}


def sync_static_domain_entities(db, cfg: Mapping[str, Any], json_wrapper) -> list[dict[str, Any]]:
    """Sync static YAML-configured domains such as electricity or macro."""
    static_domains = cfg.get("static_domains") or {}
    results: list[dict[str, Any]] = []
    for domain, domain_cfg in static_domains.items():
        if not isinstance(domain_cfg, Mapping) or not domain_cfg.get("enabled", True):
            continue
        items = domain_cfg.get("entities") or []
        upsert_rows: list[tuple[Any, ...]] = []
        active_codes: list[str] = []
        for item in items:
            code = str(item["code"]).strip()
            name = str(item["name"]).strip()
            entity_type = str(
                item.get("entity_type", domain_cfg.get("default_entity_type", "topic"))
            ).strip()
            raw_aliases = item.get("aliases") or [name]
            aliases = []
            for alias in raw_aliases:
                for form in _clean_forms(str(alias)):
                    if len(form) >= 2 and form not in aliases:
                        aliases.append(form)
            ext_ref = dict(item.get("external_ref") or {})
            upsert_rows.append((domain, entity_type, code, name, aliases, ext_ref, True))
            active_codes.append(code)
        _upsert_entities(db, upsert_rows, json_wrapper)
        if active_codes:
            with db.cursor() as cur:
                cur.execute(
                    """
                    UPDATE news_intelligence.entities
                    SET is_active = FALSE, updated_at = now()
                    WHERE domain = %s
                      AND is_active = TRUE
                      AND NOT (canonical_code = ANY(%s))
                    """,
                    (domain, active_codes),
                )
        results.append({"domain": domain, "synced": len(upsert_rows)})
    return results


def _build_trie_regex(words: Sequence[str]) -> str:
    """Compile a list of lowercase aliases into a longest-match prefix-trie regex."""
    root: dict[str, Any] = {}
    for word in words:
        node = root
        for ch in word:
            node = node.setdefault(ch, {})
        node[""] = True

    def _emit(node: dict[str, Any]) -> str:
        has_end = "" in node
        children = [(k, v) for k, v in node.items() if k != ""]
        if not children:
            return ""
        parts = [re.escape(ch) + _emit(sub) for ch, sub in sorted(children)]
        body = parts[0] if len(parts) == 1 else "(?:" + "|".join(parts) + ")"
        if has_end:
            return "(?:" + body + ")?"
        return body

    return _emit(root)


class AliasMatcher:
    """Fast compiled word-boundary matcher across all active entities in a domain."""

    def __init__(self, entities: Sequence[Mapping[str, Any]]):
        alias_to_entities: dict[str, list[tuple[int, str]]] = {}
        for entity in entities:
            eid = int(entity["id"])
            for alias in entity.get("aliases") or ():
                text = re.sub(r"\s+", " ", str(alias or "").strip())
                if len(text) < 2:
                    continue
                key = text.lower()
                alias_to_entities.setdefault(key, []).append((eid, text))

        ordered_aliases = sorted(alias_to_entities.keys(), key=len, reverse=True)
        self._alias_to_entities = alias_to_entities
        if ordered_aliases:
            pattern = (
                r"(?<![A-Za-z0-9])(" + _build_trie_regex(ordered_aliases) + r")(?![A-Za-z0-9])"
            )
            self._regex = re.compile(pattern, re.IGNORECASE)
        else:
            self._regex = None

    def match_text(self, *texts: str) -> dict[int, list[str]]:
        if self._regex is None:
            return {}
        combined = " \n ".join(t for t in texts if t)
        if not combined:
            return {}
        matched: dict[int, list[str]] = {}
        for hit in self._regex.finditer(combined):
            key = re.sub(r"\s+", " ", hit.group(1).strip()).lower()
            for eid, canonical_alias in self._alias_to_entities.get(key, ()):
                bucket = matched.setdefault(eid, [])
                if canonical_alias not in bucket:
                    bucket.append(canonical_alias)
        return matched
