"""
Trading-day helpers for STOXX600 workflows.

Hybrid calendar model:
- Master scheduler calendar: Xetra (`MASTER_CALENDAR`)
- Exchange-aware calendars for ticker bucketing/provenance windows
- Full-closure days only (half-days intentionally ignored)
"""

from __future__ import annotations

from datetime import date, timedelta
from functools import lru_cache
import os
from typing import Dict, Iterable, Optional, Set, Tuple

import pandas as pd

try:
    from dateutil.easter import easter
except Exception:  # pragma: no cover
    easter = None

try:
    import yaml
except Exception:  # pragma: no cover
    yaml = None

try:
    import holidays as py_holidays
except Exception:  # pragma: no cover
    py_holidays = None


MASTER_CALENDAR = "xetra"
MASTER_RUN_POLICY = "xetra_or_euronext_core_open"
_CAL_DIR = os.path.join(os.path.dirname(__file__), "calendars")
_EXCHANGE_OVERRIDES_PATH = os.path.join(_CAL_DIR, "exchange_overrides.yaml")
_YEAR_EXCEPTIONS_PATH = os.path.join(_CAL_DIR, "year_exceptions.yaml")


_DEFAULT_SUFFIX_TO_CALENDAR = {
    # Euronext core
    "AS": "euronext_core",
    "BR": "euronext_core",
    "PA": "euronext_core",
    "LS": "euronext_core",
    # Euronext-specific overrides
    "IR": "dublin",
    "MI": "milan",
    "OL": "oslo",
    # Major venues
    "LSE": "lse",
    "XETRA": "xetra",
    "F": "xetra",
    "STU": "xetra",
    "ST": "stockholm",
    "HE": "helsinki",
    "CO": "copenhagen",
    "SW": "swiss",
    "MC": "madrid",
    "VI": "vienna",
    "WAR": "warsaw",
    # Explicit mappings
    "US": "nyse",
    "IL": "dublin",
    # Safe fallback aliases
    "LI": "xetra",
}


def _safe_parse_date(raw) -> Optional[date]:
    try:
        ts = pd.Timestamp(raw)
        if pd.isna(ts):
            return None
        return ts.normalize().date()
    except Exception:
        return None


def _nth_weekday(year: int, month: int, weekday: int, n: int) -> date:
    # weekday: Monday=0 ... Sunday=6
    d = date(year, month, 1)
    while d.weekday() != weekday:
        d += timedelta(days=1)
    d += timedelta(days=7 * (n - 1))
    return d


def _last_weekday(year: int, month: int, weekday: int) -> date:
    if month == 12:
        d = date(year + 1, 1, 1) - timedelta(days=1)
    else:
        d = date(year, month + 1, 1) - timedelta(days=1)
    while d.weekday() != weekday:
        d -= timedelta(days=1)
    return d


def _midsummer_eve(year: int) -> Optional[date]:
    """
    Return Nordic Midsummer Eve (Friday between Jun 19 and Jun 25).
    """
    for day_num in range(19, 26):
        d = date(year, 6, day_num)
        if d.weekday() == 4:  # Friday
            return d
    return None


def _easter_related(year: int) -> Dict[str, Optional[date]]:
    if easter is None:
        return {
            "easter_sunday": None,
            "maundy_thursday": None,
            "good_friday": None,
            "easter_monday": None,
            "ascension_day": None,
            "whit_monday": None,
        }
    es = easter(year)
    return {
        "easter_sunday": es,
        "maundy_thursday": es - timedelta(days=3),
        "good_friday": es - timedelta(days=2),
        "easter_monday": es + timedelta(days=1),
        "ascension_day": es + timedelta(days=39),
        "whit_monday": es + timedelta(days=50),
    }


def _year_date_set(year: int, days: Iterable[Optional[date]]) -> Set[date]:
    out = set()
    for d in days:
        if isinstance(d, date) and d.year == year:
            out.add(d)
    return out


def _country_holidays(country: str, year: int, subdiv: Optional[str] = None) -> Set[date]:
    if py_holidays is None:
        return set()
    try:
        kwargs = {"years": [year]}
        if subdiv:
            kwargs["subdiv"] = subdiv
        h = py_holidays.country_holidays(country, **kwargs)
        return set(h.keys())
    except Exception:
        return set()


def _load_yaml(path: str) -> dict:
    if yaml is None or not os.path.exists(path):
        return {}
    try:
        with open(path, "r", encoding="utf-8") as f:
            data = yaml.safe_load(f) or {}
            if isinstance(data, dict):
                return data
    except Exception:
        return {}
    return {}


@lru_cache(maxsize=1)
def _config_suffix_mapping() -> Dict[str, str]:
    cfg = _load_yaml(_EXCHANGE_OVERRIDES_PATH)
    suffix_to_calendar = dict(_DEFAULT_SUFFIX_TO_CALENDAR)
    user_map = (cfg or {}).get("suffix_to_calendar", {})
    if isinstance(user_map, dict):
        for k, v in user_map.items():
            sk = str(k).strip().upper()
            sv = str(v).strip().lower()
            if sk and sv:
                suffix_to_calendar[sk] = sv
    return suffix_to_calendar


@lru_cache(maxsize=1)
def _calendar_defaults() -> Tuple[str, str]:
    cfg = _load_yaml(_EXCHANGE_OVERRIDES_PATH)
    master = str((cfg or {}).get("master_calendar", MASTER_CALENDAR)).strip().lower() or MASTER_CALENDAR
    fallback = str((cfg or {}).get("fallback_calendar", master)).strip().lower() or master
    return master, fallback


@lru_cache(maxsize=1)
def _master_run_policy_cfg() -> str:
    cfg = _load_yaml(_EXCHANGE_OVERRIDES_PATH)
    pol = str((cfg or {}).get("master_run_policy", MASTER_RUN_POLICY)).strip().lower()
    return pol or MASTER_RUN_POLICY


@lru_cache(maxsize=1)
def _year_exception_index() -> Dict[str, Dict[int, Dict[str, Set[date]]]]:
    raw = _load_yaml(_YEAR_EXCEPTIONS_PATH)
    result: Dict[str, Dict[int, Dict[str, Set[date]]]] = {}
    calendars = (raw or {}).get("calendars", {})
    if not isinstance(calendars, dict):
        return result
    for cal_key, payload in calendars.items():
        ck = str(cal_key).strip().lower()
        if not ck or not isinstance(payload, dict):
            continue
        result.setdefault(ck, {})
        for mode in ("add", "remove"):
            mode_block = payload.get(mode, {})
            if not isinstance(mode_block, dict):
                continue
            for year_key, dates in mode_block.items():
                try:
                    y = int(year_key)
                except Exception:
                    continue
                result[ck].setdefault(y, {"add": set(), "remove": set()})
                if isinstance(dates, list):
                    parsed = {_safe_parse_date(x) for x in dates}
                    parsed = {d for d in parsed if isinstance(d, date) and d.year == y}
                    result[ck][y][mode].update(parsed)
    return result


def resolve_calendar_key(
    ticker: Optional[str] = None,
    suffix: Optional[str] = None,
    exchange: Optional[str] = None,
    default: Optional[str] = None,
) -> str:
    """
    Resolve calendar key from ticker/suffix/exchange.
    Unknown suffixes fall back to configured fallback/master calendar.
    """
    master, fallback = _calendar_defaults()
    fallback_key = str(default or fallback or master or MASTER_CALENDAR).strip().lower()
    cand = None
    if suffix:
        cand = str(suffix).strip().upper()
    elif exchange:
        cand = str(exchange).strip().upper()
    elif ticker and "." in str(ticker):
        cand = str(ticker).split(".")[-1].strip().upper()

    if not cand:
        return fallback_key

    mapped = _config_suffix_mapping().get(cand)
    return str(mapped or fallback_key).strip().lower()


def _manual_euronext_core(year: int) -> Set[date]:
    er = _easter_related(year)
    return _year_date_set(
        year,
        [
            date(year, 1, 1),
            er["good_friday"],
            er["easter_monday"],
            date(year, 5, 1),
            date(year, 12, 25),
        ],
    )


def _manual_xetra(year: int) -> Set[date]:
    er = _easter_related(year)
    return _year_date_set(
        year,
        [
            date(year, 1, 1),
            er["good_friday"],
            er["easter_monday"],
            date(year, 5, 1),
            date(year, 12, 24),
            date(year, 12, 25),
            date(year, 12, 26),
            date(year, 12, 31),
        ],
    )


def _manual_milan(year: int) -> Set[date]:
    er = _easter_related(year)
    return _year_date_set(
        year,
        [
            date(year, 1, 1),
            er["good_friday"],
            er["easter_monday"],
            date(year, 5, 1),
            date(year, 8, 15),  # Ferragosto
            date(year, 12, 24),
            date(year, 12, 25),
            date(year, 12, 26),
            date(year, 12, 31),
        ],
    )


def _manual_oslo(year: int) -> Set[date]:
    er = _easter_related(year)
    return _year_date_set(
        year,
        [
            date(year, 1, 1),
            er["maundy_thursday"],
            er["good_friday"],
            er["easter_monday"],
            date(year, 5, 1),
            date(year, 5, 17),
            er["ascension_day"],
            er["whit_monday"],
            date(year, 12, 24),
            date(year, 12, 25),
            date(year, 12, 26),
            date(year, 12, 31),
        ],
    )


def _manual_dublin_exchange_adjustments(year: int) -> Set[date]:
    """
    Exchange-specific supplement for Dublin (Euronext Dublin):
    - Irish May Bank Holiday (first Monday in May)
    - St Stephen's Day closure/substitute
    """
    out: Set[date] = set()
    out.add(_nth_weekday(year, 5, 0, 1))  # first Monday in May

    dec26 = date(year, 12, 26)
    if dec26.weekday() < 5:
        out.add(dec26)
    elif dec26.weekday() == 5:  # Saturday -> Monday substitute
        out.add(date(year, 12, 28))
    elif dec26.weekday() == 6:  # Sunday -> Monday substitute
        out.add(date(year, 12, 27))
    return {d for d in out if d.weekday() < 5}


def _manual_copenhagen(year: int) -> Set[date]:
    """
    Nasdaq Copenhagen full-closure rules.
    """
    er = _easter_related(year)
    out = _year_date_set(
        year,
        [
            date(year, 1, 1),
            er["maundy_thursday"],
            er["good_friday"],
            er["easter_monday"],
            er["ascension_day"],
            er["whit_monday"],
            date(year, 6, 5),    # Constitution Day
            date(year, 12, 24),
            date(year, 12, 25),
            date(year, 12, 26),
            date(year, 12, 31),
        ],
    )

    # Day after Ascension (Friday) when it is a weekday in same year.
    asc = er.get("ascension_day")
    if isinstance(asc, date):
        day_after_asc = asc + timedelta(days=1)
        if day_after_asc.year == year and day_after_asc.weekday() < 5:
            out.add(day_after_asc)

    return {d for d in out if d.weekday() < 5}


def _manual_stockholm(year: int) -> Set[date]:
    """
    Nasdaq Stockholm full-closure rules.
    """
    er = _easter_related(year)
    return _year_date_set(
        year,
        [
            date(year, 1, 1),
            date(year, 1, 6),    # Epiphany
            er["good_friday"],
            er["easter_monday"],
            date(year, 5, 1),
            er["ascension_day"],
            _midsummer_eve(year),
            date(year, 12, 24),
            date(year, 12, 25),
            date(year, 12, 26),
            date(year, 12, 31),
        ],
    )


def _manual_helsinki(year: int) -> Set[date]:
    """
    Nasdaq Helsinki full-closure rules.
    """
    er = _easter_related(year)
    return _year_date_set(
        year,
        [
            date(year, 1, 1),
            date(year, 1, 6),    # Epiphany
            er["good_friday"],
            er["easter_monday"],
            date(year, 5, 1),
            er["ascension_day"],
            _midsummer_eve(year),
            date(year, 12, 24),
            date(year, 12, 25),
            date(year, 12, 26),
            date(year, 12, 31),
        ],
    )


def _manual_vienna(year: int) -> Set[date]:
    """
    Vienna exchange full-closure rules.
    """
    er = _easter_related(year)
    return _year_date_set(
        year,
        [
            date(year, 1, 1),
            er["good_friday"],
            er["easter_monday"],
            date(year, 5, 1),
            date(year, 10, 26),  # National Day
            date(year, 12, 24),
            date(year, 12, 25),
            date(year, 12, 31),
        ],
    )


def _manual_warsaw(year: int) -> Set[date]:
    """
    Warsaw exchange full-closure rules.
    """
    er = _easter_related(year)
    corpus_christi = None
    if isinstance(er.get("easter_sunday"), date):
        corpus_christi = er["easter_sunday"] + timedelta(days=60)
    return _year_date_set(
        year,
        [
            date(year, 1, 1),
            date(year, 1, 6),    # Epiphany
            er["good_friday"],
            er["easter_monday"],
            date(year, 5, 1),
            corpus_christi,
            date(year, 8, 15),   # Assumption Day
            date(year, 11, 1),   # All Saints
            date(year, 11, 11),  # Independence Day
            date(year, 12, 24),
            date(year, 12, 25),
            date(year, 12, 26),
            date(year, 12, 31),
        ],
    )


def _manual_dublin(year: int) -> Set[date]:
    """
    Euronext Dublin baseline = Euronext core + Dublin exchange supplements.
    """
    out = set(_manual_euronext_core(year))
    out |= _manual_dublin_exchange_adjustments(year)
    return out


def _manual_swiss(year: int) -> Set[date]:
    """
    SIX Swiss Exchange full-closure rules.
    """
    er = _easter_related(year)
    return _year_date_set(
        year,
        [
            date(year, 1, 1),
            date(year, 1, 2),    # Berchtold's Day
            er["good_friday"],
            er["easter_monday"],
            date(year, 5, 1),
            er["ascension_day"],
            er["whit_monday"],
            date(year, 12, 24),
            date(year, 12, 25),
            date(year, 12, 31),
        ],
    )


def _manual_madrid(year: int) -> Set[date]:
    """
    BME Madrid full-closure rules.
    Keep full closures only; 24/31 Dec are early close (not full close).
    """
    er = _easter_related(year)
    out = _year_date_set(
        year,
        [
            date(year, 1, 1),
            er["good_friday"],
            er["easter_monday"],
            date(year, 5, 1),
            date(year, 12, 25),
            date(year, 12, 26),  # when weekday
        ],
    )
    return {d for d in out if d.weekday() < 5}


def _holiday_set_with_weekday_filter(country: str, year: int, subdiv: Optional[str] = None) -> Set[date]:
    return {d for d in _country_holidays(country, year, subdiv=subdiv) if d.weekday() < 5}


def _manual_us_nyse(year: int) -> Set[date]:
    er = _easter_related(year)
    out = {
        _nth_weekday(year, 1, 0, 3),   # MLK Day
        _nth_weekday(year, 2, 0, 3),   # Presidents' Day
        _last_weekday(year, 5, 0),     # Memorial Day
        _nth_weekday(year, 9, 0, 1),   # Labor Day
        _nth_weekday(year, 11, 3, 4),  # Thanksgiving
    }
    out.add(date(year, 1, 1))
    out.add(date(year, 6, 19))
    out.add(date(year, 7, 4))
    out.add(date(year, 12, 25))
    if er["good_friday"] is not None:
        out.add(er["good_friday"])

    observed = set()
    for d in out:
        if d.weekday() == 5:
            observed.add(d - timedelta(days=1))
        elif d.weekday() == 6:
            observed.add(d + timedelta(days=1))
        else:
            observed.add(d)
    return {d for d in observed if d.year == year and d.weekday() < 5}


@lru_cache(maxsize=512)
def _calendar_holidays_for_year(calendar_key: str, year: int) -> frozenset[date]:
    ck = str(calendar_key or MASTER_CALENDAR).strip().lower()

    if ck == "xetra":
        days = _manual_xetra(year)
    elif ck == "euronext_core":
        days = _manual_euronext_core(year)
    elif ck == "milan":
        days = _manual_milan(year)
    elif ck == "oslo":
        days = _manual_oslo(year)
    elif ck == "lse":
        # England/Wales bank holiday set aligns with LSE full closure pattern.
        days = _holiday_set_with_weekday_filter("GB", year, subdiv="ENG")
    elif ck == "dublin":
        days = _manual_dublin(year)
    elif ck == "stockholm":
        days = _manual_stockholm(year)
    elif ck == "helsinki":
        days = _manual_helsinki(year)
    elif ck == "copenhagen":
        days = _manual_copenhagen(year)
    elif ck == "swiss":
        days = _manual_swiss(year)
    elif ck == "madrid":
        days = _manual_madrid(year)
    elif ck == "vienna":
        days = _manual_vienna(year)
    elif ck == "warsaw":
        days = _manual_warsaw(year)
    elif ck == "nyse":
        days = _manual_us_nyse(year)
    else:
        days = _manual_xetra(year)

    # If holidays package is unavailable, keep deterministic manual fallback
    # for keys that would otherwise become empty.
    if not days and py_holidays is None:
        if ck in {"swiss", "madrid", "lse"}:
            days = _manual_euronext_core(year)

    exc = _year_exception_index().get(ck, {}).get(year, {})
    add_set = set(exc.get("add", set()))
    rm_set = set(exc.get("remove", set()))
    days = (set(days) | add_set) - rm_set
    return frozenset(d for d in days if isinstance(d, date) and d.year == year)


def is_trading_day(ts, calendar_key: Optional[str] = None) -> bool:
    d = pd.Timestamp(ts).normalize().date()
    if d.weekday() >= 5:
        return False
    ck = str(calendar_key or _calendar_defaults()[0] or MASTER_CALENDAR).strip().lower()
    return d not in _calendar_holidays_for_year(ck, d.year)


def next_trading_day(
    ts,
    include_current: bool = True,
    calendar_key: Optional[str] = None,
) -> pd.Timestamp:
    """
    Return next trading day on/after ts (or strictly after when include_current=False).
    """
    ck = str(calendar_key or _calendar_defaults()[0] or MASTER_CALENDAR).strip().lower()
    d = pd.Timestamp(ts).normalize()
    if not include_current:
        d = d + pd.Timedelta(days=1)
    for _ in range(370):
        if is_trading_day(d, calendar_key=ck):
            return d.normalize()
        d = d + pd.Timedelta(days=1)
    return pd.Timestamp(ts).normalize()


def previous_trading_day(
    ts,
    include_current: bool = False,
    calendar_key: Optional[str] = None,
) -> pd.Timestamp:
    """
    Return previous trading day before ts (or on/before when include_current=True).
    """
    ck = str(calendar_key or _calendar_defaults()[0] or MASTER_CALENDAR).strip().lower()
    d = pd.Timestamp(ts).normalize()
    if not include_current:
        d = d - pd.Timedelta(days=1)
    for _ in range(370):
        if is_trading_day(d, calendar_key=ck):
            return d.normalize()
        d = d - pd.Timedelta(days=1)
    return pd.Timestamp(ts).normalize()


def decision_window(
    trade_date,
    approach: str = "conservative",
    calendar_key: Optional[str] = None,
    cutoff_hour: int = 15,
) -> Tuple[pd.Timestamp, pd.Timestamp]:
    """
    Return (window_start, window_end) for a trade date under given approach.
    - conservative: 00:00 prev_trading_day -> 00:00 trade_date
    - aggressive:   cutoff prev_trading_day -> cutoff trade_date
    """
    ck = str(calendar_key or _calendar_defaults()[0] or MASTER_CALENDAR).strip().lower()
    t = pd.Timestamp(trade_date).normalize()
    prev = previous_trading_day(t, include_current=False, calendar_key=ck)
    ap = str(approach or "conservative").strip().lower()
    if ap == "aggressive":
        start = prev + pd.Timedelta(hours=int(cutoff_hour))
        end = t + pd.Timedelta(hours=int(cutoff_hour))
    else:
        start = prev
        end = t
    return start, end


def available_calendar_keys() -> Set[str]:
    out = set(_config_suffix_mapping().values())
    out.add(_calendar_defaults()[0])
    out.add(_calendar_defaults()[1])
    return {str(x).strip().lower() for x in out if str(x).strip()}


def get_master_run_policy() -> str:
    return _master_run_policy_cfg()


def is_master_run_day(ts, policy: Optional[str] = None) -> bool:
    """
    Evaluate whether a scheduler-triggered run should proceed.

    Policies:
    - xetra_strict
    - euronext_core_strict
    - xetra_or_euronext_core_open
    - union_of_active_exchanges
    """
    pol = str(policy or _master_run_policy_cfg() or MASTER_RUN_POLICY).strip().lower()
    if pol == "xetra_strict":
        return is_trading_day(ts, calendar_key="xetra")
    if pol == "euronext_core_strict":
        return is_trading_day(ts, calendar_key="euronext_core")
    if pol == "xetra_or_euronext_core_open":
        return is_trading_day(ts, calendar_key="xetra") or is_trading_day(ts, calendar_key="euronext_core")
    if pol == "union_of_active_exchanges":
        keys = available_calendar_keys()
        if not keys:
            return is_trading_day(ts, calendar_key="xetra")
        return any(is_trading_day(ts, calendar_key=k) for k in keys)
    # Safe fallback
    return is_trading_day(ts, calendar_key="xetra")


def previous_master_run_day(
    ts,
    include_current: bool = False,
    policy: Optional[str] = None,
) -> pd.Timestamp:
    """
    Return previous date that satisfies master run policy.
    """
    d = pd.Timestamp(ts).normalize()
    if not include_current:
        d = d - pd.Timedelta(days=1)
    for _ in range(370):
        if is_master_run_day(d, policy=policy):
            return d.normalize()
        d = d - pd.Timedelta(days=1)
    return pd.Timestamp(ts).normalize()


def next_master_run_day(
    ts,
    include_current: bool = True,
    policy: Optional[str] = None,
) -> pd.Timestamp:
    """
    Return next date that satisfies master run policy.
    """
    d = pd.Timestamp(ts).normalize()
    if not include_current:
        d = d + pd.Timedelta(days=1)
    for _ in range(370):
        if is_master_run_day(d, policy=policy):
            return d.normalize()
        d = d + pd.Timedelta(days=1)
    return pd.Timestamp(ts).normalize()
