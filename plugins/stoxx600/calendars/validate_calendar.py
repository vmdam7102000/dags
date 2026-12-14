#!/usr/bin/env python3
"""
Quick calendar validation/visibility utility.

Usage:
  python -m plugins.stoxx600.calendars.validate_calendar --start-year 2025 --end-year 2030
"""

from __future__ import annotations

import argparse

from plugins.stoxx600.trading_calendar import (
    available_calendar_keys,
    get_master_run_policy,
    is_master_run_day,
    is_trading_day,
)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--start-year", type=int, default=2025)
    ap.add_argument("--end-year", type=int, default=2035)
    args = ap.parse_args()

    keys = sorted(available_calendar_keys())
    print(f"Calendar keys: {', '.join(keys)}")
    print(f"Range: {args.start_year}..{args.end_year}")
    pol = get_master_run_policy()
    print(f"Master run policy: {pol}")
    print(
        f"Sample master-run day check {args.start_year}-12-24: {is_master_run_day(f'{args.start_year}-12-24', policy=pol)}"
    )
    print("-" * 72)

    for y in range(args.start_year, args.end_year + 1):
        print(f"\nYear {y}")
        for ck in keys:
            # Count full closure weekdays only
            closed = 0
            for m in range(1, 13):
                for d in range(1, 32):
                    try:
                        day = f"{y:04d}-{m:02d}-{d:02d}"
                    except Exception:
                        continue
                    try:
                        import pandas as pd

                        ts = pd.Timestamp(day)
                    except Exception:
                        continue
                    if ts.weekday() >= 5:
                        continue
                    if not is_trading_day(ts, calendar_key=ck):
                        closed += 1
            print(f"  {ck:14s} closed_weekdays={closed:3d}")


if __name__ == "__main__":
    main()
