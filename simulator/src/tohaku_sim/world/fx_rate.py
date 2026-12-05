"""Historical USD -> VND transfer rate backfill from Vietcombank with per-day caching."""
from __future__ import annotations

import json
import time
import urllib.request
from collections.abc import Callable
from dataclasses import dataclass
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path

_VCB_URL = "https://www.vietcombank.com.vn/api/exchangerates?date={day}"
_RATE_QUANT = Decimal("0.0001")


@dataclass(frozen=True)
class FxRateRow:
    """Single daily reference FX rate row (``USD -> VND``)."""

    rate_date: date
    base_currency: str
    quote_currency: str
    rate: Decimal
    source: str
    data_origin: str


def _default_fetch(day: date) -> bytes:
    url = _VCB_URL.format(day=day.isoformat())
    req = urllib.request.Request(url, headers={"User-Agent": "tohaku-sim/1.0"})
    with urllib.request.urlopen(req, timeout=15) as resp:
        return resp.read()


def _parse_vcb_usd_transfer(payload: bytes) -> Decimal | None:
    obj = json.loads(payload.decode("utf-8"))
    for item in obj.get("Data") or []:
        if str(item.get("currencyCode") or "").upper() == "USD":
            raw_transfer = str(item.get("transfer") or "").replace(",", "").strip()
            if raw_transfer and raw_transfer != "-":
                val = Decimal(raw_transfer).quantize(_RATE_QUANT)
                if val > 0:
                    return val
    return None


def _fetch_with_retry(
    day: date,
    fetch_fn: Callable[[date], bytes],
    sleep_fn: Callable[[float], None],
    attempts: int = 3,
) -> bytes:
    last_exc: Exception | None = None
    for idx in range(attempts):
        try:
            return fetch_fn(day)
        except Exception as exc:  # noqa: BLE001
            last_exc = exc
            if idx + 1 < attempts:
                sleep_fn(0.5 * (2**idx))
    assert last_exc is not None
    raise last_exc


def backfill_vcb_rates(
    start_date: date,
    end_exclusive: date,
    cache_dir: Path,
    fetch_fn: Callable[[date], bytes] | None = None,
    sleep_fn: Callable[[float], None] | None = None,
) -> list[FxRateRow]:
    """Backfill daily USD->VND transfer rates for ``[start_date, end_exclusive)``."""
    if start_date >= end_exclusive:
        return []
    cache_dir.mkdir(parents=True, exist_ok=True)
    fetch = fetch_fn or _default_fetch
    sleep = sleep_fn or time.sleep

    rows: list[FxRateRow] = []
    last_rate: Decimal | None = None
    cur = start_date
    while cur < end_exclusive:
        cache_file = cache_dir / f"{cur.isoformat()}.json"
        rate: Decimal | None = None
        if cache_file.is_file():
            rate = _parse_vcb_usd_transfer(cache_file.read_bytes())
        else:
            try:
                raw = _fetch_with_retry(cur, fetch, sleep)
                parsed = _parse_vcb_usd_transfer(raw)
                if parsed is not None:
                    cache_file.write_bytes(raw)
                    rate = parsed
                sleep(0.25)
            except Exception:  # noqa: BLE001
                rate = None

        if rate is not None:
            last_rate = rate
            rows.append(
                FxRateRow(
                    rate_date=cur,
                    base_currency="USD",
                    quote_currency="VND",
                    rate=rate,
                    source="vcb_transfer",
                    data_origin="real",
                )
            )
        else:
            if last_rate is None:
                raise RuntimeError(f"no VCB rate available on initial backfill date {cur}")
            rows.append(
                FxRateRow(
                    rate_date=cur,
                    base_currency="USD",
                    quote_currency="VND",
                    rate=last_rate,
                    source="carry_forward",
                    data_origin="carried_forward",
                )
            )
        cur += timedelta(days=1)
    return rows
