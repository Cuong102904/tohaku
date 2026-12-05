"""Daily USD -> VND FX rate fetcher (VCB -> open.er-api.com -> carry_forward)."""

from __future__ import annotations

import csv
import io
import json
import os
import urllib.request
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from zoneinfo import ZoneInfo

from .common import RejectedFile
from .reference import parse_reference

_VN_TZ = ZoneInfo("Asia/Ho_Chi_Minh")
_VCB_URL = "https://www.vietcombank.com.vn/api/exchangerates?date={day}"
_ER_API_URL = "https://open.er-api.com/v6/latest/USD"
_RATE_QUANT = Decimal("0.0001")


@dataclass(frozen=True)
class FxFetchResult:
    """Result of resolving a single daily FX rate."""

    rate_date: date
    rate: Decimal
    source: str
    data_origin: str
    vcb_date: date | None
    stale: bool


def _http_get(url: str, timeout: float = 15.0) -> bytes:
    req = urllib.request.Request(url, headers={"User-Agent": "tohaku-lake/1.0"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.read()


def _parse_vcb(payload: bytes, target_date: date) -> tuple[Decimal, date | None, bool] | None:
    obj = json.loads(payload.decode("utf-8"))
    raw_date = str(obj.get("Date") or "").strip()
    vcb_date: date | None = None
    if raw_date:
        try:
            vcb_date = date.fromisoformat(raw_date[:10])
        except ValueError:
            vcb_date = None
    for item in obj.get("Data") or []:
        if str(item.get("currencyCode") or "").upper() == "USD":
            raw_transfer = str(item.get("transfer") or "").replace(",", "").strip()
            if raw_transfer and raw_transfer != "-":
                val = Decimal(raw_transfer).quantize(_RATE_QUANT)
                if val > 0:
                    stale = (
                        vcb_date is not None
                        and (target_date - vcb_date).days >= 2
                        and target_date.weekday() < 5
                    )
                    return val, vcb_date, stale
    return None


def _parse_er_api(payload: bytes, target_date: date) -> Decimal | None:
    obj = json.loads(payload.decode("utf-8"))
    if obj.get("result") != "success":
        return None
    ts = obj.get("time_last_update_unix")
    if ts is None:
        return None
    update_vn_date = datetime.fromtimestamp(int(ts), tz=UTC).astimezone(_VN_TZ).date()
    if update_vn_date != target_date:
        return None
    raw_vnd = (obj.get("rates") or {}).get("VND")
    if raw_vnd is None:
        return None
    val = Decimal(str(raw_vnd)).quantize(_RATE_QUANT)
    return val if val > 0 else None


def _find_carry_forward(fx_dir: Path, target_date: date) -> Decimal | None:
    if not fx_dir.is_dir():
        return None
    best_date: date | None = None
    best_rate: Decimal | None = None
    for path in sorted(fx_dir.glob("*.csv")):
        try:
            rows = parse_reference("fx_rate", path.read_bytes())
        except (OSError, RejectedFile, ValueError):
            continue
        for row in rows:
            if row.get("base_currency") != "USD" or row.get("quote_currency") != "VND":
                continue
            try:
                r_date = date.fromisoformat(row["rate_date"])
                r_val = Decimal(row["rate"]).quantize(_RATE_QUANT)
            except Exception:  # noqa: BLE001
                continue
            if r_date < target_date and r_val > 0 and (best_date is None or r_date > best_date):
                best_date = r_date
                best_rate = r_val
    return best_rate


def fetch_daily_fx_rate(
    target_date: date,
    fx_landing_dir: Path,
    *,
    timeout: float = 15.0,
    vcb_fetch: Callable[[date], bytes] | None = None,
    er_api_fetch: Callable[[], bytes] | None = None,
) -> FxFetchResult:
    """Resolve `target_date` USD->VND rate: VCB -> open.er-api.com -> carry_forward."""
    vcb = vcb_fetch or (lambda d: _http_get(_VCB_URL.format(day=d.isoformat()), timeout=timeout))
    er_api = er_api_fetch or (lambda: _http_get(_ER_API_URL, timeout=timeout))

    try:
        parsed_vcb = _parse_vcb(vcb(target_date), target_date)
        if parsed_vcb is not None:
            rate, vcb_date, stale = parsed_vcb
            return FxFetchResult(
                rate_date=target_date,
                rate=rate,
                source="vcb_transfer",
                data_origin="real",
                vcb_date=vcb_date,
                stale=stale,
            )
    except Exception:  # noqa: BLE001
        pass

    try:
        parsed_er = _parse_er_api(er_api(), target_date)
        if parsed_er is not None:
            return FxFetchResult(
                rate_date=target_date,
                rate=parsed_er,
                source="open_er_api_fallback",
                data_origin="real_midmarket",
                vcb_date=None,
                stale=False,
            )
    except Exception:  # noqa: BLE001
        pass

    cf_rate = _find_carry_forward(fx_landing_dir, target_date)
    if cf_rate is None:
        raise RuntimeError(
            f"no prior valid fx_rate CSV found in {fx_landing_dir} for cold-start fallback on {target_date}"
        )
    return FxFetchResult(
        rate_date=target_date,
        rate=cf_rate,
        source="carry_forward",
        data_origin="carried_forward",
        vcb_date=None,
        stale=False,
    )


def write_daily_fx_csv(fx_landing_dir: Path, result: FxFetchResult, delivered_at: datetime) -> Path:
    """Atomically write single-day ``fx_rate_<yyyymmdd>.csv`` into ``fx_landing_dir``."""
    fx_landing_dir.mkdir(parents=True, exist_ok=True)
    target = fx_landing_dir / f"fx_rate_{result.rate_date.strftime('%Y%m%d')}.csv"
    buf = io.StringIO()
    writer = csv.writer(buf, lineterminator="\n")
    writer.writerow(
        ("rate_date", "base_currency", "quote_currency", "rate", "source", "data_origin")
    )
    writer.writerow(
        [
            result.rate_date.isoformat(),
            "USD",
            "VND",
            str(result.rate),
            result.source,
            result.data_origin,
        ]
    )
    payload = buf.getvalue().encode("utf-8")

    tmp = target.with_suffix(".tmp")
    with open(tmp, "wb") as f:
        f.write(payload)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, target)
    ts = delivered_at.astimezone(UTC).timestamp()
    os.utime(target, (ts, ts))
    return target
