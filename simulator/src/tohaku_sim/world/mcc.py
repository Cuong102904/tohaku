"""ISO 18245 MCC loader (greggles/mcc-codes) and analytical group mapping."""
from __future__ import annotations

import csv
import io
import urllib.request
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

MCC_CODES_URL = "https://raw.githubusercontent.com/greggles/mcc-codes/main/mcc_codes.csv"

MCC_GROUP_MAP: dict[str, str] = {
    "4121": "travel",
    "4511": "travel",
    "4722": "travel",
    "4900": "utilities",
    "5399": "retail",
    "5411": "retail",
    "5651": "retail",
    "5691": "retail",
    "5732": "retail",
    "5812": "food_beverage",
    "5814": "food_beverage",
    "5816": "digital_services",
    "5942": "retail",
    "7011": "travel",
    "8299": "education",
}


@dataclass(frozen=True)
class MccRow:
    """Single ISO 18245 Merchant Category Code record."""

    mcc: str
    description: str
    mcc_group: str
    data_origin: str = "real"


def _default_fetch(url: str) -> bytes:
    req = urllib.request.Request(url, headers={"User-Agent": "tohaku-sim/1.0"})
    with urllib.request.urlopen(req, timeout=30) as resp:
        return resp.read()


def parse_mcc_codes_csv(data: bytes) -> list[MccRow]:
    """Parse ``greggles/mcc-codes`` CSV bytes, preserving 4-digit leading zeros."""
    text = data.decode("utf-8-sig")
    reader = csv.DictReader(io.StringIO(text, newline=""))
    rows: list[MccRow] = []
    seen: set[str] = set()
    for raw in reader:
        code = (raw.get("mcc") or "").strip()
        if not code:
            continue
        if code.isdigit() and len(code) < 4:
            code = code.zfill(4)
        if len(code) != 4 or not code.isdigit() or code in seen:
            continue
        seen.add(code)
        description = (
            (raw.get("edited_description") or "").strip()
            or (raw.get("usda_description") or "").strip()
            or (raw.get("irs_description") or "").strip()
            or f"MCC {code}"
        )
        rows.append(
            MccRow(
                mcc=code,
                description=description,
                mcc_group=MCC_GROUP_MAP.get(code, "other"),
                data_origin="real",
            )
        )
    return rows


def load_or_fetch_mcc(
    cache_dir: Path,
    fetcher: Callable[[str], bytes] | None = None,
) -> list[MccRow]:
    """Load cached ``mcc_codes.csv`` or fetch it once from ``greggles/mcc-codes``."""
    cache_dir.mkdir(parents=True, exist_ok=True)
    cache_file = cache_dir / "mcc_codes.csv"
    if not cache_file.is_file():
        fetch = fetcher or _default_fetch
        data = fetch(MCC_CODES_URL)
        cache_file.write_bytes(data)
    return parse_mcc_codes_csv(cache_file.read_bytes())
