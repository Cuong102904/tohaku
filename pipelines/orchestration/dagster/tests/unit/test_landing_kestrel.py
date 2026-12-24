"""Kestrel SDR parser: name, header, truncation/balance rule, bad rows, streaming memory bound."""

from __future__ import annotations

import csv
import subprocess
import sys
import textwrap
from pathlib import Path

import pytest

from tohaku_lake.landing.common import RejectedFile
from tohaku_lake.landing.kestrel import HEADER, PAYOUT, parse_kestrel

NAME = "settlement_detail_report_2026-04-01.csv"
_I = {n: i for i, n in enumerate(HEADER)}


def _line(typ: str, *, debit: str = "", credit: str = "", **over: str) -> list[str]:
    row = [""] * len(HEADER)
    row[_I["Merchant Account"]] = "m1"
    row[_I["Psp Reference"]] = "psp1"
    row[_I["Type"]] = typ
    row[_I["Net Currency"]] = "VND"
    row[_I["Net Debit (NC)"]] = debit
    row[_I["Net Credit (NC)"]] = credit
    row[_I["Batch Number"]] = "7"
    for k, v in over.items():
        row[_I[k.replace("_", " ")]] = v
    return row


def _write(tmp_path: Path, rows: list[list[str]], name: str = NAME, header=HEADER) -> Path:
    path = tmp_path / name
    with path.open("w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh, lineterminator="\n")
        w.writerow(header)
        w.writerows(rows)
    return path


def _balanced() -> list[list[str]]:
    return [
        _line("Settled", credit="1000"),
        _line("Refunded", debit="300"),
        _line(PAYOUT, debit="700"),
    ]


def test_balanced_file_loads(tmp_path: Path) -> None:
    parsed = parse_kestrel(NAME, _write(tmp_path, _balanced()))
    assert (parsed.row_count, parsed.bad_row_count) == (3, 0)
    assert [x.line_no for x in parsed.lines()] == [2, 3, 4]


def test_missing_payout_is_truncated(tmp_path: Path) -> None:
    path = _write(tmp_path, _balanced()[:2])
    with pytest.raises(RejectedFile) as exc:
        parse_kestrel(NAME, path)
    assert exc.value.reason == "truncated"


def test_unbalanced_payout_is_truncated(tmp_path: Path) -> None:
    rows = _balanced()
    rows[-1] = _line(PAYOUT, debit="699")
    with pytest.raises(RejectedFile) as exc:
        parse_kestrel(NAME, _write(tmp_path, rows))
    assert exc.value.reason == "truncated"


def test_payout_not_last_is_truncated(tmp_path: Path) -> None:
    rows = [_balanced()[2], *_balanced()[:2]]
    with pytest.raises(RejectedFile) as exc:
        parse_kestrel(NAME, _write(tmp_path, rows))
    assert exc.value.reason == "truncated"


def test_negative_payout_total_balances(tmp_path: Path) -> None:
    rows = [_line("Chargeback", debit="500"), _line(PAYOUT, debit="-500")]
    assert parse_kestrel(NAME, _write(tmp_path, rows)).bad_row_count == 0


def test_part_file_skips_payout_check(tmp_path: Path) -> None:
    name = "settlement_detail_report_2026-04-01_part1.csv"
    parsed = parse_kestrel(name, _write(tmp_path, _balanced()[:2], name))
    assert parsed.row_count == 2


def test_header_mismatch(tmp_path: Path) -> None:
    path = _write(tmp_path, _balanced(), header=HEADER[:-1])
    with pytest.raises(RejectedFile) as exc:
        parse_kestrel(NAME, path)
    assert exc.value.reason == "schema_mismatch"


@pytest.mark.parametrize(
    "name",
    ["settlement_detail_report_2026-13-01.csv", "settlement_2026-04-01.csv", NAME + ".tmp"],
)
def test_bad_name(tmp_path: Path, name: str) -> None:
    with pytest.raises(RejectedFile) as exc:
        parse_kestrel(name, _write(tmp_path, _balanced(), "x.csv"))
    assert exc.value.reason == "bad_name"


def test_bad_rows_kept_verbatim_and_counted(tmp_path: Path) -> None:
    both_fees = _line("Settled", credit="100")
    both_fees[_I["Commission (NC)"]], both_fees[_I["Markup (NC)"]] = "1", "2"
    rows = [
        _line("Settled", credit="100"),
        both_fees,
        ["only", "three", "fields"],
        _line("Settled", credit="12x"),  # unreadable amount
        _line(PAYOUT, debit="100"),
    ]
    # The payout covers well-formed lines only (the simulator writer leaves bad lines out of it).
    parsed = parse_kestrel(NAME, _write(tmp_path, rows))
    lines = list(parsed.lines())
    assert parsed.bad_row_count == 3 and parsed.row_count == len(lines) == 5
    assert lines[2].raw_line == "only,three,fields" and lines[2].fields == (
        "only",
        "three",
        "fields",
    )


def test_invalid_utf8(tmp_path: Path) -> None:
    path = tmp_path / NAME
    path.write_bytes(",".join(HEADER).encode() + b"\n\xff\xfe\n")
    with pytest.raises(RejectedFile) as exc:
        parse_kestrel(NAME, path)
    assert exc.value.reason == "bad_encoding"


# Measured on the 2M-row run (see the spec's "Findings khi xây"); the limit leaves headroom.
RSS_LIMIT_MB = 400
ROWS = 2_000_000


def test_two_million_rows_ingest_under_rss_limit(tmp_path: Path) -> None:
    from tohaku_lake.landing import kestrel

    path = tmp_path / NAME
    base = _line("Settled", credit="1000")
    with path.open("w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh, lineterminator="\n")
        w.writerow(HEADER)
        for i in range(ROWS - 1):
            base[kestrel._IDX["Psp Reference"]] = f"psp{i}"
            w.writerow(base)
        w.writerow(_line(PAYOUT, debit=str(1000 * (ROWS - 1))))
    script = textwrap.dedent(
        """
        import resource, sys
        from datetime import UTC, datetime
        from pathlib import Path
        from tohaku_lake.landing import ingest, store

        written = []
        store.append_rows = lambda c, ns, t, rows: written.append(len(rows))
        store.read_landing_files = lambda c, ns: []
        path = Path(sys.argv[1])
        res = ingest.ingest_file(None, "raw", path.parent.parent, path, datetime.now(UTC), seen_rows=[])
        def _peak_rss_kb() -> int:
            status_path = Path("/proc/self/status")
            if status_path.exists():
                for line in status_path.read_text().splitlines():
                    if line.startswith("VmHWM:"):
                        return int(line.split()[1])
            return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss

        print(res.status, res.rows, max(written), _peak_rss_kb())
        """
    )
    # The landing root needs a first-level folder named kestrel/.
    (tmp_path / "kestrel").mkdir()
    moved = tmp_path / "kestrel" / NAME
    path.rename(moved)
    out = subprocess.run(
        [sys.executable, "-c", script, str(moved)],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.split()
    status, rows, biggest, rss_kb = out[0], int(out[1]), int(out[2]), int(out[3])
    print(f"kestrel 2M-row ingest peak RSS: {rss_kb / 1024:.0f} MB")
    assert (status, rows) == ("loaded", ROWS)
    assert biggest <= 50_000
    assert rss_kb / 1024 < RSS_LIMIT_MB
