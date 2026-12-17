"""Write daily fraud report files into ``landing/fraud_reports/`` (docs/05 §7.4, spec Lát A §3.5)."""
from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC
from pathlib import Path

from tohaku_sim.settle.fraud import FraudFile, render_file
from tohaku_sim.writers.landing import write_atomic

FRAUD_DIR = "fraud_reports"


def write_fraud_files(landing_dir: Path, files: Sequence[FraudFile], *, all_deliveries: bool) -> list[Path]:
    """Write each delivery with mtime = delivered_at.

    With ``all_deliveries`` every delivery gets its own ``dNNNN_<kind>/`` folder (as Ibis does), so
    the resend and the original both exist; otherwise the last delivery of a name wins.
    """
    root = landing_dir / FRAUD_DIR
    paths = []
    ordered = sorted(files, key=lambda f: (f.delivered_at, f.file_name))
    for seq, f in enumerate(ordered, start=1):
        target = root / f"d{seq:04d}_{f.kind}" / f.file_name if all_deliveries else root / f.file_name
        write_atomic(target, render_file(f), f.delivered_at.astimezone(UTC))
        paths.append(target)
    return paths
