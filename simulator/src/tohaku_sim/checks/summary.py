"""One-page markdown summary of a generated dataset (spec §6.4). Written by `tohaku-sim check`."""
from __future__ import annotations

import csv
import json
from pathlib import Path

import psycopg

from tohaku_sim.behavior.paths import PATHS
from tohaku_sim.checks.report import CheckResult
from tohaku_sim.trace import read_run_info


def _cell(value: object) -> str:
    return f"{value:.4f}" if isinstance(value, float) else str(value)


def md_table(header: list[str], rows: list[list[object]]) -> str:
    lines = ["| " + " | ".join(header) + " |", "|" + "---|" * len(header)]
    lines += ["| " + " | ".join(_cell(v) for v in row) + " |" for row in rows]
    return "\n".join(lines)


def _with_share(rows: list[tuple]) -> list[list[object]]:
    total = sum(r[-1] for r in rows) or 1
    return [[*r, r[-1] / total] for r in rows]


def build_summary(conn: psycopg.Connection, answers_dir: Path, results: list[CheckResult]) -> str:
    info = read_run_info(answers_dir)
    stats = json.loads((answers_dir / "expected_stats.json").read_text(encoding="utf-8"))
    with open(answers_dir / "demo_orders.csv", encoding="utf-8") as f:
        demo = list(csv.DictReader(f))

    by_month = conn.execute(
        "SELECT to_char(created_at + interval '7 hours', 'YYYY-MM'), count(*) FROM payment_intent GROUP BY 1 ORDER BY 1"
    ).fetchall()
    by_merchant = conn.execute(
        "SELECT merchant_id, count(*) FROM payment_intent GROUP BY 1 ORDER BY 2 DESC"
    ).fetchall()
    first_attempts = conn.execute(
        "SELECT connector, card_network, count(*) FROM payment_attempt "
        "WHERE attempt_id = payment_id || '_1' GROUP BY 1, 2 ORDER BY 1, 2"
    ).fetchall()
    final_status = conn.execute(
        "SELECT status::text, count(*) FROM payment_intent GROUP BY 1 ORDER BY 2 DESC"
    ).fetchall()
    paths = stats.get("paths", {})

    sections = [
        "# Tóm tắt dữ liệu sinh ra",
        "## Lần chạy",
        md_table(list(info), [list(info.values())]),
        "## Tự kiểm tra",
        "Các kiểm tra `orders` và `approve_rate:*` so dữ liệu với kỳ vọng do chính generator tính "
        "(tổng tỷ lệ theo giờ, xác suất duyệt trung bình), nên chỉ bắt lỗi lấy mẫu, không bắt được "
        "luật `05` bị cài sai.",
        md_table(["kết quả", "kiểm tra", "kỳ vọng", "thực tế", "sai số cho phép"],
                 [["PASS" if r.passed else "FAIL", r.name, r.expected, r.actual, r.tolerance] for r in results]),
        "## Số đơn theo tháng",
        md_table(["tháng (giờ VN)", "số đơn", "tỷ trọng"], _with_share(by_month)),
        "## Theo merchant",
        md_table(["merchant", "số đơn", "tỷ trọng"], _with_share(by_merchant)),
        "## Lần thử đầu theo connector và network",
        md_table(["connector", "network", "số attempt", "tỷ trọng"], _with_share(first_attempts)),
        "## Trạng thái cuối của đơn",
        md_table(["`payment_intent.status`", "số đơn", "tỷ trọng"], _with_share(final_status)),
        "## Nhánh vòng đời",
        "Tính từ sổ sự kiện của generator, kể cả sự kiện rơi sau cửa sổ chạy.",
        md_table(["nhánh", "số đơn", "tỷ trọng"], _with_share([(p, paths.get(p, 0)) for p in PATHS])),
        "## Đơn mẫu",
        "Xem chi tiết một đơn: `uv run --project simulator tohaku-sim trace demo:<nhánh>`.",
        md_table(["nhánh", "payment_id", "tạo lúc (giờ VN)", "merchant"],
                 [[d["path"], d["payment_id"], d["created_at_vn"], d["merchant_id"]] for d in demo]),
    ]
    return "\n\n".join(sections) + "\n"
