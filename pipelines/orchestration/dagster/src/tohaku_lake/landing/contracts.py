"""Per-source landing contract ledger (spec 2026-12-10 Lát B section 8).

One row per landing source: file name regex, delivery cadence and freshness SLA. The raw table
names of the Kestrel, Heron and bank statement sources are fixed here as constants; the parsers
and stores that create those tables live in the ingest modules. Changing a contract is one PR
that changes this ledger, the parser, staging and tests together.
"""

import re
from dataclasses import dataclass
from typing import Literal

Cadence = Literal["business_day", "calendar_day"]

KESTREL_RAW_TABLE = "kestrel_sdr_line"
HERON_RAW_TABLE = "heron_itemized_line"
BANK_STATEMENT_RAW_TABLE = "bank_statement_line"


@dataclass(frozen=True)
class SourceContract:
    source: str
    name_regex: re.Pattern[str]
    cadence: Cadence
    sla_days: int  # a file older than this many cadence days is past SLA
    # Row filter on raw.landing_file; None means "any". At least one is set.
    connector: str | None = None
    kind: str | None = None
    raw_table: str | None = None  # None: the source is spread over several tables (reference)

    def matches(self, connector: str | None, kind: str | None) -> bool:
        return (self.connector is None or self.connector == connector) and (
            self.kind is None or self.kind == kind
        )

    def landing_predicate(self) -> str:
        """SQL predicate on ``raw.landing_file`` selecting this source's files."""
        parts = []
        if self.connector is not None:
            parts.append(f"connector = '{self.connector}'")
        if self.kind is not None:
            parts.append(f"kind = '{self.kind}'")
        return " AND ".join(parts)


_DATE = r"\d{4}-\d{2}-\d{2}"

# Settlement files arrive each business day; 2 business days late is past SLA (docs/05 §7).
# Fraud reports come once per calendar day (docs/05 §7.4): 2 calendar days. Reference files have
# no fixed cadence (they change when the business changes): 35 calendar days.
CONTRACTS: tuple[SourceContract, ...] = (
    SourceContract(
        "ibis",
        re.compile(r"^STL-(\d{8})\.(\d{2})\.002\.CSV\Z"),
        "business_day",
        2,
        connector="ibis",
        raw_table="ibis_stl_line",
    ),
    SourceContract(
        "kestrel",
        re.compile(rf"^settlement_detail_report_{_DATE}(?:_part\d+)?\.csv\Z"),
        "business_day",
        2,
        connector="kestrel",
        raw_table=KESTREL_RAW_TABLE,
    ),
    SourceContract(
        "heron",
        re.compile(r"^.+\.csv\Z"),  # shortcut: permissive, the parser owns the exact name
        "business_day",
        2,
        connector="heron",
        raw_table=HERON_RAW_TABLE,
    ),
    SourceContract(
        "bank_statement",
        re.compile(rf"^bank_statement_{_DATE}\.csv\Z"),
        "business_day",
        2,
        kind="bank_statement",
        raw_table=BANK_STATEMENT_RAW_TABLE,
    ),
    SourceContract(
        "fraud_reports",
        re.compile(rf"^fraud_report_{_DATE}\.csv\Z"),
        "calendar_day",
        2,
        kind="fraud_report",
        raw_table="fraud_report_line",
    ),
    SourceContract("reference", re.compile(r"^.+\.csv\Z"), "calendar_day", 35, kind="reference"),
)
CONTRACT_BY_SOURCE = {c.source: c for c in CONTRACTS}


def source_of(connector: str | None, kind: str | None) -> str | None:
    """Contract source a ``raw.landing_file`` row belongs to, or None (unknown folder)."""
    return next((c.source for c in CONTRACTS if c.matches(connector, kind)), None)
