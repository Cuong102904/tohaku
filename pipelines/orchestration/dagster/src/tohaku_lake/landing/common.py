"""Shared exceptions and text-decoding helpers for landing file parsers."""

from __future__ import annotations


class RejectedFile(Exception):
    """Raised when a landing file fails contract, encoding, structure, or integrity checks."""

    def __init__(self, reason: str, detail: str = "") -> None:
        self.reason = reason
        self.detail = detail
        super().__init__(f"{reason}: {detail}" if detail else reason)


def decode_utf8_text(data: bytes) -> str:
    """Decode UTF-8 bytes and strip a single leading UTF-8 BOM if present."""
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise RejectedFile("bad_encoding", f"invalid UTF-8 at byte {exc.start}") from exc
    if text.startswith("\ufeff"):
        return text[1:]
    return text
