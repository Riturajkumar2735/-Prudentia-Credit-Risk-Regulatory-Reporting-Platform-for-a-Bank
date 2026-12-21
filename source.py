"""Source file definition for the Lending Club accepted-loans file (Part 2).

Single place that declares which file is expected, where it came from and
which source columns are carried into staging. Columns not listed here
(e.g. member_id, url, desc, emp_title, title, zip_code, addr_state, the
hardship/settlement and secondary-applicant blocks) are deliberately never
loaded, to minimise personal / quasi-identifying and free-text data.
"""

from __future__ import annotations

import csv
import hashlib
import sys
from pathlib import Path
from typing import Iterator

REPO_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_FILE = REPO_ROOT / "data" / "raw" / "accepted_2007_to_2018Q4.csv"

SOURCE_NAME = "Lending Club accepted loans 2007–2018Q4"
SOURCE_URL = (
    "https://huggingface.co/datasets/codesignal/lending-club-loan-accepted"
    "/resolve/main/accepted_2007_to_2018Q4.csv"
)
SOURCE_LICENCE = "CC0-1.0 (as declared on the Hugging Face dataset card)"
UPSTREAM = "Kaggle wordsforthewise/lending-club (accepted_2007_to_2018Q4), originally Lending Club"

# Scope of every load: the whole file, no filters, no sampling (owner decision D-010).
SCOPE = "full-file:no-filter"

# Source columns carried into staging.loan_raw (verbatim text). Order matters:
# it is the COPY column order.
STAGED_COLUMNS: tuple[str, ...] = (
    "id",
    "loan_amnt",
    "funded_amnt",
    "term",
    "int_rate",
    "installment",
    "grade",
    "sub_grade",
    "emp_length",
    "home_ownership",
    "annual_inc",
    "verification_status",
    "issue_d",
    "loan_status",
    "purpose",
    "dti",
    "out_prncp",
    "total_rec_prncp",
    "recoveries",
    "last_pymnt_d",
    "policy_code",
)

# Present in the file but intentionally excluded from the warehouse.
EXCLUDED_SENSITIVE = (
    "member_id",
    "url",
    "desc",
    "emp_title",
    "title",
    "zip_code",
    "addr_state",
)


def sha256_of(path: Path, chunk: int = 8 * 1024 * 1024) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        while block := fh.read(chunk):
            h.update(block)
    return h.hexdigest()


def open_reader(path: Path) -> tuple[list[str], Iterator[list[str]]]:
    """Return (header, row iterator). Large free-text cells exist in the file."""
    csv.field_size_limit(sys.maxsize)
    fh = path.open("r", encoding="utf-8", newline="")
    reader = csv.reader(fh)
    header = next(reader)

    def rows() -> Iterator[list[str]]:
        try:
            yield from reader
        finally:
            fh.close()

    return header, rows()


def require_file(path: Path) -> Path:
    if not path.is_file():
        raise FileNotFoundError(
            f"Source file not found: {path}. Download the approved real file into "
            "data/raw/ (see docs/data_sources.md). No fallback data is used."
        )
    return path
