"""Profile the real source file before loading (guide Part 2, task 1).

Usage:
    python -m src.ingest.profile [--file PATH]

Streams the CSV once (no full in-memory load) and writes:
  * docs/data_profile.md     — column-level profile, aggregate values only
  * docs/source_manifest.json — checksum, size, licence, row counts, schema

No borrower-level values are written: free-text and identifying columns are
reported only as fill-rate, never as values.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import re
import time
from collections import Counter
from decimal import Decimal, InvalidOperation
from pathlib import Path

from src.ingest.source import (
    DEFAULT_FILE,
    EXCLUDED_SENSITIVE,
    REPO_ROOT,
    SCOPE,
    SOURCE_LICENCE,
    SOURCE_NAME,
    SOURCE_URL,
    STAGED_COLUMNS,
    UPSTREAM,
    open_reader,
    require_file,
    sha256_of,
)

PROFILE_MD = REPO_ROOT / "docs" / "data_profile.md"
MANIFEST_JSON = REPO_ROOT / "docs" / "source_manifest.json"

CATEGORICAL = (
    "term",
    "grade",
    "emp_length",
    "home_ownership",
    "verification_status",
    "loan_status",
    "purpose",
    "policy_code",
)
NUMERIC = (
    "loan_amnt",
    "funded_amnt",
    "int_rate",
    "installment",
    "annual_inc",
    "dti",
    "out_prncp",
    "total_rec_prncp",
    "recoveries",
)
MONTH_COLS = ("issue_d", "last_pymnt_d")
MONTH_RE = re.compile(r"^[A-Z][a-z]{2}-\d{4}$")
ID_RE = re.compile(r"^\d+$")


def _month(value: str) -> dt.date | None:
    if not MONTH_RE.match(value):
        return None
    try:
        return dt.datetime.strptime(value, "%b-%Y").date()
    except ValueError:
        return None


class NumStat:
    def __init__(self) -> None:
        self.n = 0
        self.bad = 0
        self.neg = 0
        self.zero = 0
        self.total = Decimal(0)
        self.min: Decimal | None = None
        self.max: Decimal | None = None

    def add(self, raw: str) -> None:
        try:
            v = Decimal(raw)
        except InvalidOperation:
            self.bad += 1
            return
        if not v.is_finite():
            self.bad += 1
            return
        self.n += 1
        self.total += v
        if v < 0:
            self.neg += 1
        if v == 0:
            self.zero += 1
        self.min = v if self.min is None or v < self.min else self.min
        self.max = v if self.max is None or v > self.max else self.max


def profile(path: Path) -> dict:
    started = time.monotonic()
    header, rows = open_reader(path)
    ncols = len(header)
    idx = {c: i for i, c in enumerate(header)}
    missing_cols = [c for c in STAGED_COLUMNS if c not in idx]
    if missing_cols:
        raise SystemExit(f"Required columns missing from file: {missing_cols}")

    filled = [0] * ncols
    width_mismatch = 0
    total = 0
    cats = {c: Counter() for c in CATEGORICAL}
    nums = {c: NumStat() for c in NUMERIC}
    months = {c: Counter() for c in MONTH_COLS}
    month_bad = Counter()
    ids_seen: set[int] = set()
    dup_ids = 0
    nonnumeric_id_rows = 0
    nonnumeric_id_examples: Counter = Counter()
    status_out_prncp = Counter()
    status_out_prncp_pos = Counter()

    for row in rows:
        total += 1
        if len(row) != ncols:
            width_mismatch += 1
            row = (row + [""] * ncols)[:ncols]
        for i, v in enumerate(row):
            if v != "":
                filled[i] += 1
        rid = row[idx["id"]]
        if ID_RE.match(rid):
            n = int(rid)
            if n in ids_seen:
                dup_ids += 1
            else:
                ids_seen.add(n)
        else:
            nonnumeric_id_rows += 1
            # Only the leading words are kept (footer/summary lines), never borrower data.
            nonnumeric_id_examples[re.sub(r"[\d,.]+", "<n>", rid)[:60]] += 1
            continue
        for c in CATEGORICAL:
            cats[c][row[idx[c]]] += 1
        for c in NUMERIC:
            v = row[idx[c]]
            if v != "":
                nums[c].add(v)
        for c in MONTH_COLS:
            v = row[idx[c]]
            if v == "":
                continue
            m = _month(v)
            if m is None:
                month_bad[c] += 1
            else:
                months[c][m] += 1
        st = row[idx["loan_status"]]
        op = row[idx["out_prncp"]]
        if op not in ("",):
            try:
                d = Decimal(op)
                status_out_prncp[st] += d
                if d > 0:
                    status_out_prncp_pos[st] += 1
            except InvalidOperation:
                pass

    elapsed = time.monotonic() - started
    return {
        "header": header,
        "total_rows": total,
        "width_mismatch": width_mismatch,
        "filled": dict(zip(header, filled)),
        "cats": cats,
        "nums": nums,
        "months": months,
        "month_bad": month_bad,
        "distinct_ids": len(ids_seen),
        "dup_ids": dup_ids,
        "nonnumeric_id_rows": nonnumeric_id_rows,
        "nonnumeric_id_examples": nonnumeric_id_examples,
        "status_out_prncp": status_out_prncp,
        "status_out_prncp_pos": status_out_prncp_pos,
        "elapsed_s": elapsed,
    }


def _pct(a: int, b: int) -> str:
    return f"{(100.0 * a / b):.2f}%" if b else "n/a"


def render(path: Path, sha: str, size: int, p: dict, downloaded: str) -> str:
    total = p["total_rows"]
    loanish = total - p["nonnumeric_id_rows"]
    L: list[str] = []
    a = L.append
    a("# Data profile — Lending Club accepted loans")
    a("")
    a(f"Generated by `python -m src.ingest.profile` on {dt.date.today().isoformat()} from the actual file. "
      "Aggregates only — no borrower-level values are shown. Free-text and identifying columns are "
      "reported as fill-rate only and are **not loaded**.")
    a("")
    a("## File")
    a("")
    a("| Item | Value |")
    a("|---|---|")
    a(f"| File | `data/raw/{path.name}` (git-ignored) |")
    a(f"| Source | {SOURCE_URL} |")
    a(f"| Upstream | {UPSTREAM} |")
    a(f"| Licence | {SOURCE_LICENCE} |")
    a(f"| Downloaded (UTC) | {downloaded} |")
    a(f"| SHA-256 | `{sha}` |")
    a(f"| Size | {size:,} bytes |")
    a(f"| Columns | {len(p['header'])} |")
    a(f"| Data rows (excluding header) | {total:,} |")
    a(f"| Rows with wrong column count | {p['width_mismatch']:,} |")
    a(f"| Rows whose `id` is not an integer | {p['nonnumeric_id_rows']:,} |")
    a(f"| Distinct integer `id` values | {p['distinct_ids']:,} |")
    a(f"| Duplicate integer `id` rows | {p['dup_ids']:,} |")
    a(f"| Profiling time | {p['elapsed_s']:.0f} s (single streaming pass) |")
    a("")
    if p["nonnumeric_id_examples"]:
        a("Non-integer `id` rows (digits masked as `<n>`):")
        a("")
        a("| Pattern | Rows |")
        a("|---|---|")
        for k, v in p["nonnumeric_id_examples"].most_common():
            a(f"| `{k}` | {v:,} |")
        a("")
        a("These are summary/footer lines, not loans; the loader rejects them with rule `R01_ID_INVALID`.")
        a("")
    a("## Grain")
    a("")
    a(f"One row per loan: {p['distinct_ids']:,} distinct integer ids across {loanish:,} loan-like rows "
      f"({p['dup_ids']:,} duplicates). `member_id` fill-rate is {p['filled'].get('member_id', 0):,} rows, "
      "so **no stable borrower identifier exists** → loan-profile dimension, no borrower counts (D-007). "
      "The file is a single extract, not a monthly snapshot series; no as-of date is published with it. "
      "The latest observed `last_pymnt_d` is the best available evidence of the extract date (below).")
    a("")
    a("## Date ranges")
    a("")
    a("| Column | Valid months | Unparseable | Min | Max |")
    a("|---|---|---|---|---|")
    for c in MONTH_COLS:
        m = p["months"][c]
        a(f"| `{c}` | {sum(m.values()):,} | {p['month_bad'][c]:,} | "
          f"{min(m).strftime('%b-%Y') if m else '—'} | {max(m).strftime('%b-%Y') if m else '—'} |")
    a("")
    by_year = Counter()
    for m, n in p["months"]["issue_d"].items():
        by_year[m.year] += n
    a("Loans by issue year: " + ", ".join(f"{y}: {n:,}" for y, n in sorted(by_year.items())))
    a("")
    a("## Numeric columns (loaded)")
    a("")
    a("| Column | Non-empty parsed | Unparseable | Negative | Zero | Min | Max | Sum |")
    a("|---|---|---|---|---|---|---|---|")
    for c, s in p["nums"].items():
        a(f"| `{c}` | {s.n:,} | {s.bad:,} | {s.neg:,} | {s.zero:,} | {s.min} | {s.max} | {s.total:,.2f} |")
    a("")
    a("No currency column exists; amounts are assumed USD per Lending Club's US-only lending (assumption, not a field).")
    a("")
    a("## Categorical columns (loaded) — all observed values")
    a("")
    for c in CATEGORICAL:
        a(f"### `{c}`")
        a("")
        a("| Value | Rows | Share |")
        a("|---|---|---|")
        for v, n in p["cats"][c].most_common():
            shown = v if v != "" else "(empty)"
            a(f"| `{shown}` | {n:,} | {_pct(n, loanish)} |")
        a("")
    a("## Outstanding principal (`out_prncp`) by source status")
    a("")
    a("| loan_status | Rows | Rows with out_prncp > 0 | Σ out_prncp |")
    a("|---|---|---|---|")
    for st, n in p["cats"]["loan_status"].most_common():
        a(f"| `{st or '(empty)'}` | {n:,} | {p['status_out_prncp_pos'][st]:,} | {p['status_out_prncp'][st]:,.2f} |")
    a("")
    a("No days-past-due field exists. Delinquency is only available as the source status bands; DPD is never derived.")
    a("")
    a("## Fill-rate of every column")
    a("")
    a("`Loaded` = carried to staging. `Excluded (PII/free text)` = present but deliberately not loaded.")
    a("")
    a("| # | Column | Non-empty rows | Fill | Treatment |")
    a("|---|---|---|---|---|")
    for i, c in enumerate(p["header"], 1):
        n = p["filled"][c]
        treat = ("Loaded" if c in STAGED_COLUMNS
                 else "Excluded (PII/free text)" if c in EXCLUDED_SENSITIVE else "Not loaded (out of scope)")
        a(f"| {i} | `{c}` | {n:,} | {_pct(n, total)} | {treat} |")
    a("")
    a("## Resource estimate")
    a("")
    a(f"Raw file {size / 1e9:.2f} GB on disk (git-ignored). Staging keeps {len(STAGED_COLUMNS)} of "
      f"{len(p['header'])} columns as text; actual database sizes are recorded in `docs/build_status.md` after the load.")
    a("")
    return "\n".join(L)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--file", type=Path, default=DEFAULT_FILE)
    args = ap.parse_args()
    path = require_file(args.file)
    started_file = path.parent / ".download_started"
    downloaded = started_file.read_text().strip() if started_file.exists() else "unknown"
    size = path.stat().st_size
    sha = sha256_of(path)
    p = profile(path)
    PROFILE_MD.write_text(render(path, sha, size, p, downloaded))
    issue = p["months"]["issue_d"]
    manifest = {
        "source_name": SOURCE_NAME,
        "source_url": SOURCE_URL,
        "upstream": UPSTREAM,
        "licence": SOURCE_LICENCE,
        "file_name": path.name,
        "local_path": f"data/raw/{path.name}",
        "download_utc": downloaded,
        "sha256": sha,
        "byte_size": size,
        "columns": len(p["header"]),
        "data_rows": p["total_rows"],
        "loan_rows_integer_id": p["total_rows"] - p["nonnumeric_id_rows"],
        "non_loan_rows": p["nonnumeric_id_rows"],
        "distinct_loan_ids": p["distinct_ids"],
        "issue_d_min": min(issue).isoformat() if issue else None,
        "issue_d_max": max(issue).isoformat() if issue else None,
        "last_pymnt_d_max": max(p["months"]["last_pymnt_d"]).isoformat() if p["months"]["last_pymnt_d"] else None,
        "as_of_date": "unknown (not published with the file; last_pymnt_d_max is the best evidence)",
        "scope": SCOPE,
        "filters": "none",
        "staged_columns": list(STAGED_COLUMNS),
        "excluded_sensitive_columns": list(EXCLUDED_SENSITIVE),
        "schema": p["header"],
    }
    MANIFEST_JSON.write_text(json.dumps(manifest, indent=2) + "\n")
    print(f"Profiled {p['total_rows']:,} rows in {p['elapsed_s']:.0f}s; sha256={sha}")
    print(f"Wrote {PROFILE_MD.relative_to(REPO_ROOT)} and {MANIFEST_JSON.relative_to(REPO_ROOT)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
