"""Data-quality checks and reconciliation for an ingestion run (Part 2, FN-05/FN-08).

Usage:
    python -m src.ingest.dq                 # checks for the latest COMPLETED run
    python -m src.ingest.dq --run-id 3
    python -m src.ingest.dq --write-report  # also regenerate docs/dq_report.md

Every check is a SQL query returning (expected, actual, passed). Results are
stored in audit.dq_result. If any *mandatory* check fails, the run's
dq_status becomes FAILED and it is not (or no longer) published in
warehouse.v_fact_loan_published.
"""

from __future__ import annotations

import argparse
import datetime as dt
import sys
from dataclasses import dataclass

from src.db.connection import DatabaseConfigError, get_connection
from src.ingest.source import REPO_ROOT

DQ_REPORT = REPO_ROOT / "docs" / "dq_report.md"

# Explicit monetary tolerance for sum reconciliation (absolute, USD).
MONEY_TOLERANCE = "0.01"
# Documented valid origination range for this source (from docs/data_profile.md).
ISSUE_MIN, ISSUE_MAX = "2007-01-01", "2018-12-31"


@dataclass(frozen=True)
class Check:
    check_id: str
    description: str
    mandatory: bool
    sql: str  # must return one row: expected (text), actual (text), passed (bool)


_ACCEPTED_STAGE = """
    FROM staging.loan_raw r
    WHERE r.run_id = %(run)s
      AND NOT EXISTS (SELECT 1 FROM staging.loan_rejected j
                      WHERE j.run_id = r.run_id AND j.source_row_id = r.source_row_id)
"""


def _sum_check(cid: str, col: str, fact_col: str | None = None) -> Check:
    fact_col = fact_col or col
    return Check(
        cid,
        f"Σ {col} of accepted staging rows = Σ fact_loan.{fact_col} (tolerance {MONEY_TOLERANCE})",
        True,
        f"""
        WITH s AS (SELECT coalesce(sum(staging.to_num(r.{col})), 0) v {_ACCEPTED_STAGE}),
             f AS (SELECT coalesce(sum({fact_col}), 0) v FROM warehouse.fact_loan WHERE run_id = %(run)s)
        SELECT s.v::text, f.v::text, abs(s.v - f.v) <= {MONEY_TOLERANCE} FROM s, f
        """,
    )


CHECKS: tuple[Check, ...] = (
    Check(
        "DQ01_FILE_TO_STAGING",
        "Data rows read from the file = rows staged for the run",
        True,
        """
        SELECT r.source_rows::text,
               (SELECT count(*) FROM staging.loan_raw WHERE run_id = r.run_id)::text,
               r.source_rows = (SELECT count(*) FROM staging.loan_raw WHERE run_id = r.run_id)
        FROM audit.ingestion_run r WHERE r.run_id = %(run)s
        """,
    ),
    Check(
        "DQ02_STAGED_EQ_ACCEPTED_PLUS_REJECTED",
        "Staged rows = accepted + rejected (mutually exclusive outcomes)",
        True,
        f"""
        WITH t AS (SELECT count(*) n FROM staging.loan_raw WHERE run_id = %(run)s),
             a AS (SELECT count(*) n {_ACCEPTED_STAGE}),
             j AS (SELECT count(*) n FROM staging.loan_rejected WHERE run_id = %(run)s)
        SELECT t.n::text, (a.n + j.n)::text || ' (' || a.n || ' accepted + ' || j.n || ' rejected)',
               t.n = a.n + j.n
        FROM t, a, j
        """,
    ),
    Check(
        "DQ03_ACCEPTED_EQ_FACT",
        "Accepted rows = fact_loan rows for the run (declared grain, no exclusions)",
        True,
        f"""
        WITH a AS (SELECT count(*) n {_ACCEPTED_STAGE}),
             f AS (SELECT count(*) n FROM warehouse.fact_loan WHERE run_id = %(run)s)
        SELECT a.n::text, f.n::text, a.n = f.n AND f.n > 0 FROM a, f
        """,
    ),
    Check(
        "DQ04_GRAIN_UNIQUE",
        "loan_id unique within the run (one fact row per loan per run)",
        True,
        """
        SELECT count(*)::text || ' rows', count(DISTINCT loan_id)::text || ' distinct loan_id',
               count(*) = count(DISTINCT loan_id)
        FROM warehouse.fact_loan WHERE run_id = %(run)s
        """,
    ),
    Check(
        "DQ05_NO_ORPHAN_KEYS",
        "Every fact dimension key resolves to a dimension row (orphan count)",
        True,
        """
        SELECT '0', count(*)::text, count(*) = 0
        FROM warehouse.fact_loan f
        LEFT JOIN warehouse.dim_date d      ON d.date_key = f.issue_date_key
        LEFT JOIN warehouse.dim_product p   ON p.product_key = f.product_key
        LEFT JOIN warehouse.dim_purpose u   ON u.purpose_key = f.purpose_key
        LEFT JOIN warehouse.dim_loan_status s ON s.status_key = f.status_key
        LEFT JOIN warehouse.dim_loan_profile l ON l.profile_key = f.profile_key
        WHERE f.run_id = %(run)s
          AND (d.date_key IS NULL OR p.product_key IS NULL OR u.purpose_key IS NULL
               OR s.status_key IS NULL OR l.profile_key IS NULL)
        """,
    ),
    Check(
        "DQ06_DIMENSION_JOIN_ROWCOUNT",
        "Fact rows joined to all five dimensions = fact rows (no row multiplication)",
        True,
        """
        WITH f AS (SELECT count(*) n FROM warehouse.fact_loan WHERE run_id = %(run)s),
             j AS (SELECT count(*) n
                   FROM warehouse.fact_loan f
                   JOIN warehouse.dim_date d       ON d.date_key = f.issue_date_key
                   JOIN warehouse.dim_product p    ON p.product_key = f.product_key
                   JOIN warehouse.dim_purpose u    ON u.purpose_key = f.purpose_key
                   JOIN warehouse.dim_loan_status s ON s.status_key = f.status_key
                   JOIN warehouse.dim_loan_profile l ON l.profile_key = f.profile_key
                   WHERE f.run_id = %(run)s)
        SELECT f.n::text, j.n::text, f.n = j.n FROM f, j
        """,
    ),
    Check(
        "DQ07_DIMENSION_KEYS_UNIQUE",
        "Dimension natural keys are unique (duplicates across all five dimensions)",
        True,
        """
        WITH d AS (
            SELECT count(*) - count(DISTINCT calendar_date) n FROM warehouse.dim_date
            UNION ALL SELECT count(*) - count(DISTINCT (term_months, grade, sub_grade)) FROM warehouse.dim_product
            UNION ALL SELECT count(*) - count(DISTINCT purpose) FROM warehouse.dim_purpose
            UNION ALL SELECT count(*) - count(DISTINCT source_status) FROM warehouse.dim_loan_status
            UNION ALL SELECT count(*) - count(DISTINCT (band_version, income_band, dti_band, home_ownership,
                                                       emp_length, verification_status)) FROM warehouse.dim_loan_profile)
        SELECT '0', sum(n)::text, sum(n) = 0 FROM d
        """,
    ),
    _sum_check("DQ08_RECON_LOAN_AMNT", "loan_amnt"),
    _sum_check("DQ09_RECON_FUNDED_AMNT", "funded_amnt"),
    _sum_check("DQ10_RECON_OUT_PRNCP", "out_prncp"),
    Check(
        "DQ11_NONNEGATIVE_AMOUNTS",
        "No negative loan_amnt, funded_amnt, out_prncp, total_rec_prncp, recoveries in facts",
        True,
        """
        SELECT '0', count(*)::text, count(*) = 0 FROM warehouse.fact_loan
        WHERE run_id = %(run)s
          AND (loan_amnt < 0 OR funded_amnt < 0 OR out_prncp < 0 OR total_rec_prncp < 0 OR recoveries < 0)
        """,
    ),
    Check(
        "DQ12_ISSUE_DATE_RANGE",
        f"All origination months within documented range {ISSUE_MIN}..{ISSUE_MAX}",
        True,
        f"""
        SELECT '{ISSUE_MIN}..{ISSUE_MAX}', min(d.calendar_date)::text || '..' || max(d.calendar_date)::text,
               coalesce(min(d.calendar_date) >= DATE '{ISSUE_MIN}' AND max(d.calendar_date) <= DATE '{ISSUE_MAX}', false)
        FROM warehouse.fact_loan f JOIN warehouse.dim_date d ON d.date_key = f.issue_date_key
        WHERE f.run_id = %(run)s
        """,
    ),
    Check(
        "DQ13_STATUS_COVERAGE",
        "Every fact has a non-empty source status; distinct statuses observed",
        True,
        """
        SELECT '0 empty', count(*) FILTER (WHERE btrim(s.source_status) = '')::text || ' empty; '
                   || count(DISTINCT s.source_status)::text || ' distinct statuses',
               count(*) FILTER (WHERE btrim(s.source_status) = '') = 0
        FROM warehouse.fact_loan f JOIN warehouse.dim_loan_status s ON s.status_key = f.status_key
        WHERE f.run_id = %(run)s
        """,
    ),
    Check(
        "DQ14_LINEAGE",
        "Every fact row traces to its staging source row (run_id, source_row_id)",
        True,
        """
        SELECT '0 untraceable', count(*)::text || ' untraceable', count(*) = 0
        FROM warehouse.fact_loan f
        LEFT JOIN staging.loan_raw r ON r.run_id = f.run_id AND r.source_row_id = f.source_row_id
        WHERE f.run_id = %(run)s AND (r.run_id IS NULL OR r.id::bigint <> f.loan_id)
        """,
    ),
    Check(
        "DQ15_MISSING_EXPOSURE",
        "Facts with missing out_prncp (exposure unavailable) — informational",
        False,
        """
        SELECT 'reported', count(*) FILTER (WHERE out_prncp IS NULL)::text, true
        FROM warehouse.fact_loan WHERE run_id = %(run)s
        """,
    ),
    Check(
        "DQ16_OPTIONAL_FIELDS_UNPARSED",
        "Non-empty optional source values that could not be parsed (set NULL) — informational",
        False,
        f"""
        SELECT 'reported',
               'installment ' || count(*) FILTER (WHERE r.installment IS NOT NULL AND staging.to_num(r.installment) IS NULL)
            || '; annual_inc ' || count(*) FILTER (WHERE r.annual_inc IS NOT NULL AND staging.to_num(r.annual_inc) IS NULL)
            || '; dti ' || count(*) FILTER (WHERE r.dti IS NOT NULL AND staging.to_num(r.dti) IS NULL)
            || '; last_pymnt_d ' || count(*) FILTER (WHERE r.last_pymnt_d IS NOT NULL AND staging.to_month(r.last_pymnt_d) IS NULL)
            || '; total_rec_prncp ' || count(*) FILTER (WHERE r.total_rec_prncp IS NOT NULL AND staging.to_num(r.total_rec_prncp) IS NULL)
            || '; recoveries ' || count(*) FILTER (WHERE r.recoveries IS NOT NULL AND staging.to_num(r.recoveries) IS NULL),
               true
        {_ACCEPTED_STAGE}
        """,
    ),
    Check(
        "DQ17_REJECTIONS_BY_RULE",
        "Rejected rows by rule — informational",
        False,
        """
        SELECT 'reported', coalesce(string_agg(rule_id || ': ' || n, '; ' ORDER BY rule_id), 'none'), true
        FROM (SELECT rule_id, count(*) n FROM staging.loan_rejected WHERE run_id = %(run)s GROUP BY rule_id) x
        """,
    ),
)


def run_checks(conn, run_id: int) -> list[dict]:
    """Execute all checks, store results, set dq_status and publication. Returns results."""
    results = []
    with conn.transaction():
        status = conn.execute(
            "SELECT status FROM audit.ingestion_run WHERE run_id = %s", (run_id,)
        ).fetchone()
        if status is None:
            raise ValueError(f"run_id {run_id} does not exist")
        if status[0] != "COMPLETED":
            raise ValueError(f"run_id {run_id} has status {status[0]}; DQ runs only on COMPLETED runs")
        conn.execute("DELETE FROM audit.dq_result WHERE run_id = %s", (run_id,))
        for c in CHECKS:
            expected, actual, passed = conn.execute(c.sql, {"run": run_id}).fetchone()
            # NULL means the check had nothing to evaluate (e.g. no rows): never a pass.
            expected = "(none)" if expected is None else expected
            actual = "(none — no rows)" if actual is None else actual
            passed = bool(passed)
            conn.execute(
                """INSERT INTO audit.dq_result
                   (run_id, check_id, description, mandatory, expected, actual, passed)
                   VALUES (%s, %s, %s, %s, %s, %s, %s)""",
                (run_id, c.check_id, c.description, c.mandatory, expected, actual, passed),
            )
            results.append(
                {"check_id": c.check_id, "description": c.description, "mandatory": c.mandatory,
                 "expected": expected, "actual": actual, "passed": passed}
            )
        ok = all(r["passed"] for r in results if r["mandatory"])
        if ok:
            conn.execute("UPDATE audit.ingestion_run SET dq_status = 'PASSED' WHERE run_id = %s", (run_id,))
        else:
            conn.execute(
                "UPDATE audit.ingestion_run SET dq_status = 'FAILED', is_active = false WHERE run_id = %s",
                (run_id,),
            )
    return results


def publish(conn, run_id: int) -> None:
    """Make run_id the single active batch. Only allowed if DQ PASSED. Older facts are kept, not deleted."""
    with conn.transaction():
        row = conn.execute(
            "SELECT status, dq_status FROM audit.ingestion_run WHERE run_id = %s", (run_id,)
        ).fetchone()
        if row != ("COMPLETED", "PASSED"):
            raise ValueError(f"run {run_id} cannot be published (status/dq = {row})")
        conn.execute("UPDATE audit.ingestion_run SET is_active = false WHERE is_active AND run_id <> %s", (run_id,))
        conn.execute("UPDATE audit.ingestion_run SET is_active = true WHERE run_id = %s", (run_id,))


def latest_completed_run(conn) -> int | None:
    row = conn.execute(
        "SELECT max(run_id) FROM audit.ingestion_run WHERE status = 'COMPLETED'"
    ).fetchone()
    return row[0]


def format_results(results: list[dict]) -> str:
    lines = []
    for r in results:
        flag = "INFO" if not r["mandatory"] else ("PASS" if r["passed"] else "FAIL")
        kind = "mandatory" if r["mandatory"] else "info"
        lines.append(f"[{flag}] {r['check_id']} ({kind}): expected {r['expected']} | actual {r['actual']}")
    return "\n".join(lines)


def write_report(conn, run_id: int, results: list[dict]) -> None:
    run = conn.execute(
        """SELECT run_id, source_file, sha256, byte_size, scope, started_at, finished_at,
                  source_rows, staged_rows, accepted_rows, rejected_rows, status, dq_status, is_active
           FROM audit.ingestion_run WHERE run_id = %s""",
        (run_id,),
    ).fetchone()
    cols = ["run_id", "source_file", "sha256", "byte_size", "scope", "started_at", "finished_at",
            "source_rows", "staged_rows", "accepted_rows", "rejected_rows", "status", "dq_status", "is_active"]
    runs = conn.execute(
        "SELECT run_id, status, dq_status, is_active, duplicate_of, started_at, coalesce(message, '') "
        "FROM audit.ingestion_run ORDER BY run_id"
    ).fetchall()
    L = ["# DQ and reconciliation report", "",
         f"Generated by `python -m src.ingest.dq --write-report` on {dt.date.today().isoformat()} "
         "from `audit.dq_result` (actual results, not expectations).", "",
         "## Run", "", "| Field | Value |", "|---|---|"]
    for c, v in zip(cols, run):
        L.append(f"| {c} | {v} |")
    L += ["", "## Checks", "", "| Check | Mandatory | Expected | Actual | Result |", "|---|---|---|---|---|"]
    for r in results:
        res = "INFO" if not r["mandatory"] else ("PASS" if r["passed"] else "**FAIL**")
        L.append(f"| `{r['check_id']}` — {r['description']} | {'yes' if r['mandatory'] else 'no'} | "
                 f"{r['expected']} | {r['actual']} | {res} |")
    L += ["", "## All ingestion runs (idempotency evidence)", "",
          "| run_id | status | dq_status | active | duplicate_of | started_at | message |",
          "|---|---|---|---|---|---|---|"]
    for r in runs:
        L.append("| " + " | ".join("" if v is None else str(v) for v in r) + " |")
    L.append("")
    DQ_REPORT.write_text("\n".join(L))


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-id", type=int)
    ap.add_argument("--write-report", action="store_true")
    args = ap.parse_args()
    try:
        with get_connection() as conn:
            conn.autocommit = True
            run_id = args.run_id or latest_completed_run(conn)
            if run_id is None:
                print("DQ BLOCKED: no COMPLETED ingestion run exists. Load the real file first.", file=sys.stderr)
                return 1
            results = run_checks(conn, run_id)
            print(f"DQ results for run {run_id}:")
            print(format_results(results))
            ok = all(r["passed"] for r in results if r["mandatory"])
            if args.write_report:
                write_report(conn, run_id, results)
                print(f"Wrote {DQ_REPORT.relative_to(REPO_ROOT)}")
    except (DatabaseConfigError, ValueError) as exc:
        print(f"DQ FAILED TO RUN: {exc}", file=sys.stderr)
        return 1
    print("DQ STATUS: " + ("PASSED" if ok else "FAILED — batch not published"))
    return 0 if ok else 2


if __name__ == "__main__":
    sys.exit(main())
