"""Chunked, idempotent load of the real Lending Club file (Part 2, FN-04..FN-08).

Usage:
    python -m src.ingest.load [--file PATH] [--chunk-size 100000]

Flow (each arrow is a separate committed step, so a failure is recoverable):
  1. SHA-256 of the file. If the same checksum + scope already COMPLETED,
     record a SKIPPED_DUPLICATE run and stop — no new facts (idempotency).
  2. audit.ingestion_run row (RUNNING).
  3. Stream the CSV, COPY the declared columns verbatim into staging.loan_raw
     in chunks, one transaction per chunk.
  4. One transaction: row-level + duplicate-id rejections -> staging.loan_rejected,
     dimension upserts, fact_loan insert, run counts, status COMPLETED.
  5. DQ checks (src.ingest.dq). Only if every mandatory check passes is the
     run published (made the single active batch).

On any error the run is marked FAILED and the rows it wrote are removed;
earlier runs and their facts are never touched.
"""

from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path

from src.db.connection import DatabaseConfigError, get_connection
from src.ingest import dq
from src.ingest.source import DEFAULT_FILE, SCOPE, STAGED_COLUMNS, open_reader, require_file, sha256_of

DEFAULT_CHUNK = 100_000

_TRANSFORM: tuple[str, ...] = (
    # Row-level rejections: first failing rule wins.
    """
    INSERT INTO staging.loan_rejected (run_id, source_row_id, rule_id, reason)
    SELECT run_id, source_row_id, split_part(rr, '|', 1), split_part(rr, '|', 2)
    FROM (SELECT run_id, source_row_id,
                 staging.row_reject_rule(id, issue_d, loan_amnt, funded_amnt, loan_status,
                                         term, grade, sub_grade, int_rate, out_prncp) AS rr
          FROM staging.loan_raw WHERE run_id = %(run)s) s
    WHERE rr IS NOT NULL
    """,
    # Set-level rule: duplicate ids among otherwise valid rows; first occurrence kept.
    """
    INSERT INTO staging.loan_rejected (run_id, source_row_id, rule_id, reason)
    SELECT run_id, source_row_id, 'R02_DUPLICATE_ID',
           'id already present at source row ' || first_row
    FROM (SELECT r.run_id, r.source_row_id,
                 row_number() OVER (PARTITION BY r.id::bigint ORDER BY r.source_row_id) AS rn,
                 min(r.source_row_id) OVER (PARTITION BY r.id::bigint) AS first_row
          FROM staging.loan_raw r
          WHERE r.run_id = %(run)s
            AND NOT EXISTS (SELECT 1 FROM staging.loan_rejected j
                            WHERE j.run_id = r.run_id AND j.source_row_id = r.source_row_id)) d
    WHERE rn > 1
    """,
    # Parsed accepted rows (session-local, dropped at commit).
    """
    CREATE TEMP TABLE tmp_accepted ON COMMIT DROP AS
    SELECT r.run_id, r.source_row_id,
           r.id::bigint                                  AS loan_id,
           staging.to_month(r.issue_d)                   AS issue_month,
           staging.to_term_months(r.term)                AS term_months,
           r.grade, r.sub_grade,
           coalesce(nullif(btrim(r.purpose), ''), 'Unknown') AS purpose,
           r.loan_status                                 AS source_status,
           'PB-1'::text                                  AS band_version,
           warehouse.income_band_pb1(staging.to_num(r.annual_inc)) AS income_band,
           warehouse.dti_band_pb1(staging.to_num(r.dti)) AS dti_band,
           coalesce(nullif(btrim(r.home_ownership), ''), 'Unknown') AS home_ownership,
           coalesce(nullif(btrim(r.emp_length), ''), 'Unknown')     AS emp_length,
           coalesce(nullif(btrim(r.verification_status), ''), 'Unknown') AS verification_status,
           staging.to_num(r.loan_amnt)       AS loan_amnt,
           staging.to_num(r.funded_amnt)     AS funded_amnt,
           staging.to_num(r.int_rate)        AS int_rate_pct,
           staging.to_num(r.installment)     AS installment,
           staging.to_num(r.annual_inc)      AS annual_inc,
           staging.to_num(r.dti)             AS dti,
           staging.to_num(r.out_prncp)       AS out_prncp,
           staging.to_num(r.total_rec_prncp) AS total_rec_prncp,
           staging.to_num(r.recoveries)      AS recoveries,
           staging.to_month(r.last_pymnt_d)  AS last_pymnt_month
    FROM staging.loan_raw r
    WHERE r.run_id = %(run)s
      AND NOT EXISTS (SELECT 1 FROM staging.loan_rejected j
                      WHERE j.run_id = r.run_id AND j.source_row_id = r.source_row_id)
    """,
    """
    INSERT INTO warehouse.dim_date (date_key, calendar_date, year, quarter, month, month_name, year_month)
    SELECT to_char(m, 'YYYYMMDD')::int, m::date, extract(year FROM m), extract(quarter FROM m),
           extract(month FROM m), to_char(m, 'FMMonth'), to_char(m, 'YYYY-MM')
    FROM generate_series((SELECT min(issue_month) FROM tmp_accepted),
                         (SELECT max(issue_month) FROM tmp_accepted), interval '1 month') AS m
    ON CONFLICT (date_key) DO NOTHING
    """,
    """
    INSERT INTO warehouse.dim_product (term_months, grade, sub_grade)
    SELECT DISTINCT term_months, grade, sub_grade FROM tmp_accepted
    ON CONFLICT (term_months, grade, sub_grade) DO NOTHING
    """,
    """
    INSERT INTO warehouse.dim_purpose (purpose)
    SELECT DISTINCT purpose FROM tmp_accepted
    ON CONFLICT (purpose) DO NOTHING
    """,
    """
    INSERT INTO warehouse.dim_loan_status (source_status)
    SELECT DISTINCT source_status FROM tmp_accepted
    ON CONFLICT (source_status) DO NOTHING
    """,
    """
    INSERT INTO warehouse.dim_loan_profile
        (band_version, income_band, dti_band, home_ownership, emp_length, verification_status)
    SELECT DISTINCT band_version, income_band, dti_band, home_ownership, emp_length, verification_status
    FROM tmp_accepted
    ON CONFLICT (band_version, income_band, dti_band, home_ownership, emp_length, verification_status) DO NOTHING
    """,
    """
    INSERT INTO warehouse.fact_loan
        (run_id, source_row_id, loan_id, issue_date_key, product_key, purpose_key, status_key, profile_key,
         loan_amnt, funded_amnt, int_rate_pct, installment, annual_inc, dti, out_prncp,
         total_rec_prncp, recoveries, last_pymnt_month)
    SELECT a.run_id, a.source_row_id, a.loan_id, to_char(a.issue_month, 'YYYYMMDD')::int,
           p.product_key, u.purpose_key, s.status_key, l.profile_key,
           a.loan_amnt, a.funded_amnt, a.int_rate_pct, a.installment, a.annual_inc, a.dti, a.out_prncp,
           a.total_rec_prncp, a.recoveries, a.last_pymnt_month
    FROM tmp_accepted a
    JOIN warehouse.dim_product p ON (p.term_months, p.grade, p.sub_grade) = (a.term_months, a.grade, a.sub_grade)
    JOIN warehouse.dim_purpose u ON u.purpose = a.purpose
    JOIN warehouse.dim_loan_status s ON s.source_status = a.source_status
    JOIN warehouse.dim_loan_profile l
      ON (l.band_version, l.income_band, l.dti_band, l.home_ownership, l.emp_length, l.verification_status)
       = (a.band_version, a.income_band, a.dti_band, a.home_ownership, a.emp_length, a.verification_status)
    """,
    """
    UPDATE audit.ingestion_run r SET
        accepted_rows = (SELECT count(*) FROM tmp_accepted),
        rejected_rows = (SELECT count(*) FROM staging.loan_rejected WHERE run_id = r.run_id),
        status = 'COMPLETED',
        finished_at = clock_timestamp()
    WHERE r.run_id = %(run)s
    """,
)


class LoadError(RuntimeError):
    pass


def _find_completed(conn, sha: str, scope: str) -> int | None:
    row = conn.execute(
        "SELECT run_id FROM audit.ingestion_run WHERE sha256 = %s AND scope = %s AND status = 'COMPLETED'",
        (sha, scope),
    ).fetchone()
    return row[0] if row else None


def _stage(conn, run_id: int, path: Path, chunk_size: int, log) -> int:
    header, rows = open_reader(path)
    missing = [c for c in STAGED_COLUMNS if c not in header]
    if missing:
        raise LoadError(f"Source file lacks required columns: {missing}")
    width = len(header)
    pick = [header.index(c) for c in STAGED_COLUMNS]
    cols = ", ".join(("run_id", "source_row_id") + STAGED_COLUMNS)
    copy_sql = f"COPY staging.loan_raw ({cols}) FROM STDIN"
    n = 0
    done = False
    while not done:
        batch_start = n
        with conn.transaction():
            with conn.cursor().copy(copy_sql) as cp:
                for row in rows:
                    n += 1
                    if len(row) < width:
                        row = row + [""] * (width - len(row))
                    cp.write_row([run_id, n] + [row[i] if row[i] != "" else None for i in pick])
                    if n - batch_start >= chunk_size:
                        break
                else:
                    done = True
            conn.execute(
                "UPDATE audit.ingestion_run SET staged_rows = %s WHERE run_id = %s", (n, run_id)
            )
        log(f"  staged {n:,} rows")
    return n


def _cleanup_failed(conn, run_id: int, message: str) -> None:
    with conn.transaction():
        conn.execute("DELETE FROM warehouse.fact_loan WHERE run_id = %s", (run_id,))
        conn.execute("DELETE FROM staging.loan_rejected WHERE run_id = %s", (run_id,))
        conn.execute("DELETE FROM staging.loan_raw WHERE run_id = %s", (run_id,))
        conn.execute("DELETE FROM audit.dq_result WHERE run_id = %s", (run_id,))
        conn.execute(
            "UPDATE audit.ingestion_run SET status = 'FAILED', is_active = false, finished_at = now(), "
            "message = %s WHERE run_id = %s",
            (message[:500], run_id),
        )


def load(conn, path: Path, chunk_size: int = DEFAULT_CHUNK, scope: str = SCOPE, log=print) -> dict:
    """Load `path` using an autocommit connection. Returns a summary dict."""
    if not conn.autocommit:
        raise LoadError("load() requires an autocommit connection (it manages its own transactions)")
    path = require_file(path)
    t0 = time.monotonic()
    log("Computing SHA-256 ...")
    sha = sha256_of(path)
    size = path.stat().st_size
    log(f"  sha256={sha} size={size:,}")

    prior = _find_completed(conn, sha, scope)
    if prior is not None:
        with conn.transaction():
            run_id = conn.execute(
                """INSERT INTO audit.ingestion_run
                   (source_file, sha256, byte_size, scope, status, duplicate_of, finished_at, message)
                   VALUES (%s, %s, %s, %s, 'SKIPPED_DUPLICATE', %s, now(),
                           'Same file checksum and scope already loaded; no rows written')
                   RETURNING run_id""",
                (path.name, sha, size, scope, prior),
            ).fetchone()[0]
        log(f"SKIPPED: identical file+scope already loaded as run {prior}; recorded run {run_id}.")
        return {"run_id": run_id, "status": "SKIPPED_DUPLICATE", "duplicate_of": prior}

    with conn.transaction():
        run_id = conn.execute(
            """INSERT INTO audit.ingestion_run (source_file, sha256, byte_size, scope)
               VALUES (%s, %s, %s, %s) RETURNING run_id""",
            (path.name, sha, size, scope),
        ).fetchone()[0]
    log(f"Run {run_id} started (scope={scope}).")
    try:
        n = _stage(conn, run_id, path, chunk_size, log)
        with conn.transaction():
            conn.execute(
                "UPDATE audit.ingestion_run SET source_rows = %s, staged_rows = %s, staged_at = clock_timestamp() "
                "WHERE run_id = %s",
                (n, n, run_id),
            )
        log("Validating, building dimensions and facts ...")
        with conn.transaction():
            for stmt in _TRANSFORM:
                conn.execute(stmt, {"run": run_id})
    except BaseException as exc:
        _cleanup_failed(conn, run_id, f"{type(exc).__name__}: {exc}")
        raise
    summary = dict(
        zip(
            ("source_rows", "accepted_rows", "rejected_rows"),
            conn.execute(
                "SELECT source_rows, accepted_rows, rejected_rows FROM audit.ingestion_run WHERE run_id = %s",
                (run_id,),
            ).fetchone(),
        )
    )
    log(f"  source {summary['source_rows']:,} = accepted {summary['accepted_rows']:,} "
        f"+ rejected {summary['rejected_rows']:,}")
    log("Running DQ checks ...")
    results = dq.run_checks(conn, run_id)
    log(dq.format_results(results))
    passed = all(r["passed"] for r in results if r["mandatory"])
    if passed:
        dq.publish(conn, run_id)
        log(f"DQ PASSED — run {run_id} published as the active batch.")
    else:
        log(f"DQ FAILED — run {run_id} NOT published; report views exclude it.")
    summary.update(run_id=run_id, status="COMPLETED", dq_passed=passed, elapsed_s=round(time.monotonic() - t0))
    log(f"Done in {summary['elapsed_s']} s.")
    return summary


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--file", type=Path, default=DEFAULT_FILE)
    ap.add_argument("--chunk-size", type=int, default=DEFAULT_CHUNK)
    args = ap.parse_args()
    try:
        with get_connection() as conn:
            conn.autocommit = True
            summary = load(conn, args.file, args.chunk_size)
    except FileNotFoundError as exc:
        print(f"LOAD BLOCKED: {exc}", file=sys.stderr)
        return 1
    except (DatabaseConfigError, LoadError) as exc:
        print(f"LOAD FAILED: {exc}", file=sys.stderr)
        return 1
    if summary["status"] == "COMPLETED" and not summary["dq_passed"]:
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
