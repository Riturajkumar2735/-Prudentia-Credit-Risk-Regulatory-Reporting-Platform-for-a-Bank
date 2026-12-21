"""Export the curated, aggregate report tables for Power BI.

Usage:
    python -m src.reporting.export                 # refresh report fact, write data/exports/run_<id>/
    python -m src.reporting.export --out DIR       # write somewhere else
    python -m src.reporting.export --no-refresh    # export the materialized fact as it is

Writes one CSV per approved table plus manifest.json (batch, source checksum,
scope, filters, rule versions, grain, units, row counts, file SHA-256,
export timestamp). Only the columns listed in TABLES are exported: no loan IDs,
no borrower attributes, no free text. Before writing, the refreshed fact is
checked against the live SQL control totals; on any mismatch nothing is written.
"""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import shutil
import sys
from dataclasses import dataclass
from pathlib import Path

from src.db.connection import DatabaseConfigError, get_connection
from src.risk.rules import REPO_ROOT

EXPORT_ROOT = REPO_ROOT / "data" / "exports"
FORBIDDEN_COLUMNS = {"loan_id", "loan_key", "source_row_id", "id", "member_id", "emp_title", "desc", "title",
                     "zip_code", "addr_state", "annual_inc", "dti", "url"}


@dataclass(frozen=True)
class Table:
    file: str
    source: str
    columns: tuple[str, ...]
    order_by: str
    grain: str


FACT_MEASURES = (
    "loan_count", "originated_amount", "outstanding_principal_all", "active_loan_count", "eligible_exposure",
    "npl_proxy_exposure", "par_proxy_exposure", "provision_amount", "npl_proxy_provision",
    "provision_unavailable_count", "unresolved_status_count", "overdue_loan_count", "overdue_outstanding",
    "resolved_loan_count", "charged_off_count", "esg_mapped_exposure", "esg_not_applicable_exposure",
    "esg_unmapped_exposure", "esg_unresolved_purpose_exposure", "esg_factor_covered_exposure",
    "esg_missing_factor_exposure", "esg_high_emission_exposure", "financed_emissions_tco2e",
)
FACT_KEYS = ("origination_year", "product_group_key", "purpose", "source_status")

TABLES: tuple[Table, ...] = (
    Table("report_fact.csv", "reporting.mv_report_fact", ("run_id",) + FACT_KEYS + FACT_MEASURES,
          "origination_year, product_group_key, purpose, source_status",
          "one row per origination_year x product_group_key x purpose x source_status (published batch)"),
    Table("dim_cohort.csv", "reporting.v_dim_cohort", ("origination_year", "origination_year_label", "note"),
          "origination_year", "one row per origination year"),
    Table("dim_product.csv", "reporting.v_dim_product", ("product_group_key", "grade", "term_months", "term_label"),
          "grade, term_months", "one row per grade x term"),
    Table("dim_status.csv", "reporting.v_dim_status",
          ("source_status", "risk_bucket", "npl_proxy_flag", "par_flag", "active_exposure_flag", "overdue_band_flag",
           "mapping_version", "rate_version", "provision_rate", "band_sort"),
          "band_sort, source_status", "one row per observed source loan status"),
    Table("dim_purpose.csv", "reporting.v_dim_purpose",
          ("purpose", "esg_mapping_status", "sector_proxy", "naics_code", "mapping_version", "factor_version",
           "factor_value", "factor_unit", "denominator_basis", "factor_status", "threshold_version", "high_emission"),
          "purpose", "one row per observed loan purpose"),
    Table("control_totals.csv", "reporting.v_control_totals",
          ("run_id", "source_file", "source_sha256", "batch_scope", "dq_status", "status_mapping_version",
           "provision_rate_version", "esg_mapping_version", "esg_factor_version", "esg_threshold_version",
           "loan_count", "total_originated_amount", "eligible_classified_exposure", "npl_proxy_exposure",
           "par_proxy_exposure", "total_illustrative_provision", "npl_proxy_provision", "unresolved_loan_count",
           "provision_unavailable_count", "npl_ratio_proxy_pct", "par_proxy_pct", "provision_coverage_proxy_pct",
           "esg_mapped_exposure", "esg_factor_covered_exposure", "esg_high_emission_exposure",
           "esg_mapped_coverage_pct", "esg_factor_coverage_pct", "esg_high_emission_share_pct",
           "financed_emissions_tco2e", "financed_emissions_status"),
          "run_id", "one row: SQL control totals from live Part 3/4 metric views"),
    Table("data_quality.csv", "reporting.v_data_quality",
          ("run_id", "check_id", "description", "mandatory", "expected", "actual", "result"),
          "check_id", "one row per DQ check of the active batch"),
    Table("metric_definitions.csv", "reporting.v_metric_definitions",
          ("metric", "numerator", "denominator", "unit", "limitation"), "metric", "one row per reported metric"),
)

UNITS = {
    "money": "USD (as in source; nominal, not inflation-adjusted)",
    "pct": "percent (0-100), computed as sum(numerator)/sum(denominator)*100",
    "counts": "number of loans",
    "factor_value": "kg CO2e per 2022 USD purchaser price (EPA v1.3); not per USD of loan",
    "financed_emissions_tco2e": "t CO2e; empty = Unavailable (incompatible factor units), never zero",
}

GUARD_SQL = """
WITH f AS (SELECT count(*) n_rows, sum(loan_count) loans, sum(originated_amount) orig, sum(eligible_exposure) ee,
                  sum(provision_amount) prov, sum(npl_proxy_exposure) npl, sum(esg_mapped_exposure) mapped,
                  count(DISTINCT run_id) runs, max(run_id) run_id
           FROM reporting.mv_report_fact),
     c AS (SELECT * FROM reporting.v_control_totals)
SELECT f.runs = 1 AND f.run_id = c.run_id
       AND f.loans = c.loan_count
       AND abs(f.orig - c.total_originated_amount) <= 0.01
       AND abs(f.ee - c.eligible_classified_exposure) <= 0.01
       AND abs(f.prov - c.total_illustrative_provision) <= 0.01
       AND abs(f.npl - c.npl_proxy_exposure) <= 0.01
       AND abs(f.mapped - c.esg_mapped_exposure) <= 0.01,
       f.run_id, f.n_rows, c.dq_status
FROM f, c
"""


class ExportError(RuntimeError):
    pass


def _sha(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _copy(conn, table: Table, path: Path) -> int:
    cols = ", ".join(table.columns)
    sql = f"COPY (SELECT {cols} FROM {table.source} ORDER BY {table.order_by}) TO STDOUT WITH (FORMAT csv, HEADER true)"
    with path.open("wb") as fh, conn.cursor() as cur:
        with cur.copy(sql) as cp:
            for chunk in cp:
                fh.write(chunk)
    with path.open(encoding="utf-8") as fh:
        return sum(1 for _ in fh) - 1  # values never contain newlines (no free text)


def export(conn, out_dir: Path | None = None, refresh: bool = True) -> dict:
    for t in TABLES:
        bad = FORBIDDEN_COLUMNS & set(t.columns)
        if bad:
            raise ExportError(f"{t.file}: forbidden column(s) {sorted(bad)}")
    if refresh:
        conn.execute("REFRESH MATERIALIZED VIEW reporting.mv_report_fact")
        conn.commit()
    ok, run_id, n_rows, dq = conn.execute(GUARD_SQL).fetchone()
    if run_id is None:
        raise ExportError("BLOCKED: no published batch in reporting.mv_report_fact")
    if dq != "PASSED":
        raise ExportError(f"Active batch DQ status is {dq}, not PASSED")
    if not ok:
        raise ExportError("Report fact does not match SQL control totals (stale or broken); nothing exported. "
                          "Run without --no-refresh.")
    out_dir = out_dir or EXPORT_ROOT / f"run_{run_id}"
    tmp = out_dir.with_name(out_dir.name + ".tmp")
    if tmp.exists():
        shutil.rmtree(tmp)
    tmp.mkdir(parents=True)
    files = []
    for t in TABLES:
        rows = _copy(conn, t, tmp / t.file)
        files.append(dict(file=t.file, source_view=t.source, grain=t.grain, columns=list(t.columns),
                          row_count=rows, sha256=_sha(tmp / t.file)))
    ctl = conn.execute(
        """SELECT run_id, source_file, source_sha256, batch_scope, dq_status, batch_finished_at,
                  status_mapping_version, provision_rate_version, esg_mapping_version, esg_factor_version,
                  esg_threshold_version FROM reporting.v_control_totals"""
    ).fetchone()
    conn.rollback()
    manifest = dict(
        project="Prudentia (educational prototype; public Lending Club data; not an official regulatory report)",
        exported_at_utc=dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
        batch=dict(run_id=ctl[0], source_file=ctl[1], source_sha256=ctl[2], scope=ctl[3], dq_status=ctl[4],
                   batch_finished_at=ctl[5].isoformat() if ctl[5] else None,
                   snapshot_as_of_date="unknown (not published with source file)"),
        filters_applied="none - full published batch (all origination years, grades, terms, purposes, statuses)",
        rule_versions=dict(status_mapping=ctl[6], provision_rates=ctl[7], esg_sector_mapping=ctl[8],
                           esg_climate_factors=ctl[9], esg_high_emission_threshold=ctl[10]),
        fact_grain=TABLES[0].grain,
        supported_filters=["origination_year", "grade", "term_months", "purpose (and ESG attributes)",
                           "source_status (and risk bucket / NPL / PAR / overdue flags)"],
        unsupported=["single loans", "sub-grade", "borrower or geographic attributes", "time series of snapshots"],
        units=UNITS,
        privacy="Aggregates only; no loan IDs, borrower attributes or free text. Review data licence before redistribution.",
        files=files,
    )
    (tmp / "manifest.json").write_text(json.dumps(manifest, indent=2, default=str) + "\n", encoding="utf-8")
    if out_dir.exists():
        shutil.rmtree(out_dir)
    tmp.rename(out_dir)
    manifest["out_dir"] = str(out_dir)
    return manifest


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", type=Path, help="output directory (default data/exports/run_<id>)")
    ap.add_argument("--no-refresh", action="store_true", help="do not refresh the materialized report fact")
    args = ap.parse_args(argv)
    try:
        with get_connection() as conn:
            m = export(conn, args.out, refresh=not args.no_refresh)
    except (DatabaseConfigError, ExportError) as exc:
        print(f"EXPORT FAILED: {exc}", file=sys.stderr)
        return 1
    print(f"Exported run {m['batch']['run_id']} ({m['batch']['scope']}, DQ {m['batch']['dq_status']}) "
          f"to {m['out_dir']} at {m['exported_at_utc']}")
    for f in m["files"]:
        print(f"  {f['file']:<24} {f['row_count']:>6} rows  sha256 {f['sha256'][:12]}…")
    print("  manifest.json")
    return 0


if __name__ == "__main__":
    sys.exit(main())
