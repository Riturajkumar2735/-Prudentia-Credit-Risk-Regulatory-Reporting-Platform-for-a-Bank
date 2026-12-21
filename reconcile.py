"""Reconcile the Part 4 climate overlay against the risk views and warehouse.

Usage:
    python -m src.esg.reconcile                  # run checks, print results
    python -m src.esg.reconcile --write-report   # also regenerate docs/esg_report.md

Each check is one SQL query returning (expected, actual, passed). Exit 1 if any fails.
"""

from __future__ import annotations

import argparse
import datetime as dt
import sys
from dataclasses import dataclass

from src.db.connection import DatabaseConfigError, get_connection
from src.risk.rules import REPO_ROOT

REPORT = REPO_ROOT / "docs" / "esg_report.md"
TOL = "0.01"


@dataclass(frozen=True)
class Check:
    check_id: str
    description: str
    sql: str


CHECKS: tuple[Check, ...] = (
    Check("EC01_ROWS_NOT_MULTIPLIED", "One climate row per published loan (factor/mapping joins do not multiply rows)",
          """WITH f AS (SELECT count(*) n FROM warehouse.v_fact_loan_published),
                  c AS (SELECT count(*) n, count(DISTINCT loan_key) d FROM esg.v_loan_climate)
             SELECT f.n::text, c.n || ' rows / ' || c.d || ' distinct', f.n = c.n AND c.n = c.d FROM f, c"""),
    Check("EC02_ALL_PURPOSES_RESOLVED", "Every observed purpose has an active mapping row (loans with Unresolved purpose)",
          """SELECT '0', count(*)::text, count(*) = 0 FROM esg.v_loan_climate WHERE mapping_status = 'Unresolved purpose'"""),
    Check("EC03_ONE_FACTOR_PER_SECTOR", "At most one active factor per NAICS code (duplicates)",
          """SELECT '0', count(*)::text, count(*) = 0 FROM (
                 SELECT naics_code FROM esg.v_active_climate_factor GROUP BY naics_code HAVING count(*) > 1) x"""),
    Check("EC04_EXPOSURE_EQ_RISK", "Σ climate eligible exposure = risk eligible exposure (Part 3)",
          f"""WITH e AS (SELECT eligible_exposure v FROM esg.v_climate_coverage),
                   r AS (SELECT eligible_classified_exposure v FROM risk.v_portfolio_risk_metrics)
              SELECT r.v::text, e.v::text, abs(r.v - e.v) <= {TOL} FROM e, r"""),
    Check("EC05_STATUS_PARTITION", "Mapped + Not applicable + Unmapped + Unresolved exposure = eligible exposure",
          f"""SELECT eligible_exposure::text,
                     (mapped_exposure + not_applicable_exposure + unmapped_exposure + unresolved_purpose_exposure)::text,
                     abs(eligible_exposure - (mapped_exposure + not_applicable_exposure + unmapped_exposure + unresolved_purpose_exposure)) <= {TOL}
              FROM esg.v_climate_coverage"""),
    Check("EC06_FACTOR_PARTITION", "Factor-covered + missing-factor exposure = mapped exposure",
          f"""SELECT mapped_exposure::text, (factor_covered_exposure + missing_factor_exposure)::text,
                     abs(mapped_exposure - factor_covered_exposure - missing_factor_exposure) <= {TOL}
              FROM esg.v_climate_coverage"""),
    Check("EC07_SECTOR_SUM_EQ_TOTAL", "Σ sector-table exposure and loan counts = coverage total / published loans",
          f"""WITH s AS (SELECT sum(eligible_exposure) v, sum(loan_count) n FROM esg.v_sector_exposure),
                   c AS (SELECT eligible_exposure v FROM esg.v_climate_coverage),
                   f AS (SELECT count(*) n FROM warehouse.v_fact_loan_published)
              SELECT c.v || ' / ' || f.n, s.v || ' / ' || s.n, abs(s.v - c.v) <= {TOL} AND s.n = f.n FROM s, c, f"""),
    Check("EC08_MISSING_FACTOR_NOT_ZERO", "Loans without a factor have NULL factor, NULL high-emission flag and NULL emissions (violations)",
          """SELECT '0', count(*)::text, count(*) = 0 FROM esg.v_loan_climate
             WHERE factor_status <> 'Factor available'
               AND (factor_value IS NOT NULL OR high_emission_flag IS NOT NULL OR financed_emissions_tco2e IS NOT NULL)"""),
    Check("EC09_HIGH_EMISSION_RULE", "High-emission flag = (factor >= approved threshold) for every factor-covered loan (mismatches)",
          """SELECT '0', count(*)::text, count(*) = 0 FROM esg.v_loan_climate l
             CROSS JOIN esg.v_active_threshold t
             WHERE l.factor_status = 'Factor available'
               AND l.high_emission_flag IS DISTINCT FROM (l.factor_value >= t.min_factor_value)"""),
    Check("EC10_HIGH_SHARE_RECOMPUTED", "High-emission share of factor-covered exposure (independent recomputation)",
          """WITH x AS (SELECT sum(l.eligible_exposure) FILTER (WHERE f.factor_value >= t.min_factor_value) n,
                               sum(l.eligible_exposure) FILTER (WHERE f.factor_value IS NOT NULL) d
                        FROM esg.v_loan_climate l
                        LEFT JOIN esg.v_active_climate_factor f ON f.naics_code = l.naics_code
                        CROSS JOIN esg.v_active_threshold t),
                  v AS (SELECT high_emission_share_of_factor_covered_pct p FROM esg.v_climate_coverage)
             SELECT round(x.n / x.d * 100, 6)::text, round(v.p, 6)::text, round(x.n / x.d * 100, 6) = round(v.p, 6) FROM x, v"""),
    Check("EC11_INCOMPATIBLE_UNITS_BLOCKED", "No financed-emissions value where factor denominator is not financed exposure",
          """SELECT '0', count(*)::text, count(*) = 0 FROM esg.v_loan_climate
             WHERE financed_emissions_tco2e IS NOT NULL AND denominator_basis IS DISTINCT FROM 'financed_exposure_musd'"""),
    Check("EC12_VERSIONS_TRACEABLE", "Every mapped row carries the active mapping version; every factor row the active factor version",
          """SELECT '0', count(*)::text, count(*) = 0 FROM esg.v_loan_climate
             WHERE (mapping_status <> 'Unresolved purpose' AND mapping_version IS NULL)
                OR (factor_value IS NOT NULL AND factor_version IS NULL)"""),
)


def run_checks(conn) -> list[tuple[str, str, str, str, bool]]:
    out = []
    for c in CHECKS:
        expected, actual, passed = conn.execute(c.sql).fetchone()
        out.append((c.check_id, c.description, expected, actual, bool(passed)))
    return out


def _fmt(v) -> str:
    if v is None:
        return "NULL (unavailable)"
    if isinstance(v, bool):
        return "Yes" if v else "No"
    if isinstance(v, int):
        return f"{v:,}"
    try:
        return f"{float(v):,.2f}"
    except (TypeError, ValueError):
        return str(v)


def write_report(conn, results) -> None:
    cur = conn.execute("SELECT * FROM esg.v_climate_coverage")
    cov = dict(zip([d.name for d in cur.description], cur.fetchone()))
    sectors = conn.execute(
        """SELECT mapping_status, coalesce(sector_proxy, '—'), coalesce(naics_code, '—'), factor_status, factor_value,
                  high_emission_flag, active_loan_count, eligible_exposure, purposes
           FROM esg.v_sector_exposure ORDER BY eligible_exposure DESC"""
    ).fetchall()
    factors = conn.execute(
        """SELECT naics_code, naics_title, factor_value, unit, denominator_basis, data_year, geography, source_name, source_url
           FROM esg.v_active_climate_factor ORDER BY factor_value DESC"""
    ).fetchall()
    thr = conn.execute("SELECT threshold_version, min_factor_value, unit FROM esg.v_active_threshold").fetchone()

    L = [
        "# ESG climate overlay report (Part 4)",
        "",
        f"_Generated by `python -m src.esg.reconcile --write-report` at {dt.datetime.now(dt.timezone.utc):%Y-%m-%d %H:%M} UTC "
        f"from published run {cov['run_id']}, sector mapping {cov['mapping_version']}, factors {cov['factor_version']}, "
        f"threshold {cov['threshold_version']}._",
        "",
        "> **Illustrative purpose-based climate proxy** for a hypothetical bank using public Lending Club data. "
        "Not PCAF-aligned financed emissions and not an official climate disclosure. Exposure = eligible outstanding "
        "principal (`out_prncp`, active loans) from Part 3. See `docs/esg_methodology.md`.",
        "",
        "## Coverage and high-emission share",
        "",
        "| Metric | Value |",
        "|---|---|",
    ]
    for key, label in (
        ("active_loan_count", "Active-exposure loans"),
        ("eligible_exposure", "Eligible outstanding exposure (USD)"),
        ("mapped_exposure", "Mapped to a sector proxy"),
        ("not_applicable_exposure", "Not applicable (refinancing purposes)"),
        ("unmapped_exposure", "Unmapped (purpose too broad)"),
        ("unresolved_purpose_exposure", "Unresolved purpose (no mapping row)"),
        ("factor_covered_exposure", "Mapped with an approved factor"),
        ("missing_factor_exposure", "Mapped but factor missing (not zero)"),
        ("high_emission_exposure", f"High-emission exposure (factor ≥ {thr[1]:.3f} {thr[2]})"),
        ("mapped_coverage_pct", "Mapped coverage % of eligible exposure"),
        ("factor_coverage_pct", "Factor coverage % of eligible exposure"),
        ("high_emission_share_of_factor_covered_pct", "High-emission share % of factor-covered exposure"),
        ("high_emission_share_of_eligible_pct", "High-emission share % of eligible exposure"),
        ("financed_emissions_tco2e", "Financed emissions (t CO2e)"),
        ("financed_emissions_status", "Financed emissions status"),
    ):
        L.append(f"| {label} | {_fmt(cov[key])} |")
    L += ["", "## Exposure by sector proxy", "",
          "| Mapping status | Sector proxy | NAICS | Factor status | Factor (kg CO2e/USD) | High-emission | Active loans | Eligible exposure | Purposes |",
          "|---|---|---|---|---|---|---|---|---|"]
    for s in sectors:
        hi = "Unknown" if s[5] is None else ("Yes" if s[5] else "No")
        fv = "—" if s[4] is None else f"{float(s[4]):.3f}"
        L.append(f"| {s[0]} | {s[1]} | {s[2]} | {s[3]} | {fv} | {hi} | {s[6]:,} | {_fmt(s[7])} | {s[8]} |")
    L += ["", "## Approved factors (EF-1)", "",
          "| NAICS | Title | Factor | Unit | Denominator | Data year | Geography | Source |", "|---|---|---|---|---|---|---|---|"]
    for f in factors:
        L.append(f"| {f[0]} | {f[1]} | {float(f[2]):.3f} | {f[3]} | {f[4]} | {f[5]} | {f[6]} | [{f[7]}]({f[8]}) |")
    L += ["", "## Reconciliation checks", "", "| Check | Description | Expected | Actual | Result |", "|---|---|---|---|---|"]
    for cid, desc, exp, act, ok in results:
        L.append(f"| {cid} | {desc} | {exp} | {act} | {'PASS' if ok else 'FAIL'} |")
    REPORT.write_text("\n".join(L) + "\n", encoding="utf-8")


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--write-report", action="store_true")
    args = ap.parse_args(argv)
    try:
        with get_connection() as conn:
            results = run_checks(conn)
            for cid, _, exp, act, ok in results:
                print(f"{'PASS' if ok else 'FAIL'}  {cid:<34} expected={exp}  actual={act}")
            if args.write_report:
                write_report(conn, results)
                print(f"Wrote {REPORT.relative_to(REPO_ROOT)}")
    except DatabaseConfigError as exc:
        print(f"FAILED: {exc}", file=sys.stderr)
        return 1
    failed = [r for r in results if not r[4]]
    print(f"RECONCILIATION: {'PASSED' if not failed else f'FAILED ({len(failed)} checks)'}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
