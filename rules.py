"""Validate and load the versioned ESG climate-overlay configuration.

Usage:
    python -m src.esg.rules            # validate config/esg/*.csv, load into esg.*, activate
    python -m src.esg.rules --check    # validate only, write nothing

Checks before anything is written:
- every row has version, effective date, rationale and approval status
  (Approved rows also need approved_by / approved_on);
- one mapping row per purpose per version; Mapped rows name a sector proxy;
  Not applicable / Unmapped rows carry no sector or NAICS code;
- one factor per NAICS code per version; factor values are non-negative
  decimals; every NAICS code used by the active mapping has a factor;
- if the public source file is present in data/reference/, its SHA-256 must
  match the factor rows and every factor value must equal the source value;
- a loaded version cannot be changed in place (add a new version).

Calculations are SQL views (V005). Python only validates and loads.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import sys
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from pathlib import Path

from src.db.connection import DatabaseConfigError, get_connection
from src.risk.rules import REPO_ROOT, RuleConfigError, _common, _fingerprint, _read

ESG_DIR = REPO_ROOT / "config" / "esg"
MAPPING_CSV = ESG_DIR / "sector_mapping.csv"
FACTORS_CSV = ESG_DIR / "climate_factors.csv"
THRESHOLD_CSV = ESG_DIR / "high_emission_threshold.csv"
SOURCE_FILE = REPO_ROOT / "data" / "reference" / "epa_sc_ghg_v1.3.0_naics_co2e_usd2022.csv"
SOURCE_VALUE_COLUMN = "Supply Chain Emission Factors with Margins"

MAPPING_COLS = (
    "mapping_version", "purpose", "mapping_status", "sector_proxy", "naics_code",
    "effective_date", "rationale", "approval_status", "approved_by", "approved_on",
)
FACTOR_COLS = (
    "factor_version", "naics_code", "naics_title", "factor_value", "factor_type", "unit",
    "denominator_basis", "data_year", "geography", "source_name", "source_url",
    "source_file_sha256", "effective_date", "rationale", "approval_status", "approved_by", "approved_on",
)
THRESHOLD_COLS = (
    "threshold_version", "min_factor_value", "unit", "effective_date", "rationale",
    "approval_status", "approved_by", "approved_on",
)
MAPPING_STATUSES = {"Mapped", "Not applicable", "Unmapped"}
DENOMINATORS = {"purchaser_spend_usd2022", "financed_exposure_musd"}


def _dec(v: str, where: str, positive: bool = False) -> Decimal:
    try:
        d = Decimal(v.strip())
    except InvalidOperation:
        raise RuleConfigError(f"{where}: {v!r} is not a decimal") from None
    if d < 0 or (positive and d == 0):
        raise RuleConfigError(f"{where}: value {d} must be {'> 0' if positive else '>= 0'}")
    return d


def parse_mapping(rows: list[dict]) -> list[dict]:
    out, seen = [], set()
    for i, r in enumerate(rows, start=2):
        where = f"sector_mapping.csv line {i}"
        version, purpose, status = r["mapping_version"].strip(), r["purpose"], r["mapping_status"].strip()
        sector = r["sector_proxy"].strip() or None
        naics = r["naics_code"].strip() or None
        if not version or not purpose.strip():
            raise RuleConfigError(f"{where}: mapping_version and purpose are required")
        if status not in MAPPING_STATUSES:
            raise RuleConfigError(f"{where}: mapping_status must be one of {sorted(MAPPING_STATUSES)}")
        if (status == "Mapped") != (sector is not None):
            raise RuleConfigError(f"{where}: Mapped rows need a sector_proxy; other statuses must not have one")
        if status != "Mapped" and naics:
            raise RuleConfigError(f"{where}: {status} rows must not carry a naics_code")
        if (version, purpose) in seen:
            raise RuleConfigError(f"{where}: purpose {purpose!r} mapped twice in version {version}")
        seen.add((version, purpose))
        out.append(dict(mapping_version=version, purpose=purpose, mapping_status=status,
                        sector_proxy=sector, naics_code=naics, **_common(r, where)))
    return out


def parse_factors(rows: list[dict]) -> list[dict]:
    out, seen = [], set()
    for i, r in enumerate(rows, start=2):
        where = f"climate_factors.csv line {i}"
        version, naics = r["factor_version"].strip(), r["naics_code"].strip()
        if not version or not naics:
            raise RuleConfigError(f"{where}: factor_version and naics_code are required")
        for col in ("naics_title", "factor_type", "unit", "geography", "source_name", "source_url", "source_file_sha256"):
            if not r[col].strip():
                raise RuleConfigError(f"{where}: {col} is required")
        basis = r["denominator_basis"].strip()
        if basis not in DENOMINATORS:
            raise RuleConfigError(f"{where}: denominator_basis must be one of {sorted(DENOMINATORS)}")
        try:
            year = int(r["data_year"])
        except ValueError:
            raise RuleConfigError(f"{where}: data_year must be an integer") from None
        if (version, naics) in seen:
            raise RuleConfigError(f"{where}: NAICS {naics} has two factors in version {version}")
        seen.add((version, naics))
        out.append(dict(
            factor_version=version, naics_code=naics, naics_title=r["naics_title"].strip(),
            factor_value=_dec(r["factor_value"], where), factor_type=r["factor_type"].strip(),
            unit=r["unit"].strip(), denominator_basis=basis, data_year=year,
            geography=r["geography"].strip(), source_name=r["source_name"].strip(),
            source_url=r["source_url"].strip(), source_file_sha256=r["source_file_sha256"].strip().lower(),
            **_common(r, where),
        ))
    return out


def parse_thresholds(rows: list[dict]) -> list[dict]:
    out, seen = [], set()
    for i, r in enumerate(rows, start=2):
        where = f"high_emission_threshold.csv line {i}"
        version = r["threshold_version"].strip()
        if not version or version in seen:
            raise RuleConfigError(f"{where}: threshold_version missing or duplicated")
        if not r["unit"].strip():
            raise RuleConfigError(f"{where}: unit is required")
        seen.add(version)
        out.append(dict(threshold_version=version, min_factor_value=_dec(r["min_factor_value"], where, positive=True),
                        unit=r["unit"].strip(), **_common(r, where)))
    return out


def _latest(records: list[dict], key: str) -> str | None:
    approved = [r for r in records if r["approval_status"] == "Approved"]
    return max(approved, key=lambda r: (r["effective_date"], r[key]))[key] if approved else None


@dataclass
class Plan:
    mapping: list[dict]
    factors: list[dict]
    thresholds: list[dict]
    mapping_version: str
    factor_version: str
    threshold_version: str


def validate(mapping: list[dict], factors: list[dict], thresholds: list[dict]) -> Plan:
    mv, fv, tv = _latest(mapping, "mapping_version"), _latest(factors, "factor_version"), _latest(thresholds, "threshold_version")
    for name, v in (("sector-mapping", mv), ("climate-factor", fv), ("high-emission threshold", tv)):
        if v is None:
            raise RuleConfigError(f"No Approved {name} version to activate")
    for name, recs, key, v in (("Mapping", mapping, "mapping_version", mv), ("Factor", factors, "factor_version", fv)):
        if any(r["approval_status"] != "Approved" for r in recs if r[key] == v):
            raise RuleConfigError(f"{name} version {v} mixes Approved and non-approved rows")
    active_factors = [f for f in factors if f["factor_version"] == fv]
    needed = {m["naics_code"] for m in mapping if m["mapping_version"] == mv and m["naics_code"]}
    missing = needed - {f["naics_code"] for f in active_factors}
    if missing:
        raise RuleConfigError(f"Factor version {fv} has no factor for mapped NAICS code(s) {sorted(missing)}")
    threshold = next(t for t in thresholds if t["threshold_version"] == tv)
    units = {f["unit"] for f in active_factors}
    if units != {threshold["unit"]}:
        raise RuleConfigError(f"Threshold {tv} unit {threshold['unit']!r} does not match factor unit(s) {sorted(units)}")
    return Plan(mapping, factors, thresholds, mv, fv, tv)


def verify_source(factors: list[dict], source: Path = SOURCE_FILE) -> list[str]:
    """Compare factor rows with the downloaded public file. Raises on mismatch."""
    if not source.exists():
        return [f"SOURCE NOT PRESENT {source.relative_to(REPO_ROOT)} - factor values not re-verified"]
    sha = hashlib.sha256(source.read_bytes()).hexdigest()
    with source.open(newline="", encoding="utf-8-sig") as fh:
        src = {row["2017 NAICS Code"].strip(): row for row in csv.DictReader(fh)}
    report = []
    for f in factors:
        if f["source_file_sha256"] != sha:
            raise RuleConfigError(f"Factor {f['factor_version']}/{f['naics_code']}: source SHA-256 does not match {source.name}")
        row = src.get(f["naics_code"])
        if row is None:
            raise RuleConfigError(f"NAICS {f['naics_code']} not found in {source.name}")
        if Decimal(row[SOURCE_VALUE_COLUMN]) != f["factor_value"] or row["Unit"].strip() != f["unit"]:
            raise RuleConfigError(f"NAICS {f['naics_code']}: factor/unit differ from source file")
    report.append(f"SOURCE VERIFIED {len(factors)} factor(s) equal {source.name} (sha256 {sha[:8]}…)")
    return report


def load_config() -> Plan:
    return validate(
        parse_mapping(_read(MAPPING_CSV, MAPPING_COLS)),
        parse_factors(_read(FACTORS_CSV, FACTOR_COLS)),
        parse_thresholds(_read(THRESHOLD_CSV, THRESHOLD_COLS)),
    )


TABLES = (
    ("esg.sector_mapping", "mapping_version", MAPPING_COLS, "mapping", "SECTOR_MAPPING", "mapping_version"),
    ("esg.climate_factor", "factor_version", FACTOR_COLS, "factors", "CLIMATE_FACTOR", "factor_version"),
    ("esg.high_emission_threshold", "threshold_version", THRESHOLD_COLS, "thresholds", "HIGH_EMISSION_THRESHOLD", "threshold_version"),
)


def apply(conn, plan: Plan) -> list[str]:
    """Insert new versions, refuse in-place edits, activate latest approved. One transaction."""
    report: list[str] = []
    with conn.transaction():
        for table, vkey, fields, attr, rule_type, _ in TABLES:
            records = getattr(plan, attr)
            for version in sorted({r[vkey] for r in records}):
                rows = [r for r in records if r[vkey] == version]
                cols = ", ".join(fields)
                existing = conn.execute(f"SELECT {cols} FROM {table} WHERE {vkey} = %s", (version,)).fetchall()
                if existing:
                    if _fingerprint([dict(zip(fields, e)) for e in existing], fields) != _fingerprint(rows, fields):
                        raise RuleConfigError(f"{table} version {version} is already loaded with different content; "
                                              "add a new version instead of editing it")
                    report.append(f"UNCHANGED {table} {version} ({len(rows)} rows)")
                    continue
                with conn.cursor() as cur:
                    cur.executemany(f"INSERT INTO {table} ({cols}) VALUES ({', '.join(['%s'] * len(fields))})",
                                    [tuple(r[f] for f in fields) for r in rows])
                report.append(f"LOADED    {table} {version} ({len(rows)} rows)")
        for _, _, _, _, rule_type, vattr in TABLES:
            version = getattr(plan, vattr)
            conn.execute(
                """INSERT INTO esg.active_rule_version (rule_type, version) VALUES (%s, %s)
                   ON CONFLICT (rule_type) DO UPDATE SET version = EXCLUDED.version, activated_at = now()
                   WHERE esg.active_rule_version.version <> EXCLUDED.version""",
                (rule_type, version),
            )
            report.append(f"ACTIVE    {rule_type} = {version}")
    return report


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--check", action="store_true", help="validate config only; write nothing")
    args = ap.parse_args(argv)
    try:
        plan = load_config()
        for line in verify_source(plan.factors):
            print(line)
    except RuleConfigError as exc:
        print(f"CONFIG INVALID: {exc}", file=sys.stderr)
        return 1
    print(f"Config valid: mapping {plan.mapping_version}, factors {plan.factor_version}, threshold {plan.threshold_version}")
    if args.check:
        return 0
    try:
        with get_connection() as conn:
            for line in apply(conn, plan):
                print(line)
    except (DatabaseConfigError, RuleConfigError) as exc:
        print(f"FAILED: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
