"""Versioned SQL migration runner.

Usage:
    python -m src.db.migrate           # apply pending migrations
    python -m src.db.migrate --status  # list applied/pending, apply nothing

Migrations live in sql/migrations/V<NNN>__<name>.sql and are applied in
version order, each in its own transaction, and recorded in
audit.schema_migration with a SHA-256 of the file. An applied migration whose
file has since changed is reported as an error (edit-in-place is not allowed;
add a new migration instead). Migrations are additive: none drops a
populated table.
"""

from __future__ import annotations

import argparse
import hashlib
import re
import sys
from dataclasses import dataclass
from pathlib import Path

from src.db.connection import DatabaseConfigError, get_connection

MIGRATIONS_DIR = Path(__file__).resolve().parents[2] / "sql" / "migrations"
_NAME_RE = re.compile(r"^V(\d{3})__([a-z0-9_]+)\.sql$")

BOOTSTRAP = """
CREATE SCHEMA IF NOT EXISTS audit;
CREATE TABLE IF NOT EXISTS audit.schema_migration (
    version     integer PRIMARY KEY,
    name        text        NOT NULL,
    sha256      char(64)    NOT NULL,
    applied_at  timestamptz NOT NULL DEFAULT now()
);
"""


class MigrationError(RuntimeError):
    pass


@dataclass(frozen=True)
class Migration:
    version: int
    name: str
    path: Path

    @property
    def sql(self) -> str:
        return self.path.read_text(encoding="utf-8")

    @property
    def sha256(self) -> str:
        return hashlib.sha256(self.path.read_bytes()).hexdigest()


def discover(directory: Path = MIGRATIONS_DIR) -> list[Migration]:
    found: list[Migration] = []
    for p in sorted(directory.glob("*.sql")):
        m = _NAME_RE.match(p.name)
        if not m:
            raise MigrationError(f"Badly named migration file: {p.name}")
        found.append(Migration(int(m.group(1)), m.group(2), p))
    versions = [m.version for m in found]
    if len(versions) != len(set(versions)):
        raise MigrationError("Duplicate migration version numbers")
    return found


def apply_all(conn, migrations: list[Migration] | None = None, dry_run: bool = False) -> list[str]:
    migrations = discover() if migrations is None else migrations
    with conn.transaction():
        conn.execute(BOOTSTRAP)
    applied = {
        v: sha for v, sha in conn.execute("SELECT version, sha256 FROM audit.schema_migration").fetchall()
    }
    report: list[str] = []
    for m in migrations:
        if m.version in applied:
            if applied[m.version] != m.sha256:
                raise MigrationError(
                    f"V{m.version:03d} {m.name} was applied but its file has changed. "
                    "Add a new migration instead of editing an applied one."
                )
            report.append(f"applied  V{m.version:03d} {m.name}")
            continue
        if dry_run:
            report.append(f"pending  V{m.version:03d} {m.name}")
            continue
        with conn.transaction():
            conn.execute(m.sql)
            conn.execute(
                "INSERT INTO audit.schema_migration (version, name, sha256) VALUES (%s, %s, %s)",
                (m.version, m.name, m.sha256),
            )
        report.append(f"APPLIED  V{m.version:03d} {m.name}")
    return report


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--status", action="store_true", help="show status only")
    args = ap.parse_args()
    try:
        with get_connection() as conn:
            conn.autocommit = True
            for line in apply_all(conn, dry_run=args.status):
                print(line)
    except (DatabaseConfigError, MigrationError) as exc:
        print(f"MIGRATION FAILED: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
