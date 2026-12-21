"""Database smoke test command.

Usage:
    python -m src.db.smoke

Runs SELECT 1 against the development database and prints the PostgreSQL
server version. Exits non-zero with a secret-free message on failure.
"""

from __future__ import annotations

import platform
import sys

from src.db.connection import DatabaseConfigError, get_connection


def run() -> dict[str, str | int]:
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT 1")
            (one,) = cur.fetchone()
            cur.execute("SHOW server_version")
            (server_version,) = cur.fetchone()
    return {"select_1": one, "postgres_version": server_version}


def main() -> int:
    try:
        result = run()
    except DatabaseConfigError as exc:
        print(f"SMOKE TEST FAILED: {exc}", file=sys.stderr)
        return 1
    if result["select_1"] != 1:
        print("SMOKE TEST FAILED: SELECT 1 did not return 1", file=sys.stderr)
        return 1
    print("SMOKE TEST PASSED")
    print(f"  SELECT 1         -> {result['select_1']}")
    print(f"  PostgreSQL       -> {result['postgres_version']}")
    print(f"  Python           -> {platform.python_version()}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
