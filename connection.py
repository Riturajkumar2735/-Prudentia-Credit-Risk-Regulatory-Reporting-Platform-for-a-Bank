"""PostgreSQL connection helper.

The connection string is read only from the DATABASE_URL environment variable
(managed by Replit). It is never printed, logged or included in error messages.
"""

from __future__ import annotations

import os
from contextlib import contextmanager
from typing import Iterator, Mapping

import psycopg

ENV_VAR = "DATABASE_URL"
_ALLOWED_SCHEMES = ("postgres://", "postgresql://")


class DatabaseConfigError(RuntimeError):
    """Raised when database configuration is missing or invalid.

    Messages deliberately never contain the connection string itself.
    """


def get_database_url(environ: Mapping[str, str] | None = None) -> str:
    env = os.environ if environ is None else environ
    url = env.get(ENV_VAR, "").strip()
    if not url:
        raise DatabaseConfigError(
            f"{ENV_VAR} is not set. Provision the development PostgreSQL database "
            "in Replit (Database tool) so it is available as an environment variable."
        )
    if not url.startswith(_ALLOWED_SCHEMES):
        raise DatabaseConfigError(
            f"{ENV_VAR} is set but is not a PostgreSQL URL "
            "(expected it to start with postgres:// or postgresql://)."
        )
    return url


@contextmanager
def get_connection(
    environ: Mapping[str, str] | None = None, connect_timeout: int = 10
) -> Iterator[psycopg.Connection]:
    """Yield a psycopg connection and always close it afterwards.

    Commits on success and rolls back on error (psycopg's connection context
    manager behaviour).
    """
    url = get_database_url(environ)
    try:
        conn = psycopg.connect(url, connect_timeout=connect_timeout)
    except psycopg.OperationalError as exc:
        # Do not chain the original exception text: it can include host details.
        raise DatabaseConfigError(
            f"Could not connect to PostgreSQL using {ENV_VAR} "
            f"({type(exc).__name__}). Check that the development database is running."
        ) from None
    with conn:
        yield conn
