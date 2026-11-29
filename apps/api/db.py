"""PostgreSQL connection pool helpers for the FastAPI serving layer."""
from __future__ import annotations

import os
from contextlib import contextmanager
from typing import Iterator

import psycopg
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

DEFAULT_DSN = os.environ.get(
    "WAREHOUSE_DSN",
    "postgresql://bigdata:bigdata_rcm@127.0.0.1:5432/rcm_warehouse",
)


class DatabasePool:
    """Thin wrapper around psycopg_pool.ConnectionPool with dict rows."""

    def __init__(self, dsn: str | None = None) -> None:
        self.dsn = dsn or DEFAULT_DSN
        self._pool: ConnectionPool | None = None

    def open(self) -> None:
        if self._pool is None:
            self._pool = ConnectionPool(
                conninfo=self.dsn,
                min_size=1,
                max_size=8,
                kwargs={"row_factory": dict_row},
                open=True,
            )

    def close(self) -> None:
        if self._pool is not None:
            self._pool.close()
            self._pool = None

    @contextmanager
    def connection(self) -> Iterator[psycopg.Connection]:
        if self._pool is None:
            self.open()
        assert self._pool is not None
        with self._pool.connection() as conn:
            yield conn
