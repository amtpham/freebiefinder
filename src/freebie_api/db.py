"""
Query backends. The API runs the same .sql files against either:

  DuckDBBackend      local file produced by scripts/run_local_pipeline.py (dev, tests, demos)
  DatabricksBackend  gold tables in Unity Catalog via a SQL Warehouse (the real thing)

Both take SQL with :named parameters and ${gold}.table references and return a list of
dicts, so nothing above this module knows or cares which engine answered.
"""

from __future__ import annotations

import re
import threading
from pathlib import Path
from typing import Any, Protocol

SQL_DIR = Path(__file__).parent / "sql"
# :name, but not the second colon of a :: cast and not inside a word like "12:30"
_PARAM = re.compile(r"(?<![:\w]):([A-Za-z_]\w*)")


def load_sql(name: str) -> str:
    """Load a query and strip `--` comments: they document parameters for humans, but
    would otherwise make an unused parameter look 'used'. (Our SQL has no '--' in strings.)"""
    text = (SQL_DIR / f"{name}.sql").read_text(encoding="utf-8")
    return re.sub(r"--[^\n]*", "", text)


class Backend(Protocol):
    name: str
    def query(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]: ...
    def close(self) -> None: ...


class DuckDBBackend:
    name = "duckdb"

    def __init__(self, path: Path, gold_schema: str = "gold"):
        import duckdb

        if not path.exists():
            raise FileNotFoundError(f"{path} not found -- run scripts/run_local_pipeline.py first")
        # read_only: the API must never modify gold. (Note: on Windows, a running API holds
        # the file, so stop it before re-running the local pipeline.)
        self._con = duckdb.connect(str(path), read_only=True)
        self._gold = gold_schema

    def query(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        sql = sql.replace("${gold}.", f"{self._gold}.")
        sql = _PARAM.sub(r"$\1", sql)                 # DuckDB spells named params $name
        params = {k: v for k, v in (params or {}).items() if f"${k}" in sql}  # DuckDB rejects unused params
        cur = self._con.cursor()                      # one cursor per call = thread-safe
        try:
            rel = cur.execute(sql, params)
            cols = [d[0] for d in rel.description]
            return [dict(zip(cols, row)) for row in rel.fetchall()]
        finally:
            cur.close()

    def close(self) -> None:
        self._con.close()


class DatabricksBackend:
    """SQL Warehouse via databricks-sql-connector, authenticated with your CLI profile
    (OAuth) through the Databricks SDK -- no personal access tokens in config."""

    name = "databricks"

    def __init__(self, catalog: str, schema_prefix: str, warehouse_id: str | None = None,
                 profile: str | None = None):
        from databricks.sdk import WorkspaceClient
        from databricks.sdk.core import Config

        self._cfg = Config(profile=profile) if profile else Config()
        if not warehouse_id:
            # Default to the first serverless warehouse (Free Edition has exactly one).
            ws = WorkspaceClient(config=self._cfg)
            warehouse_id = next(w.id for w in ws.warehouses.list() if "serverless" in (w.name or "").lower())
        self._http_path = f"/sql/1.0/warehouses/{warehouse_id}"
        self._gold = f"{catalog}.{schema_prefix}_gold"
        self._lock = threading.Lock()   # connector connections aren't thread-safe
        self._conn = None

    def _connect(self):
        from databricks import sql

        host = self._cfg.host.removeprefix("https://")
        return sql.connect(server_hostname=host, http_path=self._http_path,
                           credentials_provider=lambda: self._cfg.authenticate)

    def query(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        sql = sql.replace("${gold}.", f"{self._gold}.")
        params = {k: v for k, v in (params or {}).items() if f":{k}" in sql}
        with self._lock:
            for attempt in (1, 2):      # one reconnect if the warehouse dropped an idle session
                try:
                    if self._conn is None:
                        self._conn = self._connect()
                    with self._conn.cursor() as cur:
                        cur.execute(sql, parameters=params)   # native :name parameter binding
                        cols = [d[0] for d in cur.description]
                        return [dict(zip(cols, row)) for row in cur.fetchall()]
                except Exception:
                    self._conn = None
                    if attempt == 2:
                        raise
        raise AssertionError("unreachable")

    def close(self) -> None:
        """Release the warehouse session (otherwise it lingers until it times out)."""
        with self._lock:
            if self._conn is not None:
                self._conn.close()
                self._conn = None
