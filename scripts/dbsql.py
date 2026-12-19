"""
Tiny helper: run SQL on your Databricks SQL Warehouse from the terminal.

    python scripts/dbsql.py "SELECT count(*) FROM workspace.freebie_bronze.store_locations"

Auth comes from your DEFAULT CLI profile (~/.databrickscfg, created by
`databricks auth login`) via the Databricks SDK -- no tokens in code.
"""
import sys

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import StatementState

WAREHOUSE_NAME = "Serverless Starter Warehouse"


def run(sql: str) -> None:
    w = WorkspaceClient()
    wh = next(x for x in w.warehouses.list() if x.name == WAREHOUSE_NAME)
    resp = w.statement_execution.execute_statement(statement=sql, warehouse_id=wh.id, wait_timeout="50s")
    while resp.status.state in (StatementState.PENDING, StatementState.RUNNING):
        resp = w.statement_execution.get_statement(resp.statement_id)
    if resp.status.state != StatementState.SUCCEEDED:
        sys.exit(f"{resp.status.state}: {resp.status.error.message if resp.status.error else ''}")
    cols = [c.name for c in resp.manifest.schema.columns]
    rows = resp.result.data_array or []
    widths = [max(len(str(c)), *(len(str(r[i])) for r in rows)) if rows else len(c) for i, c in enumerate(cols)]
    print("  ".join(c.ljust(w) for c, w in zip(cols, widths)))
    print("  ".join("-" * w for w in widths))
    for r in rows:
        print("  ".join(str(v).ljust(w) for v, w in zip(r, widths)))


if __name__ == "__main__":
    run(sys.argv[1])
