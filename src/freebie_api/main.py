"""
FreebieFinder API.

    uvicorn freebie_api.main:app --reload            # local DuckDB (default)
    FREEBIE_BACKEND=databricks uvicorn freebie_api.main:app   # your SQL Warehouse

Interactive docs at http://localhost:8000/docs
"""

from __future__ import annotations

import os
from contextlib import asynccontextmanager
from functools import lru_cache
from pathlib import Path

from dotenv import load_dotenv
from fastapi import Depends, FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware

from freebie_api import service
from freebie_api.db import Backend, DatabricksBackend, DuckDBBackend, load_sql
from freebie_api.models import Brand, SearchRequest, SearchResponse

REPO_ROOT = Path(__file__).resolve().parents[2]
load_dotenv(REPO_ROOT / ".env")


@lru_cache(maxsize=1)
def get_backend() -> Backend:
    """Chosen once per process from env vars (12-factor config: same code, different env)."""
    kind = os.getenv("FREEBIE_BACKEND", "duckdb").lower()
    if kind == "databricks":
        return DatabricksBackend(
            catalog=os.getenv("FREEBIE_CATALOG", "workspace"),
            schema_prefix=os.getenv("FREEBIE_SCHEMA_PREFIX", "freebie"),
            warehouse_id=os.getenv("DATABRICKS_WAREHOUSE_ID") or None,
            profile=os.getenv("DATABRICKS_CONFIG_PROFILE") or None,
        )
    if kind == "duckdb":
        return DuckDBBackend(Path(os.getenv("FREEBIE_DUCKDB_PATH", REPO_ROOT / "data" / "local" / "freebie.duckdb")))
    raise RuntimeError(f"Unknown FREEBIE_BACKEND={kind!r} (use 'duckdb' or 'databricks')")


@asynccontextmanager
async def lifespan(_app: FastAPI):
    backend = get_backend()   # fail fast at startup if the backend is misconfigured
    yield
    backend.close()           # clean shutdown: release DuckDB file / warehouse session


app = FastAPI(title="FreebieFinder API", version="0.1.0", lifespan=lifespan,
              description="Birthday rewards near you, with eligibility computed in SQL.")
app.add_middleware(
    CORSMiddleware,
    allow_origins=os.getenv("FREEBIE_CORS_ORIGINS", "http://localhost:5173").split(","),
    allow_methods=["GET", "POST"],
    allow_headers=["*"],
)


@app.get("/api/health")
def health(backend: Backend = Depends(get_backend)) -> dict:
    n = backend.query("SELECT COUNT(*) AS n FROM ${gold}.offer_locations")[0]["n"]
    return {"status": "ok", "backend": backend.name, "offer_locations": n}


@app.get("/api/brands", response_model=list[Brand])
def brands(backend: Backend = Depends(get_backend)) -> list[dict]:
    return backend.query(load_sql("brands"))


@app.get("/api/categories", response_model=list[str])
def categories(backend: Backend = Depends(get_backend)) -> list[str]:
    rows = backend.query("SELECT DISTINCT category FROM ${gold}.dim_offer ORDER BY category")
    return [r["category"] for r in rows]


@app.post("/api/offers/search", response_model=SearchResponse)
def search_offers(req: SearchRequest, backend: Backend = Depends(get_backend)) -> SearchResponse:
    try:
        return service.search(backend, req)
    except ValueError as e:          # e.g. birthday in the future
        raise HTTPException(status_code=422, detail=str(e)) from e
