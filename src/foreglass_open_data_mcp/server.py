"""Public Read-Only ForeGlass Open Data MCP Server.

Exposes 5 deterministic, read-only tools over ForeGlass's direct-originator
Apache Parquet economic datasets with zero API keys and a strict DuckDB SQL sandbox:
  1. list_datasets(category?, license_tier?)
  2. describe_dataset(dataset_id)
  3. query_dataset_sql(dataset_id, sql, limit=100)
  4. get_latest_readings(dataset_id, n=12)
  5. find_fred_replacement(fred_series_id)
"""
from __future__ import annotations

import json
import os
import re
import urllib.request
from pathlib import Path
from typing import Any

import duckdb

DEFAULT_CATALOG_URL = "https://foreglass.ai/open-data/catalog.json"
DEFAULT_BASE_URL = "https://foreglass.ai"
MAX_SQL_LIMIT = 200

# Strict allowlist/denylist for read-only SELECT queries against the registered `data` view
FORBIDDEN_SQL_PATTERNS = [
    r";",
    r"--",
    r"/\*",
    r"\b(INSERT|UPDATE|DELETE|DROP|ALTER|CREATE|REPLACE|TRUNCATE|ATTACH|DETACH|COPY|EXPORT|IMPORT|INSTALL|LOAD|PRAGMA|CALL|SET|RESET|EXPLAIN)\b",
    r"\b(read_csv|read_csv_auto|read_parquet|read_json|read_json_auto|read_text|read_blob|glob|httpfs|sqlite_scan|postgres_scan|getenv|current_setting)\b",
]


class ForeGlassOpenDataClient:
    """Offline-capable or live-HTTPS read-only client over ForeGlass Open Data."""

    def __init__(self, local_open_data_dir: str | Path | None = None, base_url: str = DEFAULT_BASE_URL) -> None:
        env_local = os.environ.get("FOREGLASS_OPEN_DATA_DIR", "").strip()
        resolved_local = local_open_data_dir if local_open_data_dir is not None else (env_local or None)
        self.local_dir = Path(resolved_local) if resolved_local else None
        self.base_url = base_url.rstrip("/")
        self._catalog_cache: dict[str, Any] | None = None

    def load_catalog(self) -> dict[str, Any]:
        if self._catalog_cache is not None:
            return self._catalog_cache
        if self.local_dir is not None:
            cat = json.loads((self.local_dir / "catalog.json").read_text(encoding="utf-8"))
        else:
            with urllib.request.urlopen(f"{self.base_url}/open-data/catalog.json", timeout=20) as resp:
                cat = json.loads(resp.read().decode("utf-8"))
        self._catalog_cache = cat
        return cat

    def _dataset_entry(self, dataset_id: str) -> dict[str, Any]:
        cat = self.load_catalog()
        for ds in cat["datasets"]:
            if ds["dataset_id"] == dataset_id:
                return ds
            for ct in ds.get("companion_tables", []):
                if ct["table_id"] == dataset_id:
                    return {
                        "dataset_id": ct["table_id"],
                        "title": f"{ds['title']} — {ct['label']}",
                        "category": ds.get("category"),
                        "method": ds.get("method"),
                        "license": ds.get("license"),
                        "license_tier": ds.get("license_tier"),
                        "page_url": ds.get("page_url", "/open-data/"),
                        "parquet_url": ct["parquet_url"],
                        "parquet_sha256": ct.get("parquet_sha256"),
                        "tabular_row_count": ct.get("row_count"),
                        "tabular_column_count": ct.get("column_count"),
                        "replaces_aggregator_series": ds.get("replaces_aggregator_series", []),
                    }
        valid = [d["dataset_id"] for d in cat["datasets"]] + [
            ct["table_id"] for d in cat["datasets"] for ct in d.get("companion_tables", [])
        ]
        raise ValueError(f"Unknown dataset_id '{dataset_id}'. Valid IDs: {', '.join(valid)}")

    def _parquet_location(self, ds: dict[str, Any]) -> str:
        did = ds["dataset_id"]
        if self.local_dir is not None:
            p = self.local_dir / "parquet" / f"{did}.parquet"
            if not p.exists():
                raise FileNotFoundError(f"Parquet file missing locally: {p}")
            return str(p)
        return f"{self.base_url}{ds['parquet_url']}"

    def _open_sandboxed_connection(self, ds: dict[str, Any]) -> duckdb.DuckDBPyConnection:
        """Load the single allowlisted dataset into an in-memory DuckDB table, then lock external access."""
        pq_loc = self._parquet_location(ds).replace("'", "''")
        con = duckdb.connect(":memory:")
        con.execute(f"CREATE TABLE data AS SELECT * FROM read_parquet('{pq_loc}')")
        # Hard sandbox: disable all file/network external access before running any user SQL
        con.execute("SET enable_external_access = false")
        con.execute("SET lock_configuration = true")
        return con

    @staticmethod
    def validate_readonly_sql(sql: str) -> str:
        q = (sql or "").strip()
        if not q:
            raise ValueError("SQL query must not be empty.")
        if not re.match(r"^(SELECT|WITH)\b", q, re.I):
            raise ValueError("Only read-only SELECT (or WITH ... SELECT) queries against table `data` are permitted.")
        for pat in FORBIDDEN_SQL_PATTERNS:
            if re.search(pat, q, re.I):
                raise ValueError(f"Disallowed SQL construct matched security rule: {pat}")
        return q

    def list_datasets(self, category: str | None = None, license_tier: str | None = None) -> dict[str, Any]:
        cat = self.load_catalog()
        out = []
        for ds in cat["datasets"]:
            if category and ds.get("category") != category:
                continue
            if license_tier and ds.get("license_tier") != license_tier:
                continue
            out.append(
                {
                    "dataset_id": ds["dataset_id"],
                    "title": ds["title"],
                    "category": ds.get("category"),
                    "license_tier": ds.get("license_tier"),
                    "rows": ds.get("tabular_row_count"),
                    "columns": ds.get("tabular_column_count"),
                    "replaces_aggregator_series": ds.get("replaces_aggregator_series", []),
                    "canonical_url": f"{self.base_url}{ds.get('page_url', '/open-data/')}",
                    "parquet_url": f"{self.base_url}{ds.get('parquet_url', '')}",
                    "companion_tables": [
                        {
                            "table_id": ct["table_id"],
                            "label": ct["label"],
                            "rows": ct.get("row_count"),
                            "columns": ct.get("column_count"),
                            "parquet_url": f"{self.base_url}{ct.get('parquet_url', '')}",
                        }
                        for ct in ds.get("companion_tables", [])
                    ],
                }
            )
        return {
            "publisher": cat.get("publisher"),
            "published_date": cat.get("published_date"),
            "count": len(out),
            "datasets": out,
        }

    def describe_dataset(self, dataset_id: str) -> dict[str, Any]:
        ds = self._dataset_entry(dataset_id)
        con = self._open_sandboxed_connection(ds)
        try:
            schema = [{"column": r[0], "type": r[1]} for r in con.execute("DESCRIBE data").fetchall()]
            row_count = con.execute("SELECT COUNT(*) FROM data").fetchone()[0]
        finally:
            con.close()
        return {
            "dataset_id": ds["dataset_id"],
            "title": ds["title"],
            "method": ds.get("method"),
            "license": ds.get("license"),
            "license_tier": ds.get("license_tier"),
            "row_count": row_count,
            "columns": schema,
            "replaces_aggregator_series": ds.get("replaces_aggregator_series", []),
            "parquet_sha256": ds.get("parquet_sha256"),
            "canonical_url": f"{self.base_url}{ds.get('page_url', '/open-data/')}",
            "parquet_url": f"{self.base_url}{ds.get('parquet_url', '')}",
            "note": "Query this dataset with query_dataset_sql using table name `data`.",
        }

    def query_dataset_sql(self, dataset_id: str, sql: str, limit: int = 100) -> dict[str, Any]:
        safe_limit = max(1, min(int(limit), MAX_SQL_LIMIT))
        clean_sql = self.validate_readonly_sql(sql)
        ds = self._dataset_entry(dataset_id)
        con = self._open_sandboxed_connection(ds)
        try:
            wrapped = f"SELECT * FROM ({clean_sql}) AS _q LIMIT {safe_limit}"
            cur = con.execute(wrapped)
            cols = [d[0] for d in cur.description]
            raw_rows = cur.fetchall()
        finally:
            con.close()
        rows = [
            {c: (v.isoformat() if hasattr(v, "isoformat") else v) for c, v in zip(cols, r)}
            for r in raw_rows
        ]
        return {
            "dataset_id": dataset_id,
            "columns": cols,
            "row_count": len(rows),
            "limit_applied": safe_limit,
            "rows": rows,
            "canonical_url": f"{self.base_url}{ds.get('page_url', '/open-data/')}",
            "parquet_sha256": ds.get("parquet_sha256"),
        }

    def get_latest_readings(self, dataset_id: str, n: int = 12) -> dict[str, Any]:
        safe_n = max(1, min(int(n), 50))
        ds = self._dataset_entry(dataset_id)
        con = self._open_sandboxed_connection(ds)
        try:
            cols_info = con.execute("DESCRIBE data").fetchall()
            first_col = cols_info[0][0]
            cur = con.execute(f'SELECT * FROM data ORDER BY "{first_col}" DESC LIMIT {safe_n}')
            cols = [d[0] for d in cur.description]
            raw_rows = cur.fetchall()
        finally:
            con.close()
        rows = [
            {c: (v.isoformat() if hasattr(v, "isoformat") else v) for c, v in zip(cols, r)}
            for r in raw_rows
        ]
        return {
            "dataset_id": dataset_id,
            "ordered_by": first_col,
            "row_count": len(rows),
            "rows": rows,
            "license": ds.get("license"),
            "canonical_url": f"{self.base_url}{ds.get('page_url', '/open-data/')}",
        }

    def find_fred_replacement(self, fred_series_id: str) -> dict[str, Any]:
        needle = (fred_series_id or "").strip().upper()
        if not needle:
            raise ValueError("fred_series_id is required (e.g. DGS10, T10Y2Y, UNRATE, CPIAUCSL).")
        cat = self.load_catalog()
        matches = []
        for ds in cat["datasets"]:
            replaces = ds.get("replaces_aggregator_series", [])
            if any(needle in s.upper() for s in replaces):
                pq_url = f"{self.base_url}{ds.get('parquet_url', '')}"
                matches.append(
                    {
                        "dataset_id": ds["dataset_id"],
                        "title": ds["title"],
                        "license_tier": ds.get("license_tier"),
                        "matched_series": [s for s in replaces if needle in s.upper()],
                        "canonical_url": f"{self.base_url}{ds.get('page_url', '/open-data/')}",
                        "duckdb_sql": f"SELECT * FROM read_parquet('{pq_url}') ORDER BY 1 DESC LIMIT 12;",
                    }
                )
        return {"query": needle, "match_count": len(matches), "matches": matches}


def create_mcp_server(local_open_data_dir: str | Path | None = None):
    from mcp.server.fastmcp import FastMCP

    client = ForeGlassOpenDataClient(local_open_data_dir=local_open_data_dir)
    mcp = FastMCP("foreglass-open-data")

    @mcp.tool()
    def list_datasets(category: str | None = None, license_tier: str | None = None) -> dict[str, Any]:
        """List all ForeGlass direct-originator open economic datasets (zero FRED clickwrap)."""
        return client.list_datasets(category=category, license_tier=license_tier)

    @mcp.tool()
    def describe_dataset(dataset_id: str) -> dict[str, Any]:
        """Return typed column schema, originator license, and SHA-256 provenance for a dataset."""
        return client.describe_dataset(dataset_id)

    @mcp.tool()
    def query_dataset_sql(dataset_id: str, sql: str, limit: int = 100) -> dict[str, Any]:
        """Run a read-only DuckDB SELECT query against table `data` for one ForeGlass dataset (max 200 rows)."""
        return client.query_dataset_sql(dataset_id, sql, limit=limit)

    @mcp.tool()
    def get_latest_readings(dataset_id: str, n: int = 12) -> dict[str, Any]:
        """Return the latest N observations for a ForeGlass dataset with exact dates and provenance."""
        return client.get_latest_readings(dataset_id, n=n)

    @mcp.tool()
    def find_fred_replacement(fred_series_id: str) -> dict[str, Any]:
        """Map a legacy FRED series ID (e.g. DGS10, T10Y2Y, UNRATE) to a zero-clickwrap ForeGlass Parquet pack."""
        return client.find_fred_replacement(fred_series_id)

    return mcp


def main() -> None:
    server = create_mcp_server()
    server.run()


if __name__ == "__main__":
    main()
