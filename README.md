# ForeGlass Open Data MCP Server (`foreglass-open-data-mcp`)

A zero-API-key, strictly read-only **Model Context Protocol (MCP)** server giving Claude, Cursor, Windsurf, Antigravity, and custom AI agents deterministic SQL access to [ForeGlass Direct-Originator Open Economic Data](https://foreglass.ai/open-data/) — **14 direct-originator datasets + 3 companion tables** with **zero FRED/ALFRED clickwrap** and verifiable SHA-256 provenance.

## Tools Exposed

1. `list_datasets(category?, license_tier?)` — Browse all 14 direct-originator economic, SEC EDGAR (BDC PIK, AI commitments, Form N-PORT-P corporate CDS & Form FWP/424B2 bond spreads), FDIC banking tail-risk, and household balance-sheet datasets plus companion tables.
2. `describe_dataset(dataset_id)` — Inspect typed Parquet columns, license tier, and SHA-256 digests (supports both primary datasets and companion tables like `us-sec-ai-commitments-facts`, `us-sec-nport-cds-positions`, and `us-sec-fwp-ai-bond-spreads`).
3. `query_dataset_sql(dataset_id, sql, limit=100)` — Run read-only DuckDB `SELECT` queries against table `data` inside a locked-down in-memory sandbox (`enable_external_access=false`, `lock_configuration=true`, max 200 rows).
4. `get_latest_readings(dataset_id, n=12)` — Fetch the latest observations with exact dates and provenance.
5. `find_fred_replacement(fred_series_id)` — Map legacy aggregator tickers (`DGS10`, `T10Y2Y`, `UNRATE`, `CPIAUCSL`, `ICSA`, `MARKIT-SINGLE-NAME-CDS`, etc.) to zero-clickwrap ForeGlass Parquet packs.

## Claude Desktop / Cursor / Antigravity Configuration

```json
{
  "mcpServers": {
    "foreglass-open-data": {
      "command": "uvx",
      "args": ["foreglass-open-data-mcp"]
    }
  }
}
```

Or install directly via pip:

```bash
pip install foreglass-open-data-mcp
foreglass-open-data-mcp
```

## Security, Provenance & Links
- Read-only in-memory DuckDB sandbox (`enable_external_access = false`, `lock_configuration = true`).
- Rejects stacked statements (`;`), SQL comments, DDL/DML, `COPY`, `ATTACH`, `PRAGMA`, `INSTALL`, and external file/network functions.
- Canonical catalog: [foreglass.ai/open-data](https://foreglass.ai/open-data/) · Hugging Face: [comuvia/foreglass-open-economic-data](https://huggingface.co/datasets/comuvia/foreglass-open-economic-data) · Kaggle: [comuvia/foreglass-open-economic-data](https://www.kaggle.com/datasets/comuvia/foreglass-open-economic-data) · Verification SDK: `pip install comuvia` ([comuvia.ai/sdk](https://comuvia.ai/sdk))
- Contact: `info@comuvia.com` · Research & open economic data only — not investment, legal, or trading advice.
