"""Unit & security sandbox tests for foreglass-open-data-mcp (offline via FOREGLASS_OPEN_DATA_DIR or live HTTPS)."""
from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest

SRC_DIR = Path(__file__).resolve().parents[1] / "src"
sys.path.insert(0, str(SRC_DIR))

from foreglass_open_data_mcp.server import ForeGlassOpenDataClient


@pytest.fixture()
def client() -> ForeGlassOpenDataClient:
    local_dir = os.environ.get("FOREGLASS_OPEN_DATA_DIR", "").strip() or None
    return ForeGlassOpenDataClient(local_open_data_dir=local_dir)


def test_list_datasets_and_filters(client: ForeGlassOpenDataClient):
    res = client.list_datasets()
    assert res["count"] >= 14
    tier_b = client.list_datasets(license_tier="tier_b_open_attribution")
    assert tier_b["count"] == 1
    assert tier_b["datasets"][0]["dataset_id"] == "global-macro-supply-chain-starter"
    cds = next(d for d in res["datasets"] if d["dataset_id"] == "us-sec-nport-cds-ai-bond-spreads-pit")
    comp_ids = {c["table_id"] for c in cds["companion_tables"]}
    assert "us-sec-nport-cds-positions" in comp_ids
    assert "us-sec-fwp-ai-bond-spreads" in comp_ids


def test_describe_dataset_and_unknown_error(client: ForeGlassOpenDataClient):
    info = client.describe_dataset("us-sec-bdc-ai-commitments-pit")
    assert info["row_count"] == 19
    assert info["parquet_sha256"].startswith("sha256:")
    col_names = {c["column"] for c in info["columns"]}
    assert "median_pik_share_pct" in col_names
    with pytest.raises(ValueError, match="Unknown dataset_id"):
        client.describe_dataset("nonexistent-dataset")


def test_companion_tables_queryable_via_sql(client: ForeGlassOpenDataClient):
    ai_facts = client.query_dataset_sql(
        "us-sec-ai-commitments-facts",
        "SELECT ticker, COUNT(*) AS n FROM data GROUP BY ticker ORDER BY n DESC",
        limit=10,
    )
    assert ai_facts["row_count"] >= 6

    orcl = client.query_dataset_sql(
        "us-sec-nport-cds-ai-bond-spreads-pit",
        "SELECT matched_ai_ticker, median_implied_par_spread_bp, swap_implied_sp FROM data WHERE matched_ai_ticker = 'ORCL'",
        limit=5,
    )
    assert orcl["row_count"] == 1
    assert orcl["rows"][0]["swap_implied_sp"] == "BB-"

    fwp = client.query_dataset_sql(
        "us-sec-fwp-ai-bond-spreads",
        "SELECT ticker, spread_to_benchmark_treasury_bp FROM data ORDER BY spread_to_benchmark_treasury_bp DESC",
        limit=5,
    )
    assert fwp["row_count"] == 5


def test_query_dataset_sql_and_row_cap(client: ForeGlassOpenDataClient):
    res = client.query_dataset_sql(
        "us-minsky-keen-macro-dynamics-cube",
        "SELECT quarter, private_debt_to_gdp_pct FROM data WHERE year >= 2020 ORDER BY period_date DESC",
        limit=5,
    )
    assert res["row_count"] == 5
    assert res["columns"] == ["quarter", "private_debt_to_gdp_pct"]
    assert res["limit_applied"] == 5

    # Cap enforced even if caller requests 9999
    capped = client.query_dataset_sql("us-treasury-par-yield-curve-pit", "SELECT date, y10 FROM data", limit=9999)
    assert capped["limit_applied"] == 200
    assert capped["row_count"] == 200


def test_get_latest_readings(client: ForeGlassOpenDataClient):
    res = client.get_latest_readings("us-banking-tail-risk-pit", n=4)
    assert res["row_count"] == 4
    assert len(res["rows"]) == 4


def test_find_fred_replacement(client: ForeGlassOpenDataClient):
    res = client.find_fred_replacement("DGS10")
    assert res["match_count"] >= 2
    ids = {m["dataset_id"] for m in res["matches"]}
    assert "us-treasury-par-yield-curve-pit" in ids


@pytest.mark.parametrize(
    "malicious_sql",
    [
        "DROP TABLE data",
        "SELECT * FROM data; DROP TABLE data",
        "COPY data TO 'pwn.csv'",
        "SELECT * FROM read_csv_auto('/etc/passwd')",
        "SELECT * FROM read_parquet('https://evil.example/x.parquet')",
        "PRAGMA database_list",
        "ATTACH ':memory:' AS x",
        "SELECT * FROM data -- comment bypass",
        "SELECT getenv('HF_TOKEN') FROM data",
        "INSTALL httpfs",
    ],
)
def test_sql_sandbox_blocks_injection_and_escapes(client: ForeGlassOpenDataClient, malicious_sql: str):
    with pytest.raises(ValueError):
        client.query_dataset_sql("us-sec-bdc-ai-commitments-pit", malicious_sql)
