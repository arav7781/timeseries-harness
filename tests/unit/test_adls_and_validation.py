"""ADLS Gen2 connector (against a local folder laid out like a storage account), the provider catalog that builds
connector configs from the settings form, and schema validation of a source table."""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from tsharness.connectors.adls import ADLSConnector, parse_abfss
from tsharness.connectors.catalog import build_config, catalog, check_values, driver_status, provider
from tsharness.data.validate import suggest_mapping, validate_source
from tsharness.kernel.errors import ConnectorError


def _sales(weeks: int = 60, seed: int = 0) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    rows = [{"store_id": s, "item_id": i, "week": d, "units": float(rng.poisson(20)), "price": 2.5}
            for s in ("CA_1", "TX_1") for i in ("A", "B", "C") for d in pd.date_range("2024-01-07", periods=weeks, freq="W-SUN")]
    return pd.DataFrame(rows)


@pytest.fixture
def lake(tmp_path):
    return ADLSConnector("lake", account_name="acct", container="raw", path="sales", local_root=str(tmp_path / "account"))


def test_adls_files_datasets_and_delta(lake):
    df = _sales()
    lake.write(df.assign(week=df["week"].dt.strftime("%Y-%m-%d")), "exports/weekly.csv")
    lake.write(df, "exports/weekly.parquet")
    lake.write(df, "tables/sales", mode="overwrite")
    lake.write(df.head(10), "tables/sales", mode="append")
    lake.write(df, "tables/by_store", format="parquet", partition_by=["store_id"])

    t = lake.test()
    assert t["ok"] and t["objects"] == 2 and "abfss" not in t["root"]
    assert {o["path"]: o["format"] for o in lake.list_objects()} == {"exports": "folder", "tables": "folder"}
    listing = {o["path"]: o["format"] for o in lake.list_objects("tables")}
    assert listing == {"tables/by_store": "parquet_dataset", "tables/sales": "delta"}
    files = {o["path"]: o["format"] for o in lake.list_objects("exports")}
    assert files == {"exports/weekly.csv": "csv", "exports/weekly.parquet": "parquet"}

    assert lake.describe("tables/sales")["version"] == 1
    assert lake.describe("tables/by_store")["partition_columns"] == ["store_id"]
    assert lake.describe("exports/weekly.parquet")["rows"] == len(df)
    assert len(lake.read("tables/sales")) == len(df) + 10
    assert len(lake.read("tables/sales", version=0)) == len(df)  # time travel
    assert len(lake.read("exports/weekly.csv", limit=5)) == 5
    assert lake.read("tables/by_store", filters=[("store_id", "=", "CA_1")])["store_id"].unique().tolist() == ["CA_1"]
    assert lake.read("exports/weekly.parquet", columns=["units"]).columns.tolist() == ["units"]
    out = lake.sql("select count(*) n from tables_sales")
    assert int(out["n"].iloc[0]) == len(df) + 10
    assert lake.exists("tables/sales") and not lake.exists("tables/by_store")
    assert [h["version"] for h in lake.history("tables/sales")] == [1, 0]
    with pytest.raises(ConnectorError):
        lake.read("tables/nope")


def test_adls_auth_config_and_secrets_stay_out_of_info():
    c = ADLSConnector("x", account_name="acct", container="raw", account_key="s3cr3tkey==")
    assert c.auth == "account_key"
    assert c.delta_root() == "abfss://raw@acct.dfs.core.windows.net"
    assert c.delta_storage_options() == {"account_name": "acct", "account_key": "s3cr3tkey=="}
    assert "s3cr3tkey" not in str(c.info())
    sp = ADLSConnector("y", account_name="acct", container="raw", path="p", auth="service_principal",
                       tenant_id="t", client_id="c", client_secret="s")
    assert set(sp.delta_storage_options()) == {"account_name", "tenant_id", "client_id", "client_secret"}
    assert ADLSConnector("z", account_name="acct", container="c", auth="azure_cli").delta_storage_options()["use_azure_cli"] == "true"
    with pytest.raises(ConnectorError, match="client_secret"):
        ADLSConnector("bad", account_name="acct", auth="service_principal", tenant_id="t", client_id="c")
    with pytest.raises(ConnectorError, match="account name"):
        ADLSConnector("bad", container="c", auth="azure_cli")
    legacy = ADLSConnector("old", root="abfss://lake@acct2.dfs.core.windows.net/planning/x", storage_options={"account_key": "k" * 12})
    assert (legacy.account_name, legacy.container, legacy.path, legacy.auth) == ("acct2", "lake", "planning/x", "account_key")
    assert parse_abfss("abfss://c@a.dfs.core.windows.net") == {"account_name": "a", "container": "c", "path": ""}


def test_catalog_builds_configs_and_checks_auth_specific_fields():
    ids = {p["id"] for p in catalog()}
    assert {"adls", "s3", "gcs", "databricks", "snowflake", "bigquery", "postgres", "mssql"} <= ids
    adls = provider("adls")
    assert check_values(adls, {"account_name": "a", "container": "c", "auth": "account_key"}) == ["Account key is required"]
    assert check_values(adls, {"account_name": "a", "container": "c", "auth": "azure_cli"}) == []
    cfg = build_config(adls, {"account_name": "a", "container": "c", "auth": "azure_cli", "account_key": "ignored"})
    assert cfg == {"kind": "adls", "account_name": "a", "container": "c", "auth": "azure_cli"}  # inactive fields dropped
    s3 = build_config(provider("s3"), {"bucket": "b", "prefix": "/x/", "region": "eu-west-1", "auth": "access_key",
                                       "aws_access_key_id": "AK", "aws_secret_access_key": "${env:S}"})
    assert s3 == {"kind": "files", "root": "s3://b/x", "storage_options": {"key": "AK", "secret": "${env:S}", "client_kwargs": {"region_name": "eu-west-1"}}}
    pg = build_config(provider("postgres"), {"host": "h", "port": 5432, "database": "d", "username": "u", "password": "p@ss/w:rd"})
    assert pg["drivername"] == "postgresql+psycopg" and pg["password"] == "p@ss/w:rd" and pg["query"] == {"sslmode": "prefer"}
    assert driver_status(provider("local"))["installed"] and driver_status(provider("adls"))["installed"]


def test_sql_connector_from_url_parts(tmp_path):
    from tsharness.connectors.sql import SQLAlchemyConnector

    c = SQLAlchemyConnector("db", drivername="sqlite", database=str(tmp_path / "x.db"))
    assert c.test()["ok"]
    c.write(pd.DataFrame({"a": [1, 2]}), "t", mode="overwrite")
    assert len(c.read("SELECT * FROM t")) == 2


def test_validation_reports_ready_warnings_and_blockers():
    df = _sales()
    m = suggest_mapping(df)
    assert m["time_col"] == "week" and m["target_col"] == "units" and m["id_cols"] == ["store_id", "item_id"]
    ok = validate_source(df, m)
    assert ok["status"] == "ready" and ok["failures"] == 0 and ok["stats"]["series"] == 6 and ok["stats"]["freq"] == "W-SUN"

    messy = pd.concat([df, df.head(4)], ignore_index=True)
    messy.loc[0, "units"] = -3
    r = validate_source(messy, m)
    st = {c["id"]: c["status"] for c in r["checks"]}
    assert r["status"] == "ready_with_fixes" and st["duplicates"] == "warn" and st["negatives"] == "warn"
    assert next(c for c in r["checks"] if c["id"] == "duplicates")["detail"]["duplicates"] == 4

    bad = validate_source(df.assign(units=["n/a"] * len(df)), m)
    assert bad["status"] == "blocked" and {c["id"]: c["status"] for c in bad["checks"]}["target_numeric"] == "fail"
    missing = validate_source(df, {"time_col": "nope", "target_col": "units"})
    assert missing["status"] == "blocked" and missing["checks"][0]["id"] == "columns"
    short = validate_source(_sales(weeks=5), m)
    assert {c["id"]: c["status"] for c in short["checks"]}["history"] == "fail"
